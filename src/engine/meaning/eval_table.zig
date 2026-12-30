//! Unified compile-time `{ op, bind, kernel }` operator table for evaluating expressions on tiles.
//!
//! One `comptime` rule generator (`rule`) handles arities 1, 2, and 3 across all five `c.Lane`s:
//!   - Reads `Ctx`, value parameter `Lane`s, optional trailing `std.mem.Allocator` (for byte-allocating kernels),
//!     fallibility (`!T`), and row-level nullability (`?T` / `!?T`) directly from `@typeInfo(@TypeOf(kernel))`.
//!   - `BoundRule` sizes and aligns its inline context buffer at comptime across every rule in `rules`.
//!   - Empty active masks skip evaluation even for constant-only expressions (`1 / 0` in an unchosen branch).
//!   - Optional-returning rules (`?Out`) always allocate private `out_valid` bits (never aliasing input validity)
//!     and clear every repeated cached NULL hit in lazy dictionary evaluation.
//!   - Dictionary memoization is restricted to at most one dictionary operand plus constants; multi-column
//!     expressions gather active rows into 1,024-row stack chunks.
const std = @import("std");
const builtin = @import("builtin");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const ast = @import("../../core/expr/ast.zig");
const diag_mod = @import("../../core/diag.zig");
const calendar = @import("../../core/expr/calendar.zig");
const distance = @import("distance.zig");
const float_list = @import("../../core/float_list.zig");
const text_cast = @import("../../core/expr/text_cast.zig");
const text_format = @import("../../core/expr/text_format.zig");
const text_ops = @import("../../core/expr/text_ops.zig");
const regex = @import("../../core/expr/regex.zig");
const eval_tile = @import("eval_tile.zig");

pub const ExecMode = eval_tile.ExecMode;
const wordCount = eval_tile.wordCount;
const fullMask = eval_tile.fullMask;
const initMask = eval_tile.initMask;

pub const vec_width: usize = 8;
pub const gather_chunk: usize = 1024;
const stack_dict_max: usize = 4096;

pub const UnaryOp = enum { neg };

/// Unified operator key across unary ops, binary ops, and scalar functions.
pub const OpId = union(enum) {
    unary: UnaryOp,
    bin: ast.Op,
    /// Shared DECIMAL-to-DOUBLE binary op family (`DECIMAL op DOUBLE`, `DECIMAL / //`, overflowing `DECIMAL %`).
    dec_float_bin,
    /// Shared CAST / TRY_CAST to signed integer widths (`TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`).
    cast_int,
    /// Shared CAST / TRY_CAST between DATE, TIMESTAMP, and INT96 instants.
    cast_temporal,
    /// Exact widening between TIME units (`ms -> us`, `ms/us -> ns`).
    widen_time,
    /// Shared `epoch_ms`/`epoch_us`/`epoch_ns` on DATE, TIMESTAMP, and INT96 instants.
    to_epoch,
    /// Shared unary `bytes -> bytes` string transforms (substring, left/right, case, trim, replace, pad, split_part, repeat).
    text_fn,
    func: ast.Func,

    pub fn eql(a: OpId, b: OpId) bool {
        if (@as(std.meta.Tag(OpId), a) != @as(std.meta.Tag(OpId), b)) return false;
        return switch (a) {
            .unary => |v| v == b.unary,
            .bin => |v| v == b.bin,
            .dec_float_bin, .cast_int, .cast_temporal, .widen_time, .to_epoch, .text_fn => true,
            .func => |v| v == b.func,
        };
    }
};

pub const TextFn = union(enum) {
    substring: struct { start: i64, len: ?i64 },
    left: i64,
    right: i64,
    upper,
    lower,
    trim,
    ltrim,
    rtrim,
    replace: struct { from: []const u8, to: []const u8 },
    lpad: struct { width: i64, pad: []const u8 },
    rpad: struct { width: i64, pad: []const u8 },
    split_part: struct { sep: []const u8, n: i64 },
    repeat: i64,
};

/// Bind-time parameters forwarded to function / shared-operator binders (tagged union; no silent defaults).
pub const CallExtra = union(enum) {
    none,
    bin_op: ast.Op,
    round_digits: i32,
    math_fn: ast.MathFn,
    cast_int: struct { target: ast.IntType, lenient: bool },
    cast_double: struct { lenient: bool },
    cast_dec: struct { dec: ast.Dec, lenient: bool },
    cast_temporal: struct { to_date: bool, lenient: bool },
    time_unit: c.Meaning.TimeUnit,
    cast_text: struct { lenient: bool, bare_col: bool },
    epoch_unit: calendar.EpochUnit,
    date_part: ast.DatePart,
    diff_part: ast.DiffPart,
    date_name_dow: bool,
    strftime: calendar.Format,
    text_fn: TextFn,
    str_lit: []const u8,
    str_test: struct { kind: ast.StrTest, needle: []const u8 },
    re_replace: *const regex.Replace,
    re_extract: *const regex.Extract,
    re_match: *const regex.Match,
    distance: struct { metric: ast.Distance, mismatch: ?*diag_mod.ListMismatch = null },
};

/// Metadata supplied to every rule's `bind` function.
pub const Operand = struct {
    meaning: c.Meaning,
    /// Set when the operand is an integer literal; lets integer rules fit literals into narrow SQL widths
    /// (`TINYINT + 1 -> TINYINT`, `TINYINT + 200 -> SMALLINT`).
    int_lit: ?i128 = null,
    /// Set when the operand is a constant SQL `INTERVAL` literal (`DATE/TIMESTAMP ± INTERVAL`).
    interval_lit: ?calendar.Interval = null,
    /// True when the operand comes from an aggregate output at the current query level.
    from_agg: bool = false,
};

pub fn BindResult(comptime Ctx: type) type {
    return struct {
        meaning: c.Meaning,
        ctx: Ctx,
    };
}

/// Scalar row value for `firstFailure` and comptime oracle checks across all 5 lanes.
pub const ScalarRow = union(enum) {
    null_,
    boolean: bool,
    int: i64,
    wide: i128,
    double: f64,
    bytes: c.Text,
};

/// Tile-level intermediate value (constant or evaluated column) across all 5 lanes.
pub const Val = union(enum) {
    null_const,
    bool_const: bool,
    int_const: i64,
    wide_const: i128,
    double_const: f64,
    bytes_const: c.Text,
    column: c.Column,
};

pub fn laneOf(comptime T: type) c.Lane {
    return switch (T) {
        bool => .boolean,
        i64 => .int,
        i128 => .wide,
        f64 => .double,
        c.Text => .bytes,
        else => @compileError("unsupported kernel lane type: " ++ @typeName(T)),
    };
}

pub fn zeroOf(comptime T: type) T {
    return switch (T) {
        bool => false,
        c.Text => "",
        else => 0,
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

/// Branchless runtime slice/scalar input for block-dispatched `.scalar_only` rules.
fn SliceArg(comptime T: type) type {
    if (T == void) return void;
    return struct {
        ptr: [*]const T,
        /// `~@as(usize, 0)` for a plain slice, `0` for a broadcast scalar (1-element pointer).
        idx_mask: usize,

        pub inline fn slice(s: []const T) @This() {
            return .{ .ptr = s.ptr, .idx_mask = std.math.maxInt(usize) };
        }

        pub inline fn scalar(v: *const T) @This() {
            return .{ .ptr = @ptrCast(v), .idx_mask = 0 };
        }

        pub inline fn at(self: @This(), i: usize) T {
            return self.ptr[i & self.idx_mask];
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
    shapes.mark(.eval_arith_checked_vec, out.len);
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
    shapes.mark(.eval_arith_pure_vec, out.len);
    const V = @Vector(vec_width, f64);
    var i: usize = 0;
    while (i + vec_width <= out.len) : (i += vec_width) {
        out[i..][0..vec_width].* = vecDoubleOp(op, V, lhs.vec(vec_width, i), rhs.vec(vec_width, i));
    }
    while (i < out.len) : (i += 1) out[i] = vecDoubleOp(op, f64, lhs.at(i), rhs.at(i));
}

// ============================================================
// Single compile-time rule generator across arities 1, 2, and 3
// ============================================================

pub const FamilyTag = enum { int, double, wide, decimal, temporal, boolean, bytes };

pub fn rule(
    comptime family_val: FamilyTag,
    comptime op_val: OpId,
    comptime bind_fn: anytype,
    comptime kernel_fn: anytype,
    comptime mode_val: ExecMode,
    comptime vec_helper: anytype,
) type {
    const k_info = @typeInfo(@TypeOf(kernel_fn)).@"fn";
    const needs_re_scratch_val = comptime blk: {
        const n = k_info.param_types.len;
        break :blk n >= 3 and k_info.param_types[n - 1].? == *regex.Scratch;
    };
    const needs_scratch_val = comptime blk: {
        const n = k_info.param_types.len - @intFromBool(needs_re_scratch_val);
        break :blk n >= 3 and k_info.param_types[n - 1].? == std.mem.Allocator;
    };
    const arity_val = comptime k_info.param_types.len - 1 - @intFromBool(needs_scratch_val) - @intFromBool(needs_re_scratch_val);
    const b_info = @typeInfo(@TypeOf(bind_fn)).@"fn";
    const bind_takes_extra = comptime (b_info.param_types.len == arity_val + 1);
    comptime {
        std.debug.assert(arity_val >= 1 and arity_val <= 3);
        const CtxT = k_info.param_types[0].?;
        std.debug.assert(b_info.param_types.len == arity_val or bind_takes_extra);
        for (0..arity_val) |i| std.debug.assert(b_info.param_types[i].? == Operand);
        if (bind_takes_extra) std.debug.assert(b_info.param_types[arity_val].? == CallExtra);
        std.debug.assert(b_info.return_type.? == ?BindResult(CtxT));
        const has_vec = @TypeOf(vec_helper) != @TypeOf(null);
        std.debug.assert((mode_val == .vector) == has_vec);
    }
    const ret_type = k_info.return_type.?;
    const is_fallible = @typeInfo(ret_type) == .error_union;
    const payload = if (is_fallible) @typeInfo(ret_type).error_union.payload else ret_type;
    const is_optional = @typeInfo(payload) == .optional;
    comptime {
        std.debug.assert(!(mode_val == .vector and is_optional));
        std.debug.assert(!(mode_val == .vector and arity_val == 3));
    }
    const OutT = if (is_optional) @typeInfo(payload).optional.child else payload;

    const A0T = k_info.param_types[1].?;
    const A1T = if (arity_val >= 2) k_info.param_types[2].? else void;
    const A2T = if (arity_val >= 3) k_info.param_types[3].? else void;

    return struct {
        pub const family: FamilyTag = family_val;
        pub const op: OpId = op_val;
        pub const arity: usize = arity_val;
        pub const needs_scratch: bool = needs_scratch_val;
        pub const may_produce_null: bool = is_optional;
        pub const Ctx = k_info.param_types[0].?;
        pub const A0 = A0T;
        pub const A1 = A1T;
        pub const A2 = A2T;
        pub const L = A0T;
        pub const R = A1T;
        pub const Out = OutT;
        pub const fallible: bool = is_fallible;
        pub const optional: bool = is_optional;
        pub const in_lanes: [arity_val]c.Lane = switch (arity_val) {
            1 => .{laneOf(A0T)},
            2 => .{ laneOf(A0T), laneOf(A1T) },
            3 => .{ laneOf(A0T), laneOf(A1T), laneOf(A2T) },
            else => unreachable,
        };
        pub const out_lane: c.Lane = laneOf(OutT);
        pub const mode: ExecMode = mode_val;
        pub const bind = bind_fn;
        pub const kernel = kernel_fn;
        pub const vec = vec_helper;

        pub fn argType(comptime slot: usize) type {
            return switch (slot) {
                0 => A0T,
                1 => A1T,
                2 => A2T,
                else => comptime unreachable,
            };
        }

        pub inline fn bindArgs(args: [3]Operand, extra: CallExtra) ?BindResult(Ctx) {
            return switch (arity_val) {
                1 => if (bind_takes_extra) bind_fn(args[0], extra) else bind_fn(args[0]),
                2 => if (bind_takes_extra) bind_fn(args[0], args[1], extra) else bind_fn(args[0], args[1]),
                3 => if (bind_takes_extra) bind_fn(args[0], args[1], args[2], extra) else bind_fn(args[0], args[1], args[2]),
                else => comptime unreachable,
            };
        }

        pub inline fn callWith(ctx: Ctx, a0: A0T, a1: A1T, a2: A2T, scratch: std.mem.Allocator, re_scratch: *regex.Scratch) anyerror!?OutT {
            const raw = switch (arity_val) {
                1 => if (needs_re_scratch_val)
                    (if (needs_scratch_val) kernel_fn(ctx, a0, scratch, re_scratch) else kernel_fn(ctx, a0, re_scratch))
                else if (needs_scratch_val)
                    kernel_fn(ctx, a0, scratch)
                else
                    kernel_fn(ctx, a0),
                2 => if (needs_re_scratch_val)
                    (if (needs_scratch_val) kernel_fn(ctx, a0, a1, scratch, re_scratch) else kernel_fn(ctx, a0, a1, re_scratch))
                else if (needs_scratch_val)
                    kernel_fn(ctx, a0, a1, scratch)
                else
                    kernel_fn(ctx, a0, a1),
                3 => if (needs_re_scratch_val)
                    (if (needs_scratch_val) kernel_fn(ctx, a0, a1, a2, scratch, re_scratch) else kernel_fn(ctx, a0, a1, a2, re_scratch))
                else if (needs_scratch_val)
                    kernel_fn(ctx, a0, a1, a2, scratch)
                else
                    kernel_fn(ctx, a0, a1, a2),
                else => comptime unreachable,
            };
            const val = if (is_fallible) try raw else raw;
            return if (is_optional) val else @as(?OutT, val);
        }

        pub inline fn call(ctx: Ctx, a0: A0T, a1: A1T, a2: A2T, scratch: std.mem.Allocator) anyerror!?OutT {
            var re_scratch: regex.Scratch = .init(scratch);
            defer re_scratch.deinit();
            return callWith(ctx, a0, a1, a2, scratch, &re_scratch);
        }

        /// Tight block loop monomorphized per rule: 1 indirect call per tile / dictionary / gather chunk,
        /// with `kernel_fn` directly inlined so dense loops optimize and auto-vectorize at native speed.
        pub fn runSlice(
            ctx_bytes: *const [max_ctx_size]u8,
            s0: SliceArg(A0T),
            s1: SliceArg(A1T),
            s2: SliceArg(A2T),
            active: ?[]const u64,
            out: []OutT,
            out_valid: ?[]u64,
            scratch: std.mem.Allocator,
            re_scratch: *regex.Scratch,
        ) anyerror!void {
            const ctx: Ctx = if (Ctx == void) {} else if (@sizeOf(Ctx) == 0) .{} else std.mem.bytesToValue(Ctx, ctx_bytes[0..@sizeOf(Ctx)]);
            if (comptime op_val.eql(.{ .bin = .concat })) {
                return runConcatSlice(s0, s1, active, out, scratch);
            }
            if (comptime op_val.eql(.{ .func = .vector_distance })) {
                return distance.runSlice(ctx, s0, s1, active, out, out_valid, scratch);
            }
            if (active == null) {
                if (comptime arity_val == 1) {
                    if (s0.idx_mask != 0) {
                        const p0 = s0.ptr;
                        for (0..out.len) |i| {
                            if (try callWith(ctx, p0[i], {}, {}, scratch, re_scratch)) |v| {
                                out[i] = v;
                            } else {
                                out[i] = zeroOf(OutT);
                                if (comptime is_optional) out_valid.?[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
                            }
                        }
                        return;
                    }
                } else if (comptime arity_val == 2) {
                    if (s0.idx_mask != 0 and s1.idx_mask != 0) {
                        const p0 = s0.ptr;
                        const p1 = s1.ptr;
                        for (0..out.len) |i| {
                            if (try callWith(ctx, p0[i], p1[i], {}, scratch, re_scratch)) |v| {
                                out[i] = v;
                            } else {
                                out[i] = zeroOf(OutT);
                                if (comptime is_optional) out_valid.?[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
                            }
                        }
                        return;
                    }
                }
                for (0..out.len) |i| {
                    const a0 = s0.at(i);
                    const a1 = if (comptime arity_val >= 2) s1.at(i) else {};
                    const a2 = if (comptime arity_val >= 3) s2.at(i) else {};
                    if (try callWith(ctx, a0, a1, a2, scratch, re_scratch)) |v| {
                        out[i] = v;
                    } else {
                        out[i] = zeroOf(OutT);
                        if (comptime is_optional) out_valid.?[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
                    }
                }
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
                    const a0 = s0.at(idx);
                    const a1 = if (comptime arity_val >= 2) s1.at(idx) else {};
                    const a2 = if (comptime arity_val >= 3) s2.at(idx) else {};
                    if (try callWith(ctx, a0, a1, a2, scratch, re_scratch)) |v| {
                        out[idx] = v;
                    } else {
                        out[idx] = zeroOf(OutT);
                        if (comptime is_optional) out_valid.?[w] &= ~(@as(u64, 1) << bi);
                    }
                }
            }
        }
    };
}

const Sig1 = struct { type, type };
const Sig2 = struct { type, type, type };

/// Spread one `(ops, sigs, Family, mode)` declaration into typed `rule` entries at comptime.
fn family(
    comptime ops: []const OpId,
    comptime sigs: anytype,
    comptime Family: type,
    comptime mode: ExecMode,
) [ops.len * sigs.len]type {
    var out: [ops.len * sigs.len]type = undefined;
    var k: usize = 0;
    for (ops) |op| {
        for (sigs) |sig| {
            const S = @TypeOf(sig);
            if (S == Sig1) {
                const A0 = sig[0];
                const Out = sig[1];
                out[k] = rule(
                    Family.tag,
                    op,
                    Family.bind(op, A0, Out),
                    Family.kernel(op, A0, Out),
                    mode,
                    if (mode == .vector) Family.vec(op, A0, Out) else null,
                );
            } else if (S == Sig2) {
                const L = sig[0];
                const R = sig[1];
                const Out = sig[2];
                const op_arg = if (op == .bin) op.bin else op;
                out[k] = rule(
                    Family.tag,
                    op,
                    Family.bind(op_arg, L, R, Out),
                    Family.kernel(op_arg, L, R, Out),
                    mode,
                    if (mode == .vector) Family.vec(op_arg, L, R, Out) else null,
                );
            } else {
                @compileError("unsupported signature tuple: " ++ @typeName(S));
            }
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
// Rule definitions: Unary `.neg`, Binary Int / Double / Wide / DECIMAL
// ============================================================

fn isUnsigned64(m: c.Meaning) bool {
    return m == .int and m.int.bits == 64 and !m.int.signed;
}

inline fn allowedU64(op: Operand) bool {
    return !isUnsigned64(op.meaning) or op.from_agg;
}

pub fn meaningOfIntType(t: ast.IntType) c.Meaning {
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
    if (!allowedU64(l) or !allowedU64(r)) return null;
    if (l.int_lit == null or r.int_lit == null) {
        if (r.int_lit) |v| return if (lt.holds(v)) lt else ast.IntType.combine(lt, ast.IntType.ofValue(v));
        if (l.int_lit) |v| return if (rt.holds(v)) rt else ast.IntType.combine(ast.IntType.ofValue(v), rt);
    }
    return ast.IntType.combine(lt, rt);
}

// ---- Unary `.neg` ----

fn bindDoubleNeg(a: Operand) ?BindResult(void) {
    if (a.meaning != .float) return null;
    return .{ .meaning = c.Meaning.float64, .ctx = {} };
}

fn doubleNegKernel(_: void, x: f64) f64 {
    return -x;
}

const VecDoubleNeg = struct {
    pub fn run(_: void, s0: anytype, _: ?[]const u64, out: []f64) anyerror!void {
        runPureVec(.neg, ConstSrc(f64){ .val = 0 }, s0, out);
    }
};

fn bindIntNeg(a: Operand) ?BindResult(NarrowKind) {
    if (a.meaning != .int or a.meaning.lane() != .int) return null;
    const it = ast.IntType.ofMeaning(a.meaning) orelse return null;
    if (it == .i128 or it == .u64) return null;
    return .{ .meaning = meaningOfIntType(it), .ctx = NarrowKind.fromIntType(it) };
}

fn intNegKernel(kind: NarrowKind, x: i64) anyerror!i64 {
    const res, const ov = @subWithOverflow(@as(i64, 0), x);
    if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowSub;
    return res;
}

const VecIntNeg = struct {
    pub fn run(kind: NarrowKind, s0: anytype, active: ?[]const u64, out: []i64) anyerror!void {
        switch (kind) {
            inline else => |nk| try runCheckedVec(CheckedRule(.sub, nk), ConstSrc(i64){ .val = 0 }, s0, active, out),
        }
    }
};

fn bindWideNeg(a: Operand) ?BindResult(bool) {
    if (a.meaning != .int or !allowedU64(a) or a.meaning.lane() != .wide) return null;
    return .{ .meaning = if (isUnsigned64(a.meaning)) a.meaning else c.Meaning.int128, .ctx = isUnsigned64(a.meaning) };
}

fn wideNegKernel(is_u64: bool, x: i128) anyerror!i128 {
    if (is_u64) return if (x == 0) 0 else error.IntegerOverflowSub;
    return std.math.sub(i128, 0, x) catch error.IntegerOverflowSub;
}

/// A rule for one number that refuses only a few, all far from the usual ones. A loop that can end at any row takes the
/// rows one at a time. So all are worked out before anybody asks, or 64 at a time if not all are wanted, and only if one
/// of them must be refused does it matter which are wanted.
fn RarelyRefused(comptime T: type, comptime Ctx: type, comptime of: fn (Ctx, T) callconv(.@"inline") Checked(T), comptime refusal: anyerror) type {
    return struct {
        fn kernel(ctx: Ctx, x: T) anyerror!T {
            const y = of(ctx, x);
            return if (y.refused < 0) refusal else y.val;
        }

        /// Works out `to`, the rows from `first` on. Whether one of them must be refused.
        inline fn anyRefused(ctx: Ctx, from: anytype, first: usize, to: []T) bool {
            var refused: T = 0;
            for (to, first..) |*one, i| {
                const y = of(ctx, from.at(i));
                one.* = y.val;
                refused |= y.refused;
            }
            return refused < 0;
        }

        pub fn run(ctx: Ctx, from: anytype, active: ?[]const u64, out: []T) anyerror!void {
            if (active == null and !anyRefused(ctx, from, 0, out)) return;
            for (0..wordCount(out.len)) |w| {
                const to = out[w * 64 ..][0..@min(64, out.len - w * 64)];
                const wanted = if (active) |mask| mask[w] & fullMask(to.len) else fullMask(to.len);
                if (wanted == 0) {
                    @memset(to, 0);
                    continue;
                }
                if (!anyRefused(ctx, from, w * 64, to)) continue;
                var bits = wanted;
                while (bits != 0) : (bits &= bits - 1) _ = try kernel(ctx, from.at(w * 64 + @ctz(bits)));
            }
        }
    };
}

/// An answer, and a number that is negative if there is none.
fn Checked(comptime T: type) type {
    return struct { val: T, refused: T };
}

fn bindDecNeg(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if (a.meaning != .decimal or a.meaning.lane() != laneOf(T)) return null;
            return .{ .meaning = a.meaning, .ctx = {} };
        }
    }.f;
}

/// A file can hold any bits, whatever its type says, and the smallest number of a lane has no negative. Only that one is
/// refused. To refuse all numbers with more digits than the type has made `sum(-x)` 4 to 8 % slower.
fn DecNeg(comptime T: type) type {
    return RarelyRefused(T, void, struct {
        inline fn of(_: void, x: T) Checked(T) {
            const y = 0 -% x;
            return .{ .val = y, .refused = x & y };
        }
    }.of, error.DecimalOverflow);
}

fn DecAbs(comptime T: type) type {
    return RarelyRefused(T, void, struct {
        inline fn of(_: void, x: T) Checked(T) {
            const size = if (x < 0) 0 -% x else x;
            return .{ .val = size, .refused = size };
        }
    }.of, error.DecimalOverflow);
}

const DoubleNegFamily = struct {
    pub const tag: FamilyTag = .double;
    pub fn bind(comptime _: OpId, comptime _: type, comptime _: type) fn (Operand) ?BindResult(void) {
        return bindDoubleNeg;
    }
    pub fn kernel(comptime _: OpId, comptime _: type, comptime _: type) fn (void, f64) f64 {
        return doubleNegKernel;
    }
    pub fn vec(comptime _: OpId, comptime _: type, comptime _: type) type {
        return VecDoubleNeg;
    }
};

const IntNegFamily = struct {
    pub const tag: FamilyTag = .int;
    pub fn bind(comptime _: OpId, comptime _: type, comptime _: type) fn (Operand) ?BindResult(NarrowKind) {
        return bindIntNeg;
    }
    pub fn kernel(comptime _: OpId, comptime _: type, comptime _: type) fn (NarrowKind, i64) anyerror!i64 {
        return intNegKernel;
    }
    pub fn vec(comptime _: OpId, comptime _: type, comptime _: type) type {
        return VecIntNeg;
    }
};

const WideNegFamily = struct {
    pub const tag: FamilyTag = .wide;
    pub fn bind(comptime _: OpId, comptime _: type, comptime _: type) fn (Operand) ?BindResult(bool) {
        return bindWideNeg;
    }
    pub fn kernel(comptime _: OpId, comptime _: type, comptime _: type) fn (bool, i128) anyerror!i128 {
        return wideNegKernel;
    }
};

const DecNegFamily = struct {
    pub const tag: FamilyTag = .decimal;
    pub fn bind(comptime _: OpId, comptime T: type, comptime _: type) fn (Operand) ?BindResult(void) {
        return bindDecNeg(T);
    }
    pub fn kernel(comptime _: OpId, comptime T: type, comptime _: type) fn (void, T) anyerror!T {
        return DecNeg(T).kernel;
    }
    pub fn vec(comptime _: OpId, comptime T: type, comptime _: type) type {
        return DecNeg(T);
    }
};

// ---- Binary Int / Double / Wide / DECIMAL ----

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
            if (isUnsigned64(l.meaning) or isUnsigned64(r.meaning)) {
                if (op == .intdiv or op == .mod) return null;
                if (!allowedU64(l) or !allowedU64(r)) return null;
            }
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

fn floatRem(comptime T: type, x: T, y: T) T {
    const r = @rem(x, y);
    if (std.math.isNan(r) and !std.math.isNan(x) and !std.math.isNan(y)) return -std.math.nan(T);
    return r;
}

fn doubleFallibleKernel(comptime op: ast.Op, comptime L: type, comptime R: type) fn (void, L, R) anyerror!f64 {
    return struct {
        fn f(_: void, a: L, b: R) anyerror!f64 {
            const x = toF64(L, a);
            const y = toF64(R, b);
            return switch (op) {
                .intdiv => if (y == 0) error.DivisionByZero else x / y,
                .mod => floatRem(f64, x, y),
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

fn bindWide(comptime op: ast.Op) fn (Operand, Operand) ?BindResult(bool) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(bool) {
            if (l.meaning != .int or r.meaning != .int) return null;
            if (isUnsigned64(l.meaning) or isUnsigned64(r.meaning)) {
                if (op == .intdiv or op == .mod) return null;
                if (!allowedU64(l) or !allowedU64(r)) return null;
            }
            if (l.meaning.lane() != .wide and r.meaning.lane() != .wide) return null;
            const res_t = resolveArithInt(l, r) orelse return null;
            return .{ .meaning = meaningOfIntType(res_t), .ctx = res_t == .u64 };
        }
    }.f;
}

fn wideKernel(comptime op: ast.Op, comptime L: type, comptime R: type) fn (bool, L, R) anyerror!i128 {
    return struct {
        fn f(is_u64: bool, a_in: L, b_in: R) anyerror!i128 {
            const a: i128 = a_in;
            const b: i128 = b_in;
            return switch (op) {
                .add => blk: {
                    const res = std.math.add(i128, a, b) catch return error.IntegerOverflowAdd;
                    if (is_u64 and (res < 0 or res > std.math.maxInt(u64))) return error.IntegerOverflowAdd;
                    break :blk res;
                },
                .sub => blk: {
                    const res = std.math.sub(i128, a, b) catch return error.IntegerOverflowSub;
                    if (is_u64 and (res < 0 or res > std.math.maxInt(u64))) return error.IntegerOverflowSub;
                    break :blk res;
                },
                .mul => blk: {
                    const res = std.math.mul(i128, a, b) catch return error.IntegerOverflowMul;
                    if (is_u64 and (res < 0 or res > std.math.maxInt(u64))) return error.IntegerOverflowMul;
                    break :blk res;
                },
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
            if (i.bits == 64 and !i.signed) {
                break :blk if (op.from_agg) .{ .spec = ast.Dec.ofInt(20), .check_38 = false } else null;
            }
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
    pub fn bind(comptime op: ast.Op, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand) ?BindResult(bool) {
        return bindWide(op);
    }
    pub fn kernel(comptime op: ast.Op, comptime L: type, comptime R: type, comptime _: type) fn (bool, L, R) anyerror!i128 {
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
    pub fn vec(comptime op: ast.Op, comptime L: type, comptime R: type, comptime Out: type) type {
        return vecDec(op, L, R, Out, DecAddCtx, decAddSub(op, L, R, Out));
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
    pub fn vec(comptime _: ast.Op, comptime L: type, comptime R: type, comptime Out: type) type {
        return vecDec(.mul, L, R, Out, DecMulCtx, decMul(L, R, Out));
    }
};

/// `+ - *` of decimals, a block of rows at a time. If the largest numbers in it are small enough, no row's result can be
/// out of bounds, and all are worked out in 64 bits without asking. Every lane counts for that, also one that isn't
/// wanted, so it's only done where many are. Otherwise each wanted row is checked by itself, and the first one that fails is the one that is told.
fn vecDec(
    comptime op: ast.Op,
    comptime L: type,
    comptime R: type,
    comptime Out: type,
    comptime Ctx: type,
    comptime kernel: fn (Ctx, L, R) anyerror!Out,
) type {
    return struct {
        pub fn run(ctx: Ctx, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []Out) anyerror!void {
            var from: usize = 0;
            while (from < out.len) : (from += gather_chunk) {
                const n = @min(gather_chunk, out.len - from);
                const small: Small = if (areMany(active, from, n)) howSmall(ctx, lhs, rhs, from, n) else .no;
                if (small != .no) {
                    shapes.mark(.eval_decimal_small, n);
                    if (small == .very) shapes.mark(.eval_decimal_half, n);
                    quick(ctx, lhs, rhs, small, from, out[from..][0..n]);
                } else for (from / 64..(from + n + 63) / 64) |w| {
                    const base = w * 64;
                    const rem = @min(64, out.len - base);
                    var bits = if (active) |mask| mask[w] else fullMask(rem);
                    if (bits != fullMask(rem)) @memset(out[base..][0..rem], 0);
                    while (bits != 0) : (bits &= bits - 1) {
                        const i = base + @ctz(bits);
                        out[i] = try kernel(ctx, lhs.at(i), rhs.at(i));
                    }
                }
            }
        }

        /// Of a few rows each is checked sooner than the whole block is looked at.
        fn areMany(active: ?[]const u64, from: usize, n: usize) bool {
            var wanted: usize = 0;
            for ((active orelse return true)[from / 64 .. (from + n + 63) / 64]) |word| wanted += @popCount(word);
            return wanted >= n / 8;
        }

        /// Whether no row of a block can be too large, and whether both factors of each have 32 bits at most.
        const Small = enum { no, yes, very };

        fn howSmall(ctx: Ctx, lhs: anytype, rhs: anytype, from: usize, n: usize) Small {
            const l = mostOf(L, lhs, from, n) orelse return .no;
            const r = mostOf(R, rhs, from, n) orelse return .no;
            if (op == .mul) {
                if (l >= ctx.l_bound or r >= ctx.r_bound or l * r >= ctx.bound) return .no;
                return if (l <= 1 << 31 and r <= 1 << 31) .very else .yes;
            }
            const x = std.math.mul(u128, l, @intCast(ctx.l_factor)) catch return .no;
            const y = std.math.mul(u128, r, @intCast(ctx.r_factor)) catch return .no;
            // So the two together are below 2^63, and each of them and of the factors is too.
            if (x >= 1 << 62 or y >= 1 << 62) return .no;
            return if (x < ctx.l_bound and y < ctx.r_bound and x + y < ctx.bound) .yes else .no;
        }

        fn quick(ctx: Ctx, lhs: anytype, rhs: anytype, small: Small, all_from: usize, all: []Out) void {
            var from = all_from;
            var out = all;
            if (op == .mul) {
                // One instruction makes four products of such factors, and none makes even two of larger ones.
                if (small == .very) while (out.len >= 8) {
                    const x: @Vector(8, i32) = @truncate(lowHalves(L, lhs, from));
                    const y: @Vector(8, i32) = @truncate(lowHalves(R, rhs, from));
                    putWide(Out, out[0..8], @as(@Vector(8, i64), x) * @as(@Vector(8, i64), y));
                    from += 8;
                    out = out[8..];
                };
                for (out, from..) |*to, i| {
                    const x: i64 = @truncate(lhs.at(i));
                    const y: i64 = @truncate(rhs.at(i));
                    to.* = if (Out == i64) x *% y else std.math.mulWide(i64, x, y);
                }
            } else if (ctx.l_factor == 1 and ctx.r_factor == 1) {
                for (out, from..) |*to, i| to.* = both(@truncate(lhs.at(i)), @truncate(rhs.at(i)));
            } else {
                const l: i64 = @intCast(ctx.l_factor);
                const r: i64 = @intCast(ctx.r_factor);
                for (out, from..) |*to, i| to.* = both(l *% @as(i64, @truncate(lhs.at(i))), r *% @as(i64, @truncate(rhs.at(i))));
            }
        }

        inline fn both(x: i64, y: i64) i64 {
            return if (op == .add) x +% y else x -% y;
        }
    };
}

/// The lower 64 bits of eight rows from `at` on.
inline fn lowHalves(comptime T: type, from: anytype, at: usize) @Vector(8, i64) {
    if (@TypeOf(from) == ConstSrc(T)) return @splat(@truncate(from.val));
    if (T == i64) return from.vals[at..][0..8].*;
    return halves(from.vals[at..][0..8], 0);
}

/// The lower (0) or the upper (1) 64 bits of eight wide numbers. Taken as whole numbers, each would go through two
/// registers of its own.
inline fn halves(from: *const [8]i128, comptime half: comptime_int) @Vector(8, i64) {
    const words: @Vector(16, i64) = @bitCast(from.*);
    const at = comptime at: {
        const first = if (builtin.cpu.arch.endian() == .little) half else 1 - half;
        break :at @Vector(8, i32){ 0, 2, 4, 6, 8, 10, 12, 14 } + @as(@Vector(8, i32), @splat(first));
    };
    return @shuffle(i64, words, undefined, at);
}

inline fn putWide(comptime T: type, to: *[8]T, from: @Vector(8, i64)) void {
    if (T == i64) {
        to.* = from;
        return;
    }
    const signs = from >> @as(@Vector(8, u6), @splat(63));
    const pairs = if (builtin.cpu.arch.endian() == .little) .{ from, signs } else .{ signs, from };
    to.* = @bitCast(std.simd.interlace(pairs));
}

/// A power of two that no number of these rows is further from zero than. Null if one doesn't fit in 64 bits.
fn mostOf(comptime T: type, from: anytype, first: usize, n: usize) ?u128 {
    const Some = @Vector(8, i64);
    const sign: @Vector(8, u6) = @splat(63);
    var bits: u64 = 0;
    if (@TypeOf(from) == ConstSrc(T)) {
        const x = std.math.cast(i64, from.val) orelse return null;
        bits = @bitCast(x ^ (x >> 63));
    } else {
        const values = from.vals[first..][0..n];
        var all: Some = @splat(0);
        var above: Some = @splat(0);
        var i: usize = 0;
        while (i + 8 <= n) : (i += 8) {
            const x: Some = if (T == i128) halves(values[i..][0..8], 0) else values[i..][0..8].*;
            all |= x ^ (x >> sign);
            if (T == i128) above |= halves(values[i..][0..8], 1) ^ (x >> sign);
        }
        bits = @bitCast(@reduce(.Or, all));
        if (@reduce(.Or, above) != 0) return null;
        for (values[i..]) |value| {
            const x = std.math.cast(i64, value) orelse return null;
            bits |= @bitCast(x ^ (x >> 63));
        }
    }
    return @as(u128, 1) << @intCast(64 - @clz(bits));
}

// ---- DECIMAL % (exact DECIMAL when `Dec.mod` fits 38 digits) ----

fn bindDecMod(comptime Out: type) fn (Operand, Operand) ?BindResult(DecAddCtx) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(DecAddCtx) {
            if (l.meaning != .decimal and r.meaning != .decimal) return null;
            if (isUnsigned64(l.meaning) or isUnsigned64(r.meaning)) return null;
            const ls = decSpecOf(l) orelse return null;
            const rs = decSpecOf(r) orelse return null;
            const res = ast.Dec.mod(ls.spec, rs.spec) orelse return null;
            const res_m: c.Meaning = .{ .decimal = .{ .precision = res.precision, .scale = @intCast(res.scale) } };
            if (res_m.lane() != laneOf(Out)) return null;
            const pow10_38: u128 = @intCast(ast.pow10(ast.Dec.max_precision));
            return .{
                .meaning = res_m,
                .ctx = .{
                    .l_factor = ast.pow10(res.scale - ls.spec.scale),
                    .r_factor = ast.pow10(res.scale - rs.spec.scale),
                    .l_bound = if (ls.check_38) pow10_38 else std.math.maxInt(u128),
                    .r_bound = if (rs.check_38) pow10_38 else std.math.maxInt(u128),
                    .bound = @intCast(res.bound()),
                },
            };
        }
    }.f;
}

fn decMod(comptime L: type, comptime R: type, comptime Out: type) fn (DecAddCtx, L, R) anyerror!Out {
    return struct {
        fn f(ctx: DecAddCtx, a: L, b: R) anyerror!Out {
            const la = std.math.mul(i128, @as(i128, a), ctx.l_factor) catch return error.DecimalOverflow;
            if (@abs(la) >= ctx.l_bound) return error.DecimalOverflow;
            const rb = std.math.mul(i128, @as(i128, b), ctx.r_factor) catch return error.DecimalOverflow;
            if (@abs(rb) >= ctx.r_bound) return error.DecimalOverflow;
            if (rb == 0) return error.DivisionByZero;
            // The smallest number divided by -1 has no quotient, but it has a remainder.
            if (rb == -1) return 0;
            const rem = @rem(la, rb);
            return @intCast(rem);
        }
    }.f;
}

const DecModFamily = struct {
    pub const tag: FamilyTag = .decimal;
    pub fn bind(comptime _: ast.Op, comptime _: type, comptime _: type, comptime Out: type) fn (Operand, Operand) ?BindResult(DecAddCtx) {
        return bindDecMod(Out);
    }
    pub fn kernel(comptime _: ast.Op, comptime L: type, comptime R: type, comptime Out: type) fn (DecAddCtx, L, R) anyerror!Out {
        return decMod(L, R, Out);
    }
};

// ---- Shared DECIMAL-to-DOUBLE binary ops (`DECIMAL op DOUBLE`, `DECIMAL / //`, overflowing `DECIMAL %`) ----

const DecFloatCtx = struct {
    op: ast.Op,
    l_scale: u8,
    r_scale: u8,
    l_dec: bool,
    r_dec: bool,
};

fn isPlainNum(m: c.Meaning) bool {
    if (isUnsigned64(m)) return false;
    return m == .int or m == .float or m == .decimal;
}

fn bindDecFloat(l: Operand, r: Operand, extra: CallExtra) ?BindResult(DecFloatCtx) {
    if (l.meaning != .decimal and r.meaning != .decimal) return null;
    const op = switch (extra) {
        .bin_op => |o| o,
        else => return null,
    };
    const has_u64 = isUnsigned64(l.meaning) or isUnsigned64(r.meaning);
    if (has_u64) {
        if (op == .intdiv or op == .mod) return null;
        if (!allowedU64(l) or !allowedU64(r)) return null;
    } else if (!isPlainNum(l.meaning) or !isPlainNum(r.meaning)) {
        return null;
    }
    if (l.meaning != .int and l.meaning != .float and l.meaning != .decimal) return null;
    if (r.meaning != .int and r.meaning != .float and r.meaning != .decimal) return null;
    const valid = switch (op) {
        .div, .intdiv => true,
        .add, .sub, .mul => l.meaning == .float or r.meaning == .float,
        .mod => blk: {
            if (l.meaning == .float or r.meaning == .float) break :blk true;
            const ls = decSpecOf(l) orelse break :blk false;
            const rs = decSpecOf(r) orelse break :blk false;
            break :blk ast.Dec.mod(ls.spec, rs.spec) == null;
        },
        .concat, .neg => false,
    };
    if (!valid) return null;
    return .{
        .meaning = c.Meaning.float64,
        .ctx = .{
            .op = op,
            .l_scale = if (l.meaning == .decimal) @intCast(l.meaning.decimal.scale) else 0,
            .r_scale = if (r.meaning == .decimal) @intCast(r.meaning.decimal.scale) else 0,
            .l_dec = l.meaning == .decimal,
            .r_dec = r.meaning == .decimal,
        },
    };
}

inline fn numToF64(comptime T: type, v: T, is_dec: bool, scale: u8) f64 {
    if (T == f64) return v;
    if (is_dec) return ast.decimalToDouble(v, scale);
    return @floatFromInt(v);
}

fn decFloatKernel(comptime L: type, comptime R: type) fn (DecFloatCtx, L, R) anyerror!f64 {
    return struct {
        fn f(ctx: DecFloatCtx, a_raw: L, b_raw: R) anyerror!f64 {
            const a = numToF64(L, a_raw, ctx.l_dec, ctx.l_scale);
            const b = numToF64(R, b_raw, ctx.r_dec, ctx.r_scale);
            return switch (ctx.op) {
                .add => a + b,
                .sub => a - b,
                .mul => a * b,
                .div => a / b,
                .intdiv => if (b == 0) error.DivisionByZero else a / b,
                .mod => floatRem(f64, a, b),
                .concat, .neg => unreachable,
            };
        }
    }.f;
}

const DecFloatFamily = struct {
    pub const tag: FamilyTag = .decimal;
    pub fn bind(comptime _: OpId, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand, CallExtra) ?BindResult(DecFloatCtx) {
        return bindDecFloat;
    }
    pub fn kernel(comptime _: OpId, comptime L: type, comptime R: type, comptime _: type) fn (DecFloatCtx, L, R) anyerror!f64 {
        return decFloatKernel(L, R);
    }
};

// ---- Numeric Functions: ABS, FLOOR, CEIL, TRUNC, ROUND, SQRT, SIGN, MathFn ----

fn bindAbsInt(a: Operand) ?BindResult(NarrowKind) {
    if (a.meaning != .int or a.meaning.lane() != .int) return null;
    const it = ast.IntType.ofMeaning(a.meaning) orelse return null;
    if (it == .i128 or it == .u64) return null;
    return .{ .meaning = meaningOfIntType(it), .ctx = NarrowKind.fromIntType(it) };
}

fn absIntKernel(kind: NarrowKind, x: i64) anyerror!i64 {
    if (x >= 0) return x;
    const m = std.math.negate(x) catch return error.IntegerOverflowAbs;
    if (m < kind.minVal() or m > kind.maxVal()) return error.IntegerOverflowAbs;
    return m;
}

fn bindAbsWide(a: Operand) ?BindResult(void) {
    if (a.meaning != .int or !allowedU64(a) or a.meaning.lane() != .wide) return null;
    return .{ .meaning = if (isUnsigned64(a.meaning)) a.meaning else c.Meaning.int128, .ctx = {} };
}

fn absWideKernel(_: void, x: i128) anyerror!i128 {
    if (x >= 0) return x;
    return std.math.negate(x) catch error.IntegerOverflowAbs;
}

fn bindAbsFloat(a: Operand) ?BindResult(void) {
    if (a.meaning != .float) return null;
    return .{ .meaning = if (a.meaning.float == .f32) c.Meaning.float32 else c.Meaning.float64, .ctx = {} };
}

fn absFloatKernel(_: void, x: f64) f64 {
    return @abs(x);
}

fn bindAbsDec(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if (a.meaning != .decimal or a.meaning.lane() != laneOf(T)) return null;
            return .{ .meaning = a.meaning, .ctx = {} };
        }
    }.f;
}

const DecRoundCtx = struct {
    scale: u8,
    out_precision: u8,
    digits: i32 = 0,
};

fn bindFloorCeilFloat(a: Operand) ?BindResult(void) {
    if (a.meaning != .float) return null;
    return .{ .meaning = if (a.meaning.float == .f32) c.Meaning.float32 else c.Meaning.float64, .ctx = {} };
}

fn bindFloorCeilInt(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if (a.meaning != .int or isUnsigned64(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{ .meaning = c.Meaning.float64, .ctx = {} };
        }
    }.f;
}

fn floorCeilIntKernel(comptime T: type) fn (void, T) f64 {
    return struct {
        fn f(_: void, x: T) f64 {
            return @floatFromInt(x);
        }
    }.f;
}

fn bindFloorCeilTruncDec(comptime T: type) fn (Operand) ?BindResult(DecRoundCtx) {
    return struct {
        fn f(a: Operand) ?BindResult(DecRoundCtx) {
            if (a.meaning != .decimal or a.meaning.lane() != laneOf(T)) return null;
            const d = a.meaning.decimal;
            return .{
                .meaning = .{ .decimal = .{ .precision = d.precision, .scale = 0 } },
                .ctx = .{ .scale = @intCast(d.scale), .out_precision = d.precision },
            };
        }
    }.f;
}

fn floorDecKernel(comptime T: type) fn (DecRoundCtx, T) anyerror!T {
    return struct {
        fn f(ctx: DecRoundCtx, x: T) anyerror!T {
            const r = @divFloor(@as(i128, x), ast.pow10(ctx.scale));
            if (@abs(r) >= @as(u128, @intCast(ast.pow10(ctx.out_precision)))) return error.DecimalOverflow;
            return @intCast(r);
        }
    }.f;
}

fn ceilDecKernel(comptime T: type) fn (DecRoundCtx, T) anyerror!T {
    return struct {
        fn f(ctx: DecRoundCtx, x: T) anyerror!T {
            const by = ast.pow10(ctx.scale);
            const whole = @divTrunc(@as(i128, x), by);
            const r = whole + @intFromBool(whole * by < x);
            if (@abs(r) >= @as(u128, @intCast(ast.pow10(ctx.out_precision)))) return error.DecimalOverflow;
            return @intCast(r);
        }
    }.f;
}

fn truncDecKernel(comptime T: type) fn (DecRoundCtx, T) anyerror!T {
    return struct {
        fn f(ctx: DecRoundCtx, x: T) anyerror!T {
            const r = @divTrunc(@as(i128, x), ast.pow10(ctx.scale));
            if (@abs(r) >= @as(u128, @intCast(ast.pow10(ctx.out_precision)))) return error.DecimalOverflow;
            return @intCast(r);
        }
    }.f;
}

fn floorFloatKernel(_: void, x: f64) f64 {
    return @floor(x);
}

fn ceilFloatKernel(_: void, x: f64) f64 {
    return @ceil(x);
}

fn bindTruncFloat(a: Operand) ?BindResult(void) {
    if (a.meaning != .float) return null;
    return .{ .meaning = c.Meaning.float64, .ctx = {} };
}

fn truncFloatKernel(_: void, x: f64) f64 {
    return @trunc(x);
}

fn bindIntId(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if (a.meaning != .int or isUnsigned64(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{ .meaning = a.meaning, .ctx = {} };
        }
    }.f;
}

fn intIdKernel(comptime T: type) fn (void, T) T {
    return struct {
        fn f(_: void, x: T) T {
            return x;
        }
    }.f;
}

const IntRoundCtx = struct {
    kind: ast.IntType,
    digits: i32,
};

fn bindRoundInt(comptime T: type) fn (Operand, CallExtra) ?BindResult(IntRoundCtx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(IntRoundCtx) {
            const digits = switch (extra) {
                .round_digits => |d| d,
                else => return null,
            };
            if (a.meaning != .int or a.meaning.lane() != laneOf(T)) return null;
            if (isUnsigned64(a.meaning) and !a.from_agg) return null;
            if (digits < 0 and !a.from_agg) return null;
            const kind = ast.IntType.ofMeaning(a.meaning) orelse return null;
            return .{ .meaning = a.meaning, .ctx = .{ .kind = kind, .digits = digits } };
        }
    }.f;
}

fn roundIntKernel(comptime T: type) fn (IntRoundCtx, T) anyerror!T {
    return struct {
        fn f(ctx: IntRoundCtx, x: T) anyerror!T {
            if (ctx.digits >= 0) return x;
            const r = ast.roundDecimal(@as(i128, x), 0, ctx.digits) catch return error.IntegerOverflowRound;
            if (!ctx.kind.holds(r)) return error.IntegerOverflowRound;
            return @intCast(r);
        }
    }.f;
}

fn bindRoundFloat(a: Operand, extra: CallExtra) ?BindResult(i32) {
    const digits = switch (extra) {
        .round_digits => |d| d,
        else => return null,
    };
    if (a.meaning != .float) return null;
    return .{
        .meaning = c.Meaning.float64,
        .ctx = digits,
    };
}

fn roundFloatKernel(digits: i32, x: f64) f64 {
    return ast.roundDouble(x, digits);
}

fn bindRoundDec(comptime In: type, comptime Out: type) fn (Operand, CallExtra) ?BindResult(DecRoundCtx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(DecRoundCtx) {
            const digits = switch (extra) {
                .round_digits => |d| d,
                else => return null,
            };
            if (a.meaning != .decimal or a.meaning.lane() != laneOf(In)) return null;
            const d = a.meaning.decimal;
            const spec: ast.Dec = .{ .precision = d.precision, .scale = @intCast(d.scale) };
            const out_spec = ast.roundedDec(spec, digits);
            const out_m: c.Meaning = .{ .decimal = .{ .precision = out_spec.precision, .scale = @intCast(out_spec.scale) } };
            if (out_m.lane() != laneOf(Out)) return null;
            return .{
                .meaning = out_m,
                .ctx = .{ .scale = spec.scale, .out_precision = out_spec.precision, .digits = digits },
            };
        }
    }.f;
}

fn roundDecKernel(comptime In: type, comptime Out: type) fn (DecRoundCtx, In) anyerror!Out {
    return struct {
        fn f(ctx: DecRoundCtx, x: In) anyerror!Out {
            const r = try ast.roundDecimal(x, ctx.scale, ctx.digits);
            if (@abs(r) >= @as(u128, @intCast(ast.pow10(ctx.out_precision)))) return error.DecimalOverflow;
            return @intCast(r);
        }
    }.f;
}

const NumScaleCtx = struct { scale: u8, is_dec: bool };

fn bindSqrt(comptime T: type) fn (Operand) ?BindResult(NumScaleCtx) {
    return struct {
        fn f(a: Operand) ?BindResult(NumScaleCtx) {
            if (!isPlainNum(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{
                .meaning = c.Meaning.float64,
                .ctx = .{
                    .scale = if (a.meaning == .decimal) @intCast(a.meaning.decimal.scale) else 0,
                    .is_dec = a.meaning == .decimal,
                },
            };
        }
    }.f;
}

fn sqrtKernel(comptime T: type) fn (NumScaleCtx, T) f64 {
    return struct {
        fn f(ctx: NumScaleCtx, x: T) f64 {
            return @sqrt(numToF64(T, x, ctx.is_dec, ctx.scale));
        }
    }.f;
}

fn bindSign(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if (!isPlainNum(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{ .meaning = c.Meaning.int8, .ctx = {} };
        }
    }.f;
}

fn signKernel(comptime T: type) fn (void, T) i64 {
    return struct {
        fn f(_: void, x: T) i64 {
            return if (x > 0) 1 else if (x < 0) -1 else 0;
        }
    }.f;
}

fn bindIsnan(comptime T: type) fn (Operand) ?BindResult(void) {
    return struct {
        fn f(a: Operand) ?BindResult(void) {
            if ((a.meaning != .int and a.meaning != .float and a.meaning != .decimal) or a.meaning.lane() != laneOf(T))
                return null;
            return .{ .meaning = .boolean, .ctx = {} };
        }
    }.f;
}

fn isnanKernel(comptime T: type) fn (void, T) bool {
    return struct {
        fn f(_: void, x: T) bool {
            return if (comptime T == f64) std.math.isNan(x) else false;
        }
    }.f;
}

const libm = struct {
    extern "c" fn cbrt(x: f64) f64;
    extern "c" fn asin(x: f64) f64;
    extern "c" fn acos(x: f64) f64;
    extern "c" fn atan(x: f64) f64;
    extern "c" fn sinh(x: f64) f64;
    extern "c" fn cosh(x: f64) f64;
    extern "c" fn tanh(x: f64) f64;
    extern "c" fn atan2(y: f64, x: f64) f64;
};

const Math1Ctx = struct { fn_id: ast.MathFn, scale: u8, is_dec: bool };

fn bindMath1(comptime T: type) fn (Operand, CallExtra) ?BindResult(Math1Ctx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(Math1Ctx) {
            const mf = switch (extra) {
                .math_fn => |m| m,
                else => return null,
            };
            if (mf.arity() != 1) return null;
            if (!isPlainNum(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{
                .meaning = c.Meaning.float64,
                .ctx = .{
                    .fn_id = mf,
                    .scale = if (a.meaning == .decimal) @intCast(a.meaning.decimal.scale) else 0,
                    .is_dec = a.meaning == .decimal,
                },
            };
        }
    }.f;
}

fn math1Kernel(comptime T: type) fn (Math1Ctx, T) f64 {
    return struct {
        fn f(ctx: Math1Ctx, x_raw: T) f64 {
            const x = numToF64(T, x_raw, ctx.is_dec, ctx.scale);
            return switch (ctx.fn_id) {
                .cbrt => libm.cbrt(x),
                .asin => libm.asin(x),
                .acos => libm.acos(x),
                .atan => libm.atan(x),
                .sinh => libm.sinh(x),
                .cosh => libm.cosh(x),
                .tanh => libm.tanh(x),
                .degrees => x * (180.0 / std.math.pi),
                .radians => x * (std.math.pi / 180.0),
                .atan2 => unreachable,
            };
        }
    }.f;
}

const Math2Ctx = struct { l_scale: u8, r_scale: u8, l_dec: bool, r_dec: bool };

fn bindMath2(l: Operand, r: Operand, extra: CallExtra) ?BindResult(Math2Ctx) {
    const mf = switch (extra) {
        .math_fn => |m| m,
        else => return null,
    };
    if (mf != .atan2) return null;
    if (!isPlainNum(l.meaning) or !isPlainNum(r.meaning)) return null;
    return .{
        .meaning = c.Meaning.float64,
        .ctx = .{
            .l_scale = if (l.meaning == .decimal) @intCast(l.meaning.decimal.scale) else 0,
            .r_scale = if (r.meaning == .decimal) @intCast(r.meaning.decimal.scale) else 0,
            .l_dec = l.meaning == .decimal,
            .r_dec = r.meaning == .decimal,
        },
    };
}

fn math2Kernel(comptime L: type, comptime R: type) fn (Math2Ctx, L, R) f64 {
    return struct {
        fn f(ctx: Math2Ctx, a_raw: L, b_raw: R) f64 {
            const y = numToF64(L, a_raw, ctx.l_dec, ctx.l_scale);
            const x = numToF64(R, b_raw, ctx.r_dec, ctx.r_scale);
            return libm.atan2(y, x);
        }
    }.f;
}

const Math2Family = struct {
    pub const tag: FamilyTag = .double;
    pub fn bind(comptime _: OpId, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand, CallExtra) ?BindResult(Math2Ctx) {
        return bindMath2;
    }
    pub fn kernel(comptime _: OpId, comptime L: type, comptime R: type, comptime _: type) fn (Math2Ctx, L, R) f64 {
        return math2Kernel(L, R);
    }
};

// ============================================================
// CAST / TRY_CAST rules (int, double, decimal, temporal, bool, text)
// ============================================================

fn roundHalfEven(x: f64) f64 {
    const t = @trunc(x);
    if (@abs(x - t) != 0.5) return @round(x);
    return if (@mod(t, 2) == 0) t else @round(x);
}

fn divRoundHalfAway(v: i128, d: i128) i128 {
    const q = @divTrunc(v, d);
    const r = @rem(v, d);
    if (@as(u128, @abs(r)) * 2 < @as(u128, @intCast(d))) return q;
    return if (v < 0) q - 1 else q + 1;
}

fn doubleToIntChecked(target: ast.IntType, x: f64) ?i64 {
    if (!std.math.isFinite(x)) return null;
    const r = roundHalfEven(x);
    const low: f64 = @floatFromInt(target.minValue());
    const high: f64 = @floatFromInt(target.maxValue() + 1);
    if (!(r >= low and r < high)) return null;
    return @intFromFloat(r);
}

const CastIntCtx = struct {
    target: ast.IntType,
    scale: u8 = 0,
    is_dec: bool = false,
    lenient: bool = false,
};

fn bindCastIntNum(comptime T: type) fn (Operand, CallExtra) ?BindResult(CastIntCtx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(CastIntCtx) {
            const ci = switch (extra) {
                .cast_int => |v| v,
                else => return null,
            };
            if (ci.target != .i8 and ci.target != .i16 and ci.target != .i32 and ci.target != .i64) return null;
            if (!isPlainNum(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{
                .meaning = meaningOfIntType(ci.target),
                .ctx = .{
                    .target = ci.target,
                    .scale = if (a.meaning == .decimal) @intCast(a.meaning.decimal.scale) else 0,
                    .is_dec = a.meaning == .decimal,
                    .lenient = ci.lenient,
                },
            };
        }
    }.f;
}

fn castIntNumKernel(comptime T: type) fn (CastIntCtx, T) anyerror!?i64 {
    return struct {
        fn f(ctx: CastIntCtx, x: T) anyerror!?i64 {
            if (T == f64) {
                if (doubleToIntChecked(ctx.target, x)) |v| return v;
                return if (ctx.lenient) null else error.ConversionOutOfRange;
            }
            const q: i128 = if (ctx.is_dec) divRoundHalfAway(x, ast.pow10(ctx.scale)) else x;
            if (ctx.target.holds(q)) return @intCast(q);
            return if (ctx.lenient) null else error.ConversionOutOfRange;
        }
    }.f;
}

fn bindCastIntText(a: Operand, extra: CallExtra) ?BindResult(CastIntCtx) {
    const ci = switch (extra) {
        .cast_int => |v| v,
        else => return null,
    };
    if (ci.target != .i8 and ci.target != .i16 and ci.target != .i32 and ci.target != .i64) return null;
    if (!a.meaning.isText()) return null;
    return .{
        .meaning = meaningOfIntType(ci.target),
        .ctx = .{ .target = ci.target, .lenient = ci.lenient },
    };
}

fn castIntTextKernel(ctx: CastIntCtx, s: c.Text) anyerror!?i64 {
    if (text_cast.parseInt(s)) |v| {
        if (ctx.target.holds(v)) return v;
    }
    return if (ctx.lenient) null else error.ConversionInvalid;
}

const CastDoubleCtx = struct {
    scale: u8 = 0,
    is_dec: bool = false,
    lenient: bool = false,
};

fn bindCastDoubleNum(comptime T: type) fn (Operand, CallExtra) ?BindResult(CastDoubleCtx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(CastDoubleCtx) {
            const cd = switch (extra) {
                .cast_double => |v| v,
                else => return null,
            };
            if (!isPlainNum(a.meaning) or a.meaning.lane() != laneOf(T)) return null;
            return .{
                .meaning = c.Meaning.float64,
                .ctx = .{
                    .scale = if (a.meaning == .decimal) @intCast(a.meaning.decimal.scale) else 0,
                    .is_dec = a.meaning == .decimal,
                    .lenient = cd.lenient,
                },
            };
        }
    }.f;
}

fn castDoubleNumKernel(comptime T: type) fn (CastDoubleCtx, T) f64 {
    return struct {
        fn f(ctx: CastDoubleCtx, x: T) f64 {
            return numToF64(T, x, ctx.is_dec, ctx.scale);
        }
    }.f;
}

fn bindCastDoubleText(a: Operand, extra: CallExtra) ?BindResult(CastDoubleCtx) {
    const cd = switch (extra) {
        .cast_double => |v| v,
        else => return null,
    };
    if (!a.meaning.isText()) return null;
    return .{
        .meaning = c.Meaning.float64,
        .ctx = .{ .lenient = cd.lenient },
    };
}

fn castDoubleTextKernel(ctx: CastDoubleCtx, s: c.Text, scratch: std.mem.Allocator) anyerror!?f64 {
    var digits: std.ArrayList(u8) = .empty;
    defer digits.deinit(scratch);
    // Pre-reserve so OutOfMemory propagates cleanly instead of collapsing into parse failure.
    try digits.ensureTotalCapacity(scratch, s.len + 4);
    if (text_cast.parseDouble(&digits, scratch, s)) |v| return v;
    return if (ctx.lenient) null else error.ConversionInvalid;
}

const CastDecCtx = struct {
    src_scale: u8,
    dst_precision: u8,
    dst_scale: u8,
    lenient: bool,
};

fn bindCastDec(comptime In: type, comptime Out: type) fn (Operand, CallExtra) ?BindResult(CastDecCtx) {
    return struct {
        fn f(a: Operand, extra: CallExtra) ?BindResult(CastDecCtx) {
            const cd = switch (extra) {
                .cast_dec => |v| v,
                else => return null,
            };
            const m = a.meaning;
            // Unlike other operators, CAST(x AS DECIMAL(p, s)) accepts UINT64 (stored as exact non-negative i128 in `.wide`).
            const ok = (m == .int or m == .float or m == .decimal) and m.lane() == laneOf(In);
            if (!ok) return null;
            const out_m: c.Meaning = .{ .decimal = .{ .precision = cd.dec.precision, .scale = @intCast(cd.dec.scale) } };
            if (out_m.lane() != laneOf(Out)) return null;
            return .{
                .meaning = out_m,
                .ctx = .{
                    .src_scale = if (m == .decimal) @intCast(m.decimal.scale) else 0,
                    .dst_precision = cd.dec.precision,
                    .dst_scale = cd.dec.scale,
                    .lenient = cd.lenient,
                },
            };
        }
    }.f;
}

fn castDecKernel(comptime In: type, comptime Out: type) fn (CastDecCtx, In) anyerror!?Out {
    return struct {
        fn f(ctx: CastDecCtx, x: In) anyerror!?Out {
            if (In == f64) {
                const factor = ast.double_powers_of_ten[ctx.dst_scale];
                const bound = ast.double_powers_of_ten[ctx.dst_precision];
                const scaled = @round(x * factor);
                if (@abs(scaled) < bound) {
                    const wide: i128 = @intFromFloat(scaled);
                    return @intCast(wide);
                }
                return if (ctx.lenient) null else error.ConversionOutOfRange;
            }
            const raw: i128 = x;
            const scaled: ?i128 = if (ctx.dst_scale >= ctx.src_scale)
                std.math.mul(i128, raw, ast.pow10(ctx.dst_scale - ctx.src_scale)) catch null
            else
                divRoundHalfAway(raw, ast.pow10(ctx.src_scale - ctx.dst_scale));
            const bound: u128 = @intCast(ast.pow10(ctx.dst_precision));
            if (scaled != null and @abs(scaled.?) < bound) return @intCast(scaled.?);
            return if (ctx.lenient) null else error.ConversionOutOfRange;
        }
    }.f;
}

const CastTemporalCtx = struct {
    src_unit: ast.Temporal,
    src_utc: bool,
    to_date: bool,
    lenient: bool,
};

const TemporalInfo = struct { unit: ast.Temporal, utc: bool };

fn temporalOfMeaning(m: c.Meaning) ?TemporalInfo {
    return switch (m) {
        .date => .{ .unit = .date, .utc = false },
        .timestamp => |cl| .{
            .unit = switch (cl.unit) {
                .millis => .ts_ms,
                .micros => .ts_us,
                .nanos => .ts_ns,
            },
            .utc = cl.utc,
        },
        .time => |cl| .{
            .unit = switch (cl.unit) {
                .millis => .time_ms,
                .micros => .time_us,
                .nanos => .time_ns,
            },
            .utc = cl.utc,
        },
        else => null,
    };
}

fn bindCastTemporalI64(a: Operand, extra: CallExtra) ?BindResult(CastTemporalCtx) {
    const ct = switch (extra) {
        .cast_temporal => |v| v,
        else => return null,
    };
    const tinfo = temporalOfMeaning(a.meaning) orelse return null;
    if (tinfo.unit.isTimeOfDay()) return null;
    // TIMESTAMPTZ_NS casts to DATE but not to TIMESTAMP.
    if (!ct.to_date and tinfo.unit == .ts_ns and tinfo.utc) return null;
    return .{
        .meaning = if (ct.to_date) .date else .{ .timestamp = .{ .unit = .micros, .utc = false } },
        .ctx = .{ .src_unit = tinfo.unit, .src_utc = tinfo.utc, .to_date = ct.to_date, .lenient = ct.lenient },
    };
}

fn castTemporalI64Kernel(ctx: CastTemporalCtx, v: i64) anyerror!?i64 {
    return calendar.temporalCast(ctx.to_date, ctx.src_unit, null, ctx.src_utc, v) catch |err| switch (err) {
        error.ConversionOutOfRange => if (ctx.lenient) null else err,
    };
}

const CastInt96Ctx = struct { to_date: bool, lenient: bool };

fn bindCastTemporalInt96(a: Operand, extra: CallExtra) ?BindResult(CastInt96Ctx) {
    const ct = switch (extra) {
        .cast_temporal => |v| v,
        else => return null,
    };
    if (a.meaning != .int96) return null;
    return .{
        .meaning = if (ct.to_date) .date else .{ .timestamp = .{ .unit = .micros, .utc = false } },
        .ctx = .{ .to_date = ct.to_date, .lenient = ct.lenient },
    };
}

fn castTemporalInt96Kernel(ctx: CastInt96Ctx, v: i128) anyerror!?i64 {
    const ns_per_day: i128 = 86_400_000_000_000;
    const inf: i128 = if (ctx.to_date) std.math.maxInt(i32) else std.math.maxInt(i64);
    const ticks = if (ctx.to_date) @divFloor(v, ns_per_day) else @divFloor(v, std.time.ns_per_us);
    if (ticks > -inf and ticks < inf) return @intCast(ticks);
    if (ctx.lenient) return null;
    return if (ctx.to_date) error.Int96CastDateOutOfRange else error.Int96CastTimestampOutOfRange;
}

fn bindCastBool(a: Operand) ?BindResult(void) {
    if (a.meaning != .boolean) return null;
    return .{ .meaning = .boolean, .ctx = {} };
}

fn castBoolKernel(_: void, v: bool) bool {
    return v;
}

fn bindWidenTimestampNs(a: Operand) ?BindResult(i128) {
    const factor: i128 = switch (a.meaning) {
        .date => 86_400_000_000_000,
        .timestamp => |cl| if (cl.utc) return null else switch (cl.unit) {
            .millis => std.time.ns_per_ms,
            .micros => std.time.ns_per_us,
            .nanos => 1,
        },
        else => return null,
    };
    return .{ .meaning = .int96, .ctx = factor };
}

fn widenTimestampNsKernel(factor: i128, v: i64) i128 {
    return @as(i128, v) * factor;
}

fn bindWidenTimeRule(a: Operand, extra: CallExtra) ?BindResult(WidenTimeCtx) {
    const target = switch (extra) {
        .time_unit => |u| u,
        else => return null,
    };
    const cl = switch (a.meaning) {
        .time => |t| t,
        else => return null,
    };
    const factor: i64 = switch (cl.unit) {
        .millis => switch (target) {
            .millis => 1,
            .micros => 1_000,
            .nanos => 1_000_000,
        },
        .micros => switch (target) {
            .millis => return null,
            .micros => 1,
            .nanos => 1_000,
        },
        .nanos => switch (target) {
            .nanos => 1,
            else => return null,
        },
    };
    return .{ .meaning = .{ .time = .{ .unit = target, .utc = cl.utc } }, .ctx = .{
        .factor = factor,
        .least = @divTrunc(std.math.minInt(i64), factor),
        .most = @divTrunc(std.math.maxInt(i64), factor),
    } };
}

const WidenTimeCtx = struct { factor: i64, least: i64, most: i64 };

/// A comparison that meets the refusal compares the times as they were (`eval_arith.evalFarTimes`).
const WidenTime = RarelyRefused(i64, WidenTimeCtx, struct {
    inline fn of(ctx: WidenTimeCtx, v: i64) Checked(i64) {
        return .{ .val = v *% ctx.factor, .refused = if (v < ctx.least or v > ctx.most) -1 else 0 };
    }
}.of, error.IntegerOverflowMul);

const CastTextI64Ctx = struct {
    kind: enum { int, dec, date, ts, time },
    unit: ast.Temporal = .date,
    utc: bool = false,
    scale: u8 = 0,
};

fn bindCastTextBool(a: Operand, extra: CallExtra) ?BindResult(void) {
    if (extra != .cast_text) return null;
    if (a.meaning != .boolean) return null;
    return .{ .meaning = .text, .ctx = {} };
}

fn castTextBoolKernel(_: void, v: bool) c.Text {
    return if (v) "true" else "false";
}

fn bindCastTextI64(a: Operand, extra: CallExtra) ?BindResult(CastTextI64Ctx) {
    if (extra != .cast_text) return null;
    if (a.meaning.lane() != .int) return null;
    return switch (a.meaning) {
        .int => |i| if (i.bits == 64 and !i.signed) null else .{ .meaning = .text, .ctx = .{ .kind = .int } },
        .decimal => |d| .{ .meaning = .text, .ctx = .{ .kind = .dec, .scale = @intCast(d.scale) } },
        .date => .{ .meaning = .text, .ctx = .{ .kind = .date, .unit = .date } },
        .timestamp => |cl| .{ .meaning = .text, .ctx = .{
            .kind = .ts,
            .unit = switch (cl.unit) {
                .millis => .ts_ms,
                .micros => .ts_us,
                .nanos => .ts_ns,
            },
            .utc = cl.utc,
        } },
        .time => |cl| .{ .meaning = .text, .ctx = .{
            .kind = .time,
            .unit = switch (cl.unit) {
                .millis => .time_ms,
                .micros => .time_us,
                .nanos => .time_ns,
            },
            .utc = cl.utc,
        } },
        else => null,
    };
}

fn castTextI64Kernel(ctx: CastTextI64Ctx, v: i64, scratch: std.mem.Allocator) anyerror!c.Text {
    var out: std.ArrayList(u8) = .empty;
    try out.ensureTotalCapacity(scratch, 40);
    switch (ctx.kind) {
        .int => try text_format.writeInt(&out, scratch, v),
        .dec => try text_format.writeDecimal(&out, scratch, v, ctx.scale),
        .date => try text_format.writeDate(&out, scratch, v),
        .ts => try text_format.writeTimestamp(&out, scratch, ctx.unit, ctx.utc, v),
        .time => try text_format.writeTime(&out, scratch, ctx.unit, ctx.utc, v),
    }
    return out.items;
}

const CastTextI128Ctx = struct {
    kind: enum { int128, dec, int96 },
    scale: u8 = 0,
    lenient: bool = false,
};

fn bindCastTextI128(a: Operand, extra: CallExtra) ?BindResult(CastTextI128Ctx) {
    const ct = switch (extra) {
        .cast_text => |v| v,
        else => return null,
    };
    if (a.meaning.lane() != .wide) return null;
    return switch (a.meaning) {
        .int => |i| if (i.bits == 64 and !i.signed) null else .{ .meaning = .text, .ctx = .{ .kind = .int128 } },
        .decimal => |d| .{ .meaning = .text, .ctx = .{ .kind = .dec, .scale = @intCast(d.scale) } },
        .int96 => .{ .meaning = .text, .ctx = .{ .kind = .int96, .lenient = ct.lenient } },
        else => null,
    };
}

fn castTextI128Kernel(ctx: CastTextI128Ctx, v: i128, scratch: std.mem.Allocator) anyerror!?c.Text {
    var out: std.ArrayList(u8) = .empty;
    try out.ensureTotalCapacity(scratch, 48);
    switch (ctx.kind) {
        .int128 => try text_format.writeInt(&out, scratch, v),
        .dec => try text_format.writeDecimal(&out, scratch, v, ctx.scale),
        .int96 => {
            const inf: i128 = std.math.maxInt(i64);
            const ticks = @divFloor(v, std.time.ns_per_us);
            if (!(ticks > -inf and ticks < inf)) {
                return if (ctx.lenient) null else error.Int96CastVarcharOutOfRange;
            }
            try text_format.writeTimestamp(&out, scratch, .ts_us, false, @intCast(ticks));
        },
    }
    return out.items;
}

const CastTextFloatCtx = struct { is_f32: bool };

fn bindCastTextFloat(a: Operand, extra: CallExtra) ?BindResult(CastTextFloatCtx) {
    const ct = switch (extra) {
        .cast_text => |v| v,
        else => return null,
    };
    if (a.meaning != .float) return null;
    if (a.meaning.float == .f32 and !ct.bare_col) return null;
    return .{ .meaning = .text, .ctx = .{ .is_f32 = a.meaning.float == .f32 } };
}

fn castTextFloatKernel(ctx: CastTextFloatCtx, v: f64, scratch: std.mem.Allocator) anyerror!c.Text {
    var out: std.ArrayList(u8) = .empty;
    try out.ensureTotalCapacity(scratch, 32);
    if (ctx.is_f32)
        try text_format.writeFloat(&out, scratch, f32, @floatCast(v))
    else
        try text_format.writeFloat(&out, scratch, f64, v);
    return out.items;
}

const CastTextBytesCtx = struct { kind: enum { text, blob, uuid } };

fn bindCastTextBytes(a: Operand, extra: CallExtra) ?BindResult(CastTextBytesCtx) {
    if (extra != .cast_text) return null;
    return switch (a.meaning) {
        .text, .json => .{ .meaning = .text, .ctx = .{ .kind = .text } },
        .binary => .{ .meaning = .text, .ctx = .{ .kind = .blob } },
        .uuid => .{ .meaning = .text, .ctx = .{ .kind = .uuid } },
        else => null,
    };
}

fn castTextBytesKernel(ctx: CastTextBytesCtx, v: c.Text, scratch: std.mem.Allocator) anyerror!c.Text {
    switch (ctx.kind) {
        .text => return v,
        .blob => {
            var out: std.ArrayList(u8) = .empty;
            try out.ensureTotalCapacity(scratch, v.len);
            try text_format.writeBlob(&out, scratch, v);
            return out.items;
        },
        .uuid => {
            var out: std.ArrayList(u8) = .empty;
            try out.ensureTotalCapacity(scratch, 36);
            try text_format.writeUuid(&out, scratch, v);
            return out.items;
        },
    }
}

// ============================================================
// Temporal arithmetic & scalar functions (DATE ± int, DATE - DATE, Column ± INTERVAL,
// make_date, make_timestamp, epoch*, date_part, date_trunc, date_diff, date_name, last_day, strftime)
// ============================================================

/// Switch to `.date` once `DATE ± integer` returning `DATE` is approved as a visible change.
pub const date_arith_result_meaning: c.Meaning = c.Meaning.int64;

fn isInstantMeaning(m: c.Meaning) ?TemporalInfo {
    const info = temporalOfMeaning(m) orelse return null;
    if (info.unit.isTimeOfDay()) return null;
    return info;
}

fn separateClock(m: c.Meaning) ?u2 {
    if (m == .int96) return 2;
    const info = isInstantMeaning(m) orelse return null;
    if (info.unit == .ts_ns) return if (info.utc) 3 else 2;
    return if (info.utc and info.unit != .date) 1 else null;
}

fn int96ToUs(v: i128, err: anyerror) anyerror!i64 {
    const inf: i128 = std.math.maxInt(i64);
    const us = @divFloor(v, std.time.ns_per_us);
    if (us > -inf and us < inf) return @intCast(us);
    return err;
}

fn bindDateArith(comptime op: ast.Op) fn (Operand, Operand) ?BindResult(bool) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(bool) {
            if (op == .sub and l.meaning == .date and r.meaning == .date) {
                return .{ .meaning = c.Meaning.int64, .ctx = false };
            }
            if (l.meaning == .date and r.meaning == .int and r.meaning.lane() == .int) {
                return .{ .meaning = date_arith_result_meaning, .ctx = false };
            }
            if (op == .add and r.meaning == .date and l.meaning == .int and l.meaning.lane() == .int) {
                return .{ .meaning = date_arith_result_meaning, .ctx = false };
            }
            return null;
        }
    }.f;
}

fn dateArithKernel(comptime op: ast.Op) fn (bool, i64, i64) anyerror!i64 {
    return struct {
        fn f(frame: bool, a: i64, b: i64) anyerror!i64 {
            const max_date_days = @import("../../core/types.zig").max_date_days;
            if (frame and calendar.infinity(.date, a) != null) return a;
            if (frame and @abs(a) > max_date_days) return error.DateOutOfRange;
            const days = switch (op) {
                .add => std.math.add(i64, a, b) catch return error.IntegerOverflowAdd,
                .sub => std.math.sub(i64, a, b) catch return error.IntegerOverflowSub,
                else => comptime unreachable,
            };
            if (frame and @abs(days) > max_date_days) return error.DateOutOfRange;
            return days;
        }
    }.f;
}

const IntervalArithCtx = struct {
    unit: ast.Temporal,
    iv: calendar.Interval,
    sign: i64,
};

fn bindIntervalArith(comptime op: ast.Op, comptime col_first: bool) fn (Operand, Operand) ?BindResult(IntervalArithCtx) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(IntervalArithCtx) {
            const col_op = if (col_first) l else r;
            const iv_op = if (col_first) r else l;
            if (iv_op.meaning != .interval) return null;
            const iv = iv_op.interval_lit orelse return null;
            const info = isInstantMeaning(col_op.meaning) orelse return null;
            if (info.unit == .ts_ns and info.utc) return null;
            const out_m: c.Meaning = switch (col_op.meaning) {
                .date => .{ .timestamp = .{ .unit = .micros, .utc = false } },
                .timestamp => |cl| switch (cl.unit) {
                    .millis => .{ .timestamp = .{ .unit = .micros, .utc = cl.utc } },
                    .micros, .nanos => col_op.meaning,
                },
                else => return null,
            };
            return .{
                .meaning = out_m,
                .ctx = .{ .unit = info.unit, .iv = iv, .sign = if (op == .sub) -1 else 1 },
            };
        }
    }.f;
}

fn intervalArithKernel(comptime col_first: bool) if (col_first)
    fn (IntervalArithCtx, i64, c.Text) anyerror!i64
else
    fn (IntervalArithCtx, c.Text, i64) anyerror!i64 {
    if (col_first) {
        return struct {
            fn f(ctx: IntervalArithCtx, v: i64, _: c.Text) anyerror!i64 {
                return calendar.addIntervalTicks(ctx.unit, v, ctx.iv, ctx.sign);
            }
        }.f;
    }
    return struct {
        fn f(ctx: IntervalArithCtx, _: c.Text, v: i64) anyerror!i64 {
            return calendar.addIntervalTicks(ctx.unit, v, ctx.iv, ctx.sign);
        }
    }.f;
}

fn bindMakeDate1(a: Operand) ?BindResult(void) {
    if (a.meaning != .int or a.meaning.lane() != .int) return null;
    return .{ .meaning = .date, .ctx = {} };
}

fn makeDate1Kernel(_: void, v: i64) anyerror!i64 {
    return if (std.math.cast(i32, v) != null) v else error.DateOutOfRange;
}

fn bindMakeDate3(y: Operand, m: Operand, d: Operand) ?BindResult(void) {
    if (y.meaning != .int or y.meaning.lane() != .int) return null;
    if (m.meaning != .int or m.meaning.lane() != .int) return null;
    if (d.meaning != .int or d.meaning.lane() != .int) return null;
    return .{ .meaning = .date, .ctx = {} };
}

fn makeDate3Kernel(_: void, y: i64, m: i64, d: i64) anyerror!i64 {
    return calendar.makeDate(y, m, d);
}

fn bindEpochMsInt(a: Operand) ?BindResult(void) {
    if (a.meaning != .int or a.meaning.lane() != .int) return null;
    return .{ .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .ctx = {} };
}

fn epochMsIntKernel(_: void, v: i64) anyerror!i64 {
    return std.math.mul(i64, v, std.time.us_per_ms) catch error.TimestampOutOfRange;
}

const TemporalUnitCtx = struct { unit: ast.Temporal, utc: bool };

fn bindEpochI64(a: Operand) ?BindResult(TemporalUnitCtx) {
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    return .{ .meaning = c.Meaning.float64, .ctx = .{ .unit = info.unit, .utc = info.utc } };
}

fn epochI64Kernel(ctx: TemporalUnitCtx, v: i64) anyerror!?f64 {
    return calendar.epochSeconds(ctx.unit, ctx.utc, v);
}

fn bindEpochInt96(a: Operand) ?BindResult(void) {
    if (a.meaning != .int96) return null;
    return .{ .meaning = c.Meaning.float64, .ctx = {} };
}

fn epochInt96Kernel(_: void, v: i128) anyerror!?f64 {
    const us = try int96ToUs(v, error.Int96EpochOutOfRange);
    return calendar.epochSeconds(.ts_us, false, us);
}

const ToEpochCtx = struct { kind: calendar.EpochUnit, unit: ast.Temporal };

fn bindToEpochI64(a: Operand, extra: CallExtra) ?BindResult(ToEpochCtx) {
    const kind = switch (extra) {
        .epoch_unit => |u| u,
        else => return null,
    };
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = .{ .kind = kind, .unit = info.unit } };
}

fn toEpochI64Kernel(ctx: ToEpochCtx, v: i64) anyerror!?i64 {
    return calendar.epochCount(ctx.kind, ctx.unit, v);
}

const ToEpochInt96Ctx = struct { kind: calendar.EpochUnit };

fn bindToEpochInt96(a: Operand, extra: CallExtra) ?BindResult(ToEpochInt96Ctx) {
    const kind = switch (extra) {
        .epoch_unit => |u| u,
        else => return null,
    };
    if (a.meaning != .int96) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = .{ .kind = kind } };
}

fn toEpochInt96Kernel(ctx: ToEpochInt96Ctx, v: i128) anyerror!?i64 {
    if (ctx.kind == .ns) return std.math.cast(i64, v) orelse error.Int96EpochNsOutOfRange;
    const us = try int96ToUs(v, error.Int96EpochOutOfRange);
    return calendar.epochCount(ctx.kind, .ts_us, us);
}

const DatePartCtx = struct { unit: ast.Temporal, part: ast.DatePart };

fn bindDatePartI64(a: Operand, extra: CallExtra) ?BindResult(DatePartCtx) {
    const part = switch (extra) {
        .date_part => |p| p,
        else => return null,
    };
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    if (part == .nanosecond and info.unit != .ts_ns) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = .{ .unit = info.unit, .part = part } };
}

fn datePartI64Kernel(ctx: DatePartCtx, v: i64) anyerror!?i64 {
    return switch (ctx.part) {
        inline else => |p| calendar.partOf(p, ctx.unit, v) catch |err| if (err == error.InfiniteDate) null else err,
    };
}

const DatePartInt96Ctx = struct { part: ast.DatePart };

fn bindDatePartInt96(a: Operand, extra: CallExtra) ?BindResult(DatePartInt96Ctx) {
    const part = switch (extra) {
        .date_part => |p| p,
        else => return null,
    };
    if (a.meaning != .int96) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = .{ .part = part } };
}

fn datePartInt96Kernel(ctx: DatePartInt96Ctx, v: i128) anyerror!?i64 {
    if (ctx.part == .nanosecond) return @intCast(@mod(v, std.time.ns_per_min));
    const us = try int96ToUs(v, error.Int96DatePartOutOfRange);
    return switch (ctx.part) {
        .nanosecond => unreachable,
        inline else => |p| calendar.partOf(p, .ts_us, us) catch |err| if (err == error.InfiniteDate) null else err,
    };
}

fn bindDateTruncI64(a: Operand, extra: CallExtra) ?BindResult(DatePartCtx) {
    const part = switch (extra) {
        .date_part => |p| p,
        else => return null,
    };
    switch (part) {
        .nanosecond, .dow, .isodow, .doy => return null,
        else => {},
    }
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    return .{
        .meaning = .{ .timestamp = .{ .unit = .micros, .utc = info.utc } },
        .ctx = .{ .unit = info.unit, .part = part },
    };
}

fn dateTruncI64Kernel(ctx: DatePartCtx, v: i64) anyerror!i64 {
    if (calendar.infinity(ctx.unit, v)) |sign| return @as(i64, sign) * std.math.maxInt(i64);
    return switch (ctx.part) {
        .nanosecond, .dow, .isodow, .doy => unreachable,
        inline else => |p| calendar.trunc(p, ctx.unit, v),
    };
}

fn bindDateTruncInt96(a: Operand, extra: CallExtra) ?BindResult(DatePartInt96Ctx) {
    const part = switch (extra) {
        .date_part => |p| p,
        else => return null,
    };
    switch (part) {
        .nanosecond, .dow, .isodow, .doy => return null,
        else => {},
    }
    if (a.meaning != .int96) return null;
    return .{
        .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } },
        .ctx = .{ .part = part },
    };
}

fn dateTruncInt96Kernel(ctx: DatePartInt96Ctx, v: i128) anyerror!i64 {
    const us = try int96ToUs(v, error.Int96DateTruncOutOfRange);
    return switch (ctx.part) {
        .nanosecond, .dow, .isodow, .doy => unreachable,
        inline else => |p| calendar.trunc(p, .ts_us, us),
    };
}

const DateDiffCtx = struct { part: ast.DiffPart, ua: ast.Temporal, ub: ast.Temporal };

fn bindDateDiff(comptime L: type, comptime R: type) fn (Operand, Operand, CallExtra) ?BindResult(DateDiffCtx) {
    return struct {
        fn f(l: Operand, r: Operand, extra: CallExtra) ?BindResult(DateDiffCtx) {
            const part = switch (extra) {
                .diff_part => |p| p,
                else => return null,
            };
            if (l.meaning.lane() != laneOf(L) or r.meaning.lane() != laneOf(R)) return null;
            const ua: ast.Temporal = if (L == i128) blk: {
                if (l.meaning != .int96) return null;
                break :blk .ts_us;
            } else blk: {
                const info = isInstantMeaning(l.meaning) orelse return null;
                if (info.unit == .ts_ns and info.utc) return null;
                break :blk info.unit;
            };
            const ub: ast.Temporal = if (R == i128) blk: {
                if (r.meaning != .int96) return null;
                break :blk .ts_us;
            } else blk: {
                const info = isInstantMeaning(r.meaning) orelse return null;
                if (info.unit == .ts_ns and info.utc) return null;
                break :blk info.unit;
            };
            if (separateClock(l.meaning)) |ka| if (separateClock(r.meaning)) |kb| if (ka != kb) return null;
            return .{ .meaning = c.Meaning.int64, .ctx = .{ .part = part, .ua = ua, .ub = ub } };
        }
    }.f;
}

fn dateDiffKernel(comptime L: type, comptime R: type) fn (DateDiffCtx, L, R) anyerror!?i64 {
    return struct {
        fn f(ctx: DateDiffCtx, a_raw: L, b_raw: R) anyerror!?i64 {
            const a_i64: i64 = if (L == i128) try int96ToUs(a_raw, error.Int96DateDiffOutOfRange) else a_raw;
            const b_i64: i64 = if (R == i128) try int96ToUs(b_raw, error.Int96DateDiffOutOfRange) else b_raw;
            return calendar.diff(ctx.part, ctx.ua, a_i64, ctx.ub, b_i64);
        }
    }.f;
}

const DateNameCtx = struct { unit: ast.Temporal, dow: bool };

fn bindDateNameI64(a: Operand, extra: CallExtra) ?BindResult(DateNameCtx) {
    const dow = switch (extra) {
        .date_name_dow => |v| v,
        else => return null,
    };
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    return .{ .meaning = .text, .ctx = .{ .unit = info.unit, .dow = dow } };
}

fn dateNameI64Kernel(ctx: DateNameCtx, v: i64) anyerror!?c.Text {
    if (calendar.infinity(ctx.unit, v) != null) return null;
    return if (ctx.dow)
        calendar.day_names[@intCast(try calendar.part(.dow, ctx.unit, v))]
    else
        calendar.month_names[@intCast(try calendar.part(.month, ctx.unit, v) - 1)];
}

const DateNameInt96Ctx = struct { dow: bool };

fn bindDateNameInt96(a: Operand, extra: CallExtra) ?BindResult(DateNameInt96Ctx) {
    const dow = switch (extra) {
        .date_name_dow => |v| v,
        else => return null,
    };
    if (a.meaning != .int96) return null;
    return .{ .meaning = .text, .ctx = .{ .dow = dow } };
}

fn dateNameInt96Kernel(ctx: DateNameInt96Ctx, v: i128) anyerror!?c.Text {
    const us = try int96ToUs(v, error.Int96DateNameOutOfRange);
    return if (ctx.dow)
        calendar.day_names[@intCast(try calendar.part(.dow, .ts_us, us))]
    else
        calendar.month_names[@intCast(try calendar.part(.month, .ts_us, us) - 1)];
}

fn bindLastDayI64(a: Operand) ?BindResult(TemporalUnitCtx) {
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns and info.utc) return null;
    return .{ .meaning = .date, .ctx = .{ .unit = info.unit, .utc = info.utc } };
}

fn lastDayI64Kernel(ctx: TemporalUnitCtx, v: i64) anyerror!?i64 {
    return calendar.lastDay(ctx.unit, ctx.utc, v);
}

fn bindLastDayInt96(a: Operand) ?BindResult(void) {
    if (a.meaning != .int96) return null;
    return .{ .meaning = .date, .ctx = {} };
}

fn lastDayInt96Kernel(_: void, v: i128) anyerror!?i64 {
    const us = try int96ToUs(v, error.Int96DateNameOutOfRange);
    return calendar.lastDay(.ts_us, false, us);
}

const StrftimeI64Ctx = struct { unit: ast.Temporal, fmt: calendar.Format };

fn bindStrftimeI64(a: Operand, extra: CallExtra) ?BindResult(StrftimeI64Ctx) {
    const fmt = switch (extra) {
        .strftime => |f| f,
        else => return null,
    };
    const info = isInstantMeaning(a.meaning) orelse return null;
    if (info.unit == .ts_ns) return null;
    return .{ .meaning = .text, .ctx = .{ .unit = info.unit, .fmt = fmt } };
}

fn strftimeI64Kernel(ctx: StrftimeI64Ctx, v: i64, scratch: std.mem.Allocator) anyerror!c.Text {
    var out: std.ArrayList(u8) = .empty;
    try ctx.fmt.render(scratch, &out, ctx.unit, v);
    return out.items;
}

const StrftimeInt96Ctx = struct { fmt: calendar.Format };

fn bindStrftimeInt96(a: Operand, extra: CallExtra) ?BindResult(StrftimeInt96Ctx) {
    const fmt = switch (extra) {
        .strftime => |f| f,
        else => return null,
    };
    if (a.meaning != .int96) return null;
    return .{ .meaning = .text, .ctx = .{ .fmt = fmt } };
}

fn strftimeInt96Kernel(ctx: StrftimeInt96Ctx, v: i128, scratch: std.mem.Allocator) anyerror!c.Text {
    const us = try int96ToUs(v, error.Int96StrftimeOutOfRange);
    var out: std.ArrayList(u8) = .empty;
    try ctx.fmt.renderFraction(scratch, &out, .ts_us, us, @intCast(@mod(v, 1000)));
    return out.items;
}

const double_vec_sigs = [_]Sig2{ .{ f64, f64, f64 }, .{ i64, f64, f64 }, .{ f64, i64, f64 } };
const double_wide_sigs = [_]Sig2{ .{ i128, f64, f64 }, .{ f64, i128, f64 } };
const wide_div_sigs = [_]Sig2{ .{ i128, i128, f64 }, .{ i128, i64, f64 }, .{ i64, i128, f64 } };
const wide_sigs = [_]Sig2{ .{ i128, i128, i128 }, .{ i128, i64, i128 }, .{ i64, i128, i128 } };
const dec_sigs = [_]Sig2{ .{ i64, i64, i64 }, .{ i64, i64, i128 }, .{ i128, i64, i128 }, .{ i64, i128, i128 }, .{ i128, i128, i128 } };
const dec_float_sigs = [_]Sig2{
    .{ i64, f64, f64 }, .{ f64, i64, f64 },  .{ i128, f64, f64 }, .{ f64, i128, f64 },
    .{ i64, i64, f64 }, .{ i128, i64, f64 }, .{ i64, i128, f64 }, .{ i128, i128, f64 },
};
const math2_sigs = [_]Sig2{
    .{ f64, f64, f64 },  .{ f64, i64, f64 },  .{ f64, i128, f64 },
    .{ i64, f64, f64 },  .{ i64, i64, f64 },  .{ i64, i128, f64 },
    .{ i128, f64, f64 }, .{ i128, i64, f64 }, .{ i128, i128, f64 },
};

/// The single compile-time operator table across arities 1, 2, and 3.
pub const rules = blk: {
    @setEvalBranchQuota(50_000);
    break :blk concatRules(.{
        // Unary `.neg`: keeps operand's family/type (`DECIMAL` keeps exact `(p, s)`, `f64` flips sign bit)
        family(&.{.{ .unary = .neg }}, &[_]Sig1{.{ f64, f64 }}, DoubleNegFamily, .{ .vector = vec_width }),
        family(&.{.{ .unary = .neg }}, &[_]Sig1{.{ i64, i64 }}, IntNegFamily, .{ .vector = vec_width }),
        family(&.{.{ .unary = .neg }}, &[_]Sig1{.{ i128, i128 }}, WideNegFamily, .{ .scalar_only = .wide_128 }),
        family(&.{.{ .unary = .neg }}, &[_]Sig1{ .{ i64, i64 }, .{ i128, i128 } }, DecNegFamily, .{ .vector = vec_width }),

        // Binary integer (`.int, .int -> .int`): checked SIMD for `+ -`, explicit `.scalar_only` for `* // %`
        family(&.{ .{ .bin = .add }, .{ .bin = .sub } }, &[_]Sig2{.{ i64, i64, i64 }}, IntFamily, .{ .vector = vec_width }),
        family(&.{.{ .bin = .mul }}, &[_]Sig2{.{ i64, i64, i64 }}, IntFamily, .{ .scalar_only = .no_vec_mul64 }),
        family(&.{ .{ .bin = .intdiv }, .{ .bin = .mod } }, &[_]Sig2{.{ i64, i64, i64 }}, IntFamily, .{ .scalar_only = .division }),

        // Binary double (`f64`, with in-register `i64 -> f64` widening): SIMD for `+ - * /`, scalar for `// %` and `i128`
        family(&.{ .{ .bin = .add }, .{ .bin = .sub }, .{ .bin = .mul }, .{ .bin = .div } }, &double_vec_sigs, DoubleFamily, .{ .vector = vec_width }),
        family(&.{.{ .bin = .div }}, &[_]Sig2{.{ i64, i64, f64 }}, DoubleFamily, .{ .vector = vec_width }),
        family(&.{ .{ .bin = .intdiv }, .{ .bin = .mod } }, &double_vec_sigs, DoubleFamily, .{ .scalar_only = .division }),
        family(&.{ .{ .bin = .add }, .{ .bin = .sub }, .{ .bin = .mul }, .{ .bin = .div }, .{ .bin = .intdiv }, .{ .bin = .mod } }, &double_wide_sigs, DoubleFamily, .{ .scalar_only = .wide_128 }),
        family(&.{.{ .bin = .div }}, &wide_div_sigs, DoubleFamily, .{ .scalar_only = .wide_128 }),

        // Binary wide `i128` (`+ - * // %`)
        family(&.{ .{ .bin = .add }, .{ .bin = .sub }, .{ .bin = .mul }, .{ .bin = .intdiv }, .{ .bin = .mod } }, &wide_sigs, WideFamily, .{ .scalar_only = .wide_128 }),

        // Binary DECIMAL (`+ - * %` exact + shared DECIMAL-to-DOUBLE for `/`, `//`, `DECIMAL op DOUBLE`, overflowing `%`)
        family(&.{ .{ .bin = .add }, .{ .bin = .sub } }, &dec_sigs, DecAddSubFamily, .{ .vector = vec_width }),
        family(&.{.{ .bin = .mul }}, &dec_sigs, DecMulFamily, .{ .vector = vec_width }),
        family(&.{.{ .bin = .mod }}, &dec_sigs, DecModFamily, .{ .scalar_only = .wide_128 }),
        family(&.{.dec_float_bin}, &dec_float_sigs, DecFloatFamily, .{ .scalar_only = .wide_128 }),

        // Numeric functions: ABS, FLOOR, CEIL, TRUNC, ROUND, SQRT, SIGN, MathFn (unary + atan2)
        [_]type{
            rule(.int, .{ .func = .abs }, bindAbsInt, absIntKernel, .{ .scalar_only = .division }, null),
            rule(.wide, .{ .func = .abs }, bindAbsWide, absWideKernel, .{ .scalar_only = .wide_128 }, null),
            rule(.double, .{ .func = .abs }, bindAbsFloat, absFloatKernel, .{ .scalar_only = .division }, null),
            rule(.decimal, .{ .func = .abs }, bindAbsDec(i64), DecAbs(i64).kernel, .{ .vector = vec_width }, DecAbs(i64)),
            rule(.decimal, .{ .func = .abs }, bindAbsDec(i128), DecAbs(i128).kernel, .{ .vector = vec_width }, DecAbs(i128)),

            rule(.double, .{ .func = .floor }, bindFloorCeilFloat, floorFloatKernel, .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .floor }, bindFloorCeilInt(i64), floorCeilIntKernel(i64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .floor }, bindFloorCeilInt(i128), floorCeilIntKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .floor }, bindFloorCeilTruncDec(i64), floorDecKernel(i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .floor }, bindFloorCeilTruncDec(i128), floorDecKernel(i128), .{ .scalar_only = .wide_128 }, null),

            rule(.double, .{ .func = .ceil }, bindFloorCeilFloat, ceilFloatKernel, .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .ceil }, bindFloorCeilInt(i64), floorCeilIntKernel(i64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .ceil }, bindFloorCeilInt(i128), floorCeilIntKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .ceil }, bindFloorCeilTruncDec(i64), ceilDecKernel(i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .ceil }, bindFloorCeilTruncDec(i128), ceilDecKernel(i128), .{ .scalar_only = .wide_128 }, null),

            rule(.double, .{ .func = .trunc }, bindTruncFloat, truncFloatKernel, .{ .scalar_only = .division }, null),
            rule(.int, .{ .func = .trunc }, bindIntId(i64), intIdKernel(i64), .{ .scalar_only = .division }, null),
            rule(.wide, .{ .func = .trunc }, bindIntId(i128), intIdKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .trunc }, bindFloorCeilTruncDec(i64), truncDecKernel(i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .trunc }, bindFloorCeilTruncDec(i128), truncDecKernel(i128), .{ .scalar_only = .wide_128 }, null),

            rule(.double, .{ .func = .round }, bindRoundFloat, roundFloatKernel, .{ .scalar_only = .division }, null),
            rule(.int, .{ .func = .round }, bindRoundInt(i64), roundIntKernel(i64), .{ .scalar_only = .division }, null),
            rule(.wide, .{ .func = .round }, bindRoundInt(i128), roundIntKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .round }, bindRoundDec(i64, i64), roundDecKernel(i64, i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .round }, bindRoundDec(i64, i128), roundDecKernel(i64, i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .round }, bindRoundDec(i128, i128), roundDecKernel(i128, i128), .{ .scalar_only = .wide_128 }, null),

            rule(.double, .{ .func = .sqrt }, bindSqrt(i64), sqrtKernel(i64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .sqrt }, bindSqrt(i128), sqrtKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.double, .{ .func = .sqrt }, bindSqrt(f64), sqrtKernel(f64), .{ .scalar_only = .division }, null),

            rule(.int, .{ .func = .sign }, bindSign(i64), signKernel(i64), .{ .scalar_only = .division }, null),
            rule(.int, .{ .func = .sign }, bindSign(i128), signKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.int, .{ .func = .sign }, bindSign(f64), signKernel(f64), .{ .scalar_only = .division }, null),

            rule(.boolean, .{ .func = .isnan }, bindIsnan(i64), isnanKernel(i64), .{ .scalar_only = .division }, null),
            rule(.boolean, .{ .func = .isnan }, bindIsnan(i128), isnanKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.boolean, .{ .func = .isnan }, bindIsnan(f64), isnanKernel(f64), .{ .scalar_only = .division }, null),

            rule(.double, .{ .func = .math }, bindMath1(i64), math1Kernel(i64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .math }, bindMath1(i128), math1Kernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.double, .{ .func = .math }, bindMath1(f64), math1Kernel(f64), .{ .scalar_only = .division }, null),

            // CAST / TRY_CAST rules across all 5 lanes (22 shared rules covering all 10 cast targets)
            rule(.int, .cast_int, bindCastIntNum(i64), castIntNumKernel(i64), .{ .scalar_only = .division }, null),
            rule(.int, .cast_int, bindCastIntNum(i128), castIntNumKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.int, .cast_int, bindCastIntNum(f64), castIntNumKernel(f64), .{ .scalar_only = .division }, null),
            rule(.int, .cast_int, bindCastIntText, castIntTextKernel, .{ .scalar_only = .variable_bytes }, null),

            rule(.double, .{ .func = .cast_double }, bindCastDoubleNum(i64), castDoubleNumKernel(i64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .cast_double }, bindCastDoubleNum(i128), castDoubleNumKernel(i128), .{ .scalar_only = .wide_128 }, null),
            rule(.double, .{ .func = .cast_double }, bindCastDoubleNum(f64), castDoubleNumKernel(f64), .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .cast_double }, bindCastDoubleText, castDoubleTextKernel, .{ .scalar_only = .variable_bytes }, null),

            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(i64, i64), castDecKernel(i64, i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(i64, i128), castDecKernel(i64, i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(i128, i64), castDecKernel(i128, i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(i128, i128), castDecKernel(i128, i128), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(f64, i64), castDecKernel(f64, i64), .{ .scalar_only = .wide_128 }, null),
            rule(.decimal, .{ .func = .cast_dec }, bindCastDec(f64, i128), castDecKernel(f64, i128), .{ .scalar_only = .wide_128 }, null),

            rule(.temporal, .cast_temporal, bindCastTemporalI64, castTemporalI64Kernel, .{ .scalar_only = .division }, null),
            rule(.temporal, .cast_temporal, bindCastTemporalInt96, castTemporalInt96Kernel, .{ .scalar_only = .wide_128 }, null),
            rule(.temporal, .{ .func = .widen_timestamp_ns }, bindWidenTimestampNs, widenTimestampNsKernel, .{ .scalar_only = .wide_128 }, null),
            rule(.temporal, .widen_time, bindWidenTimeRule, WidenTime.kernel, .{ .vector = vec_width }, WidenTime),

            rule(.boolean, .{ .func = .cast_bool }, bindCastBool, castBoolKernel, .{ .scalar_only = .division }, null),

            rule(.bytes, .{ .func = .cast_text }, bindCastTextBool, castTextBoolKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .cast_text }, bindCastTextI64, castTextI64Kernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .cast_text }, bindCastTextI128, castTextI128Kernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .cast_text }, bindCastTextFloat, castTextFloatKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .cast_text }, bindCastTextBytes, castTextBytesKernel, .{ .scalar_only = .variable_bytes }, null),

            // Temporal arithmetic: DATE ± integer (day count; flip `date_arith_result_meaning` to `.date` when approved),
            // DATE - DATE (BIGINT days), and DATE / TIMESTAMP ± INTERVAL (DuckDB calendar semantics).
            rule(.temporal, .{ .bin = .add }, bindDateArith(.add), dateArithKernel(.add), .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .bin = .sub }, bindDateArith(.sub), dateArithKernel(.sub), .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .bin = .add }, bindIntervalArith(.add, true), intervalArithKernel(true), .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .bin = .add }, bindIntervalArith(.add, false), intervalArithKernel(false), .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .bin = .sub }, bindIntervalArith(.sub, true), intervalArithKernel(true), .{ .scalar_only = .division }, null),

            // Temporal functions: make_date (1 & 3 args), epoch_ms(int), epoch/to_epoch_*,
            // date_part, date_trunc, date_diff, dayname/monthname, last_day, strftime (incl. INT96).
            rule(.temporal, .{ .func = .make_date }, bindMakeDate1, makeDate1Kernel, .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .func = .make_date }, bindMakeDate3, makeDate3Kernel, .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .func = .epoch_ms }, bindEpochMsInt, epochMsIntKernel, .{ .scalar_only = .division }, null),

            rule(.double, .{ .func = .epoch }, bindEpochI64, epochI64Kernel, .{ .scalar_only = .division }, null),
            rule(.double, .{ .func = .epoch }, bindEpochInt96, epochInt96Kernel, .{ .scalar_only = .wide_128 }, null),
            rule(.int, .to_epoch, bindToEpochI64, toEpochI64Kernel, .{ .scalar_only = .division }, null),
            rule(.int, .to_epoch, bindToEpochInt96, toEpochInt96Kernel, .{ .scalar_only = .wide_128 }, null),

            rule(.int, .{ .func = .date_part }, bindDatePartI64, datePartI64Kernel, .{ .scalar_only = .division }, null),
            rule(.int, .{ .func = .date_part }, bindDatePartInt96, datePartInt96Kernel, .{ .scalar_only = .wide_128 }, null),

            rule(.temporal, .{ .func = .date_trunc }, bindDateTruncI64, dateTruncI64Kernel, .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .func = .date_trunc }, bindDateTruncInt96, dateTruncInt96Kernel, .{ .scalar_only = .wide_128 }, null),

            rule(.int, .{ .func = .date_diff }, bindDateDiff(i64, i64), dateDiffKernel(i64, i64), .{ .scalar_only = .division }, null),
            rule(.int, .{ .func = .date_diff }, bindDateDiff(i128, i64), dateDiffKernel(i128, i64), .{ .scalar_only = .wide_128 }, null),
            rule(.int, .{ .func = .date_diff }, bindDateDiff(i64, i128), dateDiffKernel(i64, i128), .{ .scalar_only = .wide_128 }, null),
            rule(.int, .{ .func = .date_diff }, bindDateDiff(i128, i128), dateDiffKernel(i128, i128), .{ .scalar_only = .wide_128 }, null),

            rule(.bytes, .{ .func = .date_name }, bindDateNameI64, dateNameI64Kernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .date_name }, bindDateNameInt96, dateNameInt96Kernel, .{ .scalar_only = .variable_bytes }, null),

            rule(.temporal, .{ .func = .last_day }, bindLastDayI64, lastDayI64Kernel, .{ .scalar_only = .division }, null),
            rule(.temporal, .{ .func = .last_day }, bindLastDayInt96, lastDayInt96Kernel, .{ .scalar_only = .wide_128 }, null),

            rule(.bytes, .{ .func = .strftime }, bindStrftimeI64, strftimeI64Kernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .strftime }, bindStrftimeInt96, strftimeInt96Kernel, .{ .scalar_only = .variable_bytes }, null),

            // Text & regex operations (||, strlen, length, strpos, ascii, chr, decode, str_test,
            // unified text_fn, regexp_replace, regexp_extract, regexp_matches).
            rule(.bytes, .{ .bin = .concat }, bindConcat, concatKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .strlen }, bindStrlen, strlenKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .length }, bindLength, lengthKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .length }, bindListLength, listLengthKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .array_length }, bindListLength, listLengthKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .strpos }, bindStrpos, strposKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.double, .{ .func = .vector_distance }, bindDistance, distance.evalScalar, .{ .scalar_only = .variable_bytes }, null),
            rule(.int, .{ .func = .ascii }, bindAscii, asciiKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .chr }, bindChr, chrKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .decode }, bindDecode, decodeKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.boolean, .{ .func = .str_test }, bindStrTest, strTestKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .text_fn, bindTextFnRule, textFnKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .regexp_replace }, bindRegexpReplace, regexpReplaceKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.bytes, .{ .func = .regexp_extract }, bindRegexpExtract, regexpExtractKernel, .{ .scalar_only = .variable_bytes }, null),
            rule(.boolean, .{ .func = .regexp_matches }, bindRegexpMatches, regexpMatchesKernel, .{ .scalar_only = .variable_bytes }, null),
        },
        family(&.{.{ .func = .math }}, &math2_sigs, Math2Family, .{ .scalar_only = .division }),
    });
};

// ============================================================
// Text & regex kernels (`||`, strlen/length/strpos/ascii/chr/decode, str_test, text_fn, regexp_*)
// ============================================================

fn textOutMeaning(m: c.Meaning) c.Meaning {
    return if (m == .binary) .{ .binary = .{} } else .text;
}

/// Two-pass single-buffer runner for `||`: avoids one arena allocation per row while preserving zero-copy borrows
/// when either operand is empty.
fn runConcatSlice(
    s0: SliceArg(c.Text),
    s1: SliceArg(c.Text),
    active: ?[]const u64,
    out: []c.Text,
    scratch: std.mem.Allocator,
) anyerror!void {
    if (out.len == 0) return;
    var total_bytes: usize = 0;
    if (active) |mask| {
        const words = wordCount(out.len);
        for (0..words) |w| {
            const base = w * 64;
            const rem = @min(64, out.len - base);
            var bits = mask[w] & fullMask(rem);
            while (bits != 0) : (bits &= bits - 1) {
                const i = base + @ctz(bits);
                const a = s0.at(i);
                const b = s1.at(i);
                if (a.len > 0 and b.len > 0) total_bytes += a.len + b.len;
            }
        }
        const buf: []u8 = if (total_bytes > 0) try scratch.alloc(u8, total_bytes) else &.{};
        var pos: usize = 0;
        for (0..words) |w| {
            const base = w * 64;
            const rem = @min(64, out.len - base);
            var bits = mask[w] & fullMask(rem);
            while (bits != 0) : (bits &= bits - 1) {
                const i = base + @ctz(bits);
                const a = s0.at(i);
                const b = s1.at(i);
                if (a.len == 0) {
                    out[i] = b;
                } else if (b.len == 0) {
                    out[i] = a;
                } else {
                    const start = pos;
                    @memcpy(buf[pos..][0..a.len], a);
                    pos += a.len;
                    @memcpy(buf[pos..][0..b.len], b);
                    pos += b.len;
                    out[i] = buf[start..pos];
                }
            }
        }
        return;
    }
    for (0..out.len) |i| {
        const a = s0.at(i);
        const b = s1.at(i);
        if (a.len > 0 and b.len > 0) total_bytes += a.len + b.len;
    }
    const buf: []u8 = if (total_bytes > 0) try scratch.alloc(u8, total_bytes) else &.{};
    var pos: usize = 0;
    for (0..out.len) |i| {
        const a = s0.at(i);
        const b = s1.at(i);
        if (a.len == 0) {
            out[i] = b;
        } else if (b.len == 0) {
            out[i] = a;
        } else {
            const start = pos;
            @memcpy(buf[pos..][0..a.len], a);
            pos += a.len;
            @memcpy(buf[pos..][0..b.len], b);
            pos += b.len;
            out[i] = buf[start..pos];
        }
    }
}

fn bindConcat(l: Operand, r: Operand) ?BindResult(void) {
    if (!l.meaning.isTextOrBytes() or !r.meaning.isTextOrBytes()) return null;
    return .{ .meaning = if (l.meaning == .binary or r.meaning == .binary) .{ .binary = .{} } else .text, .ctx = {} };
}

fn concatKernel(_: void, a: c.Text, b: c.Text, scratch: std.mem.Allocator) anyerror!c.Text {
    if (a.len == 0) return b;
    if (b.len == 0) return a;
    const buf = try scratch.alloc(u8, a.len + b.len);
    @memcpy(buf[0..a.len], a);
    @memcpy(buf[a.len..], b);
    return buf;
}

fn bindDistance(l: Operand, r: Operand, extra: CallExtra) ?BindResult(distance.Ctx) {
    if (l.meaning != .float_list or r.meaning != .float_list) return null;
    return .{ .meaning = c.Meaning.float64, .ctx = .{
        .metric = extra.distance.metric,
        .left = l.meaning.float_list,
        .right = r.meaning.float_list,
        .mismatch = extra.distance.mismatch,
    } };
}

fn bindStrlen(a: Operand) ?BindResult(void) {
    if (!a.meaning.isTextOrBytes()) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = {} };
}

fn strlenKernel(_: void, s: c.Text) i64 {
    return @intCast(s.len);
}

fn bindLength(a: Operand) ?BindResult(void) {
    if (!a.meaning.isTextOrBytes()) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = {} };
}

fn lengthKernel(_: void, s: c.Text) i64 {
    return @intCast(text_ops.charCount(s));
}

fn bindListLength(a: Operand) ?BindResult(float_list.Float) {
    if (a.meaning != .float_list) return null;
    return .{ .meaning = c.Meaning.int64, .ctx = a.meaning.float_list };
}

fn listLengthKernel(elem: float_list.Float, s: c.Text) error{InvalidBinaryValue}!i64 {
    return @intCast((try float_list.parse(elem, s)).len);
}

fn bindStrpos(a: Operand, extra: CallExtra) ?BindResult([]const u8) {
    if (!a.meaning.isTextOrBytes()) return null;
    const needle = switch (extra) {
        .str_lit => |v| v,
        else => return null,
    };
    return .{ .meaning = c.Meaning.int64, .ctx = needle };
}

fn strposKernel(needle: []const u8, s: c.Text) i64 {
    return text_ops.strpos(s, needle);
}

fn bindAscii(a: Operand) ?BindResult(void) {
    if (!a.meaning.isTextOrBytes()) return null;
    return .{ .meaning = c.Meaning.int32, .ctx = {} };
}

fn asciiKernel(_: void, s: c.Text) i64 {
    return text_ops.firstCodePoint(s);
}

fn bindChr(a: Operand) ?BindResult(void) {
    if (a.meaning != .int) return null;
    const ok = if (a.meaning.int.signed) a.meaning.int.bits <= 32 else a.meaning.int.bits <= 16;
    if (!ok) return null;
    return .{ .meaning = .text, .ctx = {} };
}

fn chrKernel(_: void, v: i64, scratch: std.mem.Allocator) anyerror!c.Text {
    var buf: [4]u8 = undefined;
    const text = text_ops.codePointText(&buf, v) orelse return error.ConversionOutOfRange;
    return try scratch.dupe(u8, text);
}

fn bindDecode(a: Operand) ?BindResult(void) {
    if (a.meaning != .binary) return null;
    return .{ .meaning = .text, .ctx = {} };
}

fn decodeKernel(_: void, s: c.Text) anyerror!c.Text {
    if (!std.unicode.utf8ValidateSlice(s)) return error.DecodeInvalidUtf8;
    return s;
}

const StrTestCtx = struct { kind: ast.StrTest, needle: []const u8 };

fn bindStrTest(a: Operand, extra: CallExtra) ?BindResult(StrTestCtx) {
    if (!a.meaning.isTextOrBytes()) return null;
    const st = switch (extra) {
        .str_test => |v| v,
        else => return null,
    };
    return .{ .meaning = .boolean, .ctx = .{ .kind = st.kind, .needle = st.needle } };
}

fn strTestKernel(ctx: StrTestCtx, s: c.Text) bool {
    return ctx.kind.holds(s, ctx.needle);
}

fn bindTextFnRule(a: Operand, extra: CallExtra) ?BindResult(TextFn) {
    if (!a.meaning.isTextOrBytes()) return null;
    const tf = switch (extra) {
        .text_fn => |v| v,
        else => return null,
    };
    return .{ .meaning = textOutMeaning(a.meaning), .ctx = tf };
}

fn textFnKernel(ctx: TextFn, s: c.Text, scratch: std.mem.Allocator) anyerror!c.Text {
    var bytes: std.ArrayList(u8) = .empty;
    const mapped: text_ops.Mapped = switch (ctx) {
        .substring => |sub| .{ .text = text_ops.substring(s, sub.start, if (sub.len) |l| l else null) },
        .left => |k| .{ .text = text_ops.left(s, k) },
        .right => |k| .{ .text = text_ops.right(s, k) },
        .upper => try text_ops.mapCase(true, scratch, &bytes, s),
        .lower => try text_ops.mapCase(false, scratch, &bytes, s),
        .trim => .{ .text = text_ops.trim(.both, s) },
        .ltrim => .{ .text = text_ops.trim(.start, s) },
        .rtrim => .{ .text = text_ops.trim(.end, s) },
        .replace => |rp| try text_ops.replace(scratch, &bytes, s, rp.from, rp.to),
        .lpad => |pd| try text_ops.pad(true, scratch, &bytes, s, pd.width, pd.pad),
        .rpad => |pd| try text_ops.pad(false, scratch, &bytes, s, pd.width, pd.pad),
        .split_part => |sp| .{ .text = text_ops.splitPart(s, sp.sep, sp.n) },
        .repeat => |n| try text_ops.repeat(scratch, &bytes, s, n),
    };
    return mapped.slice(bytes.items);
}

fn bindRegexpReplace(a: Operand, extra: CallExtra) ?BindResult(*const regex.Replace) {
    if (!a.meaning.isTextOrBytes()) return null;
    const re = switch (extra) {
        .re_replace => |v| v,
        else => return null,
    };
    return .{ .meaning = textOutMeaning(a.meaning), .ctx = re };
}

fn regexpReplaceKernel(re: *const regex.Replace, s: c.Text, rs: *regex.Scratch) anyerror!c.Text {
    var bytes: std.ArrayList(u8) = .empty;
    return switch (try re.applyBorrowing(rs, &bytes, s)) {
        .unchanged => s,
        .borrowed => |v| v,
        .built => |b| bytes.items[b[0]..b[1]],
    };
}

fn bindRegexpExtract(a: Operand, extra: CallExtra) ?BindResult(*const regex.Extract) {
    if (!a.meaning.isTextOrBytes()) return null;
    const re = switch (extra) {
        .re_extract => |v| v,
        else => return null,
    };
    return .{ .meaning = textOutMeaning(a.meaning), .ctx = re };
}

fn regexpExtractKernel(re: *const regex.Extract, s: c.Text, rs: *regex.Scratch) anyerror!c.Text {
    return try re.apply(rs, s);
}

fn bindRegexpMatches(a: Operand, extra: CallExtra) ?BindResult(*const regex.Match) {
    if (!a.meaning.isTextOrBytes()) return null;
    const re = switch (extra) {
        .re_match => |v| v,
        else => return null,
    };
    return .{ .meaning = .boolean, .ctx = re };
}

fn regexpMatchesKernel(re: *const regex.Match, s: c.Text, rs: *regex.Scratch) anyerror!bool {
    return try re.apply(rs, s);
}

pub const RefusedOp = struct { op: ast.Op, reason: []const u8 };

/// Every `ast.Op` must either appear as a `.bin` rule in `rules` or be explicitly refused here by name.
pub const refused_bin_ops = [_]RefusedOp{
    .{ .op = .neg, .reason = "unary operator registered under OpId.unary.neg" },
};

/// Every `ast.Op` must either be covered by `.decimal` rules in `rules` or be explicitly refused here by name.
pub const dec_refused_ops = [_]RefusedOp{
    .{ .op = .concat, .reason = "string-only operator" },
    .{ .op = .neg, .reason = "unary operator registered under OpId.unary.neg" },
};

comptime {
    @setEvalBranchQuota(20000);
    for (@typeInfo(ast.Op).@"enum".field_names) |name| {
        const op = @field(ast.Op, name);
        const in_table = for (rules) |R| {
            if (R.op == .bin and R.op.bin == op) break true;
        } else false;
        const in_refused = for (refused_bin_ops) |r| {
            if (r.op == op) break true;
        } else false;
        if (in_table == in_refused) {
            @compileError("ast.Op." ++ name ++ " must appear in binary rules XOR refused_bin_ops");
        }

        const in_dec = (op == .div or op == .intdiv) or for (rules) |R| {
            if (R.family == .decimal and R.op == .bin and R.op.bin == op) break true;
        } else false;
        const in_dec_refused = for (dec_refused_ops) |r| {
            if (r.op == op) break true;
        } else false;
        if (in_dec == in_dec_refused) {
            @compileError("ast.Op." ++ name ++ " must appear in decimal binary rules XOR dec_refused_ops");
        }
    }
}

const max_ctx_size: usize = blk: {
    var m: usize = 1;
    for (rules) |R| m = @max(m, @sizeOf(R.Ctx));
    break :blk m;
};

const max_ctx_align: usize = blk: {
    var m: usize = 1;
    for (rules) |R| m = @max(m, @alignOf(R.Ctx));
    break :blk m;
};

/// Resolved rule + its inline context bytes (zero heap allocation, auto-sized at comptime across all arities).
pub const BoundRule = struct {
    rule_idx: u16,
    meaning: c.Meaning,
    ctx_bytes: [max_ctx_size]u8 align(max_ctx_align) = @splat(0),

    /// In a RANGE frame DATE ± days must give a DATE, even at infinity.
    pub fn dateBound(self: *BoundRule) void {
        self.meaning = .date;
        self.ctx_bytes = putCtx(bool, true);
    }

    fn putCtx(comptime Ctx: type, val: Ctx) [max_ctx_size]u8 {
        var buf: [max_ctx_size]u8 = @splat(0);
        if (@sizeOf(Ctx) > 0) @memcpy(buf[0..@sizeOf(Ctx)], std.mem.asBytes(&val));
        return buf;
    }

    fn getCtx(self: *const BoundRule, comptime Ctx: type) Ctx {
        if (Ctx == void) return {};
        if (@sizeOf(Ctx) == 0) return .{};
        return std.mem.bytesToValue(Ctx, self.ctx_bytes[0..@sizeOf(Ctx)]);
    }
};

const BindEntry = struct {
    op: OpId,
    arity: u8,
    in_lanes: [3]c.Lane,
    bind: *const fn ([3]Operand, CallExtra) ?BoundRule,
};

fn makeRuleBinder(comptime Rule: type, comptime idx: usize) *const fn ([3]Operand, CallExtra) ?BoundRule {
    return &struct {
        fn f(operands: [3]Operand, extra: CallExtra) ?BoundRule {
            const res = Rule.bindArgs(operands, extra) orelse return null;
            std.debug.assert(res.meaning.lane() == Rule.out_lane);
            return .{
                .rule_idx = @intCast(idx),
                .meaning = res.meaning,
                .ctx_bytes = BoundRule.putCtx(Rule.Ctx, res.ctx),
            };
        }
    }.f;
}

const bind_entries: [rules.len]BindEntry = blk: {
    @setEvalBranchQuota(20_000);
    var out: [rules.len]BindEntry = undefined;
    for (rules, 0..) |Rule, idx| {
        var lanes: [3]c.Lane = .{ .int, .int, .int };
        for (0..Rule.arity) |i| lanes[i] = Rule.in_lanes[i];
        out[idx] = .{
            .op = Rule.op,
            .arity = Rule.arity,
            .in_lanes = lanes,
            .bind = makeRuleBinder(Rule, idx),
        };
    }
    break :blk out;
};

fn bindRuleArity(op: OpId, comptime arity: usize, operands: [3]Operand, extra: CallExtra) ?BoundRule {
    var matched: ?BoundRule = null;
    for (&bind_entries) |e| {
        if (e.arity != arity or !OpId.eql(op, e.op)) continue;
        var lanes_match = true;
        inline for (0..arity) |i| {
            if (operands[i].meaning.lane() != e.in_lanes[i]) lanes_match = false;
        }
        if (lanes_match) {
            if (e.bind(operands, extra)) |res| {
                std.debug.assert(matched == null);
                matched = res;
                if (builtin.mode != .debug) return matched;
            }
        }
    }
    return matched;
}

pub fn bindUnary(op: UnaryOp, a0: Operand) ?BoundRule {
    return bindRuleArity(.{ .unary = op }, 1, .{ a0, undefined, undefined }, .none);
}

pub fn bindBinOp(op: ast.Op, l: Operand, r: Operand) ?BoundRule {
    if (bindRuleArity(.{ .bin = op }, 2, .{ l, r, undefined }, .none)) |b| return b;
    if (l.meaning == .decimal or r.meaning == .decimal) {
        return bindRuleArity(.dec_float_bin, 2, .{ l, r, undefined }, .{ .bin_op = op });
    }
    return null;
}

pub fn bindFunc(func: ast.Func, args: []const Operand) ?BoundRule {
    return bindFuncWith(func, args, .none);
}

pub fn bindFuncWith(func: ast.Func, args: []const Operand, extra: CallExtra) ?BoundRule {
    return switch (args.len) {
        1 => bindRuleArity(.{ .func = func }, 1, .{ args[0], undefined, undefined }, extra),
        2 => bindRuleArity(.{ .func = func }, 2, .{ args[0], args[1], undefined }, extra),
        3 => bindRuleArity(.{ .func = func }, 3, .{ args[0], args[1], args[2] }, extra),
        else => null,
    };
}

pub fn bindCastInt(a0: Operand, target: ast.IntType, lenient: bool) ?BoundRule {
    return bindRuleArity(.cast_int, 1, .{ a0, undefined, undefined }, .{ .cast_int = .{ .target = target, .lenient = lenient } });
}

pub fn bindCastTemporal(a0: Operand, to_date: bool, lenient: bool) ?BoundRule {
    return bindRuleArity(.cast_temporal, 1, .{ a0, undefined, undefined }, .{ .cast_temporal = .{ .to_date = to_date, .lenient = lenient } });
}

pub fn bindWidenTime(a0: Operand, target: c.Meaning.TimeUnit) ?BoundRule {
    return bindRuleArity(.widen_time, 1, .{ a0, undefined, undefined }, .{ .time_unit = target });
}

pub fn isWidenTime(bound: BoundRule) bool {
    return bind_entries[bound.rule_idx].op.eql(.widen_time);
}

pub fn bindToEpoch(a0: Operand, unit: calendar.EpochUnit) ?BoundRule {
    return bindRuleArity(.to_epoch, 1, .{ a0, undefined, undefined }, .{ .epoch_unit = unit });
}

pub fn bindTextFn(a0: Operand, tf: TextFn) ?BoundRule {
    return bindRuleArity(.text_fn, 1, .{ a0, undefined, undefined }, .{ .text_fn = tf });
}

/// The binary operator that `bound` is, or null if it is anything else.
pub fn binOpOf(bound: BoundRule) ?ast.Op {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) return if (Rule.op == .bin) Rule.op.bin else null;
    }
    return null;
}

pub fn opOf(bound: BoundRule) OpId {
    return bind_entries[bound.rule_idx].op;
}

/// Whether `bound` makes a DATE of whole numbers: of one that counts days, or of a year, a month and a day.
pub fn isMakeDate(bound: BoundRule) bool {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) return Rule.op == .func and Rule.op.func == .make_date;
    }
    return false;
}

/// True iff `bound` is a binary numeric operator other than `/` (`.add`, `.sub`, `.mul`, `.intdiv`, `.mod`).
pub fn isBinArithRule(bound: BoundRule) bool {
    return switch (binOpOf(bound) orelse return false) {
        .add, .sub, .mul, .intdiv, .mod => true,
        else => false,
    };
}

/// Whether `bound` can produce a NULL result when all of its inputs are non-null
/// (kernels with optional payloads, respecting `ctx.lenient` on casts and `make_date`).
pub fn mayProduceNull(bound: BoundRule) bool {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            if (!comptime Rule.may_produce_null) return false;
            if (comptime @typeInfo(Rule.Ctx) == .@"struct" and @hasField(Rule.Ctx, "lenient")) {
                return bound.getCtx(Rule.Ctx).lenient;
            }
            return true;
        }
    }
    return true;
}

/// True iff `bound` is any `CAST` / `TRY_CAST` rule (used by `BoundExpr.involvesFloat`).
pub fn isCastRule(bound: BoundRule) bool {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            return switch (Rule.op) {
                .cast_int, .cast_temporal => true,
                .func => |f| switch (f) {
                    .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_text, .cast_date, .cast_timestamp, .cast_bool => true,
                    else => false,
                },
                else => false,
            };
        }
    }
    return false;
}

// ============================================================
// Generic dispatch across all 5 lanes and arities 1, 2, 3
// ============================================================

fn extractScalar(comptime T: type, row: ScalarRow) anyerror!T {
    return switch (T) {
        void => {},
        bool => switch (row) {
            .boolean => |v| v,
            else => error.TypeMismatch,
        },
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
        c.Text => switch (row) {
            .bytes => |v| v,
            else => error.TypeMismatch,
        },
        else => @compileError("unsupported scalar type"),
    };
}

fn wrapScalar(comptime T: type, v: T) ScalarRow {
    return switch (T) {
        bool => .{ .boolean = v },
        i64 => .{ .int = v },
        i128 => .{ .wide = v },
        f64 => .{ .double = v },
        c.Text => .{ .bytes = v },
        else => @compileError("unsupported scalar type"),
    };
}

pub fn evalScalarRule(bound: BoundRule, args: [3]ScalarRow, scratch: std.mem.Allocator) anyerror!ScalarRow {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            const ctx = bound.getCtx(Rule.Ctx);
            const a0 = try extractScalar(Rule.A0, args[0]);
            const a1 = try extractScalar(Rule.A1, args[1]);
            const a2 = try extractScalar(Rule.A2, args[2]);
            const res = try Rule.call(ctx, a0, a1, a2, scratch);
            return if (res) |v| wrapScalar(Rule.Out, v) else .null_;
        }
    }
    unreachable;
}

fn valAsConst(comptime T: type, v: Val) ?T {
    return switch (T) {
        void => {},
        bool => if (v == .bool_const) v.bool_const else null,
        i64 => if (v == .int_const) v.int_const else null,
        i128 => if (v == .wide_const) v.wide_const else null,
        f64 => if (v == .double_const) v.double_const else null,
        c.Text => if (v == .bytes_const) v.bytes_const else null,
        else => @compileError("unsupported const type"),
    };
}

fn wrapConstVal(comptime T: type, v: T) Val {
    return switch (T) {
        bool => .{ .bool_const = v },
        i64 => .{ .int_const = v },
        i128 => .{ .wide_const = v },
        f64 => .{ .double_const = v },
        c.Text => .{ .bytes_const = v },
        else => @compileError("unsupported const type"),
    };
}

fn plainSlice(comptime T: type, data: @FieldType(c.Column, "data")) ?[]const T {
    return switch (T) {
        bool => if (data == .boolean) data.boolean else null,
        i64 => if (data == .int) data.int else null,
        i128 => if (data == .wide) data.wide else null,
        f64 => if (data == .double) data.double else null,
        c.Text => if (data == .bytes) data.bytes else null,
        else => @compileError("unsupported slice type"),
    };
}

fn dictPlainSlice(comptime T: type, p: c.Plain) []const T {
    return switch (T) {
        bool => p.boolean,
        i64 => p.int,
        i128 => p.wide,
        f64 => p.double,
        c.Text => p.bytes,
        else => @compileError("unsupported dict slice type"),
    };
}

fn wrapPlain(comptime T: type, s: []const T) c.Plain {
    return switch (T) {
        bool => .{ .boolean = s },
        i64 => .{ .int = s },
        i128 => .{ .wide = s },
        f64 => .{ .double = s },
        c.Text => .{ .bytes = s },
        else => @compileError("unsupported plain type"),
    };
}

fn wrapColData(comptime T: type, s: []const T) @FieldType(c.Column, "data") {
    return switch (T) {
        bool => .{ .boolean = s },
        i64 => .{ .int = s },
        i128 => .{ .wide = s },
        f64 => .{ .double = s },
        c.Text => .{ .bytes = s },
        else => @compileError("unsupported col data type"),
    };
}

pub fn hasAnyKept(keep: []const u64, len: usize) bool {
    if (len == 0) return false;
    if (keep.len == 0) return true;
    const words = wordCount(len);
    for (0..words) |w| {
        const rem = @min(64, len - w * 64);
        if ((keep[w] & fullMask(rem)) != 0) return true;
    }
    return false;
}

pub fn buildActiveMask(
    a: std.mem.Allocator,
    len: usize,
    keep: []const u64,
    v1: []const u64,
    v2: []const u64,
) !?[]u64 {
    return buildActiveMask3(a, len, keep, v1, v2, &.{});
}

pub fn buildActiveMask3(
    a: std.mem.Allocator,
    len: usize,
    keep: []const u64,
    v0: []const u64,
    v1: []const u64,
    v2: []const u64,
) !?[]u64 {
    if (keep.len == 0 and v0.len == 0 and v1.len == 0 and v2.len == 0) return null;
    const words = wordCount(len);
    const mask = try a.alloc(u64, words);
    initMask(mask, keep, len);
    if (v0.len > 0) for (mask, v0[0..words]) |*m, v| {
        m.* &= v;
    };
    if (v1.len > 0) for (mask, v1[0..words]) |*m, v| {
        m.* &= v;
    };
    if (v2.len > 0) for (mask, v2[0..words]) |*m, v| {
        m.* &= v;
    };
    return mask;
}

pub fn intersectOutValid(a: std.mem.Allocator, len: usize, v1: []const u64, v2: []const u64) ![]const u64 {
    return intersectOutValid3(a, len, v1, v2, &.{});
}

pub fn intersectOutValid3(
    a: std.mem.Allocator,
    len: usize,
    v0: []const u64,
    v1: []const u64,
    v2: []const u64,
) ![]const u64 {
    const count: u8 = @as(u8, @intFromBool(v0.len > 0)) + @intFromBool(v1.len > 0) + @intFromBool(v2.len > 0);
    if (count == 0) return &.{};
    if (count == 1) return if (v0.len > 0) v0 else if (v1.len > 0) v1 else v2;
    const words = wordCount(len);
    const out = try a.alloc(u64, words);
    initMask(out, &.{}, len);
    if (v0.len > 0) for (out, v0[0..words]) |*dst, v| {
        dst.* &= v;
    };
    if (v1.len > 0) for (out, v1[0..words]) |*dst, v| {
        dst.* &= v;
    };
    if (v2.len > 0) for (out, v2[0..words]) |*dst, v| {
        dst.* &= v;
    };
    return out;
}

/// Allocate a private mutable validity bitmap (never aliasing input columns), initialized from `base_valid`.
fn privateOutValid(a: std.mem.Allocator, len: usize, base_valid: []const u64) ![]u64 {
    const words = wordCount(len);
    const out = try a.alloc(u64, words);
    if (base_valid.len > 0) {
        @memcpy(out, base_valid[0..words]);
        const rem = len & 63;
        if (rem != 0 and words > 0) out[words - 1] &= fullMask(rem);
    } else {
        initMask(out, &.{}, len);
    }
    return out;
}

pub fn countActive(active: ?[]const u64, len: usize) usize {
    const m = active orelse return len;
    var total: usize = 0;
    for (m) |w| total += @popCount(w);
    return total;
}

/// Evaluate a bound rule (arity 1, 2, or 3) over a tile:
/// - `.vector` rules keep their direct-inlined SIMD path (`evalVectorRuleTile`) for zero overhead.
/// - `.scalar_only` rules share one `ScalarDispatch(A0, A1, A2, Out, optional)` per lane signature
///   calling `Rule.runSlice` once per tile / dictionary / gather chunk (inlined kernel, ~300 B/rule).
pub fn evalTileRule(
    bound: BoundRule,
    a: std.mem.Allocator,
    args: [3]Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    @setEvalBranchQuota(20_000);
    inline for (rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            if (comptime Rule.mode == .vector) {
                return evalVectorRuleTile(Rule, bound.getCtx(Rule.Ctx), a, args, len, keep);
            }
            return ScalarDispatch(Rule.A0, Rule.A1, Rule.A2, Rule.Out, Rule.optional).evalTile(
                Rule.runSlice,
                &bound.ctx_bytes,
                a,
                args,
                len,
                keep,
            );
        }
    }
    unreachable;
}

fn evalRuleTile(
    comptime Rule: type,
    ctx: Rule.Ctx,
    a: std.mem.Allocator,
    args: [3]Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    if (comptime Rule.mode == .vector) {
        return evalVectorRuleTile(Rule, ctx, a, args, len, keep);
    }
    const ctx_bytes = BoundRule.putCtx(Rule.Ctx, ctx);
    return ScalarDispatch(Rule.A0, Rule.A1, Rule.A2, Rule.Out, Rule.optional).evalTile(
        Rule.runSlice,
        &ctx_bytes,
        a,
        args,
        len,
        keep,
    );
}

/// Shared scalar tile dispatch monomorphized once per `(A0, A1, A2, Out, optional)` lane signature.
fn ScalarDispatch(
    comptime A0: type,
    comptime A1: type,
    comptime A2: type,
    comptime Out: type,
    comptime optional: bool,
) type {
    const arity: usize = if (A1 == void) 1 else if (A2 == void) 2 else 3;
    const BlockFn = *const fn (
        *const [max_ctx_size]u8,
        SliceArg(A0),
        SliceArg(A1),
        SliceArg(A2),
        ?[]const u64,
        []Out,
        ?[]u64,
        std.mem.Allocator,
        *regex.Scratch,
    ) anyerror!void;

    return struct {
        fn argType(comptime slot: usize) type {
            return switch (slot) {
                0 => A0,
                1 => A1,
                2 => A2,
                else => comptime unreachable,
            };
        }

        noinline fn evalTile(
            run_slice: BlockFn,
            ctx_bytes: *const [max_ctx_size]u8,
            a: std.mem.Allocator,
            args: [3]Val,
            len: usize,
            keep: []const u64,
        ) anyerror!Val {
            if (!hasAnyKept(keep, len)) return .null_const;

            var re_scratch: regex.Scratch = .init(a);
            defer re_scratch.deinit();

            const c0 = valAsConst(A0, args[0]);
            const c1 = valAsConst(A1, args[1]);
            const c2 = valAsConst(A2, args[2]);
            if (c0 != null and c1 != null and c2 != null) {
                const v0 = c0.?;
                const v1 = c1.?;
                const v2 = c2.?;
                var out_one: [1]Out = undefined;
                var valid_one = [1]u64{1};
                try run_slice(
                    ctx_bytes,
                    SliceArg(A0).scalar(&v0),
                    if (comptime arity >= 2) SliceArg(A1).scalar(&v1) else {},
                    if (comptime arity >= 3) SliceArg(A2).scalar(&v2) else {},
                    null,
                    &out_one,
                    if (comptime optional) &valid_one else null,
                    a,
                    &re_scratch,
                );
                if (comptime optional) {
                    if ((valid_one[0] & 1) == 0) return .null_const;
                }
                return wrapConstVal(Out, out_one[0]);
            }

            if (comptime arity == 1) {
                if (args[0] == .column and args[0].column.data == .dictionary) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 0, args[0].column, {}, {}, len, keep) };
                }
            } else if (comptime arity == 2) {
                if (args[0] == .column and args[0].column.data == .dictionary and c1 != null) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 0, args[0].column, c1.?, {}, len, keep) };
                }
                if (args[1] == .column and args[1].column.data == .dictionary and c0 != null) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 1, args[1].column, c0.?, {}, len, keep) };
                }
            } else {
                if (args[0] == .column and args[0].column.data == .dictionary and c1 != null and c2 != null) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 0, args[0].column, c1.?, c2.?, len, keep) };
                }
                if (args[1] == .column and args[1].column.data == .dictionary and c0 != null and c2 != null) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 1, args[1].column, c0.?, c2.?, len, keep) };
                }
                if (args[2] == .column and args[2].column.data == .dictionary and c0 != null and c1 != null) {
                    return .{ .column = try evalOneDict(run_slice, ctx_bytes, a, &re_scratch, 2, args[2].column, c0.?, c1.?, len, keep) };
                }
            }

            const v0: []const u64 = if (args[0] == .column) args[0].column.valid else &.{};
            const v1: []const u64 = if (arity >= 2 and args[1] == .column) args[1].column.valid else &.{};
            const v2: []const u64 = if (arity >= 3 and args[2] == .column) args[2].column.valid else &.{};
            const active = try buildActiveMask3(a, len, keep, v0, v1, v2);
            const base_valid = try intersectOutValid3(a, len, v0, v1, v2);
            const out_valid_mut: ?[]u64 = if (comptime optional) try privateOutValid(a, len, base_valid) else null;
            const out_valid: []const u64 = if (out_valid_mut) |m| m else base_valid;
            const out = try a.alloc(Out, len);

            if (comptime arity == 1) {
                if (active != null) @memset(out, zeroOf(Out));
                const s0 = SliceArg(A0).slice(plainSlice(A0, args[0].column.data).?[0..len]);
                try run_slice(ctx_bytes, s0, {}, {}, active, out, out_valid_mut, a, &re_scratch);
            } else if (comptime arity == 2) {
                const p0 = if (args[0] == .column) plainSlice(A0, args[0].column.data) else null;
                const p1 = if (args[1] == .column) plainSlice(A1, args[1].column.data) else null;
                if ((c0 != null or p0 != null) and (c1 != null or p1 != null)) {
                    if (active != null) @memset(out, zeroOf(Out));
                    const sc0 = c0 orelse zeroOf(A0);
                    const sc1 = c1 orelse zeroOf(A1);
                    const s0 = if (c0 != null) SliceArg(A0).scalar(&sc0) else SliceArg(A0).slice(p0.?[0..len]);
                    const s1 = if (c1 != null) SliceArg(A1).scalar(&sc1) else SliceArg(A1).slice(p1.?[0..len]);
                    try run_slice(ctx_bytes, s0, s1, {}, active, out, out_valid_mut, a, &re_scratch);
                } else {
                    try runGathered2(run_slice, ctx_bytes, args[0].column, args[1].column, active, out, out_valid_mut, a, &re_scratch);
                }
            } else {
                const p0 = if (args[0] == .column) plainSlice(A0, args[0].column.data) else null;
                const p1 = if (args[1] == .column) plainSlice(A1, args[1].column.data) else null;
                const p2 = if (args[2] == .column) plainSlice(A2, args[2].column.data) else null;
                if ((c0 != null or p0 != null) and (c1 != null or p1 != null) and (c2 != null or p2 != null)) {
                    if (active != null) @memset(out, zeroOf(Out));
                    const sc0 = c0 orelse zeroOf(A0);
                    const sc1 = c1 orelse zeroOf(A1);
                    const sc2 = c2 orelse zeroOf(A2);
                    const s0 = if (c0 != null) SliceArg(A0).scalar(&sc0) else SliceArg(A0).slice(p0.?[0..len]);
                    const s1 = if (c1 != null) SliceArg(A1).scalar(&sc1) else SliceArg(A1).slice(p1.?[0..len]);
                    const s2 = if (c2 != null) SliceArg(A2).scalar(&sc2) else SliceArg(A2).slice(p2.?[0..len]);
                    try run_slice(ctx_bytes, s0, s1, s2, active, out, out_valid_mut, a, &re_scratch);
                } else {
                    try runGathered3(run_slice, ctx_bytes, args, active, out, out_valid_mut, a, &re_scratch);
                }
            }
            return .{ .column = .{ .valid = out_valid, .data = wrapColData(Out, out) } };
        }

        fn evalOneDict(
            run_slice: BlockFn,
            ctx_bytes: *const [max_ctx_size]u8,
            a: std.mem.Allocator,
            re_scratch: *regex.Scratch,
            comptime dict_slot: usize,
            col: c.Column,
            other_a: anytype,
            other_b: anytype,
            len: usize,
            keep: []const u64,
        ) anyerror!c.Column {
            const ColT = argType(dict_slot);
            const d = col.data.dictionary;
            const dvals = dictPlainSlice(ColT, d.values);
            const active = try buildActiveMask(a, len, keep, col.valid, &.{});
            const kept = countActive(active, len);
            const out_valid_mut: ?[]u64 = if (comptime optional) try privateOutValid(a, len, col.valid) else null;
            const out_valid: []const u64 = if (out_valid_mut) |m| m else col.valid;

            if (kept == 0) {
                const out = try a.alloc(Out, len);
                @memset(out, zeroOf(Out));
                return .{ .valid = out_valid, .data = wrapColData(Out, out) };
            }

            const oa_val = other_a;
            const ob_val = other_b;
            const callChunk = struct {
                inline fn go(
                    f: BlockFn,
                    cb: *const [max_ctx_size]u8,
                    src: []const ColT,
                    oa: *const @TypeOf(oa_val),
                    ob: *const @TypeOf(ob_val),
                    mask: ?[]const u64,
                    dst: []Out,
                    dst_valid: ?[]u64,
                    scratch: std.mem.Allocator,
                    rs: *regex.Scratch,
                ) anyerror!void {
                    switch (arity) {
                        1 => try f(cb, SliceArg(A0).slice(src), {}, {}, mask, dst, dst_valid, scratch, rs),
                        2 => if (dict_slot == 0)
                            try f(cb, SliceArg(A0).slice(src), SliceArg(A1).scalar(oa), {}, mask, dst, dst_valid, scratch, rs)
                        else
                            try f(cb, SliceArg(A0).scalar(oa), SliceArg(A1).slice(src), {}, mask, dst, dst_valid, scratch, rs),
                        3 => switch (dict_slot) {
                            0 => try f(cb, SliceArg(A0).slice(src), SliceArg(A1).scalar(oa), SliceArg(A2).scalar(ob), mask, dst, dst_valid, scratch, rs),
                            1 => try f(cb, SliceArg(A0).scalar(oa), SliceArg(A1).slice(src), SliceArg(A2).scalar(ob), mask, dst, dst_valid, scratch, rs),
                            2 => try f(cb, SliceArg(A0).scalar(oa), SliceArg(A1).scalar(ob), SliceArg(A2).slice(src), mask, dst, dst_valid, scratch, rs),
                            else => comptime unreachable,
                        },
                        else => comptime unreachable,
                    }
                }
            }.go;

            // Sparse path: gather active rows into 64-row chunks -> 1 block call per 64 kept rows.
            if (dvals.len > kept) {
                const out = try a.alloc(Out, len);
                @memset(out, zeroOf(Out));
                var in_buf: [gather_chunk]ColT = undefined;
                var row_buf: [gather_chunk]usize = undefined;
                var out_buf: [gather_chunk]Out = undefined;
                var k: usize = 0;
                const words = wordCount(len);
                for (0..words) |w| {
                    const base = w * 64;
                    const rem = @min(64, len - base);
                    var bits = if (active) |m| m[w] else fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const row = base + bi;
                        in_buf[k] = dvals[d.codes[row]];
                        row_buf[k] = row;
                        k += 1;
                        if (k == gather_chunk) {
                            var v_chunk: [gather_chunk / 64]u64 = @splat(~@as(u64, 0));
                            try callChunk(run_slice, ctx_bytes, in_buf[0..k], &oa_val, &ob_val, null, out_buf[0..k], if (comptime optional) &v_chunk else null, a, re_scratch);
                            for (0..k) |j| {
                                const r = row_buf[j];
                                out[r] = out_buf[j];
                                if (comptime optional) {
                                    if ((v_chunk[j / 64] & (@as(u64, 1) << @intCast(j % 64))) == 0) {
                                        out_valid_mut.?[r / 64] &= ~(@as(u64, 1) << @intCast(r % 64));
                                    }
                                }
                            }
                            k = 0;
                        }
                    }
                }
                if (k > 0) {
                    var v_chunk: [gather_chunk / 64]u64 = @splat(~@as(u64, 0));
                    try callChunk(run_slice, ctx_bytes, in_buf[0..k], &oa_val, &ob_val, null, out_buf[0..k], if (comptime optional) &v_chunk else null, a, re_scratch);
                    for (0..k) |j| {
                        const r = row_buf[j];
                        out[r] = out_buf[j];
                        if (comptime optional) {
                            if ((v_chunk[j / 64] & (@as(u64, 1) << @intCast(j % 64))) == 0) {
                                out_valid_mut.?[r / 64] &= ~(@as(u64, 1) << @intCast(r % 64));
                            }
                        }
                    }
                }
                return .{ .valid = out_valid, .data = wrapColData(Out, out) };
            }

            // Lazy dictionary path: collect bitmask of codes referenced by active rows, then
            // evaluate all referenced dictionary entries in ONE single `run_slice` call.
            shapes.mark(.eval_arith_dict_lazy, len);
            const dwords = wordCount(dvals.len);
            var stack_used: [stack_dict_max / 64]u64 = undefined;
            const used_mask: []u64 = if (dwords <= stack_used.len) stack_used[0..dwords] else try a.alloc(u64, dwords);
            var stack_seen: [stack_dict_max]bool = undefined;
            const seen = if (dvals.len <= stack_seen.len) stack_seen[0..dvals.len] else try a.alloc(bool, dvals.len);
            markUsed(d.codes[0..len], active, seen);
            for (used_mask, 0..) |*word, w| {
                word.* = 0;
                for (seen[w * 64 .. @min(seen.len, w * 64 + 64)], 0..) |one, bit| word.* |= @as(u64, @intFromBool(one)) << @intCast(bit);
            }
            const words = wordCount(len);

            const dict_out = try a.alloc(Out, dvals.len);
            @memset(dict_out, zeroOf(Out));
            var stack_dvalid: [stack_dict_max / 64]u64 = undefined;
            const dvalid: ?[]u64 = if (comptime optional) blk: {
                const dv = if (dwords <= stack_dvalid.len) stack_dvalid[0..dwords] else try a.alloc(u64, dwords);
                @memset(dv, ~@as(u64, 0));
                break :blk dv;
            } else null;

            callChunk(run_slice, ctx_bytes, dvals, &oa_val, &ob_val, used_mask, dict_out, dvalid, a, re_scratch) catch |err| {
                if (err == error.OutOfMemory or err == error.Canceled) return err;
                // Cold error path: dictionary-order evaluation faulted; re-evaluate active rows in row order
                // so the first active failing row wins.
                var one_out: [1]Out = undefined;
                for (0..words) |w| {
                    const base = w * 64;
                    const rem = @min(64, len - base);
                    var bits = if (active) |m| m[w] else fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const code = d.codes[base + bi];
                        var one_valid = [1]u64{1};
                        try callChunk(run_slice, ctx_bytes, dvals[code..][0..1], &oa_val, &ob_val, null, &one_out, if (comptime optional) &one_valid else null, a, re_scratch);
                    }
                }
                return err;
            };

            if (comptime optional) {
                const dv = dvalid.?;
                for (0..words) |w| {
                    const base = w * 64;
                    const rem = @min(64, len - base);
                    var bits = if (active) |m| m[w] else fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const code = d.codes[base + bi];
                        if ((dv[code >> 6] & (@as(u64, 1) << @as(u6, @truncate(code)))) == 0) {
                            out_valid_mut.?[w] &= ~(@as(u64, 1) << bi);
                        }
                    }
                }
            }
            return .{ .valid = out_valid, .data = .{ .dictionary = .{ .values = wrapPlain(Out, dict_out), .codes = d.codes[0..len] } } };
        }

        fn runGathered2(
            run_slice: BlockFn,
            ctx_bytes: *const [max_ctx_size]u8,
            lc: c.Column,
            rc: c.Column,
            active: ?[]const u64,
            out: []Out,
            out_valid: ?[]u64,
            scratch: std.mem.Allocator,
            re_scratch: *regex.Scratch,
        ) anyerror!void {
            shapes.mark(.eval_arith_gathered, out.len);
            var lbuf: [gather_chunk]A0 = undefined;
            var rbuf: [gather_chunk]A1 = undefined;
            var start: usize = 0;
            while (start < out.len) {
                const n = @min(gather_chunk, out.len - start);
                const w0 = start / 64;
                const nw = wordCount(n);
                const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + nw] else null;
                const sub_valid: ?[]u64 = if (out_valid) |m| m[w0 .. w0 + nw] else null;
                if (sub_active != null) @memset(out[start..][0..n], zeroOf(Out));
                const ls = chunkOf(A0, lc, start, sub_active, lbuf[0..n]);
                const rs = chunkOf(A1, rc, start, sub_active, rbuf[0..n]);
                try run_slice(ctx_bytes, SliceArg(A0).slice(ls), SliceArg(A1).slice(rs), {}, sub_active, out[start..][0..n], sub_valid, scratch, re_scratch);
                start += n;
            }
        }

        fn runGathered3(
            run_slice: BlockFn,
            ctx_bytes: *const [max_ctx_size]u8,
            args: [3]Val,
            active: ?[]const u64,
            out: []Out,
            out_valid: ?[]u64,
            scratch: std.mem.Allocator,
            re_scratch: *regex.Scratch,
        ) anyerror!void {
            shapes.mark(.eval_arith_gathered, out.len);
            var b0: [gather_chunk]A0 = undefined;
            var b1: [gather_chunk]A1 = undefined;
            var b2: [gather_chunk]A2 = undefined;
            var start: usize = 0;
            while (start < out.len) {
                const n = @min(gather_chunk, out.len - start);
                const w0 = start / 64;
                const nw = wordCount(n);
                const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + nw] else null;
                const sub_valid: ?[]u64 = if (out_valid) |m| m[w0 .. w0 + nw] else null;
                if (sub_active != null) @memset(out[start..][0..n], zeroOf(Out));
                const c0 = valAsConst(A0, args[0]);
                const c1 = valAsConst(A1, args[1]);
                const c2 = valAsConst(A2, args[2]);
                const sc0 = c0 orelse zeroOf(A0);
                const sc1 = c1 orelse zeroOf(A1);
                const sc2 = c2 orelse zeroOf(A2);
                const s0 = if (c0 != null) SliceArg(A0).scalar(&sc0) else SliceArg(A0).slice(chunkOf(A0, args[0].column, start, sub_active, b0[0..n]));
                const s1 = if (c1 != null) SliceArg(A1).scalar(&sc1) else SliceArg(A1).slice(chunkOf(A1, args[1].column, start, sub_active, b1[0..n]));
                const s2 = if (c2 != null) SliceArg(A2).scalar(&sc2) else SliceArg(A2).slice(chunkOf(A2, args[2].column, start, sub_active, b2[0..n]));
                try run_slice(ctx_bytes, s0, s1, s2, sub_active, out[start..][0..n], sub_valid, scratch, re_scratch);
                start += n;
            }
        }
    };
}

/// Direct-inlined tile dispatch for `.vector` rules (arity 1 or 2, non-optional) so SIMD hot loops pay zero overhead.
noinline fn evalVectorRuleTile(
    comptime Rule: type,
    ctx: Rule.Ctx,
    a: std.mem.Allocator,
    args: [3]Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    comptime std.debug.assert(Rule.mode == .vector and !Rule.optional and Rule.arity <= 2);
    if (!hasAnyKept(keep, len)) return .null_const;

    const c0 = valAsConst(Rule.A0, args[0]);
    const c1 = valAsConst(Rule.A1, args[1]);
    if (c0 != null and c1 != null) {
        const res = try Rule.call(ctx, c0.?, c1.?, {}, a);
        return if (res) |v| wrapConstVal(Rule.Out, v) else .null_const;
    }

    if (comptime Rule.arity == 1) {
        if (args[0] == .column and args[0].column.data == .dictionary) {
            return .{ .column = try evalOneDictVector(Rule, ctx, a, 0, args[0].column, {}, len, keep) };
        }
    } else {
        if (args[0] == .column and args[0].column.data == .dictionary and c1 != null) {
            return .{ .column = try evalOneDictVector(Rule, ctx, a, 0, args[0].column, c1.?, len, keep) };
        }
        if (args[1] == .column and args[1].column.data == .dictionary and c0 != null) {
            return .{ .column = try evalOneDictVector(Rule, ctx, a, 1, args[1].column, c0.?, len, keep) };
        }
    }

    const v0: []const u64 = if (args[0] == .column) args[0].column.valid else &.{};
    const v1: []const u64 = if (Rule.arity >= 2 and args[1] == .column) args[1].column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v0, v1);
    const out_valid = try intersectOutValid(a, len, v0, v1);
    const out = try a.alloc(Rule.Out, len);

    if (comptime Rule.arity == 1) {
        const s0 = plainSlice(Rule.A0, args[0].column.data).?[0..len];
        try Rule.vec.run(ctx, SliceSrc(Rule.A0){ .vals = s0 }, active, out);
    } else if (args[0] == .column and c1 != null) {
        const ls = plainSlice(Rule.A0, args[0].column.data).?[0..len];
        try Rule.vec.run(ctx, SliceSrc(Rule.A0){ .vals = ls }, ConstSrc(Rule.A1){ .val = c1.? }, active, out);
    } else if (args[1] == .column and c0 != null) {
        const rs = plainSlice(Rule.A1, args[1].column.data).?[0..len];
        try Rule.vec.run(ctx, ConstSrc(Rule.A0){ .val = c0.? }, SliceSrc(Rule.A1){ .vals = rs }, active, out);
    } else {
        const l_plain = plainSlice(Rule.A0, args[0].column.data);
        const r_plain = plainSlice(Rule.A1, args[1].column.data);
        if (l_plain != null and r_plain != null) {
            try Rule.vec.run(ctx, SliceSrc(Rule.A0){ .vals = l_plain.?[0..len] }, SliceSrc(Rule.A1){ .vals = r_plain.?[0..len] }, active, out);
        } else {
            try runGathered2Vector(Rule, ctx, args[0].column, args[1].column, active, out);
        }
    }
    return .{ .column = .{ .valid = out_valid, .data = wrapColData(Rule.Out, out) } };
}

/// Set those of `used` that some wanted row has as its code. The rows after that are left out once all are set. Nothing
/// that is written is read again for the next row: with few entries that would make each row wait for the one before.
pub fn markUsed(codes: []const u32, active: ?[]const u64, used: []bool) void {
    @memset(used, false);
    for (0..wordCount(codes.len)) |w| {
        if (w > 0 and w % 16 == 0 and used.len <= 1024 and std.mem.indexOfScalar(u8, @ptrCast(used), 0) == null) return;
        const rest = codes[w * 64 ..];
        const all = fullMask(@min(64, rest.len));
        var bits = if (active) |mask| mask[w] else all;
        if (bits == ~@as(u64, 0)) {
            for (rest[0..64]) |code| used[code] = true;
        } else {
            while (bits != 0) : (bits &= bits - 1) used[rest[@ctz(bits)]] = true;
        }
    }
}

fn evalOneDictVector(
    comptime Rule: type,
    ctx: Rule.Ctx,
    a: std.mem.Allocator,
    comptime dict_slot: usize,
    col: c.Column,
    other_a: anytype,
    len: usize,
    keep: []const u64,
) anyerror!c.Column {
    const ColT = Rule.argType(dict_slot);
    const d = col.data.dictionary;
    const dvals = dictPlainSlice(ColT, d.values);
    const active = try buildActiveMask(a, len, keep, col.valid, &.{});
    const kept = countActive(active, len);
    if (kept == 0) {
        const out = try a.alloc(Rule.Out, len);
        @memset(out, zeroOf(Rule.Out));
        return .{ .valid = col.valid, .data = wrapColData(Rule.Out, out) };
    }
    const callOne = struct {
        inline fn go(c_ctx: Rule.Ctx, dv: ColT, oa: @TypeOf(other_a), scratch: std.mem.Allocator) anyerror!?Rule.Out {
            return switch (Rule.arity) {
                1 => Rule.call(c_ctx, dv, {}, {}, scratch),
                2 => if (dict_slot == 0) Rule.call(c_ctx, dv, oa, {}, scratch) else Rule.call(c_ctx, oa, dv, {}, scratch),
                else => comptime unreachable,
            };
        }
    }.go;

    if (dvals.len > kept) {
        const out = try a.alloc(Rule.Out, len);
        @memset(out, zeroOf(Rule.Out));
        const words = wordCount(len);
        for (0..words) |w| {
            const base = w * 64;
            const rem = @min(64, len - base);
            var bits = if (active) |m| m[w] else fullMask(rem);
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                out[row] = (try callOne(ctx, dvals[d.codes[row]], other_a, a)).?;
            }
        }
        return .{ .valid = col.valid, .data = wrapColData(Rule.Out, out) };
    }

    const dict_out = try a.alloc(Rule.Out, dvals.len);
    if (comptime !Rule.fallible) {
        if (comptime Rule.arity == 1) {
            try Rule.vec.run(ctx, SliceSrc(Rule.A0){ .vals = dvals }, null, dict_out);
        } else if (dict_slot == 0) {
            try Rule.vec.run(ctx, SliceSrc(Rule.A0){ .vals = dvals }, ConstSrc(Rule.A1){ .val = other_a }, null, dict_out);
        } else {
            try Rule.vec.run(ctx, ConstSrc(Rule.A0){ .val = other_a }, SliceSrc(Rule.A1){ .vals = dvals }, null, dict_out);
        }
        return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = wrapPlain(Rule.Out, dict_out), .codes = d.codes[0..len] } } };
    }

    shapes.mark(.eval_arith_dict_lazy, len);
    var stack_seen: [stack_dict_max]bool = undefined;
    const seen: []bool = if (dvals.len <= stack_dict_max) stack_seen[0..dvals.len] else try a.alloc(bool, dvals.len);
    markUsed(d.codes[0..len], active, seen);
    for (dict_out, dvals, seen) |*to, value, one| {
        to.* = if (!one) zeroOf(Rule.Out) else (callOne(ctx, value, other_a, a) catch |err| {
            if (err == error.OutOfMemory or err == error.Canceled) return err;
            // The error of the first row that has one, and not of the first entry.
            for (d.codes[0..len], 0..) |code, row| {
                if (c.isSet(active orelse &.{}, row)) _ = try callOne(ctx, dvals[code], other_a, a);
            }
            return err;
        }).?;
    }
    return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = wrapPlain(Rule.Out, dict_out), .codes = d.codes[0..len] } } };
}

fn runGathered2Vector(
    comptime Rule: type,
    ctx: Rule.Ctx,
    lc: c.Column,
    rc: c.Column,
    active: ?[]const u64,
    out: []Rule.Out,
) anyerror!void {
    shapes.mark(.eval_arith_gathered, out.len);
    var lbuf: [gather_chunk]Rule.A0 = undefined;
    var rbuf: [gather_chunk]Rule.A1 = undefined;
    var start: usize = 0;
    while (start < out.len) {
        const n = @min(gather_chunk, out.len - start);
        const w0 = start / 64;
        const nw = wordCount(n);
        const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + nw] else null;
        const ls: SliceSrc(Rule.A0) = .{ .vals = chunkOf(Rule.A0, lc, start, sub_active, lbuf[0..n]) };
        const rs: SliceSrc(Rule.A1) = .{ .vals = chunkOf(Rule.A1, rc, start, sub_active, rbuf[0..n]) };
        try Rule.vec.run(ctx, ls, rs, sub_active, out[start..][0..n]);
        start += n;
    }
}

/// As many values as `room` has, from `start` on: the column's own if they stand side by side, or else in `room`. A lane
/// that isn't active can have any value, and its code can be one that the dictionary doesn't have.
fn chunkOf(comptime T: type, col: c.Column, start: usize, active: ?[]const u64, room: []T) []const T {
    if (plainSlice(T, col.data)) |values| return values[start..][0..room.len];
    const values = dictPlainSlice(T, col.data.dictionary.values);
    const codes = col.data.dictionary.codes[start..][0..room.len];
    const mask = active orelse {
        for (codes, room) |code, *to| to.* = values[code];
        return room;
    };
    for (0..wordCount(room.len)) |w| {
        const of_word = room[w * 64 ..][0..@min(64, room.len - w * 64)];
        var bits = mask[w] & fullMask(of_word.len);
        // With most of them active it's quicker to look at all than to look for those.
        if (@popCount(bits) >= 32) {
            for (codes[w * 64 ..][0..of_word.len], of_word) |code, *to| to.* = values[if (code < values.len) code else 0];
            continue;
        }
        @memset(of_word, zeroOf(T));
        while (bits != 0) : (bits &= bits - 1) of_word[@ctz(bits)] = values[codes[w * 64 + @ctz(bits)]];
    }
    return room;
}

// ============================================================
// Auto-generated loop-vs-scalar oracle test over every rule in `rules`
// ============================================================

fn sampleVal(comptime T: type, idx: usize) T {
    return switch (T) {
        bool => idx % 2 == 0,
        i64 => @as(i64, @intCast((idx % 13) + 1)) - 6,
        i128 => @as(i128, @intCast((idx % 13) + 1)) - 6,
        f64 => @as(f64, @floatFromInt(@as(i64, @intCast((idx % 13) + 1)) - 6)) + 0.25,
        c.Text => if (idx % 2 == 0) "42" else "-7",
        else => @compileError("unsupported sample type"),
    };
}

fn sampleNonZero(comptime T: type, idx: usize) T {
    const v = sampleVal(T, idx);
    return switch (T) {
        i64, i128 => if (v == 0) 3 else v,
        f64 => if (v == 0) 1.5 else v,
        else => v,
    };
}

fn sampleMeanings(comptime T: type) []const c.Meaning {
    return switch (T) {
        bool => &.{.boolean},
        i64 => &.{
            c.Meaning.int64,
            c.Meaning.int32,
            .{ .decimal = .{ .precision = 9, .scale = 2 } },
            .{ .decimal = .{ .precision = 18, .scale = 0 } },
            .{ .decimal = .{ .precision = 18, .scale = 2 } },
            .date,
            .{ .timestamp = .{ .unit = .micros, .utc = false } },
            .{ .time = .{ .unit = .millis, .utc = false } },
        },
        i128 => &.{
            c.Meaning.int128,
            c.Meaning.uint64,
            .{ .decimal = .{ .precision = 20, .scale = 2 } },
            .{ .decimal = .{ .precision = 38, .scale = 1 } },
            .{ .decimal = .{ .precision = 20, .scale = 3 } },
            .int96,
        },
        f64 => &.{c.Meaning.float64},
        c.Text => &.{ .text, .{ .binary = .{} }, .interval, .{ .float_list = .f16 } },
        else => @compileError("unsupported sample meaning"),
    };
}

fn sampleOperand(m: c.Meaning) Operand {
    return .{
        .meaning = m,
        .interval_lit = if (m == .interval) .{ .months = 1, .days = 2, .micros = 3_000_000 } else null,
    };
}

const oracle_fmt_pieces = [_]calendar.Format.Piece{.{ .field = .{ .spec = .year } }};

fn sampleExtras(comptime Rule: type) []const CallExtra {
    return switch (Rule.op) {
        .dec_float_bin => if (Rule.L == f64 or Rule.R == f64)
            &.{ .{ .bin_op = .add }, .{ .bin_op = .sub }, .{ .bin_op = .mul }, .{ .bin_op = .div }, .{ .bin_op = .intdiv }, .{ .bin_op = .mod } }
        else if (Rule.L == i128 or Rule.R == i128)
            &.{ .{ .bin_op = .div }, .{ .bin_op = .intdiv }, .{ .bin_op = .mod } }
        else
            &.{ .{ .bin_op = .div }, .{ .bin_op = .intdiv } },
        .cast_int => &.{
            .{ .cast_int = .{ .target = .i8, .lenient = false } },
            .{ .cast_int = .{ .target = .i16, .lenient = true } },
            .{ .cast_int = .{ .target = .i32, .lenient = false } },
            .{ .cast_int = .{ .target = .i64, .lenient = true } },
        },
        .cast_temporal => &.{
            .{ .cast_temporal = .{ .to_date = true, .lenient = false } },
            .{ .cast_temporal = .{ .to_date = false, .lenient = true } },
        },
        .widen_time => &.{
            .{ .time_unit = .micros },
            .{ .time_unit = .nanos },
        },
        .to_epoch => &.{
            .{ .epoch_unit = .ms },
            .{ .epoch_unit = .us },
            .{ .epoch_unit = .ns },
        },
        .text_fn => &.{
            .{ .text_fn = .{ .substring = .{ .start = 1, .len = 2 } } },
            .{ .text_fn = .{ .left = 1 } },
            .{ .text_fn = .{ .right = 1 } },
            .{ .text_fn = .upper },
            .{ .text_fn = .lower },
            .{ .text_fn = .trim },
            .{ .text_fn = .ltrim },
            .{ .text_fn = .rtrim },
            .{ .text_fn = .{ .replace = .{ .from = "4", .to = "X" } } },
            .{ .text_fn = .{ .lpad = .{ .width = 4, .pad = "0" } } },
            .{ .text_fn = .{ .rpad = .{ .width = 4, .pad = "0" } } },
            .{ .text_fn = .{ .split_part = .{ .sep = "-", .n = 1 } } },
            .{ .text_fn = .{ .repeat = 2 } },
        },
        .func => |f| switch (f) {
            .strpos => &.{.{ .str_lit = "2" }},
            .vector_distance => &.{
                .{ .distance = .{ .metric = .cosine } },
                .{ .distance = .{ .metric = .cosine_similarity } },
                .{ .distance = .{ .metric = .euclidean } },
                .{ .distance = .{ .metric = .inner_product } },
            },
            .str_test => &.{
                .{ .str_test = .{ .kind = .contains, .needle = "4" } },
                .{ .str_test = .{ .kind = .starts_with, .needle = "4" } },
                .{ .str_test = .{ .kind = .ends_with, .needle = "2" } },
            },
            .date_part => &.{ .{ .date_part = .year }, .{ .date_part = .month }, .{ .date_part = .dow } },
            .date_trunc => &.{ .{ .date_part = .day }, .{ .date_part = .month }, .{ .date_part = .year } },
            .date_diff => &.{ .{ .diff_part = .day }, .{ .diff_part = .month }, .{ .diff_part = .hour } },
            .date_name => &.{ .{ .date_name_dow = true }, .{ .date_name_dow = false } },
            .strftime => &.{.{ .strftime = .{ .pieces = &oracle_fmt_pieces } }},
            .round => if (Rule.family == .decimal)
                (if (Rule.A0 == i64 and Rule.Out == i128)
                    &.{.{ .round_digits = -1 }}
                else
                    &.{ .{ .round_digits = -1 }, .{ .round_digits = 0 }, .{ .round_digits = 2 } })
            else if (Rule.family == .double)
                &.{ .{ .round_digits = -1 }, .{ .round_digits = 0 }, .{ .round_digits = 2 } }
            else
                &.{ .{ .round_digits = 0 }, .{ .round_digits = 2 } },
            .math => if (Rule.arity == 1)
                &.{
                    .{ .math_fn = .cbrt },
                    .{ .math_fn = .asin },
                    .{ .math_fn = .acos },
                    .{ .math_fn = .atan },
                    .{ .math_fn = .sinh },
                    .{ .math_fn = .cosh },
                    .{ .math_fn = .tanh },
                    .{ .math_fn = .degrees },
                    .{ .math_fn = .radians },
                }
            else
                &.{.{ .math_fn = .atan2 }},
            .cast_double => &.{
                .{ .cast_double = .{ .lenient = false } },
                .{ .cast_double = .{ .lenient = true } },
            },
            .cast_dec => if (Rule.Out == i64)
                &.{
                    .{ .cast_dec = .{ .dec = .{ .precision = 10, .scale = 2 }, .lenient = false } },
                    .{ .cast_dec = .{ .dec = .{ .precision = 10, .scale = 1 }, .lenient = true } },
                }
            else
                &.{
                    .{ .cast_dec = .{ .dec = .{ .precision = 22, .scale = 3 }, .lenient = false } },
                    .{ .cast_dec = .{ .dec = .{ .precision = 22, .scale = 1 }, .lenient = true } },
                },
            .cast_text => &.{
                .{ .cast_text = .{ .lenient = false, .bare_col = true } },
                .{ .cast_text = .{ .lenient = true, .bare_col = true } },
            },
            else => &.{.none},
        },
        else => &.{.none},
    };
}

fn expectSameOut(comptime T: type, exp: T, got: T) !void {
    if (T == f64) {
        if (std.math.isNan(exp) and std.math.isNan(got)) return;
        try std.testing.expectEqual(@as(u64, @bitCast(exp)), @as(u64, @bitCast(got)));
        return;
    }
    if (T == c.Text) {
        try std.testing.expectEqualStrings(exp, got);
        return;
    }
    try std.testing.expectEqual(exp, got);
}

fn readOutAt(comptime T: type, col: c.Column, row: usize) T {
    return switch (col.data) {
        .dictionary => |d| dictPlainSlice(T, d.values)[d.codes[row]],
        else => plainSlice(T, col.data).?[row],
    };
}

test "eval_table: comptime rule table loop-vs-scalar oracle across arities, plain, const, dict, and masked lanes" {
    @setEvalBranchQuota(100_000);
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const len: usize = 71; // spans 1 full 64-lane word + 7-lane tail
    const keep = [_]u64{ 0xAAAA_5555_F0F0_0F0F, 0x0000_0000_0000_0055 };
    const valid = [_]u64{ 0xFFFF_FFFF_0FFF_FFFF, 0xFFFF_FFFF_FFFF_FFFF }; // dirty bits beyond len=71

    const re_rep = try regex.Replace.compile(a, "[0-9]+", "N", "g");
    const re_ext = try regex.Extract.compile(a, "([0-9]+)", 1, "");
    const re_mat = try regex.Match.compile(a, "[0-9]+", "");
    const rt_re_rep = [_]CallExtra{.{ .re_replace = &re_rep }};
    const rt_re_ext = [_]CallExtra{.{ .re_extract = &re_ext }};
    const rt_re_mat = [_]CallExtra{.{ .re_match = &re_mat }};

    inline for (rules) |Rule| {
        const extras: []const CallExtra = if (comptime Rule.op == .func and Rule.op.func == .regexp_replace)
            &rt_re_rep
        else if (comptime Rule.op == .func and Rule.op.func == .regexp_extract)
            &rt_re_ext
        else if (comptime Rule.op == .func and Rule.op.func == .regexp_matches)
            &rt_re_mat
        else
            comptime sampleExtras(Rule);
        for (extras) |extra| {
            var exercised = false;
            if (comptime Rule.arity == 1) {
                for (sampleMeanings(Rule.A0)) |m0| {
                    const op0: Operand = .{ .meaning = m0 };
                    const bound_res = Rule.bindArgs(.{ op0, undefined, undefined }, extra) orelse continue;
                    exercised = true;
                    try t.expectEqual(Rule.out_lane, bound_res.meaning.lane());
                    const bound = bindRuleArity(Rule.op, 1, .{ op0, undefined, undefined }, extra).?;
                    try t.expectEqual(Rule.out_lane, bound.meaning.lane());

                    var p0: [len]Rule.A0 = undefined;
                    for (0..len) |i| p0[i] = if (comptime Rule.op == .func and Rule.op.func == .chr)
                        65 + @as(i64, @intCast(i % 26))
                    else
                        sampleVal(Rule.A0, i);
                    const col0: c.Column = .{ .valid = &valid, .data = wrapColData(Rule.A0, &p0) };
                    const res_p = try evalTileRule(bound, a, .{ .{ .column = col0 }, .null_const, .null_const }, len, &keep);

                    var dvals = [_]Rule.A0{
                        if (comptime Rule.op == .func and Rule.op.func == .chr) 65 else sampleVal(Rule.A0, 1),
                        if (comptime Rule.op == .func and Rule.op.func == .chr) 66 else sampleVal(Rule.A0, 2),
                        if (comptime Rule.op == .func and Rule.op.func == .chr) 67 else sampleVal(Rule.A0, 3),
                        if (comptime Rule.op == .func and Rule.op.func == .chr) 68 else sampleVal(Rule.A0, 4),
                    };
                    var codes: [len]u32 = undefined;
                    for (0..len) |i| codes[i] = if (c.isSet(&keep, i) and c.isSet(&valid, i)) @intCast(i % 3) else 3;
                    const d_col: c.Column = .{
                        .valid = &valid,
                        .data = .{ .dictionary = .{ .values = wrapPlain(Rule.A0, &dvals), .codes = &codes } },
                    };
                    const res_d = try evalTileRule(bound, a, .{ .{ .column = d_col }, .null_const, .null_const }, len, &keep);

                    for (0..len) |i| {
                        if (!c.isSet(&keep, i) or !c.isSet(&valid, i)) continue;
                        if (try Rule.call(bound_res.ctx, p0[i], {}, {}, a)) |exp_p| {
                            try t.expect(c.isSet(res_p.column.valid, i));
                            try expectSameOut(Rule.Out, exp_p, readOutAt(Rule.Out, res_p.column, i));
                        } else {
                            try t.expect(!c.isSet(res_p.column.valid, i));
                        }
                        if (try Rule.call(bound_res.ctx, dvals[codes[i]], {}, {}, a)) |exp_d| {
                            try t.expect(c.isSet(res_d.column.valid, i));
                            try expectSameOut(Rule.Out, exp_d, readOutAt(Rule.Out, res_d.column, i));
                        } else {
                            try t.expect(!c.isSet(res_d.column.valid, i));
                        }
                    }
                    break;
                }
            } else if (comptime Rule.arity == 2) {
                for (sampleMeanings(Rule.L)) |lm_raw| {
                    for (sampleMeanings(Rule.R)) |rm_raw| {
                        const lm = sampleOperand(lm_raw);
                        const rm = sampleOperand(rm_raw);
                        const bound_res = Rule.bindArgs(.{ lm, rm, undefined }, extra) orelse continue;
                        exercised = true;
                        try t.expectEqual(Rule.out_lane, bound_res.meaning.lane());
                        const bound = bindRuleArity(Rule.op, 2, .{ lm, rm, undefined }, extra).?;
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

                        const pp = try evalTileRule(bound, a, .{ .{ .column = l_col }, .{ .column = r_col }, .null_const }, len, &keep);
                        const r_c: Rule.R = sampleNonZero(Rule.R, 5);
                        const pc = try evalTileRule(bound, a, .{ .{ .column = l_col }, wrapConstVal(Rule.R, r_c), .null_const }, len, &keep);
                        var dvals = [_]Rule.L{ sampleVal(Rule.L, 1), sampleVal(Rule.L, 2), sampleVal(Rule.L, 3), sampleVal(Rule.L, 4) };
                        var codes: [len]u32 = undefined;
                        for (0..len) |i| codes[i] = if (c.isSet(&keep, i) and c.isSet(&valid, i)) @intCast(i % 3) else 3;
                        const d_col: c.Column = .{
                            .valid = &valid,
                            .data = .{ .dictionary = .{ .values = wrapPlain(Rule.L, &dvals), .codes = &codes } },
                        };
                        const dc = try evalTileRule(bound, a, .{ .{ .column = d_col }, wrapConstVal(Rule.R, r_c), .null_const }, len, &keep);
                        const dp = try evalTileRule(bound, a, .{ .{ .column = d_col }, .{ .column = r_col }, .null_const }, len, &keep);

                        for (0..len) |i| {
                            if (!c.isSet(&keep, i) or !c.isSet(&valid, i)) continue;
                            if (try Rule.call(bound_res.ctx, l_plain[i], r_plain[i], {}, a)) |exp_pp| {
                                try t.expect(c.isSet(pp.column.valid, i));
                                try expectSameOut(Rule.Out, exp_pp, readOutAt(Rule.Out, pp.column, i));
                            } else try t.expect(!c.isSet(pp.column.valid, i));
                            if (try Rule.call(bound_res.ctx, l_plain[i], r_c, {}, a)) |exp_pc| {
                                try t.expect(c.isSet(pc.column.valid, i));
                                try expectSameOut(Rule.Out, exp_pc, readOutAt(Rule.Out, pc.column, i));
                            } else try t.expect(!c.isSet(pc.column.valid, i));
                            if (try Rule.call(bound_res.ctx, dvals[codes[i]], r_c, {}, a)) |exp_dc| {
                                try t.expect(c.isSet(dc.column.valid, i));
                                try expectSameOut(Rule.Out, exp_dc, readOutAt(Rule.Out, dc.column, i));
                            } else try t.expect(!c.isSet(dc.column.valid, i));
                            if (try Rule.call(bound_res.ctx, dvals[codes[i]], r_plain[i], {}, a)) |exp_dp| {
                                try t.expect(c.isSet(dp.column.valid, i));
                                try expectSameOut(Rule.Out, exp_dp, readOutAt(Rule.Out, dp.column, i));
                            } else try t.expect(!c.isSet(dp.column.valid, i));
                        }
                        break;
                    }
                    if (exercised) break;
                }
            } else {
                const op0: Operand = .{ .meaning = c.Meaning.int64 };
                const bound_res = Rule.bindArgs(.{ op0, op0, op0 }, extra) orelse continue;
                exercised = true;
                try t.expectEqual(Rule.out_lane, bound_res.meaning.lane());
                const bound = bindRuleArity(Rule.op, 3, .{ op0, op0, op0 }, extra).?;
                try t.expectEqual(Rule.out_lane, bound.meaning.lane());

                var y_plain: [len]i64 = undefined;
                var m_plain: [len]i64 = undefined;
                var d_plain: [len]i64 = undefined;
                for (0..len) |i| {
                    y_plain[i] = 2000 + @as(i64, @intCast(i % 25));
                    m_plain[i] = 1 + @as(i64, @intCast(i % 12));
                    d_plain[i] = 1 + @as(i64, @intCast(i % 28));
                }
                const yc: c.Column = .{ .valid = &valid, .data = .{ .int = &y_plain } };
                const mc: c.Column = .{ .data = .{ .int = &m_plain } };
                const dc_col: c.Column = .{ .data = .{ .int = &d_plain } };
                const ppp = try evalTileRule(bound, a, .{ .{ .column = yc }, .{ .column = mc }, .{ .column = dc_col } }, len, &keep);
                var ydict = [_]i64{ 2000, 2020, 2024, 1999 };
                var ycodes: [len]u32 = undefined;
                for (0..len) |i| ycodes[i] = if (c.isSet(&keep, i) and c.isSet(&valid, i)) @intCast(i % 3) else 3;
                const yd_col: c.Column = .{ .valid = &valid, .data = .{ .dictionary = .{ .values = .{ .int = &ydict }, .codes = &ycodes } } };
                const dcc = try evalTileRule(bound, a, .{ .{ .column = yd_col }, .{ .int_const = 2 }, .{ .int_const = 28 } }, len, &keep);

                for (0..len) |i| {
                    if (!c.isSet(&keep, i) or !c.isSet(&valid, i)) continue;
                    const exp_ppp = (try Rule.call(bound_res.ctx, y_plain[i], m_plain[i], d_plain[i], a)).?;
                    try expectSameOut(Rule.Out, exp_ppp, readOutAt(Rule.Out, ppp.column, i));
                    const exp_dcc = (try Rule.call(bound_res.ctx, ydict[ycodes[i]], 2, 28, a)).?;
                    try expectSameOut(Rule.Out, exp_dcc, readOutAt(Rule.Out, dcc.column, i));
                }
            }
            try t.expect(exercised);
        }
    }
}

test "eval_table: decimals say the same a block at a time as one by one, and fail at the same row" {
    const t = std.testing;
    var random_state: std.Random.DefaultPrng = .init(7);
    const random = random_state.random();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const most = 2500;
    const small = shapes.rowsBy(.eval_decimal_small);
    const half = shapes.rowsBy(.eval_decimal_half);
    inline for (dec_sigs) |sig| inline for (.{ ast.Op.add, .sub, .mul }) |op| {
        const L, const R, const Out = sig;
        const Ctx = if (op == .mul) DecMulCtx else DecAddCtx;
        const kernel = if (op == .mul) decMul(L, R, Out) else decAddSub(op, L, R, Out);
        const Blocks = vecDec(op, L, R, Out, Ctx, kernel);
        const none = std.math.maxInt(u128);
        const bound: u128 = @intCast(ast.pow10(if (Out == i64) 18 else 38));
        const contexts = if (op == .mul) [_]Ctx{
            .{ .l_bound = none, .r_bound = none, .bound = bound },
            .{ .l_bound = none, .r_bound = none, .bound = 1000 },
            .{ .l_bound = 300, .r_bound = none, .bound = bound },
            .{ .l_bound = none, .r_bound = 300, .bound = bound },
        } else [_]Ctx{
            .{ .l_factor = 1, .r_factor = 1, .l_bound = none, .r_bound = none, .bound = bound },
            .{ .l_factor = 100, .r_factor = 1, .l_bound = none, .r_bound = none, .bound = bound },
            .{ .l_factor = 1, .r_factor = ast.pow10(18), .l_bound = none, .r_bound = none, .bound = bound },
            .{ .l_factor = 1, .r_factor = ast.pow10(30), .l_bound = none, .r_bound = none, .bound = bound },
            .{ .l_factor = 1, .r_factor = 10, .l_bound = 300, .r_bound = none, .bound = bound },
            .{ .l_factor = 10, .r_factor = 1, .l_bound = none, .r_bound = 300, .bound = 1000 },
        };
        for (contexts) |ctx| for ([_]usize{ 1, 7, 64, 65, 1023, 1024, 1025, most }) |n| for (0..10) |round| {
            _ = arena.reset(.retain_capacity);
            const a = arena.allocator();
            const l = try a.alloc(L, n);
            const r = try a.alloc(R, n);
            const l_bits = random.uintAtMost(u7, if (round < 4) 9 else @bitSizeOf(L) - 1);
            const r_bits = random.uintAtMost(u7, if (round < 4) 9 else @bitSizeOf(R) - 1);
            for (l) |*x| x.* = random.int(L) >> @intCast(@bitSizeOf(L) - 1 - l_bits);
            for (r) |*x| x.* = random.int(R) >> @intCast(@bitSizeOf(R) - 1 - r_bits);
            // One row that is far off, at an end of a word or of a block.
            const far = ([_]usize{ 0, 63, 64, 1023, 1024, most - 1 })[random.uintLessThan(usize, 6)];
            if (round % 2 == 1 and far < n) {
                if (random.boolean()) l[far] = if (random.boolean()) std.math.minInt(L) else std.math.maxInt(L);
                if (random.boolean()) r[far] = if (random.boolean()) std.math.minInt(R) else std.math.maxInt(R);
            }
            // The last ones that have 32 bits, and the first that don't.
            if (round >= 6 and round % 2 == 0 and far < n) {
                const edge = ([_]i64{ -(1 << 31), (1 << 31) - 1, 1 << 31, -(1 << 31) - 1 })[random.uintLessThan(usize, 4)];
                for (l) |*x| x.* = @rem(x.*, 1 << 20);
                for (r) |*x| x.* = @rem(x.*, 1 << 20);
                if (random.boolean()) l[far] = edge else r[far] = edge;
            }
            const mask = try a.alloc(u64, wordCount(n));
            for (mask, 0..) |*word, w| {
                word.* = random.int(u64) & fullMask(@min(64, n - w * 64));
                // In some rounds there are only a few, too few for a block at a time.
                if (round % 5 == 4) for (0..4) |_| {
                    word.* &= random.int(u64);
                };
            }
            if (round % 4 == 1 and far < n) mask[far / 64] &= ~(@as(u64, 1) << @intCast(far % 64));
            const active: ?[]const u64 = if (round % 3 == 0) null else mask;
            const ls = SliceSrc(L){ .vals = l };
            const rs = SliceSrc(R){ .vals = r };
            const out = try a.alloc(Out, n);
            try sameByBlock(Blocks, kernel, ctx, ls, rs, active, out);
            try sameByBlock(Blocks, kernel, ctx, ConstSrc(L){ .val = l[0] }, rs, active, out);
            try sameByBlock(Blocks, kernel, ctx, ls, ConstSrc(R){ .val = r[0] }, active, out);
        };
    };
    try t.expect(shapes.rowsBy(.eval_decimal_small) > small);
    try t.expect(shapes.rowsBy(.eval_decimal_half) > half);
}

fn sameByBlock(comptime Blocks: type, comptime kernel: anytype, ctx: anytype, l: anytype, r: anytype, active: ?[]const u64, out: anytype) !void {
    const got = Blocks.run(ctx, l, r, active, out);
    for (out, 0..) |have, i| if (c.isSet(active orelse &.{}, i)) {
        const want = kernel(ctx, l.at(i), r.at(i)) catch |err| return std.testing.expectError(err, got);
        if (got) |_| try std.testing.expectEqual(want, have) else |_| {}
    };
    try got;
}

test "eval_table: the entries that a block has are those of its wanted rows" {
    var random_state: std.Random.DefaultPrng = .init(11);
    const random = random_state.random();
    var codes: [5000]u32 = undefined;
    var used: [3000]bool = undefined;
    var want: [3000]bool = undefined;
    var mask: [wordCount(codes.len)]u64 = undefined;
    for ([_]u32{ 1, 2, 11, 1024, 1025, 3000 }) |entries| for ([_]usize{ 1, 64, 1023, 1025, 5000 }) |n| for (0..8) |round| {
        // Some entries come only at the end, after all others have been seen for long.
        for (codes[0..n], 0..) |*code, i| code.* = random.uintLessThan(u32, if (i + 1 == n or entries == 1) entries else entries - 1);
        if (round % 2 == 0) codes[n - 1] = entries - 1;
        for (mask[0..wordCount(n)], 0..) |*word, w| {
            word.* = random.int(u64);
            if (round >= 4) for (0..5) |_| {
                word.* |= random.int(u64);
            };
            word.* &= fullMask(@min(64, n - w * 64));
        }
        const active: ?[]const u64 = if (round % 4 == 3) null else mask[0..wordCount(n)];
        @memset(&want, false);
        for (codes[0..n], 0..) |code, i| if (c.isSet(active orelse &.{}, i)) {
            want[code] = true;
        };
        markUsed(codes[0..n], active, used[0..entries]);
        try std.testing.expectEqualSlices(bool, want[0..entries], used[0..entries]);
    };
}

test "eval_table: a coded column's values come as they are, whatever code a lane has that isn't active" {
    var random_state: std.Random.DefaultPrng = .init(12);
    const random = random_state.random();
    const values = [_]i64{ 7, -1, 1 << 40 };
    var codes: [300]u32 = undefined;
    var mask: [wordCount(codes.len)]u64 = undefined;
    var room: [codes.len]i64 = undefined;
    // None of a word, a few, more than half, and all.
    for ([_]u8{ 0, 20, 200, 255 }) |most| for ([_]usize{ 1, 64, 200, 236 }) |n| {
        const start = 64;
        for (mask[0..wordCount(n)], 0..) |*word, w| {
            word.* = 0;
            for (0..@min(64, n - w * 64)) |i| word.* |= @as(u64, @intFromBool(random.uintLessThan(u8, 255) < most)) << @intCast(i);
        }
        for (&codes, 0..) |*code, i| {
            const wanted = i >= start and i - start < n and c.isSet(mask[0..wordCount(n)], i - start);
            code.* = if (wanted) random.uintLessThan(u32, values.len) else std.math.maxInt(u32) - random.uintLessThan(u32, 2);
        }
        const coded: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = &values }, .codes = &codes } } };
        const got = chunkOf(i64, coded, start, mask[0..wordCount(n)], room[0..n]);
        for (got, codes[start..][0..n], 0..) |x, code, i|
            if (c.isSet(mask[0..wordCount(n)], i)) try std.testing.expectEqual(values[code], x);
    };
}

test "eval_table: empty keep mask skips constant-only faults and optional rules keep private validity" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Constant `1 // 0` on an empty `keep` mask must NOT fault.
    const div_rule = bindBinOp(.intdiv, .{ .meaning = c.Meaning.int64 }, .{ .meaning = c.Meaning.int64 }).?;
    const empty_keep = [_]u64{0};
    const skipped = try evalTileRule(div_rule, a, .{ .{ .int_const = 1 }, .{ .int_const = 0 }, .null_const }, 16, &empty_keep);
    try t.expectEqual(Val.null_const, skipped);
    // With a kept row, `1 // 0` must still fault.
    const one_keep = [_]u64{1};
    try t.expectError(error.DivisionByZero, evalTileRule(div_rule, a, .{ .{ .int_const = 1 }, .{ .int_const = 0 }, .null_const }, 16, &one_keep));

    // 2. Optional `?Out` rule + scratch allocator: private validity (never mutates input valid) and clears repeated NULL dict hits.
    const OptRule = rule(
        .int,
        .{ .func = .cast_i64 },
        struct {
            fn b(_: Operand) ?BindResult(void) {
                return .{ .meaning = c.Meaning.int64, .ctx = {} };
            }
        }.b,
        struct {
            fn k(_: void, s: c.Text, scratch: std.mem.Allocator) anyerror!?i64 {
                const dup = try scratch.dupe(u8, s);
                defer scratch.free(dup);
                return std.fmt.parseInt(i64, dup, 10) catch null;
            }
        }.k,
        .{ .scalar_only = .variable_bytes },
        null,
    );

    // Dictionary with repeated bad code (code 1 = "bad") at rows 1, 3, 5; input valid is all 1s.
    var in_valid = [_]u64{0b111111};
    const dvals = [_]c.Text{ "42", "bad", "99" };
    const codes = [_]u32{ 0, 1, 2, 1, 0, 1 };
    const d_col: c.Column = .{
        .valid = &in_valid,
        .data = .{ .dictionary = .{ .values = .{ .bytes = &dvals }, .codes = &codes } },
    };
    const res = try evalRuleTile(OptRule, {}, a, .{ .{ .column = d_col }, .null_const, .null_const }, 6, &.{});
    // Input validity must be completely untouched.
    try t.expectEqual(@as(u64, 0b111111), in_valid[0]);
    // Output validity must clear ALL THREE occurrences of code 1 (rows 1, 3, 5) while keeping 0, 2, 4.
    try t.expect(c.isSet(res.column.valid, 0));
    try t.expect(!c.isSet(res.column.valid, 1));
    try t.expect(c.isSet(res.column.valid, 2));
    try t.expect(!c.isSet(res.column.valid, 3));
    try t.expect(c.isSet(res.column.valid, 4));
    try t.expect(!c.isSet(res.column.valid, 5));
    try t.expectEqual(@as(i64, 42), readOutAt(i64, res.column, 0));
    try t.expectEqual(@as(i64, 99), readOutAt(i64, res.column, 2));
    try t.expectEqual(@as(i64, 42), readOutAt(i64, res.column, 4));
}

test "eval_table: floatRem negative NaN, unary neg sign bits, and DuckDB cast rounding" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Invalid DOUBLE/FLOAT remainder produces negative NaN on every host; NaN operands preserve sign.
    const inf = std.math.inf(f64);
    const pos_nan = std.math.nan(f64);
    const neg_nan = -std.math.nan(f64);
    var xs = [_]f64{ inf, -inf, 5, -5, inf, -inf, 0, pos_nan, neg_nan, 5, 5, -7.5 };
    var ys = [_]f64{ 1, 1, 0, -0.0, 0, inf, 0, 1, 1, pos_nan, neg_nan, 2 };
    const want_rem = [_]u64{
        0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000,
        0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000, 0x7ff8000000000000,
        0xfff8000000000000, 0x7ff8000000000000, 0xfff8000000000000, @bitCast(@as(f64, -1.5)),
    };
    std.mem.doNotOptimizeAway(&xs);
    std.mem.doNotOptimizeAway(&ys);
    const mod_rule = bindBinOp(.mod, .{ .meaning = c.Meaning.float64 }, .{ .meaning = c.Meaning.float64 }).?;
    const mod_out = try evalTileRule(mod_rule, a, .{
        .{ .column = .{ .data = .{ .double = &xs } } },
        .{ .column = .{ .data = .{ .double = &ys } } },
        .null_const,
    }, xs.len, &.{});
    for (xs, ys, want_rem, 0..) |x, y, w, i| {
        try t.expectEqual(w, @as(u64, @bitCast(floatRem(f64, x, y))));
        try t.expectEqual(w, @as(u64, @bitCast(mod_out.column.data.double[i])));
    }
    var xs32 = [_]f32{ std.math.inf(f32), 1, -std.math.nan(f32) };
    var ys32 = [_]f32{ 1, 0, 1 };
    std.mem.doNotOptimizeAway(&xs32);
    std.mem.doNotOptimizeAway(&ys32);
    for (xs32, ys32) |x, y| try t.expectEqual(@as(u32, 0xffc00000), @as(u32, @bitCast(floatRem(f32, x, y))));

    // 2. Unary DOUBLE negation flips sign bit on +-0.0 and +-NaN.
    var neg_in = [_]f64{ 0.0, -0.0, pos_nan, neg_nan, 1.5 };
    const want_neg = [_]u64{
        @bitCast(@as(f64, -0.0)),
        @bitCast(@as(f64, 0.0)),
        @bitCast(neg_nan),
        @bitCast(pos_nan),
        @bitCast(@as(f64, -1.5)),
    };
    const neg_rule = bindUnary(.neg, .{ .meaning = c.Meaning.float64 }).?;
    const neg_out = try evalTileRule(neg_rule, a, .{
        .{ .column = .{ .data = .{ .double = &neg_in } } },
        .null_const,
        .null_const,
    }, neg_in.len, &.{});
    for (want_neg, 0..) |w, i| try t.expectEqual(w, @as(u64, @bitCast(neg_out.column.data.double[i])));

    // 3. DuckDB cast rounding: DOUBLE ties-to-even, DECIMAL half-away-from-zero.
    for ([_][2]f64{ .{ 2.5, 2 }, .{ 3.5, 4 }, .{ -2.5, -2 }, .{ -3.5, -4 }, .{ 0.5, 0 }, .{ 2.4999, 2 }, .{ 2.5001, 3 }, .{ -0.5, 0 } }) |pair| {
        try t.expectEqual(pair[1], roundHalfEven(pair[0]));
    }
    for ([_][3]i128{ .{ 250, 100, 3 }, .{ -250, 100, -3 }, .{ 249, 100, 2 }, .{ 5, 10, 1 }, .{ -5, 10, -1 }, .{ 4, 10, 0 }, .{ 2675, 10, 268 } }) |triple| {
        try t.expectEqual(triple[2], divRoundHalfAway(triple[0], triple[1]));
    }
}

test "a DOUBLE becomes an integer only if it rounds to one of the type" {
    // A DOUBLE that rounds outside the type, NaN and the infinities fit no integer.
    try std.testing.expectEqual(@as(?i64, 2147483647), doubleToIntChecked(.i32, 2147483647.0));
    try std.testing.expectEqual(@as(?i64, -2147483648), doubleToIntChecked(.i32, -2147483648.4));
    try std.testing.expectEqual(@as(?i64, null), doubleToIntChecked(.i32, 2147483648.0));
    try std.testing.expectEqual(@as(?i64, null), doubleToIntChecked(.i8, 127.5));
    try std.testing.expectEqual(@as(?i64, null), doubleToIntChecked(.i64, 0x1p63));
    try std.testing.expectEqual(@as(?i64, std.math.minInt(i64)), doubleToIntChecked(.i64, -0x1p63));
    try std.testing.expectEqual(@as(?i64, null), doubleToIntChecked(.i64, std.math.nan(f64)));
    try std.testing.expectEqual(@as(?i64, null), doubleToIntChecked(.i16, std.math.inf(f64)));
}
