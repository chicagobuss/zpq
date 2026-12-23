//! Shared total-order comparison kernels used by both filters (`spine/meaning/`) and steps (`spine/work/`).
//!
//! Each comparison operator is defined once over `anytype` (`evalOp`) with lane rules in one place per type:
//! - `bool`: `false < true` via `@intFromBool`.
//! - floats (`f32`, `f64`): total SQL/DuckDB order (`-0.0 == +0.0`, `NaN == NaN`, `NaN > +inf`).
//! - `[]const u8`: lexicographic byte order via `core/bytes.zig`.
//! - integers (`i64`, `i128`, etc.): native signed/unsigned order.
//!
//! Bulk helpers (`evalPlainMask`, `evalPlainSplit`) run explicit `@Vector(64, T)` on vectorizable types
//! (`bool`, `i64`, `f64`) with scalar tails, and active-bit scalar loops on `i128` and `[]const u8`.
//! Inactive lanes (where `mask` or `valid` is 0) are never dereferenced on slice types.
const std = @import("std");
const bytes = @import("bytes.zig");

pub const vec_width: usize = 64;

pub const Op = enum {
    eq,
    ne,
    lt,
    le,
    gt,
    ge,

    pub fn negate(self: Op) Op {
        return switch (self) {
            .eq => .ne,
            .ne => .eq,
            .lt => .ge,
            .le => .gt,
            .gt => .le,
            .ge => .lt,
        };
    }
};

pub inline fn canVectorize(comptime T: type) bool {
    return T == bool or T == i64 or T == f64;
}

pub fn BoolOf(comptime V: type) type {
    return if (@typeInfo(V) == .vector) @Vector(@typeInfo(V).vector.len, bool) else bool;
}

/// `a op b` for floats, or vectors of them, in the total order every path sorts, groups, filters and takes
/// min/max in: `NaN == NaN`, `NaN > +inf`, and `-0.0 == +0.0`. Each operator is the exact complement of `negate`.
pub inline fn floatOp(op: Op, comptime T: type, a: T, b: T) @TypeOf(a == b) {
    const a_nan = a != a;
    const b_nan = b != b;
    return switch (op) {
        .eq => (a == b) | (a_nan & b_nan),
        .ne => (a != b) & !(a_nan & b_nan),
        .lt => (a < b) | (b_nan & !a_nan),
        .le => (a <= b) | b_nan,
        .gt => (a > b) | (a_nan & !b_nan),
        .ge => (a >= b) | a_nan,
    };
}

/// Single definition of all six comparison operators across both scalar `T` and `@Vector(N, T)`.
pub inline fn evalOp(comptime op: Op, comptime T: type, a: anytype, b: anytype) BoolOf(@TypeOf(a)) {
    if (comptime T == bool) {
        const ai = @intFromBool(a);
        const bi = @intFromBool(b);
        return switch (op) {
            .eq => ai == bi,
            .ne => ai != bi,
            .lt => ai < bi,
            .le => ai <= bi,
            .gt => ai > bi,
            .ge => ai >= bi,
        };
    }
    if (comptime @typeInfo(T) == .float) return floatOp(op, @TypeOf(a), a, b);
    if (comptime T == []const u8) return switch (op) {
        .eq => bytes.keyEql(a, b),
        .ne => !bytes.keyEql(a, b),
        .lt => bytes.keyOrder(a, b) == .lt,
        .le => bytes.keyOrder(a, b) != .gt,
        .gt => bytes.keyOrder(a, b) == .gt,
        .ge => bytes.keyOrder(a, b) != .lt,
    };
    return switch (op) {
        .eq => a == b,
        .ne => a != b,
        .lt => a < b,
        .le => a <= b,
        .gt => a > b,
        .ge => a >= b,
    };
}

/// Total scalar ordering consistent with `evalOp` for every lane type.
pub inline fn orderScalar(comptime T: type, a: T, b: T) std.math.Order {
    if (comptime T == bool) return std.math.order(@intFromBool(a), @intFromBool(b));
    if (comptime @typeInfo(T) == .float) {
        const a_nan = a != a;
        const b_nan = b != b;
        if (a_nan or b_nan) {
            if (a_nan and b_nan) return .eq;
            return if (a_nan) .gt else .lt;
        }
        if (a < b) return .lt;
        if (a > b) return .gt;
        return .eq;
    }
    if (comptime T == []const u8) return bytes.keyOrder(a, b);
    return std.math.order(a, b);
}

pub inline fn wordCount(len: usize) usize {
    return (len + 63) / 64;
}

pub inline fn fullMask(rem: usize) u64 {
    if (rem >= 64) return ~@as(u64, 0);
    if (rem == 0) return 0;
    return (@as(u64, 1) << @intCast(rem)) - 1;
}

/// Evaluate `vals[r] op rhs` over `0..len` on active lanes in `mask` (also intersecting `valid` when non-empty),
/// clearing non-matching bits in `mask`.
pub fn evalPlainMask(
    comptime op: Op,
    comptime T: type,
    vals: []const T,
    rhs: T,
    valid: []const u64,
    mask: []u64,
    len: usize,
) void {
    if (comptime canVectorize(T)) {
        const V = @Vector(vec_width, T);
        const nv: V = @splat(rhs);
        const full_words = len / 64;
        for (0..full_words) |w| {
            var word = mask[w];
            if (valid.len > 0) word &= valid[w];
            if (word == 0) {
                mask[w] = 0;
                continue;
            }
            const v: V = vals[w * 64 ..][0..64].*;
            mask[w] = word & @as(u64, @bitCast(evalOp(op, T, v, nv)));
        }
        if (full_words * 64 < len) {
            const base = full_words * 64;
            var word = mask[full_words];
            if (valid.len > 0) word &= valid[full_words];
            var out: u64 = 0;
            var bits = word;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                out |= @as(u64, @intFromBool(evalOp(op, T, vals[base + i], rhs))) << i;
            }
            mask[full_words] = out;
        }
    } else {
        const words = wordCount(len);
        for (0..words) |w| {
            var word = mask[w];
            if (valid.len > 0) word &= valid[w];
            if (word == 0) {
                mask[w] = 0;
                continue;
            }
            const base = w * 64;
            const rem = @min(64, len - base);
            if (word == fullMask(rem)) {
                var out: u64 = 0;
                for (vals[base..][0..rem], 0..) |v, i| {
                    out |= @as(u64, @intFromBool(evalOp(op, T, v, rhs))) << @intCast(i);
                }
                mask[w] = out;
            } else {
                var bits = word;
                var out: u64 = 0;
                while (bits != 0) : (bits &= bits - 1) {
                    const i: u6 = @intCast(@ctz(bits));
                    out |= @as(u64, @intFromBool(evalOp(op, T, vals[base + i], rhs))) << i;
                }
                mask[w] = out;
            }
        }
    }
}

/// Evaluate strict win (`lt_op`, which must be `.lt` or `.gt`) and tie (`.eq`) masks simultaneously over `0..len`
/// for active lanes in `active` (which must already exclude dropped/NULL lanes and bits `>= len`).
pub fn evalPlainSplit(
    comptime lt_op: Op,
    comptime T: type,
    vals: []const T,
    rhs: T,
    active: []const u64,
    out_lt: []u64,
    out_eq: []u64,
    len: usize,
) void {
    comptime std.debug.assert(lt_op == .lt or lt_op == .gt);
    const want_ord: std.math.Order = if (lt_op == .lt) .lt else .gt;
    if (comptime canVectorize(T)) {
        const V = @Vector(vec_width, T);
        const nv: V = @splat(rhs);
        const full_words = len / 64;
        for (0..full_words) |w| {
            const act = active[w];
            if (act == 0) {
                out_lt[w] = 0;
                out_eq[w] = 0;
                continue;
            }
            const v: V = vals[w * 64 ..][0..64].*;
            out_lt[w] = act & @as(u64, @bitCast(evalOp(lt_op, T, v, nv)));
            out_eq[w] = act & @as(u64, @bitCast(evalOp(.eq, T, v, nv)));
        }
        if (full_words * 64 < len) {
            const base = full_words * 64;
            var bits = active[full_words];
            var lt_w: u64 = 0;
            var eq_w: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const ord = orderScalar(T, vals[base + i], rhs);
                lt_w |= @as(u64, @intFromBool(ord == want_ord)) << i;
                eq_w |= @as(u64, @intFromBool(ord == .eq)) << i;
            }
            out_lt[full_words] = lt_w;
            out_eq[full_words] = eq_w;
        }
    } else {
        const words = wordCount(len);
        for (0..words) |w| {
            var bits = active[w];
            if (bits == 0) {
                out_lt[w] = 0;
                out_eq[w] = 0;
                continue;
            }
            const base = w * 64;
            var lt_w: u64 = 0;
            var eq_w: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const ord = orderScalar(T, vals[base + i], rhs);
                lt_w |= @as(u64, @intFromBool(ord == want_ord)) << i;
                eq_w |= @as(u64, @intFromBool(ord == .eq)) << i;
            }
            out_lt[w] = lt_w;
            out_eq[w] = eq_w;
        }
    }
}

test "cmp: scalar and 64-lane vector agree with total order across all special values" {
    const t = std.testing;
    const ops = std.enums.values(Op);

    // Doubles: all pairs of special values including -0.0, +0.0, ±inf, +qNaN, -qNaN, sNaN.
    const pos_qnan = std.math.nan(f64);
    const neg_qnan: f64 = @bitCast(@as(u64, @bitCast(pos_qnan)) | (@as(u64, 1) << 63));
    const snan: f64 = @bitCast(@as(u64, 0x7ff0_0000_0000_0001));
    const doubles = [_]f64{
        -std.math.inf(f64),
        -1e300,
        -1.0,
        -0.0,
        0.0,
        1.0,
        1e300,
        std.math.inf(f64),
        pos_qnan,
        neg_qnan,
        snan,
    };
    const V64f = @Vector(64, f64);
    for (doubles) |a| {
        for (doubles) |b| {
            const ord = orderScalar(f64, a, b);
            inline for (ops) |op| {
                const want = switch (op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                };
                try t.expectEqual(want, evalOp(op, f64, a, b));
                const va: V64f = @splat(a);
                const vb: V64f = @splat(b);
                const mask: u64 = @bitCast(evalOp(op, f64, va, vb));
                try t.expectEqual(if (want) ~@as(u64, 0) else 0, mask);
            }
        }
    }

    // Integers (64-bit) including signed limits.
    const ints = [_]i64{ std.math.minInt(i64), -1, 0, 1, std.math.maxInt(i64) };
    const V64i = @Vector(64, i64);
    for (ints) |a| {
        for (ints) |b| {
            const ord = orderScalar(i64, a, b);
            inline for (ops) |op| {
                const want = switch (op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                };
                try t.expectEqual(want, evalOp(op, i64, a, b));
                const mask: u64 = @bitCast(evalOp(op, i64, @as(V64i, @splat(a)), @as(V64i, @splat(b))));
                try t.expectEqual(if (want) ~@as(u64, 0) else 0, mask);
            }
        }
    }

    // Booleans.
    const V64b = @Vector(64, bool);
    for ([_]bool{ false, true }) |a| {
        for ([_]bool{ false, true }) |b| {
            const ord = orderScalar(bool, a, b);
            inline for (ops) |op| {
                const want = switch (op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                };
                try t.expectEqual(want, evalOp(op, bool, a, b));
                const mask: u64 = @bitCast(evalOp(op, bool, @as(V64b, @splat(a)), @as(V64b, @splat(b))));
                try t.expectEqual(if (want) ~@as(u64, 0) else 0, mask);
            }
        }
    }

    // Wide integers (i128) and byte slices.
    const wides = [_]i128{ std.math.minInt(i128), -1, 0, 1, std.math.maxInt(i128) };
    for (wides) |a| {
        for (wides) |b| {
            const ord = orderScalar(i128, a, b);
            inline for (ops) |op| {
                const want = switch (op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                };
                try t.expectEqual(want, evalOp(op, i128, a, b));
            }
        }
    }
    const texts = [_][]const u8{ "", "\x00", "a", "aa", "ab", "abcdefgh", "abcdefghi", "\xff" };
    for (texts) |a| {
        for (texts) |b| {
            const ord = orderScalar([]const u8, a, b);
            inline for (ops) |op| {
                const want = switch (op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                };
                try t.expectEqual(want, evalOp(op, []const u8, a, b));
            }
        }
    }
}

test "cmp: evalPlainMask and evalPlainSplit match scalar across 65 lanes with poison inactive lanes" {
    const t = std.testing;
    var vals: [65]f64 = undefined;
    const special = [_]f64{ -std.math.inf(f64), -0.0, 0.0, 1.5, std.math.inf(f64), std.math.nan(f64) };
    for (&vals, 0..) |*v, i| v.* = special[i % special.len];
    const active = [_]u64{ 0xaaaa_5555_ffff_0001, 1 };
    for (special) |rhs| {
        inline for ([_]Op{ .lt, .gt }) |lt_op| {
            var out_lt: [2]u64 = .{ 0, 0 };
            var out_eq: [2]u64 = .{ 0, 0 };
            evalPlainSplit(lt_op, f64, &vals, rhs, &active, &out_lt, &out_eq, 65);
            var mask_lt = active;
            var mask_eq = active;
            evalPlainMask(lt_op, f64, &vals, rhs, &.{}, &mask_lt, 65);
            evalPlainMask(.eq, f64, &vals, rhs, &.{}, &mask_eq, 65);
            try t.expectEqualSlices(u64, &mask_lt, &out_lt);
            try t.expectEqualSlices(u64, &mask_eq, &out_eq);
            for (0..65) |i| {
                const is_act = (active[i / 64] & (@as(u64, 1) << @intCast(i % 64))) != 0;
                const got_lt = (out_lt[i / 64] & (@as(u64, 1) << @intCast(i % 64))) != 0;
                const got_eq = (out_eq[i / 64] & (@as(u64, 1) << @intCast(i % 64))) != 0;
                try t.expectEqual(is_act and evalOp(lt_op, f64, vals[i], rhs), got_lt);
                try t.expectEqual(is_act and evalOp(.eq, f64, vals[i], rhs), got_eq);
            }
        }
    }
}
