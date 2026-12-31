//! Vector distance kernels over numeric lists (`float_list`), returning DOUBLE with 16-lane 8-4-2-1 folding.
const std = @import("std");
const builtin = @import("builtin");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const diag_mod = @import("../../core/diag.zig");
const float_list = @import("../../core/float_list.zig");

const Float = float_list.Float;
const V = @Vector(16, f64);
const has_fma = (builtin.cpu.arch == .x86_64 and std.Target.x86.featureSetHas(builtin.cpu.features, .fma)) or builtin.cpu.arch == .aarch64;

pub const Ctx = struct {
    metric: ast.Distance,
    left: Float,
    right: Float,
    mismatch: ?*diag_mod.ListMismatch = null,
    swapped: bool = false,
};

fn recordMismatch(ctx: Ctx, na: usize, nb: usize) void {
    if (ctx.mismatch) |m| m.record(if (ctx.swapped) nb else na, if (ctx.swapped) na else nb);
}

/// Parse `[a, b, ...]` (or `[]`) into `float_list` bytes of `elem` (odd-length nullable form if any `null` appears).
/// Each token is rounded directly to `elem` with one IEEE 754 round-to-nearest-even conversion (including `f16`).
pub fn parseLiteral(
    a: std.mem.Allocator,
    text: []const u8,
    elem: Float,
) error{ OutOfMemory, InvalidVectorLiteral, UnexpectedPage }![]const u8 {
    const t = std.mem.trim(u8, text, " \t\r\n");
    if (t.len < 2 or t[0] != '[' or t[t.len - 1] != ']') return error.InvalidVectorLiteral;
    const inner = std.mem.trim(u8, t[1 .. t.len - 1], " \t\r\n");
    if (inner.len == 0) return "";
    var vals: std.ArrayList(u8) = .empty;
    var valid: std.ArrayList(u8) = .empty;
    defer vals.deinit(a);
    defer valid.deinit(a);
    var has_null = false;
    var n: usize = 0;
    var it = std.mem.splitScalar(u8, inner, ',');
    while (it.next()) |raw| : (n += 1) {
        const tok = std.mem.trim(u8, raw, " \t\r\n");
        if (tok.len == 0 or std.mem.indexOfAny(u8, tok, "xX_") != null) return error.InvalidVectorLiteral;
        const is_null = std.ascii.eqlIgnoreCase(tok, "null");
        if (is_null) has_null = true;
        switch (elem) {
            inline else => |e| {
                const T = switch (e) { .f16 => f16, .f32 => f32, .f64 => f64 };
                const U = switch (e) { .f16 => u16, .f32 => u32, .f64 => u64 };
                const v: T = if (is_null) 0 else std.fmt.parseFloat(T, tok) catch return error.InvalidVectorLiteral;
                const s = if (tok[0] == '+' or tok[0] == '-') tok[1..] else tok;
                if (std.math.isInf(v) and !std.ascii.eqlIgnoreCase(s, "inf") and
                    !std.ascii.eqlIgnoreCase(s, "infinity")) return error.InvalidVectorLiteral;
                var buf: [@sizeOf(T)]u8 = undefined;
                std.mem.writeInt(U, &buf, @bitCast(if (std.math.isNan(v)) std.math.nan(T) else v), .little);
                try vals.appendSlice(a, &buf);
            },
        }
        if ((n + 8) / 8 > valid.items.len) try valid.append(a, 0);
        if (!is_null) valid.items[n / 8] |= @as(u8, 1) << @intCast(n % 8);
    }
    return if (!has_null) a.dupe(u8, vals.items) else float_list.encodeNullable(a, n, valid.items, vals.items);
}

inline fn load16(comptime elem: Float, raw: []const u8) V {
    // Zig 0.17.1 turns a vector of f16 into one of f64 with calls that no wasm32 engine accepts.
    const one_by_one = comptime builtin.cpu.arch.isWasm() and elem == .f16;
    if (comptime builtin.cpu.arch.endian() == .little and !one_by_one) {
        const T = switch (elem) { .f16 => f16, .f32 => f32, .f64 => f64 };
        var tmp: [16]T = undefined;
        @memcpy(std.mem.asBytes(&tmp), raw[0 .. 16 * @sizeOf(T)]);
        const v: @Vector(16, T) = tmp;
        return if (comptime elem == .f64) v else @floatCast(v);
    }
    var out: [16]f64 = undefined;
    for (0..16) |k| out[k] = float_list.readAt(elem, raw, k);
    return out;
}

inline fn mulAdd(comptime exact: bool, x: anytype, y: @TypeOf(x), sum: @TypeOf(x)) @TypeOf(x) {
    return if (comptime exact and has_fma) @mulAdd(@TypeOf(x), x, y, sum) else x * y + sum;
}

inline fn fold(v: V) f64 {
    const s8 = @shuffle(f64, v, undefined, [8]i32{ 0, 1, 2, 3, 4, 5, 6, 7 }) +
        @shuffle(f64, v, undefined, [8]i32{ 8, 9, 10, 11, 12, 13, 14, 15 });
    const s4 = @shuffle(f64, s8, undefined, [4]i32{ 0, 1, 2, 3 }) +
        @shuffle(f64, s8, undefined, [4]i32{ 4, 5, 6, 7 });
    const s2 = @shuffle(f64, s4, undefined, [2]i32{ 0, 1 }) +
        @shuffle(f64, s4, undefined, [2]i32{ 2, 3 });
    return s2[0] + s2[1];
}

fn validateDense(elem: Float, bytes: []const u8) error{ InvalidBinaryValue, ListNullElement }!usize {
    if (bytes.len & 1 != 0) {
        _ = try float_list.parse(elem, bytes);
        return error.ListNullElement;
    }
    const w = float_list.elemWidth(elem);
    if (bytes.len % w != 0) return error.InvalidBinaryValue;
    return bytes.len / w;
}

noinline fn cosineRescaled(comptime left: Float, comptime right: Float, a: []const u8, b: []const u8, d: usize, similarity: bool) ?f64 {
    var max_a: f64 = 0;
    var max_b: f64 = 0;
    for (0..d) |j| {
        const x = float_list.readAt(left, a, j);
        const y = float_list.readAt(right, b, j);
        if (!std.math.isFinite(x) or !std.math.isFinite(y)) return std.math.nan(f64);
        max_a = @max(max_a, @abs(x));
        max_b = @max(max_b, @abs(y));
    }
    if (max_a == 0 or max_b == 0) return std.math.nan(f64);
    const ea, const eb = .{ -std.math.frexp(max_a).exponent, -std.math.frexp(max_b).exponent };
    var dot: [16]f64, var xx: [16]f64, var yy: [16]f64 = .{ @splat(0), @splat(0), @splat(0) };
    for (0..d) |j| {
        // Zig 0.17's std.math.ldexp(0.0, n) returns nonzero when n > 53.
        const rx, const ry = .{ float_list.readAt(left, a, j), float_list.readAt(right, b, j) };
        const x, const y = .{ if (rx == 0) rx else std.math.ldexp(rx, ea), if (ry == 0) ry else std.math.ldexp(ry, eb) };
        dot[j % 16] = x * y + dot[j % 16];
        xx[j % 16] = x * x + xx[j % 16];
        yy[j % 16] = y * y + yy[j % 16];
    }
    const sim = std.math.clamp(fold(dot) / @sqrt(fold(xx) * fold(yy)), -1.0, 1.0);
    return if (similarity) sim else 1.0 - sim;
}

inline fn evalCore(comptime m: ast.Distance, comptime lf: Float, comptime rf: Float, comptime prep: bool, a: []const u8, b: []const u8, q: []const f64, qn: f64, similarity: bool) ?f64 {
    const wl, const wr = .{ float_list.elemWidth(lf), float_list.elemWidth(rf) };
    const d = if (prep) q.len else a.len / wl;
    const exact = m != .euclidean and lf != .f64 and rf != .f64;
    var acc0: V, var acc1: V, var acc2: V = .{ @splat(0), @splat(0), @splat(0) };
    var i: usize = 0;
    while (i + 16 <= d) : (i += 16) {
        const x = load16(lf, a[i * wl ..]);
        const y = if (prep) q[i..][0..16].* else load16(rf, b[i * wr ..]);
        if (m == .euclidean) acc0 = mulAdd(false, x - y, x - y, acc0) else {
            acc0 = mulAdd(exact, x, y, acc0);
            if (m == .cosine) {
                acc1 = mulAdd(exact, x, x, acc1);
                if (!prep) acc2 = mulAdd(exact, y, y, acc2);
            }
        }
    }
    var a0: [16]f64, var a1: [16]f64, var a2: [16]f64 = .{ acc0, acc1, acc2 };
    for (0..d - i) |k| {
        const x = float_list.readAt(lf, a, i + k);
        const y = if (prep) q[i + k] else float_list.readAt(rf, b, i + k);
        if (m == .euclidean) a0[k] = mulAdd(false, x - y, x - y, a0[k]) else {
            a0[k] = mulAdd(exact, x, y, a0[k]);
            if (m == .cosine) {
                a1[k] = mulAdd(exact, x, x, a1[k]);
                if (!prep) a2[k] = mulAdd(exact, y, y, a2[k]);
            }
        }
    }
    if (m == .cosine) {
        if (d == 0) return null;
        const min_normal = std.math.floatMin(f64);
        const dot = fold(a0);
        const xx = fold(a1);
        const yy = if (prep) qn else fold(a2);
        const prod = xx * yy;
        if (xx >= min_normal and yy >= min_normal and prod >= min_normal and
            std.math.isFinite(prod) and std.math.isFinite(dot))
        {
            const sim = std.math.clamp(dot / @sqrt(prod), -1.0, 1.0);
            return if (similarity) sim else 1.0 - sim;
        }
        return cosineRescaled(lf, rf, a, b, d, similarity);
    }
    const val = if (m == .euclidean) @sqrt(fold(a0)) else fold(a0);
    return if (std.math.isNan(val)) std.math.nan(f64) else val;
}

pub fn evalScalar(ctx: Ctx, a: c.Text, b: c.Text) anyerror!?f64 {
    const na = try validateDense(ctx.left, a);
    const nb = try validateDense(ctx.right, b);
    if (na != nb) {
        recordMismatch(ctx, na, nb);
        return error.ListLengthMismatch;
    }
    const sim = ctx.metric == .cosine_similarity;
    const base: ast.Distance = if (sim) .cosine else ctx.metric;
    return switch (base) {
        inline .cosine, .euclidean, .inner_product => |m| switch (ctx.left) {
            inline else => |lf| switch (ctx.right) {
                inline else => |rf| evalCore(m, lf, rf, false, a, b, &.{}, 0, sim),
            },
        },
        .cosine_similarity => unreachable,
    };
}

fn runTyped(comptime m: ast.Distance, comptime lf: Float, comptime rf: Float, ctx: Ctx, s0: anytype, s1: anytype, active: ?[]const u64, out: []f64, ov: ?[]u64, scratch: std.mem.Allocator) anyerror!void {
    const exact = m != .euclidean and lf != .f64 and rf != .f64;
    const sim = ctx.metric == .cosine_similarity;
    var q: ?[]f64 = null;
    var qn: f64 = 0;
    var cb: c.Text = &.{};
    var exp_a: usize = 0;
    var try_cache = true;
    for (0..out.len) |i| {
        if (active) |mask| if ((mask[i / 64] >> @intCast(i % 64)) & 1 == 0) continue;
        const a, const b = .{ s0.at(i), s1.at(i) };
        const val: ?f64 = if (q != null and b.ptr == cb.ptr and b.len == cb.len)
            if (a.len == exp_a and (a.len & 1) == 0) evalCore(m, lf, rf, true, a, b, q.?, qn, sim) else try evalScalar(ctx, a, b)
        else blk: {
            const na = try validateDense(lf, a);
            const nb = try validateDense(rf, b);
            if (na != nb) {
                recordMismatch(ctx, na, nb);
                return error.ListLengthMismatch;
            }
            if (q == null and try_cache and (s1.idx_mask == 0 or out.len > 1)) {
                const buf = try scratch.alloc(f64, nb);
                var yy: [16]f64 = @splat(0);
                for (0..nb) |j| {
                    buf[j] = float_list.readAt(rf, b, j);
                    if (comptime m == .cosine) yy[j % 16] = mulAdd(exact, buf[j], buf[j], yy[j % 16]);
                }
                q, qn, cb, exp_a = .{ buf, if (comptime m == .cosine) fold(yy) else 0, b, nb * float_list.elemWidth(lf) };
                break :blk evalCore(m, lf, rf, true, a, b, buf, qn, sim);
            }
            q, try_cache = .{ null, false };
            break :blk evalCore(m, lf, rf, false, a, b, &.{}, 0, sim);
        };
        if (val) |v| out[i] = v else {
            out[i] = 0;
            ov.?[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        }
    }
}

pub fn runSlice(ctx: Ctx, s0: anytype, s1: anytype, active: ?[]const u64, out: []f64, ov: ?[]u64, scratch: std.mem.Allocator) anyerror!void {
    if (out.len == 0) return;
    const same_l = s0.idx_mask == 0 or (out.len > 1 and s0.ptr[0].ptr == s0.ptr[1].ptr and s0.ptr[0].len == s0.ptr[1].len);
    const same_r = s1.idx_mask == 0 or (out.len > 1 and s1.ptr[0].ptr == s1.ptr[1].ptr and s1.ptr[0].len == s1.ptr[1].len);
    const swap = same_l and !same_r;
    const c_eff: Ctx = if (swap)
        .{ .metric = ctx.metric, .left = ctx.right, .right = ctx.left, .mismatch = ctx.mismatch, .swapped = !ctx.swapped }
    else
        ctx;
    const base: ast.Distance = if (c_eff.metric == .cosine_similarity) .cosine else c_eff.metric;
    switch (base) {
        inline .cosine, .euclidean, .inner_product => |m| switch (c_eff.left) {
            inline else => |lf| switch (c_eff.right) {
                inline else => |rf| try runTyped(m, lf, rf, c_eff, if (swap) s1 else s0, if (swap) s0 else s1, active, out, ov, scratch),
            },
        },
        .cosine_similarity => unreachable,
    }
}

fn refFold(lanes: [16]f64) f64 {
    var l = lanes;
    inline for (.{ 8, 4, 2, 1 }) |w| {
        for (0..w) |i| l[i] += l[i + w];
    }
    return l[0];
}

fn refDistance(m: ast.Distance, lf: Float, rf: Float, a: []const u8, b: []const u8, d: usize) ?f64 {
    const is_cos = m == .cosine or m == .cosine_similarity;
    if (d == 0) return if (is_cos) null else 0.0;
    var acc: [16]f64 = @splat(0);
    var xx: [16]f64 = @splat(0);
    var yy: [16]f64 = @splat(0);
    for (0..d) |j| {
        const x = float_list.readAt(lf, a, j);
        const y = float_list.readAt(rf, b, j);
        switch (m) {
            .cosine, .cosine_similarity => {
                acc[j % 16] += x * y;
                xx[j % 16] += x * x;
                yy[j % 16] += y * y;
            },
            .euclidean => acc[j % 16] += (x - y) * (x - y),
            .inner_product => acc[j % 16] += x * y,
        }
    }
    if (is_cos) {
        const min_normal = std.math.floatMin(f64);
        const dot = refFold(acc);
        const sx = refFold(xx);
        const sy = refFold(yy);
        const prod = sx * sy;
        if (sx >= min_normal and sy >= min_normal and prod >= min_normal and
            std.math.isFinite(prod) and std.math.isFinite(dot))
        {
            const sim = std.math.clamp(dot / @sqrt(prod), -1.0, 1.0);
            return if (m == .cosine_similarity) sim else 1.0 - sim;
        }
        return switch (lf) {
            inline else => |cl| switch (rf) {
                inline else => |cr| cosineRescaled(cl, cr, a, b, d, m == .cosine_similarity),
            },
        };
    }
    const r = if (m == .euclidean) @sqrt(refFold(acc)) else refFold(acc);
    return if (std.math.isNan(r)) std.math.nan(f64) else r;
}

fn packAs(a: std.mem.Allocator, elem: Float, vals: []const f64, align_off: usize) ![]const u8 {
    const w = float_list.elemWidth(elem);
    const buf = try a.alloc(u8, align_off + vals.len * w);
    const dst = buf[align_off..];
    for (vals, 0..) |v, i| switch (elem) {
        .f16 => std.mem.writeInt(u16, dst[i * 2 ..][0..2], @bitCast(@as(f16, @floatCast(v))), .little),
        .f32 => std.mem.writeInt(u32, dst[i * 4 ..][0..4], @bitCast(@as(f32, @floatCast(v))), .little),
        .f64 => std.mem.writeInt(u64, dst[i * 8 ..][0..8], @bitCast(v), .little),
    };
    return dst;
}

test "distance: matches 16-lane reference bit-for-bit across types, lengths, extremes, alignment, and runSlice paths" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const checkBits = struct {
        fn eq(exp: ?f64, got: ?f64) !void {
            if (exp == null) return t.expectEqual(@as(?f64, null), got);
            try t.expect(got != null);
            try t.expectEqual(@as(u64, @bitCast(exp.?)), @as(u64, @bitCast(got.?)));
        }
    }.eq;

    // parseLiteral valid, nullable, precision rounding, and invalid forms.
    try t.expectEqualStrings("", try parseLiteral(a, " [ ] ", .f64));
    const lit = try parseLiteral(a, "[1.5, -2, +inf, -infinity, nan]", .f64);
    try t.expectEqual(@as(usize, 5 * 8), lit.len);
    try t.expectEqual(@as(f64, 1.5), float_list.readAt(.f64, lit, 0));
    try t.expectEqual(@as(f64, -2.0), float_list.readAt(.f64, lit, 1));
    try t.expectEqual(std.math.inf(f64), float_list.readAt(.f64, lit, 2));
    try t.expectEqual(-std.math.inf(f64), float_list.readAt(.f64, lit, 3));
    try t.expect(std.math.isNan(float_list.readAt(.f64, lit, 4)));
    const null_lit = try parseLiteral(a, "[1, null, 3]", .f64);
    try t.expectEqual(@as(usize, 1), null_lit.len & 1);
    const lit_f32 = try parseLiteral(a, "[0.1, 0.2, 0.3, nan, +inf, -infinity]", .f32);
    try t.expectEqual(@as(usize, 6 * 4), lit_f32.len);
    try t.expectEqual(@as(f32, 0.1), @as(f32, @floatCast(float_list.readAt(.f32, lit_f32, 0))));
    try t.expectEqual(@as(f32, 0.2), @as(f32, @floatCast(float_list.readAt(.f32, lit_f32, 1))));
    try t.expectEqual(@as(f32, 0.3), @as(f32, @floatCast(float_list.readAt(.f32, lit_f32, 2))));
    try t.expect(std.math.isNan(float_list.readAt(.f32, lit_f32, 3)));
    try t.expectEqual(std.math.inf(f64), float_list.readAt(.f32, lit_f32, 4));
    try t.expectEqual(-std.math.inf(f64), float_list.readAt(.f32, lit_f32, 5));
    const lit_f16 = try parseLiteral(a, "[0.1, 0.2, 0.3, null, +inf, -infinity]", .f16);
    const view_f16 = try float_list.parse(.f16, lit_f16);
    try t.expectEqual(@as(usize, 6), view_f16.len);
    try t.expectEqual(@as(f16, 0.1), @as(f16, @floatCast(float_list.readAt(.f16, view_f16.values, 0))));
    try t.expectEqual(@as(f16, 0.2), @as(f16, @floatCast(float_list.readAt(.f16, view_f16.values, 1))));
    try t.expectEqual(@as(f16, 0.3), @as(f16, @floatCast(float_list.readAt(.f16, view_f16.values, 2))));
    try t.expect(!view_f16.isValid(3));
    try t.expectEqual(std.math.inf(f64), float_list.readAt(.f16, view_f16.values, 4));
    try t.expectEqual(-std.math.inf(f64), float_list.readAt(.f16, view_f16.values, 5));
    try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, "[1e50]", .f32));
    try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, "[-1e50]", .f32));
    try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, "[1e5]", .f16));
    try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, "[65520]", .f16));
    try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, "[1e309]", .f64));
    for ([_][]const u8{ "", "1,2", "[1,]", "[,1]", "[0x1p2]", "[1_000]", "[abc]" }) |bad| {
        try t.expectError(error.InvalidVectorLiteral, parseLiteral(a, bad, .f64));
    }

    // All 4 metrics x all 9 elem pairs across unaligned slices.
    const elems = [_]Float{ .f16, .f32, .f64 };
    const metrics = [_]ast.Distance{ .cosine, .cosine_similarity, .euclidean, .inner_product };
    var prng = std.Random.DefaultPrng.init(0x72c0de);
    const rng = prng.random();
    const lengths = [_]usize{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 384, 1536, 3072 };
    for (lengths) |d| {
        const va = try a.alloc(f64, d);
        const vb = try a.alloc(f64, d);
        for (0..d) |j| {
            va[j] = (rng.float(f64) - 0.5) * 4.0;
            vb[j] = (rng.float(f64) - 0.5) * 4.0;
        }
        const pairs = if (d == 0 or d == 17 or d == 384) elems.len else 1;
        for (elems[0..pairs]) |lf| {
            const ba = try packAs(a, lf, va, (d + 1) % 4);
            for (elems[0..pairs]) |rf| {
                const bb = try packAs(a, rf, vb, (d + 3) % 4);
                for (metrics) |m| {
                    const exp = refDistance(m, lf, rf, ba, bb, d);
                    const got = try evalScalar(.{ .metric = m, .left = lf, .right = rf }, ba, bb);
                    try checkBits(exp, got);
                }
            }
        }
    }

    // Extremes: subnormal, huge, zero, -0.0, +/-Inf, NaN across f16/f32/f64.
    const special_f64 = [_][2][]const f64{
        .{ &.{ 0.0, 0.0 }, &.{ 1.0, 0.0 } },
        .{ &.{ -0.0, 0.0 }, &.{ 0.0, -0.0 } },
        .{ &.{ 1e200, 1e200 }, &.{ 1e200, 1e200 } },
        .{ &.{ 1e308, 0.0 }, &.{ -1e308, 0.0 } },
        .{ &.{ 1e-310, 0.0 }, &.{ 1e-320, 0.0 } },
        .{ &.{ 1e-310, 0.0 }, &.{ 0.0, 1e-320 } },
        .{ &.{ std.math.inf(f64), 1.0 }, &.{ 1.0, 1.0 } },
        .{ &.{ std.math.inf(f64) }, &.{ -std.math.inf(f64) } },
        .{ &.{ std.math.nan(f64), 1.0 }, &.{ 1.0, 1.0 } },
        .{ &.{ 3e38, 1e-45 }, &.{ 3e38, -1e-45 } },
        .{ &.{ 65504.0, 6e-8 }, &.{ 65504.0, 6e-8 } },
    };
    for (special_f64) |sp| {
        const ba = try packAs(a, .f64, sp[0], 1);
        const bb = try packAs(a, .f64, sp[1], 3);
        for (metrics) |m| {
            try checkBits(refDistance(m, .f64, .f64, ba, bb, sp[0].len), try evalScalar(.{ .metric = m, .left = .f64, .right = .f64 }, ba, bb));
        }
    }
    // Explicit assertions independent of refDistance (guards Zig 0.17 std.math.ldexp(0.0, n) bug).
    try checkBits(0.0, try evalScalar(.{ .metric = .cosine, .left = .f64, .right = .f64 }, try packAs(a, .f64, &.{ 1e-310, 0.0 }, 0), try packAs(a, .f64, &.{ 1e-320, 0.0 }, 0)));
    try checkBits(1.0, try evalScalar(.{ .metric = .cosine, .left = .f64, .right = .f64 }, try packAs(a, .f64, &.{ 1e-320, 0.0 }, 0), try packAs(a, .f64, &.{ 0.0, 1e-320 }, 0)));
    try checkBits(1.0, try evalScalar(.{ .metric = .cosine_similarity, .left = .f64, .right = .f64 }, try packAs(a, .f64, &.{ 1e-310, 0.0 }, 0), try packAs(a, .f64, &.{ 1e-320, 0.0 }, 0)));
    try checkBits(0.0, try evalScalar(.{ .metric = .cosine_similarity, .left = .f64, .right = .f64 }, try packAs(a, .f64, &.{ 1e-320, 0.0 }, 0), try packAs(a, .f64, &.{ 0.0, 1e-320 }, 0)));

    // Error precedence: NULL element beats length mismatch; malformed odd length raises InvalidBinaryValue.
    const good1 = try packAs(a, .f32, &.{1.0}, 0);
    const good2 = try packAs(a, .f32, &.{ 1.0, 2.0 }, 0);
    const zeros: [8]u8 = @splat(0);
    const bad_null = try float_list.encodeNullable(a, 2, &.{1}, &zeros);
    try t.expectError(error.ListNullElement, evalScalar(.{ .metric = .cosine, .left = .f32, .right = .f32 }, good1, bad_null));
    try t.expectError(error.ListLengthMismatch, evalScalar(.{ .metric = .cosine, .left = .f32, .right = .f32 }, good1, good2));
    try t.expectError(error.InvalidBinaryValue, evalScalar(.{ .metric = .cosine, .left = .f32, .right = .f32 }, "123", good1));

    // runSlice: cached-right, left-swapped scalar subquery, and two-varying-column paths with active mask.
    const Slice = struct {
        ptr: [*]const c.Text,
        idx_mask: usize,
        pub fn at(self: @This(), i: usize) c.Text {
            return self.ptr[i & self.idx_mask];
        }
    };
    const r0 = try packAs(a, .f32, &.{ 1.0, 0.0, 2.0 }, 1);
    const r1 = try packAs(a, .f32, &.{ 0.0, 3.0, 4.0 }, 2);
    const r2 = try packAs(a, .f32, &.{ -1.0, 2.0, 0.5 }, 3);
    const col_a = [_]c.Text{ r0, r1, r2 };
    const col_b = [_]c.Text{ r2, r2, r2 };
    const col_v = [_]c.Text{ r2, r0, r1 };
    const mask = [_]u64{0b101};
    var out: [3]f64 = @splat(-99.0);
    var ov = [_]u64{0b111};
    // Cached right (constant-like scalar subquery on right).
    try runSlice(.{ .metric = .cosine, .left = .f32, .right = .f32 }, Slice{ .ptr = &col_a, .idx_mask = std.math.maxInt(usize) }, Slice{ .ptr = &col_b, .idx_mask = std.math.maxInt(usize) }, &mask, &out, &ov, a);
    try checkBits(refDistance(.cosine, .f32, .f32, r0, r2, 3), out[0]);
    try t.expectEqual(@as(f64, -99.0), out[1]);
    try checkBits(refDistance(.cosine, .f32, .f32, r2, r2, 3), out[2]);
    // Left-swapped scalar subquery.
    try runSlice(.{ .metric = .euclidean, .left = .f32, .right = .f32 }, Slice{ .ptr = &col_b, .idx_mask = std.math.maxInt(usize) }, Slice{ .ptr = &col_a, .idx_mask = std.math.maxInt(usize) }, null, &out, &ov, a);
    for (0..3) |i| try checkBits(refDistance(.euclidean, .f32, .f32, r2, col_a[i], 3), out[i]);
    // Two varying columns.
    try runSlice(.{ .metric = .inner_product, .left = .f32, .right = .f32 }, Slice{ .ptr = &col_a, .idx_mask = std.math.maxInt(usize) }, Slice{ .ptr = &col_v, .idx_mask = std.math.maxInt(usize) }, null, &out, &ov, a);
    for (0..3) |i| try checkBits(refDistance(.inner_product, .f32, .f32, col_a[i], col_v[i], 3), out[i]);
}

test "distance: cosine self-distance is exact 0 across types, lengths, extremes, and column/constant paths" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Slice = struct {
        ptr: [*]const c.Text,
        idx_mask: usize,
        pub fn at(self: @This(), i: usize) c.Text {
            return self.ptr[i & self.idx_mask];
        }
    };
    const zero_bits: u64 = @bitCast(@as(f64, 0.0));
    const Case = struct { elem: Float, len: usize, vals: ?[]const f64 = null };
    const cases = [_]Case{
        .{ .elem = .f16, .len = 2, .vals = &.{ 1.0, 1.0 } },
        .{ .elem = .f32, .len = 2, .vals = &.{ 1.0, 2.0 } },
        .{ .elem = .f64, .len = 2, .vals = &.{ 1.0, 2.0 } },
        .{ .elem = .f16, .len = 5 },
        .{ .elem = .f16, .len = 16 },
        .{ .elem = .f16, .len = 23 },
        .{ .elem = .f16, .len = 64 },
        .{ .elem = .f32, .len = 7 },
        .{ .elem = .f32, .len = 16 },
        .{ .elem = .f32, .len = 29 },
        .{ .elem = .f32, .len = 768 },
        .{ .elem = .f64, .len = 11 },
        .{ .elem = .f64, .len = 16 },
        .{ .elem = .f64, .len = 37 },
        .{ .elem = .f64, .len = 768 },
        // Extremes: product overflows/underflows f64, xx itself overflows/underflows, and f16/f32 limits.
        .{ .elem = .f64, .len = 3, .vals = &.{ 1e80, 2e80, 3e80 } },
        .{ .elem = .f64, .len = 2, .vals = &.{ 1e200, 2e200 } },
        .{ .elem = .f64, .len = 2, .vals = &.{ 1e308, 1e307 } },
        .{ .elem = .f64, .len = 3, .vals = &.{ 1e-80, 2e-80, 3e-80 } },
        .{ .elem = .f64, .len = 2, .vals = &.{ 1e-160, 2e-160 } },
        .{ .elem = .f64, .len = 2, .vals = &.{ 1e-310, 1e-315 } },
        .{ .elem = .f32, .len = 2, .vals = &.{ 3e38, 1e-45 } },
        .{ .elem = .f16, .len = 2, .vals = &.{ 65504.0, 6e-8 } },
    };
    var prng = std.Random.DefaultPrng.init(0x5e1f00);
    const rng = prng.random();
    for (cases) |case| {
        const rounds: usize = if (case.vals != null) 1 else 8;
        for (0..rounds) |r| {
            const vals = case.vals orelse blk: {
                const buf = try a.alloc(f64, case.len);
                for (buf) |*v| v.* = (rng.float(f64) - 0.5) * 20.0;
                buf[0] = 1.0 + @as(f64, @floatFromInt(r));
                break :blk buf;
            };
            const packed_a = try packAs(a, case.elem, vals, r % 4);
            const packed_b = try packAs(a, case.elem, vals, (r + 1) % 4);
            const one_bits: u64 = @bitCast(@as(f64, 1.0));
            for ([_]struct { m: ast.Distance, want: u64 }{
                .{ .m = .cosine, .want = zero_bits },
                .{ .m = .cosine_similarity, .want = one_bits },
            }) |check| {
                const ctx: Ctx = .{ .metric = check.m, .left = case.elem, .right = case.elem };
                // Column with column (evalScalar and two-varying runSlice).
                const scalar = (try evalScalar(ctx, packed_a, packed_b)).?;
                try t.expectEqual(check.want, @as(u64, @bitCast(scalar)));
                const col_l = [_]c.Text{ packed_a, packed_b };
                const col_r = [_]c.Text{ packed_b, packed_a };
                var out: [2]f64 = @splat(-1.0);
                var ov = [_]u64{0b11};
                try runSlice(ctx, Slice{ .ptr = &col_l, .idx_mask = std.math.maxInt(usize) }, Slice{ .ptr = &col_r, .idx_mask = std.math.maxInt(usize) }, null, &out, &ov, a);
                for (out) |v| try t.expectEqual(check.want, @as(u64, @bitCast(v)));
                // Column with constant (both right-constant and left-constant swap paths).
                const single = [_]c.Text{packed_b};
                out = @splat(-1.0);
                try runSlice(ctx, Slice{ .ptr = &col_l, .idx_mask = std.math.maxInt(usize) }, Slice{ .ptr = &single, .idx_mask = 0 }, null, &out, &ov, a);
                for (out) |v| try t.expectEqual(check.want, @as(u64, @bitCast(v)));
                out = @splat(-1.0);
                try runSlice(ctx, Slice{ .ptr = &single, .idx_mask = 0 }, Slice{ .ptr = &col_l, .idx_mask = std.math.maxInt(usize) }, null, &out, &ov, a);
                for (out) |v| try t.expectEqual(check.want, @as(u64, @bitCast(v)));
            }
        }
    }
}
