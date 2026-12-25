//! Tile-native `BoundExpr` evaluation, `BoundFilter` expression leaves, and row-exact `firstBoundFailure`.
//!
//! All unary/binary/function operator binding and tile/scalar dispatch live in `eval_table.zig` (`{ op, bind, kernel }`
//! table). This file evaluates `BoundExpr` trees directly over `c.Tile`s and evaluates `BoundFilter` expression leaves
//! (`.expr`, `.expr_null_check`, `.expr_like`, `.expr_in`) without touching `core/expr/eval.zig` or `core/filter/eval.zig`.
const std = @import("std");
const c = @import("../contract.zig");
const cmp = @import("../../core/cmp.zig");
const ast = @import("../../core/expr/ast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const eval_tile = @import("eval_tile.zig");
const eval_table = @import("eval_table.zig");
const bound_expr = @import("bound_expr.zig");

const Failure = eval_tile.Failure;
const wordCount = eval_tile.wordCount;
const fullMask = eval_tile.fullMask;
const initMask = eval_tile.initMask;
const ScalarRow = eval_table.ScalarRow;
const Val = eval_table.Val;
const SliceSrc = eval_table.SliceSrc;
const ConstSrc = eval_table.ConstSrc;
const stack_mask_words: usize = 256;
const concat_chunk_rows: usize = 1024;
const stack_dict_max: usize = 4096;

// ============================================================
// BoundExpr evaluation (`evaluateBound`, `firstBoundFailure`)
// ============================================================

pub fn evaluateBound(
    a: std.mem.Allocator,
    expr: bound_expr.BoundExpr,
    result_meaning: c.Meaning,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) anyerror!c.Column {
    if (tile.len == 0) return emptyColumn(result_meaning.lane());
    const val = try evalBoundVal(a, expr, reads, read_meanings, tile, tile.keep);
    return try materializeVal(a, val, result_meaning.lane(), tile.len);
}

pub fn firstBoundFailure(
    expr: bound_expr.BoundExpr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    scratch_alloc: std.mem.Allocator,
) anyerror!?Failure {
    if (tile.len == 0) return null;
    const words = wordCount(tile.len);
    const probe_keep = try scratch_alloc.alloc(u64, words);
    @memset(probe_keep, 0);
    var row_arena = std.heap.ArenaAllocator.init(scratch_alloc);
    defer row_arena.deinit();

    for (0..words) |w| {
        const base = w * 64;
        const rem = @min(64, tile.len - base);
        var bits = fullMask(rem);
        if (tile.keep.len > 0) bits &= tile.keep[w];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const row = base + bi;
            probe_keep[w] = @as(u64, 1) << bi;
            defer probe_keep[w] = 0;
            _ = row_arena.reset(.retain_capacity);
            _ = evalScalarBound(row_arena.allocator(), expr, reads, read_meanings, tile, row, probe_keep) catch |err| {
                if (err == error.OutOfMemory or err == error.Canceled) return err;
                return .{ .row = row, .err = err };
            };
        }
    }
    return null;
}

fn evalBoundVal(
    a: std.mem.Allocator,
    expr: bound_expr.BoundExpr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    switch (expr) {
        .literal => |lit| return lit.val,
        .col => |col| {
            const tc = tile.columns[reads[col.local]];
            if (tc.data == .omitted) return error.ColumnNotRead;
            if (col.meaning == .null_only) return .null_const;
            return .{ .column = tc };
        },
        .call => |cl| {
            if (!eval_table.hasAnyKept(keep, tile.len)) return .null_const;
            var args: [3]Val = .{ .null_const, .null_const, .null_const };
            var any_null_const = false;
            // Strict evaluation: evaluate every child on `keep` before propagating a constant NULL,
            // so a faulting sibling (e.g. `(i + NULL) + (1 // i)`) still raises.
            for (cl.args, 0..) |arg, i| {
                args[i] = try evalBoundVal(a, arg.*, reads, read_meanings, tile, keep);
                if (args[i] == .null_const) any_null_const = true;
            }
            if (any_null_const) return .null_const;
            return eval_table.evalTileRule(cl.bound, a, args, tile.len, keep);
        },
        .case_ => |cs| return evalCase(a, cs, reads, read_meanings, tile, keep),
        .coalesce => |co| return evalCoalesce(a, co, reads, read_meanings, tile, keep),
        .least_greatest => |lg| return evalLeastGreatest(a, lg, reads, read_meanings, tile, keep),
        .concat_ws => |cw| return evalConcatWs(a, cw, reads, read_meanings, tile, keep),
        .eval_and_null => |en| {
            if (!eval_table.hasAnyKept(keep, tile.len)) return .null_const;
            for (en.children) |child| {
                _ = try evalBoundVal(a, child.*, reads, read_meanings, tile, keep);
            }
            return .null_const;
        },
    }
}

fn evalScalarBound(
    row_a: std.mem.Allocator,
    expr: bound_expr.BoundExpr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    row: usize,
    probe_keep: []const u64,
) anyerror!ScalarRow {
    switch (expr) {
        .literal => |lit| return valAsScalar(lit.val),
        .col => |col| {
            const tc = tile.columns[reads[col.local]];
            if (tc.data == .omitted) return error.ColumnNotRead;
            if (col.meaning == .null_only) return .null_;
            return readColScalar(tc, row);
        },
        .call => |cl| {
            var args: [3]ScalarRow = .{ .null_, .null_, .null_ };
            var any_null = false;
            // Strict evaluation: evaluate every child on this row before propagating NULL so
            // `firstBoundFailure` matches bulk faults on `x + (1 // i)` when `x` is NULL and `i = 0`.
            for (cl.args, 0..) |arg, i| {
                args[i] = try evalScalarBound(row_a, arg.*, reads, read_meanings, tile, row, probe_keep);
                if (args[i] == .null_) any_null = true;
            }
            if (any_null) return .null_;
            return eval_table.evalScalarRule(cl.bound, args, row_a);
        },
        .case_ => |cs| {
            const words = wordCount(tile.len);
            const cond_mask = try row_a.alloc(u64, words);
            for (cs.whens) |w| {
                @memcpy(cond_mask, probe_keep[0..words]);
                try eval_tile.evalFilterMask(row_a, w.cond, reads, read_meanings, tile, cond_mask);
                if (c.isSet(cond_mask, row)) {
                    // CASE consumes this row immediately, even if THEN yields NULL.
                    const th = w.then orelse return .null_;
                    const v = try evalScalarBound(row_a, th.*, reads, read_meanings, tile, row, probe_keep);
                    return convertScalar(v, th.meaning(), cs.meaning);
                }
            }
            const el = cs.else_ orelse return .null_;
            const v = try evalScalarBound(row_a, el.*, reads, read_meanings, tile, row, probe_keep);
            return convertScalar(v, el.meaning(), cs.meaning);
        },
        .coalesce => |co| {
            for (co.args) |arg| {
                const v = try evalScalarBound(row_a, arg.*, reads, read_meanings, tile, row, probe_keep);
                if (v != .null_) return convertScalar(v, arg.meaning(), co.meaning);
            }
            return .null_;
        },
        .least_greatest => |lg| {
            var best: ScalarRow = .null_;
            for (lg.args) |arg| {
                const v = try evalScalarBound(row_a, arg.*, reads, read_meanings, tile, row, probe_keep);
                if (v == .null_) continue;
                const conv = try convertScalar(v, arg.meaning(), lg.meaning);
                if (best == .null_) {
                    best = conv;
                } else {
                    const ord = orderScalarRow(lg.meaning.lane(), conv, best);
                    const want: std.math.Order = if (lg.is_greatest) .gt else .lt;
                    if (ord == want) best = conv;
                }
            }
            return best;
        },
        .concat_ws => |cw| {
            var bytes: std.ArrayList(u8) = .empty;
            var first = true;
            for (cw.args) |arg| {
                const v = try evalScalarBound(row_a, arg.*, reads, read_meanings, tile, row, probe_keep);
                if (v == .null_) continue;
                if (!first) try bytes.appendSlice(row_a, cw.sep);
                try bytes.appendSlice(row_a, v.bytes);
                first = false;
            }
            return .{ .bytes = bytes.items };
        },
        .eval_and_null => |en| {
            for (en.children) |child| {
                _ = try evalScalarBound(row_a, child.*, reads, read_meanings, tile, row, probe_keep);
            }
            return .null_;
        },
    }
}

inline fn canSimd(comptime T: type) bool {
    return T == bool or T == i64 or T == f64;
}

fn LaneType(comptime lane: c.Lane) type {
    return switch (lane) {
        .boolean => bool,
        .int => i64,
        .wide => i128,
        .double => f64,
        .bytes => c.Text,
    };
}

fn zeroVal(comptime T: type) T {
    return switch (T) {
        bool => false,
        c.Text => "",
        else => 0,
    };
}

fn wrapConstVal(comptime T: type, v: T) Val {
    return switch (T) {
        bool => .{ .bool_const = v },
        i64 => .{ .int_const = v },
        i128 => .{ .wide_const = v },
        f64 => .{ .double_const = v },
        c.Text => .{ .bytes_const = v },
        else => @compileError("unsupported lane type"),
    };
}

fn wrapColData(comptime T: type, s: []const T) @FieldType(c.Column, "data") {
    return @unionInit(@FieldType(c.Column, "data"), @tagName(eval_table.laneOf(T)), s);
}

fn unpackScalar(comptime T: type, s: ScalarRow) T {
    return @field(s, @tagName(eval_table.laneOf(T)));
}

fn plainOf(comptime T: type, data: @FieldType(c.Column, "data")) []const T {
    return @field(data, @tagName(eval_table.laneOf(T)));
}

fn plainSliceOf(comptime T: type, p: c.Plain) []const T {
    return @field(p, @tagName(eval_table.laneOf(T)));
}

fn dictLenOf(p: c.Plain) usize {
    return switch (p) {
        inline else => |s| s.len,
    };
}

fn anySet(mask: []const u64) bool {
    var acc: u64 = 0;
    for (mask) |w| acc |= w;
    return acc != 0;
}

fn hasAnyNullIn(mask: []const u64, valid: []const u64) bool {
    if (valid.len == 0) return false;
    for (mask, valid[0..mask.len]) |m, v| {
        if ((m & ~v) != 0) return true;
    }
    return false;
}

fn isIdentityConversion(src_m: c.Meaning, dst_m: c.Meaning) bool {
    if (src_m == .null_only) return false;
    if (src_m.lane() != dst_m.lane()) return false;
    return switch (dst_m) {
        // Keep f32 rounding explicit whenever the target meaning is f32.
        .float => |fl| fl == .f64 and src_m == .float,
        .decimal => |dd| src_m == .decimal and
            src_m.decimal.scale == dd.scale and
            src_m.decimal.precision <= dd.precision,
        else => true,
    };
}

/// Safe 8-lane dictionary gather: clamps inactive codes to `0`, and returns zeros if `dvals` is empty
/// (e.g. an all-NULL row group with a 0-entry dictionary or an all-masked tile).
inline fn gatherDict8(comptime T: type, dvals: []const T, codes: []const u32, base: usize, sel_byte: u8) @Vector(8, T) {
    if (dvals.len == 0) return @splat(zeroVal(T));
    const sel: @Vector(8, bool) = @bitCast(sel_byte);
    const raw: @Vector(8, u32) = codes[base..][0..8].*;
    const safe: [8]u32 = @select(u32, sel, raw, @as(@Vector(8, u32), @splat(0)));
    var arr: [8]T = undefined;
    inline for (0..8) |j| arr[j] = dvals[safe[j]];
    return arr;
}

fn ConstView(comptime T: type) type {
    return struct {
        val: T,
        pub const valid_empty = true;
        pub inline fn validBits(_: @This()) []const u64 {
            return &.{};
        }
        pub inline fn vec8(self: @This(), _: usize, _: u8) @Vector(8, T) {
            return @splat(self.val);
        }
        pub inline fn at(self: @This(), _: usize) T {
            return self.val;
        }
    };
}

fn PlainView(comptime T: type) type {
    return struct {
        vals: []const T,
        valid: []const u64,
        pub const valid_empty = false;
        pub inline fn validBits(self: @This()) []const u64 {
            return self.valid;
        }
        pub inline fn vec8(self: @This(), base: usize, _: u8) @Vector(8, T) {
            return self.vals[base..][0..8].*;
        }
        pub inline fn at(self: @This(), row: usize) T {
            return self.vals[row];
        }
    };
}

fn DictView(comptime T: type) type {
    return struct {
        dvals: []const T,
        codes: []const u32,
        valid: []const u64,
        pub const valid_empty = false;
        pub inline fn validBits(self: @This()) []const u64 {
            return self.valid;
        }
        pub inline fn vec8(self: @This(), base: usize, sel_byte: u8) @Vector(8, T) {
            return gatherDict8(T, self.dvals, self.codes, base, sel_byte);
        }
        pub inline fn at(self: @This(), row: usize) T {
            return self.dvals[self.codes[row]];
        }
    };
}

fn TypedSrc(comptime T: type) type {
    return union(enum) {
        constant: ConstView(T),
        plain: PlainView(T),
        dict: DictView(T),

        fn validBits(self: @This()) []const u64 {
            return switch (self) {
                .constant => &.{},
                .plain => |p| p.valid,
                .dict => |d| d.valid,
            };
        }
    };
}

fn prepareSrc(
    comptime T: type,
    a: std.mem.Allocator,
    val: Val,
    src_m: c.Meaning,
    dst_m: c.Meaning,
    mask: []const u64,
    len: usize,
) anyerror!?TypedSrc(T) {
    if (val == .null_const) return null;
    if (val != .column) {
        const conv = try convertScalar(valAsScalar(val), src_m, dst_m);
        return .{ .constant = .{ .val = unpackScalar(T, conv) } };
    }
    const col = val.column;
    if (isIdentityConversion(src_m, dst_m)) {
        return switch (col.data) {
            .dictionary => |d| .{ .dict = .{
                .dvals = plainSliceOf(T, d.values),
                .codes = d.codes[0..len],
                .valid = col.valid,
            } },
            .omitted => error.ColumnNotRead,
            else => .{ .plain = .{ .vals = plainOf(T, col.data)[0..len], .valid = col.valid } },
        };
    }
    return convertColumnTo(T, a, col, src_m, dst_m, mask, len);
}

fn convertDecRaw(
    comptime T: type,
    raw: i128,
    factor: i128,
    raw_bound: i128,
    check_bound: bool,
) error{DecimalOverflow}!T {
    if (check_bound and (raw >= raw_bound or raw <= -raw_bound)) return error.DecimalOverflow;
    return @intCast(raw * factor);
}

fn convertDictColumnTo(
    comptime T: type,
    a: std.mem.Allocator,
    d: @FieldType(@FieldType(c.Column, "data"), "dictionary"),
    valid: []const u64,
    act_valid: []const u64,
    kept: usize,
    len: usize,
    comptime fn_ctx_t: type,
    ctx: fn_ctx_t,
    comptime convertFn: anytype,
) anyerror!TypedSrc(T) {
    const n_dict = dictLenOf(d.values);
    if (n_dict <= kept) {
        var stack_seen: [stack_dict_max]bool = undefined;
        const seen: []bool = if (n_dict <= stack_dict_max) stack_seen[0..n_dict] else try a.alloc(bool, n_dict);
        eval_table.markUsed(d.codes[0..len], act_valid, seen);
        const out_d = try a.alloc(T, n_dict);
        switch (d.values) {
            inline else => |vals| {
                for (vals, out_d, seen) |v, *dst, is_used| {
                    dst.* = if (is_used) try convertFn(ctx, v) else zeroVal(T);
                }
            },
        }
        return .{ .dict = .{ .dvals = out_d, .codes = d.codes[0..len], .valid = valid } };
    }
    const out = try a.alloc(T, len);
    @memset(out, zeroVal(T));
    switch (d.values) {
        inline else => |vals| {
            for (act_valid, 0..) |word, w| {
                var bits = word;
                const base = w * 64;
                while (bits != 0) : (bits &= bits - 1) {
                    const bi: u6 = @intCast(@ctz(bits));
                    const row = base + bi;
                    out[row] = try convertFn(ctx, vals[d.codes[row]]);
                }
            }
        },
    }
    return .{ .plain = .{ .vals = out, .valid = valid } };
}

fn convertPlainActive(
    comptime T: type,
    a: std.mem.Allocator,
    vs: anytype,
    valid: []const u64,
    act_valid: []const u64,
    len: usize,
    ctx: anytype,
    comptime convertFn: anytype,
) anyerror!TypedSrc(T) {
    const out = try a.alloc(T, len);
    @memset(out, zeroVal(T));
    for (act_valid, 0..) |word, w| {
        var bits = word;
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const row = base + bi;
            out[row] = try convertFn(ctx, vs[row]);
        }
    }
    return .{ .plain = .{ .vals = out, .valid = valid } };
}

fn convertColumnTo(
    comptime T: type,
    a: std.mem.Allocator,
    col: c.Column,
    src_m: c.Meaning,
    dst_m: c.Meaning,
    mask: []const u64,
    len: usize,
) anyerror!?TypedSrc(T) {
    const words = wordCount(len);
    var stack_act: [stack_mask_words]u64 = undefined;
    const act_valid: []u64 = if (words <= stack_act.len) stack_act[0..words] else try a.alloc(u64, words);
    var kept: usize = 0;
    if (col.valid.len > 0) {
        for (act_valid, mask[0..words], col.valid[0..words]) |*dst, m, v| {
            const b = m & v;
            dst.* = b;
            kept += @popCount(b);
        }
    } else {
        for (act_valid, mask[0..words]) |*dst, m| {
            dst.* = m;
            kept += @popCount(m);
        }
    }
    if (kept == 0) return null;

    if (comptime (T == i64 or T == i128)) {
        if (dst_m == .decimal) {
            const dd = dst_m.decimal;
            const src_scale: i8 = if (src_m == .decimal) src_m.decimal.scale else 0;
            if (dd.scale < src_scale) return error.UnsupportedType;
            const diff: u8 = @intCast(dd.scale - src_scale);
            const factor_i128 = ast.pow10(diff);
            const raw_bound_i128 = ast.pow10(dd.precision - diff);
            const DecCtx = struct { factor: i128, raw_bound: i128, prec_left: u8 };
            const dec_ctx: DecCtx = .{
                .factor = factor_i128,
                .raw_bound = raw_bound_i128,
                .prec_left = dd.precision - diff,
            };
            const decOne = struct {
                inline fn go(ctx: DecCtx, v: anytype) anyerror!T {
                    return switch (@TypeOf(v)) {
                        i64 => convertDecRaw(T, v, ctx.factor, ctx.raw_bound, ctx.prec_left < 19),
                        i128 => convertDecRaw(T, v, ctx.factor, ctx.raw_bound, true),
                        bool => convertDecRaw(T, @intFromBool(v), ctx.factor, ctx.raw_bound, ctx.raw_bound <= 1),
                        else => error.TypeMismatch,
                    };
                }
            }.go;
            switch (col.data) {
                .int => |vs| {
                    if (comptime T != i64) {
                        return try convertPlainActive(T, a, vs, col.valid, act_valid, len, dec_ctx, decOne);
                    }
                    const out = try a.alloc(i64, len);
                    const bound_v: @Vector(8, i64) = @splat(@intCast(raw_bound_i128));
                    const neg_bound_v: @Vector(8, i64) = @splat(-@as(i64, @intCast(raw_bound_i128)));
                    const factor_v: @Vector(8, i64) = @splat(@intCast(factor_i128));
                    const need_check = dec_ctx.prec_left < 19;
                    var any_ov: @Vector(8, bool) = @splat(false);
                    const full_words = len / 64;
                    for (0..full_words) |w| {
                        const base = w * 64;
                        const word = act_valid[w];
                        if (word == 0) {
                            @memset(out[base..][0..64], 0);
                            continue;
                        }
                        var k: usize = 0;
                        var rem = word;
                        while (k < 64) : ({
                            k += 8;
                            rem >>= 8;
                        }) {
                            const v: @Vector(8, i64) = vs[base + k ..][0..8].*;
                            if (need_check) {
                                const sel: @Vector(8, bool) = @bitCast(@as(u8, @truncate(rem)));
                                any_ov |= ((v >= bound_v) | (v <= neg_bound_v)) & sel;
                            }
                            out[base + k ..][0..8].* = v *% factor_v;
                        }
                    }
                    if (@as(u8, @bitCast(any_ov)) != 0) return error.DecimalOverflow;
                    if (full_words * 64 < len) {
                        const base = full_words * 64;
                        @memset(out[base..len], 0);
                        var bits = act_valid[full_words];
                        while (bits != 0) : (bits &= bits - 1) {
                            const bi: u6 = @intCast(@ctz(bits));
                            out[base + bi] = try decOne(dec_ctx, vs[base + bi]);
                        }
                    }
                    return .{ .plain = .{ .vals = out, .valid = col.valid } };
                },
                .wide => |vs| return try convertPlainActive(T, a, vs, col.valid, act_valid, len, dec_ctx, decOne),
                .boolean => |vs| return try convertPlainActive(T, a, vs, col.valid, act_valid, len, dec_ctx, decOne),
                .dictionary => |d| return try convertDictColumnTo(
                    T,
                    a,
                    d,
                    col.valid,
                    act_valid,
                    kept,
                    len,
                    DecCtx,
                    dec_ctx,
                    decOne,
                ),
                .double, .bytes => return error.TypeMismatch,
                .omitted => return error.ColumnNotRead,
            }
        }
    }

    if (comptime (T == f64)) {
        if (dst_m == .float) {
            const to_f32 = dst_m.float == .f32;
            const is_dec = src_m == .decimal;
            const scale: u8 = if (is_dec) @intCast(src_m.decimal.scale) else 0;
            const fast_dec = is_dec and src_m.decimal.precision <= 15 and scale <= 22 and !to_f32;
            const FltCtx = struct { is_dec: bool, scale: u8, to_f32: bool };
            const flt_ctx: FltCtx = .{ .is_dec = is_dec, .scale = scale, .to_f32 = to_f32 };
            const fltOne = struct {
                inline fn go(ctx: FltCtx, v: anytype) anyerror!f64 {
                    const f: f64 = switch (@TypeOf(v)) {
                        f64 => v,
                        bool => if (v) 1.0 else 0.0,
                        i64 => if (ctx.is_dec) ast.decimalToDouble(v, ctx.scale) else @floatFromInt(v),
                        i128 => if (ctx.is_dec) ast.decimalToDouble(v, ctx.scale) else @floatFromInt(v),
                        else => return error.TypeMismatch,
                    };
                    return if (ctx.to_f32) @as(f32, @floatCast(f)) else f;
                }
            }.go;
            switch (col.data) {
                .double => |vs| {
                    if (!to_f32) return .{ .plain = .{ .vals = vs[0..len], .valid = col.valid } };
                    const out = try a.alloc(f64, len);
                    var i: usize = 0;
                    while (i + 8 <= len) : (i += 8) {
                        const v: @Vector(8, f64) = vs[i..][0..8].*;
                        const v32: @Vector(8, f32) = @floatCast(v);
                        out[i..][0..8].* = @as(@Vector(8, f64), @floatCast(v32));
                    }
                    while (i < len) : (i += 1) out[i] = @as(f32, @floatCast(vs[i]));
                    return .{ .plain = .{ .vals = out, .valid = col.valid } };
                },
                .int => |vs| {
                    if (is_dec and !fast_dec) {
                        return try convertPlainActive(f64, a, vs, col.valid, act_valid, len, flt_ctx, fltOne);
                    }
                    const out = try a.alloc(f64, len);
                    const div_v: @Vector(8, f64) = @splat(ast.double_powers_of_ten[scale]);
                    var i: usize = 0;
                    while (i + 8 <= len) : (i += 8) {
                        const v: @Vector(8, i64) = vs[i..][0..8].*;
                        const vf: @Vector(8, f64) = @floatFromInt(v);
                        out[i..][0..8].* = if (fast_dec)
                            vf / div_v
                        else if (to_f32)
                            @as(@Vector(8, f64), @floatCast(@as(@Vector(8, f32), @floatCast(vf))))
                        else
                            vf;
                    }
                    while (i < len) : (i += 1) {
                        const f: f64 = @floatFromInt(vs[i]);
                        out[i] = if (fast_dec)
                            f / ast.double_powers_of_ten[scale]
                        else if (to_f32)
                            @as(f32, @floatCast(f))
                        else
                            f;
                    }
                    return .{ .plain = .{ .vals = out, .valid = col.valid } };
                },
                .wide => |vs| return try convertPlainActive(f64, a, vs, col.valid, act_valid, len, flt_ctx, fltOne),
                .boolean => |vs| {
                    const out = try a.alloc(f64, len);
                    for (vs[0..len], out) |v, *dst| dst.* = if (v) 1.0 else 0.0;
                    return .{ .plain = .{ .vals = out, .valid = col.valid } };
                },
                .dictionary => |d| return try convertDictColumnTo(
                    f64,
                    a,
                    d,
                    col.valid,
                    act_valid,
                    kept,
                    len,
                    FltCtx,
                    flt_ctx,
                    fltOne,
                ),
                .bytes => return error.TypeMismatch,
                .omitted => return error.ColumnNotRead,
            }
        }
    }

    if (comptime (T == i64 or T == i128)) {
        const intOne = struct {
            inline fn go(_: void, v: anytype) anyerror!T {
                return switch (@TypeOf(v)) {
                    i64 => v,
                    i128 => if (T == i128) v else error.TypeMismatch,
                    bool => @intFromBool(v),
                    else => error.TypeMismatch,
                };
            }
        }.go;
        switch (col.data) {
            .int => |vs| {
                if (comptime T == i64) return .{ .plain = .{ .vals = vs[0..len], .valid = col.valid } };
                const out = try a.alloc(T, len);
                for (vs[0..len], out) |v, *dst| dst.* = v;
                return .{ .plain = .{ .vals = out, .valid = col.valid } };
            },
            .boolean => |vs| {
                const out = try a.alloc(T, len);
                for (vs[0..len], out) |v, *dst| dst.* = @intFromBool(v);
                return .{ .plain = .{ .vals = out, .valid = col.valid } };
            },
            .dictionary => |d| return try convertDictColumnTo(
                T,
                a,
                d,
                col.valid,
                act_valid,
                kept,
                len,
                void,
                {},
                intOne,
            ),
            .wide, .double, .bytes => return error.TypeMismatch,
            .omitted => return error.ColumnNotRead,
        }
    }
    return error.TypeMismatch;
}

/// Typed, bitmap-backed result assembler for `CASE` and `COALESCE` (one monomorphization per lane type `T`).
fn TileBuilder(comptime T: type) type {
    return struct {
        out: []T,
        valid: []u64,

        fn init(a: std.mem.Allocator, len: usize) !@This() {
            const out = try a.alloc(T, len);
            @memset(out, zeroVal(T));
            const valid = try a.alloc(u64, wordCount(len));
            @memset(valid, 0);
            return .{ .out = out, .valid = valid };
        }

        fn initFromPlainFirst(
            a: std.mem.Allocator,
            vals: []const T,
            col_valid: []const u64,
            remaining: []u64,
            len: usize,
        ) !@This() {
            const out = try a.alloc(T, len);
            @memcpy(out, vals[0..len]);
            const words = wordCount(len);
            const valid = try a.alloc(u64, words);
            for (0..words) |w| {
                const rem = @min(64, len - w * 64);
                const full = fullMask(rem);
                const v = if (col_valid.len > 0) col_valid[w] & full else full;
                valid[w] = v;
                remaining[w] = full & ~v;
            }
            return .{ .out = out, .valid = valid };
        }

        /// Copy active (and non-NULL in `src`) rows into `out`/`valid`, optionally clearing taken bits from `mask`.
        /// Returns true if any active lane in `mask` was NULL in `src`.
        fn take(self: *@This(), comptime clear_mask: bool, mask: []u64, src: TypedSrc(T), len: usize) bool {
            return switch (src) {
                inline else => |view| self.takeView(clear_mask, mask, view, len),
            };
        }

        fn takeView(self: *@This(), comptime clear_mask: bool, mask: []u64, view: anytype, len: usize) bool {
            const src_valid = view.validBits();
            const full_words = len / 64;
            var had_null = false;
            for (0..full_words) |w| {
                const req = mask[w];
                if (req == 0) continue;
                const take_bits = if (src_valid.len > 0) req & src_valid[w] else req;
                if (take_bits != req) had_null = true;
                if (take_bits == 0) continue;
                const base = w * 64;
                if (take_bits == ~@as(u64, 0)) {
                    const V = @TypeOf(view);
                    if (V == ConstView(T)) {
                        @memset(self.out[base..][0..64], view.val);
                    } else if (V == PlainView(T)) {
                        @memcpy(self.out[base..][0..64], view.vals[base..][0..64]);
                    } else {
                        for (view.codes[base..][0..64], self.out[base..][0..64]) |cd, *dst| {
                            dst.* = view.dvals[cd];
                        }
                    }
                } else if (comptime canSimd(T)) {
                    var k: usize = 0;
                    var rem = take_bits;
                    while (k < 64) : ({
                        k += 8;
                        rem >>= 8;
                    }) {
                        const byte: u8 = @truncate(rem);
                        if (byte == 0) continue;
                        const sel: @Vector(8, bool) = @bitCast(byte);
                        const cand = view.vec8(base + k, byte);
                        if (byte == 0xff) {
                            self.out[base + k ..][0..8].* = cand;
                        } else {
                            const cur: @Vector(8, T) = self.out[base + k ..][0..8].*;
                            self.out[base + k ..][0..8].* = @select(T, sel, cand, cur);
                        }
                    }
                } else {
                    var bits = take_bits;
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        self.out[base + bi] = view.at(base + bi);
                    }
                }
                self.valid[w] |= take_bits;
                if (clear_mask) mask[w] &= ~take_bits;
            }
            if (full_words * 64 < len) {
                const base = full_words * 64;
                const req = mask[full_words];
                if (req != 0) {
                    const take_bits = if (src_valid.len > 0) req & src_valid[full_words] else req;
                    if (take_bits != req) had_null = true;
                    var bits = take_bits;
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        self.out[base + bi] = view.at(base + bi);
                    }
                    self.valid[full_words] |= take_bits;
                    if (clear_mask) mask[full_words] &= ~take_bits;
                }
            }
            return had_null;
        }
    };
}

noinline fn evalCase(
    a: std.mem.Allocator,
    cs: bound_expr.BoundExpr.Case,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    if (!eval_table.hasAnyKept(keep, tile.len)) return .null_const;
    return switch (cs.meaning.lane()) {
        inline else => |lane| evalCaseTyped(LaneType(lane), a, cs, reads, read_meanings, tile, keep),
    };
}

fn evalCaseTyped(
    comptime T: type,
    a: std.mem.Allocator,
    cs: bound_expr.BoundExpr.Case,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    const words = wordCount(tile.len);
    var stack_rem: [stack_mask_words]u64 = undefined;
    var stack_taken: [stack_mask_words]u64 = undefined;
    const remaining: []u64 = if (words <= stack_rem.len) stack_rem[0..words] else try a.alloc(u64, words);
    const taken: []u64 = if (words <= stack_taken.len) stack_taken[0..words] else try a.alloc(u64, words);
    initMask(remaining, keep, tile.len);

    var builder: ?TileBuilder(T) = null;
    var any_null_written = false;
    var any_prior_taken = false;

    for (0..cs.whens.len + 1) |w_idx| {
        if (!anySet(remaining)) break;
        const is_else = (w_idx == cs.whens.len);
        @memcpy(taken, remaining);
        if (!is_else) {
            try eval_tile.evalFilterMask(a, cs.whens[w_idx].cond, reads, read_meanings, tile, taken);
        }
        // Consume chosen rows BEFORE evaluating THEN (even if THEN yields NULL, rows never fall through).
        for (remaining, taken) |*r, t| r.* &= ~t;
        if (!anySet(taken)) continue;

        const branch = (if (is_else) cs.else_ else cs.whens[w_idx].then) orelse {
            any_null_written = true;
            any_prior_taken = true;
            continue;
        };

        // Single-branch short-circuit: this branch claimed every kept row.
        if (!any_prior_taken and !anySet(remaining)) {
            const bval = try evalBoundVal(a, branch.*, reads, read_meanings, tile, taken);
            if (bval == .null_const) return .null_const;
            if (bval != .column) {
                const conv = try convertScalar(valAsScalar(bval), branch.meaning(), cs.meaning);
                return wrapConstVal(T, unpackScalar(T, conv));
            }
            if (isIdentityConversion(branch.meaning(), cs.meaning)) return bval;
            const src = (try prepareSrc(T, a, bval, branch.meaning(), cs.meaning, taken, tile.len)) orelse
                return .null_const;
            var b = try TileBuilder(T).init(a, tile.len);
            const had_null = b.take(false, taken, src, tile.len);
            return .{ .column = .{ .valid = if (had_null) b.valid else &.{}, .data = wrapColData(T, b.out) } };
        }

        any_prior_taken = true;
        const bval = try evalBoundVal(a, branch.*, reads, read_meanings, tile, taken);
        const src = (try prepareSrc(T, a, bval, branch.meaning(), cs.meaning, taken, tile.len)) orelse {
            any_null_written = true;
            continue;
        };
        if (builder == null) builder = try TileBuilder(T).init(a, tile.len);
        if (builder.?.take(false, taken, src, tile.len)) any_null_written = true;
    }

    const done = builder orelse return .null_const;
    const valid: []const u64 = if (!any_null_written and !anySet(remaining)) &.{} else done.valid;
    return .{ .column = .{ .valid = valid, .data = wrapColData(T, done.out) } };
}

noinline fn evalCoalesce(
    a: std.mem.Allocator,
    co: bound_expr.BoundExpr.Coalesce,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    if (!eval_table.hasAnyKept(keep, tile.len)) return .null_const;
    return switch (co.meaning.lane()) {
        inline else => |lane| evalCoalesceTyped(LaneType(lane), a, co, reads, read_meanings, tile, keep),
    };
}

fn evalCoalesceTyped(
    comptime T: type,
    a: std.mem.Allocator,
    co: bound_expr.BoundExpr.Coalesce,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    const words = wordCount(tile.len);
    var stack_rem: [stack_mask_words]u64 = undefined;
    const remaining: []u64 = if (words <= stack_rem.len) stack_rem[0..words] else try a.alloc(u64, words);
    initMask(remaining, keep, tile.len);

    var builder: ?TileBuilder(T) = null;
    for (co.args) |arg| {
        if (!anySet(remaining)) break;
        const aval = try evalBoundVal(a, arg.*, reads, read_meanings, tile, remaining);
        if (aval == .null_const) continue;

        if (builder == null) {
            if (aval != .column) {
                const conv = try convertScalar(valAsScalar(aval), arg.meaning(), co.meaning);
                return wrapConstVal(T, unpackScalar(T, conv));
            }
            const col = aval.column;
            if (!hasAnyNullIn(remaining, col.valid)) {
                if (isIdentityConversion(arg.meaning(), co.meaning)) return aval;
                const src = (try prepareSrc(T, a, aval, arg.meaning(), co.meaning, remaining, tile.len)) orelse
                    continue;
                var b = try TileBuilder(T).init(a, tile.len);
                _ = b.take(true, remaining, src, tile.len);
                return .{ .column = .{ .valid = &.{}, .data = wrapColData(T, b.out) } };
            }
            if (keep.len == 0 and col.data != .dictionary and isIdentityConversion(arg.meaning(), co.meaning)) {
                builder = try TileBuilder(T).initFromPlainFirst(
                    a,
                    plainOf(T, col.data),
                    col.valid,
                    remaining,
                    tile.len,
                );
                continue;
            }
            const src = (try prepareSrc(T, a, aval, arg.meaning(), co.meaning, remaining, tile.len)) orelse continue;
            var b = try TileBuilder(T).init(a, tile.len);
            _ = b.take(true, remaining, src, tile.len);
            builder = b;
            continue;
        }

        const src = (try prepareSrc(T, a, aval, arg.meaning(), co.meaning, remaining, tile.len)) orelse continue;
        _ = builder.?.take(true, remaining, src, tile.len);
    }

    const done = builder orelse return .null_const;
    const valid: []const u64 = if (!anySet(remaining)) &.{} else done.valid;
    return .{ .column = .{ .valid = valid, .data = wrapColData(T, done.out) } };
}

noinline fn evalLeastGreatest(
    a: std.mem.Allocator,
    lg: bound_expr.BoundExpr.LeastGreatest,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    if (!eval_table.hasAnyKept(keep, tile.len)) return .null_const;
    const want: cmp.Op = if (lg.is_greatest) .gt else .lt;
    return switch (lg.meaning.lane()) {
        inline else => |lane| if (want == .gt)
            evalLeastGreatestTyped(LaneType(lane), .gt, a, lg, reads, read_meanings, tile, keep)
        else
            evalLeastGreatestTyped(LaneType(lane), .lt, a, lg, reads, read_meanings, tile, keep),
    };
}

fn evalLeastGreatestTyped(
    comptime T: type,
    comptime want: cmp.Op,
    a: std.mem.Allocator,
    lg: bound_expr.BoundExpr.LeastGreatest,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    const words = wordCount(tile.len);
    var stack_act: [stack_mask_words]u64 = undefined;
    const active: []u64 = if (words <= stack_act.len) stack_act[0..words] else try a.alloc(u64, words);
    initMask(active, keep, tile.len);

    const State = union(enum) {
        empty,
        first_const: T,
        first_src: struct { src: TypedSrc(T), raw: ?Val },
        accum: struct { out: []T, valid: []u64, all_valid: bool },
    };
    var state: State = .empty;

    for (lg.args) |arg| {
        // Every argument evaluates on ALL active rows (a faulting later arg still raises).
        const aval = try evalBoundVal(a, arg.*, reads, read_meanings, tile, active);
        if (aval == .null_const) continue;
        const src = (try prepareSrc(T, a, aval, arg.meaning(), lg.meaning, active, tile.len)) orelse continue;

        switch (state) {
            .empty => {
                if (src == .constant) {
                    state = .{ .first_const = src.constant.val };
                } else {
                    const raw: ?Val = if (aval == .column and isIdentityConversion(arg.meaning(), lg.meaning))
                        aval
                    else
                        null;
                    state = .{ .first_src = .{ .src = src, .raw = raw } };
                }
            },
            .first_const => |cur| {
                if (src == .constant) {
                    if (cmp.evalOp(want, T, src.constant.val, cur)) {
                        state = .{ .first_const = src.constant.val };
                    }
                } else {
                    const out = try a.alloc(T, tile.len);
                    const first: TypedSrc(T) = .{ .constant = .{ .val = cur } };
                    if (comptime canSimd(T)) {
                        if (src.validBits().len == 0) {
                            combineExtremeUnmasked(T, want, out, first, src, active, keep.len == 0, tile.len);
                            state = .{ .accum = .{ .out = out, .valid = &.{}, .all_valid = true } };
                            continue;
                        }
                    }
                    @memset(out, cur);
                    var all_valid = true;
                    foldExtreme(T, want, out, &.{}, &all_valid, src, active, tile.len);
                    state = .{ .accum = .{ .out = out, .valid = &.{}, .all_valid = true } };
                }
            },
            .first_src => |first| {
                if (comptime canSimd(T)) {
                    if (first.src.validBits().len == 0 and src.validBits().len == 0) {
                        const out = try a.alloc(T, tile.len);
                        combineExtremeUnmasked(T, want, out, first.src, src, active, keep.len == 0, tile.len);
                        state = .{ .accum = .{ .out = out, .valid = &.{}, .all_valid = true } };
                        continue;
                    }
                }
                const out = try a.alloc(T, tile.len);
                const valid = try a.alloc(u64, words);
                @memset(out, zeroVal(T));
                @memset(valid, 0);
                var b: TileBuilder(T) = .{ .out = out, .valid = valid };
                const had_null = b.take(false, active, first.src, tile.len);
                var all_valid = !had_null;
                foldExtreme(T, want, out, valid, &all_valid, src, active, tile.len);
                state = .{ .accum = .{ .out = out, .valid = valid, .all_valid = all_valid } };
            },
            .accum => |*acc| {
                foldExtreme(T, want, acc.out, acc.valid, &acc.all_valid, src, active, tile.len);
            },
        }
    }

    return switch (state) {
        .empty => .null_const,
        .first_const => |v| wrapConstVal(T, v),
        .first_src => |first| blk: {
            if (first.raw) |raw| break :blk raw;
            const out = try a.alloc(T, tile.len);
            const valid = try a.alloc(u64, words);
            @memset(out, zeroVal(T));
            @memset(valid, 0);
            var b: TileBuilder(T) = .{ .out = out, .valid = valid };
            const had_null = b.take(false, active, first.src, tile.len);
            break :blk .{ .column = .{ .valid = if (had_null) valid else &.{}, .data = wrapColData(T, out) } };
        },
        .accum => |acc| .{ .column = .{
            .valid = if (acc.all_valid or !hasAnyNullIn(active, acc.valid)) &.{} else acc.valid,
            .data = wrapColData(T, acc.out),
        } },
    };
}

/// Fused single-pass combine for two non-null SIMD-capable sources (zero intermediate copy).
fn combineExtremeUnmasked(
    comptime T: type,
    comptime want: cmp.Op,
    out: []T,
    first: TypedSrc(T),
    second: TypedSrc(T),
    active: []const u64,
    unmasked: bool,
    len: usize,
) void {
    switch (first) {
        inline else => |v1| switch (second) {
            inline else => |v2| {
                const V = @Vector(8, T);
                if (unmasked) {
                    var i: usize = 0;
                    while (i + 8 <= len) : (i += 8) {
                        const a_vec: V = v1.vec8(i, 0xff);
                        const b_vec: V = v2.vec8(i, 0xff);
                        const better = cmp.evalOp(want, T, b_vec, a_vec);
                        out[i..][0..8].* = @select(T, better, b_vec, a_vec);
                    }
                    while (i < len) : (i += 1) {
                        const av = v1.at(i);
                        const bv = v2.at(i);
                        out[i] = if (cmp.evalOp(want, T, bv, av)) bv else av;
                    }
                    return;
                }
                const full_words = len / 64;
                for (0..full_words) |w| {
                    const base = w * 64;
                    const word = active[w];
                    if (word == 0) {
                        @memset(out[base..][0..64], zeroVal(T));
                        continue;
                    }
                    var k: usize = 0;
                    var rem = word;
                    while (k < 64) : ({
                        k += 8;
                        rem >>= 8;
                    }) {
                        const byte: u8 = @truncate(rem);
                        if (byte == 0) {
                            out[base + k ..][0..8].* = @splat(zeroVal(T));
                            continue;
                        }
                        const a_vec: V = v1.vec8(base + k, byte);
                        const b_vec: V = v2.vec8(base + k, byte);
                        const better = cmp.evalOp(want, T, b_vec, a_vec);
                        out[base + k ..][0..8].* = @select(T, better, b_vec, a_vec);
                    }
                }
                if (full_words * 64 < len) {
                    const base = full_words * 64;
                    @memset(out[base..len], zeroVal(T));
                    var bits = active[full_words];
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const row = base + bi;
                        const av = v1.at(row);
                        const bv = v2.at(row);
                        out[row] = if (cmp.evalOp(want, T, bv, av)) bv else av;
                    }
                }
            },
        },
    }
}

fn foldExtreme(
    comptime T: type,
    comptime want: cmp.Op,
    out: []T,
    valid: []u64,
    all_valid: *bool,
    src: TypedSrc(T),
    active: []const u64,
    len: usize,
) void {
    switch (src) {
        inline else => |view| foldExtremeView(T, want, out, valid, all_valid, view, active, len),
    }
}

fn foldExtremeView(
    comptime T: type,
    comptime want: cmp.Op,
    out: []T,
    valid: []u64,
    all_valid: *bool,
    view: anytype,
    active: []const u64,
    len: usize,
) void {
    const src_valid = view.validBits();
    const full_words = len / 64;

    if (comptime canSimd(T)) {
        const V = @Vector(8, T);
        if (all_valid.* and src_valid.len == 0) {
            for (0..full_words) |w| {
                const base = w * 64;
                const word = active[w];
                if (word == 0) continue;
                var k: usize = 0;
                var rem = word;
                while (k < 64) : ({
                    k += 8;
                    rem >>= 8;
                }) {
                    const byte: u8 = @truncate(rem);
                    if (byte == 0) continue;
                    const cand: V = view.vec8(base + k, byte);
                    const cur: V = out[base + k ..][0..8].*;
                    const better = cmp.evalOp(want, T, cand, cur);
                    out[base + k ..][0..8].* = @select(T, better, cand, cur);
                }
            }
        } else {
            for (0..full_words) |w| {
                const base = w * 64;
                const cand_v = if (src_valid.len > 0) active[w] & src_valid[w] else active[w];
                if (cand_v == 0) continue;
                const prev_v = if (all_valid.*) ~@as(u64, 0) else valid[w];
                const first_time = cand_v & ~prev_v;
                const both_v = cand_v & prev_v;
                var k: usize = 0;
                var rem_c = cand_v;
                var rem_f = first_time;
                var rem_b = both_v;
                while (k < 64) : ({
                    k += 8;
                    rem_c >>= 8;
                    rem_f >>= 8;
                    rem_b >>= 8;
                }) {
                    const c_byte: u8 = @truncate(rem_c);
                    if (c_byte == 0) continue;
                    const take_always: @Vector(8, bool) = @bitCast(@as(u8, @truncate(rem_f)));
                    const need_cmp: @Vector(8, bool) = @bitCast(@as(u8, @truncate(rem_b)));
                    const cand: V = view.vec8(base + k, c_byte);
                    const cur: V = out[base + k ..][0..8].*;
                    const take = take_always | (need_cmp & cmp.evalOp(want, T, cand, cur));
                    out[base + k ..][0..8].* = @select(T, take, cand, cur);
                }
                if (!all_valid.*) valid[w] = prev_v | cand_v;
            }
        }
    } else {
        for (0..full_words) |w| {
            const base = w * 64;
            const cand_v = if (src_valid.len > 0) active[w] & src_valid[w] else active[w];
            if (cand_v == 0) continue;
            if (all_valid.* and cand_v == ~@as(u64, 0)) {
                for (0..64) |i| {
                    const cand = view.at(base + i);
                    if (cmp.evalOp(want, T, cand, out[base + i])) out[base + i] = cand;
                }
            } else {
                const prev_v = if (all_valid.*) ~@as(u64, 0) else valid[w];
                var bits = cand_v;
                while (bits != 0) : (bits &= bits - 1) {
                    const bi: u6 = @intCast(@ctz(bits));
                    const row = base + bi;
                    const cand = view.at(row);
                    const bit = @as(u64, 1) << bi;
                    if ((prev_v & bit) == 0 or cmp.evalOp(want, T, cand, out[row])) {
                        out[row] = cand;
                    }
                }
                if (!all_valid.*) valid[w] = prev_v | cand_v;
            }
        }
    }

    if (full_words * 64 < len) {
        const base = full_words * 64;
        const cand_v = if (src_valid.len > 0) active[full_words] & src_valid[full_words] else active[full_words];
        if (cand_v != 0) {
            const prev_v = if (all_valid.*) ~@as(u64, 0) else valid[full_words];
            var bits = cand_v;
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const cand = view.at(row);
                const bit = @as(u64, 1) << bi;
                if ((prev_v & bit) == 0 or cmp.evalOp(want, T, cand, out[row])) {
                    out[row] = cand;
                }
            }
            if (!all_valid.*) valid[full_words] = prev_v | cand_v;
        }
    }

    if (src_valid.len == 0) all_valid.* = true;
}

fn valAsScalar(v: Val) ScalarRow {
    return switch (v) {
        .null_const => .null_,
        .bool_const => |x| .{ .boolean = x },
        .int_const => |x| .{ .int = x },
        .wide_const => |x| .{ .wide = x },
        .double_const => |x| .{ .double = x },
        .bytes_const => |x| .{ .bytes = x },
        .column => unreachable,
    };
}

fn readColScalar(col: c.Column, row: usize) ScalarRow {
    if (col.valid.len > 0 and !c.isSet(col.valid, row)) return .null_;
    return switch (col.data) {
        .boolean => |vs| .{ .boolean = vs[row] },
        .int => |vs| .{ .int = vs[row] },
        .wide => |vs| .{ .wide = vs[row] },
        .double => |vs| .{ .double = vs[row] },
        .bytes => |vs| .{ .bytes = vs[row] },
        .dictionary => |d| switch (d.values) {
            .boolean => |vs| .{ .boolean = vs[d.codes[row]] },
            .int => |vs| .{ .int = vs[d.codes[row]] },
            .wide => |vs| .{ .wide = vs[d.codes[row]] },
            .double => |vs| .{ .double = vs[d.codes[row]] },
            .bytes => |vs| .{ .bytes = vs[d.codes[row]] },
        },
        .omitted => unreachable,
    };
}

fn readValScalar(v: Val, row: usize) ScalarRow {
    return if (v == .column) readColScalar(v.column, row) else valAsScalar(v);
}

fn convertScalar(src: ScalarRow, src_m: c.Meaning, dst_m: c.Meaning) anyerror!ScalarRow {
    if (src == .null_) return .null_;
    if (dst_m == .boolean) return switch (src) {
        .boolean => |b| .{ .boolean = b },
        else => error.TypeMismatch,
    };
    if (dst_m.lane() == .bytes) return switch (src) {
        .bytes => |b| .{ .bytes = b },
        else => error.TypeMismatch,
    };
    if (dst_m == .float) {
        const f: f64 = switch (src) {
            .double => |v| v,
            .boolean => |b| if (b) 1.0 else 0.0,
            .int => |v| if (src_m == .decimal) ast.decimalToDouble(v, @intCast(src_m.decimal.scale)) else @floatFromInt(v),
            .wide => |v| if (src_m == .decimal) ast.decimalToDouble(v, @intCast(src_m.decimal.scale)) else @floatFromInt(v),
            else => return error.TypeMismatch,
        };
        return if (dst_m.float == .f32) .{ .double = @as(f32, @floatCast(f)) } else .{ .double = f };
    }
    if (dst_m == .decimal) {
        const dd = dst_m.decimal;
        const src_scale: i8 = if (src_m == .decimal) src_m.decimal.scale else 0;
        if (dd.scale < src_scale) return error.UnsupportedType;
        const raw: i128 = switch (src) {
            .int => |v| v,
            .wide => |v| v,
            .boolean => |b| @intFromBool(b),
            else => return error.TypeMismatch,
        };
        const factor = ast.pow10(@intCast(dd.scale - src_scale));
        const scaled = std.math.mul(i128, raw, factor) catch return error.DecimalOverflow;
        const bound = ast.pow10(dd.precision);
        if (scaled >= bound or scaled <= -bound) return error.DecimalOverflow;
        return if (dst_m.lane() == .int) .{ .int = @intCast(scaled) } else .{ .wide = scaled };
    }
    if (dst_m.lane() == .wide) {
        return switch (src) {
            .wide => |v| .{ .wide = v },
            .int => |v| .{ .wide = v },
            .boolean => |b| .{ .wide = @intFromBool(b) },
            else => error.TypeMismatch,
        };
    }
    return switch (src) {
        .int => |v| .{ .int = v },
        .boolean => |b| .{ .int = @intFromBool(b) },
        else => error.TypeMismatch,
    };
}

fn orderScalarRow(lane: c.Lane, a: ScalarRow, b: ScalarRow) std.math.Order {
    return switch (lane) {
        .boolean => cmp.orderScalar(bool, a.boolean, b.boolean),
        .int => cmp.orderScalar(i64, a.int, b.int),
        .wide => cmp.orderScalar(i128, a.wide, b.wide),
        .double => cmp.orderScalar(f64, a.double, b.double),
        .bytes => cmp.orderScalar(c.Text, a.bytes, b.bytes),
    };
}

const TextSrc = union(enum) {
    constant: c.Text,
    plain: struct { vals: []const c.Text, valid: []const u64 },
    dict: struct { dvals: []const c.Text, codes: []const u32, valid: []const u64 },
};

noinline fn evalConcatWs(
    a: std.mem.Allocator,
    cw: bound_expr.BoundExpr.ConcatWs,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    if (!eval_table.hasAnyKept(keep, tile.len)) return .{ .bytes_const = "" };
    const words = wordCount(tile.len);
    var stack_srcs: [16]TextSrc = undefined;
    const srcs: []TextSrc = if (cw.args.len <= stack_srcs.len)
        stack_srcs[0..cw.args.len]
    else
        try a.alloc(TextSrc, cw.args.len);
    var n_live: usize = 0;
    var n_cols: usize = 0;
    var only_col_slot: usize = 0;
    var only_col_val: Val = .null_const;

    // Strict evaluation: every argument runs on `keep` so a faulting later arg still raises.
    for (cw.args) |arg| {
        const v = try evalBoundVal(a, arg.*, reads, read_meanings, tile, keep);
        switch (v) {
            .null_const => continue,
            .bytes_const => |t| {
                srcs[n_live] = .{ .constant = t };
                n_live += 1;
            },
            .column => |col| {
                only_col_slot = n_live;
                only_col_val = v;
                n_cols += 1;
                srcs[n_live] = switch (col.data) {
                    .bytes => |sl| .{ .plain = .{ .vals = sl[0..tile.len], .valid = col.valid } },
                    .dictionary => |d| .{ .dict = .{
                        .dvals = d.values.bytes,
                        .codes = d.codes[0..tile.len],
                        .valid = col.valid,
                    } },
                    .omitted => return error.ColumnNotRead,
                    else => return error.TypeMismatch,
                };
                n_live += 1;
            },
            else => return error.TypeMismatch,
        }
    }
    const live = srcs[0..n_live];
    if (n_live == 0) return .{ .bytes_const = "" };

    const sep = cw.sep;
    if (n_cols == 0) {
        var total: usize = 0;
        for (live, 0..) |src, i| {
            if (i > 0) total += sep.len;
            total += src.constant.len;
        }
        const buf: []u8 = if (total > 0) try a.alloc(u8, total) else &.{};
        var pos: usize = 0;
        for (live, 0..) |src, i| {
            if (i > 0 and sep.len > 0) {
                @memcpy(buf[pos..][0..sep.len], sep);
                pos += sep.len;
            }
            const t = src.constant;
            if (t.len > 0) {
                @memcpy(buf[pos..][0..t.len], t);
                pos += t.len;
            }
        }
        return .{ .bytes_const = buf };
    }

    if (n_live == 1 and only_col_val.column.valid.len == 0) return only_col_val;

    var stack_act: [stack_mask_words]u64 = undefined;
    const active: ?[]u64 = if (keep.len > 0) blk: {
        const m = if (words <= stack_act.len) stack_act[0..words] else try a.alloc(u64, words);
        initMask(m, keep, tile.len);
        break :blk m;
    } else null;

    // Single non-null dictionary column + constants: join each used dictionary entry once into one buffer.
    if (n_cols == 1 and live[only_col_slot] == .dict and live[only_col_slot].dict.valid.len == 0) {
        const d = live[only_col_slot].dict;
        const kept_rows = eval_table.countActive(active, tile.len);
        if (d.dvals.len > 0 and d.dvals.len <= kept_rows) {
            var stack_seen: [stack_dict_max]bool = undefined;
            const seen: []bool = if (d.dvals.len <= stack_seen.len)
                stack_seen[0..d.dvals.len]
            else
                try a.alloc(bool, d.dvals.len);
            eval_table.markUsed(d.codes, active, seen);
            var total: usize = 0;
            var const_len: usize = 0;
            for (live, 0..) |src, i| {
                if (i == only_col_slot) continue;
                const_len += src.constant.len;
            }
            const sep_total = (live.len - 1) * sep.len;
            for (d.dvals, seen) |dv, is_used| {
                if (!is_used) continue;
                total += dv.len + const_len + sep_total;
            }
            const buf: []u8 = if (total > 0) try a.alloc(u8, total) else &.{};
            const out_d = try a.alloc(c.Text, d.dvals.len);
            @memset(out_d, "");
            var pos: usize = 0;
            for (d.dvals, out_d, seen) |dv, *dst, is_used| {
                if (!is_used) continue;
                const start = pos;
                for (live, 0..) |src, i| {
                    if (i > 0 and sep.len > 0) {
                        @memcpy(buf[pos..][0..sep.len], sep);
                        pos += sep.len;
                    }
                    const txt = if (i == only_col_slot) dv else src.constant;
                    if (txt.len > 0) {
                        @memcpy(buf[pos..][0..txt.len], txt);
                        pos += txt.len;
                    }
                }
                dst.* = buf[start..pos];
            }
            return .{ .column = .{
                .valid = &.{},
                .data = .{ .dictionary = .{ .values = .{ .bytes = out_d }, .codes = d.codes } },
            } };
        }
    }

    const out = try a.alloc(c.Text, tile.len);
    @memset(out, "");

    const ChunkPart = union(enum) {
        constant: c.Text,
        slice: []const c.Text,
    };
    var stack_parts: [16]ChunkPart = undefined;
    const parts: []ChunkPart = if (live.len <= stack_parts.len)
        stack_parts[0..live.len]
    else
        try a.alloc(ChunkPart, live.len);
    var stack_bufs: [16][]c.Text = undefined;
    const scratch_bufs: [][]c.Text = if (live.len <= stack_bufs.len)
        stack_bufs[0..live.len]
    else
        try a.alloc([]c.Text, live.len);
    var stack_vwords: [16]u64 = undefined;
    const vwords: []u64 = if (live.len <= stack_vwords.len)
        stack_vwords[0..live.len]
    else
        try a.alloc(u64, live.len);
    const chunk_cap: usize = @min(concat_chunk_rows, tile.len);
    var const_len_sum: usize = 0;
    var all_non_null = true;
    for (live, scratch_bufs, parts) |src, *sbuf, *part| {
        switch (src) {
            .constant => |t| {
                sbuf.* = &.{};
                part.* = .{ .constant = t };
                const_len_sum += t.len;
            },
            .plain => |p| {
                if (p.valid.len > 0) all_non_null = false;
                if (sep.len == 0 and p.valid.len > 0) {
                    sbuf.* = try a.alloc(c.Text, chunk_cap);
                    part.* = .{ .slice = sbuf.* };
                } else {
                    sbuf.* = &.{};
                    part.* = .{ .slice = p.vals[0..chunk_cap] };
                }
            },
            .dict => |d| {
                if (d.valid.len > 0) all_non_null = false;
                sbuf.* = try a.alloc(c.Text, chunk_cap);
                part.* = .{ .slice = sbuf.* };
            },
        }
    }
    if (sep.len > 0 and all_non_null) const_len_sum += (live.len - 1) * sep.len;

    var start: usize = 0;
    while (start < tile.len) {
        const n: usize = @min(concat_chunk_rows, tile.len - start);
        const w0 = start / 64;
        const nw = wordCount(n);
        const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + nw] else null;
        if (sub_active) |m| if (!anySet(m)) {
            start += n;
            continue;
        };

        for (live, scratch_bufs, parts) |src, sbuf, *part| {
            switch (src) {
                .constant => {},
                .plain => |p| {
                    if (sep.len == 0 and p.valid.len > 0) {
                        const dst = sbuf[0..n];
                        @memcpy(dst, p.vals[start..][0..n]);
                        for (0..nw) |w| {
                            const base = w * 64;
                            const rem: usize = @min(64, n - base);
                            const vword = p.valid[w0 + w];
                            var miss = fullMask(rem) & ~vword;
                            if (sub_active) |m| miss &= m[w];
                            while (miss != 0) : (miss &= miss - 1) {
                                dst[base + @ctz(miss)] = "";
                            }
                        }
                        part.* = .{ .slice = dst };
                    } else {
                        part.* = .{ .slice = p.vals[start..][0..n] };
                    }
                },
                .dict => |d| {
                    const dst = sbuf[0..n];
                    const codes = d.codes[start..][0..n];
                    if (d.dvals.len == 0) {
                        @memset(dst, "");
                    } else if (sub_active == null and d.valid.len == 0) {
                        for (codes, dst) |cd, *o| o.* = d.dvals[cd];
                    } else {
                        @memset(dst, "");
                        for (0..nw) |w| {
                            const base = w * 64;
                            const rem: usize = @min(64, n - base);
                            var bits = fullMask(rem);
                            if (sub_active) |m| bits &= m[w];
                            if (d.valid.len > 0) bits &= d.valid[w0 + w];
                            while (bits != 0) : (bits &= bits - 1) {
                                const bi: u6 = @intCast(@ctz(bits));
                                dst[base + bi] = d.dvals[codes[base + bi]];
                            }
                        }
                    }
                    part.* = .{ .slice = dst };
                },
            }
        }

        const out_chunk = out[start..][0..n];
        if (sep.len == 0 or all_non_null) {
            var chunk_bytes: usize = 0;
            if (sub_active) |m| {
                for (0..nw) |w| {
                    const base = w * 64;
                    const rem: usize = @min(64, n - base);
                    var bits = m[w] & fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const i = base + @ctz(bits);
                        var row_len = const_len_sum;
                        for (parts) |part| switch (part) {
                            .constant => {},
                            .slice => |sl| row_len += sl[i].len,
                        };
                        chunk_bytes += row_len;
                    }
                }
                const buf: []u8 = if (chunk_bytes > 0) try a.alloc(u8, chunk_bytes) else &.{};
                var pos: usize = 0;
                for (0..nw) |w| {
                    const base = w * 64;
                    const rem: usize = @min(64, n - base);
                    var bits = m[w] & fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const i = base + @ctz(bits);
                        const row_start = pos;
                        for (parts, 0..) |part, pi| {
                            if (sep.len > 0 and pi > 0) {
                                @memcpy(buf[pos..][0..sep.len], sep);
                                pos += sep.len;
                            }
                            const txt = switch (part) {
                                .constant => |t| t,
                                .slice => |sl| sl[i],
                            };
                            if (txt.len > 0) {
                                @memcpy(buf[pos..][0..txt.len], txt);
                                pos += txt.len;
                            }
                        }
                        out_chunk[i] = buf[row_start..pos];
                    }
                }
            } else {
                chunk_bytes = const_len_sum * n;
                for (parts) |part| switch (part) {
                    .constant => {},
                    .slice => |sl| {
                        for (sl) |txt| chunk_bytes += txt.len;
                    },
                };
                const buf: []u8 = if (chunk_bytes > 0) try a.alloc(u8, chunk_bytes) else &.{};
                var pos: usize = 0;
                for (out_chunk, 0..) |*dst, i| {
                    const row_start = pos;
                    for (parts, 0..) |part, pi| {
                        if (sep.len > 0 and pi > 0) {
                            @memcpy(buf[pos..][0..sep.len], sep);
                            pos += sep.len;
                        }
                        const txt = switch (part) {
                            .constant => |t| t,
                            .slice => |sl| sl[i],
                        };
                        if (txt.len > 0) {
                            @memcpy(buf[pos..][0..txt.len], txt);
                            pos += txt.len;
                        }
                    }
                    dst.* = buf[row_start..pos];
                }
            }
        } else {
            var chunk_buf: std.ArrayList(u8) = .empty;
            try chunk_buf.ensureTotalCapacity(a, n * 32);
            var ranges: [concat_chunk_rows][2]usize = undefined;
            for (0..nw) |w| {
                const base = w * 64;
                const rem: usize = @min(64, n - base);
                for (live, vwords) |src, *vw| {
                    vw.* = switch (src) {
                        .constant => ~@as(u64, 0),
                        .plain => |p| if (p.valid.len > 0) p.valid[w0 + w] else ~@as(u64, 0),
                        .dict => |d| if (d.valid.len > 0) d.valid[w0 + w] else ~@as(u64, 0),
                    };
                }
                if (sub_active) |m| {
                    var bits = m[w] & fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const i = base + bi;
                        const bit = @as(u64, 1) << bi;
                        const row_start = chunk_buf.items.len;
                        var first = true;
                        for (parts, vwords) |part, vw| {
                            if ((vw & bit) == 0) continue;
                            if (!first) try chunk_buf.appendSlice(a, sep);
                            const txt = switch (part) {
                                .constant => |t| t,
                                .slice => |sl| sl[i],
                            };
                            if (txt.len > 0) try chunk_buf.appendSlice(a, txt);
                            first = false;
                        }
                        ranges[i] = .{ row_start, chunk_buf.items.len };
                    }
                } else {
                    for (0..rem) |bi| {
                        const i = base + bi;
                        const bit = @as(u64, 1) << @intCast(bi);
                        const row_start = chunk_buf.items.len;
                        var first = true;
                        for (parts, vwords) |part, vw| {
                            if ((vw & bit) == 0) continue;
                            if (!first) try chunk_buf.appendSlice(a, sep);
                            const txt = switch (part) {
                                .constant => |t| t,
                                .slice => |sl| sl[i],
                            };
                            if (txt.len > 0) try chunk_buf.appendSlice(a, txt);
                            first = false;
                        }
                        ranges[i] = .{ row_start, chunk_buf.items.len };
                    }
                }
            }
            if (sub_active) |m| {
                for (0..nw) |w| {
                    const base = w * 64;
                    const rem: usize = @min(64, n - base);
                    var bits = m[w] & fullMask(rem);
                    while (bits != 0) : (bits &= bits - 1) {
                        const i = base + @ctz(bits);
                        out_chunk[i] = chunk_buf.items[ranges[i][0]..ranges[i][1]];
                    }
                }
            } else {
                for (out_chunk, ranges[0..n]) |*dst, r| {
                    dst.* = chunk_buf.items[r[0]..r[1]];
                }
            }
        }
        start += n;
    }

    return .{ .column = .{ .valid = &.{}, .data = .{ .bytes = out } } };
}

fn emptyColumn(lane: c.Lane) c.Column {
    return switch (lane) {
        .boolean => .{ .data = .{ .boolean = &.{} } },
        .int => .{ .data = .{ .int = &.{} } },
        .wide => .{ .data = .{ .wide = &.{} } },
        .double => .{ .data = .{ .double = &.{} } },
        .bytes => .{ .data = .{ .bytes = &.{} } },
    };
}

pub fn materializeVal(a: std.mem.Allocator, val: Val, lane: c.Lane, len: usize) !c.Column {
    switch (val) {
        .column => |col| return col,
        .null_const => {
            const valid = try a.alloc(u64, wordCount(len));
            @memset(valid, 0);
            return switch (lane) {
                .boolean => blk: {
                    const out = try a.alloc(bool, len);
                    @memset(out, false);
                    break :blk .{ .valid = valid, .data = .{ .boolean = out } };
                },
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
                .bytes => blk: {
                    const out = try a.alloc(c.Text, len);
                    @memset(out, "");
                    break :blk .{ .valid = valid, .data = .{ .bytes = out } };
                },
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

fn plainToDouble(a: std.mem.Allocator, p: c.Plain, is_dec: bool, scale: u8) anyerror![]const f64 {
    switch (p) {
        .double => |vs| return vs,
        .boolean => |vs| {
            const out = try a.alloc(f64, vs.len);
            for (vs, out) |v, *o| o.* = if (v) 1.0 else 0.0;
            return out;
        },
        .int => |vs| {
            const out = try a.alloc(f64, vs.len);
            if (is_dec) {
                for (vs, out) |v, *o| o.* = ast.decimalToDouble(v, scale);
            } else {
                for (vs, out) |v, *o| o.* = @floatFromInt(v);
            }
            return out;
        },
        .wide => |vs| {
            const out = try a.alloc(f64, vs.len);
            if (is_dec) {
                for (vs, out) |v, *o| o.* = ast.decimalToDouble(v, scale);
            } else {
                for (vs, out) |v, *o| o.* = @floatFromInt(v);
            }
            return out;
        },
        else => return error.UnsupportedType,
    }
}

fn colToDouble(a: std.mem.Allocator, col: c.Column, meaning: c.Meaning, len: usize, active: []const u64) ![]const f64 {
    const is_dec = meaning == .decimal;
    const scale: u8 = if (is_dec) @intCast(meaning.decimal.scale) else 0;
    switch (col.data) {
        .double => |vs| return vs[0..len],
        .boolean => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs[0..len], out) |v, *o| o.* = if (v) 1.0 else 0.0;
            } else {
                for (vs[0..len], out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) (if (v) 1.0 else 0.0) else 0;
            }
            return out;
        },
        .int => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs[0..len], out) |v, *o| o.* = if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v);
            } else {
                for (vs[0..len], out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) (if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v)) else 0;
            }
            return out;
        },
        .wide => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs[0..len], out) |v, *o| o.* = if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v);
            } else {
                for (vs[0..len], out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) (if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v)) else 0;
            }
            return out;
        },
        .dictionary => |d| {
            const out = try a.alloc(f64, len);
            const dvals = try plainToDouble(a, d.values, is_dec, scale);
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

fn valAsDoubleConst(v: Val, m: c.Meaning) ?f64 {
    const is_dec = m == .decimal;
    const scale: u8 = if (is_dec) @intCast(m.decimal.scale) else 0;
    return switch (v) {
        .double_const => |x| x,
        .bool_const => |b| if (b) 1.0 else 0.0,
        .int_const => |x| if (is_dec) ast.decimalToDouble(x, scale) else @floatFromInt(x),
        .wide_const => |x| if (is_dec) ast.decimalToDouble(x, scale) else @floatFromInt(x),
        else => null,
    };
}

// ============================================================
// Tile-native `BoundFilter` expression leaves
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

/// Drop the rows where either side is NULL. False if none can be left.
fn keepBothValid(lv: Val, rv: Val, mask: []u64) bool {
    if (lv == .null_const or rv == .null_const) {
        @memset(mask, 0);
        return false;
    }
    for ([_]Val{ lv, rv }) |side| {
        const valid = if (side == .column) side.column.valid else &.{};
        if (valid.len > 0) for (mask, valid[0..mask.len]) |*m, v| {
            m.* &= v;
        };
    }
    return true;
}

/// Times of two units are compared in the finer one. A file can hold any number as a time, also one too far from a day
/// to be told in that unit (`err`). Then both are taken as they were: as decimals of a second they all have room.
fn evalFarTimes(
    err: anyerror,
    a: std.mem.Allocator,
    x: bound_expr.BoundFilter.ExprCompare,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    const l_told, const r_told = .{ widenedFrom(x.left), widenedFrom(x.right) };
    if (err != error.IntegerOverflowMul or (l_told == null and r_told == null)) return err;
    const lv = try evalBoundVal(a, (l_told orelse x.left).*, reads, read_meanings, tile, mask);
    const rv = try evalBoundVal(a, (r_told orelse x.right).*, reads, read_meanings, tile, mask);
    if (!keepBothValid(lv, rv, mask)) return;
    // A side that wasn't widened, perhaps a plain number, is in the unit that the other one was widened to.
    const finer = (if (l_told != null) x.left else x.right).meaning();
    const l_scale = secondDigits(if (l_told) |e| e.meaning() else finer);
    const r_scale = secondDigits(if (r_told) |e| e.meaning() else finer);
    cmpScaledDecVals(x.op, lv, l_scale, rv, r_scale, tile.len, mask);
}

fn widenedFrom(e: *const bound_expr.BoundExpr) ?*const bound_expr.BoundExpr {
    return if (e.* == .call and eval_table.isWidenTime(e.call.bound)) e.call.args[0] else null;
}

fn secondDigits(time: c.Meaning) u8 {
    return switch (time.time.unit) {
        .millis => 3,
        .micros => 6,
        .nanos => 9,
    };
}

/// Evaluate `x` (`left op right`) directly on `tile`, clearing non-matching bits in `mask`.
/// Only rows active in `mask` are evaluated, so dropped rows never fault.
pub fn evalExprCompare(
    a: std.mem.Allocator,
    x: bound_expr.BoundFilter.ExprCompare,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (!eval_table.hasAnyKept(mask, tile.len)) return;
    const lv = evalBoundVal(a, x.left.*, reads, read_meanings, tile, mask) catch |err|
        return evalFarTimes(err, a, x, reads, read_meanings, tile, mask);
    const rv = evalBoundVal(a, x.right.*, reads, read_meanings, tile, mask) catch |err|
        return evalFarTimes(err, a, x, reads, read_meanings, tile, mask);
    if (!keepBothValid(lv, rv, mask)) return;

    const lm = x.left.meaning();
    const rm = x.right.meaning();
    if (lm.lane() == .bytes or rm.lane() == .bytes) {
        cmpBytesVals(x.op, lv, rv, tile.len, mask);
        return;
    }
    if (lm == .boolean and rm == .boolean) {
        cmpBoolVals(x.op, lv, rv, tile.len, mask);
        return;
    }
    if (lm == .float or rm == .float) {
        if (x.float32) {
            try cmpFloat32Vals(x.op, lv, lm, rv, rm, tile.len, mask);
        } else {
            try cmpDoubleVals(a, x.op, lv, lm, rv, rm, tile.len, mask);
        }
        return;
    }
    if (lm == .decimal or rm == .decimal) {
        const l_scale: u8 = if (lm == .decimal) @intCast(lm.decimal.scale) else 0;
        const r_scale: u8 = if (rm == .decimal) @intCast(rm.decimal.scale) else 0;
        if (l_scale == r_scale) {
            if (valIsWide(lv) or valIsWide(rv)) {
                cmpWideVals(x.op, lv, rv, tile.len, mask);
            } else {
                cmpIntVals(x.op, lv, rv, tile.len, mask);
            }
        } else {
            cmpScaledDecVals(x.op, lv, l_scale, rv, r_scale, tile.len, mask);
        }
        return;
    }
    if (lm.lane() == .wide or rm.lane() == .wide or valIsWide(lv) or valIsWide(rv)) {
        cmpWideVals(x.op, lv, rv, tile.len, mask);
        return;
    }
    cmpIntVals(x.op, lv, rv, tile.len, mask);
}

/// Evaluate `(expr) IS [NOT] NULL` directly on `tile` into `mask`.
pub fn evalExprNullCheck(
    a: std.mem.Allocator,
    m: bound_expr.BoundFilter.ExprNullCheck,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (!eval_table.hasAnyKept(mask, tile.len)) return;
    const val = try evalBoundVal(a, m.expr.*, reads, read_meanings, tile, mask);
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

/// Evaluate `(expr) LIKE/ILIKE pattern` directly on `tile` into `mask`.
pub fn evalExprLike(
    a: std.mem.Allocator,
    m: bound_expr.BoundFilter.ExprLike,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (!eval_table.hasAnyKept(mask, tile.len)) return;
    const val = try evalBoundVal(a, m.expr.*, reads, read_meanings, tile, mask);
    if (val == .null_const) {
        @memset(mask, 0);
        return;
    }
    const spec: filter_ast.ExprLike = .{
        .expr = undefined,
        .kind = m.kind,
        .operand = m.operand,
        .negate = m.negate,
        .fold = m.fold,
    };
    for (0..wordCount(tile.len)) |w| {
        var bits = mask[w];
        if (bits == 0) continue;
        const base = w * 64;
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const sv = readValScalar(val, base + bi);
            if (sv == .null_) continue;
            const bytes = switch (sv) {
                .bytes => |b| b,
                else => return error.TypeMismatch,
            };
            const hit = filter_ast.exprLikeMatches(spec, bytes);
            out |= @as(u64, @intFromBool(hit != m.negate)) << bi;
        }
        mask[w] = out;
    }
}

/// Evaluate `(expr) [NOT] IN (literals)` directly on `tile` into `mask`.
pub fn evalExprIn(
    a: std.mem.Allocator,
    e: *const bound_expr.BoundFilter.ExprIn,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (!eval_table.hasAnyKept(mask, tile.len)) return;
    const val = try evalBoundVal(a, e.expr.*, reads, read_meanings, tile, mask);
    if (e.null_member and e.negated) {
        @memset(mask, 0);
        return;
    }
    if (val == .null_const) {
        @memset(mask, 0);
        return;
    }
    const em = e.expr.meaning();
    const is_dec = em == .decimal;
    const expr_dec_scale: u8 = if (is_dec) @intCast(em.decimal.scale) else 0;
    for (0..wordCount(tile.len)) |w| {
        var bits = mask[w];
        if (bits == 0) continue;
        const base = w * 64;
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const sv = readValScalar(val, base + bi);
            if (sv == .null_) continue;
            const hit: bool = switch (e.probe) {
                .empty => false,
                .i64 => |*set| switch (sv) {
                    .int => |iv| set.contains(iv),
                    .boolean => |bv| set.contains(@intFromBool(bv)),
                    else => return error.TypeMismatch,
                },
                .u64 => |*set| switch (sv) {
                    .wide => |wv| if (std.math.cast(u64, wv)) |u| set.contains(u) else false,
                    .int => |iv| if (std.math.cast(u64, iv)) |u| set.contains(u) else false,
                    .boolean => |bv| set.contains(@intFromBool(bv)),
                    else => return error.TypeMismatch,
                },
                .f32 => |*set| set.contains(@floatCast(try scalarAsDouble(sv, is_dec, expr_dec_scale))),
                .f64 => |*set| set.contains(try scalarAsDouble(sv, is_dec, expr_dec_scale)),
                .dec => |*set| set.contains(switch (sv) {
                    .wide => |wv| wv,
                    .int => |iv| iv,
                    .boolean => |bv| @intFromBool(bv),
                    else => return error.TypeMismatch,
                }),
                .string => |*set| switch (sv) {
                    .bytes => |b| set.contains(b),
                    else => return error.TypeMismatch,
                },
            };
            out |= @as(u64, @intFromBool(hit != e.negated)) << bi;
        }
        mask[w] = out;
    }
}

fn scalarAsDouble(sv: ScalarRow, is_dec: bool, scale: u8) anyerror!f64 {
    return switch (sv) {
        .double => |v| v,
        .boolean => |b| if (b) 1.0 else 0.0,
        .int => |v| if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v),
        .wide => |v| if (is_dec) ast.decimalToDouble(v, scale) else @floatFromInt(v),
        else => error.TypeMismatch,
    };
}

fn cmpFloat32Vals(op: filter_ast.Operator, lv: Val, lm: c.Meaning, rv: Val, rm: c.Meaning, len: usize, mask: []u64) anyerror!void {
    const l_dec = lm == .decimal;
    const l_sc: u8 = if (l_dec) @intCast(lm.decimal.scale) else 0;
    const r_dec = rm == .decimal;
    const r_sc: u8 = if (r_dec) @intCast(rm.decimal.scale) else 0;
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
                    const a32: f32 = @floatCast(try scalarAsDouble(readValScalar(lv, row), l_dec, l_sc));
                    const b32: f32 = @floatCast(try scalarAsDouble(readValScalar(rv, row), r_dec, r_sc));
                    out |= @as(u64, @intFromBool(cmp.evalOp(comptime cop.toCmp(), f32, a32, b32))) << bi;
                }
                mask[w] = out;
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
        .bool_const => |b| @intFromBool(b),
        .column => |col| switch (col.data) {
            .int => |vs| vs[row],
            .boolean => |vs| @intFromBool(vs[row]),
            .dictionary => |d| switch (d.values) {
                .int => |vs| vs[d.codes[row]],
                .boolean => |vs| @intFromBool(vs[d.codes[row]]),
                else => unreachable,
            },
            else => unreachable,
        },
        else => unreachable,
    };
}

fn readWideValAt(v: Val, row: usize) i128 {
    return switch (v) {
        .wide_const => |x| x,
        .int_const => |x| x,
        .bool_const => |b| @intFromBool(b),
        .column => |col| switch (col.data) {
            .wide => |vs| vs[row],
            .int => |vs| vs[row],
            .boolean => |vs| @intFromBool(vs[row]),
            .dictionary => |d| switch (d.values) {
                .wide => |vs| vs[d.codes[row]],
                .int => |vs| vs[d.codes[row]],
                .boolean => |vs| @intFromBool(vs[d.codes[row]]),
                else => unreachable,
            },
            else => unreachable,
        },
        else => unreachable,
    };
}

fn readBoolValAt(v: Val, row: usize) bool {
    return switch (v) {
        .bool_const => |x| x,
        .int_const => |x| x != 0,
        .column => |col| switch (col.data) {
            .boolean => |vs| vs[row],
            .int => |vs| vs[row] != 0,
            .dictionary => |d| switch (d.values) {
                .boolean => |vs| vs[d.codes[row]],
                .int => |vs| vs[d.codes[row]] != 0,
                else => unreachable,
            },
            else => unreachable,
        },
        else => unreachable,
    };
}

fn readBytesValAt(v: Val, row: usize) c.Text {
    return switch (v) {
        .bytes_const => |x| x,
        .column => |col| switch (col.data) {
            .bytes => |vs| vs[row],
            .dictionary => |d| d.values.bytes[d.codes[row]],
            else => unreachable,
        },
        else => unreachable,
    };
}

fn cmpDoubleVals(a: std.mem.Allocator, op: filter_ast.Operator, lv: Val, lm: c.Meaning, rv: Val, rm: c.Meaning, len: usize, mask: []u64) anyerror!void {
    const l_const = valAsDoubleConst(lv, lm);
    const r_const = valAsDoubleConst(rv, rm);
    switch (op) {
        inline else => |cop| {
            if (l_const != null and r_const != null) {
                if (!eval_tile.cmpOp(cop, f64, l_const.?, r_const.?)) @memset(mask, 0);
            } else if (r_const) |rc| {
                const ls = try colToDouble(a, lv.column, lm, len, mask);
                cmpVecLoop(cop, f64, SliceSrc(f64){ .vals = ls }, ConstSrc(f64){ .val = rc }, len, mask);
            } else if (l_const) |lc| {
                const rs = try colToDouble(a, rv.column, rm, len, mask);
                cmpVecLoop(cop, f64, ConstSrc(f64){ .val = lc }, SliceSrc(f64){ .vals = rs }, len, mask);
            } else {
                const ls = try colToDouble(a, lv.column, lm, len, mask);
                const rs = try colToDouble(a, rv.column, rm, len, mask);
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

fn cmpScaledDecVals(op: filter_ast.Operator, lv: Val, l_scale: u8, rv: Val, r_scale: u8, len: usize, mask: []u64) void {
    const l_mul: i256 = if (r_scale > l_scale) ast.pow10(r_scale - l_scale) else 1;
    const r_mul: i256 = if (l_scale > r_scale) ast.pow10(l_scale - r_scale) else 1;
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
                    const lx: i256 = @as(i256, readWideValAt(lv, row)) * l_mul;
                    const rx: i256 = @as(i256, readWideValAt(rv, row)) * r_mul;
                    const hit = switch (cop) {
                        .Eq => lx == rx,
                        .NotEq => lx != rx,
                        .Lt => lx < rx,
                        .LtEq => lx <= rx,
                        .Gt => lx > rx,
                        .GtEq => lx >= rx,
                    };
                    out |= @as(u64, @intFromBool(hit)) << bi;
                }
                mask[w] = out;
            }
        },
    }
}

fn cmpBoolVals(op: filter_ast.Operator, lv: Val, rv: Val, len: usize, mask: []u64) void {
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
                    out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, bool, readBoolValAt(lv, row), readBoolValAt(rv, row)))) << bi;
                }
                mask[w] = out;
            }
        },
    }
}

fn cmpBytesVals(op: filter_ast.Operator, lv: Val, rv: Val, len: usize, mask: []u64) void {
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
                    out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, c.Text, readBytesValAt(lv, row), readBytesValAt(rv, row)))) << bi;
                }
                mask[w] = out;
            }
        },
    }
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
        const ast_expr: ast.Expr = .{ .binop = .{ .op = sp.op, .left = &lhs_ref, .right = &rhs_lit, .result_type = .i64, .depth = 2, .int = sp.int_type } };
        const expr = try bound_expr.fromAstExpr(a, ast_expr, &meanings);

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
            const ok = try evaluateBound(a, expr, sp.meaning, &reads, &meanings, clean_tile);
            try testing.expectEqual(if (sp.op == .add) sp.good + sp.rhs else sp.good - sp.rhs, ok.data.int[1]);
            try testing.expectEqual(@as(?Failure, null), try firstBoundFailure(expr, &reads, &meanings, clean_tile, a));

            xs[bad_lane] = sp.poison;
            const bad_tile: c.Tile = .{ .len = n, .keep = keep, .columns = &.{.{ .valid = valid, .data = .{ .int = xs } }} };
            try testing.expectError(sp.want_err, evaluateBound(a, expr, sp.meaning, &reads, &meanings, bad_tile));
            const fail = (try firstBoundFailure(expr, &reads, &meanings, bad_tile, a)).?;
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
    const add1_ast: ast.Expr = .{ .binop = .{ .op = .add, .left = &lhs_ref, .right = &lit1, .result_type = .i64, .depth = 2, .int = .i32 } };
    const reads = [_]usize{0};
    const meanings = [_]c.Meaning{c.Meaning.int32};
    const add1 = try bound_expr.fromAstExpr(a, add1_ast, &meanings);

    const ok_tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &dict_a }, .codes = &codes_ok } } }} };
    const out = try evaluateBound(a, add1, c.Meaning.int32, &reads, &meanings, ok_tile);
    try testing.expectEqual(@as(i64, 2), out.data.dictionary.values.int[0]);
    try testing.expectEqual(@as(?Failure, null), try firstBoundFailure(add1, &reads, &meanings, ok_tile, a));

    // Row order vs dictionary order: dict = [0, -1], `INT32_MIN // x`.
    // Row 0 uses code 1 (IntegerOverflowDiv), row 1 uses code 0 (DivisionByZero): row 0 wins!
    const dict_div = [_]i64{ 0, -1 };
    const codes_order = [_]u32{ 1, 0, 1, 0 };
    var lit_min: ast.Expr = .{ .literal = .{ .i64 = std.math.minInt(i32) } };
    const div_ast: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &lit_min, .right = &lhs_ref, .result_type = .i64, .depth = 2, .int = .i32 } };
    const div_expr = try bound_expr.fromAstExpr(a, div_ast, &meanings);
    const order_tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &dict_div }, .codes = &codes_order } } }} };

    try testing.expectError(error.IntegerOverflowDiv, evaluateBound(a, div_expr, c.Meaning.int32, &reads, &meanings, order_tile));
    const f0 = (try firstBoundFailure(div_expr, &reads, &meanings, order_tile, a)).?;
    try testing.expectEqual(@as(usize, 0), f0.row);
    try testing.expectEqual(error.IntegerOverflowDiv, f0.err);

    const masked_tile: c.Tile = .{ .len = 4, .keep = &.{0b1110}, .columns = order_tile.columns };
    try testing.expectError(error.DivisionByZero, evaluateBound(a, div_expr, c.Meaning.int32, &reads, &meanings, masked_tile));
    const f1 = (try firstBoundFailure(div_expr, &reads, &meanings, masked_tile, a)).?;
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
    const mod_e = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .mod, .left = &ref0, .right = &neg1, .result_type = .i64, .depth = 2, .int = .i64 } }, &.{c.Meaning.int64});
    const div_e = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .intdiv, .left = &ref0, .right = &neg1, .result_type = .i64, .depth = 2, .int = .i64 } }, &.{c.Meaning.int64});
    const mod_out = try evaluateBound(a, mod_e, c.Meaning.int64, &reads, &.{c.Meaning.int64}, i_tile);
    try testing.expectEqual(@as(i64, 0), mod_out.data.int[0]);
    try testing.expectEqual(@as(i64, 0), mod_out.data.int[1]);
    try testing.expectError(error.IntegerOverflowDiv, evaluateBound(a, div_e, c.Meaning.int64, &reads, &.{c.Meaning.int64}, i_tile));

    // i128: minInt(i128) % -1 == 0, minInt(i128) // -1 -> IntegerOverflowDiv.
    var w_vals = [_]i128{ std.math.minInt(i128), 9 };
    const w_tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .wide = &w_vals } }} };
    var wref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .dec, .int_type = .i128 } };
    const wmod = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .mod, .left = &wref, .right = &neg1, .result_type = .dec, .depth = 2, .int = .i128 } }, &.{c.Meaning.int128});
    const wdiv = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .intdiv, .left = &wref, .right = &neg1, .result_type = .dec, .depth = 2, .int = .i128 } }, &.{c.Meaning.int128});
    const wmod_out = try evaluateBound(a, wmod, c.Meaning.int128, &reads, &.{c.Meaning.int128}, w_tile);
    try testing.expectEqual(@as(i128, 0), wmod_out.data.wide[0]);
    try testing.expectError(error.IntegerOverflowDiv, evaluateBound(a, wdiv, c.Meaning.int128, &reads, &.{c.Meaning.int128}, w_tile));

    // f64: neg(-0.0) has positive zero bits; 1.0 / 0.0 == +inf; 1.0 // 0.0 -> DivisionByZero; 1.0 % 0.0 -> -nan.
    var d_vals = [_]f64{ -0.0, 1.0 };
    const d_tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .double = &d_vals } }} };
    var dref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var lit0: ast.Expr = .{ .literal = .{ .f64 = 0.0 } };
    const neg_e = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .neg, .left = &lit0, .right = &dref, .result_type = .f64, .depth = 2 } }, &.{c.Meaning.float64});
    const neg_out = try evaluateBound(a, neg_e, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile);
    try testing.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast(neg_out.data.double[0])));
    try testing.expectEqual(@as(f64, -1.0), neg_out.data.double[1]);

    const fdiv0 = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .div, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } }, &.{c.Meaning.float64});
    const fdiv_out = try evaluateBound(a, fdiv0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile);
    try testing.expect(std.math.isPositiveInf(fdiv_out.data.double[1]));

    const fintdiv0 = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .intdiv, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } }, &.{c.Meaning.float64});
    try testing.expectError(error.DivisionByZero, evaluateBound(a, fintdiv0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile));

    const fmod0 = try bound_expr.fromAstExpr(a, .{ .binop = .{ .op = .mod, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } }, &.{c.Meaning.float64});
    const fmod_out = try evaluateBound(a, fmod0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile);
    try testing.expect(std.math.isNan(fmod_out.data.double[1]));
    try testing.expect(std.math.signbit(fmod_out.data.double[1]));

    // Tile-native column-vs-column comparison `d1 < d2` (TPC-H DATE shape) across 66 rows.
    var d1: [66]i64 = undefined;
    var d2: [66]i64 = undefined;
    for (0..66) |i| {
        d1[i] = @intCast(i);
        d2[i] = @intCast(if (i % 3 == 0) i + 1 else i);
    }
    var ref_d1: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64, .temporal = .date } };
    var ref_d2: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64, .temporal = .date } };
    const date_cmp = try bound_expr.bindFilter(a, .{ .expr = .{ .op = .Lt, .left = &ref_d1, .right = &ref_d2 } }, &.{ .date, .date });
    const dtile: c.Tile = .{ .len = 66, .columns = &.{ .{ .data = .{ .int = &d1 } }, .{ .data = .{ .int = &d2 } } } };
    const date_out = try eval_tile.evaluateFilter(a, date_cmp, &.{ 0, 1 }, &.{ .date, .date }, dtile);
    for (0..66) |i| try testing.expectEqual(i % 3 == 0, date_out.data.boolean[i]);
}

test "eval_arith: BoundFilter evaluates operands before returning UNKNOWN on NULL comparison" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const reads = [_]usize{0};
    const meanings = [_]c.Meaning{c.Meaning.uint64};
    var vals = [_]i128{ 10, std.math.maxInt(u64) };
    const tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .wide = &vals } }} };

    const col_expr: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = c.Meaning.uint64, .from_agg = true } };
    const one_expr: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 1 }, .int_lit = 1 } };
    const null_expr: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
    const add_expr: bound_expr.BoundExpr = .{ .call = .{
        .bound = eval_table.bindBinOp(.add, col_expr.operand(), one_expr.operand()).?,
        .args = &.{ &col_expr, &one_expr },
        .depth = 2,
    } };
    const sub_expr: bound_expr.BoundExpr = .{ .call = .{
        .bound = eval_table.bindBinOp(.sub, col_expr.operand(), one_expr.operand()).?,
        .args = &.{ &col_expr, &one_expr },
        .depth = 2,
    } };

    // Both operand orders (and negated op) must evaluate the arithmetic side and raise overflow.
    for ([_]bound_expr.BoundFilter{
        .{ .expr = .{ .op = .Eq, .left = &add_expr, .right = &null_expr, .float32 = false } },
        .{ .expr = .{ .op = .Eq, .left = &null_expr, .right = &add_expr, .float32 = false } },
        .{ .expr = .{ .op = .NotEq, .left = &add_expr, .right = &null_expr, .float32 = false } },
    }) |flt| {
        try testing.expectError(error.IntegerOverflowAdd, eval_tile.evaluateFilter(a, flt, &reads, &meanings, tile));
    }

    // Non-overflowing operand still yields all false in both orders and negated form.
    for ([_]bound_expr.BoundFilter{
        .{ .expr = .{ .op = .Eq, .left = &sub_expr, .right = &null_expr, .float32 = false } },
        .{ .expr = .{ .op = .Eq, .left = &null_expr, .right = &sub_expr, .float32 = false } },
        .{ .expr = .{ .op = .NotEq, .left = &sub_expr, .right = &null_expr, .float32 = false } },
    }) |flt| {
        const out = try eval_tile.evaluateFilter(a, flt, &reads, &meanings, tile);
        try testing.expect(!out.data.boolean[0] and !out.data.boolean[1]);
    }
}

fn expectSameScalarVal(want: ScalarRow, got: c.Column, row: usize) !void {
    const is_valid = got.valid.len == 0 or c.isSet(got.valid, row);
    if (want == .null_) {
        try testing.expect(!is_valid);
        return;
    }
    try testing.expect(is_valid);
    const actual = readColScalar(got, row);
    try testing.expectEqual(std.meta.activeTag(want), std.meta.activeTag(actual));
    switch (want) {
        .null_ => unreachable,
        .boolean => |b| try testing.expectEqual(b, actual.boolean),
        .int => |v| try testing.expectEqual(v, actual.int),
        .wide => |v| try testing.expectEqual(v, actual.wide),
        .double => |d| {
            if (std.math.isNan(d) and std.math.isNan(actual.double)) return;
            // Compare raw bits so -0.0 and +0.0 stay distinguishable.
            try testing.expectEqual(@as(u64, @bitCast(d)), @as(u64, @bitCast(actual.double)));
        },
        .bytes => |s| try testing.expectEqualStrings(s, actual.bytes),
    }
}

test "eval_arith: float NaN/-0.0 sign preservation, f32 rounding, and tie order across 65+ rows" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const neg_inf = -inf;
    const f_pool = [_]f64{ -0.0, 0.0, nan, 1.5, inf, neg_inf, -2.5, 16_777_217.0 };
    const n: usize = 131; // 2 full 64-row words + 3-row tail
    const words = wordCount(n);
    const xs = try a.alloc(f64, n);
    const ys = try a.alloc(f64, n);
    const vx = try a.alloc(u64, words);
    const vy = try a.alloc(u64, words);
    @memset(vx, ~@as(u64, 0));
    @memset(vy, ~@as(u64, 0));
    for (0..n) |i| {
        xs[i] = f_pool[i % f_pool.len];
        ys[i] = f_pool[(i + 1) % f_pool.len];
        if (i == 0) {
            xs[i] = -0.0;
            ys[i] = 0.0;
        } else if (i == 1) {
            xs[i] = 0.0;
            ys[i] = -0.0;
        } else if (i == 2) {
            xs[i] = nan;
            ys[i] = 5.0;
        } else if (i == 3) {
            xs[i] = 5.0;
            ys[i] = nan;
        } else if (i == 4) {
            xs[i] = nan;
            ys[i] = nan;
        } else if (i == 5) {
            xs[i] = nan;
            ys[i] = inf;
        } else if (i == 6) {
            xs[i] = inf;
            ys[i] = nan;
        } else if (i == 15) {
            xs[i] = 16_777_217.0;
            ys[i] = 16_777_217.0;
        } else if (i == 62) {
            xs[i] = nan;
            ys[i] = 2.0;
        } else if (i == 64) {
            xs[i] = -0.0;
            ys[i] = 0.0;
        }
        if (i % 7 == 0 and i >= 2) vx[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        if (i % 11 == 0 and i >= 2) vy[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
    }
    // Dirty tail bits beyond `n`.
    vx[words - 1] |= ~fullMask(n - (words - 1) * 64);
    vy[words - 1] |= ~fullMask(n - (words - 1) * 64);

    const col0: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = c.Meaning.float64 } };
    const col1: bound_expr.BoundExpr = .{ .col = .{ .local = 1, .meaning = c.Meaning.float64 } };
    const lit_neg0: bound_expr.BoundExpr = .{ .literal = .{
        .meaning = c.Meaning.float64,
        .val = .{ .double_const = -0.0 },
    } };
    const least_f64: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = c.Meaning.float64,
        .is_greatest = false,
        .args = &.{ &col0, &col1 },
        .depth = 2,
    } };
    const greatest_f64: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = c.Meaning.float64,
        .is_greatest = true,
        .args = &.{ &col0, &col1 },
        .depth = 2,
    } };
    const least_const: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = c.Meaning.float64,
        .is_greatest = false,
        .args = &.{ &lit_neg0, &col0, &col1 },
        .depth = 2,
    } };
    const col0_f32: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = c.Meaning.float32 } };
    const col1_f32: bound_expr.BoundExpr = .{ .col = .{ .local = 1, .meaning = c.Meaning.float32 } };
    const least_f32: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = c.Meaning.float32,
        .is_greatest = false,
        .args = &.{ &col0_f32, &col1_f32 },
        .depth = 2,
    } };
    const reads = [_]usize{ 0, 1 };
    const meanings64 = [_]c.Meaning{ c.Meaning.float64, c.Meaning.float64 };
    const meanings32 = [_]c.Meaning{ c.Meaning.float32, c.Meaning.float32 };

    // Both nullable and non-null tiles.
    for ([_]bool{ false, true }) |nullable| {
        const tile: c.Tile = .{
            .len = n,
            .columns = &.{
                .{ .valid = if (nullable) vx else &.{}, .data = .{ .double = xs } },
                .{ .valid = if (nullable) vy else &.{}, .data = .{ .double = ys } },
            },
        };
        const out_l = try evaluateBound(a, least_f64, c.Meaning.float64, &reads, &meanings64, tile);
        const out_g = try evaluateBound(a, greatest_f64, c.Meaning.float64, &reads, &meanings64, tile);
        const out_lc = try evaluateBound(a, least_const, c.Meaning.float64, &reads, &meanings64, tile);
        const out_f32 = try evaluateBound(a, least_f32, c.Meaning.float32, &reads, &meanings32, tile);
        var probe: [3]u64 = .{ 0, 0, 0 };
        for (0..n) |row| {
            probe[row / 64] = @as(u64, 1) << @intCast(row % 64);
            try expectSameScalarVal(
                try evalScalarBound(a, least_f64, &reads, &meanings64, tile, row, &probe),
                out_l,
                row,
            );
            try expectSameScalarVal(
                try evalScalarBound(a, greatest_f64, &reads, &meanings64, tile, row, &probe),
                out_g,
                row,
            );
            try expectSameScalarVal(
                try evalScalarBound(a, least_const, &reads, &meanings64, tile, row, &probe),
                out_lc,
                row,
            );
            try expectSameScalarVal(
                try evalScalarBound(a, least_f32, &reads, &meanings32, tile, row, &probe),
                out_f32,
                row,
            );
            probe[row / 64] = 0;
        }
        // First arg wins -0.0 / +0.0 ties bit-for-bit across word boundary (rows 0, 1, 64).
        const neg0_bits: u64 = @bitCast(@as(f64, -0.0));
        const pos0_bits: u64 = @bitCast(@as(f64, 0.0));
        try testing.expectEqual(neg0_bits, @as(u64, @bitCast(out_l.data.double[0])));
        try testing.expectEqual(neg0_bits, @as(u64, @bitCast(out_g.data.double[0])));
        try testing.expectEqual(pos0_bits, @as(u64, @bitCast(out_l.data.double[1])));
        try testing.expectEqual(pos0_bits, @as(u64, @bitCast(out_g.data.double[1])));
        try testing.expectEqual(neg0_bits, @as(u64, @bitCast(out_l.data.double[64])));
        try testing.expectEqual(neg0_bits, @as(u64, @bitCast(out_g.data.double[64])));
        // All NaN combinations (NaN > +inf total order), none divisible by 7 or 11.
        try testing.expectEqual(@as(f64, 5.0), out_l.data.double[2]);
        try testing.expect(std.math.isNan(out_g.data.double[2]));
        try testing.expectEqual(@as(f64, 5.0), out_l.data.double[3]);
        try testing.expect(std.math.isNan(out_g.data.double[3]));
        try testing.expect(std.math.isNan(out_l.data.double[4]));
        try testing.expect(std.math.isNan(out_g.data.double[4]));
        try testing.expectEqual(inf, out_l.data.double[5]);
        try testing.expect(std.math.isNan(out_g.data.double[5]));
        try testing.expectEqual(inf, out_l.data.double[6]);
        try testing.expect(std.math.isNan(out_g.data.double[6]));
        try testing.expectEqual(@as(f64, 2.0), out_l.data.double[62]);
        try testing.expect(std.math.isNan(out_g.data.double[62]));
        // f32 rounds 16_777_217.0 -> 16_777_216.0 (row 15 is non-null in both passes).
        try testing.expectEqual(@as(f64, 16_777_216.0), out_f32.data.double[15]);
    }
}

test "eval_arith: mixed-scale narrow/wide decimals, overflow refusal, and inactive poison tolerance" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const n: usize = 67; // spans full 64-row word + 3-row tail
    const words = wordCount(n);
    const d_s2 = try a.alloc(i64, n);
    const d_s4 = try a.alloc(i64, n);
    const d_w6 = try a.alloc(i128, n);
    const valid2 = try a.alloc(u64, words);
    const keep = try a.alloc(u64, words);
    @memset(valid2, ~@as(u64, 0));
    @memset(keep, ~@as(u64, 0));
    for (0..n) |i| {
        d_s2[i] = @as(i64, @intCast(i)) * 10 - 50;
        d_s4[i] = @as(i64, @intCast(i)) * 100 - 200;
        d_w6[i] = @as(i128, @intCast(i)) * 10_000 - 5_000;
    }
    // Put out-of-range values on NULL lane 5 and unkept lane 65 (must NOT fault!).
    d_s2[5] = std.math.maxInt(i64);
    valid2[0] &= ~(@as(u64, 1) << 5);
    d_s2[65] = std.math.maxInt(i64);
    keep[1] &= ~(@as(u64, 1) << 1);

    const m_s2: c.Meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } };
    const m_s4: c.Meaning = .{ .decimal = .{ .precision = 12, .scale = 4 } };
    const m_narrow_out: c.Meaning = .{ .decimal = .{ .precision = 12, .scale = 4 } };
    const m_w6: c.Meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } };
    const e_s2: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = m_s2 } };
    const e_s4: bound_expr.BoundExpr = .{ .col = .{ .local = 1, .meaning = m_s4 } };
    const e_w6: bound_expr.BoundExpr = .{ .col = .{ .local = 2, .meaning = m_w6 } };

    const least_narrow: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = m_narrow_out,
        .is_greatest = false,
        .args = &.{ &e_s2, &e_s4 },
        .depth = 2,
    } };
    const coal_narrow: bound_expr.BoundExpr = .{ .coalesce = .{
        .meaning = m_narrow_out,
        .args = &.{ &e_s2, &e_s4 },
        .depth = 2,
    } };
    const least_wide: bound_expr.BoundExpr = .{ .least_greatest = .{
        .meaning = m_w6,
        .is_greatest = false,
        .args = &.{ &e_s2, &e_w6 },
        .depth = 2,
    } };
    const reads = [_]usize{ 0, 1, 2 };
    const meanings = [_]c.Meaning{ m_s2, m_s4, m_w6 };

    const ok_tile: c.Tile = .{
        .len = n,
        .keep = keep,
        .columns = &.{
            .{ .valid = valid2, .data = .{ .int = d_s2 } },
            .{ .data = .{ .int = d_s4 } },
            .{ .data = .{ .wide = d_w6 } },
        },
    };
    const out_ln = try evaluateBound(a, least_narrow, m_narrow_out, &reads, &meanings, ok_tile);
    const out_cn = try evaluateBound(a, coal_narrow, m_narrow_out, &reads, &meanings, ok_tile);
    const out_lw = try evaluateBound(a, least_wide, m_w6, &reads, &meanings, ok_tile);
    var probe: [2]u64 = .{ 0, 0 };
    for (0..n) |row| {
        if (!c.isSet(keep, row)) continue;
        probe[row / 64] = @as(u64, 1) << @intCast(row % 64);
        try expectSameScalarVal(
            try evalScalarBound(a, least_narrow, &reads, &meanings, ok_tile, row, &probe),
            out_ln,
            row,
        );
        try expectSameScalarVal(
            try evalScalarBound(a, coal_narrow, &reads, &meanings, ok_tile, row, &probe),
            out_cn,
            row,
        );
        try expectSameScalarVal(
            try evalScalarBound(a, least_wide, &reads, &meanings, ok_tile, row, &probe),
            out_lw,
            row,
        );
        probe[row / 64] = 0;
    }

    // Expose overflowing decimal in SIMD word (lane 3) -> must refuse with DecimalOverflow.
    // DEC(10, 2) -> DEC(12, 4) scales by 10^2, so raw = 10^10 hits 10^12 bound.
    const saved_s2_3 = d_s2[3];
    d_s2[3] = 10_000_000_000;
    try testing.expectError(
        error.DecimalOverflow,
        evaluateBound(a, coal_narrow, m_narrow_out, &reads, &meanings, ok_tile),
    );
    try testing.expectError(
        error.DecimalOverflow,
        evaluateBound(a, least_narrow, m_narrow_out, &reads, &meanings, ok_tile),
    );
    d_s2[3] = saved_s2_3;

    // Also expose overflowing decimal in scalar tail (lane 64) -> must refuse with DecimalOverflow.
    d_s2[64] = 10_000_000_000;
    try testing.expectError(
        error.DecimalOverflow,
        evaluateBound(a, coal_narrow, m_narrow_out, &reads, &meanings, ok_tile),
    );
    try testing.expectError(
        error.DecimalOverflow,
        evaluateBound(a, least_narrow, m_narrow_out, &reads, &meanings, ok_tile),
    );
    // Wide rescale overflow: DEC(38,2) -> DEC(38,6) overflows when |raw| >= 10^34.
    const m_ov_s2: c.Meaning = .{ .decimal = .{ .precision = 38, .scale = 2 } };
    const e_ov_s2: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = m_ov_s2 } };
    const coal_ov: bound_expr.BoundExpr = .{ .coalesce = .{
        .meaning = m_w6,
        .args = &.{ &e_ov_s2, &e_w6 },
        .depth = 2,
    } };
    const wide_ov = try a.alloc(i128, n);
    @memset(wide_ov, 1);
    wide_ov[3] = ast.pow10(34);
    const ov_tile: c.Tile = .{
        .len = n,
        .columns = &.{
            .{ .data = .{ .wide = wide_ov } },
            .{ .data = .{ .int = d_s4 } },
            .{ .data = .{ .wide = d_w6 } },
        },
    };
    try testing.expectError(
        error.DecimalOverflow,
        evaluateBound(a, coal_ov, m_w6, &reads, &.{ m_ov_s2, m_s4, m_w6 }, ov_tile),
    );
}

test "eval_arith: all-lane bulk-vs-scalar oracle for CASE/COALESCE/LEAST/GREATEST across vector widths and dicts" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0xC0A1_E5CE);
    const rng = prng.random();

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const lengths = [_]usize{ 0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 131 };

    const checkLane = struct {
        fn run(
            alloc: std.mem.Allocator,
            rand: std.Random,
            comptime lane: c.Lane,
            m: c.Meaning,
            n: usize,
            nullable: bool,
        ) !void {
            const T = LaneType(lane);
            const words = wordCount(n);
            const keep = try alloc.alloc(u64, words);
            const v0 = try alloc.alloc(u64, words);
            const v1 = try alloc.alloc(u64, words);
            const v_empty = try alloc.alloc(u64, words);
            const cond_vals = try alloc.alloc(i64, n);
            @memset(v_empty, 0);
            for (0..words) |w| {
                const full = fullMask(@min(64, n - w * 64));
                keep[w] = rand.int(u64) & full;
                v0[w] = if (nullable) rand.int(u64) & full else full;
                v1[w] = if (nullable) rand.int(u64) & full else full;
            }
            for (cond_vals) |*cv| cv.* = rand.intRangeAtMost(i64, -1, 1);

            const b_dict = [_]bool{ false, true };
            const i_dict = [_]i64{ -50, 0, 7, 42, std.math.maxInt(i64) };
            const w_dict = [_]i128{ -1_000_000_000_000_000_000_000, -1, 0, 1_000_000_000_000_000_000_000, 9 };
            const f_dict = [_]f64{ -inf, -0.0, 0.0, 1.5, inf, nan };
            const s_dict = [_]c.Text{ "", "a", "alpha", "longest", undefined };

            const dvals: []const T = switch (lane) {
                .boolean => &b_dict,
                .int => &i_dict,
                .wide => &w_dict,
                .double => &f_dict,
                .bytes => &s_dict,
            };
            const usable: u32 = if (lane == .bytes or lane == .int or lane == .wide) 4 else @intCast(dvals.len);
            const poison_code: u32 = if (lane == .boolean) 0 else usable;
            const const_val: T = switch (lane) {
                .boolean => true,
                .int => 99,
                .wide => 999_999_999_999_999_999_999,
                .double => -0.0,
                .bytes => "-",
            };

            const codes = try alloc.alloc(u32, n);
            const plain = try alloc.alloc(T, n);
            const empty_codes = try alloc.alloc(u32, n);
            @memset(empty_codes, 99);
            for (0..n) |i| {
                const active = c.isSet(keep, i);
                codes[i] = if (active and c.isSet(v0, i)) rand.uintLessThan(u32, usable) else poison_code;
                plain[i] = if (active and c.isSet(v1, i))
                    dvals[rand.uintLessThan(u32, usable)]
                else if (lane == .bytes)
                    undefined
                else
                    zeroVal(T);
            }

            const col_data = @unionInit(
                @FieldType(c.Column, "data"),
                "dictionary",
                .{ .values = @unionInit(c.Plain, @tagName(lane), dvals), .codes = codes },
            );
            const empty_dict_data = @unionInit(
                @FieldType(c.Column, "data"),
                "dictionary",
                .{ .values = @unionInit(c.Plain, @tagName(lane), @as([]const T, &.{})), .codes = empty_codes },
            );
            const plain_data = wrapColData(T, plain);

            const reads = [_]usize{ 0, 1, 2, 3 };
            const meanings = [_]c.Meaning{ m, m, m, c.Meaning.int64 };
            const c0: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = m } };
            const c1: bound_expr.BoundExpr = .{ .col = .{ .local = 1, .meaning = m } };
            const c_empty: bound_expr.BoundExpr = .{ .col = .{ .local = 2, .meaning = m } };
            const lit_c: bound_expr.BoundExpr = .{ .literal = .{ .meaning = m, .val = wrapConstVal(T, const_val) } };
            const lit_null: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .null_only, .val = .null_const } };

            const exprs = [_]bound_expr.BoundExpr{
                .{ .coalesce = .{ .meaning = m, .args = &.{ &lit_null, &c_empty, &c0, &c1, &lit_c }, .depth = 2 } },
                .{ .least_greatest = .{
                    .meaning = m,
                    .is_greatest = false,
                    .args = &.{ &lit_null, &c_empty, &c0, &c1, &lit_c },
                    .depth = 2,
                } },
                .{ .least_greatest = .{
                    .meaning = m,
                    .is_greatest = true,
                    .args = &.{ &c1, &lit_c, &c0 },
                    .depth = 2,
                } },
                .{ .case_ = .{
                    .meaning = m,
                    .whens = &.{
                        .{ .cond = .{ .int64 = .{ .col_idx = 3, .op = .Gt, .value = 0 } }, .then = &c0 },
                        .{ .cond = .{ .int64 = .{ .col_idx = 3, .op = .Eq, .value = 0 } }, .then = null },
                    },
                    .else_ = &c1,
                    .depth = 2,
                } },
            };

            const tile: c.Tile = .{
                .len = n,
                .keep = keep,
                .columns = &.{
                    .{ .valid = if (nullable) v0 else &.{}, .data = col_data },
                    .{ .valid = if (nullable) v1 else &.{}, .data = plain_data },
                    .{ .valid = v_empty, .data = empty_dict_data },
                    .{ .data = .{ .int = cond_vals } },
                },
            };
            const probe = try alloc.alloc(u64, words);
            @memset(probe, 0);
            for (exprs) |e| {
                const got = try evaluateBound(alloc, e, m, &reads, &meanings, tile);
                for (0..n) |row| {
                    if (!c.isSet(keep, row)) continue;
                    probe[row / 64] = @as(u64, 1) << @intCast(row % 64);
                    try expectSameScalarVal(
                        try evalScalarBound(alloc, e, &reads, &meanings, tile, row, probe),
                        got,
                        row,
                    );
                    probe[row / 64] = 0;
                }
            }
            // Exercise `gatherDict8` directly on a 0-entry dictionary.
            if (comptime canSimd(T)) {
                const zeros = gatherDict8(T, &.{}, &.{}, 0, 0x0f);
                const want: @Vector(8, T) = @splat(zeroVal(T));
                try testing.expectEqual(want, zeros);
            }
        }
    };

    const lanes = [_]struct { lane: c.Lane, m: c.Meaning }{
        .{ .lane = .boolean, .m = .boolean },
        .{ .lane = .int, .m = c.Meaning.int64 },
        .{ .lane = .wide, .m = c.Meaning.int128 },
        .{ .lane = .double, .m = c.Meaning.float64 },
        .{ .lane = .bytes, .m = .text },
    };
    for (lengths) |n| {
        for ([_]bool{ false, true }) |nullable| {
            inline for (lanes) |spec| {
                try checkLane.run(a, rng, spec.lane, spec.m, n, nullable);
            }
        }
    }
}

test "eval_arith: all-NULL, constants, and single-branch CASE short-circuit semantics" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const reads = [_]usize{0};
    const meanings = [_]c.Meaning{c.Meaning.int64};
    var vals = [_]i64{ 1, 2, 3, 4 };
    const tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .int = &vals } }} };

    const lit_null: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
    const lit_42: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 42 } } };
    const lit_0: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 0 } } };
    const lit_1: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 1 } } };
    const col0: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = c.Meaning.int64 } };
    const div0: bound_expr.BoundExpr = .{ .call = .{
        .bound = eval_table.bindBinOp(.intdiv, lit_1.operand(), lit_0.operand()).?,
        .args = &.{ &lit_1, &lit_0 },
        .depth = 2,
    } };

    // Constant COALESCE short-circuits faulting later arg; all-NULL returns NULL.
    const coal_const: bound_expr.BoundExpr = .{ .coalesce = .{
        .meaning = c.Meaning.int64,
        .args = &.{ &lit_null, &lit_42, &div0 },
        .depth = 2,
    } };
    const got_cc = try evaluateBound(a, coal_const, c.Meaning.int64, &reads, &meanings, tile);
    try testing.expectEqual(@as(i64, 42), got_cc.data.int[0]);
    try testing.expectEqual(@as(usize, 0), got_cc.valid.len);

    const coal_all_null: bound_expr.BoundExpr = .{ .coalesce = .{
        .meaning = c.Meaning.int64,
        .args = &.{ &lit_null, &lit_null },
        .depth = 2,
    } };
    const got_cn = try evaluateBound(a, coal_all_null, c.Meaning.int64, &reads, &meanings, tile);
    try testing.expect(!c.isSet(got_cn.valid, 0));

    // Single-branch CASE claiming all rows returns branch value without faulting on ELSE.
    const case_one: bound_expr.BoundExpr = .{ .case_ = .{
        .meaning = c.Meaning.int64,
        .whens = &.{.{ .cond = .{ .int64 = .{ .col_idx = 0, .op = .Gt, .value = 0 } }, .then = &col0 }},
        .else_ = &div0,
        .depth = 2,
    } };
    const got_c1 = try evaluateBound(a, case_one, c.Meaning.int64, &reads, &meanings, tile);
    try testing.expectEqualSlices(i64, &vals, got_c1.data.int);
    try testing.expectEqual(@as(usize, 0), got_c1.valid.len);
}

test "eval_arith: CONCAT_WS bulk-vs-scalar oracle, single-dict fast path, all-NULL, and strict faults" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0xCA7C_07A7);
    const rng = prng.random();

    const lengths = [_]usize{ 0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 1023, 1024, 1025 };
    const s_dict = [_]c.Text{ "", "a", "alpha", "longest", undefined };
    const reads = [_]usize{ 0, 1, 2 };
    const meanings = [_]c.Meaning{ .text, .text, .text };
    const cs0: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = .text } };
    const cs1: bound_expr.BoundExpr = .{ .col = .{ .local = 1, .meaning = .text } };
    const c_empty: bound_expr.BoundExpr = .{ .col = .{ .local = 2, .meaning = .text } };
    const lit_null: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
    const lit_dash: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = "-" } } };
    const lit_0: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 0 } } };
    const lit_1: bound_expr.BoundExpr = .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = 1 } } };
    const div0: bound_expr.BoundExpr = .{ .call = .{
        .bound = eval_table.bindBinOp(.intdiv, lit_1.operand(), lit_0.operand()).?,
        .args = &.{ &lit_1, &lit_0 },
        .depth = 2,
    } };

    const exprs = [_]bound_expr.BoundExpr{
        .{ .concat_ws = .{ .meaning = .text, .sep = "", .args = &.{ &cs0, &lit_dash, &cs1 }, .depth = 2 } },
        .{ .concat_ws = .{ .meaning = .text, .sep = "|", .args = &.{ &cs0, &cs1, &lit_dash }, .depth = 2 } },
        .{ .concat_ws = .{
            .meaning = .text,
            .sep = ":",
            .args = &.{ &cs0, &lit_null, &c_empty, &cs1, &lit_dash },
            .depth = 2,
        } },
        .{ .concat_ws = .{ .meaning = .text, .sep = "", .args = &.{ &cs0, &lit_dash }, .depth = 2 } },
        .{ .concat_ws = .{ .meaning = .text, .sep = "", .args = &.{ &lit_null, &lit_null }, .depth = 2 } },
    };

    for (lengths) |n| {
        const words = wordCount(n);
        const keep = try a.alloc(u64, words);
        const v0 = try a.alloc(u64, words);
        const v1 = try a.alloc(u64, words);
        const v_empty = try a.alloc(u64, words);
        @memset(v_empty, 0);
        for (0..words) |w| {
            const full = fullMask(@min(64, n - w * 64));
            keep[w] = rng.int(u64) & full;
            v0[w] = rng.int(u64) & full;
            v1[w] = rng.int(u64) & full;
        }
        const s_codes = try a.alloc(u32, n);
        const s_codes_nn = try a.alloc(u32, n);
        const empty_codes = try a.alloc(u32, n);
        const s_plain = try a.alloc(c.Text, n);
        const s_plain_nn = try a.alloc(c.Text, n);
        @memset(empty_codes, 99);
        for (0..n) |i| {
            const active = c.isSet(keep, i);
            s_codes[i] = if (active and c.isSet(v0, i)) rng.uintLessThan(u32, 4) else 4;
            s_codes_nn[i] = if (active) rng.uintLessThan(u32, 4) else 4;
            s_plain[i] = if (active and c.isSet(v1, i)) s_dict[rng.uintLessThan(u32, 4)] else undefined;
            s_plain_nn[i] = if (active) s_dict[rng.uintLessThan(u32, 4)] else undefined;
        }
        const probe = try a.alloc(u64, words);
        @memset(probe, 0);

        for ([_]bool{ true, false }) |nullable| {
            const tile: c.Tile = .{
                .len = n,
                .keep = keep,
                .columns = &.{
                    .{
                        .valid = if (nullable) v0 else &.{},
                        .data = .{ .dictionary = .{
                            .values = .{ .bytes = &s_dict },
                            .codes = if (nullable) s_codes else s_codes_nn,
                        } },
                    },
                    .{
                        .valid = if (nullable) v1 else &.{},
                        .data = .{ .bytes = if (nullable) s_plain else s_plain_nn },
                    },
                    .{
                        .valid = v_empty,
                        .data = .{ .dictionary = .{ .values = .{ .bytes = &.{} }, .codes = empty_codes } },
                    },
                },
            };
            for (exprs) |e| {
                const got = try evaluateBound(a, e, .text, &reads, &meanings, tile);
                for (0..n) |row| {
                    if (!c.isSet(keep, row)) continue;
                    probe[row / 64] = @as(u64, 1) << @intCast(row % 64);
                    try expectSameScalarVal(
                        try evalScalarBound(a, e, &reads, &meanings, tile, row, probe),
                        got,
                        row,
                    );
                    probe[row / 64] = 0;
                }
            }
        }
    }

    // Strict concat_ws still raises on a later faulting argument.
    var dummy = [_]c.Text{"ok"};
    const f_tile: c.Tile = .{ .len = 1, .columns = &.{.{ .data = .{ .bytes = &dummy } }} };
    const lit_s: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = "ok" } } };
    const cat_fault: bound_expr.BoundExpr = .{ .concat_ws = .{
        .meaning = .text,
        .sep = "",
        .args = &.{ &lit_s, &div0 },
        .depth = 2,
    } };
    try testing.expectError(error.DivisionByZero, evaluateBound(a, cat_fault, .text, &.{0}, &.{.text}, f_tile));
}

test "eval_arith: nullable CONCAT_WS over >=64 rows does not narrow chunk length arithmetic" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // n = 128 triggers the u11 overflow on n * 32 when chunk length n is narrowed by @min(1024, ...).
    const n: usize = 128;
    const words = wordCount(n);
    const valid = try a.alloc(u64, words);
    const keep_mask = try a.alloc(u64, words);
    const plain = try a.alloc(c.Text, n);
    const codes = try a.alloc(u32, n);
    const dict_vals = [_]c.Text{ "alpha", "beta", "gamma", "" };
    for (0..words) |w| {
        valid[w] = 0x5555_5555_5555_5555;
        keep_mask[w] = 0xF0F0_F0F0_F0F0_F0F0;
    }
    for (0..n) |i| {
        plain[i] = if (c.isSet(valid, i)) dict_vals[i % dict_vals.len] else undefined;
        codes[i] = if (c.isSet(valid, i)) @intCast(i % dict_vals.len) else 99;
    }

    const col0: bound_expr.BoundExpr = .{ .col = .{ .local = 0, .meaning = .text } };
    const lit_end: bound_expr.BoundExpr = .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = "end" } } };
    const expr: bound_expr.BoundExpr = .{ .concat_ws = .{
        .meaning = .text,
        .sep = ":",
        .args = &.{ &col0, &lit_end },
        .depth = 2,
    } };
    const reads = [_]usize{0};
    const meanings = [_]c.Meaning{.text};
    const probe = try a.alloc(u64, words);
    @memset(probe, 0);

    const cols = [_]c.Column{
        .{ .valid = valid, .data = .{ .bytes = plain } },
        .{ .valid = valid, .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_vals }, .codes = codes } } },
    };
    const keeps = [_][]const u64{ &.{}, keep_mask };
    for (cols) |col| {
        for (keeps) |keep| {
            const tile: c.Tile = .{ .len = n, .keep = keep, .columns = &.{col} };
            const got = try evaluateBound(a, expr, .text, &reads, &meanings, tile);
            for (0..n) |row| {
                if (keep.len > 0 and !c.isSet(keep, row)) continue;
                probe[row / 64] = @as(u64, 1) << @intCast(row % 64);
                try expectSameScalarVal(
                    try evalScalarBound(a, expr, &reads, &meanings, tile, row, probe),
                    got,
                    row,
                );
                probe[row / 64] = 0;
            }
        }
    }
}
