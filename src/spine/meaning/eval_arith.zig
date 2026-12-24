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
        .case_ => |cs| return .{ .column = try evalCase(a, cs, reads, read_meanings, tile, keep) },
        .coalesce => |co| return .{ .column = try evalCoalesce(a, co, reads, read_meanings, tile, keep) },
        .least_greatest => |lg| return .{ .column = try evalLeastGreatest(a, lg, reads, read_meanings, tile, keep) },
        .concat_ws => |cw| return .{ .column = try evalConcatWs(a, cw, reads, read_meanings, tile, keep) },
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

/// 5-lane bitmap-backed result assembler for `CASE`, `COALESCE`, and `LEAST`/`GREATEST`.
const TileAssembly = struct {
    out: union(c.Lane) {
        boolean: []bool,
        int: []i64,
        wide: []i128,
        double: []f64,
        bytes: []c.Text,
    },
    valid: []u64,

    fn init(a: std.mem.Allocator, lane: c.Lane, len: usize) !TileAssembly {
        const valid = try a.alloc(u64, wordCount(len));
        @memset(valid, 0);
        return .{
            .valid = valid,
            .out = switch (lane) {
                .boolean => .{ .boolean = blk: {
                    const s = try a.alloc(bool, len);
                    @memset(s, false);
                    break :blk s;
                } },
                .int => .{ .int = blk: {
                    const s = try a.alloc(i64, len);
                    @memset(s, 0);
                    break :blk s;
                } },
                .wide => .{ .wide = blk: {
                    const s = try a.alloc(i128, len);
                    @memset(s, 0);
                    break :blk s;
                } },
                .double => .{ .double = blk: {
                    const s = try a.alloc(f64, len);
                    @memset(s, 0);
                    break :blk s;
                } },
                .bytes => .{ .bytes = blk: {
                    const s = try a.alloc(c.Text, len);
                    @memset(s, "");
                    break :blk s;
                } },
            },
        };
    }

    fn setAt(self: *TileAssembly, row: usize, val: ScalarRow) void {
        self.valid[row / 64] |= @as(u64, 1) << @intCast(row % 64);
        switch (self.out) {
            .boolean => |s| s[row] = val.boolean,
            .int => |s| s[row] = val.int,
            .wide => |s| s[row] = val.wide,
            .double => |s| s[row] = val.double,
            .bytes => |s| s[row] = val.bytes,
        }
    }

    fn getAt(self: *const TileAssembly, row: usize) ScalarRow {
        return switch (self.out) {
            .boolean => |s| .{ .boolean = s[row] },
            .int => |s| .{ .int = s[row] },
            .wide => |s| .{ .wide = s[row] },
            .double => |s| .{ .double = s[row] },
            .bytes => |s| .{ .bytes = s[row] },
        };
    }

    fn take(self: *TileAssembly, mask: []const u64, val: Val, src_m: c.Meaning, dst_m: c.Meaning) anyerror!void {
        if (val == .null_const) return;
        for (mask, 0..) |w_bits, w| {
            var bits = w_bits;
            if (bits == 0) continue;
            const base = w * 64;
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const sv = readValScalar(val, row);
                if (sv == .null_) continue;
                self.setAt(row, try convertScalar(sv, src_m, dst_m));
            }
        }
    }

    fn takeAndClear(self: *TileAssembly, remaining: []u64, val: Val, src_m: c.Meaning, dst_m: c.Meaning) anyerror!void {
        if (val == .null_const) return;
        for (remaining, 0..) |*w_rem, w| {
            var bits = w_rem.*;
            if (bits == 0) continue;
            const base = w * 64;
            var filled: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const sv = readValScalar(val, row);
                if (sv == .null_) continue;
                self.setAt(row, try convertScalar(sv, src_m, dst_m));
                filled |= @as(u64, 1) << bi;
            }
            w_rem.* &= ~filled;
        }
    }

    fn finish(self: TileAssembly) c.Column {
        return .{
            .valid = self.valid,
            .data = switch (self.out) {
                .boolean => |s| .{ .boolean = s },
                .int => |s| .{ .int = s },
                .wide => |s| .{ .wide = s },
                .double => |s| .{ .double = s },
                .bytes => |s| .{ .bytes = s },
            },
        };
    }
};

fn evalCase(
    a: std.mem.Allocator,
    cs: bound_expr.BoundExpr.Case,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!c.Column {
    const words = wordCount(tile.len);
    const remaining = try a.alloc(u64, words);
    initMask(remaining, keep, tile.len);
    var assembly = try TileAssembly.init(a, cs.meaning.lane(), tile.len);

    for (0..cs.whens.len + 1) |w_idx| {
        if (!eval_table.hasAnyKept(remaining, tile.len)) break;
        const is_else = (w_idx == cs.whens.len);
        const taken = try a.dupe(u64, remaining);
        if (!is_else) {
            try eval_tile.evalFilterMask(a, cs.whens[w_idx].cond, reads, read_meanings, tile, taken);
        }
        // Consume chosen rows BEFORE evaluating THEN (even if THEN yields NULL, rows never fall through).
        for (remaining, taken) |*r, t| r.* &= ~t;
        if (!eval_table.hasAnyKept(taken, tile.len)) continue;
        const branch = (if (is_else) cs.else_ else cs.whens[w_idx].then) orelse continue;
        const bval = try evalBoundVal(a, branch.*, reads, read_meanings, tile, taken);
        try assembly.take(taken, bval, branch.meaning(), cs.meaning);
    }
    return assembly.finish();
}

fn evalCoalesce(
    a: std.mem.Allocator,
    co: bound_expr.BoundExpr.Coalesce,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!c.Column {
    const words = wordCount(tile.len);
    const remaining = try a.alloc(u64, words);
    initMask(remaining, keep, tile.len);
    var assembly = try TileAssembly.init(a, co.meaning.lane(), tile.len);

    for (co.args) |arg| {
        if (!eval_table.hasAnyKept(remaining, tile.len)) break;
        const aval = try evalBoundVal(a, arg.*, reads, read_meanings, tile, remaining);
        try assembly.takeAndClear(remaining, aval, arg.meaning(), co.meaning);
    }
    return assembly.finish();
}

fn evalLeastGreatest(
    a: std.mem.Allocator,
    lg: bound_expr.BoundExpr.LeastGreatest,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!c.Column {
    const words = wordCount(tile.len);
    const active = try a.alloc(u64, words);
    initMask(active, keep, tile.len);
    var assembly = try TileAssembly.init(a, lg.meaning.lane(), tile.len);
    if (!eval_table.hasAnyKept(active, tile.len)) return assembly.finish();

    const want: std.math.Order = if (lg.is_greatest) .gt else .lt;
    for (lg.args) |arg| {
        // Every argument evaluates on all active rows (a faulting later arg still raises).
        const aval = try evalBoundVal(a, arg.*, reads, read_meanings, tile, active);
        if (aval == .null_const) continue;
        for (active, 0..) |w_bits, w| {
            var bits = w_bits;
            if (bits == 0) continue;
            const base = w * 64;
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const sv = readValScalar(aval, row);
                if (sv == .null_) continue;
                const conv = try convertScalar(sv, arg.meaning(), lg.meaning);
                if (!c.isSet(assembly.valid, row)) {
                    assembly.setAt(row, conv);
                } else if (orderScalarRow(lg.meaning.lane(), conv, assembly.getAt(row)) == want) {
                    assembly.setAt(row, conv);
                }
            }
        }
    }
    return assembly.finish();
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

fn evalConcatWs(
    a: std.mem.Allocator,
    cw: bound_expr.BoundExpr.ConcatWs,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!c.Column {
    const out = try a.alloc(c.Text, tile.len);
    @memset(out, "");
    if (!eval_table.hasAnyKept(keep, tile.len)) {
        return .{ .valid = &.{}, .data = .{ .bytes = out } };
    }
    const vals = try a.alloc(Val, cw.args.len);
    for (cw.args, vals) |arg, *dst| {
        dst.* = try evalBoundVal(a, arg.*, reads, read_meanings, tile, keep);
    }
    var bytes: std.ArrayList(u8) = .empty;
    const ranges = try a.alloc([2]usize, tile.len);
    @memset(ranges, .{ 0, 0 });
    const words = wordCount(tile.len);
    for (0..words) |w| {
        const base = w * 64;
        const rem = @min(64, tile.len - base);
        var bits = fullMask(rem);
        if (keep.len > 0) bits &= keep[w];
        while (bits != 0) : (bits &= bits - 1) {
            const row = base + @ctz(bits);
            const start = bytes.items.len;
            var first = true;
            for (vals) |v| {
                const s: ?c.Text = switch (v) {
                    .null_const => null,
                    .bytes_const => |t| t,
                    .column => |col| if (col.valid.len > 0 and !c.isSet(col.valid, row)) null else switch (col.data) {
                        .bytes => |sl| sl[row],
                        .dictionary => |d| d.values.bytes[d.codes[row]],
                        else => return error.TypeMismatch,
                    },
                    else => return error.TypeMismatch,
                };
                if (s) |txt| {
                    if (!first) try bytes.appendSlice(a, cw.sep);
                    try bytes.appendSlice(a, txt);
                    first = false;
                }
            }
            ranges[row] = .{ start, bytes.items.len };
        }
    }
    for (ranges, out) |rg, *dst| dst.* = bytes.items[rg[0]..rg[1]];
    return .{ .valid = &.{}, .data = .{ .bytes = out } };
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
    const lv = try evalBoundVal(a, x.left.*, reads, read_meanings, tile, mask);
    const rv = try evalBoundVal(a, x.right.*, reads, read_meanings, tile, mask);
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
