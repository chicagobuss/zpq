//! Tile-native expression and filter evaluation built from a compile-time operator table.
//!
//! Each table entry declares `(op, kernel)` where `kernel` is a plain typed scalar function. From `kernel`'s signature
//! alone, `comptime` infers its input/output `Lane`s, verifies exhaustive coverage with no duplicates, and generates:
//!   - dictionary evaluation (once per dictionary entry when `dict.len <= kept_rows`, with SIMD code-compare fast paths
//!     when 1 or `n - 1` entries match and branchless table lookup otherwise),
//!   - plain-column evaluation (64-wide SIMD for fixed-width lanes, active-bit-only on sparse or nullable text words),
//!   - a scalar oracle used to test every generated loop against its single-row definition.
//!
//! Safety invariant: lanes excluded by `tile.keep` or `col.valid` may hold arbitrary bytes or out-of-range dictionary
//! codes, so no generated loop ever dereferences a text slice or indexes a dictionary from an inactive or NULL lane.
const std = @import("std");
const c = @import("../contract.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const in_set = @import("../../core/filter/in_set.zig");

const stack_dict_max = 4096;

pub const Scalar = union(c.Lane) {
    boolean: bool,
    int: i64,
    wide: i128,
    double: f64,
    bytes: c.Text,
};

fn laneOf(comptime T: type) c.Lane {
    return switch (T) {
        bool => .boolean,
        i64 => .int,
        i128 => .wide,
        f64 => .double,
        c.Text => .bytes,
        else => @compileError("unsupported kernel scalar type: " ++ @typeName(T)),
    };
}

fn plainSlice(comptime T: type, p: c.Plain) []const T {
    return switch (T) {
        bool => p.boolean,
        i64 => p.int,
        i128 => p.wide,
        f64 => p.double,
        c.Text => p.bytes,
        else => @compileError("unsupported lane type"),
    };
}

fn colSlice(comptime T: type, data: @FieldType(c.Column, "data")) []const T {
    return switch (T) {
        bool => data.boolean,
        i64 => data.int,
        i128 => data.wide,
        f64 => data.double,
        c.Text => data.bytes,
        else => @compileError("unsupported lane type"),
    };
}

fn scalarValue(comptime T: type, s: Scalar) T {
    return switch (T) {
        bool => s.boolean,
        i64 => s.int,
        i128 => s.wide,
        f64 => s.double,
        c.Text => s.bytes,
        else => @compileError("unsupported lane type"),
    };
}

/// Summary of a dictionary match table, enabling zero-load and SIMD code-compare fast paths.
const DictSummary = union(enum) {
    none,
    all,
    only: u32,
    all_except: u32,
    table,

    fn fromCounts(n_dict: usize, hits: usize, last_hit: u32, last_miss: u32) DictSummary {
        if (hits == 0) return .none;
        if (hits == n_dict) return .all;
        if (hits == 1) return .{ .only = last_hit };
        if (hits + 1 == n_dict) return .{ .all_except = last_miss };
        return .table;
    }
};

/// One compiled comparison entry generated from a single `(op, kernel)` declaration.
pub const CmpRule = struct {
    op: filter_ast.Operator,
    lane: c.Lane,
    /// Evaluate `kernel(entry, rhs)` for every dictionary entry. When `intersect` is true, ANDs into `match`.
    eval_dict: *const fn (values: c.Plain, rhs: Scalar, match: []u8, intersect: bool) DictSummary,
    /// Evaluate `kernel(dict[codes[r]], rhs)` directly on the active bits of `mask` (used when `dict.len > kept_rows`).
    eval_dict_sparse: *const fn (values: c.Plain, codes: []const u32, rhs: Scalar, mask: []u64, len: usize) void,
    /// Evaluate `kernel(values[r], rhs)` directly on a plain column, clearing non-matching bits in `mask`.
    eval_plain: *const fn (col: c.Column, rhs: Scalar, mask: []u64, len: usize) void,
    /// Single-row scalar oracle for tests.
    eval_scalar: *const fn (lhs: Scalar, rhs: Scalar) bool,
};

inline fn vecCompareBits(comptime op: filter_ast.Operator, comptime T: type, vals: *const [64]T, rhs: T) u64 {
    if (comptime T == bool) {
        const vb: u64 = @bitCast(@as(@Vector(64, bool), vals.*));
        return switch (op) {
            .Eq => if (rhs) vb else ~vb,
            .NotEq => if (rhs) ~vb else vb,
            .Lt => if (rhs) ~vb else 0,
            .LtEq => if (rhs) ~@as(u64, 0) else ~vb,
            .Gt => if (rhs) 0 else vb,
            .GtEq => if (rhs) vb else ~@as(u64, 0),
        };
    }
    const V = @Vector(64, T);
    const v: V = vals.*;
    const nv: V = @splat(rhs);
    if (comptime T == f64) return @bitCast(filter_ast.floatOp(op, V, v, nv));
    return @bitCast(switch (op) {
        .Eq => v == nv,
        .NotEq => v != nv,
        .Lt => v < nv,
        .LtEq => v <= nv,
        .Gt => v > nv,
        .GtEq => v >= nv,
    });
}

/// Build one `CmpRule` from an operator tag and a plain scalar comparison `fn (T, T) bool`.
fn cmpRule(comptime op: filter_ast.Operator, comptime kernel: anytype) CmpRule {
    const fn_info = @typeInfo(@TypeOf(kernel)).@"fn";
    comptime {
        if (fn_info.param_types.len != 2) @compileError("comparison kernel must take 2 parameters");
        if (fn_info.param_types[0].? != fn_info.param_types[1].?) @compileError("comparison kernel operand types must match");
        if (fn_info.return_type.? != bool) @compileError("comparison kernel must return bool");
    }
    const T = fn_info.param_types[0].?;
    const lane = comptime laneOf(T);

    const Gen = struct {
        fn evalDict(values: c.Plain, rhs_s: Scalar, match: []u8, intersect: bool) DictSummary {
            const vals = plainSlice(T, values);
            const rhs = scalarValue(T, rhs_s);
            var hits: usize = 0;
            var last_hit: u32 = 0;
            var last_miss: u32 = 0;
            if (intersect) {
                for (vals, match, 0..) |v, *m, i| {
                    const hit: u8 = m.* & @as(u8, @intFromBool(kernel(v, rhs)));
                    m.* = hit;
                    if (hit != 0) {
                        hits += 1;
                        last_hit = @intCast(i);
                    } else {
                        last_miss = @intCast(i);
                    }
                }
            } else {
                for (vals, match, 0..) |v, *m, i| {
                    const hit: u8 = @intFromBool(kernel(v, rhs));
                    m.* = hit;
                    if (hit != 0) {
                        hits += 1;
                        last_hit = @intCast(i);
                    } else {
                        last_miss = @intCast(i);
                    }
                }
            }
            return DictSummary.fromCounts(vals.len, hits, last_hit, last_miss);
        }

        fn evalDictSparse(values: c.Plain, codes: []const u32, rhs_s: Scalar, mask: []u64, len: usize) void {
            const vals = plainSlice(T, values);
            const rhs = scalarValue(T, rhs_s);
            const words = wordCount(len);
            for (0..words) |w| {
                var bits = mask[w];
                if (bits == 0) continue;
                const base = w * 64;
                var out: u64 = 0;
                while (bits != 0) : (bits &= bits - 1) {
                    const i: u6 = @intCast(@ctz(bits));
                    const hit: u64 = @intFromBool(kernel(vals[codes[base + i]], rhs));
                    out |= hit << i;
                }
                mask[w] = out;
            }
        }

        fn evalPlain(col: c.Column, rhs_s: Scalar, mask: []u64, len: usize) void {
            const vals = colSlice(T, col.data);
            const rhs = scalarValue(T, rhs_s);
            const full_words = len / 64;
            if (comptime (T == bool or T == i64 or T == f64)) {
                for (0..full_words) |w| {
                    var word = mask[w];
                    if (col.valid.len > 0) word &= col.valid[w];
                    if (word == 0) {
                        mask[w] = 0;
                        continue;
                    }
                    mask[w] = word & vecCompareBits(op, T, vals[w * 64 ..][0..64], rhs);
                }
                if (full_words * 64 < len) {
                    const base = full_words * 64;
                    var word = mask[full_words];
                    if (col.valid.len > 0) word &= col.valid[full_words];
                    var out: u64 = 0;
                    var bits = word;
                    while (bits != 0) : (bits &= bits - 1) {
                        const i: u6 = @intCast(@ctz(bits));
                        out |= @as(u64, @intFromBool(kernel(vals[base + i], rhs))) << i;
                    }
                    mask[full_words] = out;
                }
                return;
            }
            const words = wordCount(len);
            for (0..words) |w| {
                var word = mask[w];
                if (col.valid.len > 0) word &= col.valid[w];
                if (word == 0) {
                    mask[w] = 0;
                    continue;
                }
                const base = w * 64;
                const rem = @min(64, len - base);
                if (word == fullMask(rem)) {
                    var out: u64 = 0;
                    for (vals[base..][0..rem], 0..) |v, i| {
                        out |= @as(u64, @intFromBool(kernel(v, rhs))) << @intCast(i);
                    }
                    mask[w] = out;
                } else {
                    var bits = word;
                    var out: u64 = 0;
                    while (bits != 0) : (bits &= bits - 1) {
                        const i: u6 = @intCast(@ctz(bits));
                        out |= @as(u64, @intFromBool(kernel(vals[base + i], rhs))) << i;
                    }
                    mask[w] = out;
                }
            }
        }

        fn evalScalar(lhs_s: Scalar, rhs_s: Scalar) bool {
            return kernel(scalarValue(T, lhs_s), scalarValue(T, rhs_s));
        }
    };

    return .{
        .op = op,
        .lane = lane,
        .eval_dict = Gen.evalDict,
        .eval_dict_sparse = Gen.evalDictSparse,
        .eval_plain = Gen.evalPlain,
        .eval_scalar = Gen.evalScalar,
    };
}

// Scalar comparison kernels — one rule per `(Operator, Lane)`, total order on floats (NaN > +inf, -0 == +0).
fn cmpBoolEq(a: bool, b: bool) bool {
    return a == b;
}
fn cmpBoolNe(a: bool, b: bool) bool {
    return a != b;
}
fn cmpBoolLt(a: bool, b: bool) bool {
    return !a and b;
}
fn cmpBoolLe(a: bool, b: bool) bool {
    return !a or b;
}
fn cmpBoolGt(a: bool, b: bool) bool {
    return a and !b;
}
fn cmpBoolGe(a: bool, b: bool) bool {
    return a or !b;
}

fn cmpIntEq(a: i64, b: i64) bool {
    return a == b;
}
fn cmpIntNe(a: i64, b: i64) bool {
    return a != b;
}
fn cmpIntLt(a: i64, b: i64) bool {
    return a < b;
}
fn cmpIntLe(a: i64, b: i64) bool {
    return a <= b;
}
fn cmpIntGt(a: i64, b: i64) bool {
    return a > b;
}
fn cmpIntGe(a: i64, b: i64) bool {
    return a >= b;
}

fn cmpWideEq(a: i128, b: i128) bool {
    return a == b;
}
fn cmpWideNe(a: i128, b: i128) bool {
    return a != b;
}
fn cmpWideLt(a: i128, b: i128) bool {
    return a < b;
}
fn cmpWideLe(a: i128, b: i128) bool {
    return a <= b;
}
fn cmpWideGt(a: i128, b: i128) bool {
    return a > b;
}
fn cmpWideGe(a: i128, b: i128) bool {
    return a >= b;
}

fn cmpDoubleEq(a: f64, b: f64) bool {
    return filter_ast.floatOp(.Eq, f64, a, b);
}
fn cmpDoubleNe(a: f64, b: f64) bool {
    return filter_ast.floatOp(.NotEq, f64, a, b);
}
fn cmpDoubleLt(a: f64, b: f64) bool {
    return filter_ast.floatOp(.Lt, f64, a, b);
}
fn cmpDoubleLe(a: f64, b: f64) bool {
    return filter_ast.floatOp(.LtEq, f64, a, b);
}
fn cmpDoubleGt(a: f64, b: f64) bool {
    return filter_ast.floatOp(.Gt, f64, a, b);
}
fn cmpDoubleGe(a: f64, b: f64) bool {
    return filter_ast.floatOp(.GtEq, f64, a, b);
}

fn cmpBytesEq(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.Eq, a, b);
}
fn cmpBytesNe(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.NotEq, a, b);
}
fn cmpBytesLt(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.Lt, a, b);
}
fn cmpBytesLe(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.LtEq, a, b);
}
fn cmpBytesGt(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.Gt, a, b);
}
fn cmpBytesGe(a: c.Text, b: c.Text) bool {
    return filter_ast.applyOpStrComptime(.GtEq, a, b);
}

/// Complete comparison operator table: 6 operators × 5 lanes = 30 rules.
pub const cmp_rules = [_]CmpRule{
    cmpRule(.Eq, cmpBoolEq),
    cmpRule(.NotEq, cmpBoolNe),
    cmpRule(.Lt, cmpBoolLt),
    cmpRule(.LtEq, cmpBoolLe),
    cmpRule(.Gt, cmpBoolGt),
    cmpRule(.GtEq, cmpBoolGe),

    cmpRule(.Eq, cmpIntEq),
    cmpRule(.NotEq, cmpIntNe),
    cmpRule(.Lt, cmpIntLt),
    cmpRule(.LtEq, cmpIntLe),
    cmpRule(.Gt, cmpIntGt),
    cmpRule(.GtEq, cmpIntGe),

    cmpRule(.Eq, cmpWideEq),
    cmpRule(.NotEq, cmpWideNe),
    cmpRule(.Lt, cmpWideLt),
    cmpRule(.LtEq, cmpWideLe),
    cmpRule(.Gt, cmpWideGt),
    cmpRule(.GtEq, cmpWideGe),

    cmpRule(.Eq, cmpDoubleEq),
    cmpRule(.NotEq, cmpDoubleNe),
    cmpRule(.Lt, cmpDoubleLt),
    cmpRule(.LtEq, cmpDoubleLe),
    cmpRule(.Gt, cmpDoubleGt),
    cmpRule(.GtEq, cmpDoubleGe),

    cmpRule(.Eq, cmpBytesEq),
    cmpRule(.NotEq, cmpBytesNe),
    cmpRule(.Lt, cmpBytesLt),
    cmpRule(.LtEq, cmpBytesLe),
    cmpRule(.Gt, cmpBytesGt),
    cmpRule(.GtEq, cmpBytesGe),
};

const op_count = @typeInfo(filter_ast.Operator).@"enum".field_names.len;
const lane_count = @typeInfo(c.Lane).@"enum".field_names.len;

/// Compile-time lookup table `[lane][op] -> index into cmp_rules`; rejects duplicates or missing entries at compile time.
const cmp_dispatch: [lane_count][op_count]usize = blk: {
    var table: [lane_count][op_count]?usize = @splat(@splat(null));
    for (cmp_rules, 0..) |r, i| {
        const li = @backingInt(r.lane);
        const oi = @backingInt(r.op);
        if (table[li][oi] != null) @compileError("duplicate comparison rule in eval_tile.cmp_rules");
        table[li][oi] = i;
    }
    var out: [lane_count][op_count]usize = undefined;
    for (0..lane_count) |li| {
        for (0..op_count) |oi| {
            out[li][oi] = table[li][oi] orelse @compileError("missing comparison rule in eval_tile.cmp_rules");
        }
    }
    break :blk out;
};

fn lookupCmp(lane: c.Lane, op: filter_ast.Operator) *const CmpRule {
    return &cmp_rules[cmp_dispatch[@backingInt(lane)][@backingInt(op)]];
}

// ============================================================
// Tile-native filter evaluation
// ============================================================

/// Whether `filter` can be evaluated entirely on `Tile`s without touching `Batch.Column`.
pub fn canEvaluateFilter(filter: filter_ast.Filter) bool {
    return switch (filter) {
        .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean, .null_check, .like => true,
        .and_filter, .or_filter => |comp| blk: {
            if (comp.in_set != null) break :blk true;
            for (comp.children) |child| if (!canEvaluateFilter(child)) break :blk false;
            break :blk true;
        },
        .lookup, .expr, .expr_like, .expr_in, .expr_null_check => false,
    };
}

pub const Error = error{ OutOfMemory, ColumnNotRead, UnsupportedType };

/// Evaluate `filter` directly over `tile` into a `c.Column` of `.boolean` (valid on every row; false on unkept rows).
/// Returns null if `filter` contains nodes not yet handled on the tile-native path.
pub fn evaluateFilter(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) Error!?c.Column {
    if (!canEvaluateFilter(filter)) return null;
    if (tile.len == 0) return .{ .data = .{ .boolean = &.{} } };
    const words = wordCount(tile.len);
    const mask = try a.alloc(u64, words);
    initMask(mask, tile.keep, tile.len);
    try evalNode(a, filter, reads, read_meanings, tile, mask);
    return try maskToBoolColumn(a, mask, tile.len);
}

/// Result of running the tile-native conjuncts of a mixed `AND` before handing the remaining children to the legacy
/// expression evaluator.
pub const MixedAndResult = union(enum) {
    /// Not a mixed `AND` with any tile-native children.
    none,
    /// Tile-native conjuncts eliminated every row, so remaining children never need to run.
    all_false,
    /// Tile-native conjuncts narrowed the active rows to `mask`; only `remaining` still need evaluation.
    narrowed: struct { mask: []u64, remaining: []const filter_ast.Filter },
};

/// For a top-level `AND` mixing tile-native leaves and expression leaves (e.g. `WHERE y = 2 AND x + 1 > 10`), run all
/// non-failing tile-native children first to narrow the active set without spreading dictionaries.
pub fn narrowMixedAnd(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) Error!MixedAndResult {
    if (filter != .and_filter) return .none;
    const comp = filter.and_filter;
    if (comp.in_set != null or comp.null_member) return .none;
    var native_count: usize = 0;
    for (comp.children) |child| if (canEvaluateFilter(child)) {
        native_count += 1;
    };
    if (native_count == 0 or native_count == comp.children.len) return .none;

    const native = try a.alloc(filter_ast.Filter, native_count);
    const remaining = try a.alloc(filter_ast.Filter, comp.children.len - native_count);
    var ni: usize = 0;
    var ri: usize = 0;
    for (comp.children) |child| {
        if (canEvaluateFilter(child)) {
            native[ni] = child;
            ni += 1;
        } else {
            remaining[ri] = child;
            ri += 1;
        }
    }
    const mask = try a.alloc(u64, wordCount(tile.len));
    initMask(mask, tile.keep, tile.len);
    try evalAnd(a, native, reads, read_meanings, tile, mask);
    if (!anySet(mask)) return .all_false;
    return .{ .narrowed = .{ .mask = mask, .remaining = remaining } };
}

fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

inline fn fullMask(rem: usize) u64 {
    return if (rem >= 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(rem)) - 1;
}

fn initMask(mask: []u64, keep: []const u64, len: usize) void {
    if (keep.len > 0) {
        @memcpy(mask, keep[0..mask.len]);
    } else {
        @memset(mask, ~@as(u64, 0));
    }
    const rem = len & 63;
    if (rem != 0 and mask.len > 0) {
        mask[mask.len - 1] &= (@as(u64, 1) << @intCast(rem)) - 1;
    }
}

fn anySet(mask: []const u64) bool {
    var acc: u64 = 0;
    for (mask) |w| acc |= w;
    return acc != 0;
}

fn countSet(mask: []const u64) usize {
    var total: usize = 0;
    for (mask) |w| total += @popCount(w);
    return total;
}

fn intersectValid(mask: []u64, valid: []const u64) void {
    if (valid.len == 0) return;
    for (mask, valid[0..mask.len]) |*m, v| m.* &= v;
}

fn dictLen(values: c.Plain) usize {
    return switch (values) {
        inline else => |s| s.len,
    };
}

fn colLane(col: c.Column) c.Lane {
    return switch (col.data) {
        .boolean => .boolean,
        .int => .int,
        .wide => .wide,
        .double => .double,
        .bytes => .bytes,
        .dictionary => |d| std.meta.activeTag(d.values),
        .omitted => unreachable,
    };
}

/// Apply a dictionary summary onto `mask`: zero-load for `.none`/`.all`, 64-wide SIMD code comparison for
/// `.only`/`.all_except` (e.g. `y = 2` or `y != 2`), and safe table lookup for `.table`.
fn applyDictSummary(codes: []const u32, match: []const u8, summary: DictSummary, mask: []u64, len: usize) void {
    switch (summary) {
        .none => @memset(mask, 0),
        .all => {},
        .only => |code| applySingleCode(true, codes, code, mask, len),
        .all_except => |code| applySingleCode(false, codes, code, mask, len),
        .table => applyDictMatch(codes, match, mask, len),
    }
}

/// SIMD 64-row code equality/inequality pass (`codes[r] == code` or `!= code`). Safe on nullable/masked tiles because
/// every code slot is readable memory and `mask[w] &= bits` preserves every inactive or NULL zero bit.
fn applySingleCode(comptime eq: bool, codes: []const u32, code: u32, mask: []u64, len: usize) void {
    const V = @Vector(64, u32);
    const target: V = @splat(code);
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const v: V = codes[w * 64 ..][0..64].*;
        const bits: u64 = @bitCast(if (eq) v == target else v != target);
        mask[w] = word & bits;
    }
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const hit = if (eq) codes[base + i] == code else codes[base + i] != code;
            out |= @as(u64, @intFromBool(hit)) << i;
        }
        mask[full_words] = out;
    }
}

/// Apply a precomputed dictionary match table (`0`/`1` per code) onto `mask`, branchlessly on full words and
/// safely via set-bit iteration on partial/nullable words so inactive codes are never indexed.
fn applyDictMatch(codes: []const u32, match: []const u8, mask: []u64, len: usize) void {
    if (match.len == 0) {
        @memset(mask, 0);
        return;
    }
    const words = wordCount(len);
    for (0..words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        const rem = @min(64, len - base);
        if (word == fullMask(rem)) {
            var out: u64 = 0;
            const cs = codes[base..][0..rem];
            for (cs, 0..) |code, i| {
                out |= @as(u64, match[code]) << @intCast(i);
            }
            mask[w] = out;
        } else {
            var bits = word;
            var out: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                out |= @as(u64, match[codes[base + i]]) << i;
            }
            mask[w] = out;
        }
    }
}

/// Unpack a `[]u64` selection mask into a dense `[]bool` column, 64 rows per vector store.
pub fn maskToBoolColumn(a: std.mem.Allocator, mask: []const u64, len: usize) !c.Column {
    const out = try a.alloc(bool, len);
    const full_words = len / 64;
    for (0..full_words) |w| {
        const vec: @Vector(64, bool) = @bitCast(mask[w]);
        out[w * 64 ..][0..64].* = vec;
    }
    const tail = len & 63;
    if (tail != 0) {
        const vec: @Vector(64, bool) = @bitCast(mask[full_words]);
        const arr: [64]bool = vec;
        @memcpy(out[full_words * 64 ..], arr[0..tail]);
    }
    return .{ .data = .{ .boolean = out } };
}

/// Resolved constant comparison against a tile lane, or a constant truth value for out-of-lane literals.
const LeafPlan = union(enum) {
    compare: struct { rule: *const CmpRule, rhs: Scalar },
    always_true,
    always_false,
};

fn planCompareLeaf(filter: filter_ast.Filter, lane: c.Lane, meaning: c.Meaning) ?LeafPlan {
    if (meaning == .null_only) return .always_false;
    return switch (filter) {
        .int32 => |leaf| if (lane == .wide)
            .{ .compare = .{ .rule = lookupCmp(.wide, leaf.op), .rhs = .{ .wide = leaf.value } } }
        else
            .{ .compare = .{ .rule = lookupCmp(.int, leaf.op), .rhs = .{ .int = leaf.value } } },
        .int64 => |leaf| if (lane == .wide)
            .{ .compare = .{ .rule = lookupCmp(.wide, leaf.op), .rhs = .{ .wide = leaf.value } } }
        else
            .{ .compare = .{ .rule = lookupCmp(.int, leaf.op), .rhs = .{ .int = leaf.value } } },
        .uint64 => |leaf| blk: {
            if (lane == .wide) break :blk .{ .compare = .{ .rule = lookupCmp(.wide, leaf.op), .rhs = .{ .wide = leaf.value } } };
            if (std.math.cast(i64, leaf.value)) |v| {
                break :blk .{ .compare = .{ .rule = lookupCmp(.int, leaf.op), .rhs = .{ .int = v } } };
            }
            // Every value in `.int` is <= maxInt(i64) < leaf.value.
            break :blk switch (leaf.op) {
                .Eq, .Gt, .GtEq => .always_false,
                .NotEq, .Lt, .LtEq => .always_true,
            };
        },
        .decimal => |leaf| blk: {
            if (lane == .wide) break :blk .{ .compare = .{ .rule = lookupCmp(.wide, leaf.op), .rhs = .{ .wide = leaf.value } } };
            if (std.math.cast(i64, leaf.value)) |v| {
                break :blk .{ .compare = .{ .rule = lookupCmp(.int, leaf.op), .rhs = .{ .int = v } } };
            }
            const above = leaf.value > 0;
            break :blk switch (leaf.op) {
                .Eq => .always_false,
                .NotEq => .always_true,
                .Gt, .GtEq => if (above) .always_false else .always_true,
                .Lt, .LtEq => if (above) .always_true else .always_false,
            };
        },
        .float => |leaf| .{ .compare = .{ .rule = lookupCmp(.double, leaf.op), .rhs = .{ .double = leaf.value } } },
        .double => |leaf| .{ .compare = .{ .rule = lookupCmp(.double, leaf.op), .rhs = .{ .double = leaf.value } } },
        .string => |leaf| .{ .compare = .{ .rule = lookupCmp(.bytes, leaf.op), .rhs = .{ .bytes = leaf.value } } },
        .boolean => |leaf| .{ .compare = .{ .rule = lookupCmp(.boolean, leaf.op), .rhs = .{ .boolean = leaf.value } } },
        else => null,
    };
}

fn leafLocalCol(filter: filter_ast.Filter) ?usize {
    return switch (filter) {
        .int32 => |l| l.col_idx,
        .int64 => |l| l.col_idx,
        .uint64 => |l| l.col_idx,
        .float => |l| l.col_idx,
        .double => |l| l.col_idx,
        .decimal => |l| l.col_idx,
        .string => |l| l.col_idx,
        .boolean => |l| l.col_idx,
        .like => |l| l.col_idx,
        else => null,
    };
}

fn evalNode(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) Error!void {
    switch (filter) {
        .null_check => |nc| {
            const col = tile.columns[reads[nc.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[nc.col_idx] == .null_only) {
                if (nc.is_not) @memset(mask, 0);
                return;
            }
            if (col.valid.len == 0) {
                if (!nc.is_not) @memset(mask, 0);
                return;
            }
            if (nc.is_not) {
                for (mask, col.valid[0..mask.len]) |*m, v| m.* &= v;
            } else {
                for (mask, col.valid[0..mask.len]) |*m, v| m.* &= ~v;
            }
        },
        .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean => {
            const local = leafLocalCol(filter).?;
            const col = tile.columns[reads[local]];
            if (col.data == .omitted) return error.ColumnNotRead;
            const plan = planCompareLeaf(filter, colLane(col), read_meanings[local]).?;
            try evalCompareLeaf(a, col, plan, mask, tile.len);
        },
        .like => |m| {
            const col = tile.columns[reads[m.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[m.col_idx] == .null_only) {
                @memset(mask, 0);
                return;
            }
            try evalLikeLeaf(a, col, m, mask, tile.len);
        },
        .and_filter => |comp| {
            if (comp.neverTrue(true)) {
                @memset(mask, 0);
                return;
            }
            if (comp.in_set) |set| {
                try evalInSet(a, set, reads, read_meanings, tile, mask);
                return;
            }
            try evalAnd(a, comp.children, reads, read_meanings, tile, mask);
        },
        .or_filter => |comp| {
            if (comp.neverTrue(false)) {
                @memset(mask, 0);
                return;
            }
            if (comp.in_set) |set| {
                try evalInSet(a, set, reads, read_meanings, tile, mask);
                return;
            }
            const acc = try a.alloc(u64, mask.len);
            @memset(acc, 0);
            const branch = try a.alloc(u64, mask.len);
            for (comp.children) |child| {
                var remaining_any: u64 = 0;
                for (branch, mask, acc) |*b, m, already| {
                    const rem = m & ~already;
                    b.* = rem;
                    remaining_any |= rem;
                }
                if (remaining_any == 0) break;
                try evalNode(a, child, reads, read_meanings, tile, branch);
                for (acc, branch) |*dst, b| dst.* |= b;
            }
            @memcpy(mask, acc);
        },
        else => return error.UnsupportedType,
    }
}

/// Evaluate an AND chain, fusing consecutive leaves on the same dictionary column (such as `BETWEEN`) into a single
/// dictionary scan and a single pass over `codes`.
fn evalAnd(
    a: std.mem.Allocator,
    children: []const filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) Error!void {
    var i: usize = 0;
    while (i < children.len) {
        if (!anySet(mask)) return;
        const first = children[i];
        if (leafLocalCol(first)) |local| {
            const col = tile.columns[reads[local]];
            if (col.data == .dictionary and i + 1 < children.len and leafLocalCol(children[i + 1]) == local) {
                var end = i + 2;
                while (end < children.len and leafLocalCol(children[end]) == local) end += 1;
                try evalFusedDictAnd(a, col, read_meanings[local], children[i..end], mask, tile.len);
                i = end;
                continue;
            }
        }
        try evalNode(a, first, reads, read_meanings, tile, mask);
        i += 1;
    }
}

fn evalFusedDictAnd(
    a: std.mem.Allocator,
    col: c.Column,
    meaning: c.Meaning,
    leaves: []const filter_ast.Filter,
    mask: []u64,
    len: usize,
) !void {
    if (meaning == .null_only) {
        @memset(mask, 0);
        return;
    }
    const d = col.data.dictionary;
    const n_dict = dictLen(d.values);
    if (n_dict == 0) {
        @memset(mask, 0);
        return;
    }
    intersectValid(mask, col.valid);
    const kept = countSet(mask);
    if (kept == 0) return;

    if (n_dict > kept) {
        for (leaves) |leaf| {
            switch (leaf) {
                .like => |m| evalLikeDictSparse(d.values.bytes, d.codes, m, mask, len),
                else => {
                    const plan = planCompareLeaf(leaf, colLane(col), meaning).?;
                    switch (plan) {
                        .always_true => {},
                        .always_false => {
                            @memset(mask, 0);
                            return;
                        },
                        .compare => |cmp| cmp.rule.eval_dict_sparse(d.values, d.codes, cmp.rhs, mask, len),
                    }
                },
            }
        }
        return;
    }

    var stack_buf: [stack_dict_max]u8 = undefined;
    const match: []u8 = if (n_dict <= stack_dict_max) stack_buf[0..n_dict] else try a.alloc(u8, n_dict);
    var initialized = false;
    var summary: DictSummary = .all;
    for (leaves) |leaf| {
        switch (leaf) {
            .like => |m| {
                summary = evalLikeDict(d.values.bytes, m, match, initialized);
                initialized = true;
            },
            else => {
                const plan = planCompareLeaf(leaf, colLane(col), meaning).?;
                switch (plan) {
                    .always_true => continue,
                    .always_false => {
                        @memset(mask, 0);
                        return;
                    },
                    .compare => |cmp| {
                        summary = cmp.rule.eval_dict(d.values, cmp.rhs, match, initialized);
                        initialized = true;
                    },
                }
            },
        }
        if (summary == .none) {
            @memset(mask, 0);
            return;
        }
    }
    if (!initialized) return;
    applyDictSummary(d.codes, match, summary, mask, len);
}

fn evalCompareLeaf(
    a: std.mem.Allocator,
    col: c.Column,
    plan: LeafPlan,
    mask: []u64,
    len: usize,
) !void {
    switch (plan) {
        .always_false => {
            @memset(mask, 0);
            return;
        },
        .always_true => {
            intersectValid(mask, col.valid);
            return;
        },
        .compare => |cmp| {
            if (col.data != .dictionary) {
                cmp.rule.eval_plain(col, cmp.rhs, mask, len);
                return;
            }
            const d = col.data.dictionary;
            const n_dict = dictLen(d.values);
            if (n_dict == 0) {
                @memset(mask, 0);
                return;
            }
            intersectValid(mask, col.valid);
            const kept = countSet(mask);
            if (kept == 0) return;
            if (n_dict > kept) {
                cmp.rule.eval_dict_sparse(d.values, d.codes, cmp.rhs, mask, len);
                return;
            }
            var stack_buf: [stack_dict_max]u8 = undefined;
            const match: []u8 = if (n_dict <= stack_dict_max) stack_buf[0..n_dict] else try a.alloc(u8, n_dict);
            const summary = cmp.rule.eval_dict(d.values, cmp.rhs, match, false);
            applyDictSummary(d.codes, match, summary, mask, len);
        },
    }
}

fn evalLikeDict(entries: []const c.Text, m: filter_ast.LikeMatch, match: []u8, intersect: bool) DictSummary {
    var hits: usize = 0;
    var last_hit: u32 = 0;
    var last_miss: u32 = 0;
    if (intersect) {
        for (entries, match, 0..) |entry, *bit, i| {
            const hit: u8 = bit.* & @as(u8, @intFromBool(filter_ast.leafMatches(m, entry) != m.negate));
            bit.* = hit;
            if (hit != 0) {
                hits += 1;
                last_hit = @intCast(i);
            } else {
                last_miss = @intCast(i);
            }
        }
    } else {
        for (entries, match, 0..) |entry, *bit, i| {
            const hit: u8 = @intFromBool(filter_ast.leafMatches(m, entry) != m.negate);
            bit.* = hit;
            if (hit != 0) {
                hits += 1;
                last_hit = @intCast(i);
            } else {
                last_miss = @intCast(i);
            }
        }
    }
    return DictSummary.fromCounts(entries.len, hits, last_hit, last_miss);
}

fn evalLikeDictSparse(entries: []const c.Text, codes: []const u32, m: filter_ast.LikeMatch, mask: []u64, len: usize) void {
    const words = wordCount(len);
    for (0..words) |w| {
        var bits = mask[w];
        if (bits == 0) continue;
        const base = w * 64;
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const hit: u64 = @intFromBool(filter_ast.leafMatches(m, entries[codes[base + i]]) != m.negate);
            out |= hit << i;
        }
        mask[w] = out;
    }
}

fn evalLikeLeaf(
    a: std.mem.Allocator,
    col: c.Column,
    m: filter_ast.LikeMatch,
    mask: []u64,
    len: usize,
) !void {
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const entries = d.values.bytes;
        if (entries.len == 0) {
            @memset(mask, 0);
            return;
        }
        intersectValid(mask, col.valid);
        const kept = countSet(mask);
        if (kept == 0) return;
        if (entries.len > kept) {
            evalLikeDictSparse(entries, d.codes, m, mask, len);
            return;
        }
        var stack_buf: [stack_dict_max]u8 = undefined;
        const match: []u8 = if (entries.len <= stack_dict_max) stack_buf[0..entries.len] else try a.alloc(u8, entries.len);
        const summary = evalLikeDict(entries, m, match, false);
        applyDictSummary(d.codes, match, summary, mask, len);
        return;
    }
    const vals = col.data.bytes;
    const words = wordCount(len);
    for (0..words) |w| {
        var word = mask[w];
        if (col.valid.len > 0) word &= col.valid[w];
        if (word == 0) {
            mask[w] = 0;
            continue;
        }
        const base = w * 64;
        const rem = @min(64, len - base);
        if (word == fullMask(rem)) {
            var out: u64 = 0;
            for (vals[base..][0..rem], 0..) |v, i| {
                out |= @as(u64, @intFromBool(filter_ast.leafMatches(m, v) != m.negate)) << @intCast(i);
            }
            mask[w] = out;
        } else {
            var bits = word;
            var out: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                out |= @as(u64, @intFromBool(filter_ast.leafMatches(m, vals[base + i]) != m.negate)) << i;
            }
            mask[w] = out;
        }
    }
}

fn evalInSet(
    a: std.mem.Allocator,
    set: *const in_set.InSet,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) !void {
    const col = tile.columns[reads[set.col_idx]];
    if (col.data == .omitted) return error.ColumnNotRead;
    if (read_meanings[set.col_idx] == .null_only) {
        @memset(mask, 0);
        return;
    }
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const n_dict = dictLen(d.values);
        if (n_dict == 0) {
            @memset(mask, 0);
            return;
        }
        intersectValid(mask, col.valid);
        const kept = countSet(mask);
        if (kept == 0) return;
        if (n_dict > kept) {
            evalInSetDictSparse(set, d.values, d.codes, mask, tile.len);
            return;
        }
        var stack_buf: [stack_dict_max]u8 = undefined;
        const match: []u8 = if (n_dict <= stack_dict_max) stack_buf[0..n_dict] else try a.alloc(u8, n_dict);
        const summary = evalInSetDict(set, d.values, match);
        applyDictSummary(d.codes, match, summary, mask, tile.len);
        return;
    }
    evalInSetPlain(set, col, mask, tile.len);
}

inline fn probeHit(set: *const in_set.InSet, values: c.Plain, idx: usize) bool {
    const hit = switch (set.probe) {
        .i32 => |*p| if (std.math.cast(i32, values.int[idx])) |v| p.contains(v) else false,
        .i64 => |*p| p.contains(values.int[idx]),
        .u64 => |*p| switch (values) {
            .int => |vs| if (std.math.cast(u64, vs[idx])) |v| p.contains(v) else false,
            .wide => |vs| if (std.math.cast(u64, vs[idx])) |v| p.contains(v) else false,
            else => false,
        },
        .f32 => |*p| p.contains(@floatCast(values.double[idx])),
        .f64 => |*p| p.contains(values.double[idx]),
        .string => |*p| p.contains(values.bytes[idx]),
    };
    return hit != set.negated;
}

fn evalInSetDict(set: *const in_set.InSet, values: c.Plain, match: []u8) DictSummary {
    var hits: usize = 0;
    var last_hit: u32 = 0;
    var last_miss: u32 = 0;
    for (match, 0..) |*m, i| {
        const hit: u8 = @intFromBool(probeHit(set, values, i));
        m.* = hit;
        if (hit != 0) {
            hits += 1;
            last_hit = @intCast(i);
        } else {
            last_miss = @intCast(i);
        }
    }
    return DictSummary.fromCounts(match.len, hits, last_hit, last_miss);
}

fn evalInSetDictSparse(set: *const in_set.InSet, values: c.Plain, codes: []const u32, mask: []u64, len: usize) void {
    const words = wordCount(len);
    for (0..words) |w| {
        var bits = mask[w];
        if (bits == 0) continue;
        const base = w * 64;
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const hit: u64 = @intFromBool(probeHit(set, values, codes[base + i]));
            out |= hit << i;
        }
        mask[w] = out;
    }
}

fn evalInSetPlain(set: *const in_set.InSet, col: c.Column, mask: []u64, len: usize) void {
    const plain: c.Plain = switch (col.data) {
        .boolean => |v| .{ .boolean = v },
        .int => |v| .{ .int = v },
        .wide => |v| .{ .wide = v },
        .double => |v| .{ .double = v },
        .bytes => |v| .{ .bytes = v },
        .dictionary, .omitted => unreachable,
    };
    const words = wordCount(len);
    for (0..words) |w| {
        var word = mask[w];
        if (col.valid.len > 0) word &= col.valid[w];
        if (word == 0) {
            mask[w] = 0;
            continue;
        }
        const base = w * 64;
        const rem = @min(64, len - base);
        if (word == fullMask(rem)) {
            var out: u64 = 0;
            for (0..rem) |i| {
                out |= @as(u64, @intFromBool(probeHit(set, plain, base + i))) << @intCast(i);
            }
            mask[w] = out;
        } else {
            var bits = word;
            var out: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                out |= @as(u64, @intFromBool(probeHit(set, plain, base + i))) << i;
            }
            mask[w] = out;
        }
    }
}

// ============================================================
// Tests — auto-generated loop-vs-scalar oracle + filter edge cases
// ============================================================

const testing = std.testing;

test "eval_tile: every comparison rule matches its scalar oracle across plain, dict, sparse dict, NULLs, and masked lanes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const n: usize = 131; // spans 3 words including a partial tail word
    const words = wordCount(n);
    const keep = try a.alloc(u64, words);
    const sparse_keep = try a.alloc(u64, words);
    const valid = try a.alloc(u64, words);
    @memset(keep, 0);
    @memset(sparse_keep, 0);
    @memset(valid, 0);
    for (0..n) |i| {
        if (i % 7 != 0) keep[i >> 6] |= @as(u64, 1) << @truncate(i);
        if (i % 5 != 0) valid[i >> 6] |= @as(u64, 1) << @truncate(i);
    }
    // Only 1 active valid row (< dict.len for every lane) to force eval_dict_sparse.
    sparse_keep[0] |= @as(u64, 1) << 1;

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const dict_bool = [_]bool{ false, true };
    const dict_int = [_]i64{ std.math.minInt(i64), -5, 0, 2, 42, std.math.maxInt(i64) };
    const dict_wide = [_]i128{ std.math.minInt(i128), -1, 0, 9_223_372_036_854_775_809, std.math.maxInt(i128) };
    const dict_double = [_]f64{ -inf, -1.5, -0.0, 0.0, 2.5, inf, nan };
    const dict_bytes = [_]c.Text{ "", "a", "ab", "b", "zzz" };

    const rhs_per_lane = [_]Scalar{
        .{ .boolean = true },
        .{ .int = 2 },
        .{ .wide = 9_223_372_036_854_775_809 },
        .{ .double = 0.0 },
        .{ .bytes = "ab" },
    };
    const rhs_nan: Scalar = .{ .double = nan };

    inline for (cmp_rules) |rule| {
        const rhs_list: []const Scalar = if (rule.lane == .double) &.{ rhs_per_lane[@backingInt(rule.lane)], rhs_nan } else &.{rhs_per_lane[@backingInt(rule.lane)]};
        for (rhs_list) |rhs| {
            const plain_vals: c.Plain = switch (rule.lane) {
                .boolean => .{ .boolean = &dict_bool },
                .int => .{ .int = &dict_int },
                .wide => .{ .wide = &dict_wide },
                .double => .{ .double = &dict_double },
                .bytes => .{ .bytes = &dict_bytes },
            };
            const dlen = dictLen(plain_vals);

            // Poison unkept/NULL lanes with out-of-range codes to verify they are never dereferenced.
            const codes = try a.alloc(u32, n);
            for (codes, 0..) |*cd, i| {
                cd.* = if (c.isSet(keep, i) and c.isSet(valid, i))
                    @intCast(i % dlen)
                else
                    std.math.maxInt(u32);
            }

            const plain_col: c.Column = switch (rule.lane) {
                .boolean => blk: {
                    const vs = try a.alloc(bool, n);
                    for (vs, 0..) |*v, i| v.* = if (c.isSet(keep, i) and c.isSet(valid, i)) dict_bool[i % dlen] else false;
                    break :blk .{ .valid = valid, .data = .{ .boolean = vs } };
                },
                .int => blk: {
                    const vs = try a.alloc(i64, n);
                    for (vs, 0..) |*v, i| v.* = if (c.isSet(keep, i) and c.isSet(valid, i)) dict_int[i % dlen] else 0;
                    break :blk .{ .valid = valid, .data = .{ .int = vs } };
                },
                .wide => blk: {
                    const vs = try a.alloc(i128, n);
                    for (vs, 0..) |*v, i| v.* = if (c.isSet(keep, i) and c.isSet(valid, i)) dict_wide[i % dlen] else 0;
                    break :blk .{ .valid = valid, .data = .{ .wide = vs } };
                },
                .double => blk: {
                    const vs = try a.alloc(f64, n);
                    for (vs, 0..) |*v, i| v.* = if (c.isSet(keep, i) and c.isSet(valid, i)) dict_double[i % dlen] else nan;
                    break :blk .{ .valid = valid, .data = .{ .double = vs } };
                },
                .bytes => blk: {
                    const vs = try a.alloc(c.Text, n);
                    for (vs, 0..) |*v, i| v.* = if (c.isSet(keep, i) and c.isSet(valid, i)) dict_bytes[i % dlen] else "";
                    break :blk .{ .valid = valid, .data = .{ .bytes = vs } };
                },
            };
            const dict_col: c.Column = .{ .valid = valid, .data = .{ .dictionary = .{ .values = plain_vals, .codes = codes } } };

            const mask_plain = try a.alloc(u64, words);
            initMask(mask_plain, keep, n);
            try evalCompareLeaf(a, plain_col, .{ .compare = .{ .rule = &rule, .rhs = rhs } }, mask_plain, n);

            const mask_dict = try a.alloc(u64, words);
            initMask(mask_dict, keep, n);
            try evalCompareLeaf(a, dict_col, .{ .compare = .{ .rule = &rule, .rhs = rhs } }, mask_dict, n);

            const mask_sparse = try a.alloc(u64, words);
            initMask(mask_sparse, sparse_keep, n);
            try evalCompareLeaf(a, dict_col, .{ .compare = .{ .rule = &rule, .rhs = rhs } }, mask_sparse, n);

            for (0..n) |i| {
                const expected = if (!c.isSet(keep, i) or !c.isSet(valid, i)) false else blk: {
                    const lhs: Scalar = switch (rule.lane) {
                        .boolean => .{ .boolean = dict_bool[i % dlen] },
                        .int => .{ .int = dict_int[i % dlen] },
                        .wide => .{ .wide = dict_wide[i % dlen] },
                        .double => .{ .double = dict_double[i % dlen] },
                        .bytes => .{ .bytes = dict_bytes[i % dlen] },
                    };
                    break :blk rule.eval_scalar(lhs, rhs);
                };
                try testing.expectEqual(expected, c.isSet(mask_plain, i));
                try testing.expectEqual(expected, c.isSet(mask_dict, i));
                try testing.expectEqual(expected and c.isSet(sparse_keep, i), c.isSet(mask_sparse, i));
            }
        }
    }
}

test "eval_tile: dictionary single-code SIMD, BETWEEN fusion, IN, LIKE, IS NULL, and mask<->bool roundtrip" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const n: usize = 130;
    const dict_y = [_]i64{ 0, 2, 10, 15, 20, 99 };
    const dict_s = [_]c.Text{ "alpha", "beta", "alphabet", "gamma" };
    const codes_y = try a.alloc(u32, n);
    const codes_s = try a.alloc(u32, n);
    for (0..n) |i| {
        codes_y[i] = @intCast(i % dict_y.len);
        codes_s[i] = @intCast(i % dict_s.len);
    }
    const valid_y = try a.alloc(u64, wordCount(n));
    @memset(valid_y, ~@as(u64, 0));
    valid_y[0] &= ~@as(u64, 1 << 3); // row 3 is NULL
    codes_y[3] = std.math.maxInt(u32); // poisoned code on NULL row

    const tile: c.Tile = .{
        .len = n,
        .columns = &.{
            .{ .valid = valid_y, .data = .{ .dictionary = .{ .values = .{ .int = &dict_y }, .codes = codes_y } } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_s }, .codes = codes_s } } },
        },
    };
    const reads = [_]usize{ 0, 1 };
    const meanings = [_]c.Meaning{ c.Meaning.int32, .text };

    // Single-code equality (`y = 2`) and inequality (`y != 2`) exercise `.only` and `.all_except` SIMD paths.
    const eq2 = filter_ast.Filter{ .int32 = .{ .col_idx = 0, .op = .Eq, .value = 2 } };
    const out_eq2 = (try evaluateFilter(a, eq2, &reads, &meanings, tile)).?;
    const ne2 = filter_ast.Filter{ .int32 = .{ .col_idx = 0, .op = .NotEq, .value = 2 } };
    const out_ne2 = (try evaluateFilter(a, ne2, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        try testing.expectEqual(i != 3 and dict_y[i % dict_y.len] == 2, out_eq2.data.boolean[i]);
        try testing.expectEqual(i != 3 and dict_y[i % dict_y.len] != 2, out_ne2.data.boolean[i]);
    }

    // Fused dictionary BETWEEN: y >= 10 AND y <= 20 AND s LIKE 'alpha%'
    const between_and = filter_ast.Filter{ .and_filter = .{ .children = &.{
        .{ .int32 = .{ .col_idx = 0, .op = .GtEq, .value = 10 } },
        .{ .int32 = .{ .col_idx = 0, .op = .LtEq, .value = 20 } },
        .{ .like = .{ .col_idx = 1, .kind = .prefix, .operand = "alpha", .negate = false } },
    } } };
    const out = (try evaluateFilter(a, between_and, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        const y_ok = i != 3 and dict_y[i % dict_y.len] >= 10 and dict_y[i % dict_y.len] <= 20;
        const s_ok = std.mem.startsWith(u8, dict_s[i % dict_s.len], "alpha");
        try testing.expectEqual(y_ok and s_ok, out.data.boolean[i]);
    }

    // ILIKE (case-folded general pattern) on dictionary column.
    const ilike = filter_ast.Filter{ .like = .{ .col_idx = 1, .kind = .general, .operand = "alpha%", .negate = false, .fold = true } };
    const out_ilike = (try evaluateFilter(a, ilike, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        try testing.expectEqual(std.ascii.startsWithIgnoreCase(dict_s[i % dict_s.len], "alpha"), out_ilike.data.boolean[i]);
    }

    // IS NULL on row 3 only.
    const is_null = filter_ast.Filter{ .null_check = .{ .col_idx = 0, .is_not = false } };
    const out_null = (try evaluateFilter(a, is_null, &reads, &meanings, tile)).?;
    for (0..n) |i| try testing.expectEqual(i == 3, out_null.data.boolean[i]);

    // IN set on dictionary column.
    const set = try a.create(in_set.InSet);
    set.* = .{ .col_idx = 0, .negated = false, .probe = .{ .i32 = try in_set.NumSet(i32).init(a, &.{ 2, 20 }) } };
    const in_f = filter_ast.Filter{ .or_filter = .{ .children = &.{}, .in_set = set } };
    const out_in = (try evaluateFilter(a, in_f, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        const expected = i != 3 and (dict_y[i % dict_y.len] == 2 or dict_y[i % dict_y.len] == 20);
        try testing.expectEqual(expected, out_in.data.boolean[i]);
    }
}
