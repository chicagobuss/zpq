//! Tile-native filter evaluation built from a single-definition compile-time operator table.
//!
//! Each comparison operator is defined once over `anytype` (`cmpOp`) with lane rules in one place per lane
//! (boolean ordering via `@intFromBool`, float total order with `NaN > +inf` via `floatOp`, and byte slices).
//! A `comptime` loop over `Lane × Operator` generates every rule's plain-column loop (explicit `@Vector(64, T)`
//! bulk + scalar tail on vectorizable lanes, or explicitly `.scalar_only` with a reason for `.wide` and `.bytes`),
//! sparse dictionary loop, and scalar oracle.
//!
//! Unified single-column dictionary rule: any infallible, null-rejecting filter subtree that reads only one
//! dictionary column (`=`, `!=`, `<`, `BETWEEN`, `IN`, `LIKE`, `AND`, `OR`, ...) with `dict.len <= kept_rows`
//! evaluates recursively over `dict.values` as a plain tile (getting 64-wide SIMD over the dictionary for free)
//! into a bitmask, summarizes it via `@popCount`/`@ctz`, and maps `codes` once (64-wide SIMD `v == @splat(code)`
//! when 1 or `n - 1` entries match, or branchless table lookup otherwise).
//!
//! Safety invariant: lanes excluded by `tile.keep` or `col.valid` may hold arbitrary bytes or out-of-range dictionary
//! codes, so no generated loop ever dereferences a text slice or indexes a dictionary from an inactive or NULL lane.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const in_set = @import("../../core/filter/in_set.zig");
const eval_arith = @import("eval_arith.zig");

const stack_dict_max = 4096;
const stack_dict_words = stack_dict_max / 64;

pub const Error = error{ OutOfMemory, ColumnNotRead, UnsupportedType };

/// One row-exact deterministic evaluation failure: `row` is a zero-based physical lane of the tile (even under `keep`).
pub const Failure = struct { row: usize, err: anyerror };

pub const Scalar = union(c.Lane) {
    boolean: bool,
    int: i64,
    wide: i128,
    double: f64,
    bytes: c.Text,
};

/// How a table entry executes over plain columns: explicit SIMD bulk + scalar tail, or scalar-only with a named reason
/// so no numeric kernel silently falls back to one-at-a-time execution under Zig 0.17.1 (loop vectorizer disabled).
pub const ExecMode = union(enum) {
    vector: usize,
    scalar_only: ScalarReason,
};

pub const ScalarReason = enum {
    variable_bytes,
    wide_128,
    no_vec_mul64,
    division,
};

fn laneType(comptime lane: c.Lane) type {
    return switch (lane) {
        .boolean => bool,
        .int => i64,
        .wide => i128,
        .double => f64,
        .bytes => c.Text,
    };
}

fn cmpMode(comptime lane: c.Lane) ExecMode {
    return switch (lane) {
        .boolean, .int, .double => .{ .vector = 64 },
        .wide => .{ .scalar_only = .wide_128 },
        .bytes => .{ .scalar_only = .variable_bytes },
    };
}

fn BoolOf(comptime V: type) type {
    return if (@typeInfo(V) == .vector) @Vector(@typeInfo(V).vector.len, bool) else bool;
}

/// Single definition of all six comparison operators across both scalar `T` and `@Vector(N, T)`.
/// Lane rules (boolean ordering, float total order with NaN > +inf and -0 == +0, byte slices) live once per lane.
pub inline fn cmpOp(comptime op: filter_ast.Operator, comptime T: type, a: anytype, b: anytype) BoolOf(@TypeOf(a)) {
    if (comptime T == bool) {
        const ai = @intFromBool(a);
        const bi = @intFromBool(b);
        return switch (op) {
            .Eq => ai == bi,
            .NotEq => ai != bi,
            .Lt => ai < bi,
            .LtEq => ai <= bi,
            .Gt => ai > bi,
            .GtEq => ai >= bi,
        };
    }
    if (comptime T == f64) return filter_ast.floatOp(op, @TypeOf(a), a, b);
    if (comptime T == c.Text) return filter_ast.applyOpStrComptime(op, a, b);
    return switch (op) {
        .Eq => a == b,
        .NotEq => a != b,
        .Lt => a < b,
        .LtEq => a <= b,
        .Gt => a > b,
        .GtEq => a >= b,
    };
}

fn plainSlice(comptime lane: c.Lane, p: c.Plain) []const laneType(lane) {
    return @field(p, @tagName(lane));
}

fn colSlice(comptime lane: c.Lane, data: @FieldType(c.Column, "data")) []const laneType(lane) {
    return @field(data, @tagName(lane));
}

fn scalarValue(comptime lane: c.Lane, s: Scalar) laneType(lane) {
    return @field(s, @tagName(lane));
}

fn plainToColumnData(p: c.Plain) @FieldType(c.Column, "data") {
    return switch (p) {
        .boolean => |v| .{ .boolean = v },
        .int => |v| .{ .int = v },
        .wide => |v| .{ .wide = v },
        .double => |v| .{ .double = v },
        .bytes => |v| .{ .bytes = v },
    };
}

/// Summary of a dictionary match bitmask, enabling zero-load and SIMD code-compare fast paths.
const DictSummary = union(enum) {
    none,
    all,
    only: u32,
    all_except: u32,
    table,

    fn fromBitMask(bits: []const u64, n_dict: usize) DictSummary {
        var hits: usize = 0;
        var last_hit: u32 = 0;
        var last_miss: u32 = 0;
        for (bits, 0..) |word, w| {
            const base = w * 64;
            const rem = @min(64, n_dict - base);
            const valid_word = word & fullMask(rem);
            const c_hit = @popCount(valid_word);
            hits += c_hit;
            if (c_hit != 0) last_hit = @intCast(base + @ctz(valid_word));
            const inv = (~valid_word) & fullMask(rem);
            if (inv != 0) last_miss = @intCast(base + @ctz(inv));
        }
        if (hits == 0) return .none;
        if (hits == n_dict) return .all;
        if (hits == 1) return .{ .only = last_hit };
        if (hits + 1 == n_dict) return .{ .all_except = last_miss };
        return .table;
    }
};

/// One compiled comparison rule generated from `(lane, op)` via `cmpOp`.
pub const CmpRule = struct {
    op: filter_ast.Operator,
    lane: c.Lane,
    mode: ExecMode,
    /// Evaluate `cmpOp(dict[codes[r]], rhs)` directly on active bits of `mask` (used when `dict.len > kept_rows`).
    eval_dict_sparse: *const fn (values: c.Plain, codes: []const u32, rhs: Scalar, mask: []u64, len: usize) void,
    /// Evaluate `cmpOp(values[r], rhs)` on a plain column, clearing non-matching bits in `mask`.
    eval_plain: *const fn (col: c.Column, rhs: Scalar, mask: []u64, len: usize) void,
    /// Single-row scalar oracle for tests.
    eval_scalar: *const fn (lhs: Scalar, rhs: Scalar) bool,
};

fn makeCmpRule(comptime lane: c.Lane, comptime op: filter_ast.Operator) CmpRule {
    const T = laneType(lane);
    const mode = comptime cmpMode(lane);

    const Gen = struct {
        fn evalDictSparse(values: c.Plain, codes: []const u32, rhs_s: Scalar, mask: []u64, len: usize) void {
            shapes.mark(.eval_tile_dict_sparse);
            const vals = plainSlice(lane, values);
            const rhs = scalarValue(lane, rhs_s);
            const words = wordCount(len);
            for (0..words) |w| {
                var bits = mask[w];
                if (bits == 0) continue;
                const base = w * 64;
                var out: u64 = 0;
                while (bits != 0) : (bits &= bits - 1) {
                    const i: u6 = @intCast(@ctz(bits));
                    const hit: u64 = @intFromBool(cmpOp(op, T, vals[codes[base + i]], rhs));
                    out |= hit << i;
                }
                mask[w] = out;
            }
        }

        fn evalPlain(col: c.Column, rhs_s: Scalar, mask: []u64, len: usize) void {
            const vals = colSlice(lane, col.data);
            const rhs = scalarValue(lane, rhs_s);
            switch (comptime mode) {
                .vector => |N| {
                    shapes.mark(.eval_tile_vec);
                    comptime std.debug.assert(N == 64);
                    const V = @Vector(N, T);
                    const nv: V = @splat(rhs);
                    const full_words = len / 64;
                    for (0..full_words) |w| {
                        var word = mask[w];
                        if (col.valid.len > 0) word &= col.valid[w];
                        if (word == 0) {
                            mask[w] = 0;
                            continue;
                        }
                        const v: V = vals[w * 64 ..][0..64].*;
                        mask[w] = word & @as(u64, @bitCast(cmpOp(op, T, v, nv)));
                    }
                    if (full_words * 64 < len) {
                        const base = full_words * 64;
                        var word = mask[full_words];
                        if (col.valid.len > 0) word &= col.valid[full_words];
                        var out: u64 = 0;
                        var bits = word;
                        while (bits != 0) : (bits &= bits - 1) {
                            const i: u6 = @intCast(@ctz(bits));
                            out |= @as(u64, @intFromBool(cmpOp(op, T, vals[base + i], rhs))) << i;
                        }
                        mask[full_words] = out;
                    }
                },
                .scalar_only => {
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
                                out |= @as(u64, @intFromBool(cmpOp(op, T, v, rhs))) << @intCast(i);
                            }
                            mask[w] = out;
                        } else {
                            var bits = word;
                            var out: u64 = 0;
                            while (bits != 0) : (bits &= bits - 1) {
                                const i: u6 = @intCast(@ctz(bits));
                                out |= @as(u64, @intFromBool(cmpOp(op, T, vals[base + i], rhs))) << i;
                            }
                            mask[w] = out;
                        }
                    }
                },
            }
        }

        fn evalScalar(lhs_s: Scalar, rhs_s: Scalar) bool {
            return cmpOp(op, T, scalarValue(lane, lhs_s), scalarValue(lane, rhs_s));
        }
    };

    return .{
        .op = op,
        .lane = lane,
        .mode = mode,
        .eval_dict_sparse = Gen.evalDictSparse,
        .eval_plain = Gen.evalPlain,
        .eval_scalar = Gen.evalScalar,
    };
}

const op_count = @typeInfo(filter_ast.Operator).@"enum".field_names.len;
const lane_count = @typeInfo(c.Lane).@"enum".field_names.len;

/// Complete comparison operator table: 5 lanes × 6 operators = 30 rules, all generated from `cmpOp`.
pub const cmp_rules: [lane_count * op_count]CmpRule = blk: {
    var out: [lane_count * op_count]CmpRule = undefined;
    for (0..lane_count) |li| {
        const lane: c.Lane = @fromBackingInt(@intCast(li));
        for (0..op_count) |oi| {
            const op: filter_ast.Operator = @fromBackingInt(@intCast(oi));
            out[li * op_count + oi] = makeCmpRule(lane, op);
        }
    }
    break :blk out;
};

fn lookupCmp(lane: c.Lane, op: filter_ast.Operator) *const CmpRule {
    return &cmp_rules[@backingInt(lane) * op_count + @backingInt(op)];
}

// ============================================================
// Tile-native filter evaluation
// ============================================================

/// Whether `filter` can be evaluated entirely on `Tile`s without touching `Batch.Column`.
pub fn canEvaluateFilter(filter: filter_ast.Filter, read_meanings: []const c.Meaning) bool {
    return switch (filter) {
        .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean, .null_check, .like => true,
        .expr => |x| eval_arith.canCompareExpr(x, read_meanings),
        .expr_null_check => |m| eval_arith.canEvaluateExpr(m.expr.*, read_meanings),
        .and_filter, .or_filter => |comp| blk: {
            if (comp.in_set != null) break :blk true;
            for (comp.children) |child| if (!canEvaluateFilter(child, read_meanings)) break :blk false;
            break :blk true;
        },
        .lookup, .expr_like, .expr_in => false,
    };
}

/// If `filter` is an infallible, strictly null-rejecting subtree (no `.null_check`) reading only one local column,
/// return that local column index; else null. Such subtrees evaluate once over a dictionary's plain `values`.
fn singleValueCol(filter: filter_ast.Filter) ?usize {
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
        .and_filter, .or_filter => |comp| blk: {
            if (comp.neverTrue(filter == .and_filter)) break :blk null;
            if (comp.in_set) |set| break :blk set.col_idx;
            if (comp.children.len == 0) break :blk null;
            const first = singleValueCol(comp.children[0]) orelse break :blk null;
            for (comp.children[1..]) |child| {
                if (singleValueCol(child) != first) break :blk null;
            }
            break :blk first;
        },
        // `null_check` can keep NULL rows (e.g. `x IS NULL OR x = 2`), and `.expr` may fault on unused dict entries.
        .null_check, .lookup, .expr, .expr_like, .expr_in, .expr_null_check => null,
    };
}

/// Evaluate `filter` directly over `tile` into a `c.Column` of `.boolean` (valid on every row; false on unkept rows).
/// Returns null if `filter` contains nodes not yet handled on the tile-native path.
pub fn evaluateFilter(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) anyerror!?c.Column {
    if (!canEvaluateFilter(filter, read_meanings)) return null;
    if (tile.len == 0) return .{ .data = .{ .boolean = &.{} } };
    const words = wordCount(tile.len);
    const mask = try a.alloc(u64, words);
    initMask(mask, tile.keep, tile.len);
    try evalNode(a, filter, reads, read_meanings, tile, mask);
    return try maskToBoolColumn(a, mask, tile.len);
}

/// Result of running the leading tile-native conjuncts of a mixed `AND` before handing remaining children to legacy eval.
pub const MixedAndResult = union(enum) {
    none,
    all_false,
    narrowed: struct { mask: []u64, remaining: []const filter_ast.Filter },
};

/// For a top-level `AND` whose leading conjuncts are tile-native (e.g. `WHERE y = 2 AND UPPER(s) = 'A'`), run only that
/// leading native prefix first to narrow the active set without spreading dictionaries. Never reorders a later native
/// leaf ahead of an earlier computed (potentially faulting) child, preserving left-to-right fault semantics.
pub fn narrowMixedAnd(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) anyerror!MixedAndResult {
    if (filter != .and_filter) return .none;
    const comp = filter.and_filter;
    if (comp.in_set != null or comp.null_member) return .none;
    var prefix: usize = 0;
    while (prefix < comp.children.len and canEvaluateFilter(comp.children[prefix], read_meanings)) : (prefix += 1) {}
    if (prefix == 0 or prefix == comp.children.len) return .none;

    const mask = try a.alloc(u64, wordCount(tile.len));
    initMask(mask, tile.keep, tile.len);
    try evalAndChildren(a, comp.children[0..prefix], reads, read_meanings, tile, mask);
    if (!anySet(mask)) return .all_false;
    return .{ .narrowed = .{ .mask = mask, .remaining = comp.children[prefix..] } };
}

pub fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

pub inline fn fullMask(rem: usize) u64 {
    return if (rem >= 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(rem)) - 1;
}

pub fn initMask(mask: []u64, keep: []const u64, len: usize) void {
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

/// Apply a dictionary match bitmask onto `mask`: zero-load for `.none`/`.all`, 64-wide SIMD code comparison for
/// `.only`/`.all_except`, and SIMD-unpacked byte-table lookup for `.table`.
fn applyDictBitMask(
    a: std.mem.Allocator,
    codes: []const u32,
    dict_bits: []const u64,
    n_dict: usize,
    mask: []u64,
    len: usize,
) !void {
    switch (DictSummary.fromBitMask(dict_bits, n_dict)) {
        .none => @memset(mask, 0),
        .all => {},
        .only => |code| applySingleCode(true, codes, code, mask, len),
        .all_except => |code| applySingleCode(false, codes, code, mask, len),
        .table => {
            var stack_match: [stack_dict_max]u8 = undefined;
            const match: []u8 = if (n_dict <= stack_dict_max) stack_match[0..n_dict] else try a.alloc(u8, n_dict);
            unpackMaskToBytes(dict_bits, match, n_dict);
            applyDictMatch(codes, match, mask, len);
        },
    }
}

/// Unpack a `[]u64` bitmask into `[]u8` (`0`/`1`), 64 entries per SIMD store.
fn unpackMaskToBytes(bits: []const u64, out: []u8, len: usize) void {
    const full_words = len / 64;
    for (0..full_words) |w| {
        const vec: @Vector(64, bool) = @bitCast(bits[w]);
        const bytes: @Vector(64, u8) = @intFromBool(vec);
        out[w * 64 ..][0..64].* = bytes;
    }
    const tail = len & 63;
    if (tail != 0) {
        const vec: @Vector(64, bool) = @bitCast(bits[full_words]);
        const bytes: [64]u8 = @as(@Vector(64, u8), @intFromBool(vec));
        @memcpy(out[full_words * 64 ..], bytes[0..tail]);
    }
}

/// SIMD 64-row code equality/inequality pass (`codes[r] == code` or `!= code`). Safe on nullable/masked tiles because
/// every code slot is readable memory and `mask[w] &= bits` preserves every inactive or NULL zero bit.
fn applySingleCode(comptime eq: bool, codes: []const u32, code: u32, mask: []u64, len: usize) void {
    shapes.mark(.eval_tile_dict_single_code);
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

/// Evaluate a single-column infallible, null-rejecting subtree over a dictionary's plain `values` as a 1-column tile,
/// returning true if handled (when `n_dict <= kept_rows`), or false to fall through to sparse per-row evaluation.
fn tryEvalDictSubtree(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    local: usize,
    col: c.Column,
    meaning: c.Meaning,
    mask: []u64,
    len: usize,
) anyerror!bool {
    if (col.data != .dictionary) return false;
    if (meaning == .null_only) {
        @memset(mask, 0);
        return true;
    }
    const d = col.data.dictionary;
    const n_dict = dictLen(d.values);
    if (n_dict == 0) {
        @memset(mask, 0);
        return true;
    }
    intersectValid(mask, col.valid);
    const kept = countSet(mask);
    if (kept == 0) return true;
    if (n_dict > kept) return false;
    shapes.mark(.eval_tile_dict_subtree);

    const dict_words = wordCount(n_dict);
    var stack_bits: [stack_dict_words]u64 = undefined;
    const dict_mask: []u64 = if (dict_words <= stack_dict_words)
        stack_bits[0..dict_words]
    else
        try a.alloc(u64, dict_words);
    initMask(dict_mask, &.{}, n_dict);

    // Map `local` -> slot 0 of the 1-column plain dictionary tile without allocating for typical local indices.
    var stack_reads: [64]usize = undefined;
    var stack_means: [64]c.Meaning = undefined;
    const d_reads: []usize = if (local < stack_reads.len) stack_reads[0 .. local + 1] else try a.alloc(usize, local + 1);
    const d_means: []c.Meaning = if (local < stack_means.len) stack_means[0 .. local + 1] else try a.alloc(c.Meaning, local + 1);
    d_reads[local] = 0;
    d_means[local] = meaning;

    const dict_col = [_]c.Column{.{ .data = plainToColumnData(d.values) }};
    const dict_tile: c.Tile = .{ .len = n_dict, .columns = &dict_col };
    try evalNode(a, filter, d_reads, d_means, dict_tile, dict_mask);
    try applyDictBitMask(a, d.codes, dict_mask, n_dict, mask, len);
    return true;
}

/// Evaluate a slice of infallible `AND` children, grouping consecutive children on the same dictionary column so they
/// run together once over `dict.values` via `tryEvalDictSubtree`.
fn evalAndChildren(
    a: std.mem.Allocator,
    children: []const filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    var i: usize = 0;
    while (i < children.len) {
        if (!anySet(mask)) return;
        if (singleValueCol(children[i])) |local| {
            if (tile.columns[reads[local]].data == .dictionary and
                i + 1 < children.len and singleValueCol(children[i + 1]) == local)
            {
                var end = i + 2;
                while (end < children.len and singleValueCol(children[end]) == local) end += 1;
                if (!(i == 0 and end == children.len)) {
                    const sub: filter_ast.Filter = .{ .and_filter = .{ .children = children[i..end] } };
                    if (try tryEvalDictSubtree(a, sub, local, tile.columns[reads[local]], read_meanings[local], mask, tile.len)) {
                        i = end;
                        continue;
                    }
                }
            }
        }
        try evalNode(a, children[i], reads, read_meanings, tile, mask);
        i += 1;
    }
}

fn evalNode(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    // Unified single-column dictionary rule: any infallible, null-rejecting subtree over one dictionary column
    // evaluates once on `dict.values` as a plain tile when `dict.len <= kept_rows`.
    if (singleValueCol(filter)) |local| {
        const col = tile.columns[reads[local]];
        if (col.data == .dictionary) {
            if (try tryEvalDictSubtree(a, filter, local, col, read_meanings[local], mask, tile.len)) return;
        }
    }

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
            const local = singleValueCol(filter).?;
            const col = tile.columns[reads[local]];
            if (col.data == .omitted) return error.ColumnNotRead;
            const plan = planCompareLeaf(filter, colLane(col), read_meanings[local]).?;
            evalCompareLeaf(col, plan, mask, tile.len);
        },
        .like => |m| {
            const col = tile.columns[reads[m.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[m.col_idx] == .null_only) {
                @memset(mask, 0);
                return;
            }
            evalLikeLeaf(col, m, mask, tile.len);
        },
        .and_filter => |comp| {
            if (comp.neverTrue(true)) {
                @memset(mask, 0);
                return;
            }
            if (comp.in_set) |set| {
                try evalInSet(set, reads, read_meanings, tile, mask);
                return;
            }
            try evalAndChildren(a, comp.children, reads, read_meanings, tile, mask);
        },
        .or_filter => |comp| {
            if (comp.neverTrue(false)) {
                @memset(mask, 0);
                return;
            }
            if (comp.in_set) |set| {
                try evalInSet(set, reads, read_meanings, tile, mask);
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
        .expr => |x| try eval_arith.evalExprCompare(a, x, reads, read_meanings, tile, mask),
        .expr_null_check => |m| try eval_arith.evalExprNullCheck(a, m, reads, read_meanings, tile, mask),
        else => return error.UnsupportedType,
    }
}

fn evalCompareLeaf(col: c.Column, plan: LeafPlan, mask: []u64, len: usize) void {
    switch (plan) {
        .always_false => @memset(mask, 0),
        .always_true => intersectValid(mask, col.valid),
        .compare => |cmp| {
            if (col.data == .dictionary) {
                // Reached only when `dict.len > kept_rows` (`tryEvalDictSubtree` already intersected `col.valid`).
                const d = col.data.dictionary;
                cmp.rule.eval_dict_sparse(d.values, d.codes, cmp.rhs, mask, len);
                return;
            }
            cmp.rule.eval_plain(col, cmp.rhs, mask, len);
        },
    }
}

fn evalLikeLeaf(col: c.Column, m: filter_ast.LikeMatch, mask: []u64, len: usize) void {
    if (col.data == .dictionary) {
        shapes.mark(.eval_tile_dict_sparse);
        const d = col.data.dictionary;
        const entries = d.values.bytes;
        const words = wordCount(len);
        for (0..words) |w| {
            var bits = mask[w];
            if (bits == 0) continue;
            const base = w * 64;
            var out: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const hit: u64 = @intFromBool(filter_ast.leafMatches(m, entries[d.codes[base + i]]) != m.negate);
                out |= hit << i;
            }
            mask[w] = out;
        }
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
    set: *const in_set.InSet,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) Error!void {
    const col = tile.columns[reads[set.col_idx]];
    if (col.data == .omitted) return error.ColumnNotRead;
    if (read_meanings[set.col_idx] == .null_only) {
        @memset(mask, 0);
        return;
    }
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const words = wordCount(tile.len);
        for (0..words) |w| {
            var bits = mask[w];
            if (bits == 0) continue;
            const base = w * 64;
            var out: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const hit: u64 = @intFromBool(probeHit(set, d.values, d.codes[base + i]));
                out |= hit << i;
            }
            mask[w] = out;
        }
        return;
    }
    const plain: c.Plain = switch (col.data) {
        .boolean => |v| .{ .boolean = v },
        .int => |v| .{ .int = v },
        .wide => |v| .{ .wide = v },
        .double => |v| .{ .double = v },
        .bytes => |v| .{ .bytes = v },
        .dictionary, .omitted => unreachable,
    };
    const words = wordCount(tile.len);
    for (0..words) |w| {
        var word = mask[w];
        if (col.valid.len > 0) word &= col.valid[w];
        if (word == 0) {
            mask[w] = 0;
            continue;
        }
        const base = w * 64;
        const rem = @min(64, tile.len - base);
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
            const filter_node: filter_ast.Filter = switch (rule.lane) {
                .boolean => .{ .boolean = .{ .col_idx = 0, .op = rule.op, .value = rhs.boolean } },
                .int => .{ .int64 = .{ .col_idx = 0, .op = rule.op, .value = rhs.int } },
                .wide => .{ .decimal = .{ .col_idx = 0, .op = rule.op, .value = rhs.wide } },
                .double => .{ .double = .{ .col_idx = 0, .op = rule.op, .value = rhs.double } },
                .bytes => .{ .string = .{ .col_idx = 0, .op = rule.op, .value = rhs.bytes } },
            };
            const meaning: c.Meaning = switch (rule.lane) {
                .boolean => .boolean,
                .int => c.Meaning.int64,
                .wide => c.Meaning.int128,
                .double => c.Meaning.float64,
                .bytes => .text,
            };

            const mask_plain = try a.alloc(u64, words);
            initMask(mask_plain, keep, n);
            try evalNode(a, filter_node, &.{0}, &.{meaning}, .{ .len = n, .columns = &.{plain_col} }, mask_plain);

            const mask_dict = try a.alloc(u64, words);
            initMask(mask_dict, keep, n);
            try evalNode(a, filter_node, &.{0}, &.{meaning}, .{ .len = n, .columns = &.{dict_col} }, mask_dict);

            const mask_sparse = try a.alloc(u64, words);
            initMask(mask_sparse, sparse_keep, n);
            try evalNode(a, filter_node, &.{0}, &.{meaning}, .{ .len = n, .columns = &.{dict_col} }, mask_sparse);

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

test "eval_tile: unified single-column dictionary subtree (BETWEEN, OR, IS NULL OR, IN, LIKE, ILIKE)" {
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

    // Compound single-column subtree `(y >= 10 AND y <= 15) OR y = 99`: evaluated once over `dict_y`.
    const nested_y = filter_ast.Filter{ .or_filter = .{ .children = &.{
        .{ .and_filter = .{ .children = &.{
            .{ .int32 = .{ .col_idx = 0, .op = .GtEq, .value = 10 } },
            .{ .int32 = .{ .col_idx = 0, .op = .LtEq, .value = 15 } },
        } } },
        .{ .int32 = .{ .col_idx = 0, .op = .Eq, .value = 99 } },
    } } };
    const out_nested = (try evaluateFilter(a, nested_y, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        const y = dict_y[i % dict_y.len];
        try testing.expectEqual(i != 3 and ((y >= 10 and y <= 15) or y == 99), out_nested.data.boolean[i]);
    }

    // `y IS NULL OR y = 2` MUST keep NULL row 3 (not null-rejecting, so singleValueCol returns null).
    const null_or_eq = filter_ast.Filter{ .or_filter = .{ .children = &.{
        .{ .null_check = .{ .col_idx = 0, .is_not = false } },
        .{ .int32 = .{ .col_idx = 0, .op = .Eq, .value = 2 } },
    } } };
    const out_null_or = (try evaluateFilter(a, null_or_eq, &reads, &meanings, tile)).?;
    for (0..n) |i| {
        try testing.expectEqual(i == 3 or dict_y[i % dict_y.len] == 2, out_null_or.data.boolean[i]);
    }

    // Multi-column BETWEEN + LIKE (`y >= 10 AND y <= 20 AND s LIKE 'alpha%'`).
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

test "eval_tile: independent SQL boundary truth tables (NaN, +-0, signed limits, unsigned wide, dirty validity tail)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 66 rows (>1 word, partial tail of 2 bits) with dirty bits 2..63 set in word 1 of valid and keep.
    const n: usize = 66;
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    var dvals: [n]f64 = @splat(0.0);
    dvals[0] = -inf;
    dvals[1] = -0.0;
    dvals[2] = 0.0;
    dvals[3] = inf;
    dvals[4] = nan;
    dvals[63] = nan;
    dvals[64] = -0.0;
    dvals[65] = inf;

    var dirty_valid = [_]u64{ ~@as(u64, 0), ~@as(u64, 0) }; // bits 2..63 of word 1 are dirty beyond n=66
    var dirty_keep = [_]u64{ ~@as(u64, 0), ~@as(u64, 0) };
    const reads = [_]usize{0};

    // Total order on DOUBLE: NaN == NaN, NaN > +inf, -0.0 == +0.0, !(-0.0 < +0.0).
    const dtile: c.Tile = .{
        .len = n,
        .keep = &dirty_keep,
        .columns = &.{.{ .valid = &dirty_valid, .data = .{ .double = &dvals } }},
    };
    const dmean = [_]c.Meaning{c.Meaning.float64};
    {
        const eq_nan = (try evaluateFilter(a, .{ .double = .{ .col_idx = 0, .op = .Eq, .value = nan } }, &reads, &dmean, dtile)).?;
        try testing.expect(!eq_nan.data.boolean[0]);
        try testing.expect(!eq_nan.data.boolean[3]);
        try testing.expect(eq_nan.data.boolean[4]);
        try testing.expect(eq_nan.data.boolean[63]);
        try testing.expect(!eq_nan.data.boolean[65]);

        const gt_inf = (try evaluateFilter(a, .{ .double = .{ .col_idx = 0, .op = .Gt, .value = inf } }, &reads, &dmean, dtile)).?;
        try testing.expect(!gt_inf.data.boolean[3]); // +inf > +inf is false
        try testing.expect(gt_inf.data.boolean[4]); // NaN > +inf is true
        try testing.expect(gt_inf.data.boolean[63]);
        try testing.expect(!gt_inf.data.boolean[65]);

        const eq_zero = (try evaluateFilter(a, .{ .double = .{ .col_idx = 0, .op = .Eq, .value = 0.0 } }, &reads, &dmean, dtile)).?;
        try testing.expect(eq_zero.data.boolean[1]); // -0.0 == 0.0
        try testing.expect(eq_zero.data.boolean[2]); // +0.0 == 0.0
        try testing.expect(eq_zero.data.boolean[64]); // -0.0 == 0.0 in tail word

        const lt_zero = (try evaluateFilter(a, .{ .double = .{ .col_idx = 0, .op = .Lt, .value = 0.0 } }, &reads, &dmean, dtile)).?;
        try testing.expect(lt_zero.data.boolean[0]); // -inf < 0.0
        try testing.expect(!lt_zero.data.boolean[1]); // -0.0 < 0.0 is false
        try testing.expect(!lt_zero.data.boolean[4]); // NaN < 0.0 is false
    }

    // Signed i64 limits + UINT64 boundary past maxInt(i64).
    var ivals: [n]i64 = @splat(0);
    ivals[0] = std.math.minInt(i64);
    ivals[1] = -1;
    ivals[2] = std.math.maxInt(i64);
    ivals[65] = std.math.minInt(i64);
    const itile: c.Tile = .{ .len = n, .keep = &dirty_keep, .columns = &.{.{ .valid = &dirty_valid, .data = .{ .int = &ivals } }} };
    const imean = [_]c.Meaning{c.Meaning.int64};
    {
        const eq_min = (try evaluateFilter(a, .{ .int64 = .{ .col_idx = 0, .op = .Eq, .value = std.math.minInt(i64) } }, &reads, &imean, itile)).?;
        try testing.expect(eq_min.data.boolean[0]);
        try testing.expect(!eq_min.data.boolean[1]);
        try testing.expect(!eq_min.data.boolean[2]);
        try testing.expect(eq_min.data.boolean[65]);

        const lt_umax = (try evaluateFilter(a, .{ .uint64 = .{ .col_idx = 0, .op = .Lt, .value = std.math.maxInt(u64) } }, &reads, &imean, itile)).?;
        try testing.expect(lt_umax.data.boolean[0]);
        try testing.expect(lt_umax.data.boolean[2]);
        try testing.expect(lt_umax.data.boolean[65]);
        const gt_umax = (try evaluateFilter(a, .{ .uint64 = .{ .col_idx = 0, .op = .GtEq, .value = std.math.maxInt(u64) } }, &reads, &imean, itile)).?;
        try testing.expect(!gt_umax.data.boolean[0]);
        try testing.expect(!gt_umax.data.boolean[2]);
    }

    // UINT64 on .wide lane (0, maxInt(i64)+1, maxInt(u64)).
    var wvals = [_]i128{ 0, @as(i128, std.math.maxInt(i64)) + 1, std.math.maxInt(u64) };
    const wtile: c.Tile = .{ .len = 3, .columns = &.{.{ .data = .{ .wide = &wvals } }} };
    const wmean = [_]c.Meaning{c.Meaning.uint64};
    const gt_i64max = (try evaluateFilter(a, .{ .uint64 = .{ .col_idx = 0, .op = .Gt, .value = @as(u64, std.math.maxInt(i64)) } }, &reads, &wmean, wtile)).?;
    try testing.expect(!gt_i64max.data.boolean[0]);
    try testing.expect(gt_i64max.data.boolean[1]);
    try testing.expect(gt_i64max.data.boolean[2]);
}
