const std = @import("std");
const expr_eval = @import("../eval.zig");
const agg_coded = @import("../agg_coded.zig");
const SharedBudget = @import("../../memory.zig").SharedBudget;
const DistinctSet = @import("distinct.zig").DistinctSet;
const filter_eval = @import("../../filter/eval.zig");
const types = @import("types.zig");
const OutputCol = types.OutputCol;
const AggFunc = types.AggFunc;
const DecSum = types.DecSum;
pub const F64Sum = types.F64Sum;
pub const AvgState = types.AvgState;
const resultDec = types.resultDec;
const avgDecMean = types.avgDecMean;
pub const avgMean = types.avgMean;
pub const avgSum = types.avgSum;
const testing = std.testing;
const expr_ast = @import("../ast.zig");
const schema = @import("../../schema.zig");
const decimal_mod = @import("../../parquet/decimal.zig");
const hll = @import("hll.zig");
const quantile = @import("quantile.zig");
const argminmax = @import("argminmax.zig");
const statistics = @import("../../parquet/statistics.zig");
const AggCall = @import("types.zig").AggCall;
const Error = @import("types.zig").Error;
const accumulator_mod = @import("accumulator.zig");
const Accumulator = accumulator_mod.Accumulator;
const addRowCount = accumulator_mod.addRowCount;
const filter_selection = @import("../../filter/selection.zig");

/// `acc` plus the selected values, in the one Neumaier-compensated order every scalar float sum and avg folds in,
/// whatever the decode slicing, the worker count, the decoder (dictionary or plain) or the target: a row group's rows
/// in 64-row blocks aligned to its first row, each block reduced with Neumaier compensation (16 fixed SIMD lanes when
/// all 64 rows are selected, else its selected rows in row order) and merged into `acc` in row order, preserving the
/// correction term across slices and row-group merges.
pub fn sumBlocksF64(acc: F64Sum, vals: []const f64, sel: *const filter_selection.SelectionVector) F64Sum {
    var total = acc;
    var w: usize = 0;
    while ((w + 1) * 64 <= vals.len) : (w += 1) {
        const word = sel.mask[w];
        if (word == 0) continue;
        const block = vals[w * 64 ..][0..64];
        total.merge(if (word == std.math.maxInt(u64)) fullBlockF64Sum(block) else partialBlockF64Sum(block, word));
    }
    const tail = vals.len - w * 64;
    if (tail != 0) {
        const word = sel.mask[w] & ((@as(u64, 1) << @intCast(tail)) - 1);
        if (word != 0) total.merge(partialBlockF64Sum(vals[w * 64 ..], word));
    }
    return total;
}

/// `sumBlocksF64` over the rows `sel` selects when their values were gathered, in row order, into `vals`: each block
/// takes the next values it selects, so the bits are those of summing them in place.
pub fn sumBlocksGatheredF64(acc: F64Sum, vals: []const f64, sel: *const filter_selection.SelectionVector) F64Sum {
    var total = acc;
    var at: usize = 0;
    const full_words = sel.len / 64;
    for (sel.mask[0 .. (sel.len + 63) / 64], 0..) |mask, w| {
        const word = if (w < full_words) mask else mask & ((@as(u64, 1) << @intCast(sel.len % 64)) - 1);
        if (word == 0) continue;
        const n = @popCount(word);
        if (word == std.math.maxInt(u64)) {
            total.merge(fullBlockF64Sum(vals[at..][0..64]));
        } else {
            var part = F64Sum.init(vals[at]);
            for (vals[at + 1 ..][0 .. n - 1]) |v| part.add(v);
            total.merge(part);
        }
        at += n;
    }
    return total;
}

/// `sumBlocksF64` over a dictionary-coded column, `dict[codes[r]]` for row r: the same blocks, the same bits, without
/// materializing the values.
pub fn sumBlocksCodedF64(
    acc: F64Sum,
    codes: []const u32,
    dict: []const f64,
    sel: *const filter_selection.SelectionVector,
) F64Sum {
    var total = acc;
    var block: [64]f64 = undefined;
    var w: usize = 0;
    while ((w + 1) * 64 <= codes.len) : (w += 1) {
        const word = sel.mask[w];
        if (word == 0) continue;
        const c = codes[w * 64 ..][0..64];
        if (word == std.math.maxInt(u64)) {
            for (&block, c) |*b, k| b.* = dict[k];
            total.merge(fullBlockF64Sum(&block));
        } else total.merge(partialCodedF64Sum(c, dict, word));
    }
    const tail = codes.len - w * 64;
    if (tail != 0) {
        const word = sel.mask[w] & ((@as(u64, 1) << @intCast(tail)) - 1);
        if (word != 0) total.merge(partialCodedF64Sum(codes[w * 64 ..], dict, word));
    }
    return total;
}

inline fn partialCodedF64Sum(codes: []const u32, dict: []const f64, word: u64) F64Sum {
    var bits = word;
    var part = F64Sum.init(dict[codes[@ctz(bits)]]);
    bits &= bits - 1;
    while (bits != 0) : (bits &= bits - 1) part.add(dict[codes[@ctz(bits)]]);
    return part;
}

/// `sumBlocksF64` over `n` rows all holding `v`, all selected, in O(n / 64): every full block sums to the same value.
/// Bit for bit what decoding the chunk and summing it gives, so a constant chunk may answer from its statistics.
pub fn sumConstantF64(acc: F64Sum, v: f64, n: u64) F64Sum {
    var total = acc;
    const block: [64]f64 = @splat(v);
    const b = fullBlockF64Sum(&block);
    for (0..@as(usize, @intCast(n / 64))) |_| total.merge(b);
    if (n % 64 != 0) {
        var t = F64Sum.init(v);
        for (1..@as(usize, @intCast(n % 64))) |_| t.add(v);
        total.merge(t);
    }
    return total;
}

const VF8 = @Vector(8, f64);
const VF4 = @Vector(4, f64);
const VF2 = @Vector(2, f64);

inline fn neumaierVec(
    comptime N: comptime_int,
    s: @Vector(N, f64),
    c: @Vector(N, f64),
    x: @Vector(N, f64),
) struct { s: @Vector(N, f64), c: @Vector(N, f64) } {
    const t = s + x;
    const cond = @abs(s) >= @abs(x);
    const big = @select(f64, cond, s, x);
    const small = @select(f64, cond, x, s);
    return .{ .s = t, .c = c + ((big - t) + small) };
}

fn fullBlockF64Sum(block: *const [64]f64) F64Sum {
    var vsum: VF8 = block[0..8].*;
    var vcomp: VF8 = @splat(0.0);
    inline for (1..8) |k| {
        const step = neumaierVec(8, vsum, vcomp, block[k * 8 ..][0..8].*);
        vsum = step.s;
        vcomp = step.c;
    }
    const bound8: VF8 = @splat(F64Sum.safe_val_bound);
    // Any non-finite intermediate (NaN, +/-Inf) or huge magnitude (>= 2^900) falls back to exact scalar order.
    // Otherwise every lane satisfies |vsum|, |vcomp| < 2^900, guaranteeing the 8 -> 4 -> 2 -> 1 reduction is finite.
    if (!@reduce(.And, (@abs(vsum) < bound8) & (@abs(vcomp) < bound8))) {
        @branchHint(.unlikely);
        var acc = F64Sum.init(block[0]);
        for (block[1..]) |v| acc.add(v);
        return acc;
    }
    // Vector tree reduction: 8 -> 4 -> 2 -> 1, carrying all compensation terms.
    const s4_lo: VF4 = @shuffle(f64, vsum, undefined, [4]i32{ 0, 1, 2, 3 });
    const s4_hi: VF4 = @shuffle(f64, vsum, undefined, [4]i32{ 4, 5, 6, 7 });
    const c4_lo: VF4 = @shuffle(f64, vcomp, undefined, [4]i32{ 0, 1, 2, 3 });
    const c4_hi: VF4 = @shuffle(f64, vcomp, undefined, [4]i32{ 4, 5, 6, 7 });
    const r4 = neumaierVec(4, s4_lo, c4_lo + c4_hi, s4_hi);

    const s2_lo: VF2 = .{ r4.s[0], r4.s[1] };
    const s2_hi: VF2 = .{ r4.s[2], r4.s[3] };
    const c2_lo: VF2 = .{ r4.c[0], r4.c[1] };
    const c2_hi: VF2 = .{ r4.c[2], r4.c[3] };
    const r2 = neumaierVec(2, s2_lo, c2_lo + c2_hi, s2_hi);

    var acc: F64Sum = .{ .sum = r2.s[0], .comp = r2.c[0] };
    acc.addFinite(r2.s[1]);
    if (r2.c[1] != 0.0) acc.addFinite(r2.c[1]);
    return acc;
}

inline fn partialBlockF64Sum(block: []const f64, word: u64) F64Sum {
    var bits = word;
    var part = F64Sum.init(block[@ctz(bits)]);
    bits &= bits - 1;
    while (bits != 0) : (bits &= bits - 1) part.add(block[@ctz(bits)]);
    return part;
}

const contracts = @import("contracts.zig");
pub const minTotal = contracts.minTotal;
pub const maxTotal = contracts.maxTotal;
pub const foldExtremeF = contracts.foldExtremeF;
pub const foldExtremeI = contracts.foldExtremeI;

/// Whether this agg can be answered from row-group statistics
/// alone, given whether the outer query has a `--filter`.
///
/// Eligibility:
///   - func is `count`, `min`, `max`, or constant-column `sum`
///   - no per-agg `FILTER (WHERE ...)` predicate
///   - no outer filter (when present, stats reflect ALL rows
///     including filtered-out ones; trusting them would be wrong)
///
/// `count(*)` is always eligible (num_rows from RG metadata).
/// `count(required_col)` is also answerable from RG row count alone.
/// `count(nullable_col)` needs `null_count`; otherwise the caller
/// falls back to decode. `updateOneFromStats` returns false in that
/// case.
pub fn canStatShortCircuit(call: AggCall, has_outer_filter: bool, trust_stats: bool) bool {
    if (call.func == .count_distinct) return false;
    if (has_outer_filter) return false;
    if (call.where != null) return false;
    // count(*) is answered from RowGroup.num_rows — structural, always exact.
    // Every other short-circuit (min/max/sum, and count(col) via null_count)
    // reads file-written statistics, which real-world writers (e.g. parquet-mr
    // 1.8.2 / Spark) sometimes emit *inaccurately* — yielding a silently wrong
    // answer. Trust those only under --trust-stats; otherwise decode for the
    // true value. Row-group pruning retains the documented corroborated-statistics trust boundary.
    const is_count_star = call.func == .count and call.arg == null;
    if (!trust_stats and !is_count_star) return false;
    // BOOLEAN columns widen to i64 (0/1) at decode time but have no
    // stat-bytes folding path (1-byte stats aren't wired into the int/float
    // stat decoders), so force the decode path for any bool-column agg.
    if (call.arg) |a| {
        // BOOLEAN (1-byte) and INT96 (12-byte) stats aren't wired into the
        // int/float stat-bytes decoders — force the decode path for both.
        if (a == .col_ref and (a.col_ref.physical_type == .BOOLEAN or a.col_ref.physical_type == .INT96)) return false;
    }
    return switch (call.func) {
        .count => true,
        .count_distinct => false,
        // String min/max can't trust row-group stats: `min_value`/`max_value`
        // may be TRUNCATED (a rounded bound, not a present value), and this
        // stats path doesn't consult the `is_*_value_exact` flags — so
        // always decode.
        .min, .max => call.result != .bytes,
        // `sum` is short-circuitable per-RG only when min == max for
        // that RG (constant-column case): the RG contributes
        // num_rows × min to the sum. updateOneFromStats decides per-RG
        // and falls through to decode for non-constant RGs.
        .sum => true,
        .avg, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => false,
    };
}

/// Check whether `call`'s column reference (if any) has the
/// statistics fields populated for EVERY row group of `metas` — the
/// strict precondition under which `updateOneFromStats` will succeed
/// without falling back to decode.
///
/// `ci` is the leaf-column index this call references on column-typed
/// aggs (min/max/count(col)). For `count(*)` (no `arg`) the result is
/// always true regardless of `ci` — RG num_rows is always present.
///
/// Used by the planner to decide whether to drop a column from the
/// fetch set: if every agg referencing the column has guaranteed
/// stats coverage, the column never needs to be decoded, so it never
/// needs to be fetched. Returns false the moment any RG misses the
/// required stat field, which keeps the runtime path simple — there's
/// no recovery from "I planned to skip this column but stats turned
/// out to be missing" once the fetch was elided.
pub fn statsCoverageComplete(
    call: AggCall,
    metas: []const schema.FileMetaData,
    ci: usize,
    trust_stats: bool,
) bool {
    if (!canStatShortCircuit(call, false, trust_stats)) return false;
    if (call.func == .count and call.arg == null) return true; // count(*)
    const arg_ci = statArgColumn(call) orelse return false;
    if (arg_ci != ci) return false;

    for (metas) |m| {
        for (m.row_groups.items) |rg| {
            if (ci >= rg.columns.items.len) return false;
            const cm = rg.columns.items[ci].meta_data orelse return false;
            switch (call.func) {
                .count => {
                    const levels = columnLevelsForStats(&m, &cm) orelse return false;
                    if (levels.max_rep > 0) return false;
                    _ = statPresentCount(&rg, ci, &cm, &m) orelse return false;
                },
                // The same plan `updateOneFromStats` folds from: any row group it would decode instead keeps the
                // column in the fetch set. Sum needs every row group constant (min == max) to drop the column.
                .min, .max, .sum => if (planStatFold(call, &rg, ci, &m) == null) return false,
                else => unreachable,
            }
        }
    }
    return true;
}

/// Update one accumulator from a row group's metadata WITHOUT
/// decoding. Returns true on success, false if the column's stats
/// aren't populated (caller falls back to the decode path).
///
/// `col_idx_lookup` is the same `column_lookup` used by the decode
/// path: indexed by the AST col_idx, returns the leaf index in
/// `rg.columns[]`. For count(*) this isn't needed (no arg).
pub fn updateOneFromStats(
    state: *Accumulator,
    call: AggCall,
    rg: *const schema.RowGroup,
    file_meta: *const schema.FileMetaData,
) !bool {
    switch (call.func) {
        .count_distinct => return false,
        .count => {
            // count(*): every row counts, regardless of null content.
            if (call.arg == null) {
                state.count = try addRowCount(state.count, @intCast(rg.num_rows));
                return true;
            }
            // count(col): strict SQL semantics — exclude nulls. Use
            // null_count from stats if available (cheap, exact); fall
            // back to decode when stats are missing or don't carry
            // null_count.
            const col_idx = statArgColumn(call) orelse return false;
            if (col_idx >= rg.columns.items.len) return false;
            const cm = rg.columns.items[col_idx].meta_data orelse return false;
            const present = statPresentCount(rg, col_idx, &cm, file_meta) orelse return false;
            state.count = try addRowCount(state.count, @intCast(present));
            return true;
        },
        .min, .max => {
            // Only a bare col_ref is stat-eligible; an expression like `cost * qty` decodes.
            const plan = planStatFold(call, rg, statArgColumn(call) orelse return false, file_meta) orelse return false;
            // A chunk with no non-null values contributes nothing, whatever bounds its writer left behind.
            const cm = rg.columns.items[statArgColumn(call).?].meta_data.?;
            if (statPresentCount(rg, statArgColumn(call).?, &cm, file_meta) == 0) return true;
            const bytes = if (call.func == .min) plan.bounds.min else plan.bounds.max;
            switch (plan.lane) {
                // DECIMAL stat bytes are in the physical wire format: decode them through the same
                // byte → i128 → f64-with-scale pipeline the value path uses, then fold into .min_f / .max_f.
                .decimal => |k| try foldDecimalStatBytes(state, call, k, bytes),
                .int, .float => try foldStatBytes(state, call, plan.physical, bytes),
            }
            return true;
        },
        .sum => {
            // Constant-column case: when this RG's min == max, every value in it equals that constant, so it
            // contributes present × min. A non-constant RG decodes; the constant ones still fold from stats.
            const plan = planStatFold(call, rg, statArgColumn(call) orelse return false, file_meta) orelse return false;
            if (plan.present == 0) return true; // nothing to add; an all-null sum stays NULL
            switch (plan.lane) {
                .decimal => |k| state.sum_d.add(
                    @as(i192, decimal_mod.statToI128(plan.bounds.min, k).?) * plan.present,
                    @intCast(plan.present),
                ),
                .int, .float => {
                    try foldConstantSumStatBytes(state, plan.physical, plan.bounds.min, plan.present);
                    if (state.* == .sum_i) state.sum_i.? += @as(i128, call.offset) * plan.present;
                },
            }
            return true;
        },
        // Never short-circuitable: the deviations need every value.
        .avg, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => return false,
    }
}

const StatLane = union(enum) { decimal: decimal_mod.Kind, int, float };

/// Everything `updateOneFromStats` needs to answer `call` from one row group's statistics.
const StatFold = struct {
    lane: StatLane,
    physical: schema.Type,
    bounds: statistics.Bounds,
    /// Non-null rows; only computed (and required) for sum.
    present: i64 = 0,
};

/// Whether, and how, `call`'s column can be folded from this row group's statistics; null means decode it. The one
/// decision both `updateOneFromStats` and `statsCoverageComplete` act on: if coverage accepted a row group the fold
/// then declined, the column would already be dropped from the fetch set with nothing left to decode.
fn planStatFold(
    call: AggCall,
    rg: *const schema.RowGroup,
    col_idx: usize,
    file_meta: *const schema.FileMetaData,
) ?StatFold {
    if (col_idx >= rg.columns.items.len) return null;
    const cm = rg.columns.items[col_idx].meta_data orelse return null;
    const levels = columnLevelsForStats(file_meta, &cm) orelse return null;
    if (levels.max_rep > 0) return null;
    // Bounds in the column's own order: the deprecated pair only where signed is that order. Every fold but count(*)
    // runs under `--trust-stats` alone (`canStatShortCircuit`), which trusts plausible statistics, but never answers
    // with a bound the writer marked inexact (cut): that one only prunes.
    const vetted = statistics.chunkStats(rg, col_idx, file_meta, .plausible);
    const bounds = vetted.bounds orelse return null;
    switch (call.func) {
        .min => if (!vetted.min_exact) return null,
        .max => if (!vetted.max_exact) return null,
        else => if (!vetted.min_exact or !vetted.max_exact) return null,
    }
    const lane = statFoldLane(call, cm.type, file_meta.settledSchema(cm.path_in_schema.items)) orelse return null;
    // Bounds leave NaN out. A min skips NaN anyway (and an all-NaN chunk has no bounds), but a max or a constant sum
    // can take them only when the chunk is known to hold none.
    if (lane == .float and call.func != .min) {
        const nan_free = if (cm.statistics) |st| st.nan_count == 0 else false;
        if (!nan_free) return null;
    }
    // Nor do bounds prove which zero occurs: writers record -0 and +0 as a chunk's bounds whenever it holds any zero.
    // A zero answer decodes, so no zero of the other sign is invented.
    if (lane == .float) {
        const b = if (call.func == .max) bounds.max else bounds.min;
        const v: ?f64 = switch (cm.type) {
            .FLOAT => if (b.len >= 4) @as(f64, @as(f32, @bitCast(std.mem.readInt(u32, b[0..4], .little)))) else null,
            .DOUBLE => if (b.len >= 8) @as(f64, @bitCast(std.mem.readInt(u64, b[0..8], .little))) else null,
            else => null,
        };
        if (v == null or v.? == 0) return null;
    }
    var plan: StatFold = .{ .lane = lane, .physical = cm.type, .bounds = bounds };
    if (call.func == .sum) {
        if (!std.mem.eql(u8, bounds.min, bounds.max)) return null;
        // REQUIRED columns can use the row count; nullable ones need null_count, or null slots would count as the
        // constant.
        plan.present = statPresentCount(rg, col_idx, &cm, file_meta) orelse return null;
        if (lane == .decimal and decimal_mod.statToI128(bounds.min, lane.decimal) == null) return null;
        // A float constant sums block by block as its rows would (`sumConstantF64`), which needs every row present:
        // a NULL moves the rows after it within their blocks.
        if (lane == .float and plan.present != rg.num_rows) return null;
    }
    return plan;
}

/// The stat-bytes lane for `call`, which must match the accumulator `call.result` gives it.
fn statFoldLane(call: AggCall, physical: schema.Type, elem_opt: ?schema.SchemaElement) ?StatLane {
    const accum_is_float = call.result == .f64;
    if (elem_opt) |se| {
        // Unsigned bounds are unsigned-ordered; the int fold would read 0xFF..FF as -1. Decode instead, which
        // zero-extends (<=32) or folds as u64.
        if (schema.isUnsignedInt(se)) return null;
        if (decimal_mod.kindFromSchema(&se)) |k| return if (call.result == .dec) .{ .decimal = k } else null;
        // FLOAT16 decodes to the f64 lane, but its bounds are 2-byte halves no fold here reads.
        if (schema.isFloat16(se)) return null;
    }
    return switch (physical) {
        .INT32, .INT64 => if (accum_is_float) null else .int,
        .FLOAT, .DOUBLE => if (accum_is_float) .float else null,
        else => null,
    };
}

fn statArgColumn(call: AggCall) ?usize {
    const arg = call.arg orelse return null;
    return switch (arg) {
        .col_ref => |c| c.col_idx,
        else => null,
    };
}

fn columnLevelsForStats(file_meta: *const schema.FileMetaData, cm: *const schema.ColumnMetaData) ?schema.Levels {
    _ = file_meta.settledSchema(cm.path_in_schema.items) orelse return null;
    return file_meta.storedLevels(cm.path_in_schema.items);
}

/// Non-null rows of chunk `col_idx` (meta `cm`), from its null_count. A count `chunkStats` refuses, one outside the
/// row group's rows among them, is no count: `num_rows - nc` would answer more rows than there are (a negative count)
/// or overflow (minInt). The column is decoded instead.
pub fn statPresentCount(
    rg: *const schema.RowGroup,
    col_idx: usize,
    cm: *const schema.ColumnMetaData,
    file_meta: *const schema.FileMetaData,
) ?i64 {
    const levels = columnLevelsForStats(file_meta, cm) orelse return null;
    if (levels.max_rep > 0) return null;
    if (statistics.chunkStats(rg, col_idx, file_meta, .plausible).null_count) |nc| return rg.num_rows - nc;
    return if (levels.max_def == 0) rg.num_rows else null;
}

/// Decode a non-DECIMAL stat min/max bytes slice as the column's
/// physical type and add `present × value` into the accumulator.
fn foldConstantSumStatBytes(
    state: *Accumulator,
    parquet_type: schema.Type,
    bytes: []const u8,
    present: i64,
) !void {
    switch (state.*) {
        .sum_i => |*s| {
            const v: i64 = switch (parquet_type) {
                .INT32 => blk: {
                    if (bytes.len < 4) return error.BadAggArg;
                    break :blk @as(i64, std.mem.readInt(i32, bytes[0..4], .little));
                },
                .INT64 => blk: {
                    if (bytes.len < 8) return error.BadAggArg;
                    break :blk std.mem.readInt(i64, bytes[0..8], .little);
                },
                else => return error.UnsupportedAggType,
            };
            s.* = (s.* orelse 0) + @as(i128, v) * @as(i128, present);
        },
        .sum_f => |*s| {
            const v: f64 = switch (parquet_type) {
                .FLOAT => blk: {
                    if (bytes.len < 4) return error.BadAggArg;
                    const u = std.mem.readInt(u32, bytes[0..4], .little);
                    break :blk @as(f64, @as(f32, @bitCast(u)));
                },
                .DOUBLE => blk: {
                    if (bytes.len < 8) return error.BadAggArg;
                    const u = std.mem.readInt(u64, bytes[0..8], .little);
                    break :blk @as(f64, @bitCast(u));
                },
                else => return error.UnsupportedAggType,
            };
            s.* = sumConstantF64(s.* orelse F64Sum.identity, v, @intCast(present));
        },
        else => return error.UnsupportedAggType,
    }
}

/// Fold a DECIMAL column's stat min/max bytes, exactly, into a .min_d / .max_d accumulator.
fn foldDecimalStatBytes(
    state: *Accumulator,
    call: AggCall,
    kind: decimal_mod.Kind,
    bytes: []const u8,
) !void {
    const v = decimal_mod.statToI128(bytes, kind) orelse return switch (kind.physical) {
        .INT32, .INT64, .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY => error.BadAggArg,
        else => error.UnsupportedAggType,
    };
    switch (state.*) {
        .min_d => |*m| foldExtremeI(true, m, v),
        .max_d => |*m| foldExtremeI(false, m, v),
        else => return error.UnsupportedAggType,
    }
    _ = call;
}

fn foldStatBytes(
    state: *Accumulator,
    call: AggCall,
    parquet_type: schema.Type,
    bytes: []const u8,
) !void {
    // Stats are stored as little-endian byte strings of the typed
    // value. Decode + fold into the accumulator.
    switch (state.*) {
        .min_i, .max_i => |*slot| {
            const v: i64 = switch (parquet_type) {
                .INT32 => blk: {
                    if (bytes.len < 4) return error.BadAggArg;
                    break :blk @as(i64, std.mem.readInt(i32, bytes[0..4], .little));
                },
                .INT64 => blk: {
                    if (bytes.len < 8) return error.BadAggArg;
                    break :blk std.mem.readInt(i64, bytes[0..8], .little);
                },
                else => return error.UnsupportedAggType,
            };
            if (call.func == .min) foldExtremeI(true, slot, v) else foldExtremeI(false, slot, v);
        },
        .min_f, .max_f => |*slot| {
            const v: f64 = switch (parquet_type) {
                .FLOAT => blk: {
                    if (bytes.len < 4) return error.BadAggArg;
                    const u = std.mem.readInt(u32, bytes[0..4], .little);
                    const f: f32 = @bitCast(u);
                    break :blk @as(f64, f);
                },
                .DOUBLE => blk: {
                    if (bytes.len < 8) return error.BadAggArg;
                    const u = std.mem.readInt(u64, bytes[0..8], .little);
                    break :blk @as(f64, @bitCast(u));
                },
                else => return error.UnsupportedAggType,
            };
            if (call.func == .min) foldExtremeF(true, slot, v) else foldExtremeF(false, slot, v);
        },
        else => return error.UnsupportedAggType,
    }
}

pub fn finalize(
    arena: std.mem.Allocator,
    call: AggCall,
    state: Accumulator,
) Error![]OutputCol {
    return switch (call.func) {
        .count => try emitOneI64(arena, call.alias, @intCast(state.count), false),
        .count_distinct => try emitOneI64(arena, call.alias, @intCast(state.distinct.count()), false),
        .sum => switch (call.result) {
            .i64 => try emitOneI64(arena, call.alias, state.sum_i, true),
            .f64 => try emitOneF64(arena, call.alias, if (state.sum_f) |s| s.result() else null),
            .dec => try emitOneDec(arena, call.alias, try state.sum_d.result(), resultDec(call)),
            .bytes, .avg_f64, .avg_dec => unreachable,
        },
        .min => switch (call.result) {
            .i64 => try emitOneI64(arena, call.alias, u64Bits(call, state.min_i), true),
            .f64 => try emitOneF64(arena, call.alias, state.min_f),
            .bytes => try emitOneString(arena, call.alias, state.stringValue()),
            .dec => try emitOneDec(arena, call.alias, state.min_d, resultDec(call)),
            .avg_f64, .avg_dec => unreachable,
        },
        .max => switch (call.result) {
            .i64 => try emitOneI64(arena, call.alias, u64Bits(call, state.max_i), true),
            .f64 => try emitOneF64(arena, call.alias, state.max_f),
            .bytes => try emitOneString(arena, call.alias, state.stringValue()),
            .dec => try emitOneDec(arena, call.alias, state.max_d, resultDec(call)),
            .avg_f64, .avg_dec => unreachable,
        },
        .avg => if (call.state)
            (if (call.result == .avg_dec)
                try emitAvgDecPair(arena, call.alias, state.avg_d, resultDec(call))
            else
                try emitAvgPair(arena, call.alias, state.avg))
        else if (call.result == .avg_dec)
            try emitOneDec(arena, call.alias, try avgDecMean(call, state.avg_d), resultDec(call))
        else
            try emitOneF64(arena, call.alias, avgMean(state.avg)),
        .var_samp, .var_pop, .stddev_samp, .stddev_pop => try emitOneF64(arena, call.alias, state.moments.result(call.func)),
        .approx_count_distinct => try emitOneI64(arena, call.alias, hll.count(state.blob.bytes), false),
        .quantile_cont => try emitOneF64(arena, call.alias, quantile.cont(state.blob.f64s(), call.q)),
        .string_agg => try emitOneString(arena, call.alias, try state.blob.joinText(arena, call.sep)),
        .arg_max, .arg_min => blk: {
            const rec = state.blob.used();
            if (rec.len == 0) break :blk switch (call.result) {
                .f64 => try emitOneF64(arena, call.alias, null),
                .bytes => try emitOneString(arena, call.alias, null),
                else => try emitOneI64(arena, call.alias, null, true),
            };
            const arg = argminmax.argOf(rec);
            break :blk switch (call.result) {
                .i64 => try emitOneI64(arena, call.alias, std.mem.readInt(i64, arg[0..8], .little), true),
                .f64 => try emitOneF64(arena, call.alias, @bitCast(std.mem.readInt(u64, arg[0..8], .little))),
                .bytes => try emitOneString(arena, call.alias, arg),
                else => unreachable,
            };
        },
    };
}

/// A one-row exact DECIMAL column, typed DECIMAL(`spec`) at the physical width its precision takes.
fn emitOneDec(arena: std.mem.Allocator, name: []const u8, v: ?i128, spec: expr_ast.Dec) Error![]OutputCol {
    const out = try arena.alloc(OutputCol, 1);
    out[0] = .{
        .name = name,
        .col = .{ .i128 = try oneRow(i128, arena, v, 0, true) },
        .parquet_type = spec.physical(),
        .nullable = true,
        .dec = spec,
    };
    return out;
}

/// avg_state over a DECIMAL as `<alias>__sum` (DECIMAL(38, s), exact) and `<alias>__count`, which re-aggregate
/// exactly.
fn emitAvgDecPair(arena: std.mem.Allocator, name: []const u8, st: DecSum, spec: expr_ast.Dec) Error![]OutputCol {
    const sum_name = try std.fmt.allocPrint(arena, "{s}__sum", .{name});
    const count_name = try std.fmt.allocPrint(arena, "{s}__count", .{name});
    const sum = try emitOneDec(arena, sum_name, try st.result(), spec.sum());
    const count = try emitOneI64(arena, count_name, st.n, false);
    const out = try arena.alloc(OutputCol, 2);
    out[0] = sum[0];
    out[1] = count[0];
    return out;
}

/// min/max of an unsigned 64-bit column as the raw bits it is stored as, so an extremum of 2^63 or more still fits the
/// INT64 column; the writer annotates it unsigned.
fn u64Bits(call: AggCall, v: ?i128) ?i128 {
    const x = v orelse return null;
    const unsigned = if (call.arg) |a| a == .col_ref and a.col_ref.unsigned_64 else false;
    return if (unsigned) u64Lane(x) else x;
}

/// The INT64 lane's form of an unsigned 64-bit value `x` (0 <= x < 2^64): its low 64 bits. By truncation, never an
/// `@intCast` to u64: that narrowing of an unwrapped `?i128`, bit-cast and widened back, was folded to `x` itself by
/// the optimizer (ReleaseFast and ReleaseSafe; Debug was right), so a value of 2^63 and up reached an INT64 column
/// unconverted. No range assertion either: it would hand the optimizer the same fact.
pub fn u64Lane(x: i128) i64 {
    return @bitCast(@as(u64, @truncate(@as(u128, @bitCast(x)))));
}

/// A one-row output column. NULL is a placeholder value under def level 0, so it needs `nullable`.
fn oneRow(
    comptime T: type,
    arena: std.mem.Allocator,
    v: ?T,
    placeholder: T,
    nullable: bool,
) Error!filter_eval.ColumnT(T) {
    std.debug.assert(nullable or v != null);
    const slot = try arena.alloc(T, 1);
    slot[0] = v orelse placeholder;
    if (!nullable) return .{ .values = slot };
    if (v != null) return .{ .values = slot, .max_def = 1 };
    const def = try arena.alloc(u32, 1);
    def[0] = 0;
    return .{ .values = slot, .def_levels = def, .max_def = 1, .has_nulls = true };
}

fn emitOneI64(arena: std.mem.Allocator, name: []const u8, v: ?i128, nullable: bool) Error![]OutputCol {
    // The result parquet column is INT64; a value outside i64 range (an
    // overflowing sum or an unsigned-64 extremum) can't be stored. Error
    // rather than silently wrap — the JSON path carries the full i128.
    const narrowed: ?i64 = if (v) |x| std.math.cast(i64, x) orelse return error.AggIntTooWide else null;
    const out = try arena.alloc(OutputCol, 1);
    out[0] = .{
        .name = name,
        .col = .{ .i64 = try oneRow(i64, arena, narrowed, 0, nullable) },
        .parquet_type = .INT64,
        .nullable = nullable,
    };
    return out;
}

fn emitOneString(arena: std.mem.Allocator, name: []const u8, v: ?[]const u8) Error![]OutputCol {
    const out = try arena.alloc(OutputCol, 1);
    out[0] = .{
        .name = name,
        .col = .{ .string = try oneRow([]const u8, arena, v, "", true) },
        .parquet_type = .BYTE_ARRAY,
        .nullable = true,
    };
    return out;
}

fn emitOneF64(arena: std.mem.Allocator, name: []const u8, v: ?f64) Error![]OutputCol {
    const out = try arena.alloc(OutputCol, 1);
    out[0] = .{
        .name = name,
        .col = .{ .f64 = try oneRow(f64, arena, v, 0, true) },
        .parquet_type = .DOUBLE,
        .nullable = true,
    };
    return out;
}

fn emitAvgPair(arena: std.mem.Allocator, name: []const u8, st: AvgState) Error![]OutputCol {
    // Two columns: <alias>__sum (DOUBLE) and <alias>__count (INT64).
    // Caller running `zpq query --aggregate "avg_state(...) AS x"` over
    // the tier-1 outputs gets sum(x__sum) / sum(x__count) — algebraically
    // correct re-aggregation. With no values the sum is NULL like sum()'s,
    // and the count 0 like count()'s.
    const sum_name = try std.fmt.allocPrint(arena, "{s}__sum", .{name});
    const count_name = try std.fmt.allocPrint(arena, "{s}__count", .{name});
    const sum = try emitOneF64(arena, sum_name, avgSum(st));
    const count = try emitOneI64(arena, count_name, st.count, false);
    const out = try arena.alloc(OutputCol, 2);
    out[0] = sum[0];
    out[1] = count[0];
    return out;
}

/// Update one accumulator using one RG's decoded batch: fold the rows
/// the call selects (`PreparedAggInput`) into it in bulk.
///
/// `outer_sel` is the SelectionVector after the outer query
/// `--filter` ran. `arena` is a per-RG scratch arena.
pub fn updateOne(
    arena: std.mem.Allocator,
    /// Long-lived allocator for owned results that must outlive `arena`
    /// (the per-RG scratch) and the cross-worker merge — currently just
    /// the string min/max winner. Pass the query/worker `gpa`.
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    batch: *const filter_eval.Batch,
    column_lookup: []const ?usize,
    outer_sel: *const filter_selection.SelectionVector,
) Error!void {
    return updateOneWithCharge(arena, persist, state, call, batch, column_lookup, outer_sel, null);
}

pub fn updateOneWithCharge(
    arena: std.mem.Allocator,
    /// Long-lived allocator for owned results that must outlive `arena`
    /// (the per-RG scratch) and the cross-worker merge — currently just
    /// the string min/max winner. Pass the query/worker `gpa`.
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    batch: *const filter_eval.Batch,
    column_lookup: []const ?usize,
    outer_sel: *const filter_selection.SelectionVector,
    charge: ?*@import("accumulator.zig").WinnerCharge,
) Error!void {
    if (call.func == .arg_max or call.func == .arg_min) {
        var visit: ArgScalarVisit = .{ .state = state, .persist = persist, .charge = charge };
        return forEachArgRow(arena, call, batch, column_lookup, outer_sel, &visit);
    }
    if (try agg_coded.updateOneCoded(arena, persist, state, call, batch, column_lookup, outer_sel, charge)) return;
    // The generic fold reads values: the functions only it runs, and a dictionary of more entries than a fold by
    // entry pays for (`agg_coded.countersPay`). A column the decoder left as codes and a dictionary is expanded first
    // (its nulls stay where they were).
    var flat_batch: filter_eval.Batch = batch.*;
    var batch_in = batch;
    if (call.arg) |arg| if (arg == .col_ref) {
        const pos = column_lookup[arg.col_ref.col_idx] orelse return error.BadColumn;
        if (switch (batch.cols[pos]) {
            inline else => |c| c.codesOnly(),
        }) {
            const cols = try arena.dupe(filter_eval.Batch.Column, batch.cols);
            cols[pos] = try agg_coded.materialize(arena, batch.cols[pos]);
            flat_batch.cols = cols;
            batch_in = &flat_batch;
        }
    };
    var input: PreparedAggInput = try .init(arena, call, batch_in, column_lookup, outer_sel, true);
    defer input.deinit(arena);
    const sel = input.selection();
    const values = input.values;
    const u64_col = input.unsigned_64;

    switch (call.func) {
        .count => state.count += sel.count(),
        .count_distinct => try foldDistinct(persist, state, values.?, sel),
        .sum => try foldSum(state, values.?, sel, u64_col, call.offset, if (input.gathered_from) |*g| g else null),
        .min => if (call.result == .bytes)
            try foldMinMaxBytesWithCharge(persist, true, state, values.?, sel, charge)
        else
            foldMin(state, values.?, sel, u64_col),
        .max => if (call.result == .bytes)
            try foldMinMaxBytesWithCharge(persist, false, state, values.?, sel, charge)
        else
            foldMax(state, values.?, sel, u64_col),
        .avg => try foldAvg(state, values.?, sel, u64_col, if (input.gathered_from) |*g| g else null),
        .var_samp, .var_pop, .stddev_samp, .stddev_pop => try foldMoments(state, values.?, sel, u64_col, momentScale(call)),
        .approx_count_distinct => try foldHll(persist, state, call, values.?, sel, charge),
        .quantile_cont => try foldQuantile(persist, state, values.?, sel, u64_col, charge),
        .string_agg => try foldText(persist, state, values.?, sel, charge),
        // Dispatched above, before one argument is prepared.
        .arg_max, .arg_min => unreachable,
    }
}

/// Several scalar calls on one flat signed integer input share one selection and one value pass. Admission is
/// complete before any state changes; expressions, per-call filters and coded histogram folds keep updateOne.
pub fn updateSharedInteger(
    arena: std.mem.Allocator,
    calls: []const AggCall,
    states: []Accumulator,
    handled: []const bool,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const filter_selection.SelectionVector,
) Error!bool {
    // COUNT(*) plus one argument cannot share value work. Keep that common case outside the typed setup.
    if (calls.len < 2 or (calls.len == 2 and (calls[0].arg == null or calls[1].arg == null))) return false;
    var col_idx: ?usize = null;
    var value_calls: usize = 0;
    var ops: u3 = 0;
    for (calls, handled) |call, h| {
        if (h) continue;
        if (call.where != null or call.func == .count_distinct) return false;
        const arg = call.arg orelse {
            if (call.func != .count) return false;
            continue;
        };
        if (arg != .col_ref or arg.col_ref.expr_type != .i64 or
            arg.col_ref.unsigned_64 or arg.col_ref.unsigned_32) return false;
        if (col_idx) |ci| {
            if (ci != arg.col_ref.col_idx) return false;
        } else col_idx = arg.col_ref.col_idx;
        value_calls += 1;
        switch (call.func) {
            .sum, .avg => ops |= 1,
            .min => ops |= 2,
            .max => ops |= 4,
            .count => {},
            .count_distinct => unreachable,
            // The shared kernel knows sum, min, max and avg.
            .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => return false,
        }
    }
    if (value_calls < 2) return false;
    const ci = col_idx orelse return false;
    if (ci >= lookup.len) return false;
    const pos = lookup[ci] orelse return false;
    const col = batch.cols[pos];
    if (col != .i32 and col != .i64) return false;
    if (col.codes() != null or col.levelsOnly() or col.nullInfo().max_rep != 0) return false;
    // A histogram column (planned only for unfiltered calls, so every present row is selected) folds each entry
    // once for all the calls, instead of once per call: `sum(x + k)` repeated 90 times is one pass.
    if (col.hist()) |h| return foldShared(calls, states, handled, outer.count(), switch (col) {
        inline .i32, .i64 => |c| histIntegerStats(h, c.dict),
        else => unreachable,
    });
    // COUNT-only decoding may carry rows in levels without a value lane. The shared kernel reads values.
    if (switch (col) {
        inline .i32, .i64 => |c| c.values.len < outer.len,
        else => unreachable,
    }) return false;
    var selected: ?filter_selection.SelectionVector = null;
    defer if (selected) |*mask| mask.deinit();
    if (columnHasNulls(col)) {
        selected = try outer.cloneAlloc(arena);
        intersectPresentMask(&selected.?, col);
    }
    const sel = if (selected) |*mask| mask else outer;
    const stats = switch (col) {
        inline .i32, .i64 => |c| blk: {
            // Dispatch once, keeping unused operations outside the inner loop.
            switch (ops) {
                inline 0...7 => |mask| break :blk sharedIntegerStats(mask, c.values, sel),
            }
        },
        else => unreachable,
    };
    return foldShared(calls, states, handled, outer.count(), stats);
}

fn foldShared(
    calls: []const AggCall,
    states: []Accumulator,
    handled: []const bool,
    outer_count: u64,
    stats: IntegerStats,
) bool {
    for (calls, states, handled) |call, *state, h| {
        if (h) continue;
        switch (call.func) {
            .count => state.count += if (call.arg == null) outer_count else stats.count,
            .sum => if (stats.count != 0) {
                state.sum_i = (state.sum_i orelse 0) + stats.sum + @as(i128, call.offset) * stats.count;
            },
            .min => if (stats.count != 0) {
                state.min_i = if (state.min_i) |v| @min(v, stats.min) else stats.min;
            },
            .max => if (stats.count != 0) {
                state.max_i = if (state.max_i) |v| @max(v, stats.max) else stats.max;
            },
            .avg => state.avg.addIntSum(stats.sum, stats.count),
            .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
        }
    }
    return true;
}

const IntegerStats = struct {
    sum: i128 = 0,
    min: i64 = std.math.maxInt(i64),
    max: i64 = std.math.minInt(i64),
    count: u64 = 0,
};

fn histIntegerStats(hist: []const u64, dict: anytype) IntegerStats {
    var out: IntegerStats = .{};
    for (hist, dict) |n, v| {
        if (n == 0) continue;
        out.count += n;
        out.sum += @as(i128, v) * n;
        out.min = @min(out.min, v);
        out.max = @max(out.max, v);
    }
    return out;
}

fn sharedIntegerStats(comptime ops: u3, vals: anytype, sel: *const filter_selection.SelectionVector) IntegerStats {
    var out: IntegerStats = .{};
    for (sel.mask, 0..) |word, w| {
        // SelectionVector clears unused tail bits. Do not read placeholder values in inactive or NULL rows.
        out.count += @popCount(word);
        if (word == std.math.maxInt(u64)) {
            for (vals[w * 64 ..][0..64]) |v| {
                if (ops & 1 != 0) out.sum += @as(i128, v);
                if (ops & 2 != 0) out.min = @min(out.min, v);
                if (ops & 4 != 0) out.max = @max(out.max, v);
            }
        } else {
            var bits = word;
            while (bits != 0) : (bits &= bits - 1) {
                const v = vals[w * 64 + @ctz(bits)];
                if (ops & 1 != 0) out.sum += @as(i128, v);
                if (ops & 2 != 0) out.min = @min(out.min, v);
                if (ops & 4 != 0) out.max = @max(out.max, v);
            }
        }
    }
    return out;
}

fn foldDistinct(
    persist: std.mem.Allocator,
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
) Error!void {
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (sel.isActive(r)) try state.distinct.insertColRow(persist, col, r);
    }
}

/// Bytewise/unsigned min (`is_min`) or max over a decoded string column,
/// honoring the selection vector and the null mask. The per-batch winner is
/// a slice borrowed from the per-RG decode arena, so when it beats the
/// accumulator's running winner we dup it into `persist` (freeing the prior
/// owned copy). Rows compare first on their leading 16 bytes as one big-endian
/// integer: a strictly lesser (greater) prefix decides it, and ties continue in
/// 16-byte big-endian words before settling the tail with `std.mem.order`.
/// (8 bytes left too many ties: keys like `category_0010` share 9.)
pub fn foldMinMaxBytes(
    persist: std.mem.Allocator,
    comptime is_min: bool,
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
) Error!void {
    return foldMinMaxBytesWithCharge(persist, is_min, state, col, sel, null);
}

pub fn foldMinMaxBytesWithCharge(
    persist: std.mem.Allocator,
    comptime is_min: bool,
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    charge: ?*@import("accumulator.zig").WinnerCharge,
) Error!void {
    const vals = col.string.values;
    const def_levels = col.string.def_levels;
    const max_def = col.string.max_def;

    var batch_winner: ?[]const u8 = null;
    var wp: u128 = 0;
    for (sel.mask, 0..) |word, w| {
        var bits = word;
        while (bits != 0) : (bits &= bits - 1) {
            const i = w * 64 + @ctz(bits);
            if (def_levels) |dl| if (dl[i] != max_def) continue; // skip nulls
            const v = vals[i];
            const vp = prefix16(v);
            if (batch_winner) |win| {
                if (if (is_min) vp > wp else vp < wp) continue;
                if (vp == wp) {
                    const ord = orderAfterPrefix16(v, win);
                    if (!((is_min and ord == .lt) or (!is_min and ord == .gt))) continue;
                }
            }
            batch_winner = v;
            wp = vp;
        }
    }
    const cand = batch_winner orelse return; // nothing selected/present

    const slot: *?[]const u8 = switch (state.*) {
        .min_bytes, .max_bytes => |*s| s,
        else => unreachable,
    };
    try @import("accumulator.zig").considerWinnerWithCharge(persist, is_min, slot, cand, charge);
}

/// Byte order of `a` and `b` when `prefix16(a) == prefix16(b)`. Continues in 16-byte big-endian words while
/// both slices have a full word left, then settles what remains with `std.mem.order` so zero-padded ties
/// (`"a"` vs `"a\x00"`) compare by length.
inline fn orderAfterPrefix16(a: []const u8, b: []const u8) std.math.Order {
    const common = @min(a.len, b.len);
    if (common < 16) return std.math.order(a.len, b.len);
    var off: usize = 16;
    while (off + 16 <= common) : (off += 16) {
        const av = be128(a[off..][0..16]);
        const bv = be128(b[off..][0..16]);
        if (av != bv) return if (av < bv) .lt else .gt;
    }
    return std.mem.order(u8, a[off..], b[off..]);
}

/// Two 8-byte loads: as one `readInt(u128)`, LLVM can read the 16 bytes one at a time.
inline fn be128(p: *const [16]u8) u128 {
    return (@as(u128, std.mem.readInt(u64, p[0..8], .big)) << 64) | std.mem.readInt(u64, p[8..16], .big);
}

/// The first 16 bytes of `s` as a big-endian integer, zero-padded: a strictly lesser prefix means a strictly lesser
/// string in byte order, an equal one decides nothing.
pub inline fn prefix16(s: []const u8) u128 {
    if (s.len >= 16) return be128(s[0..16]);
    if (s.len >= 8) {
        // Bytes 8.. come from the last 8 bytes, shifted past the ones the first load already has; no copy, and no
        // read beyond the slice.
        const head = std.mem.readInt(u64, s[0..8], .big);
        const tail = std.mem.readInt(u64, s[s.len - 8 ..][0..8], .big);
        const rest: u64 = if (s.len == 8) 0 else tail << @intCast((16 - s.len) * 8);
        return (@as(u128, head) << 64) | rest;
    }
    var buf: [8]u8 = @splat(0);
    @memcpy(buf[0..s.len], s);
    return @as(u128, std.mem.readInt(u64, &buf, .big)) << 64;
}

/// One aggregate's input over one row group's batch: the rows it folds and the values it folds them from. The scalar
/// bulk fold (`updateOne`) and the grouped per-row fold (`updateOneGrouped`) prepare it the same way.
///
/// Null handling: when `call.arg` is a bare `col_ref` to an OPTIONAL
/// column, the column's present-mask is ANDed into the call's selection.
/// That lets `sum/min/max/avg/count(col)` produce the correct answer over
/// real-world parquet (writers like Spark / DuckDB emit columns OPTIONAL
/// even when actual nulls are present). Computed args over nullable
/// columns (e.g. `sum(cost * 2)` where cost is OPTIONAL) still error via
/// `expr_eval.evalExpr`'s reject — null-aware arithmetic in the binop
/// kernel is a separate slice.
pub const PreparedAggInput = struct {
    outer_sel: *const filter_selection.SelectionVector,
    /// The call's own copy of the selection, narrowed by its FILTER and its argument's nulls; null when neither
    /// applies. Owned, in the arena.
    own_sel: ?filter_selection.SelectionVector = null,
    /// The argument's values; null for count(*). Placeholder values sit at null positions, which the selection has
    /// already cleared.
    values: ?filter_eval.Batch.Column = null,
    /// `values` is a widened copy (i32/bool -> i64, f32 -> f64) owned in the arena, not a borrow of the batch.
    values_owned: bool = false,
    /// Unsigned INT64 column: the i64 lane holds raw bits; the numeric folds
    /// must reinterpret them as u64 (see ColRef.unsigned_64).
    unsigned_64: bool = false,
    /// The selection `values` were gathered from (`evalArg`), one value per selected row: a float sum walks it to add
    /// them in their rows' blocks (`sumBlocksGatheredF64`).
    gathered_from: ?filter_selection.SelectionVector = null,

    pub fn init(
        arena: std.mem.Allocator,
        call: AggCall,
        batch: *const filter_eval.Batch,
        column_lookup: []const ?usize,
        outer_sel: *const filter_selection.SelectionVector,
        /// A fold over the selected values alone (not by row, as a grouped fold is) lets `evalArg` gather rows.
        rowless: bool,
    ) Error!PreparedAggInput {
        var in: PreparedAggInput = .{ .outer_sel = outer_sel };
        errdefer in.deinit(arena);
        if (call.where) |pred| {
            in.own_sel = try outer_sel.cloneAlloc(arena);
            try filter_eval.evaluate(pred, batch, &in.own_sel.?, column_lookup, arena);
        }
        // A bare col_ref tolerates OPTIONAL columns and narrows the selection by their nulls; a computed argument goes
        // to the general evaluator, which still rejects nullable inputs.
        if (call.arg) |arg| switch (arg) {
            .col_ref => |c| try in.bindColRef(arena, batch, column_lookup, c),
            else => {
                // A float sum folds gathered values in their rows' blocks (`gathered_from`), which a NULL found after
                // the gather would shift: an argument that turns out to have one is evaluated again in place.
                in.values = if (rowless) try in.evalArg(arena, batch, column_lookup, arg, true) else try expr_eval.evalExpr(arena, &batch.restrictedTo(in.selection()), column_lookup, arg);
                if (rowless and in.gathered_from != null and agg_coded.floatSum(call) and columnHasNulls(in.values.?)) {
                    in.own_sel = in.gathered_from;
                    in.gathered_from = null;
                    in.values = try in.evalArg(arena, batch, column_lookup, arg, false);
                }
                // A function only the generic fold runs reads values: a computed argument that passes a dictionary through
                // (`coalesce(s, s)` over a coded column) is expanded first.
                if (call.func.extended()) switch (in.values.?) {
                    inline else => |c| if (c.codesOnly()) {
                        in.values = try agg_coded.materialize(arena, in.values.?);
                    },
                };
                // A computed value may be NULL (`strlen` of a NULL): skipped, as a bare column's NULLs are.
                if (columnHasNulls(in.values.?)) {
                    if (in.own_sel == null) in.own_sel = try in.outer_sel.cloneAlloc(arena);
                    intersectPresentMask(&in.own_sel.?, in.values.?);
                }
            },
        };
        return in;
    }

    /// Evaluate a computed argument. Under a sparse selection only the selected rows are evaluated: the columns it
    /// reads are gathered to them (`agg_coded.gatherSelected`) and the selection becomes all of the gathered rows,
    /// so a filter that keeps 2% of a row group computes 2% of the products. Coded columns are gathered either way.
    fn evalArg(
        self: *PreparedAggInput,
        arena: std.mem.Allocator,
        batch: *const filter_eval.Batch,
        column_lookup: []const ?usize,
        arg: expr_ast.Expr,
        may_gather: bool,
    ) Error!filter_eval.Batch.Column {
        const refs = try arena.alloc(bool, column_lookup.len);
        defer arena.free(refs);
        @memset(refs, false);
        arg.collectColumns(refs);
        var any_coded = false;
        for (refs, column_lookup) |r, pos| if (r) if (pos) |p| {
            any_coded = any_coded or batch.cols[p].codes() != null;
        };
        const sel = self.selection();
        const active = sel.count();
        const sparse = may_gather and active * 4 <= batch.num_rows;
        if (!sparse and !any_coded) return expr_eval.evalExpr(arena, &batch.restrictedTo(sel), column_lookup, arg);

        const cols = try arena.dupe(filter_eval.Batch.Column, batch.cols);
        for (refs, column_lookup) |r, pos| if (r) if (pos) |p| {
            cols[p] = if (sparse)
                try agg_coded.gatherSelected(arena, batch.cols[p], sel, active)
            else
                try agg_coded.materialize(arena, batch.cols[p]);
        };
        const rows = if (sparse) active else batch.num_rows;
        // Dense, the gathered columns keep every row: the selection still says which ones the result is wanted for.
        const gathered: filter_eval.Batch = .{ .cols = cols, .num_rows = rows, .sel = if (sparse) null else sel };
        const values = try expr_eval.evalExpr(arena, &gathered, column_lookup, arg);
        if (!sparse) return values;
        self.gathered_from = if (self.own_sel) |s| s else try self.outer_sel.cloneAlloc(arena);
        self.own_sel = try filter_selection.SelectionVector.init(arena, active);
        return values;
    }

    pub fn selection(self: *const PreparedAggInput) *const filter_selection.SelectionVector {
        return if (self.own_sel) |*s| s else self.outer_sel;
    }

    /// Free the temporaries newest first. The per-RG arena only reclaims its newest allocation, so handing the widened
    /// copy back lets the next aggregate's widen land on bytes already faulted in instead of fresh pages.
    pub fn deinit(self: *PreparedAggInput, arena: std.mem.Allocator) void {
        if (self.values_owned) switch (self.values.?) {
            inline .i64, .f64 => |x| arena.free(x.values),
            else => unreachable,
        };
        if (self.own_sel) |*s| s.deinit();
        if (self.gathered_from) |*s| s.deinit();
        self.* = undefined;
    }

    /// Bind a bare col_ref argument, widening it to its aggregate lane. Rejects nested (LIST/MAP) columns: flat-fold
    /// semantics over a nested column aren't well-defined here.
    fn bindColRef(
        self: *PreparedAggInput,
        arena: std.mem.Allocator,
        batch: *const filter_eval.Batch,
        column_lookup: []const ?usize,
        c: expr_ast.ColRef,
    ) Error!void {
        const pos = column_lookup[c.col_idx] orelse return error.BadColumn;
        const raw = batch.cols[pos];
        switch (raw) {
            inline else => |x| if (x.max_rep > 0) return error.UnsupportedAggType,
        }

        // Intersect the present-mask only if the column actually carries
        // null entries (a no-op for REQUIRED columns and for OPTIONAL
        // columns whose every row happens to be present).
        if (columnHasNulls(raw)) {
            if (self.own_sel == null) self.own_sel = try self.outer_sel.cloneAlloc(arena);
            intersectPresentMask(&self.own_sel.?, raw);
        }

        self.unsigned_64 = c.unsigned_64;
        switch (c.expr_type) {
            // Already the lane's type: borrowed, not copied.
            .i64 => {
                self.values = .{ .i64 = .{ .values = try expr_eval.widenColRefToI64(arena, raw, c) } };
                self.values_owned = raw != .i64;
            },
            .f64 => {
                self.values = .{ .f64 = .{ .values = try expr_eval.widenToF64(arena, raw) } };
                self.values_owned = raw != .f64;
            },
            // String columns pass through unwidened; foldMinMaxBytes compares the
            // borrowed slices and dups the winner into `persist`.
            .str => self.values = raw,
            .dec => self.values = try expr_eval.exactColumn(raw),
        }
    }
};

inline fn columnHasNulls(col: filter_eval.Batch.Column) bool {
    return switch (col) {
        inline else => |c| c.has_nulls,
    };
}

/// Clear bits in `sel` for rows where the column is null. Operates
/// per-bit; for typical RG sizes (~1M rows) this runs once and is
/// not a hot path. The fold inner loops do remain SIMD-able.
pub fn intersectPresentMask(
    sel: *filter_selection.SelectionVector,
    col: filter_eval.Batch.Column,
) void {
    switch (col) {
        inline else => |c| {
            const dls = c.def_levels orelse return;
            const max_def = c.max_def;
            const len = @min(dls.len, sel.len);
            // 64 levels compared as one vector into a word of present bits: no branch per row.
            const full = len / 64;
            const md: @Vector(64, u32) = @splat(max_def);
            for (sel.mask[0..full], 0..) |*word, w| {
                const d: @Vector(64, u32) = dls[w * 64 ..][0..64].*;
                word.* &= @as(u64, @bitCast(d >= md));
            }
            for (full * 64..len) |i| if (dls[i] < max_def) sel.set(i, false);
        },
    }
}

// ============================================================
// SIMD inner loops (C4.y).
//
// Selection-vector aware reductions over numeric arrays. Per-64-row
// block dispatch:
//
//   - sel word == ~0  (all 64 active)  → SIMD vector fold
//   - sel word == 0   (none active)    → skip
//   - sel word mixed                   → scalar bit-walk
//
// Block-level dispatch beats per-lane masking on real workloads:
// it avoids @select / vector-mask construction for the common case
// where filters bin large contiguous regions in or out (typical for
// stat-pruned and time-clustered data). The mixed case is the only
// expensive branch and it uses ctz to skip directly to set bits.
//
// Vector lane count: 4 for both i64 and f64 — fits a 32-byte AVX2
// ymm register; 64-row blocks unroll to 16 SIMD ops. Wider would
// need AVX-512 which Lambda x86_64 may or may not provide.
// ============================================================

const VLANES: usize = 4;
const VI64 = @Vector(VLANES, i64);
const VF64 = @Vector(VLANES, f64);

/// Sum of an i64 column under a SelectionVector. Returns i128 to
/// preserve precision for full-range i64 inputs — pairwise i64
/// addition wraps at MAX/MIN, so the accumulator must be wider.
///
/// Block-level dispatch is preserved (skip / hot / mixed): the all-
/// active fast path is a tight scalar loop the compiler autovectorizes
/// at the load + partial-sum level, then widens to i128 at fold time.
/// The 2026-05-06 bug that motivated this (`benchmark_100mb.parquet`'s
/// `int64_random` column overflowed the previous `@Vector(N, i64)`
/// accumulator) is fixed here: every add lands in i128.
pub fn simdSumI64(vals: []const i64, sel: *const filter_selection.SelectionVector) i128 {
    var acc: i128 = 0;
    var word_i: usize = 0;
    while ((word_i + 1) * 64 <= vals.len) : (word_i += 1) {
        const w = sel.mask[word_i];
        const base = word_i * 64;
        if (w == std.math.maxInt(u64)) {
            for (vals[base .. base + 64]) |v| acc += @as(i128, v);
        } else if (w != 0) {
            var bits = w;
            while (bits != 0) {
                const idx: u6 = @intCast(@ctz(bits));
                acc += @as(i128, vals[base + idx]);
                bits &= bits - 1;
            }
        }
    }
    const tail_start = word_i * 64;
    for (tail_start..vals.len) |i| if (sel.isActive(i)) {
        acc += @as(i128, vals[i]);
    };
    return acc;
}

/// Unsigned-INT64 sum/min/max: the i64 lane carries raw bits, so reinterpret
/// each as u64 before widening to i128. Scalar (uint64 columns are rare enough
/// not to warrant a SIMD kernel; the signed paths above stay the hot ones).
fn sumU64(vals: []const i64, sel: *const filter_selection.SelectionVector) i128 {
    var acc: i128 = 0;
    for (vals, 0..) |v, i| if (sel.isActive(i)) {
        acc += @as(i128, @as(u64, @bitCast(v)));
    };
    return acc;
}

fn minMaxU64(
    comptime is_min: bool,
    vals: []const i64,
    sel: *const filter_selection.SelectionVector,
) ?i128 {
    var acc: ?u64 = null;
    for (vals, 0..) |v, i| if (sel.isActive(i)) {
        const u: u64 = @bitCast(v);
        acc = if (acc) |c| (if (is_min) @min(c, u) else @max(c, u)) else u;
    };
    return if (acc) |u| @as(i128, u) else null;
}

/// Generic SIMD min/max reducer. Uses sentinel-init (max-int / min-int
/// for i64, +inf / -inf for f64) so the vector fold doesn't need a
/// "first value seen" guard. The optional return preserves "no values
/// seen" semantics for the caller (sentinel-init then no-active-bits
/// would otherwise return the sentinel).
fn simdMinMaxI64(
    comptime is_min: bool,
    vals: []const i64,
    sel: *const filter_selection.SelectionVector,
) ?i64 {
    const sentinel: i64 = if (is_min) std.math.maxInt(i64) else std.math.minInt(i64);
    var acc_v: VI64 = @splat(sentinel);
    var acc_s: i64 = sentinel;
    var any_active = false;
    var word_i: usize = 0;
    while ((word_i + 1) * 64 <= vals.len) : (word_i += 1) {
        const w = sel.mask[word_i];
        const base = word_i * 64;
        if (w == std.math.maxInt(u64)) {
            any_active = true;
            inline for (0..64 / VLANES) |k| {
                const chunk: VI64 = vals[base + k * VLANES ..][0..VLANES].*;
                acc_v = if (is_min) @min(acc_v, chunk) else @max(acc_v, chunk);
            }
        } else if (w != 0) {
            any_active = true;
            var bits = w;
            while (bits != 0) {
                const idx: u6 = @intCast(@ctz(bits));
                const v = vals[base + idx];
                acc_s = if (is_min) @min(acc_s, v) else @max(acc_s, v);
                bits &= bits - 1;
            }
        }
    }
    const v_reduced = if (is_min) @reduce(.Min, acc_v) else @reduce(.Max, acc_v);
    acc_s = if (is_min) @min(acc_s, v_reduced) else @max(acc_s, v_reduced);
    const tail_start = word_i * 64;
    for (tail_start..vals.len) |i| if (sel.isActive(i)) {
        any_active = true;
        const v = vals[i];
        acc_s = if (is_min) @min(acc_s, v) else @max(acc_s, v);
    };
    return if (any_active) acc_s else null;
}

/// Float min (`is_min`) or max of the selected values in `minTotal`/`maxTotal` order, null when none is selected.
/// Lanes fold with the same order, so the answer doesn't depend on which lane a value lands in.
pub fn simdMinMaxF64(
    comptime is_min: bool,
    vals: []const f64,
    sel: *const filter_selection.SelectionVector,
) ?f64 {
    // The identity of each order: NaN is above every number (min skips it), -inf below every number but NaN.
    const identity: f64 = if (is_min) std.math.nan(f64) else -std.math.inf(f64);
    var acc_v: VF64 = @splat(identity);
    var acc_s: f64 = identity;
    var any_active = false;
    var word_i: usize = 0;
    while ((word_i + 1) * 64 <= vals.len) : (word_i += 1) {
        const w = sel.mask[word_i];
        const base = word_i * 64;
        if (w == std.math.maxInt(u64)) {
            any_active = true;
            inline for (0..64 / VLANES) |k| {
                const chunk: VF64 = vals[base + k * VLANES ..][0..VLANES].*;
                acc_v = if (is_min) vMinTotal(acc_v, chunk) else vMaxTotal(acc_v, chunk);
            }
        } else if (w != 0) {
            any_active = true;
            var bits = w;
            while (bits != 0) {
                const idx: u6 = @intCast(@ctz(bits));
                const v = vals[base + idx];
                acc_s = if (is_min) minTotal(acc_s, v) else maxTotal(acc_s, v);
                bits &= bits - 1;
            }
        }
    }
    const lanes: [VLANES]f64 = acc_v;
    for (lanes) |l| acc_s = if (is_min) minTotal(acc_s, l) else maxTotal(acc_s, l);
    const tail_start = word_i * 64;
    for (tail_start..vals.len) |i| if (sel.isActive(i)) {
        any_active = true;
        const v = vals[i];
        acc_s = if (is_min) minTotal(acc_s, v) else maxTotal(acc_s, v);
    };
    return if (any_active) acc_s else null;
}

/// `minTotal` lane by lane.
inline fn vMinTotal(a: VF64, b: VF64) VF64 {
    const a_nan: @Vector(VLANES, u1) = @intFromBool(a != a);
    const b_nan: @Vector(VLANES, u1) = @intFromBool(b != b);
    const lt: @Vector(VLANES, u1) = @intFromBool(a < b);
    const eq: @Vector(VLANES, u1) = @intFromBool(a == b);
    const a_neg: @Vector(VLANES, u1) = @truncate(@as(@Vector(VLANES, u64), @bitCast(a)) >> @splat(63));
    const take_a = ~a_nan & (b_nan | lt | (eq & a_neg));
    return @select(f64, take_a == @as(@Vector(VLANES, u1), @splat(1)), a, b);
}

/// `maxTotal` lane by lane.
inline fn vMaxTotal(a: VF64, b: VF64) VF64 {
    const a_nan: @Vector(VLANES, u1) = @intFromBool(a != a);
    const b_nan: @Vector(VLANES, u1) = @intFromBool(b != b);
    const gt: @Vector(VLANES, u1) = @intFromBool(a > b);
    const eq: @Vector(VLANES, u1) = @intFromBool(a == b);
    const a_neg: @Vector(VLANES, u1) = @truncate(@as(@Vector(VLANES, u64), @bitCast(a)) >> @splat(63));
    const take_a = a_nan | (~b_nan & (gt | (eq & ~a_neg)));
    return @select(f64, take_a == @as(@Vector(VLANES, u1), @splat(1)), a, b);
}

fn foldSum(
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
    offset: i64,
    gathered_from: ?*const filter_selection.SelectionVector,
) Error!void {
    if (!sel.any()) return; // no values: leave a NULL sum NULL
    switch (state.*) {
        .sum_i => |*s| {
            const sum = if (unsigned_64) sumU64(col.i64.values, sel) else simdSumI64(col.i64.values, sel);
            s.* = (s.* orelse 0) + sum + @as(i128, offset) * sel.count();
        },
        .sum_f => |*s| s.* = if (gathered_from) |g|
            sumBlocksGatheredF64(s.* orelse F64Sum.identity, col.f64.values, g)
        else
            sumBlocksF64(s.* orelse F64Sum.identity, col.f64.values, sel),
        .sum_d => |*d| d.add(sumExact(col, sel), sel.count()),
        else => return error.UnsupportedAggType,
    }
}

/// Exact sum of the selected values of an exact column (`.i32`, `.i64` or `.i128` lane, unscaled).
fn sumExact(col: filter_eval.Batch.Column, sel: *const filter_selection.SelectionVector) i192 {
    return switch (col) {
        .i64 => |c| simdSumI64(c.values, sel),
        .i32 => |c| blk: {
            var acc: i64 = 0; // 2^31 per row: no i64 overflow before 2^32 rows, and a row group has fewer
            const Ctx = struct {
                vals: []const i32,
                acc: *i64,
                fn f(ctx: @This(), r: usize) void {
                    ctx.acc.* += ctx.vals[r];
                }
            };
            agg_coded.forEachActive(sel, c.values.len, Ctx.f, Ctx{ .vals = c.values, .acc = &acc });
            break :blk acc;
        },
        .i128 => |c| sumI128(c.values, sel),
        else => unreachable,
    };
}

fn extremeExact(
    comptime is_min: bool,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
) ?i128 {
    return switch (col) {
        .i64 => |c| if (simdMinMaxI64(is_min, c.values, sel)) |v| v else null,
        .i32 => |c| blk: {
            const Ctx = struct {
                vals: []const i32,
                best: ?i32 = null,
                fn f(ctx: *@This(), r: usize) void {
                    const v = ctx.vals[r];
                    ctx.best = if (ctx.best) |b| (if (is_min) @min(b, v) else @max(b, v)) else v;
                }
            };
            var ctx: Ctx = .{ .vals = c.values };
            agg_coded.forEachActive(sel, c.values.len, Ctx.f, &ctx);
            break :blk if (ctx.best) |v| v else null;
        },
        .i128 => |c| extremeI128(is_min, c.values, sel),
        else => unreachable,
    };
}

/// The scale of a DECIMAL argument, which the variance family reads as the DOUBLE DuckDB casts it to; null for an
/// integer or float one.
pub fn momentScale(call: AggCall) ?u8 {
    const arg = call.arg orelse return null;
    return if (arg.typeOf() == .dec) arg.decSpec().?.scale else null;
}

/// Row `r` of the variance family's argument as the DOUBLE it folds: a float lane, an integer lane widened (a UInt64
/// column keeps its bits in the i64 lane), or a DECIMAL's unscaled value at `scale`. Null for any other lane.
pub inline fn momentAt(col: filter_eval.Batch.Column, r: usize, unsigned_64: bool, scale: ?u8) ?f64 {
    if (scale) |s| return switch (col) {
        .i32, .i64, .i128 => expr_ast.decimalToDouble(exactAt(col, r), s),
        else => null,
    };
    return switch (col) {
        .i32 => |c| @floatFromInt(c.values[r]),
        .i64 => |c| if (unsigned_64) @floatFromInt(@as(u64, @bitCast(c.values[r]))) else @floatFromInt(c.values[r]),
        .f32 => |c| c.values[r],
        .f64 => |c| c.values[r],
        else => null,
    };
}

const ArgScalarVisit = struct {
    state: *Accumulator,
    persist: std.mem.Allocator,
    charge: ?*accumulator_mod.WinnerCharge,

    pub fn visit(self: *ArgScalarVisit, _: usize, order: argminmax.Order, is_min: bool, val: []const u8, arg: []const u8) Error!void {
        try self.state.blob.offerArg(self.persist, self.charge, order, is_min, val, arg);
    }
};

const ArgCell = enum { int, float, text, wide };

fn argCellKind(e: expr_ast.Expr) ArgCell {
    return switch (e.typeOf()) {
        .i64 => .int,
        .f64 => .float,
        .str => .text,
        .dec => .wide,
    };
}

/// The bytes of row `r` of a prepared argument of `kind`: eight for a number, sixteen for a DECIMAL's unscaled value,
/// the text itself otherwise.
inline fn argCell(kind: ArgCell, col: filter_eval.Batch.Column, r: usize, buf: *[16]u8) ?[]const u8 {
    switch (kind) {
        .wide => {
            buf.* = argminmax.bytes16(switch (col) {
                .i32, .i64, .i128 => exactAt(col, r),
                else => return null,
            });
            return buf;
        },
        .int => {
            buf[0..8].* = argminmax.bytes8(switch (col) {
                .i64 => |c| c.values[r],
                else => return null,
            });
            return buf[0..8];
        },
        .float => {
            buf[0..8].* = argminmax.bytes8(switch (col) {
                .f64 => |c| c.values[r],
                else => return null,
            });
            return buf[0..8];
        },
        .text => return textAt(col, r),
    }
}

/// Every row `arg_max` or `arg_min` considers, in row order: both arguments prepared as any aggregate's is (the FILTER
/// applied, a column's NULLs and a computed value's dropped from the selection), then `visitor.visit(row, order,
/// is_min, val, arg)` for each selected row. A code-only column is expanded first.
pub fn forEachArgRow(
    arena: std.mem.Allocator,
    call: AggCall,
    batch: *const filter_eval.Batch,
    column_lookup: []const ?usize,
    outer_sel: *const filter_selection.SelectionVector,
    visitor: anytype,
) Error!void {
    const arg1 = call.arg orelse return error.BadAggArg;
    const arg2 = call.arg2 orelse return error.BadAggArg;
    var flat: filter_eval.Batch = batch.*;
    var batch_in = batch;
    // Every column either argument reads that the decoder left as codes and a dictionary is expanded first, a bare column
    // or one under a computed argument (`coalesce(s, s)`).
    var cols: ?[]filter_eval.Batch.Column = null;
    const refs = try arena.alloc(bool, column_lookup.len);
    @memset(refs, false);
    arg1.collectColumns(refs);
    arg2.collectColumns(refs);
    for (refs, column_lookup) |wanted, at| if (wanted) if (at) |pos| {
        if (switch (batch.cols[pos]) {
            inline else => |c| c.codesOnly(),
        }) {
            if (cols == null) cols = try arena.dupe(filter_eval.Batch.Column, batch.cols);
            cols.?[pos] = try agg_coded.materialize(arena, batch.cols[pos]);
            flat.cols = cols.?;
            batch_in = &flat;
        }
    };
    var first = call;
    first.arg2 = null;
    var in_a: PreparedAggInput = try .init(arena, first, batch_in, column_lookup, outer_sel, false);
    defer in_a.deinit(arena);
    var second = call;
    second.arg = arg2;
    second.arg2 = null;
    second.where = null;
    var in_b: PreparedAggInput = try .init(arena, second, batch_in, column_lookup, in_a.selection(), false);
    defer in_b.deinit(arena);
    const sel = in_b.selection();
    const va = in_a.values orelse return error.BadAggArg;
    const vb = in_b.values orelse return error.BadAggArg;
    const a_kind = argCellKind(arg1);
    const b_kind = argCellKind(arg2);
    const order: argminmax.Order = switch (b_kind) {
        .int => if (arg2 == .col_ref and arg2.col_ref.unsigned_64) .unsigned else .signed,
        .float => .double,
        .text => .text,
        .wide => .wide,
    };
    const is_min = call.func == .arg_min;
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (!sel.isActive(r)) continue;
        var buf_a: [16]u8 = undefined;
        var buf_b: [16]u8 = undefined;
        const arg = argCell(a_kind, va, r, &buf_a) orelse return error.UnsupportedAggType;
        const val = argCell(b_kind, vb, r, &buf_b) orelse return error.UnsupportedAggType;
        try visitor.visit(r, order, is_min, val, arg);
    }
}

/// Row `r` of a text lane, whether it holds its values or codes into a dictionary.
pub inline fn textAt(col: filter_eval.Batch.Column, r: usize) ?[]const u8 {
    return switch (col) {
        .string => |c| if (c.codes) |codes| c.dict[codes[r]] else c.values[r],
        else => null,
    };
}

/// The selected rows' texts, in row order, onto the call's list.
fn foldText(
    persist: std.mem.Allocator,
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    charge: ?*accumulator_mod.WinnerCharge,
) Error!void {
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (!sel.isActive(r)) continue;
        try state.blob.appendText(persist, charge, textAt(col, r) orelse return error.UnsupportedAggType);
    }
}

/// The selected rows' values, as doubles, onto the call's list.
fn foldQuantile(
    persist: std.mem.Allocator,
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
    charge: ?*accumulator_mod.WinnerCharge,
) Error!void {
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (!sel.isActive(r)) continue;
        try state.blob.appendF64(persist, charge, momentAt(col, r, unsigned_64, null) orelse return error.UnsupportedAggType);
    }
}

/// The selected rows' hashes into the call's sketch, which is made on the first.
fn foldHll(
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    charge: ?*accumulator_mod.WinnerCharge,
) Error!void {
    if (!sel.any()) return;
    const kind = hll.kindOfColRef(call.arg.?.col_ref) orelse return error.UnsupportedAggType;
    const sketch = try state.blob.sketch(persist, charge);
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (sel.isActive(r)) hll.insert(sketch, try hll.hashRow(kind, col, r));
    }
}

/// The selected rows in order through the running mean and squared deviations: the order is the answer, so no block
/// or SIMD reordering.
fn foldMoments(
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
    scale: ?u8,
) Error!void {
    const m = &state.moments;
    var r: usize = 0;
    while (r < sel.len) : (r += 1) {
        if (sel.isActive(r)) m.add(momentAt(col, r, unsigned_64, scale) orelse return error.UnsupportedAggType);
    }
}

/// Row `r` of an exact column (any of its lanes) as an unscaled i128.
pub inline fn exactAt(col: filter_eval.Batch.Column, r: usize) i128 {
    return switch (col) {
        .i32 => |c| c.values[r],
        .i64 => |c| c.values[r],
        .i128 => |c| c.values[r],
        else => unreachable,
    };
}

/// Exact sum of the selected unscaled values. Adds in i128 and carries into the wide sum only when an add would
/// overflow, so the common case is one 128-bit add per row.
fn sumI128(vals: []const i128, sel: *const filter_selection.SelectionVector) i192 {
    const Ctx = struct {
        vals: []const i128,
        wide: i192 = 0,
        part: i128 = 0,
        fn f(ctx: *@This(), r: usize) void {
            const v = ctx.vals[r];
            const sum, const over = @addWithOverflow(ctx.part, v);
            if (over != 0) {
                ctx.wide += ctx.part;
                ctx.part = v;
            } else ctx.part = sum;
        }
    };
    var ctx: Ctx = .{ .vals = vals };
    agg_coded.forEachActive(sel, vals.len, Ctx.f, &ctx);
    return ctx.wide + ctx.part;
}

fn extremeI128(comptime is_min: bool, vals: []const i128, sel: *const filter_selection.SelectionVector) ?i128 {
    const Ctx = struct {
        vals: []const i128,
        best: ?i128 = null,
        fn f(ctx: *@This(), r: usize) void {
            const v = ctx.vals[r];
            ctx.best = if (ctx.best) |b| (if (is_min) @min(b, v) else @max(b, v)) else v;
        }
    };
    var ctx: Ctx = .{ .vals = vals };
    agg_coded.forEachActive(sel, vals.len, Ctx.f, &ctx);
    return ctx.best;
}

fn foldMin(
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
) void {
    switch (state.*) {
        .min_i => |*s| {
            const v_opt: ?i128 = if (unsigned_64)
                minMaxU64(true, col.i64.values, sel)
            else if (simdMinMaxI64(true, col.i64.values, sel)) |v| @as(i128, v) else null;
            if (v_opt) |v| foldExtremeI(true, s, v);
        },
        .min_f => |*s| if (simdMinMaxF64(true, col.f64.values, sel)) |v| foldExtremeF(true, s, v),
        .min_d => |*s| if (extremeExact(true, col, sel)) |v| foldExtremeI(true, s, v),
        else => unreachable,
    }
}

fn foldMax(
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
) void {
    switch (state.*) {
        .max_i => |*s| {
            const v_opt: ?i128 = if (unsigned_64)
                minMaxU64(false, col.i64.values, sel)
            else if (simdMinMaxI64(false, col.i64.values, sel)) |v| @as(i128, v) else null;
            if (v_opt) |v| foldExtremeI(false, s, v);
        },
        .max_f => |*s| if (simdMinMaxF64(false, col.f64.values, sel)) |v| foldExtremeF(false, s, v),
        .max_d => |*s| if (extremeExact(false, col, sel)) |v| foldExtremeI(false, s, v),
        else => unreachable,
    }
}

fn foldAvg(
    state: *Accumulator,
    col: filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    unsigned_64: bool,
    gathered_from: ?*const filter_selection.SelectionVector,
) Error!void {
    if (state.* == .avg_d) return state.avg_d.add(sumExact(col, sel), sel.count());
    const a = &state.avg;
    switch (col) {
        .i64 => |c| {
            // i64 → f64 widening per-lane isn't a clean SIMD op in
            // Zig 0.16, and avg over int columns is rare relative to
            // float (cost data is f64). Keep scalar; if profiling
            // shows otherwise, widen with a one-shot per-RG cast.
            for (c.values, 0..) |v, i| if (sel.isActive(i)) {
                a.addInt(if (unsigned_64) @as(u64, @bitCast(v)) else v);
            };
        },
        .f64 => |c| {
            const cnt = sel.count();
            if (cnt == 0) return;
            const seed = if (a.count == 0) F64Sum.identity else a.floatSum();
            const next = if (gathered_from) |g|
                sumBlocksGatheredF64(seed, c.values, g)
            else
                sumBlocksF64(seed, c.values, sel);
            a.setFloatSum(next);
            a.is_int = false;
            a.count += cnt;
        },
        else => return error.UnsupportedAggType,
    }
}

pub fn testI64Meta(
    arena: std.mem.Allocator,
    row_groups: std.ArrayList(schema.RowGroup),
    num_rows: i64,
    repetition: schema.FieldRepetitionType,
) !schema.FileMetaData {
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.append(arena, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = 1,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try elems.append(arena, .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = repetition,
        .name = "x",
        .num_children = 0,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    return .{
        .version = 1,
        .schema = elems,
        .num_rows = num_rows,
        .created_by = null,
        .row_groups = row_groups,
    };
}
