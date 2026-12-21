//! Encoded execution: aggregates folded in the dictionary-code domain.
//!
//! A column decoded as codes (`ColumnT.codes` + `dict`) never materializes its values. Aggregates over it
//! histogram the selected rows' codes, then fold each dictionary entry once, weighted by its count:
//!   sum = Σ count[k]·dict[k], count = Σ count[k], min/max = extremum over entries with count[k] > 0.
//! Grouping by coded keys maps each row's tuple of codes to a dense composite index, resolves each composite that
//! occurs to a group id once (through the same serialized key the row path builds, so groups are identical), and
//! folds per composite rather than per row.
//!
//! Integer results are exact. Float SUM/AVG keep canonical scalar blocks or grouped row order; their values are
//! never reassociated into histogram-weighted sums.

const std = @import("std");
const filter_eval = @import("../filter/eval.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_selection = @import("../filter/selection.zig");
const expr_ast = @import("ast.zig");
const expr_eval = @import("eval.zig");
const plan_facts = @import("plan_facts.zig");
const agg = @import("agg.zig");
const DecodeBudget = @import("../consumer.zig").DecodeBudget;
const huge_pages = @import("../huge_pages.zig");
const path_registry = @import("../path_registry.zig");
const column_mod = @import("../parquet/column.zig");

const Column = filter_eval.Batch.Column;
const Sel = filter_selection.SelectionVector;
const Accumulator = agg.Accumulator;
const AggCall = agg.AggCall;
const Error = agg.Error;
const core_bytes = @import("../bytes.zig");
const keyEql = core_bytes.keyEql;
const KeyHashMapUnmanaged = core_bytes.KeyHashMapUnmanaged;

/// A sum or avg of floats: it folds in the one row order every path shares (`agg.sumBlocksF64`, and the row fold for
/// groups), never through per-composite partials or a histogram, which round in another order.
pub fn floatSum(call: AggCall) bool {
    return (call.func == .sum or call.func == .avg) and call.arg != null and call.arg.?.typeOf() == .f64;
}

/// The coded column a bare col_ref argument names, or null when the call can't take the coded path.
pub fn codedArg(call: AggCall, batch: *const filter_eval.Batch, lookup: []const ?usize) ?Column {
    const arg = call.arg orelse return null;
    if (arg != .col_ref) return null;
    const pos = lookup[arg.col_ref.col_idx] orelse return null;
    const col = batch.cols[pos];
    if (col.codes() == null) return null;
    if (col.nullInfo().max_rep > 0) return null;
    return col;
}

/// Column `ci` of the batch as codes, when its dictionary is small enough that work per entry beats work per row
/// over `selected` rows.
fn fewEntries(batch: *const filter_eval.Batch, lookup: []const ?usize, ci: usize, selected: usize) ?Column {
    const col = batch.cols[lookup[ci] orelse return null];
    if (col.codes() == null or col.nullInfo().max_rep > 0) return null;
    const entries = col.dictLen();
    if (entries == 0 or entries *| column_mod.dictionary_rows_per_entry > selected) return null;
    return col;
}

/// The dictionary column a computed argument of `call` reads alone, when it is worth evaluating per entry.
fn entrySource(call: AggCall, batch: *const filter_eval.Batch, lookup: []const ?usize, selected: usize) ?Column {
    if (call.func.extended() or call.arg2 != null) return null;
    const arg = call.arg orelse return null;
    if (arg == .col_ref or arg.typeOf() == .dec) return null;
    return fewEntries(batch, lookup, plan_facts.soleColumn(arg) orelse return null, selected);
}

/// The two dictionary columns of `sum(a + b)` or `sum(a - b)` over integers without NULLs.
fn columnTerms(call: AggCall, batch: *const filter_eval.Batch, lookup: []const ?usize, selected: usize) ?[2]Column {
    if (call.func != .sum or call.offset != 0 or call.arg2 != null) return null;
    const arg = call.arg orelse return null;
    if (arg != .binop or arg.typeOf() != .i64) return null;
    const b = arg.binop;
    if ((b.op != .add and b.op != .sub) or b.left.* != .col_ref or b.right.* != .col_ref) return null;
    if (b.left.col_ref.col_idx == b.right.col_ref.col_idx) return null; // one column: `entrySource`
    var cols: [2]Column = undefined;
    for (&cols, [_]expr_ast.ColRef{ b.left.col_ref, b.right.col_ref }) |*col, ref| {
        if (ref.expr_type != .i64 or ref.unsigned_64) return null;
        col.* = fewEntries(batch, lookup, ref.col_idx, selected) orelse return null;
        if ((col.* != .i32 and col.* != .i64) or columnHasNulls(col.*)) return null;
    }
    return cols;
}

/// Whether `updateOneCoded` takes this computed argument, so that the row plan (`sharedRoot`) leaves it alone.
pub fn foldsByCode(call: AggCall, batch: *const filter_eval.Batch, lookup: []const ?usize, selected: usize) bool {
    return entrySource(call, batch, lookup, selected) != null or columnTerms(call, batch, lookup, selected) != null;
}

/// The least and greatest entry of an integer dictionary, each twice: in order for the left term of a pair and
/// alternating for the right one, so that the four rows are the four corners.
fn rangeCorners(ra: std.mem.Allocator, col: Column, right: bool) !Column {
    return switch (col) {
        inline .i32, .i64 => |c, tag| blk: {
            var lo = c.dict[0];
            var hi = lo;
            for (c.dict) |v| {
                lo = @min(lo, v);
                hi = @max(hi, v);
            }
            const values = try ra.dupe(@TypeOf(lo), if (right) &.{ lo, hi, lo, hi } else &.{ lo, lo, hi, hi });
            break :blk @unionInit(Column, @tagName(tag), .{ .values = values });
        },
        else => unreachable,
    };
}

/// `sum(a ± b)` as `sum(a) ± sum(b)`. A row's `a ± b` lies within what the corners of the two dictionaries' ranges
/// give, so when the argument evaluates over those, no row can fault. False, for the row path, when one does.
fn foldColumnTerms(
    arena: std.mem.Allocator,
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    cols: [2]Column,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer_sel: *const Sel,
    charge: ?*agg.WinnerCharge,
) Error!bool {
    if (state.* != .sum_i) return false;
    const b = call.arg.?.binop;
    const refs = [2]expr_ast.ColRef{ b.left.col_ref, b.right.col_ref };
    const corners = [2]Column{ try rangeCorners(arena, cols[0], false), try rangeCorners(arena, cols[1], true) };
    const at = try arena.alloc(?usize, lookup.len);
    @memset(at, null);
    for (refs, 0..) |ref, i| at[ref.col_idx] = i;
    const four: filter_eval.Batch = .{ .cols = &corners, .num_rows = 4 };
    _ = expr_eval.evalExpr(arena, &four, at, call.arg.?) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return false,
    };
    var own = try selectWithNulls(arena, call, cols[0], batch, lookup, outer_sel);
    defer if (own) |*s| s.deinit();
    const sel: *const Sel = if (own) |*s| s else outer_sel;
    var terms = [2]Accumulator{ .{ .sum_i = null }, .{ .sum_i = null } };
    for (&terms, cols, refs) |*term, col, ref| {
        const dict = try widenDict(arena, col, ref);
        try foldCodes(arena, persist, term, call, col.codes().?, dict, sel, false, charge);
    }
    path_registry.note(.split_sum);
    const left = terms[0].sum_i orelse return true; // no row selected
    const right = terms[1].sum_i.?;
    state.sum_i = (state.sum_i orelse 0) + left + if (b.op == .sub) -right else right;
    return true;
}

/// `arg` over the entries of `col`'s dictionary: another dictionary under the same codes. Null, for the row path,
/// when an entry fails (which the rows raise only if a selected one holds it), when an entry gives NULL, or when the
/// column has NULLs and a NULL row would give a value.
fn entryValues(ra: std.mem.Allocator, col: Column, arg: expr_ast.Expr, lookup_len: usize) Error!?Column {
    const n = col.dictLen();
    const has_nulls = columnHasNulls(col);
    const cols = [_]Column{if (has_nulls) try col.dictColumnWithNull(ra) else col.dictColumn()};
    const entries: filter_eval.Batch = .{ .cols = &cols, .num_rows = n + @intFromBool(has_nulls) };
    const lookup = try filter_eval.singleLookup(ra, lookup_len, plan_facts.soleColumn(arg).?);
    const out = expr_eval.evalExpr(ra, &entries, lookup, arg) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    // The folds read the lane of the argument's type, one value per entry.
    const lane = switch (arg.typeOf()) {
        .i64 => out == .i64,
        .f64 => out == .f64,
        .str => out == .string,
        .dec => false,
    };
    if (!lane) return null;
    switch (out) {
        inline else => |c| {
            if (c.codes != null or c.unscaled != null or c.max_rep > 0) return null;
            if (c.def_levels) |levels| {
                for (levels[0..n]) |d| if (d < c.max_def) return null;
                if (has_nulls and levels[n] == c.max_def) return null;
            } else if (has_nulls) return null;
        },
    }
    var values = try out.sliceRows(0, n);
    switch (values) {
        inline else => |*c| c.def_levels = null,
    }
    return values;
}

fn columnHasNulls(col: Column) bool {
    return switch (col) {
        inline else => |c| c.has_nulls,
    };
}

/// Count selected rows per code. Four interleaved tables break the store-to-load chain that runs of one code
/// would otherwise serialize on.
fn histogram(arena: std.mem.Allocator, codes: []const u32, n_dict: usize, sel: *const Sel) ![]u64 {
    const h = try arena.alloc(u64, n_dict * 4);
    defer arena.free(h);
    @memset(h, 0);
    const out = try arena.alloc(u64, n_dict);
    @memset(out, 0);
    const n = codes.len;
    var w: usize = 0;
    while ((w + 1) * 64 <= n) : (w += 1) {
        const word = sel.mask[w];
        const base = w * 64;
        if (word == std.math.maxInt(u64)) {
            var r: usize = base;
            while (r < base + 64) : (r += 4) {
                h[codes[r] * 4 + 0] += 1;
                h[codes[r + 1] * 4 + 1] += 1;
                h[codes[r + 2] * 4 + 2] += 1;
                h[codes[r + 3] * 4 + 3] += 1;
            }
        } else if (word != 0) {
            var bits = word;
            while (bits != 0) {
                const i: usize = @ctz(bits);
                h[codes[base + i] * 4] += 1;
                bits &= bits - 1;
            }
        }
    }
    for (w * 64..n) |r| if (sel.isActive(r)) {
        h[codes[r] * 4] += 1;
    };
    for (out, 0..) |*o, k| o.* = h[k * 4] + h[k * 4 + 1] + h[k * 4 + 2] + h[k * 4 + 3];
    return out;
}

/// The dictionary widened to the call's lane, as `PreparedAggInput.bindColRef` widens row values.
fn widenDict(arena: std.mem.Allocator, col: Column, c: expr_ast.ColRef) Error!Column {
    const d = col.dictColumn();
    return switch (c.expr_type) {
        .i64 => .{ .i64 = .{ .values = try expr_eval.widenColRefToI64(arena, d, c) } },
        .f64 => .{ .f64 = .{ .values = try expr_eval.widenToF64(arena, d) } },
        .str => d,
        .dec => switch (col) {
            inline .f64, .i32, .i64 => |f, physical_tag| switch (f.dict_unscaled orelse
                return if (physical_tag == .f64) error.DecimalUnavailable else error.TypeMismatch) {
                inline else => |vals, tag| @unionInit(Column, @tagName(tag), .{ .values = vals }),
            },
            else => error.TypeMismatch,
        },
    };
}

fn selectWithNulls(
    arena: std.mem.Allocator,
    call: AggCall,
    col: Column,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
) Error!?Sel {
    var own: ?Sel = null;
    if (call.where) |pred| {
        own = try outer.cloneAlloc(arena);
        try filter_eval.evaluate(pred, batch, &own.?, lookup, arena);
    }
    if (columnHasNulls(col)) {
        if (own == null) own = try outer.cloneAlloc(arena);
        agg.intersectPresentMask(&own.?, col);
    }
    return own;
}

/// Scalar `updateOne` for a coded argument. Returns false (nothing folded) when the call doesn't qualify.
pub fn updateOneCoded(
    arena: std.mem.Allocator,
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer_sel: *const Sel,
    charge: ?*agg.WinnerCharge,
) Error!bool {
    // The coded folds are written for the original six functions; the rest take the row fold.
    if (call.func.extended()) return false;
    if (call.func == .count) if (call.arg) |arg| if (arg == .col_ref) {
        const pos = lookup[arg.col_ref.col_idx] orelse return error.BadColumn;
        const lcol = batch.cols[pos];
        if (lcol.levelsOnly()) {
            var own = try selectWithNulls(arena, call, lcol, batch, lookup, outer_sel);
            defer if (own) |*s| s.deinit();
            const sel: *const Sel = if (own) |*s| s else outer_sel;
            state.count += sel.count();
            return true;
        }
    };
    if (call.arg) |arg| if (arg == .col_ref) {
        const pos = lookup[arg.col_ref.col_idx] orelse return error.BadColumn;
        const hcol = batch.cols[pos];
        // Planned only for unfiltered scalar calls without FILTER, so every present row is selected.
        if (hcol.hist()) |h| {
            std.debug.assert(call.where == null);
            const dict = try widenDict(arena, hcol, arg.col_ref);
            try foldHist(persist, state, call, dict, h, arg.col_ref.unsigned_64, charge);
            return true;
        }
    };
    if (columnTerms(call, batch, lookup, outer_sel.count())) |cols|
        return foldColumnTerms(arena, persist, state, call, cols, batch, lookup, outer_sel, charge);
    const computed = entrySource(call, batch, lookup, outer_sel.count());
    const col = computed orelse codedArg(call, batch, lookup) orelse return false;
    // A dictionary of many more entries than the batch has rows: the row fold reads its values (`scalar.zig`).
    if (computed == null and !countersPay(col.dictLen(), batch.num_rows)) return false;
    // The entries first: a fallback to the rows must leave nothing done.
    const dict = if (computed != null)
        try entryValues(arena, col, call.arg.?, lookup.len) orelse return false
    else
        try widenDict(arena, col, call.arg.?.col_ref);
    const unsigned_64 = computed == null and call.arg.?.col_ref.unsigned_64;
    var own = try selectWithNulls(arena, call, col, batch, lookup, outer_sel);
    defer if (own) |*s| s.deinit();
    const sel: *const Sel = if (own) |*s| s else outer_sel;
    if (computed != null) path_registry.note(.entry_args);
    try foldCodes(arena, persist, state, call, col.codes().?, dict, sel, unsigned_64, charge);
    return true;
}

/// Fold the selected rows of a column held as `codes` into its dictionary `dict`.
fn foldCodes(
    arena: std.mem.Allocator,
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    codes: []const u32,
    dict: Column,
    sel: *const Sel,
    unsigned_64: bool,
    charge: ?*agg.WinnerCharge,
) Error!void {
    const entries = switch (dict) {
        inline else => |d| d.values.len,
    };
    if (call.func == .count_distinct) return foldDistinctCoded(arena, persist, state, codes, entries, dict, sel);
    // A float sum reads its entries row by row, in the order every path sums in: a histogram's count × entry
    // rounds otherwise.
    if (floatSum(call)) {
        if (!sel.any()) return; // no values: leave a NULL sum NULL, as the row fold does
        const values = dict.f64.values;
        switch (state.*) {
            .sum_f => |*t| t.* = agg.sumBlocksCodedF64(t.* orelse agg.F64Sum.identity, codes, values, sel),
            .avg => |*a| {
                const seed = if (a.count == 0) agg.F64Sum.identity else a.floatSum();
                a.setFloatSum(agg.sumBlocksCodedF64(seed, codes, values, sel));
                a.is_int = false;
                a.count += sel.count();
            },
            else => return error.UnsupportedAggType,
        }
        return;
    }
    const hist = try histogram(arena, codes, entries, sel);
    try foldHist(persist, state, call, dict, hist, unsigned_64, charge);
}

inline fn setBit(bs: []u64, code: u32) void {
    bs[code / 64] |= @as(u64, 1) << @truncate(code % 64);
}

fn foldDistinctCoded(
    arena: std.mem.Allocator,
    persist: std.mem.Allocator,
    state: *Accumulator,
    codes: []const u32,
    n_dict: usize,
    dict: Column,
    sel: *const Sel,
) Error!void {
    const n_words = (n_dict + 63) / 64;
    const bitset = try arena.alloc(u64, n_words);
    @memset(bitset, 0);

    const n = codes.len;
    var w: usize = 0;
    while ((w + 1) * 64 <= n) : (w += 1) {
        const word = sel.mask[w];
        const base = w * 64;
        if (word == std.math.maxInt(u64)) {
            var r: usize = base;
            while (r < base + 64) : (r += 4) {
                setBit(bitset, codes[r]);
                setBit(bitset, codes[r + 1]);
                setBit(bitset, codes[r + 2]);
                setBit(bitset, codes[r + 3]);
            }
        } else if (word != 0) {
            var bits = word;
            while (bits != 0) {
                const i: usize = @ctz(bits);
                setBit(bitset, codes[base + i]);
                bits &= bits - 1;
            }
        }
    }
    for (w * 64..n) |r| if (sel.isActive(r)) {
        setBit(bitset, codes[r]);
    };

    for (0..n_dict) |k| {
        if ((bitset[k / 64] & (@as(u64, 1) << @truncate(k % 64))) != 0) {
            try state.distinct.insertColRow(persist, dict, k);
        }
    }
}

/// Fold one histogram over a (widened) dictionary into `state`, matching the row folds' semantics.
fn foldHist(
    persist: std.mem.Allocator,
    state: *Accumulator,
    call: AggCall,
    dict: Column,
    hist: []const u64,
    unsigned_64: bool,
    charge: ?*agg.WinnerCharge,
) Error!void {
    var total: u64 = 0;
    for (hist) |h| total += h;
    switch (call.func) {
        .count => {
            state.count += total;
            return;
        },
        .count_distinct => {
            for (hist, 0..) |h, k| {
                if (h > 0) try state.distinct.insertColRow(persist, dict, k);
            }
            return;
        },
        else => {},
    }
    if (total == 0) return;
    switch (state.*) {
        .sum_i => |*s| {
            var acc: i128 = 0;
            for (hist, dict.i64.values) |h, v| {
                if (h == 0) continue;
                const x: i128 = if (unsigned_64) @as(u64, @bitCast(v)) else v;
                acc += x * @as(i128, h);
            }
            s.* = (s.* orelse 0) + acc + @as(i128, call.offset) * total;
        },
        .sum_f => |*s| {
            var acc = agg.F64Sum.identity;
            for (hist, dict.f64.values) |h, v| {
                if (h == 0) continue;
                acc.add(@as(f64, @floatFromInt(h)) * v);
            }
            if (s.*) |*cur| cur.merge(acc) else s.* = acc;
        },
        .min_i, .max_i => |*m| {
            const is_min = state.* == .min_i;
            for (hist, dict.i64.values) |h, v| {
                if (h == 0) continue;
                const x: i128 = if (unsigned_64) @as(u64, @bitCast(v)) else v;
                if (is_min) agg.foldExtremeI(true, m, x) else agg.foldExtremeI(false, m, x);
            }
        },
        .min_f, .max_f => |*m| {
            // `agg.minTotal`/`maxTotal` order, which no fold order changes: each present entry once is enough.
            const is_min = state.* == .min_f;
            for (hist, dict.f64.values) |h, v| {
                if (h == 0) continue;
                if (is_min) agg.foldExtremeF(true, m, v) else agg.foldExtremeF(false, m, v);
            }
        },
        .min_bytes, .max_bytes, .min_arena, .max_arena => {
            const is_min = state.* == .min_bytes or state.* == .min_arena;
            var best: ?[]const u8 = null;
            for (hist, dict.string.values) |h, v| {
                if (h == 0) continue;
                if (best) |b| {
                    const ord = std.mem.order(u8, v, b);
                    if ((is_min and ord == .lt) or (!is_min and ord == .gt)) best = v;
                } else best = v;
            }
            const cand = best.?;
            switch (state.*) {
                .min_arena, .max_arena => |*value| try value.consider(cand, is_min),
                .min_bytes, .max_bytes => |*m| {
                    if (m.*) |cur| {
                        const ord = std.mem.order(u8, cand, cur);
                        if (!((is_min and ord == .lt) or (!is_min and ord == .gt))) return;
                    }
                    try @import("aggregate/accumulator.zig").persistWinnerWithCharge(persist, m, cand, charge);
                },
                else => unreachable,
            }
        },
        .avg => |*a| {
            switch (dict) {
                .f64 => |d| {
                    var sum = agg.F64Sum.identity;
                    for (hist, d.values) |h, v| {
                        if (h == 0) continue;
                        sum.add(@as(f64, @floatFromInt(h)) * v);
                    }
                    a.addFloatSum(sum, total);
                },
                .i64 => |d| {
                    // Built per call; dictionaries are small.
                    var sum: i128 = 0;
                    for (hist, d.values) |h, v| {
                        if (h == 0) continue;
                        const x: i128 = if (unsigned_64) @as(u64, @bitCast(v)) else v;
                        sum += @as(i128, h) * x;
                    }
                    a.addIntSum(sum, total);
                },
                else => return error.UnsupportedAggType,
            }
        },
        // Exact DECIMAL over a dictionary (`widenDict` gives its unscaled entries): count × entry, summed wide.
        .sum_d, .avg_d => |*d| {
            var acc: i192 = 0;
            switch (dict) {
                inline .i32, .i64, .i128 => |dc| for (hist, dc.values) |h, v| {
                    if (h == 0) continue;
                    acc += @as(i192, v) * h;
                },
                else => return error.UnsupportedAggType,
            }
            d.add(acc, total);
        },
        .min_d, .max_d => |*m| {
            const is_min = state.* == .min_d;
            switch (dict) {
                inline .i32, .i64, .i128 => |dc| for (hist, dc.values) |h, v| {
                    if (h == 0) continue;
                    if (is_min) agg.foldExtremeI(true, m, v) else agg.foldExtremeI(false, m, v);
                },
                else => return error.UnsupportedAggType,
            }
        },
        .count => unreachable,
        .distinct => unreachable,
        // Welford's mean and deviations depend on the row order a count-times-entry fold does not have.
        .moments, .blob => return error.UnsupportedAggType,
    }
}

// ------------------------------------------------------------------ grouped

/// Composite spaces up to this group by code at no charge: their scratch is small beside a row group's decode.
const MAX_COMPOSITE: usize = 1 << 16;
/// Larger spaces up to this group by code only where it pays and fits: the space is at most twice the row group's
/// rows (its arrays are walked whole per row group), and the scratch they take is reserved from the decode budget
/// before any group is touched. Otherwise, and above it, the row path.
pub const MAX_CHARGED_COMPOSITE: usize = 1 << 20;

/// What grouping by code over `space` composites holds on the row group's arena, kept on the high side: the
/// composite-to-group map, first rows and their order, then per call a count, partial and seen-count array (a
/// histogram call its (composite, code) table instead).
fn chargedScratch(space: usize, calls: []const AggCall) usize {
    var bytes = space *| 12;
    for (calls) |_| bytes +|= @max(space *| 32, MAX_HIST *| 8);
    return bytes;
}
/// Per-call (composite × code) histograms above this fall back to the per-row typed fold.
pub const MAX_HIST: usize = 1 << 20;

/// Whether a fold that makes and walks `cells` counters for a batch of `rows` rows beats one that reads each row:
/// at most two cells a row, the bound a large composite space is held to (`MAX_CHARGED_COMPOSITE`). A batch may be
/// a few thousand rows of a row group whose dictionary holds as many entries, and its counters are zeroed and
/// walked for every one.
pub fn countersPay(cells: usize, rows: usize) bool {
    return cells <= rows *| 2;
}

/// Distinct values past which a plain string key is left as it is.
pub const max_coded_plain = 256;
/// Distinct values up to which a row's value is matched by comparing it with each, before any hashing.
const few_plain = 16;

/// Conservative fixed storage for recoding plain string keys: hash slots, dictionary growth and alignment.
/// Row codes are separate. The cache admission caller also counts key dictionaries and composite scratch.
pub fn plainKeyScratchBytes(entries: usize) ?usize {
    if (entries > max_coded_plain) return null;
    return max_coded_plain * (8 * @sizeOf([]const u8));
}

/// Give each plain (not dictionary-coded) string GROUP BY key of the batch a dictionary built here, when the batch
/// holds at most `max_coded_plain` distinct values of it, so `groupedCoded` groups it by code: each distinct key
/// combination is then resolved once per batch instead of serialized and looked up for every row. Values stay as they
/// are for everything else that reads the column.
pub fn codePlainKeys(ra: std.mem.Allocator, keys: []const expr_ast.Expr, cols: []Column, lookup: []const ?usize) !void {
    for (keys) |k| {
        if (k != .col_ref) continue;
        const pos = lookup[k.col_ref.col_idx] orelse continue;
        const col = &cols[pos];
        switch (col.*) {
            .i64 => |*ic| try codeIntRange(i64, ra, ic),
            .i32 => |*ic| try codeIntRange(i32, ra, ic),
            else => {},
        }
        if (col.* != .string) continue;
        const sc = &col.string;
        if (sc.codes != null or sc.max_rep > 0 or sc.values.len == 0) continue;
        var seen: KeyHashMapUnmanaged(u32) = .empty;
        try seen.ensureTotalCapacity(ra, max_coded_plain);
        var dict: std.ArrayList([]const u8) = .empty;
        const codes = try ra.alloc(u32, sc.values.len);
        const coded = for (sc.values, codes, 0..) |v, *c, r| {
            // A null row's slot holds no value; code 0 there, as decoded columns do (the levels mark it).
            if (sc.def_levels) |dl| if (dl[r] < sc.max_def) {
                c.* = 0;
                continue;
            };
            // A few distinct values are found faster by comparing them all than by hashing the row's.
            if (dict.items.len <= few_plain) {
                if (for (dict.items, 0..) |d, i| {
                    if (keyEql(d, v)) break i;
                } else null) |i| {
                    c.* = @intCast(i);
                    continue;
                }
            }
            const gop = seen.getOrPutAssumeCapacity(v);
            if (!gop.found_existing) {
                if (dict.items.len == max_coded_plain) break false;
                gop.value_ptr.* = @intCast(dict.items.len);
                try dict.append(ra, v);
            }
            c.* = gop.value_ptr.*;
        } else true;
        if (!coded or dict.items.len == 0) continue;
        sc.codes = codes;
        sc.dict = dict.items;
    }
}

/// Widest value range an integer key is coded over.
pub const max_int_range = 4096;

/// Code a plain integer key by its offset from the batch's least value, when the batch's values span fewer than
/// `max_int_range`: the dictionary is every value of that range, and coding a row is a subtraction, not a lookup.
fn codeIntRange(comptime T: type, ra: std.mem.Allocator, ic: *filter_eval.ColumnT(T)) !void {
    if (ic.codes != null or ic.max_rep > 0 or ic.values.len == 0) return;
    const present = struct {
        fn at(c: *const filter_eval.ColumnT(T), r: usize) bool {
            const dl = c.def_levels orelse return true;
            return dl[r] >= c.max_def;
        }
    }.at;
    var lo: T = std.math.maxInt(T);
    var hi: T = std.math.minInt(T);
    for (ic.values, 0..) |v, r| if (present(ic, r)) {
        lo = @min(lo, v);
        hi = @max(hi, v);
    };
    if (lo > hi) return; // every row null
    const span = @as(i128, hi) - lo;
    if (span >= max_int_range) return;
    const dict = try ra.alloc(T, @intCast(span + 1));
    for (dict, 0..) |*d, i| d.* = @intCast(@as(i128, lo) + @as(i128, @intCast(i)));
    const codes = try ra.alloc(u32, ic.values.len);
    for (ic.values, codes, 0..) |v, *c, r| c.* = if (present(ic, r)) @intCast(@as(i128, v) - lo) else 0;
    ic.codes = codes;
    ic.dict = dict;
}

/// The column of a lone bare GROUP BY key that only counts read (`count(*)`, or `count` of the key itself), which can
/// then decode straight into a histogram of its codes with each code's first row (`groupedHist`); null otherwise.
pub fn histGroupKey(calls: []const AggCall, keys: []const expr_ast.Expr) ?usize {
    if (keys.len != 1 or keys[0] != .col_ref) return null;
    const key = keys[0].col_ref.col_idx;
    for (calls) |call| {
        if (call.func != .count or call.where != null) return null;
        if (call.arg) |arg| if (arg != .col_ref or arg.col_ref.col_idx != key) return null;
    }
    return key;
}

/// Grouped scan with every GROUP BY key a bare coded column. Fills `group_id_arr` for selected rows and folds every
/// call. Returns false, having done nothing, when the keys don't qualify.
pub fn groupedCoded(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    calls: []const AggCall,
    keys: []const expr_ast.Expr,
    table: *agg.GroupTable,
    /// `agg.firstPosition` of row 0.
    pos_base: u64,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const Sel,
    /// Charged for a composite space past `MAX_COMPOSITE`; null keeps grouping by code to the free spaces.
    budget: ?*DecodeBudget,
    /// The region `ra` allocates from, whose ledger must take that scratch too.
    region: ?*huge_pages.Region,
) !bool {
    return groupedCodedWithContext(ra, gpa, calls, keys, table, pos_base, batch, lookup, sel, budget, region, .{});
}

/// A key expression evaluated over its source column's dictionary, by code. Other expressions keep the row path.
pub fn codedKeyRef(key: expr_ast.Expr) ?expr_ast.ColRef {
    if (key == .col_ref) return key.col_ref;
    if (key != .call or key.call.func != .regexp_replace) return plan_facts.singleColRef(key);
    const arg = key.call.args[0].*;
    return if (arg == .col_ref and arg.col_ref.expr_type == .str) arg.col_ref else null;
}

/// The column of a key evaluated once per dictionary entry, with colliding entries renumbered to share a group code:
/// any expression over one column, CASE included. Bare columns and regexp_replace's rewrite have their own paths.
pub fn entryKeyColumn(key: expr_ast.Expr) ?usize {
    if (key == .col_ref or (key == .call and key.call.func == .regexp_replace)) return null;
    return plan_facts.soleColumn(key);
}

/// A single dictionary supplies all keys and values. Weighted folds are exact for counts, byte lengths and
/// string extrema; arbitrary floating sums and faulting expressions retain their established row order.
pub fn rewriteSource(calls: []const AggCall, keys: []const expr_ast.Expr) ?expr_ast.ColRef {
    if (keys.len != 1 or keys[0] != .call or keys[0].call.func != .regexp_replace) return null;
    const source = codedKeyRef(keys[0]) orelse return null;
    for (calls) |call| {
        if (call.where != null or call.offset != 0 or call.func == .count_distinct) return null;
        const arg = call.arg orelse {
            if (call.func != .count) return null;
            continue;
        };
        if (arg == .col_ref and arg.col_ref.col_idx == source.col_idx and arg.col_ref.expr_type == .str) {
            if (call.func != .count and call.func != .min and call.func != .max) return null;
        } else if (arg == .call and arg.call.func == .strlen) {
            const input = arg.call.args[0].*;
            if (input != .col_ref or input.col_ref.col_idx != source.col_idx or input.col_ref.expr_type != .str)
                return null;
        } else return null;
    }
    return source;
}

fn foldRewriteDictionary(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    table: *agg.GroupTable,
    calls: []const AggCall,
    keys: []const expr_ast.Expr,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const Sel,
    ctx: agg.FoldContext,
) !bool {
    const source = rewriteSource(calls, keys) orelse return false;
    const col = batch.cols[lookup[source.col_idx] orelse return false];
    if (col != .string or col.string.codes == null or space != col.string.dict.len + 1) return false;
    const counts = try compositeCounts(ra, comp, space, sel);
    for (counts, 0..) |n, code| {
        if (n == 0) continue;
        const present = code < col.string.dict.len;
        const hist = [_]u64{n};
        const strings = [_][]const u8{if (present) col.string.dict[code] else ""};
        const lengths = [_]i64{@intCast(strings[0].len)};
        for (calls, 0..) |call, ai| {
            if (!present and call.arg != null) continue;
            var local: Accumulator = undefined;
            const state = statePtr(table, table.accumulators.items, gid_of[code], ai, calls.len, &local);
            const values: Column = if (call.arg != null and call.arg.? == .call)
                .{ .i64 = .{ .values = &lengths } }
            else
                .{ .string = .{ .values = &strings } };
            try foldHist(gpa, state, call, values, &hist, false, ctx.winner_charge);
            if (table.compact.stride != 0) table.writeAcc(gid_of[code], ai, calls.len, state.*);
        }
    }
    return true;
}

/// Grouped by codes (`groupedCoded`), noting the path it took (`path_registry`) when it did.
pub fn groupedCodedWithContext(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    calls: []const AggCall,
    keys: []const expr_ast.Expr,
    table: *agg.GroupTable,
    pos_base: u64,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const Sel,
    budget: ?*DecodeBudget,
    region: ?*huge_pages.Region,
    ctx: agg.FoldContext,
) !bool {
    if (!try groupedCodedFold(ra, gpa, calls, keys, table, pos_base, batch, lookup, sel, budget, region, ctx)) return false;
    path_registry.note(.coded_group_by);
    for (keys) |k| if (entryKeyColumn(k) != null) path_registry.note(.entry_keys);
    return true;
}

fn groupedCodedFold(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    calls: []const AggCall,
    keys: []const expr_ast.Expr,
    table: *agg.GroupTable,
    /// `agg.firstPosition` of row 0.
    pos_base: u64,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const Sel,
    /// Charged for a composite space past `MAX_COMPOSITE`; null keeps grouping by code to the free spaces.
    budget: ?*DecodeBudget,
    /// The region `ra` allocates from, whose ledger must take that scratch too.
    region: ?*huge_pages.Region,
    ctx: agg.FoldContext,
) !bool {
    if (table.discovery != null) return false;
    const num_rows = batch.num_rows;
    if (ctx.ordinals == null and keys.len == 1 and keys[0] == .col_ref) if (lookup[keys[0].col_ref.col_idx]) |pos| {
        if (batch.cols[pos].hist() != null) {
            try groupedHist(ra, calls, keys[0].col_ref, batch.cols[pos], table, pos_base, lookup.len);
            return true;
        }
    };
    const key_cols = try ra.alloc(Column, keys.len);
    // Each key's dictionary plus a trailing null entry as group-key values, for an entry key already evaluated.
    const entry_kd = try ra.alloc(?Column, keys.len);
    const strides = try ra.alloc(usize, keys.len);
    var space: usize = 1;
    for (keys, 0..) |k, i| {
        const entry_column = entryKeyColumn(k);
        const source = entry_column orelse (codedKeyRef(k) orelse return false).col_idx;
        const pos = lookup[source] orelse return false;
        if (batch.cols[pos].codes() == null) return false;
        entry_kd[i] = null;
        const col = if (entry_column != null) entry: {
            const e = (try entryKeyCodes(ra, batch.cols[pos], k, source, lookup.len)) orelse return false;
            entry_kd[i] = e.keys;
            break :entry e.col;
        } else try expr_eval.evalCodedKey(ra, &batch.restrictedTo(sel), lookup, k);
        if (col.codes() == null or col.nullInfo().max_rep > 0) return false;
        key_cols[i] = col;
        strides[i] = space;
        space *= col.dictLen() + 1; // + the null slot
        if (space > MAX_CHARGED_COMPOSITE) return false;
    }
    const wide = space > MAX_COMPOSITE;
    var charged: usize = 0;
    if (wide) {
        if (space > 2 * num_rows) return false;
        const b = budget orelse return false;
        charged = chargedScratch(space, calls);
        if (!b.tryAcquire(charged)) return false;
        if (region) |r| if (!r.admit(r.end +| charged)) {
            b.release(charged);
            return false;
        };
    }
    defer if (charged > 0) budget.?.release(charged);

    // A lone key none of whose selected rows is null (an `IS NOT NULL` filter on it) groups as if it had no nulls.
    const lone_present = keys.len == 1 and if (key_cols[0].nullInfo().def_levels) |dl|
        selectsNoNull(sel, dl, key_cols[0].nullInfo().max_def)
    else
        true;
    // Composites that can occur: a key without null rows never fills its null slot.
    var reachable: usize = 1;
    for (key_cols) |col| reachable *= col.dictLen() + @intFromBool(col.nullInfo().def_levels != null and !lone_present);
    // Composite code per selected row. A lone key without (selected) nulls is its own codes, so it neither copies
    // them nor touches a fresh row-sized buffer.
    const comp: []const u32 = if (lone_present)
        key_cols[0].codes().?[0..num_rows]
    else comp: {
        const out = try ra.alloc(u32, num_rows);
        // A lone nullable key: its codes, with null rows in the null slot, written in one pass.
        if (keys.len == 1) {
            const ni = key_cols[0].nullInfo();
            const null_slot: u32 = @intCast(key_cols[0].dictLen());
            for (out, key_cols[0].codes().?, ni.def_levels.?) |*cp, code, d| cp.* = if (d < ni.max_def) null_slot else code;
            break :comp out;
        }
        @memset(out, 0);
        for (key_cols, strides) |col, stride| {
            const codes = col.codes().?;
            const ni = col.nullInfo();
            const null_slot: u32 = @intCast(col.dictLen());
            const st: u32 = @intCast(stride);
            if (ni.def_levels) |dl| {
                for (out, codes, dl) |*cp, code, d| cp.* += (if (d < ni.max_def) null_slot else code) * st;
            } else {
                for (out, codes) |*cp, code| cp.* += code * st;
            }
        }
        break :comp out;
    };

    // Resolve each composite that occurs among selected rows, once.
    const gid_of = try ra.alloc(u32, space);
    @memset(gid_of, unresolved);
    // Each key's dictionary plus a trailing null entry, widened exactly as the row path widens key values.
    const kd_cols = try ra.alloc(Column, keys.len);
    for (keys, key_cols, entry_kd, kd_cols) |k, col, known, *kd| {
        kd.* = known orelse try keyDictColumn(ra, col, codedKeyRef(k).?, lookup.len);
    }
    var scratch: std.ArrayList(u8) = .empty;
    const rows = try ra.alloc(usize, keys.len);
    // One pass finds each composite's first selected row; only composites that occur get resolved, each at that
    // row, so a new group's position is where it first appears. Resolved in code order: a group keeps the least
    // position it is asked for and the answer orders by that, so the order groups are made in decides nothing.
    const first_row = if (ctx.ordinals) |ords|
        try compositeFirstOrdinals(ra, comp, space, sel, ords)
    else
        try compositeFirstRows(ra, comp, space, reachable, sel);
    for (first_row, 0..) |fr, cp| {
        if (fr == no_row) continue;
        var rem: usize = cp;
        var i: usize = keys.len;
        while (i > 0) {
            i -= 1;
            rows[i] = rem / strides[i];
            rem %= strides[i];
        }
        try serializeKeyAt(&scratch, ra, kd_cols, rows);
        gid_of[cp] = try table.getOrInsert(scratch.items, calls, pos_base + first_row[cp]);
    }

    // A sketched table's rows outside its admitted cells take no group (`agg.sinkSketchRows`).
    var sunk: Sel = undefined;
    const fold_sel = if (table.sketch != null) blk: {
        sunk = try sel.cloneAlloc(ra);
        const ids = try ra.alloc(u32, num_rows);
        for (ids, comp) |*id, cp| id.* = gid_of[cp];
        try agg.sinkSketchRows(table, ids, &sunk);
        if (table.countOnly()) return true;
        // A sunk composite holds a cell's id (`CountSketch.sinkId`), not a group's, and every one of its rows has
        // left `sunk`: it resolves to no group, so no fold seeds from or writes to the state past the table's end.
        const groups = table.groupCount();
        for (gid_of) |*g| if (g.* >= groups) {
            g.* = unresolved;
        };
        break :blk &sunk;
    } else sel;
    if (try foldRewriteDictionary(ra, gpa, table, calls, keys, gid_of, comp, space, batch, lookup, fold_sel, ctx))
        return true;
    if (try foldExactBatch(ra, gpa, table, gid_of, comp, space, calls, batch, lookup, fold_sel)) return true;
    if (try foldFloatBatches(ra, gpa, table, gid_of, comp, space, calls, batch, lookup, fold_sel, ctx)) return true;
    const agg_len = calls.len;
    const fused = try ra.alloc(bool, calls.len);
    @memset(fused, false);
    try fuseBareFloats(ra, table, gid_of, comp, space, calls, batch, lookup, fold_sel, fused);
    for (calls, 0..) |call, ai| {
        if (fused[ai]) continue;
        const accs = table.accumulators.items;
        // Inlining the large reduction kernel into the scan increases register pressure on dense controls.
        try @call(.never_inline, foldGroupedCallWithContext, .{
            ra, gpa, accs, gid_of, comp, space, ai, agg_len, call, batch, lookup, fold_sel, table, ctx,
        });
    }
    return true;
}

/// Whether every row `sel` keeps is present in `def_levels`. Reads the levels of the 64-row words that keep a row.
fn selectsNoNull(sel: *const Sel, def_levels: []const u32, max_def: u32) bool {
    for (sel.mask, 0..) |word, w| {
        const base = w * 64;
        if (base >= def_levels.len) break;
        if (word == 0) continue;
        var nulls: u64 = 0;
        for (def_levels[base..@min(base + 64, def_levels.len)], 0..) |d, i|
            nulls |= @as(u64, @intFromBool(d < max_def)) << @intCast(i);
        if (word & nulls != 0) return false;
    }
    return true;
}

/// A filter that reads only the lone GROUP BY key keeps or drops whole groups, so over the key's histogram
/// (`histGroupKey`) it is evaluated once per dictionary entry: the entries it drops lose their counts. Returns the rows
/// it keeps (a key's histogram has no null row). The fold reads the histogram alone, never the row selection.
pub fn filterHist(ra: std.mem.Allocator, f: filter_ast.Filter, col: *Column, key: usize, lookup_len: usize) !usize {
    const hist = col.hist().?;
    var cols = [_]Column{col.dictColumn()};
    const lookup = try filter_eval.singleLookup(ra, lookup_len, key);
    var sel = try Sel.init(ra, hist.len);
    for (hist, 0..) |count, code| if (count == 0) sel.set(code, false);
    try filter_eval.evaluate(f, &.{ .cols = &cols, .num_rows = hist.len }, &sel, lookup, ra);
    const kept = try ra.alloc(u64, hist.len);
    var rows: u64 = 0;
    for (kept, hist, 0..) |*k, count, code| {
        k.* = if (sel.isActive(code)) count else 0;
        rows += k.*;
    }
    switch (col.*) {
        inline else => |*c| c.hist = kept,
    }
    // The kept counts are a subset of the batch's rows, which are addressable, so the total fits a `usize`.
    return @intCast(rows);
}

/// `groupedCoded` for a key decoded as a histogram with first rows (`histGroupKey`): each code a row holds becomes its
/// group, in code order at its first row, as the per-row composites resolve, and takes its count in one add.
fn groupedHist(
    ra: std.mem.Allocator,
    calls: []const AggCall,
    key: expr_ast.ColRef,
    col: Column,
    table: *agg.GroupTable,
    pos_base: u64,
    lookup_len: usize,
) !void {
    std.debug.assert(histGroupKey(calls, &.{.{ .col_ref = key }}) != null);
    const hist = col.hist().?;
    // A key's histogram always carries first rows, and is declined for a chunk with a null row.
    const first = col.histFirst() orelse return error.UnsupportedAggType;
    if (first.len != hist.len or col.dictLen() != hist.len) return error.UnsupportedAggType;
    const kd = [_]Column{try keyDictColumn(ra, col, key, lookup_len)};
    var scratch: std.ArrayList(u8) = .empty;
    for (hist, first, 0..) |n, fr, code| {
        if (n == 0) continue;
        if (fr == std.math.maxInt(u32)) return error.UnsupportedAggType;
        try serializeKeyAt(&scratch, ra, &kd, &.{code});
        const g = try table.getOrInsert(scratch.items, calls, pos_base + fr);
        if (table.compact.stride != 0) {
            for (calls, 0..) |_, i| table.compact.addCount(g, i, n);
        } else {
            for (table.accumulators.items[g * calls.len ..][0..calls.len]) |*acc| acc.count += n;
        }
    }
}

/// The dictionary of a key column as a group-key column: entries 0..n-1, then a null at n.
pub fn keyDictColumn(ra: std.mem.Allocator, col: Column, c: expr_ast.ColRef, lookup_len: usize) !Column {
    return dictKeyExpr(ra, col, .{ .col_ref = c }, c.col_idx, lookup_len);
}

/// An entry key's column with its codes renumbered so entries of one key value share a code, which keeps one code
/// per group and so the float folds' row order, and the key values of the renumbered dictionary plus its trailing
/// null entry. Null, for the row path, when some entry's key fails (an instant past the timestamp range), which the
/// row path raises only if a selected row holds it, or is NULL (`TRY_CAST`), which would give the NULL group a code
/// beside the null slot.
fn entryKeyCodes(
    ra: std.mem.Allocator,
    col: Column,
    key: expr_ast.Expr,
    ci: usize,
    lookup_len: usize,
) !?struct { col: Column, keys: Column } {
    const keyed = dictKeyExpr(ra, col, key, ci, lookup_len) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    const n = col.dictLen();
    const nullable_in = col.nullInfo().def_levels != null;
    switch (keyed) {
        inline else => |kv| {
            if (kv.codes != null or kv.unscaled != null or kv.max_rep > 0) return null;
            if (kv.def_levels) |dl| {
                for (dl[0..n]) |d| if (d < kv.max_def) return null;
                if (nullable_in and dl[n] == kv.max_def) return null;
            } else if (nullable_in) return null;
        },
    }
    const remap = try ra.alloc(u32, n + 1);
    const firsts = try ra.alloc(u32, n + 1);
    var unique: u32 = 0;
    var seen: KeyHashMapUnmanaged(u32) = .empty;
    var one: std.ArrayList(u8) = .empty;
    for (0..n) |e| {
        one.clearRetainingCapacity();
        try agg.serializeRowKey(&one, ra, &.{keyed}, e);
        const got = try seen.getOrPut(ra, one.items);
        if (!got.found_existing) {
            got.key_ptr.* = try ra.dupe(u8, one.items);
            got.value_ptr.* = unique;
            firsts[unique] = @intCast(e);
            unique += 1;
        }
        remap[e] = got.value_ptr.*;
    }
    if (unique == n) return .{ .col = col, .keys = keyed };
    remap[n] = unique;
    firsts[unique] = @intCast(n);
    const reps = firsts[0 .. unique + 1];
    return .{
        .keys = switch (keyed) {
            inline else => |kv, ktag| blk: {
                var keys = kv;
                const values = try ra.alloc(@TypeOf(kv.values[0]), reps.len);
                for (values, reps) |*v, e| v.* = kv.values[e];
                keys.values = values;
                if (kv.def_levels) |dl| {
                    const levels = try ra.alloc(u32, reps.len);
                    for (levels, reps) |*l, e| l.* = dl[e];
                    keys.def_levels = levels;
                }
                break :blk @unionInit(Column, @tagName(ktag), keys);
            },
        },
        .col = switch (col) {
            inline else => |cc, tag| blk: {
                var out = cc;
                const codes = cc.codes.?;
                const renumbered = try ra.alloc(u32, codes.len);
                // A null row's code is a placeholder the dictionary need not cover.
                for (renumbered, codes) |*o, code| o.* = remap[@min(code, n)];
                out.codes = renumbered;
                const dict = try ra.alloc(@TypeOf(cc.dict[0]), unique);
                for (dict, reps[0..unique]) |*d, e| d.* = cc.dict[e];
                out.dict = dict;
                if (cc.dict_unscaled) |du| out.dict_unscaled = switch (du) {
                    inline else => |entries, dtag| ext: {
                        const u = try ra.alloc(@TypeOf(entries[0]), unique);
                        for (u, reps[0..unique]) |*d, e| d.* = entries[e];
                        break :ext @unionInit(filter_eval.Exact, @tagName(dtag), u);
                    },
                };
                break :blk @unionInit(Column, @tagName(tag), out);
            },
        },
    };
}

/// `e`, a key over column `ci` alone, evaluated once per entry of `col`'s dictionary plus a trailing null entry.
pub fn dictKeyExpr(ra: std.mem.Allocator, col: Column, e: expr_ast.Expr, ci: usize, lookup_len: usize) !Column {
    const cols = [_]Column{try col.dictColumnWithNull(ra)};
    const fake: filter_eval.Batch = .{ .cols = &cols, .num_rows = col.dictLen() + 1 };
    return expr_eval.evalGroupKeyExpr(ra, &fake, try filter_eval.singleLookup(ra, lookup_len, ci), e);
}

/// `agg.serializeRowKey` with each key column at its own row.
pub fn serializeKeyAt(
    list: *std.ArrayList(u8),
    allocator: std.mem.Allocator,
    cols: []const Column,
    rows: []const usize,
) !void {
    list.clearRetainingCapacity();
    var one: std.ArrayList(u8) = .empty;
    defer one.deinit(allocator);
    for (cols, rows) |col, row| {
        try agg.serializeRowKey(&one, allocator, &.{col}, row);
        try list.appendSlice(allocator, one.items);
    }
}

pub const unresolved = std.math.maxInt(u32);

/// Dense numeric lanes borrow only the accumulator array; these folds neither insert keys nor own that storage.
pub fn foldDenseCalls(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    calls: []const AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
) !void {
    return foldDenseCallsWithContext(ra, gpa, accs, gid_of, comp, calls, batch, lookup, outer, .{});
}

pub fn foldDenseCallsWithContext(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    calls: []const AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    ctx: agg.FoldContext,
) !void {
    var view = agg.GroupTable.init(gpa, 0);
    view.accumulators.items = accs;
    view.accumulators.capacity = accs.len;
    const space = gid_of.len;
    if (try foldExactBatch(ra, gpa, &view, gid_of, comp, space, calls, batch, lookup, outer)) return;
    if (try foldFloatBatches(ra, gpa, &view, gid_of, comp, space, calls, batch, lookup, outer, ctx)) return;
    for (calls, 0..) |call, ai| {
        try @call(.never_inline, foldGroupedCallWithContext, .{
            ra, gpa, accs, gid_of, comp, space, ai, calls.len, call, batch, lookup, outer, null, ctx,
        });
    }
}

/// Whether a float sum's partials can start from their groups' sums: every composite that occurs is its own group.
/// Two composites of one group (a float key's 0.0 and -0.0 entries) would each start from
/// the same sum and the second write back would drop the first's rows.
pub fn seedable(ra: std.mem.Allocator, gid_of: []const u32) !bool {
    // One pass for the count and the largest id, a second through a bit per id: this runs once per batch, and a sort
    // of a few thousand ids per row group was 5% of a two-key star query. No cap on the count: refusing sends every
    // row through the per-row fold, which costs far more than this check (a 10K-entry key dictionary per row group).
    var n: usize = 0;
    var top: u32 = 0;
    for (gid_of) |g| if (g != unresolved) {
        n += 1;
        top = @max(top, g);
    };
    if (n < 2) return true;
    // Ids far past the count (a large table's late groups): a sort of the few ids beats a bitset of all of them.
    if (top >= 64 * @max(n, 4096)) {
        const gids = try ra.alloc(u32, n);
        defer ra.free(gids);
        var i: usize = 0;
        for (gid_of) |g| if (g != unresolved) {
            gids[i] = g;
            i += 1;
        };
        std.mem.sortUnstable(u32, gids, {}, std.sort.asc(u32));
        for (gids[1..], gids[0 .. gids.len - 1]) |a, b| if (a == b) return false;
        return true;
    }
    var seen = try std.DynamicBitSetUnmanaged.initEmpty(ra, @as(usize, top) + 1);
    defer seen.deinit(ra);
    for (gid_of) |g| if (g != unresolved) {
        if (seen.isSet(g)) return false;
        seen.set(g);
    };
    return true;
}

/// Exact roots fold call-major, over the whole batch or, for SUM and AVG alone, in cache-sized windows of it
/// (`foldExactWindows`). Per-root SUM/count deltas can feed SUM and AVG without copying accumulated state: a group may
/// already contain contributions from earlier row groups or statistics shortcuts.
pub fn foldExactBatch(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    table: *agg.GroupTable,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    calls: []const AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
) !bool {
    var computed = false;
    for (calls) |call| {
        if (call.where != null or call.offset != 0 or call.func == .count_distinct) return false;
        if (call.arg) |arg| {
            if (arg.typeOf() != .dec) return false;
            computed = computed or arg == .binop;
        } else if (call.func != .count) return false;
    }
    if (!computed) return false;
    var plan: expr_eval.ExactPlan = .{};
    const roots = try ra.alloc(?usize, calls.len);
    for (calls, roots) |*call, *root| {
        root.* = if (call.arg) |*arg| (try plan.add(ra, batch, lookup, arg)) orelse return false else null;
    }
    const partials = try ra.alloc(?[]agg.DecSum, plan.nodes.items.len);
    @memset(partials, null);
    // Composites' selected rows, shared by the roots that sum in interleaved slots.
    var present: ?[]u64 = null;
    foldExactWindows(ra, &plan, calls, roots, partials, space, comp, batch, lookup, outer);
    const restricted = batch.restrictedTo(outer);
    for (calls, roots, 0..) |call, root, ai| {
        if (root) |r| {
            if (call.func == .sum or call.func == .avg) {
                if (partials[r] == null) {
                    const v = try plan.evaluate(ra, &restricted, lookup, r);
                    var acc = try NarrowAcc.init(ra, space, comp.len);
                    try acc.fold(comp, v, outer);
                    try acc.finish(ra, &present, comp, outer);
                    partials[r] = acc.delta;
                }
                if (table.compact.stride != 0) {
                    table.compact.addDecPartials(ai, partials[r].?, gid_of);
                    continue;
                }
                for (partials[r].?, gid_of) |delta, gid| {
                    if (delta.n == 0) continue;
                    const acc = &table.accumulators.items[gid * calls.len + ai];
                    switch (acc.*) {
                        .sum_d, .avg_d => |*d| d.add(delta.get(), delta.n),
                        else => return error.UnsupportedAggType,
                    }
                }
                continue;
            }
            const v = try plan.evaluate(ra, &restricted, lookup, r);
            try foldGroupedValue(
                ra,
                gpa,
                table.accumulators.items,
                gid_of,
                comp,
                space,
                ai,
                calls.len,
                call,
                batch,
                lookup,
                outer,
                table,
                v,
                .{},
            );
        } else {
            try foldGroupedCall(
                ra,
                gpa,
                table.accumulators.items,
                gid_of,
                comp,
                space,
                ai,
                calls.len,
                call,
                batch,
                lookup,
                outer,
                table,
            );
        }
    }
    return true;
}

/// Calls outside the shared plan keep their original selection, type and fold.
pub fn sharedRoot(
    plan: *expr_eval.FloatPlan,
    a: std.mem.Allocator,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    call: *const AggCall,
) !?usize {
    const arg = if (call.arg) |*value| value else return null;
    if (arg.* == .col_ref or call.where != null or call.arg2 != null or
        call.func == .count_distinct or call.func.extended() or call.result == .bytes) return null;
    return plan.add(a, batch, lookup, arg);
}

/// Expressions share their DAG only under the same selection. Fold each group in its original row order, carrying
/// its sum between batches; the canonical group fold is sequential, unlike the scalar fold's 64-row reductions.
pub fn foldFloatBatches(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    table: *agg.GroupTable,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    calls: []const AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    ctx: agg.FoldContext,
) !bool {
    if (batch.num_rows == 0) return false;
    var has_expression = false;
    for (calls) |call| if (call.arg) |arg| {
        has_expression = has_expression or arg != .col_ref;
    };
    if (!has_expression) return false;
    // Keep admission and DAG storage independent of the row group's long-lived decode allocations.
    var planning = std.heap.ArenaAllocator.init(ra);
    defer planning.deinit();
    const pa = planning.allocator();
    var plan: expr_eval.FloatPlan = .{};
    const roots = try pa.alloc(?usize, calls.len);
    @memset(roots, null);
    var computed = false;
    var has_f64 = false;
    for (calls, roots) |*call, *root| {
        root.* = try sharedRoot(&plan, pa, batch, lookup, call);
        if (root.*) |r| {
            computed = true;
            has_f64 = has_f64 or plan.nodeLane(r) == .f64;
        }
    }
    if (!computed) return false;
    if (!has_f64 and outer.count() * 4 <= batch.num_rows) return false;
    // Admission before any accumulator write. A refusal here used to return after `fuseBareFloats` had already
    // folded the bare roots, and `groupedCoded` then folded them again. `floatBatchRows` is 0 when batching is
    // forced off or the worker's L2 share cannot hold one batch: the same answer as the ordinary path, so the
    // worker count cannot change a sum.
    const fixed = (plan.nodes.items.len + batch.cols.len) * @sizeOf(Column) + space *| 32;
    const batch_rows = expr_eval.floatBatchRows(plan.liveBytesPerRow(), fixed, batch.expr_batch_rows);
    if (batch_rows == 0) return false;
    const fused = try ra.alloc(bool, calls.len);
    @memset(fused, false);
    try fuseBareFloats(ra, table, gid_of, comp, space, calls, batch, lookup, outer, fused);
    const cols = try pa.alloc(Column, batch.cols.len);
    var scratch = @import("../row_group_arena.zig").RowGroupArena.init(ra);
    defer scratch.deinit();
    const share_rows = try seedable(ra, gid_of);
    const expr_fused = try pa.alloc(bool, calls.len);
    const expr_roots = try pa.alloc(FloatRoot, calls.len);
    const pers_node = try pa.alloc(usize, calls.len);
    const pers_ai = try pa.alloc(usize, calls.len);
    var pers: ?FloatPartialAccum = null;
    var pers_count: usize = 0;
    var pers_initialized = false;
    var best_fault: ?expr_eval.FloatPlan.PlanFault = null;
    var off: usize = 0;
    while (off < batch.num_rows) {
        scratch.nextRowGroup();
        const a = scratch.allocator();
        const n = @min(batch_rows, batch.num_rows - off);
        for (batch.cols, cols) |col, *out| out.* = try col.sliceRows(off, n);
        const sel = try outer.alignedWindow(off, n);
        const win: filter_eval.Batch = .{ .cols = cols, .num_rows = n, .sel = &sel };
        const values = switch (try plan.evaluateWindow(a, &win, lookup, best_fault)) {
            .cols => |v| v,
            .fault => |f| {
                if (best_fault == null or f.earlierThan(best_fault.?)) best_fault = f;
                off += n;
                continue;
            },
        };
        @memset(expr_fused, false);
        if (share_rows) {
            if (!pers_initialized) {
                pers_initialized = true;
                var nexpr: usize = 0;
                for (calls, roots, 0..) |call, root, ai| if (root) |r| {
                    const slice = exprFloatValues(call, values[r], table, ai) orelse continue;
                    if (slice.len != n) continue;
                    expr_roots[nexpr] = .{ .ai = ai, .values = slice, .is_avg = call.func == .avg };
                    pers_node[nexpr] = r;
                    pers_ai[nexpr] = ai;
                    nexpr += 1;
                };
                if (nexpr >= 1) {
                    pers = try FloatPartialAccum.init(
                        pa,
                        table.accumulators.items,
                        gid_of,
                        space,
                        calls.len,
                        batch.num_rows,
                        expr_roots[0..nexpr],
                    );
                    pers_count = nexpr;
                    if (comptime @import("builtin").is_test) {
                        if (nexpr >= 2) fuse_probe.passes += 1;
                    }
                }
            }
            if (pers) |*p_acc| {
                var all_ok = true;
                for (0..pers_count) |k| {
                    const ai = pers_ai[k];
                    const r = pers_node[k];
                    const slice = exprFloatValues(calls[ai], values[r], table, ai) orelse {
                        all_ok = false;
                        break;
                    };
                    if (slice.len != n) {
                        all_ok = false;
                        break;
                    }
                    expr_roots[k] = .{ .ai = ai, .values = slice, .is_avg = calls[ai].func == .avg };
                }
                if (all_ok) {
                    p_acc.foldWindow(comp[off..][0..n], &sel, expr_roots[0..pers_count]);
                    for (0..pers_count) |k| expr_fused[pers_ai[k]] = true;
                } else {
                    try p_acc.flush(table, table.accumulators.items, gid_of, calls.len);
                    pers = null;
                    pers_count = 0;
                }
            }
        }
        for (calls, roots, 0..) |call, root, ai| if (root) |r| {
            if (expr_fused[ai]) continue;
            try foldGroupedValue(
                a,
                gpa,
                table.accumulators.items,
                gid_of,
                comp[off..][0..n],
                space,
                ai,
                calls.len,
                call,
                &win,
                lookup,
                &sel,
                table,
                values[r],
                .{},
            );
        };
        off += n;
    }
    // Bare columns already have dictionary/histogram folds: leave those full-column shortcuts in place.
    for (calls, roots, 0..) |call, root, ai| {
        if (root) |r| {
            if (best_fault) |f| if (r >= f.node) return f.err;
            continue;
        }
        if (fused[ai]) continue;
        try foldGroupedCallWithContext(
            ra,
            gpa,
            table.accumulators.items,
            gid_of,
            comp,
            space,
            ai,
            calls.len,
            call,
            batch,
            lookup,
            outer,
            table,
            ctx,
        );
    }
    if (pers) |*p_acc| {
        try p_acc.flush(table, table.accumulators.items, gid_of, calls.len);
    }
    return true;
}

pub fn foldGroupedCall(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    ai: usize,
    agg_len: usize,
    call: AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    maybe_table: anytype,
) !void {
    return foldGroupedCallWithContext(ra, gpa, accs, gid_of, comp, space, ai, agg_len, call, batch, lookup, outer, maybe_table, .{});
}

pub fn foldGroupedCallWithContext(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    ai: usize,
    agg_len: usize,
    call: AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    maybe_table: anytype,
    ctx: agg.FoldContext,
) !void {
    return foldGroupedValue(
        ra,
        gpa,
        accs,
        gid_of,
        comp,
        space,
        ai,
        agg_len,
        call,
        batch,
        lookup,
        outer,
        maybe_table,
        null,
        ctx,
    );
}

/// A float SUM/AVG argument as a fold reads it: row values, or a dictionary and each row's code into it. Reading
/// through the code gives each row the value `materialize` would, without writing and rereading a row-sized copy.
const FloatRoot = struct {
    ai: usize,
    values: []const f64,
    codes: ?[]const u32 = null,
    is_avg: bool = false,

    inline fn at(self: FloatRoot, r: usize) f64 {
        return if (self.codes) |c| self.values[c[r]] else self.values[r];
    }

    fn rows(self: FloatRoot) usize {
        return if (self.codes) |c| c.len else self.values.len;
    }

    /// A DOUBLE column decoded as codes only, read through its dictionary; null for anything else.
    fn coded(ai: usize, col: Column, is_avg: bool) ?FloatRoot {
        if (col != .f64 or !col.f64.codesOnly() or col.f64.dict.len == 0) return null;
        return .{ .ai = ai, .values = col.f64.dict, .codes = col.f64.codes.?, .is_avg = is_avg };
    }
};

pub const fuse_probe = if (@import("builtin").is_test) struct {
    pub threadlocal var passes: usize = 0;
} else struct {};

/// AVX2-friendly 64-row magnitude & finiteness check: returns true iff every value in `vals` is finite
/// and satisfies `|v| < F64Sum.safe_val_bound` (`2^900`). In IEEE-754, `@abs(v) < bound` is false for NaN,
/// `+-Inf`, and any `|v| >= bound`.
inline fn block64IsSafeFinite(vals: *const [64]f64) bool {
    const V4 = @Vector(4, f64);
    const V4m = @Vector(4, u1);
    const bound: V4 = @splat(agg.F64Sum.safe_val_bound);
    var ok: V4m = @splat(1);
    inline for (0..16) |i| {
        const v: V4 = vals[i * 4 ..][0..4].*;
        ok &= @as(V4m, @bitCast(@abs(v) < bound));
    }
    return @as(u4, @bitCast(ok)) == 0b1111;
}

fn sliceIsSafeFinite(vals: []const f64) bool {
    var i: usize = 0;
    while (i + 64 <= vals.len) : (i += 64) {
        if (!block64IsSafeFinite(vals[i..][0..64])) return false;
    }
    while (i < vals.len) : (i += 1) {
        if (!(@abs(vals[i]) < agg.F64Sum.safe_val_bound)) return false;
    }
    return true;
}

/// Seed one composite partial array from `accs` without copying 16-byte `F64Sum` values through a stack
/// temporary (which triggers store-to-load forwarding stalls on x86_64). Returns true iff every seeded slot
/// satisfies `F64Sum.isSafeFinite()`.
fn seedFloatPartial(
    p: []agg.F64Sum,
    accs: []const Accumulator,
    gid_of: []const u32,
    ai: usize,
    agg_len: usize,
    is_avg: bool,
) bool {
    var safe = true;
    if (!is_avg) {
        for (p, gid_of) |*slot, g| {
            if (g != unresolved) {
                const idx = @as(usize, g) * agg_len + ai;
                if (idx < accs.len) {
                    if (accs[idx] == .sum_f) {
                        if (accs[idx].sum_f) |t| {
                            slot.sum = t.sum;
                            slot.comp = t.comp;
                            if (!t.isSafeFinite()) safe = false;
                            continue;
                        }
                    }
                }
            }
            slot.sum = -0.0;
            slot.comp = 0.0;
        }
    } else {
        for (p, gid_of) |*slot, g| {
            if (g != unresolved) {
                const idx = @as(usize, g) * agg_len + ai;
                if (idx < accs.len) {
                    if (accs[idx] == .avg and accs[idx].avg.count != 0) {
                        const t = accs[idx].avg.floatSum();
                        slot.sum = t.sum;
                        slot.comp = t.comp;
                        if (!t.isSafeFinite()) safe = false;
                        continue;
                    }
                }
            }
            slot.sum = -0.0;
            slot.comp = 0.0;
        }
    }
    return safe;
}

inline fn readSeedAt(accs: []const Accumulator, g: u32, ai: usize, agg_len: usize, is_avg: bool) agg.F64Sum {
    if (g != unresolved) {
        const idx = @as(usize, g) * agg_len + ai;
        if (idx < accs.len) {
            if (!is_avg) {
                if (accs[idx] == .sum_f) if (accs[idx].sum_f) |t| return t;
            } else {
                if (accs[idx] == .avg and accs[idx].avg.count != 0) return accs[idx].avg.floatSum();
            }
        }
    }
    return agg.F64Sum.identity;
}

inline fn f64SumBitEql(a: agg.F64Sum, b: agg.F64Sum) bool {
    return @as(u64, @bitCast(a.sum)) == @as(u64, @bitCast(b.sum)) and
        @as(u64, @bitCast(a.comp)) == @as(u64, @bitCast(b.comp));
}

fn rootsShareInputAndSeed(
    a: FloatRoot,
    b: FloatRoot,
    accs: []const Accumulator,
    gid_of: []const u32,
    agg_len: usize,
) bool {
    if (a.values.ptr != b.values.ptr or a.values.len != b.values.len) return false;
    if (a.codes == null and b.codes != null) return false;
    if (a.codes != null and b.codes == null) return false;
    if (a.codes) |ca| if (ca.ptr != b.codes.?.ptr or ca.len != b.codes.?.len) return false;
    for (gid_of) |g| {
        if (!f64SumBitEql(
            readSeedAt(accs, g, a.ai, agg_len, a.is_avg),
            readSeedAt(accs, g, b.ai, agg_len, b.is_avg),
        )) return false;
    }
    return true;
}

/// Persistent per-composite compensated float accumulator shared across `foldFloatPartials` (single row group)
/// and `foldFloatBatches` (one seed before all L2 expression windows, one flush after all windows).
/// Packs 2..4 unique plain roots into SIMD `VecF64Sum` lanes (`sum` + `comp` per lane) and uses a proven
/// overflow-free 64-row block `addFinite` fast path, staying bit-for-bit identical to per-root `F64Sum.add`.
const FloatPartialAccum = struct {
    const Storage = union(enum) {
        one: []agg.F64Sum,
        vec2: []agg.VecF64Sum(2),
        vec4: []agg.VecF64Sum(4),
        general: [][]agg.F64Sum,
    };

    const RootMeta = struct {
        ai: usize,
        is_avg: bool,
        uniq_idx: usize,
    };

    space: usize,
    any_avg: bool,
    safe_finite: bool,
    uniq_count: usize,
    uniq_first_root: []usize,
    meta: []RootMeta,
    storage: Storage,
    touched: []u8,
    seen: []u32,

    fn init(
        ra: std.mem.Allocator,
        accs: []const Accumulator,
        gid_of: []const u32,
        space: usize,
        agg_len: usize,
        total_rows: usize,
        roots: []const FloatRoot,
    ) !FloatPartialAccum {
        var any_avg = false;
        var all_plain = true;
        for (roots) |root| {
            if (root.is_avg) any_avg = true;
            if (root.codes != null) all_plain = false;
        }
        const meta = try ra.alloc(RootMeta, roots.len);
        const uniq_first = try ra.alloc(usize, roots.len);
        var uniq_count: usize = 0;
        for (roots, 0..) |root, i| {
            var found: ?usize = null;
            if (roots.len >= 2 and space <= 65536) {
                for (0..uniq_count) |u| {
                    if (rootsShareInputAndSeed(roots[uniq_first[u]], root, accs, gid_of, agg_len)) {
                        found = u;
                        break;
                    }
                }
            }
            const u_idx = found orelse blk: {
                const idx = uniq_count;
                uniq_first[idx] = i;
                uniq_count += 1;
                break :blk idx;
            };
            meta[i] = .{ .ai = root.ai, .is_avg = root.is_avg, .uniq_idx = u_idx };
        }

        var safe_finite = total_rows <= (@as(usize, 1) << 28);
        const storage: Storage = if (uniq_count == 1) blk: {
            const p = try ra.alloc(agg.F64Sum, space);
            const r0 = roots[uniq_first[0]];
            if (!seedFloatPartial(p, accs, gid_of, r0.ai, agg_len, r0.is_avg)) safe_finite = false;
            break :blk .{ .one = p };
        } else if (all_plain and uniq_count == 2) blk: {
            const p = try ra.alloc(agg.VecF64Sum(2), space);
            const r0 = roots[uniq_first[0]];
            const r1 = roots[uniq_first[1]];
            for (p, gid_of) |*slot, g| {
                const s0 = readSeedAt(accs, g, r0.ai, agg_len, r0.is_avg);
                const s1 = readSeedAt(accs, g, r1.ai, agg_len, r1.is_avg);
                if (!s0.isSafeFinite() or !s1.isSafeFinite()) safe_finite = false;
                slot.sum = .{ s0.sum, s1.sum };
                slot.comp = .{ s0.comp, s1.comp };
            }
            break :blk .{ .vec2 = p };
        } else if (all_plain and (uniq_count == 3 or uniq_count == 4)) blk: {
            const p = try ra.alloc(agg.VecF64Sum(4), space);
            const r0 = roots[uniq_first[0]];
            const r1 = roots[uniq_first[1]];
            const r2 = roots[uniq_first[2]];
            const r3 = if (uniq_count == 4) roots[uniq_first[3]] else r2;
            for (p, gid_of) |*slot, g| {
                const s0 = readSeedAt(accs, g, r0.ai, agg_len, r0.is_avg);
                const s1 = readSeedAt(accs, g, r1.ai, agg_len, r1.is_avg);
                const s2 = readSeedAt(accs, g, r2.ai, agg_len, r2.is_avg);
                const s3 = if (uniq_count == 4) readSeedAt(accs, g, r3.ai, agg_len, r3.is_avg) else agg.F64Sum.identity;
                if (!s0.isSafeFinite() or !s1.isSafeFinite() or !s2.isSafeFinite() or !s3.isSafeFinite()) safe_finite = false;
                slot.sum = .{ s0.sum, s1.sum, s2.sum, s3.sum };
                slot.comp = .{ s0.comp, s1.comp, s2.comp, s3.comp };
            }
            break :blk .{ .vec4 = p };
        } else blk: {
            const parts = try ra.alloc([]agg.F64Sum, uniq_count);
            for (0..uniq_count) |u| {
                const p = try ra.alloc(agg.F64Sum, space);
                const ru = roots[uniq_first[u]];
                if (!seedFloatPartial(p, accs, gid_of, ru.ai, agg_len, ru.is_avg)) safe_finite = false;
                parts[u] = p;
            }
            break :blk .{ .general = parts };
        };

        var touched: []u8 = &.{};
        var seen: []u32 = &.{};
        if (!any_avg) {
            touched = try ra.alloc(u8, space);
            @memset(touched, 0);
        } else {
            seen = try ra.alloc(u32, space);
            @memset(seen, 0);
        }

        return .{
            .space = space,
            .any_avg = any_avg,
            .safe_finite = safe_finite,
            .uniq_count = uniq_count,
            .uniq_first_root = uniq_first[0..uniq_count],
            .meta = meta,
            .storage = storage,
            .touched = touched,
            .seen = seen,
        };
    }

    inline fn markGroup(self: *FloatPartialAccum, comptime track_seen: bool, cp: usize) void {
        if (track_seen) {
            self.seen[cp] += 1;
        } else {
            self.touched[cp] = 1;
        }
    }

    fn foldOnePlain(self: *FloatPartialAccum, comptime track_seen: bool, part: []agg.F64Sum, comp: []const u32, sel: *const Sel, vals: []const f64) void {
        const n = comp.len;
        const bound = agg.F64Sum.safe_val_bound;
        var w: usize = 0;
        while (w * 64 < n) : (w += 1) {
            const word = sel.mask[w];
            if (word == 0) continue;
            const base = w * 64;
            if (word == std.math.maxInt(u64) and base + 64 <= n) {
                if (self.safe_finite and block64IsSafeFinite(vals[base..][0..64])) {
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        part[cp].addFinite(vals[r]);
                    }
                } else {
                    self.safe_finite = false;
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        part[cp].add(vals[r]);
                    }
                }
            } else {
                var bits = word;
                if (self.safe_finite) {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        const v = vals[r];
                        if (@abs(v) < bound) {
                            part[cp].addFinite(v);
                        } else {
                            self.safe_finite = false;
                            part[cp].add(v);
                        }
                    }
                } else {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        part[cp].add(vals[r]);
                    }
                }
            }
        }
    }

    fn foldOneCoded(self: *FloatPartialAccum, comptime track_seen: bool, part: []agg.F64Sum, comp: []const u32, sel: *const Sel, dict: []const f64, codes: []const u32) void {
        if (self.safe_finite and sliceIsSafeFinite(dict)) {
            forEachActive(sel, comp.len, struct {
                fn f(ctx: anytype, r: usize) void {
                    const cp = ctx.comp[r];
                    if (track_seen) ctx.seen[cp] += 1 else ctx.touched[cp] = 1;
                    ctx.part[cp].addFinite(ctx.dict[ctx.codes[r]]);
                }
            }.f, .{ .comp = comp, .seen = self.seen, .touched = self.touched, .part = part, .dict = dict, .codes = codes });
        } else {
            self.safe_finite = false;
            forEachActive(sel, comp.len, struct {
                fn f(ctx: anytype, r: usize) void {
                    const cp = ctx.comp[r];
                    if (track_seen) ctx.seen[cp] += 1 else ctx.touched[cp] = 1;
                    ctx.part[cp].add(ctx.dict[ctx.codes[r]]);
                }
            }.f, .{ .comp = comp, .seen = self.seen, .touched = self.touched, .part = part, .dict = dict, .codes = codes });
        }
    }

    inline fn addVecFallback(comptime W: comptime_int, slot: *agg.VecF64Sum(W), v: [W]f64) void {
        inline for (0..W) |lane| {
            var s: agg.F64Sum = .{ .sum = slot.sum[lane], .comp = slot.comp[lane] };
            s.add(v[lane]);
            slot.sum[lane] = s.sum;
            slot.comp[lane] = s.comp;
        }
    }

    fn foldVec2Plain(self: *FloatPartialAccum, comptime track_seen: bool, part: []agg.VecF64Sum(2), comp: []const u32, sel: *const Sel, v0: []const f64, v1: []const f64) void {
        const n = comp.len;
        const bound = agg.F64Sum.safe_val_bound;
        var w: usize = 0;
        while (w * 64 < n) : (w += 1) {
            const word = sel.mask[w];
            if (word == 0) continue;
            const base = w * 64;
            if (word == std.math.maxInt(u64) and base + 64 <= n) {
                if (self.safe_finite and block64IsSafeFinite(v0[base..][0..64]) and block64IsSafeFinite(v1[base..][0..64])) {
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        part[cp].addFinite(.{ v0[r], v1[r] });
                    }
                } else {
                    self.safe_finite = false;
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        addVecFallback(2, &part[cp], .{ v0[r], v1[r] });
                    }
                }
            } else {
                var bits = word;
                if (self.safe_finite) {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        const x0 = v0[r];
                        const x1 = v1[r];
                        if ((@abs(x0) < bound) and (@abs(x1) < bound)) {
                            part[cp].addFinite(.{ x0, x1 });
                        } else {
                            self.safe_finite = false;
                            addVecFallback(2, &part[cp], .{ x0, x1 });
                        }
                    }
                } else {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        addVecFallback(2, &part[cp], .{ v0[r], v1[r] });
                    }
                }
            }
        }
    }

    fn foldVec4Plain(
        self: *FloatPartialAccum,
        comptime track_seen: bool,
        comptime has_lane3: bool,
        part: []agg.VecF64Sum(4),
        comp: []const u32,
        sel: *const Sel,
        v0: []const f64,
        v1: []const f64,
        v2: []const f64,
        v3: []const f64,
    ) void {
        const n = comp.len;
        const bound = agg.F64Sum.safe_val_bound;
        var w: usize = 0;
        while (w * 64 < n) : (w += 1) {
            const word = sel.mask[w];
            if (word == 0) continue;
            const base = w * 64;
            if (word == std.math.maxInt(u64) and base + 64 <= n) {
                const ok = self.safe_finite and
                    block64IsSafeFinite(v0[base..][0..64]) and
                    block64IsSafeFinite(v1[base..][0..64]) and
                    block64IsSafeFinite(v2[base..][0..64]) and
                    (!has_lane3 or block64IsSafeFinite(v3[base..][0..64]));
                if (ok) {
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        part[cp].addFinite(.{ v0[r], v1[r], v2[r], if (has_lane3) v3[r] else 0.0 });
                    }
                } else {
                    self.safe_finite = false;
                    for (base..base + 64) |r| {
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        addVecFallback(4, &part[cp], .{ v0[r], v1[r], v2[r], if (has_lane3) v3[r] else 0.0 });
                    }
                }
            } else {
                var bits = word;
                if (self.safe_finite) {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        const x0 = v0[r];
                        const x1 = v1[r];
                        const x2 = v2[r];
                        const x3 = if (has_lane3) v3[r] else 0.0;
                        if ((@abs(x0) < bound) and (@abs(x1) < bound) and (@abs(x2) < bound) and (!has_lane3 or (@abs(x3) < bound))) {
                            part[cp].addFinite(.{ x0, x1, x2, x3 });
                        } else {
                            self.safe_finite = false;
                            addVecFallback(4, &part[cp], .{ x0, x1, x2, x3 });
                        }
                    }
                } else {
                    while (bits != 0) {
                        const r = base + @ctz(bits);
                        bits &= bits - 1;
                        const cp = comp[r];
                        self.markGroup(track_seen, cp);
                        addVecFallback(4, &part[cp], .{ v0[r], v1[r], v2[r], if (has_lane3) v3[r] else 0.0 });
                    }
                }
            }
        }
    }

    fn foldWindow(self: *FloatPartialAccum, comp: []const u32, sel: *const Sel, roots: []const FloatRoot) void {
        switch (self.storage) {
            .one => |part| {
                const r0 = roots[self.uniq_first_root[0]];
                if (r0.codes) |codes| {
                    if (self.any_avg) {
                        self.foldOneCoded(true, part, comp, sel, r0.values, codes);
                    } else {
                        self.foldOneCoded(false, part, comp, sel, r0.values, codes);
                    }
                } else {
                    if (self.any_avg) {
                        self.foldOnePlain(true, part, comp, sel, r0.values);
                    } else {
                        self.foldOnePlain(false, part, comp, sel, r0.values);
                    }
                }
            },
            .vec2 => |part| {
                const v0 = roots[self.uniq_first_root[0]].values;
                const v1 = roots[self.uniq_first_root[1]].values;
                if (self.any_avg) {
                    self.foldVec2Plain(true, part, comp, sel, v0, v1);
                } else {
                    self.foldVec2Plain(false, part, comp, sel, v0, v1);
                }
            },
            .vec4 => |part| {
                const v0 = roots[self.uniq_first_root[0]].values;
                const v1 = roots[self.uniq_first_root[1]].values;
                const v2 = roots[self.uniq_first_root[2]].values;
                if (self.uniq_count == 4) {
                    const v3 = roots[self.uniq_first_root[3]].values;
                    if (self.any_avg) {
                        self.foldVec4Plain(true, true, part, comp, sel, v0, v1, v2, v3);
                    } else {
                        self.foldVec4Plain(false, true, part, comp, sel, v0, v1, v2, v3);
                    }
                } else {
                    if (self.any_avg) {
                        self.foldVec4Plain(true, false, part, comp, sel, v0, v1, v2, v2);
                    } else {
                        self.foldVec4Plain(false, false, part, comp, sel, v0, v1, v2, v2);
                    }
                }
            },
            .general => |parts| {
                if (!self.any_avg) {
                    forEachActive(sel, comp.len, struct {
                        fn f(ctx: anytype, r: usize) void {
                            const cp = ctx.comp[r];
                            ctx.touched[cp] = 1;
                            for (ctx.uniq, ctx.parts) |ri, part| part[cp].add(ctx.roots[ri].at(r));
                        }
                    }.f, .{ .comp = comp, .touched = self.touched, .uniq = self.uniq_first_root, .parts = parts, .roots = roots });
                } else {
                    forEachActive(sel, comp.len, struct {
                        fn f(ctx: anytype, r: usize) void {
                            const cp = ctx.comp[r];
                            ctx.seen[cp] += 1;
                            for (ctx.uniq, ctx.parts) |ri, part| part[cp].add(ctx.roots[ri].at(r));
                        }
                    }.f, .{ .comp = comp, .seen = self.seen, .uniq = self.uniq_first_root, .parts = parts, .roots = roots });
                }
            },
        }
    }

    inline fn valueAt(self: *const FloatPartialAccum, u_idx: usize, cp: usize) agg.F64Sum {
        return switch (self.storage) {
            .one => |p| p[cp],
            .vec2 => |p| .{ .sum = @as([2]f64, p[cp].sum)[u_idx], .comp = @as([2]f64, p[cp].comp)[u_idx] },
            .vec4 => |p| .{ .sum = @as([4]f64, p[cp].sum)[u_idx], .comp = @as([4]f64, p[cp].comp)[u_idx] },
            .general => |parts| parts[u_idx][cp],
        };
    }

    fn flush(
        self: *const FloatPartialAccum,
        table: ?*agg.GroupTable,
        accs: []Accumulator,
        gid_of: []const u32,
        agg_len: usize,
    ) !void {
        if (!self.any_avg) {
            for (self.meta) |m| {
                for (0..self.space) |cp| {
                    if (self.touched[cp] == 0) continue;
                    var local: Accumulator = undefined;
                    const st = statePtr(table, accs, gid_of[cp], m.ai, agg_len, &local);
                    switch (st.*) {
                        .sum_f => |*s| s.* = self.valueAt(m.uniq_idx, cp),
                        else => return error.UnsupportedAggType,
                    }
                    if (table) |t| if (t.compact.stride != 0) t.writeAcc(gid_of[cp], m.ai, agg_len, st.*);
                }
            }
            return;
        }
        for (self.meta) |m| {
            for (0..self.space) |cp| {
                if (self.seen[cp] == 0) continue;
                var local: Accumulator = undefined;
                const st = statePtr(table, accs, gid_of[cp], m.ai, agg_len, &local);
                const val = self.valueAt(m.uniq_idx, cp);
                switch (st.*) {
                    .sum_f => |*s| s.* = val,
                    .avg => |*a| {
                        a.setFloatSum(val);
                        a.is_int = false;
                        a.count += self.seen[cp];
                    },
                    else => return error.UnsupportedAggType,
                }
                if (table) |t| if (t.compact.stride != 0) t.writeAcc(gid_of[cp], m.ai, agg_len, st.*);
            }
        }
    }
};

/// Float SUM/AVG roots that share a selection. One walk visits rows in `forEachActive` order; each root folds
/// into its own Neumaier-compensated partial (`F64Sum`), starting from that group's running compensated sum (or
/// `F64Sum.identity` when no value has been folded yet), so the bits match a separate pass per root and preserve
/// both the compensation term and signed-zero semantics.
fn foldFloatPartials(
    ra: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    agg_len: usize,
    sel: *const Sel,
    table: ?*agg.GroupTable,
    roots: []const FloatRoot,
) !void {
    if (comptime @import("builtin").is_test) {
        if (roots.len >= 2) fuse_probe.passes += 1;
    }
    var acc = try FloatPartialAccum.init(ra, accs, gid_of, space, agg_len, comp.len, roots);
    acc.foldWindow(comp, sel, roots);
    try acc.flush(table, accs, gid_of, agg_len);
}

fn floatFoldSkipped(table: *agg.GroupTable, ai: usize) bool {
    return table.compact.stride != 0 and table.compact.fields[ai].shared_sum;
}

fn exprFloatValues(call: AggCall, col: Column, table: *agg.GroupTable, ai: usize) ?[]const f64 {
    if (!floatSum(call) or call.where != null or floatFoldSkipped(table, ai)) return null;
    if (col != .f64 or col.f64.has_nulls) return null;
    return col.f64.values;
}

fn bareFloatValues(
    ra: std.mem.Allocator,
    call: AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    table: *agg.GroupTable,
    ai: usize,
) !?FloatRoot {
    if (!floatSum(call) or call.where != null or floatFoldSkipped(table, ai)) return null;
    const arg = call.arg orelse return null;
    if (arg != .col_ref or arg.col_ref.expr_type != .f64) return null;
    const pos = lookup[arg.col_ref.col_idx] orelse return null;
    const col = batch.cols[pos];
    if (col.nullInfo().max_rep > 0) return null;
    const has_nulls = switch (col) {
        inline else => |c| c.has_nulls,
    };
    if (has_nulls) return null;
    if (FloatRoot.coded(ai, col, call.func == .avg)) |root| return root;
    return .{ .ai = ai, .values = try expr_eval.widenToF64(ra, try materialize(ra, col)), .is_avg = call.func == .avg };
}

/// Two or more bare float sums share one pass. Fewer than two leaves every call on its own path.
fn fuseBareFloats(
    ra: std.mem.Allocator,
    table: *agg.GroupTable,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    calls: []const AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    fused: []bool,
) !void {
    if (calls.len < 2 or !try seedable(ra, gid_of)) return;
    const roots = try ra.alloc(FloatRoot, calls.len);
    var n: usize = 0;
    for (calls, 0..) |call, ai| {
        const root = (try bareFloatValues(ra, call, batch, lookup, table, ai)) orelse continue;
        if (root.rows() != comp.len) continue;
        roots[n] = root;
        n += 1;
    }
    if (n < 2) return;
    try foldFloatPartials(ra, table.accumulators.items, gid_of, comp, space, calls.len, outer, table, roots[0..n]);
    for (roots[0..n]) |root| fused[root.ai] = true;
}

fn foldGroupedValue(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    ai: usize,
    agg_len: usize,
    call: AggCall,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    maybe_table: anytype,
    prepared: ?Column,
    fold_ctx: agg.FoldContext,
) !void {
    // Dense lanes pass literal null, specializing away record access on the established typed-array path.
    const table: ?*agg.GroupTable = maybe_table;
    if (table) |t| if (t.compact.stride != 0 and t.compact.fields[ai].shared_sum) return;
    // `arg_max` and `arg_min` prepare both of their arguments themselves, row by row over the group ids.
    if (call.func == .arg_max or call.func == .arg_min) {
        const gids = try ra.alloc(u32, comp.len);
        for (gids, comp) |*g, cp| g.* = gid_of[cp];
        return agg.updateOneGroupedWithContext(ra, gpa, accs, gids, ai, agg_len, call, batch, lookup, outer, fold_ctx);
    }
    // Selection for this call: outer, narrowed by FILTER and the argument's nulls.
    var own: ?Sel = null;
    defer if (own) |*s| s.deinit();
    if (call.where) |pred| {
        own = try outer.cloneAlloc(ra);
        try filter_eval.evaluate(pred, batch, &own.?, lookup, ra);
    }
    var arg_col: ?Column = null;
    if (call.arg) |arg| if (arg == .col_ref) {
        const pos = lookup[arg.col_ref.col_idx] orelse return error.BadColumn;
        arg_col = batch.cols[pos];
        if (arg_col.?.nullInfo().max_rep > 0) return error.UnsupportedAggType;
        const has_nulls = switch (arg_col.?) {
            inline else => |c| c.has_nulls,
        };
        if (has_nulls) {
            if (own == null) own = try outer.cloneAlloc(ra);
            agg.intersectPresentMask(&own.?, arg_col.?);
        }
    };
    // A computed argument that may be NULL (`coalesce(a, b)`, `strlen(s)`) narrows the selection by its NULLs, as a
    // bare column's do, so it is evaluated before any fold reads the selection: counted, a NULL was a row.
    var computed: ?Column = prepared;
    if (call.arg) |arg| if (arg != .col_ref and (prepared != null or arg.mayBeNull())) {
        const v = prepared orelse try evalSelected(ra, batch, lookup, if (own) |*s| s else outer, arg);
        if (switch (v) {
            inline else => |c| c.has_nulls,
        }) {
            if (own == null) own = try outer.cloneAlloc(ra);
            agg.intersectPresentMask(&own.?, v);
        }
        computed = v;
    };
    const sel: *const Sel = if (own) |*s| s else outer;

    // count(*) / count(col): rows per composite.
    if (call.func == .count) {
        const cnt = try compositeCounts(ra, comp, space, sel);
        for (cnt, 0..) |n, cp| if (n != 0) {
            if (table) |t| if (t.compact.stride != 0) {
                t.compact.addCount(gid_of[cp], ai, n);
                continue;
            };
            accs[gid_of[cp] * agg_len + ai].count += n;
        };
        return;
    }

    const float_sum = floatSum(call);
    // Ordinary histograms defer to pair sinks. Cache-admitted coded bits can retain exact sets beside an automatic
    // sink; the final fold drains them if any chunk emits pairs, or keeps the normal union otherwise.
    const to_pairs = call.func == .count_distinct and if (fold_ctx.distinct_pairs) |dp| dp.active else false;
    const keep_coded_sets = to_pairs and fold_ctx.distinct_pairs.?.allow_coded_sets;
    if (call.func == .count_distinct and (!to_pairs or keep_coded_sets) and
        call.arg.? == .col_ref and arg_col.?.codes() != null)
    {
        const col = arg_col.?;
        const card = col.dictLen();
        const words = (card + 63) / 64;
        const bytes = space *| words *| @sizeOf(u64);
        if (bytes <= @min(MAX_HIST * 8, @import("../hw.zig").l2BytesPerWorkerOrDefault())) {
            const bits = try ra.alloc(u64, space * words);
            @memset(bits, 0);
            var bad = false;
            forEachActive(sel, comp.len, struct {
                fn row(c: anytype, r: usize) void {
                    const code = c.codes[r];
                    if (code >= c.card) {
                        c.bad.* = true;
                        return;
                    }
                    const word = &c.bits[@as(usize, c.comp[r]) * c.words + code / 64];
                    word.* |= @as(u64, 1) << @as(u6, @truncate(code));
                }
            }.row, .{ .bits = bits, .comp = comp, .words = words, .codes = col.codes().?, .card = card, .bad = &bad });
            if (bad) return error.BadColumn;
            const dict = try widenDict(ra, col, call.arg.?.col_ref);
            if (keep_coded_sets) fold_ctx.distinct_pairs.?.pending_sets = true;
            for (0..space) |cp| {
                for (bits[cp * words ..][0..words], 0..) |word, wi| {
                    if (word == 0) continue;
                    var local: Accumulator = undefined;
                    const st = statePtr(table, accs, gid_of[cp], ai, agg_len, &local);
                    var pending = word;
                    while (pending != 0) : (pending &= pending - 1)
                        try st.distinct.insertColRow(gpa, dict, wi * 64 + @ctz(pending));
                    if (table) |t| if (t.compact.stride != 0) t.writeAcc(gid_of[cp], ai, agg_len, st.*);
                }
            }
            return;
        }
    }
    if (!call.func.extended() and call.arg.? == .col_ref and arg_col.?.codes() != null and
        space * arg_col.?.dictLen() <= MAX_HIST and countersPay(space * arg_col.?.dictLen(), comp.len) and
        !float_sum and !to_pairs)
    {
        // (composite, code) histogram, then fold each entry once per group.
        const col = arg_col.?;
        const c = call.arg.?.col_ref;
        const card = col.dictLen();
        const codes = col.codes().?;
        const h = try ra.alloc(u64, space * card);
        @memset(h, 0);
        forEachActive(sel, comp.len, struct {
            fn f(ctx: anytype, r: usize) void {
                ctx.h[@as(usize, ctx.comp[r]) * ctx.card + ctx.codes[r]] += 1;
            }
        }.f, .{ .h = h, .comp = comp, .card = card, .codes = codes });
        const dict = try widenDict(ra, col, c);
        for (0..space) |cp| {
            const hist = h[cp * card ..][0..card];
            var any = false;
            for (hist) |x| if (x != 0) {
                any = true;
                break;
            };
            if (!any) continue;
            var local: Accumulator = undefined;
            const st = statePtr(table, accs, gid_of[cp], ai, agg_len, &local);
            try foldHist(gpa, st, call, dict, hist, c.unsigned_64, fold_ctx.winner_charge);
            if (table) |t| if (t.compact.stride != 0) t.writeAcc(gid_of[cp], ai, agg_len, st.*);
        }
        return;
    }

    // A coded DOUBLE folds through its dictionary, as `foldGroupedNumeric` folds its materialized values.
    if (float_sum and call.arg.? == .col_ref and call.arg.?.col_ref.expr_type == .f64) {
        if (FloatRoot.coded(ai, arg_col.?, call.func == .avg)) |root| if (root.rows() == comp.len and try seedable(ra, gid_of)) {
            return foldFloatPartials(ra, accs, gid_of, comp, space, agg_len, sel, table, &.{root});
        };
    }
    // Values argument (flat column or computed expression): typed per-row fold into per-composite partials.
    var vals_col: Column = undefined;
    var unsigned_64 = false;
    switch (call.arg.?) {
        .col_ref => |c| {
            const raw = try materialize(ra, arg_col.?);
            unsigned_64 = c.unsigned_64;
            vals_col = switch (c.expr_type) {
                .i64 => .{ .i64 = .{ .values = try expr_eval.widenColRefToI64(ra, raw, c) } },
                .f64 => .{ .f64 = .{ .values = try expr_eval.widenToF64(ra, raw) } },
                .str => raw,
                // Exact, at the decoder's width; INT32-backed widens to the i64 fold below.
                .dec => switch (try expr_eval.exactColumn(raw)) {
                    .i32 => |x| .{ .i64 = .{ .values = try expr_eval.widenToI64(ra, .{ .i32 = x }) } },
                    else => |x| x,
                },
            };
        },
        else => |e| vals_col = computed orelse try evalSelected(ra, batch, lookup, sel, e),
    }
    // Strings and anything unusual: the row fold, with group ids expanded from composites.
    const is_numeric_sum_like = call.func != .count_distinct and !call.func.extended() and (vals_col == .f64 or vals_col == .i64 or vals_col == .i128) and call.result != .bytes and
        (!float_sum or try seedable(ra, gid_of));
    if (!is_numeric_sum_like) {
        const gids = try ra.alloc(u32, comp.len);
        for (gids, comp) |*g, cp| g.* = gid_of[cp];
        if (table) |t| if (t.compact.stride != 0) {
            t.compact.foldRows(ai, vals_col, sel, gids, null, call.offset);
            return;
        };
        try agg.updateOneGroupedValuesWithContext(ra, gpa, accs, gids, ai, agg_len, call, vals_col, sel, unsigned_64, fold_ctx);
        return;
    }
    return foldGroupedNumeric(ra, accs, gid_of, comp, space, ai, agg_len, call, sel, table, vals_col, unsigned_64);
}
fn foldGroupedNumeric(
    ra: std.mem.Allocator,
    accs: []Accumulator,
    gid_of: []const u32,
    comp: []const u32,
    space: usize,
    ai: usize,
    agg_len: usize,
    call: AggCall,
    sel: *const Sel,
    table: ?*agg.GroupTable,
    vals_col: Column,
    unsigned_64: bool,
) !void {
    if (vals_col == .f64 and (call.func == .sum or call.func == .avg)) {
        const one = [_]FloatRoot{.{ .ai = ai, .values = vals_col.f64.values, .is_avg = call.func == .avg }};
        try foldFloatPartials(ra, accs, gid_of, comp, space, agg_len, sel, table, &one);
        return;
    }
    const seen = try ra.alloc(u64, space);
    @memset(seen, 0);
    switch (vals_col) {
        .f64 => |vc| {
            const v = vc.values;
            const is_min = call.func == .min;
            const part = try ra.alloc(f64, space);
            switch (call.func) {
                // Each order's identity (`agg.minTotal`/`maxTotal`): NaN for min, -inf for max.
                .min => @memset(part, std.math.nan(f64)),
                .max => @memset(part, -std.math.inf(f64)),
                .sum, .avg, .count, .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
            }
            var r: usize = 0;
            while (r < comp.len) : (r += 1) {
                if (!sel.isActive(r)) continue;
                const cp = comp[r];
                seen[cp] += 1;
                part[cp] = if (is_min) agg.minTotal(part[cp], v[r]) else agg.maxTotal(part[cp], v[r]);
            }
            for (0..space) |cp| {
                if (seen[cp] == 0) continue;
                var local: Accumulator = undefined;
                const st = statePtr(table, accs, gid_of[cp], ai, agg_len, &local);
                switch (st.*) {
                    .min_f => |*m| agg.foldExtremeF(true, m, part[cp]),
                    .max_f => |*m| agg.foldExtremeF(false, m, part[cp]),
                    else => return error.UnsupportedAggType,
                }
                if (table) |t| if (t.compact.stride != 0) t.writeAcc(gid_of[cp], ai, agg_len, st.*);
            }
        },
        .i64 => |vc| {
            const v = vc.values;
            const part = try ra.alloc(i128, space);
            switch (call.func) {
                .sum, .avg => @memset(part, 0),
                .min => @memset(part, std.math.maxInt(i128)),
                .max => @memset(part, std.math.minInt(i128)),
                .count, .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
            }
            var r: usize = 0;
            while (r < comp.len) : (r += 1) {
                if (!sel.isActive(r)) continue;
                const cp = comp[r];
                seen[cp] += 1;
                const x: i128 = if (unsigned_64) @as(u64, @bitCast(v[r])) else v[r];
                switch (call.func) {
                    .sum => part[cp] += x,
                    .avg => part[cp] += x,
                    .min => part[cp] = @min(part[cp], x),
                    .max => part[cp] = @max(part[cp], x),
                    .count, .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
                }
            }
            if (table) |t| if (t.compact.stride != 0) {
                t.compact.mergePartials(ai, i128, part, seen, gid_of, call.offset);
                return;
            };
            for (0..space) |cp| {
                if (seen[cp] == 0) continue;
                const st = &accs[gid_of[cp] * agg_len + ai];
                switch (st.*) {
                    .sum_i => |*s| s.* = (s.* orelse 0) + part[cp] + @as(i128, call.offset) * seen[cp],
                    .avg => |*a| a.addIntSum(part[cp], seen[cp]),
                    .min_i => |*m| agg.foldExtremeI(true, m, part[cp]),
                    .max_i => |*m| agg.foldExtremeI(false, m, part[cp]),
                    // An INT32/INT64-backed DECIMAL, folded as the integers it is stored as.
                    .sum_d, .avg_d => |*d| d.add(part[cp], seen[cp]),
                    .min_d => |*m| agg.foldExtremeI(true, m, part[cp]),
                    .max_d => |*m| agg.foldExtremeI(false, m, part[cp]),
                    else => return error.UnsupportedAggType,
                }
            }
        },
        // Exact DECIMAL: per-composite wide sums (as `agg.DecSum`), or extremes.
        .i128 => |vc| {
            const v = vc.values;
            const sums = try ra.alloc(i192, space);
            @memset(sums, 0);
            const ext = try ra.alloc(i128, space);
            switch (call.func) {
                .sum, .avg => {},
                .min => @memset(ext, std.math.maxInt(i128)),
                .max => @memset(ext, std.math.minInt(i128)),
                .count, .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
            }
            var r: usize = 0;
            while (r < comp.len) : (r += 1) {
                if (!sel.isActive(r)) continue;
                const cp = comp[r];
                seen[cp] += 1;
                switch (call.func) {
                    .sum, .avg => sums[cp] += v[r],
                    .min => ext[cp] = @min(ext[cp], v[r]),
                    .max => ext[cp] = @max(ext[cp], v[r]),
                    .count, .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => unreachable,
                }
            }
            if (table) |t| if (t.compact.stride != 0) {
                if (call.func == .sum or call.func == .avg)
                    t.compact.mergePartials(ai, i192, sums, seen, gid_of, 0)
                else
                    t.compact.mergePartials(ai, i128, ext, seen, gid_of, 0);
                return;
            };
            for (0..space) |cp| {
                if (seen[cp] == 0) continue;
                const st = &accs[gid_of[cp] * agg_len + ai];
                switch (st.*) {
                    .sum_d => |*d| d.add(sums[cp], seen[cp]),
                    .avg_d => |*d| d.add(sums[cp], seen[cp]),
                    .min_d => |*m| agg.foldExtremeI(true, m, ext[cp]),
                    .max_d => |*m| agg.foldExtremeI(false, m, ext[cp]),
                    else => return error.UnsupportedAggType,
                }
            }
        },
        else => unreachable,
    }
}

inline fn statePtr(
    table: ?*agg.GroupTable,
    accs: []Accumulator,
    g: usize,
    i: usize,
    n: usize,
    local: *Accumulator,
) *Accumulator {
    if (table) |t| if (t.compact.stride != 0) {
        local.* = t.readAcc(g, i, n);
        return local;
    };
    return &accs[g * n + i];
}

pub const no_row = std.math.maxInt(u32);

/// Each composite's first row `sel` keeps, or `no_row`. Stops once all `reachable` composites have one: later rows
/// cannot be anyone's first.
pub fn compositeFirstRows(
    ra: std.mem.Allocator,
    comp: []const u32,
    space: usize,
    reachable: usize,
    sel: *const Sel,
) ![]u32 {
    const first = try ra.alloc(u32, space);
    @memset(first, no_row);
    var found: usize = 0;
    var w: usize = 0;
    while (w * 64 < comp.len and found < reachable) : (w += 1) {
        const word = sel.mask[w];
        const base = w * 64;
        if (word == std.math.maxInt(u64) and base + 64 <= comp.len) {
            for (base..base + 64) |r| {
                const slot = &first[comp[r]];
                if (slot.* == no_row) {
                    slot.* = @intCast(r);
                    found += 1;
                }
            }
        } else {
            var bits = word;
            while (bits != 0) : (bits &= bits - 1) {
                const r = base + @ctz(bits);
                const slot = &first[comp[r]];
                if (slot.* == no_row) {
                    slot.* = @intCast(r);
                    found += 1;
                }
            }
        }
    }
    return first;
}

/// Minimum `ordinals[r]` per occurring composite across active rows in `sel`.
fn compositeFirstOrdinals(
    ra: std.mem.Allocator,
    comp: []const u32,
    space: usize,
    sel: *const Sel,
    ordinals: []const u32,
) ![]u32 {
    std.debug.assert(ordinals.len >= comp.len);
    const first = try ra.alloc(u32, space);
    @memset(first, no_row);
    var w: usize = 0;
    while (w * 64 < comp.len) : (w += 1) {
        var bits = sel.mask[w];
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const r = base + @ctz(bits);
            const slot = &first[comp[r]];
            slot.* = @min(slot.*, ordinals[r]);
        }
    }
    return first;
}

/// `foldExactBatch`'s SUM and AVG roots evaluated in L2-sized windows of rows, sized as `foldFloatBatches` sizes its
/// own, so each expression lane stays in cache rather than streaming a row group's worth through DRAM. Windows
/// change which of two failing roots fails first, so any failure clears `partials` and leaves every root to the
/// whole-batch fold, which reports the error it always did; nothing reaches the table before that.
pub fn foldExactWindows(
    ra: std.mem.Allocator,
    plan: *expr_eval.ExactPlan,
    calls: []const AggCall,
    roots: []const ?usize,
    partials: []?[]agg.DecSum,
    space: usize,
    comp: []const u32,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
) void {
    // Any other call folds values of its own between the roots' evaluations.
    for (calls) |call| if (call.arg != null and call.func != .sum and call.func != .avg) return;
    var distinct: usize = 0;
    for (roots, 0..) |root, i| if (root) |r| {
        distinct += @intFromBool(std.mem.indexOfScalar(?usize, roots[0..i], r) == null);
    };
    const fixed = (plan.nodes.items.len + batch.cols.len) * @sizeOf(Column) +
        (distinct + 1) *| space *| NarrowAcc.bytesPerComposite(space, batch.num_rows);
    const rows = expr_eval.floatBatchRows(plan.liveBytesPerRow(), fixed, batch.expr_batch_rows);
    if (rows == 0 or rows >= batch.num_rows) return;
    // The finished sums, taken before anything speculative so the windows' own storage stays the newest in `ra`
    // and goes with them: a failed pass leaves the whole-batch fold no more than this block.
    const out = ra.alloc(agg.DecSum, distinct *| space) catch return;
    var speculative = std.heap.ArenaAllocator.init(ra);
    defer speculative.deinit();
    // The cached values belong to the windows' scratch.
    defer for (plan.nodes.items) |*node| {
        node.value = null;
    };
    windowedSums(speculative.allocator(), out, plan, roots, partials, space, comp, batch, lookup, outer, rows) catch
        @memset(partials, null);
}

/// Fills `partials` for every root from `sums`, a `DecSum` per composite per distinct root, only once every window has
/// folded and with nothing left to fail; everything else lives in `sa`.
fn windowedSums(
    sa: std.mem.Allocator,
    sums: []agg.DecSum,
    plan: *expr_eval.ExactPlan,
    roots: []const ?usize,
    partials: []?[]agg.DecSum,
    space: usize,
    comp: []const u32,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    outer: *const Sel,
    rows: usize,
) !void {
    const accs = try sa.alloc(?NarrowAcc, plan.nodes.items.len);
    @memset(accs, null);
    for (roots) |root| if (root) |r| if (accs[r] == null) {
        accs[r] = try NarrowAcc.init(sa, space, batch.num_rows);
    };
    const cols = try sa.alloc(Column, batch.cols.len);
    var scratch = @import("../row_group_arena.zig").RowGroupArena.init(sa);
    defer scratch.deinit();
    var off: usize = 0;
    while (off < batch.num_rows) {
        scratch.nextRowGroup();
        const a = scratch.allocator();
        const n = @min(rows, batch.num_rows - off);
        for (batch.cols, cols) |col, *out| out.* = try col.sliceRows(off, n);
        const sel = try outer.alignedWindow(off, n);
        const win: filter_eval.Batch = .{ .cols = cols, .num_rows = n, .sel = &sel };
        for (plan.nodes.items) |*node| node.value = null;
        for (accs, 0..) |*acc, r| if (acc.*) |*ac| {
            try ac.fold(comp[off..][0..n], try plan.evaluate(a, &win, lookup, r), &sel);
        };
        off += n;
    }
    var present: ?[]u64 = null;
    for (accs) |*acc| if (acc.*) |*ac| try ac.finish(sa, &present, comp, outer);
    var next: usize = 0;
    for (accs, partials) |acc, *p| if (acc) |ac| {
        const dst = sums[next..][0..space];
        @memcpy(dst, ac.delta);
        p.* = dst;
        next += space;
    };
}

/// One exact root's sums per composite over `batch`'s rows `sel` keeps, through the checked lanes and `NarrowAcc`:
/// the wide path for a tile whose narrow proof failed (`exact_tiles`).
pub fn exactRootSums(
    ra: std.mem.Allocator,
    plan: *expr_eval.ExactPlan,
    root: usize,
    space: usize,
    comp: []const u32,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const Sel,
) ![]agg.DecSum {
    const restricted = batch.restrictedTo(sel);
    const v = try plan.evaluate(ra, &restricted, lookup, root);
    var acc = try NarrowAcc.init(ra, space, comp.len);
    try acc.fold(comp, v, sel);
    var present: ?[]u64 = null;
    try acc.finish(ra, &present, comp, sel);
    return acc.delta;
}

/// Interleaved partials per composite in `NarrowAcc`: a run of rows in one composite adds into as many independent
/// slots, so no add waits on the store of the one before it.
const sum_lanes = 4;

/// One exact root's sums per composite across a batch's windows, widened into `delta` once by `finish`. A 64-bit (or
/// narrower) lane sums in i128: fewer than 2^64 values of magnitude at most 2^63 cannot leave it, so there is no
/// bound to prove, and the 192-bit add runs once per composite rather than per row. Inactive and null rows add zero
/// rather than branch. An i128 lane, which a checked 64-bit product falls back to, folds row by row as before.
const NarrowAcc = struct {
    /// Zeroed `DecSum` per composite.
    delta: []agg.DecSum,
    /// `sum_lanes` partial sums per composite, or empty when `delta` takes the sums itself.
    part: []i128,
    /// Beside `part`: selected rows per slot the partials did not take, null rows and every row of an i128 window.
    skipped: []u64,
    /// Without `part`: whether `delta` holds whole `DecSum`s yet. Until then `lo` carries an i128 sum.
    widened: bool = false,

    /// Bytes `init` takes per composite: the `DecSum`, then each slot's partial and skipped count.
    fn bytesPerComposite(space: usize, rows: usize) usize {
        const slots: usize = if (interleaved(space, rows)) sum_lanes * (@sizeOf(i128) + @sizeOf(u64)) else 0;
        return @sizeOf(agg.DecSum) + slots;
    }

    fn interleaved(space: usize, rows: usize) bool {
        return space <= MAX_COMPOSITE and space * sum_lanes <= rows;
    }

    /// Interleaved slots only within the free composite spaces, where their scratch stays within row-sized buffers;
    /// otherwise no scratch past `delta`, so a budgeted space stays within its reservation.
    fn init(ra: std.mem.Allocator, space: usize, rows: usize) !NarrowAcc {
        const delta = try ra.alloc(agg.DecSum, space);
        @memset(delta, .{});
        if (!interleaved(space, rows)) {
            return .{ .delta = delta, .part = &.{}, .skipped = &.{} };
        }
        const part = try ra.alloc(i128, space * sum_lanes);
        @memset(part, 0);
        const skipped = try ra.alloc(u64, space * sum_lanes);
        @memset(skipped, 0);
        return .{ .delta = delta, .part = part, .skipped = skipped };
    }

    fn fold(self: *NarrowAcc, comp: []const u32, v: Column, sel: *const Sel) !void {
        switch (v) {
            inline .i32, .i64 => |col| {
                const V = std.meta.Elem(@TypeOf(col.values));
                const ctx = .{ .acc = self, .comp = comp, .col = col };
                if (self.part.len != 0) forEachWordRow(sel, comp.len, struct {
                    fn f(c: anytype, word: u64, r: usize) void {
                        const active: u1 = @truncate(word >> @intCast(r % 64));
                        var keep = active;
                        if (c.col.def_levels) |dl| keep &= @intFromBool(dl[r] >= c.col.max_def);
                        const slot = @as(usize, c.comp[r]) * sum_lanes + r % sum_lanes;
                        c.acc.part[slot] += c.col.values[r] & -%@as(V, keep);
                        if (c.col.def_levels != null) c.acc.skipped[slot] += active & ~keep;
                    }
                }.f, ctx) else if (!self.widened) forEachWordRow(sel, comp.len, struct {
                    fn f(c: anytype, word: u64, r: usize) void {
                        var keep: u1 = @truncate(word >> @intCast(r % 64));
                        if (c.col.def_levels) |dl| keep &= @intFromBool(dl[r] >= c.col.max_def);
                        const d = &c.acc.delta[c.comp[r]];
                        d.lo +%= @bitCast(@as(i128, c.col.values[r] & -%@as(V, keep)));
                        d.n += keep;
                    }
                }.f, ctx) else foldWide(self, comp, col, sel);
            },
            .i128 => |col| {
                if (self.part.len == 0 and !self.widened) self.widen();
                foldWide(self, comp, col, sel);
            },
            else => return error.TypeMismatch,
        }
    }

    fn foldWide(self: *NarrowAcc, comp: []const u32, col: anytype, sel: *const Sel) void {
        forEachWordRow(sel, comp.len, struct {
            fn f(c: anytype, word: u64, r: usize) void {
                const active: u1 = @truncate(word >> @intCast(r % 64));
                var keep = active;
                if (c.col.def_levels) |dl| keep &= @intFromBool(dl[r] >= c.col.max_def);
                if (keep == 1) c.acc.delta[c.comp[r]].add(c.col.values[r], 1);
                if (c.acc.part.len != 0) c.acc.skipped[@as(usize, c.comp[r]) * sum_lanes + r % sum_lanes] += active;
            }
        }.f, .{ .acc = self, .comp = comp, .col = col });
    }

    /// The i128 sums in `lo` as whole `DecSum`s.
    fn widen(self: *NarrowAcc) void {
        for (self.delta) |*d| d.hi = if (@as(i128, @bitCast(d.lo)) < 0) -1 else 0;
        self.widened = true;
    }

    /// `present`: every composite's selected rows over the whole batch, counted once for every root with slots.
    fn finish(self: *NarrowAcc, ra: std.mem.Allocator, present: *?[]u64, comp: []const u32, sel: *const Sel) !void {
        if (self.part.len == 0) {
            if (!self.widened) self.widen();
            return;
        }
        const counts = present.* orelse counts: {
            const c = try activeCounts(ra, comp, self.delta.len, sel);
            present.* = c;
            break :counts c;
        };
        for (self.delta, counts, 0..) |*d, active, cp| {
            var sum: i128 = 0;
            var skip: u64 = 0;
            for (self.part[cp * sum_lanes ..][0..sum_lanes], self.skipped[cp * sum_lanes ..][0..sum_lanes]) |p, k| {
                sum += p;
                skip += k;
            }
            d.add(sum, active - skip);
        }
    }
};

/// Selected rows per composite, in `sum_lanes` interleaved slots like `NarrowAcc`'s.
fn activeCounts(ra: std.mem.Allocator, comp: []const u32, space: usize, sel: *const Sel) ![]u64 {
    const slots = try ra.alloc(u64, space * sum_lanes);
    @memset(slots, 0);
    forEachWordRow(sel, comp.len, struct {
        fn f(c: anytype, word: u64, r: usize) void {
            c.slots[@as(usize, c.comp[r]) * sum_lanes + r % sum_lanes] += @as(u1, @truncate(word >> @intCast(r % 64)));
        }
    }.f, .{ .slots = slots, .comp = comp });
    const counts = try ra.alloc(u64, space);
    for (counts, 0..) |*c, cp| {
        c.* = 0;
        for (slots[cp * sum_lanes ..][0..sum_lanes]) |k| c.* += k;
    }
    return counts;
}

/// Calls `f(ctx, word, r)` for every row `r < n` of a word of `sel` with any row active, `word` holding `r`'s bit.
inline fn forEachWordRow(sel: *const Sel, n: usize, comptime f: anytype, ctx: anytype) void {
    std.debug.assert(sel.mask.len * 64 >= n);
    for (sel.mask, 0..) |word, w| {
        if (word == 0) continue;
        const base = w * 64;
        if (base >= n) break;
        for (base..@min(base + 64, n)) |r| f(ctx, word, r);
    }
}

fn compositeCounts(ra: std.mem.Allocator, comp: []const u32, space: usize, sel: *const Sel) ![]u64 {
    const cnt = try ra.alloc(u64, space);
    @memset(cnt, 0);
    forEachActive(sel, comp.len, struct {
        fn f(ctx: anytype, r: usize) void {
            ctx.cnt[ctx.comp[r]] += 1;
        }
    }.f, .{ .cnt = cnt, .comp = comp });
    return cnt;
}

pub inline fn forEachActive(sel: *const Sel, n: usize, comptime f: anytype, ctx: anytype) void {
    var w: usize = 0;
    while (w * 64 < n) : (w += 1) {
        const word = sel.mask[w];
        if (word == 0) continue;
        const base = w * 64;
        if (word == std.math.maxInt(u64) and base + 64 <= n) {
            for (base..base + 64) |r| f(ctx, r);
        } else {
            var bits = word;
            while (bits != 0) {
                const i: usize = @ctz(bits);
                f(ctx, base + i);
                bits &= bits - 1;
            }
        }
    }
}

/// The rows `sel` keeps of a flat column, `active` of them, as a column of their own: values (looked up in the
/// dictionary for a coded column) and levels compacted. Nested columns are not gathered.
/// `e` for the rows `sel` keeps, as a column of the batch's length that a fold reads at those rows. Under a sparse
/// selection only they evaluate, as DuckDB evaluates over its selection vector: the columns `e` reads are gathered to
/// them, and the results go back to their rows. A row `sel` drops holds no value then (NULL where `e` has NULLs).
fn evalSelected(ra: std.mem.Allocator, batch: *const filter_eval.Batch, lookup: []const ?usize, sel: *const Sel, e: expr_ast.Expr) !Column {
    const active = sel.count();
    if (active * 4 > batch.num_rows or sel.len != batch.num_rows) return expr_eval.evalExpr(ra, &batch.restrictedTo(sel), lookup, e);
    const refs = try ra.alloc(bool, lookup.len);
    @memset(refs, false);
    e.collectColumns(refs);
    const cols = try ra.dupe(Column, batch.cols);
    for (refs, lookup) |r, pos| if (r) if (pos) |p| {
        cols[p] = try gatherSelected(ra, batch.cols[p], sel, active);
    };
    const gathered: filter_eval.Batch = .{ .cols = cols, .num_rows = active, .expr_batch_rows = batch.expr_batch_rows };
    return switch (try expr_eval.evalExpr(ra, &gathered, lookup, e)) {
        inline else => |c, tag| blk: {
            if (c.max_rep > 0 or c.codes != null or c.unscaled != null) return error.UnsupportedAggType;
            const T = @TypeOf(c.values[0]);
            const values = try ra.alloc(T, batch.num_rows);
            const def: ?[]u32 = if (c.def_levels != null) try ra.alloc(u32, batch.num_rows) else null;
            if (def) |d| @memset(d, 0);
            var it = sel.iterator();
            var k: usize = 0;
            while (it.next()) |r| : (k += 1) {
                values[r] = c.values[k];
                if (def) |d| d[r] = c.def_levels.?[k];
            }
            var out = c;
            out.values = values;
            out.def_levels = def;
            break :blk @unionInit(Column, @tagName(tag), out);
        },
    };
}

pub fn gatherSelected(ra: std.mem.Allocator, col: Column, sel: *const Sel, active: usize) !Column {
    return switch (col) {
        inline else => |c, tag| blk: {
            if (c.max_rep > 0) return error.UnsupportedAggType;
            const T = @TypeOf(c.dict[0]);
            const vals = try ra.alloc(T, active);
            const dl: ?[]u32 = if (c.def_levels != null) try ra.alloc(u32, active) else null;
            const Ctx = struct { c: @TypeOf(c), vals: []T, dl: ?[]u32, j: usize = 0 };
            var ctx: Ctx = .{ .c = c, .vals = vals, .dl = dl };
            forEachActive(sel, sel.len, struct {
                fn f(x: *Ctx, r: usize) void {
                    const present = if (x.c.def_levels) |d| d[r] == x.c.max_def else true;
                    x.vals[x.j] = if (x.c.codes) |k|
                        (if (present) x.c.dict[k[r]] else std.mem.zeroes(T))
                    else
                        x.c.values[r];
                    if (x.dl) |d| d[x.j] = x.c.def_levels.?[r];
                    x.j += 1;
                }
            }.f, &ctx);
            std.debug.assert(ctx.j == active);
            // A decimal's exact values move with its rows (see `ColumnT.unscaled`), looked up like `values` when coded.
            const exact = if (c.codes != null) c.dict_unscaled else c.unscaled;
            const unscaled: ?filter_eval.Exact = if (exact) |u| switch (u) {
                // At the lane's own width, like `values` above.
                inline else => |uv, utag| blk2: {
                    const U = @TypeOf(uv[0]);
                    const out = try ra.alloc(U, active);
                    var j: usize = 0;
                    forEachActive(sel, sel.len, struct {
                        fn f(x: anytype, r: usize) void {
                            const present = if (x.c.def_levels) |d| d[r] == x.c.max_def else true;
                            x.out[x.j.*] = if (x.c.codes) |k| (if (present) x.u[k[r]] else 0) else x.u[r];
                            x.j.* += 1;
                        }
                    }.f, .{ .out = out, .u = uv, .j = &j, .c = c });
                    break :blk2 @unionInit(filter_eval.Exact, @tagName(utag), out);
                },
            } else null;
            break :blk @unionInit(Column, @tagName(tag), .{
                .values = vals,
                .def_levels = dl,
                .max_def = c.max_def,
                .has_nulls = c.has_nulls,
                .unscaled = unscaled,
            });
        },
    };
}

/// Values for a column that may hold only codes: gathered from the dictionary when they were never materialized.
pub fn materialize(ra: std.mem.Allocator, col: Column) !Column {
    return switch (col) {
        inline else => |c, tag| blk: {
            if (!c.codesOnly()) break :blk col;
            const T = @TypeOf(c.dict[0]);
            const codes = c.codes.?;
            const vals = try ra.alloc(T, codes.len);
            const d = c.dict;
            if (d.len == 0) {
                @memset(vals, std.mem.zeroes(T));
            } else for (vals, codes) |*v, k| {
                v.* = d[k];
            }
            if (c.def_levels) |dl| for (vals, dl) |*v, dv| {
                if (dv < c.max_def) v.* = std.mem.zeroes(T);
            };
            var out = c;
            out.values = vals;
            if (c.dict_unscaled) |du| {
                const u = try ra.alloc(i128, codes.len);
                if (d.len == 0) {
                    @memset(u, 0);
                } else for (u, codes) |*o, k| {
                    o.* = du.at(k);
                }
                if (c.def_levels) |dl| for (u, dl) |*o, dv| {
                    if (dv < c.max_def) o.* = 0;
                };
                out.unscaled = .{ .i128 = u };
            }
            break :blk @unionInit(Column, @tagName(tag), out);
        },
    };
}
