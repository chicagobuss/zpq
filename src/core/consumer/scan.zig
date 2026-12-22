const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const RowGroupArena = @import("../row_group_arena.zig").RowGroupArena;
const DecodeScratch = @import("../parquet/column.zig").DecodeScratch;
const builtin = @import("builtin");
const huge_pages = @import("../huge_pages.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const SliceScratch = @import("../parquet/page.zig").SliceScratch;
const thrift = @import("../thrift.zig");
const metadata = @import("../parquet/metadata.zig");
const column_types = @import("../parquet/column_types.zig");
const std = @import("std");
const schema = @import("../schema.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_eval = @import("../filter/eval.zig");
const filter_selection = @import("../filter/selection.zig");
const join_lookup = @import("../join/lookup.zig");
const expr_ast = @import("../expr/ast.zig");
const plan_facts = @import("../expr/plan_facts.zig");
const expr_eval = @import("../expr/eval.zig");
const expr_agg = @import("../expr/agg.zig");
const agg_coded = @import("../expr/agg_coded.zig");
const exact_tiles = @import("../expr/exact_tiles.zig");
const agg_dense = @import("../expr/agg_dense.zig");
const agg_plan = @import("../agg_plan.zig");
const partagg = @import("../partagg.zig");
const core_memory = @import("../memory.zig");
const column_mod = @import("../parquet/column.zig");
const page_mod = @import("../parquet/page.zig");
const decode_order = @import("../decode_order.zig");
const profile = @import("../../profile.zig");
const nowMonoNs = @import("../../clock.zig").monoNs;
const types = @import("types.zig");
const path_registry = @import("../path_registry.zig");
const AggRowGroup = types.AggRowGroup;
const Timings = types.Timings;
const selectedWindow = types.selectedWindow;
const enterChunk = types.enterChunk;
const isDecodeError = types.isDecodeError;
const decodeFailure = types.decodeFailure;
const setDecodeFailure = types.setDecodeFailure;
const resolveDecodeFailure = types.resolveDecodeFailure;
const target_module = @import("target.zig");
const AggTarget = target_module.AggTarget;
const RecordSink = target_module.RecordSink;
const workspace_module = @import("workspace.zig");
const AggWorkspace = workspace_module.AggWorkspace;
const admitWhole = workspace_module.admitWhole;
const dropRegion = workspace_module.dropRegion;
const refusedDraw = workspace_module.refusedDraw;
const cacheDictionary = workspace_module.cacheDictionary;
const budget_module = @import("budget.zig");
const DecodeBudget = budget_module.DecodeBudget;
const decodeEstimate = budget_module.decodeEstimate;
const decodeEstimateWithKeys = budget_module.decodeEstimateWithKeys;
const DecodeOptions = column_mod.DecodeOptions;
const SliceReader = @import("slice_reader.zig").SliceReader;
const Kept = @import("slice_reader.zig").Kept;
const poolOn = @import("pool.zig").poolOn;
const gatherRows = @import("output.zig").gatherRows;
const pruning = @import("pruning.zig");
const loadPageIndexes = pruning.loadPageIndexes;
const pruneFilterPages = pruning.pruneFilterPages;
const compactRows = pruning.compactRows;
const scan_plan = @import("plan.zig");
const payloadColumns = scan_plan.payloadColumns;
const adviseGated = scan_plan.adviseGated;
const plainValueEncodings = scan_plan.plainValueEncodings;
const streamByteArray = scan_plan.streamByteArray;
const streamWindowRows = scan_plan.streamWindowRows;
const fusion = scan_plan.fusion;
const GatedFilter = scan_plan.GatedFilter;
const foldWantsCodes = scan_plan.foldWantsCodes;
const flatGroupKey = scan_plan.flatGroupKey;
const keyCodesCheaper = scan_plan.keyCodesCheaper;
const columnFeedsFold = scan_plan.columnFeedsFold;
const plainLengthColumn = scan_plan.plainLengthColumn;
const ChunkDecoder = scan_plan.ChunkDecoder;
const sliceRows = scan_plan.sliceRows;
const planCodeUses = scan_plan.planCodeUses;
const mark = scan_plan.mark;

/// `.selected` with a partial mask gathers every column into ascending window indexes and emits those rows.
/// A column that cannot be gathered (nested, histogram, levels-only) keeps the mask and `input_rows` null.
fn emitRecords(
    arena: std.mem.Allocator,
    records: *const RecordSink,
    batch: *const filter_eval.Batch,
    sel: *const filter_selection.SelectionVector,
    input_base: u64,
    legacy_offset: usize,
    lookup: []const ?usize,
) !void {
    const kept = sel.count();
    if (records.* != .selected or !records.selected.gather_partial or
        kept == batch.num_rows or batch.num_rows > std.math.maxInt(u32))
    {
        const window = try selectedWindow(batch, sel, input_base, null, batch.num_rows);
        return records.emit(window, lookup, legacy_offset, sel);
    }
    const rows = try arena.alloc(u32, kept);
    var w: usize = 0;
    for (0..sel.len) |i| if (sel.isActive(i)) {
        rows[w] = @intCast(i);
        w += 1;
    };
    const cols = try arena.alloc(filter_eval.Batch.Column, batch.cols.len);
    for (batch.cols, cols) |c, *o| {
        o.* = (try gatherRows(arena, c, sel, kept)) orelse {
            const window = try selectedWindow(batch, sel, input_base, null, batch.num_rows);
            return records.emit(window, lookup, legacy_offset, sel);
        };
    }
    const gathered: filter_eval.Batch = .{ .cols = cols, .num_rows = kept };
    const window = try selectedWindow(&gathered, null, input_base, rows, batch.num_rows);
    var ones = try filter_selection.SelectionVector.init(arena, kept);
    return records.emit(window, lookup, legacy_offset, &ones);
}

/// Folds decoded or computed rows into a group table, a chunk at a time: by dictionary code where that serves
/// (`agg_coded`), else row by row. The fields hold for every chunk of one worker; `fold` takes what changes.
///
/// Float sums and averages, `string_agg` and `arg_min`/`arg_max` depend on the order partial tables merge in. Where
/// `orderSensitive(calls)` (scan/plan.zig), the caller gives each block of chunks its own table and merges them in
/// block order, as `BlockMerge` does for the scan. Float sums also depend on where chunks are cut: cut them the same
/// way at every thread count, at multiples of 64 rows.
pub const ChunkFold = struct {
    /// Owns what outlives a chunk: string min/max winners and the like.
    gpa: std.mem.Allocator,
    table: *expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    /// Where `fold`'s `cols` holds each leaf column the keys and calls name.
    lookup: []const ?usize,
    /// The leaf columns the keys and calls read (`agg_plan.consumedColumns`); `lookup` may have entries past them. Null
    /// works them out again for each chunk.
    consumed: ?[]const bool = null,
    /// Charged for a wide product of coded keys. Null sends such a product to the row path.
    budget: ?*DecodeBudget,
    /// Without a `winner_charge`, string min/max winners and distinct sketches escape the memory limit.
    context: expr_agg.FoldContext,
    expr_batch_rows: ?usize = null,
    /// Whether to group by code first. Only where the order chunks evaluate in cannot change the error a query
    /// reports: where `chunksKeepErrors(calls, keys)`.
    try_coded: bool,
    /// Whether the row path may gather a sparse selection first (`foldGroupedBatch`).
    may_gather: bool = true,

    /// Fold the rows of `cols` that `sel` keeps. Returns whether they grouped by code. After an error the table may
    /// hold part of the chunk.
    ///
    /// Row `r` first appears at `first_pos + r`, which orders the groups: the chunks' ranges must not overlap, and
    /// must rise in input order. A join's chunk can hold more rows than the probe rows it came from, so a probe
    /// row's own position is not enough.
    ///
    /// Only the columns the keys and calls read are looked at; any other entry of `cols` may be an empty placeholder.
    /// A sketch table clears bits of `sel`. Everything allocated on `scratch` may go once this returns.
    pub fn fold(
        f: ChunkFold,
        scratch: std.mem.Allocator,
        cols: []const filter_eval.Batch.Column,
        num_rows: usize,
        sel: *filter_selection.SelectionVector,
        first_pos: u64,
    ) !bool {
        // Coding and materializing replace columns with `scratch` memory: in a copy, so the caller's never dangle.
        const consumed = f.consumed orelse try agg_plan.consumedColumns(scratch, f.calls, f.keys, f.lookup.len);
        var own: std.ArrayList(filter_eval.Batch.Column) = try .initCapacity(scratch, cols.len);
        const lookup = try scratch.alloc(?usize, f.lookup.len);
        for (f.lookup, lookup, 0..) |from, *to, ci| {
            to.* = null;
            if (ci < consumed.len and consumed[ci]) if (from) |pos| {
                to.* = own.items.len;
                try own.append(scratch, cols[pos]);
            };
        }
        const batch: filter_eval.Batch = .{
            .cols = own.items,
            .num_rows = num_rows,
            .expr_batch_rows = f.expr_batch_rows,
        };
        if (f.try_coded) {
            try agg_coded.codePlainKeys(scratch, f.keys, own.items, lookup);
            if (try agg_coded.groupedCodedWithContext(
                scratch,
                f.gpa,
                f.calls,
                f.keys,
                f.table,
                first_pos,
                &batch,
                lookup,
                sel,
                f.budget,
                null,
                f.context,
            )) return true;
        }
        // A refused dictionary product may leave one key coded and another PLAIN. The ordinary key
        // resolver reads value lanes, so materialize before crossing that fallback boundary.
        for (own.items) |*col| col.* = try agg_coded.materialize(scratch, col.*);
        try foldGroupedRows(
            scratch,
            f.gpa,
            f.table,
            f.calls,
            f.keys,
            &batch,
            lookup,
            sel,
            first_pos,
            f.context,
            f.may_gather,
        );
        return false;
    }
};

/// `foldGroupedBatch` over `batch`'s values: the keys evaluated, and resolved by a resolver of this batch alone, whose
/// memo points into `arena`.
fn foldGroupedRows(
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    table: *expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *filter_selection.SelectionVector,
    pos: u64,
    ctx: expr_agg.FoldContext,
    may_gather: bool,
) !void {
    const key_cols = try arena.alloc(filter_eval.Batch.Column, keys.len);
    const keyed = batch.restrictedTo(sel);
    for (keys, key_cols) |k, *kc| kc.* = try expr_eval.evalGroupKeyExpr(arena, &keyed, lookup, k);
    const ids = try arena.alloc(u32, batch.num_rows);
    @memset(ids, 0);
    var resolver = expr_agg.GroupKeyResolver.init(key_cols);
    defer resolver.deinit(arena);
    try foldGroupedBatch(arena, gpa, &resolver, table, calls, key_cols, batch, lookup, sel, ids, pos, ctx, may_gather);
}

/// Group keys and aggregates over the rows `sel` kept. A sparse selection is gathered first, so `resolveBatch`
/// walks survivors and each group's first row stays the original ordinal (`pos + ordinals[i]`). A sketch clears
/// the caller's selection as it counts, which a gathered copy would not, so that path keeps the mask.
pub fn foldGroupedBatch(
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    resolver: *expr_agg.GroupKeyResolver,
    table: *expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    key_cols: []const filter_eval.Batch.Column,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *filter_selection.SelectionVector,
    ids: []u32,
    pos: u64,
    ctx: expr_agg.FoldContext,
    /// Whether a sparse selection may be gathered first; false folds under the mask (the caller judged the gather
    /// would write more than the masked fold reads past it).
    may_gather: bool,
) !void {
    path_registry.note(.hash_group_by);
    const kept = sel.count();
    if (may_gather and table.sketch == null and kept != sel.len and sel.len <= std.math.maxInt(u32)) {
        if (try gatherUnder(arena, batch.cols, key_cols, sel, kept, ctx.ordinals)) |g| {
            try resolver.resolveBatch(arena, table, g.key_cols, calls, pos, &g.sel, ids, g.ordinals);
            if (!table.countOnly()) for (calls, 0..) |_, i| {
                try expr_agg.updateTableGroupedWithContext(arena, gpa, table, ids, i, calls, &g.batch, lookup, &g.sel, ctx);
            };
            return;
        }
    }
    try resolver.resolveBatch(arena, table, key_cols, calls, pos, sel, ids, ctx.ordinals);
    try expr_agg.sinkSketchRows(table, ids, sel);
    if (!table.countOnly()) for (calls, 0..) |_, i| {
        try expr_agg.updateTableGroupedWithContext(arena, gpa, table, ids, i, calls, batch, lookup, sel, ctx);
    };
}

const GatheredFold = struct {
    key_cols: []filter_eval.Batch.Column,
    batch: filter_eval.Batch,
    sel: filter_selection.SelectionVector,
    ordinals: []u32,
};

fn gatherUnder(
    arena: std.mem.Allocator,
    cols: []const filter_eval.Batch.Column,
    key_cols: []const filter_eval.Batch.Column,
    sel: *const filter_selection.SelectionVector,
    kept: usize,
    ordinals: ?[]const u32,
) !?GatheredFold {
    const rows = try arena.alloc(u32, kept);
    var w: usize = 0;
    for (0..sel.len) |i| if (sel.isActive(i)) {
        rows[w] = if (ordinals) |ords| ords[i] else @intCast(i);
        w += 1;
    };
    const out_cols = try arena.alloc(filter_eval.Batch.Column, cols.len);
    for (cols, out_cols) |c, *o| o.* = (try gatherRows(arena, c, sel, kept)) orelse return null;
    const out_keys = try arena.alloc(filter_eval.Batch.Column, key_cols.len);
    for (key_cols, out_keys) |c, *o| o.* = (try gatherRows(arena, c, sel, kept)) orelse return null;
    return .{
        .key_cols = out_keys,
        .batch = .{ .cols = out_cols, .num_rows = kept },
        .sel = try filter_selection.SelectionVector.init(arena, kept),
        .ordinals = rows,
    };
}

/// A window of `sel`, rows `[lo, lo + n)`, as its own selection. Bits past `n` stay clear.
fn selWindow(
    a: std.mem.Allocator,
    sel: *const filter_selection.SelectionVector,
    lo: usize,
    n: usize,
) !filter_selection.SelectionVector {
    var w = try filter_selection.SelectionVector.init(a, n);
    var copied: usize = 0;
    while (copied < n) {
        const src_bit = lo + copied;
        const src_word = sel.mask[src_bit / 64];
        const sshift: u6 = @intCast(src_bit % 64);
        const dshift: u6 = @intCast(copied % 64);
        var take = @min(n - copied, @as(usize, 64) - sshift);
        take = @min(take, @as(usize, 64) - dshift);
        const di = copied / 64;
        if (take == 64) {
            w.mask[di] = src_word;
        } else {
            const mask = (@as(u64, 1) << @as(u6, @intCast(take))) - 1;
            const bits = (src_word >> sshift) & mask;
            w.mask[di] = (w.mask[di] & ~(mask << dshift)) | (bits << dshift);
        }
        copied += take;
    }
    return w;
}

fn sliceColumn(col: filter_eval.Batch.Column, lo: usize, n: usize) filter_eval.Batch.Column {
    return switch (col) {
        inline else => |c, tag| blk: {
            var o = c;
            if (c.codes) |codes| if (codes.len >= lo + n) {
                o.codes = codes[lo..][0..n];
            };
            if (c.values.len >= lo + n) o.values = c.values[lo..][0..n];
            if (c.def_levels) |dl| if (dl.len >= lo + n) {
                o.def_levels = dl[lo..][0..n];
            };
            if (c.rep_levels) |rl| if (rl.len >= lo + n) {
                o.rep_levels = rl[lo..][0..n];
            };
            if (c.byte_lengths) |lens| {
                if (lens.len >= lo + n) o.byte_lengths = lens[lo..][0..n];
            }
            if (c.unscaled) |u| o.unscaled = switch (u) {
                .i32 => |v| if (v.len >= lo + n) .{ .i32 = v[lo..][0..n] } else u,
                .i64 => |v| if (v.len >= lo + n) .{ .i64 = v[lo..][0..n] } else u,
                .i128 => |v| if (v.len >= lo + n) .{ .i128 = v[lo..][0..n] } else u,
            };
            if (o.levels_only_rows != null) o.levels_only_rows = n;
            break :blk @unionInit(filter_eval.Batch.Column, @tagName(tag), o);
        },
    };
}

/// Hash of the key `row` would be stored under, matching `GroupTable.routeHash` after insert.
fn routeRowHash(
    ra: std.mem.Allocator,
    scratch: *std.ArrayList(u8),
    table: *const expr_agg.GroupTable,
    key_cols: []const filter_eval.Batch.Column,
    row: usize,
) !u64 {
    if (table.fixed_stride != 0) {
        var image: [32]u8 = undefined;
        if (expr_agg.packFixedKey(key_cols, row, &image)) |nb| if (nb == table.fixed_stride) {
            return table.hashRoute(image[0..nb]);
        };
    }
    try expr_agg.serializeRowKey(scratch, ra, key_cols, row);
    return table.hashRoute(scratch.items);
}

fn insertRow(
    ra: std.mem.Allocator,
    scratch: *std.ArrayList(u8),
    table: *expr_agg.GroupTable,
    key_cols: []const filter_eval.Batch.Column,
    row: usize,
    calls: []const expr_agg.AggCall,
    pos: u64,
) !u32 {
    if (table.fixed_stride != 0) {
        var image: [32]u8 = undefined;
        if (expr_agg.packFixedKey(key_cols, row, &image)) |nb| if (nb == table.fixed_stride) {
            return table.getOrInsertFixed(image[0..nb], calls, pos + row);
        };
    }
    try expr_agg.serializeRowKey(scratch, ra, key_cols, row);
    return table.getOrInsert(scratch.items, calls, pos + row);
}

/// Abandoned pre-aggregation: each row appended to this worker's run for its key's partition.
fn scatterGrouped(
    ra: std.mem.Allocator,
    values: std.mem.Allocator,
    gpa: std.mem.Allocator,
    g: @FieldType(AggTarget, "grouped"),
    part: *partagg.PartAgg,
    local: *partagg.Local,
    cols: []filter_eval.Batch.Column,
    lookup: []const ?usize,
    win_sel: *const filter_selection.SelectionVector,
    consumed: []const bool,
    prepared_values: *bool,
    pos: u64,
    off: usize,
    n: usize,
    ctx: expr_agg.FoldContext,
) !void {
    path_registry.note(.hash_group_by);
    if (!prepared_values.*) {
        for (lookup, 0..) |at, ci| if (at) |p| if (ci < consumed.len and consumed[ci]) {
            cols[p] = try agg_coded.materialize(values, cols[p]);
        };
        prepared_values.* = true;
    }
    const win_cols = try ra.alloc(filter_eval.Batch.Column, cols.len);
    for (cols, win_cols) |c, *o| o.* = sliceColumn(c, off, n);
    var win: filter_eval.Batch = .{ .cols = win_cols, .num_rows = n };
    const key_cols = try ra.alloc(filter_eval.Batch.Column, g.keys.len);
    const keyed = win.restrictedTo(win_sel);
    for (g.keys, key_cols) |k, *kc| kc.* = try expr_eval.evalGroupKeyExpr(ra, &keyed, lookup, k);

    const which = try ra.alloc(u16, n);
    var counts: [partagg.n_parts]u32 = @splat(0);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(ra);
    for (0..n) |r| {
        if (!win_sel.isActive(r)) continue;
        const h = try routeRowHash(ra, &scratch, g.table, key_cols, r);
        const p: u16 = @intCast(part.indexOf(h));
        which[r] = p;
        counts[p] += 1;
    }
    var start: [partagg.n_parts + 1]u32 = undefined;
    start[0] = 0;
    for (0..partagg.n_parts) |p| start[p + 1] = start[p] + counts[p];
    const order = try ra.alloc(u32, start[partagg.n_parts]);
    var at = start;
    for (0..n) |r| {
        if (!win_sel.isActive(r)) continue;
        const p = which[r];
        order[at[p]] = @intCast(r);
        at[p] += 1;
    }
    const ids = try ra.alloc(u32, n);
    var preps = try expr_agg.prepareGrouped(ra, g.calls, &win, lookup, win_sel);
    defer preps.deinit();
    if (!part.usesRuns(local)) {
        for (part.parts, 0..) |*pt, p| {
            const lo = start[p];
            const hi = start[p + 1];
            if (lo == hi) continue;
            partagg.PartAgg.lock(pt);
            defer partagg.PartAgg.unlock(pt);
            for (order[lo..hi]) |r| ids[r] = try insertRow(ra, &scratch, &pt.table, key_cols, r, g.calls, pos);
            try preps.foldWithContext(gpa, pt.table.accumulators.items, ids, order[lo..hi], g.calls, if (pt.table.compact.stride != 0) &pt.table.compact else null, ctx);
        }
        return;
    }
    const runs = local.runs.?;
    for (runs, 0..) |*run, p| {
        const lo = start[p];
        const hi = start[p + 1];
        if (lo == hi) continue;
        for (order[lo..hi]) |r| {
            var image: [32]u8 = undefined;
            const key = try storedRowKey(ra, &scratch, g.table, key_cols, r, &image);
            ids[r] = @intCast(try part.append(run, key, pos + r));
        }
        try preps.foldWithContext(gpa, run.accs.items, ids, order[lo..hi], g.calls, if (run.compact.stride != 0) &run.compact else null, ctx);
    }
}

/// The key `row` would be stored under in `table`: its fixed image, or its serialized bytes in `scratch`.
fn storedRowKey(
    ra: std.mem.Allocator,
    scratch: *std.ArrayList(u8),
    table: *const expr_agg.GroupTable,
    key_cols: []const filter_eval.Batch.Column,
    row: usize,
    image: *[32]u8,
) ![]const u8 {
    if (table.fixed_stride != 0) {
        if (expr_agg.packFixedKey(key_cols, row, image)) |nb| if (nb == table.fixed_stride) return image[0..nb];
    }
    try expr_agg.serializeRowKey(scratch, ra, key_cols, row);
    if (table.fixed_stride == 0) return scratch.items;
    return expr_agg.fixedImage(table.fixed_stride, scratch.items, image) orelse error.BadGroupKey;
}

/// Fold `cols` through the worker's local table in windows, flushing into `g.part` when the local table fills or
/// stops reducing. One window is what `groupedCoded` or the row path already know how to fold.
fn foldGroupedWindows(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    target: AggTarget,
    cols: []filter_eval.Batch.Column,
    lookup: []const ?usize,
    sel: *const filter_selection.SelectionVector,
    consumed: []const bool,
    encoded: bool,
    expr_batch_rows: ?usize,
    /// Charged for a coded composite space past the free one, as the whole-row-group fold is.
    budget: ?*DecodeBudget,
    /// The region `ra` allocates from, if it does.
    region: ?*huge_pages.Region,
    ctx: expr_agg.FoldContext,
) !void {
    const g = switch (target) {
        .grouped => |grouped| grouped,
        .scalar => return,
    };
    const part = g.part orelse return;
    const local = g.local orelse return;
    // An armed worker folds a batch the coded path takes whole, as the plain fold does: in windows, each would
    // resolve again nearly every code of a large dictionary.
    if (local.armed and encoded and sel.len > 0) {
        const whole: filter_eval.Batch = .{ .cols = cols, .num_rows = sel.len, .expr_batch_rows = expr_batch_rows };
        if (try agg_coded.groupedCodedWithContext(ra, gpa, g.calls, g.keys, g.table, g.pos_base, &whole, lookup, sel, budget, region, ctx)) {
            try part.pump(local, g.table, @intCast(sel.count()));
            return;
        }
    }
    // Group tables/runs own their keys and states. Only decoded columns survive a window: otherwise routing,
    // selection and expression scratch accumulates across the row group beside the prepaid run ceiling.
    var window = RowGroupArena.init(ra);
    defer window.deinit();
    var prepared_values = false;
    var off: usize = 0;
    while (off < sel.len) {
        window.nextRowGroup();
        const wa = window.allocator();
        if (part.needsFlush(local, g.table)) try part.pump(local, g.table, 0);
        const n = part.nextSpan(local, g.table, sel.len - off);
        if (n == 0) break;
        var win_sel = try selWindow(wa, sel, off, n);
        defer win_sel.deinit();
        const pos = g.pos_base + @as(u64, @intCast(off));
        // A local table that is not reducing the rows is pure overhead: hash each key once, straight into its
        // partition.
        if (local.abandoned) {
            try scatterGrouped(wa, ra, gpa, g, part, local, cols, lookup, &win_sel, consumed, &prepared_values, pos, off, n, ctx);
            off += n;
            continue;
        }
        if (!prepared_values and encoded) {
            const win_cols = try wa.alloc(filter_eval.Batch.Column, cols.len);
            for (cols, win_cols) |c, *o| o.* = sliceColumn(c, off, n);
            const win: filter_eval.Batch = .{ .cols = win_cols, .num_rows = n, .expr_batch_rows = expr_batch_rows };
            if (try agg_coded.groupedCodedWithContext(wa, gpa, g.calls, g.keys, g.table, pos, &win, lookup, &win_sel, budget, region, ctx)) {
                try part.pump(local, g.table, @intCast(win_sel.count()));
                off += n;
                continue;
            }
        }
        if (!prepared_values) {
            for (lookup, 0..) |at, ci| if (at) |p| if (ci < consumed.len and consumed[ci]) {
                cols[p] = try agg_coded.materialize(ra, cols[p]);
            };
            prepared_values = true;
        }
        const win_cols = try wa.alloc(filter_eval.Batch.Column, cols.len);
        for (cols, win_cols) |c, *o| o.* = sliceColumn(c, off, n);
        const win: filter_eval.Batch = .{ .cols = win_cols, .num_rows = n };
        try foldGroupedRows(wa, gpa, g.table, g.calls, g.keys, &win, lookup, &win_sel, pos, ctx, true);
        try part.pump(local, g.table, @intCast(win_sel.count()));
        off += n;
    }
}

/// Per-RG aggregator update. Answers what statistics can, then decodes
/// the columns the rest read, applies the outer filter, and folds the
/// surviving rows into `target` (each aggregate's own
/// `FILTER (WHERE ...)` composed in).
///
/// No sink writes, no offset advancement, no RGOut. Aggregates produce
/// nothing per-RG — only at end-of-scan, when the caller finalizes
/// `target`'s accumulators.
///
/// `gpa` owns what outlives the row group: string min/max winners and
/// group-table entries.
/// Returns the rows the outer filter kept (every row without one), for the summary's `rows_matched`.
pub fn scanRGForAgg(
    gpa: std.mem.Allocator,
    in_group: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
) !u64 {
    var in = in_group;
    in.fuse = !(if (ws.scratch.slice) |pool| pool.fusion_declined else false);
    // Paths noted below on this thread are this row group's (`path_registry.drain`).
    _ = path_registry.drain();
    defer ws.timings.paths.merge(path_registry.drain());
    var execution = ws;
    // A join the slices cannot take publishes on the whole-row-group decode alone.
    const join = join_lookup.inFilter(in.filter);
    if (join and !joinSliceable(target)) {
        execution.auto_decode_batches = false;
        execution.decode_batch_rows = 0;
    }
    if (execution.auto_decode_batches and ws.decode_batch_rows == 0 and ws.expr_batch_rows != 0 and
        (join or target != .grouped or exactTileTarget(in, target) or (decode_options.encoded and
            target.grouped.part == null and target.grouped.records == null)))
        execution.decode_batch_rows = automaticCacheRows(in, target, ws.scan_workers) catch 0;
    if (ws.defer_decode_errors) return scanRGForAggSpecialized(gpa, in, stats, decode_options, target, execution);
    return scanRGForAggSpecialized(gpa, in, stats, decode_options, target, execution) catch |err| {
        if (!isDecodeError(err)) return err;
        const site = decodeFailure() orelse return err;
        const failure = canonicalDecodeFailure(
            ws.charged orelse gpa,
            in,
            decode_options,
            target.calls(),
            target == .scalar,
            .{ .err = err, .site = site },
        );
        setDecodeFailure(failure.site);
        return failure.err;
    };
}

/// Error-only work, after releasing the failed scan's arenas. All allocations use the caller's bounded, charged
/// allocator. Resource failure ends the probe with its best confirmed decode error; it never becomes the diagnostic.
pub fn canonicalDecodeFailure(
    a: std.mem.Allocator,
    in: AggRowGroup,
    options: DecodeOptions,
    calls: []const expr_agg.AggCall,
    scalar: bool,
    original: decode_order.Failure,
) decode_order.Failure {
    return (probeDecodeFailure(a, in, options, calls, scalar) catch null) orelse original;
}

/// Probe one full-projection row group. Valid groups contribute no failure; refusal contributes no evidence.
pub fn probeDecodeFailure(
    a: std.mem.Allocator,
    in: AggRowGroup,
    options: DecodeOptions,
    calls: []const expr_agg.AggCall,
    scalar: bool,
) !?decode_order.Failure {
    var planning = std.heap.ArenaAllocator.init(a);
    defer planning.deinit();
    const pa = planning.allocator();
    var check_in = in;
    check_in.read = in.error_read orelse in.read;
    if (in.error_ranks) |rank| check_in.error_order = try rank.make(rank.ctx, pa, check_in.read.len);
    const only = try pa.alloc(bool, check_in.read.len);
    @memset(only, false);
    if (scalar) {
        const target: AggTarget = .{ .scalar = .{ .calls = calls, .accumulators = &.{} } };
        const uses = try planCodeUses(pa, check_in, target);
        for (only, 0..) |*v, ci| v.* = uses.levels[ci] and !uses.code[ci] and !uses.value[ci];
    }
    return decode_order.probe(SliceReader, isDecodeError, a, check_in, options, only);
}

fn cacheExpressionsSafe(target: AggTarget) bool {
    return chunksKeepErrors(target.calls(), if (target == .grouped) target.grouped.keys else &.{});
}

// Checked arithmetic keeps its expression-major error order. A forced cache window may change only when
// fault-free expressions are evaluated; memory-driven slicing otherwise retains its existing admission.
/// Whether folding in chunks, by code or by row, cannot change which error a query reports: no key or argument is
/// DECIMAL, unsigned 64-bit or checked arithmetic.
pub fn chunksKeepErrors(calls: []const expr_agg.AggCall, keys: []const expr_ast.Expr) bool {
    for (calls) |call| if (call.arg) |arg| if (!faultFree(arg)) return false;
    for (keys) |key| if (!faultFree(key)) return false;
    return true;
}

fn faultFree(e: expr_ast.Expr) bool {
    if (e == .col_ref) return !e.col_ref.unsigned_64 and e.col_ref.expr_type != .dec;
    return plan_facts.floatTreeSafe(e);
}

fn cacheFilterNodes(f: filter_ast.Filter) usize {
    return switch (f) {
        .and_filter, .or_filter => |c| blk: {
            var n: usize = 1;
            for (c.children) |child| n +|= cacheFilterNodes(child);
            break :blk n;
        },
        else => 1,
    };
}

fn cacheExpandedTreeBytes(e: expr_ast.Expr) usize {
    return switch (e) {
        .binop => |b| 12 +| cacheExpandedTreeBytes(b.left.*) +| cacheExpandedTreeBytes(b.right.*),
        .literal => 8,
        else => 16,
    };
}

fn wholeFloatTreeBytes(e: expr_ast.Expr) usize {
    return switch (e) {
        .binop => |b| 12 +| wholeFloatTreeBytes(b.left.*) +| wholeFloatTreeBytes(b.right.*),
        .literal => 8,
        .col_ref => |c| if (c.physical_type == .FLOAT) 8 else 0,
        else => 0,
    };
}

/// Admit only computed fault-free float trees. Decoded inputs, all DAG results, key codes, selection and group
/// IDs share the stable L2 worker budget; pages/dictionaries use the decoder's separate bounded buffers.
pub fn automaticCacheRows(in: AggRowGroup, target: AggTarget, workers: usize) !usize {
    // These sizes are the stored types', which a settled column's values outgrow as they widen.
    if (column_types.converted(in.meta, in.read)) return 0;
    const join = join_lookup.inFilter(in.filter);
    if (exactTileTarget(in, target)) return if (join) 0 else exactTileRows(in, target);
    var computed = false;
    for (target.calls()) |call| {
        if (call.where != null or call.func == .count_distinct or call.result == .bytes) return 0;
        if (call.arg) |arg| {
            computed = computed or arg == .binop;
            if (arg == .col_ref and (arg.col_ref.unsigned_64 or arg.col_ref.expr_type == .dec)) return 0;
        }
    }
    if (!computed or !cacheExpressionsSafe(target)) return 0;
    if (target == .grouped) for (target.grouped.keys) |key| {
        if (key != .col_ref or key.col_ref.unsigned_64 or key.col_ref.expr_type == .dec) return 0;
    };
    // Planned on the stack, once per row group: an arena on the query's allocator maps and unmaps a page each time,
    // and an unmap stalls a cold reader pinning its window (both take the address space's lock). A schema too wide
    // for the buffer declines the slices, like any other refusal here.
    var buf: [32 << 10]u8 = undefined;
    var planning = std.heap.FixedBufferAllocator.init(&buf);
    const a = planning.allocator();
    const lookup = try a.alloc(?usize, in.meta.schema.items.len);
    @memset(lookup, null);
    var cols: std.ArrayList(filter_eval.Batch.Column) = .empty;
    var copied_bytes: usize = 0;
    var fixed_keys: usize = 0;
    var whole_values: usize = 0;
    var largest_chunk: usize = 0;
    var build_lanes: usize = 0;
    for (in.read, 0..) |needed, ci| {
        if (!needed) continue;
        // A join's build column has no chunk: the lookup publishes a slot, a code and a value for each row.
        if (ci >= in.rg.columns.items.len) {
            build_lanes += 16;
            continue;
        }
        if (!SliceReader.supports(in.rg, in.meta, ci)) return 0;
        const cm = in.rg.columns.items[ci].meta_data orelse return 0;
        const n: usize = @intCast(@max(0, cm.num_values));
        const dictionary = cacheDictionary(in, ci);
        const lane: usize = if (dictionary != null) 4 else switch (cm.type) {
            .INT32, .FLOAT => 4,
            .BOOLEAN => 1,
            else => 8,
        };
        whole_values +|= n *| lane;
        if (in.meta.storedLevels(cm.path_in_schema.items).max_def > 0)
            whole_values +|= if (dictionary != null) n / 8 +| 8 else n *| 4;
        largest_chunk = @max(largest_chunk, @as(usize, @intCast(@max(0, cm.total_uncompressed_size))));
        if (in.meta.settledSchema(cm.path_in_schema.items)) |se|
            if (decimal_mod.exactKind(&se) != null) return 0;
        switch (cm.type) {
            .BYTE_ARRAY => {
                const d = dictionary orelse return 0;
                // decodeBytes can copy the same dictionary string on every row. Its entire encoded dictionary
                // bounds one string's width, even when compression makes a footer's per-row estimate tiny.
                copied_bytes +|= d.bytes;
                fixed_keys +|= d.bytes +| d.entries *| @sizeOf([]const u8);
            },
            .FIXED_LEN_BYTE_ARRAY, .INT96 => return 0,
            else => {},
        }
        lookup[ci] = cols.items.len;
        // FloatPlan inspects lane types and layouts before decoding; other input lanes are counted below.
        const col: filter_eval.Batch.Column = switch (cm.type) {
            .FLOAT => .{ .f32 = .{ .values = &.{} } },
            .DOUBLE => .{ .f64 = .{ .values = &.{} } },
            else => .{ .i64 = .{ .values = &.{} } },
        };
        try cols.append(a, col);
    }
    const batch: filter_eval.Batch = .{ .cols = cols.items, .num_rows = 0 };
    var plan: expr_eval.FloatPlan = .{};
    for (target.calls()) |*call| if (call.arg) |*arg| if (arg.* != .col_ref) {
        _ = (try plan.add(a, &batch, lookup, arg)) orelse return 0;
    };
    const rows: usize = @intCast(@max(0, in.rg.num_rows));
    if (rows == 0) return 0;
    const grouped = target == .grouped;
    const whole_dictionaries = fixed_keys;
    var space: usize = 1;
    // A join's keys are its lookups' codes or slots: no dictionary of the row group's bounds their table.
    if (grouped and !join) for (target.grouped.keys) |key| {
        const d = cacheDictionary(in, key.col_ref.col_idx) orelse return 0;
        fixed_keys +|= agg_coded.plainKeyScratchBytes(d.entries) orelse return 0;
        space *|= d.entries +| 1;
    };
    const inputs = std.math.divCeil(usize, decodeEstimate(in, in.read, &.{}, grouped), rows) catch return 0;
    const key_bytes = if (grouped) 4 * target.grouped.keys.len else 0;
    // Counting the DAG's borrowed input lanes again is conservative and reserves room for widening and key scratch.
    var widened: usize = 0;
    for (target.calls()) |call| if (call.arg) |arg| if (arg == .col_ref and
        (arg.col_ref.physical_type == .INT32 or arg.col_ref.physical_type == .FLOAT))
    {
        widened +|= 8;
    };
    const masks = target.calls().len +| if (in.filter) |f| cacheFilterNodes(f) else @as(usize, 0);
    // A window with only NULL keys can decline recoding. Its general fold must fit too, even without CSE.
    var expanded: usize = 8;
    if (grouped) for (target.calls()) |call| if (call.arg) |arg| {
        if (arg != .col_ref) expanded +|= cacheExpandedTreeBytes(arg);
    };
    const live = inputs +| build_lanes +| @max(plan.liveBytesPerRow(), expanded) +| key_bytes +| copied_bytes +|
        widened +| masks;
    const group_state = if (grouped) space *| (64 +| target.grouped.keys.len *| 32 +|
        target.calls().len *| (2 * @sizeOf(expr_agg.Accumulator) + 32) +| copied_bytes) else 0;
    const fixed = fixed_keys +| group_state +|
        (plan.nodes.items.len + cols.items.len) * @sizeOf(filter_eval.Batch.Column) +|
        in.meta.schema.items.len *| @sizeOf(?usize) *| (3 + if (grouped) target.grouped.keys.len else @as(usize, 0)) +|
        target.calls().len * @sizeOf(expr_agg.Accumulator);
    const cap = expr_eval.floatBatchRows(live, fixed, null);
    // Whole vectors are often cheaper while their hot state fits in L3. This is a cost estimate, independent of
    // the conservative L2 bound above: dictionary codes/presence, values/levels, one page and aggregate scratch.
    const l3 = @import("../hw.zig").l3BytesPerActiveWorkerOrDefault(workers);
    if (l3 != 0) {
        var whole = whole_values +| rows *| build_lanes +| largest_chunk +| rows / 8 +| whole_dictionaries +|
            group_state;
        if (grouped) {
            whole +|= rows *| 4 +| plan.liveBytesPerRow() *|
                expr_eval.floatBatchRows(plan.liveBytesPerRow(), group_state, null);
        } else for (target.calls()) |call| if (call.arg) |arg| {
            if (arg != .col_ref) whole +|= rows *| wholeFloatTreeBytes(arg);
        };
        if (whole <= l3) return 0;
    }
    return if (cap != 0 and cap < rows) cap else 0;
}

/// Whether the row group's exact DECIMAL aggregates can fold a decode tile at a time (`exact_tiles`). The table must
/// be one the tiles can add finished sums to: not recorded, dense, sketched, discovering or compact, and a
/// partitioned worker's still its local table rather than its runs.
fn exactTileTarget(in: AggRowGroup, target: AggTarget) bool {
    if (in.subgroup != null) return false;
    switch (target) {
        .scalar => |s| return exact_tiles.admits(s.calls, &.{}),
        .grouped => |g| {
            if (!exact_tiles.admits(g.calls, g.keys)) return false;
            if (g.records != null or g.dense != null) return false;
            if (g.part != null and (g.local == null or g.local.?.abandoned)) return false;
            if (g.table.discovery != null or g.table.sketch != null) return false;
            return !g.table.countOnly();
        },
    }
}

/// Tile rows for the exact fold: what a row of the columns it decodes takes (a code, a 64-bit value, levels), the
/// composite and selection, within three quarters of the worker's L2 share. The windows over a tile are L1-sized
/// and fixed, so they are not per row.
fn exactTileRows(in: AggRowGroup, target: AggTarget) usize {
    const l2 = @import("../hw.zig").l2BytesPerWorkerOrDefault();
    var per_row: usize = 4 + 1; // composite, selection
    if (target == .grouped and target.grouped.keys.len > 1) per_row += 4;
    for (in.read, 0..) |needed, ci| {
        if (!needed or ci >= in.rg.columns.items.len) continue;
        const cm = in.rg.columns.items[ci].meta_data orelse return 0;
        per_row += if (cm.dictionary_page_offset != null) 4 else switch (cm.type) {
            .INT32, .FLOAT => 4,
            .BOOLEAN => 1,
            else => 8,
        };
        if (in.meta.storedLevels(cm.path_in_schema.items).max_def > 0) per_row += 4;
    }
    const rows = std.mem.alignBackward(usize, (l2 - l2 / 4) / per_row, 64);
    return @max(rows, 1024);
}

/// SUM and AVG of the same non-null DOUBLE root reduce the same selected rows.
/// Reuse the reduction only for identical incoming sum and compensation bits,
/// including signed zero. A new window always starts with an empty cache.
const ScalarWindow = struct {
    sum: ?struct { root: usize, seed: [2]u64, result: *const ?expr_agg.F64Sum } = null,

    fn fold(
        self: *ScalarWindow,
        a: std.mem.Allocator,
        persist: std.mem.Allocator,
        call: expr_agg.AggCall,
        acc: *expr_agg.Accumulator,
        root: usize,
        col: filter_eval.Batch.Column,
        n: usize,
        sel: *const filter_selection.SelectionVector,
    ) !void {
        if (col == .f64 and !col.f64.has_nulls) {
            if (call.func == .sum) {
                self.sum = .{
                    .root = root,
                    .seed = expr_agg.AvgState.fromFloat(acc.sum_f orelse .identity, 0).bits,
                    .result = &acc.sum_f,
                };
            } else if (call.func == .avg) {
                if (self.sum) |prev| if (prev.root == root) {
                    const seed = if (acc.avg.count == 0) expr_agg.AvgState.fromFloat(.identity, 0).bits else acc.avg.bits;
                    if (std.mem.eql(u64, &prev.seed, &seed)) {
                        const count = sel.count();
                        if (count != 0) acc.avg = .fromFloat(prev.result.*.?, acc.avg.count + count);
                        return;
                    }
                };
            }
        }
        var prepared = call;
        prepared.arg = .{ .col_ref = .{
            .col_idx = 0,
            .physical_type = if (col == .i64) .INT64 else .DOUBLE,
            .expr_type = if (col == .i64) .i64 else .f64,
        } };
        const input: filter_eval.Batch = .{ .cols = &.{col}, .num_rows = n };
        try expr_agg.updateOne(a, persist, acc, prepared, &input, &.{0}, sel);
    }
};

/// Share computed scalar inputs too, then use the ordinary typed folds over their prepared values. Synthesizing a
/// borrowed DOUBLE column keeps NULL masks and canonical 64-row reductions in updateOne; no partial sum is merged.
fn foldScalarCache(
    a: std.mem.Allocator,
    persist: std.mem.Allocator,
    calls: []const expr_agg.AggCall,
    accumulators: []expr_agg.Accumulator,
    handled: []const bool,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const filter_selection.SelectionVector,
) !bool {
    var plan: expr_eval.FloatPlan = .{};
    const roots = try a.alloc(?usize, calls.len);
    @memset(roots, null);
    for (calls, handled, roots) |*call, h, *root| {
        if (h) continue;
        if (call.where != null or call.func == .count_distinct or call.result == .bytes) return false;
        if (call.arg) |*arg| if (arg.* != .col_ref) {
            root.* = (try plan.add(a, batch, lookup, arg)) orelse return false;
        };
    }
    if (plan.nodes.items.len == 0) return false;
    const restricted = batch.restrictedTo(sel);
    const values = try plan.evaluate(a, &restricted, lookup);
    var window: ScalarWindow = .{};
    for (calls, accumulators, handled, roots) |call, *acc, h, root| {
        if (h) continue;
        if (root) |r| {
            try window.fold(a, persist, call, acc, r, values[r], batch.num_rows, sel);
        } else try expr_agg.updateOne(a, persist, acc, call, batch, lookup, sel);
    }
    return true;
}

fn hasCodedOrMixedF64(e: expr_ast.Expr, batch: *const filter_eval.Batch, lookup: []const ?usize) bool {
    return switch (e) {
        .col_ref => |c| if (c.expr_type != .f64) true else if (lookup[c.col_idx]) |p| batch.cols[p].codes() != null else false,
        .binop => |b| hasCodedOrMixedF64(b.left.*, batch, lookup) or hasCodedOrMixedF64(b.right.*, batch, lookup),
        .call => |c| c.func == .cast_double or (c.args.len == 1 and hasCodedOrMixedF64(c.args[0].*, batch, lookup)),
        else => false,
    };
}

/// Share numeric expressions in aligned windows. Other calls run on the original batch.
fn foldScalarFloatPlan(
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    calls: []const expr_agg.AggCall,
    accumulators: []expr_agg.Accumulator,
    handled: []const bool,
    batch: *const filter_eval.Batch,
    lookup: []const ?usize,
    sel: *const filter_selection.SelectionVector,
    winner_charge: ?*expr_agg.WinnerCharge,
) !bool {
    if (batch.num_rows == 0 or sel.count() * 4 <= batch.num_rows) return false;
    var computed = false;
    for (calls, handled) |call, h| {
        if (h) continue;
        if (call.arg) |arg| if (arg == .binop and (arg.typeOf() == .i64 or (arg.typeOf() == .f64 and (calls.len > 1 or hasCodedOrMixedF64(arg, batch, lookup))))) {
            computed = true;
            break;
        };
    }
    if (!computed) return false;
    var planning = std.heap.ArenaAllocator.init(ra);
    defer planning.deinit();
    const pa = planning.allocator();
    var plan: expr_eval.FloatPlan = .{};
    const roots = try pa.alloc(?usize, calls.len);
    @memset(roots, null);
    for (calls, handled, roots) |*call, h, *root| {
        // An argument `updateOneCoded` folds by code is not evaluated per row.
        if (!h and !agg_coded.foldsByCode(call.*, batch, lookup, sel.count()))
            root.* = try agg_coded.sharedRoot(&plan, pa, batch, lookup, call);
    }
    if (plan.nodes.items.len == 0) return false;
    const fixed = (plan.nodes.items.len + batch.cols.len) * @sizeOf(filter_eval.Batch.Column);
    const batch_rows = expr_eval.floatBatchRows(plan.liveBytesPerRow(), fixed, batch.expr_batch_rows);
    if (batch_rows == 0) return false;

    const win_cols = try pa.alloc(filter_eval.Batch.Column, batch.cols.len);
    var scratch = @import("../row_group_arena.zig").RowGroupArena.init(ra);
    defer scratch.deinit();
    var best_fault: ?expr_eval.FloatPlan.PlanFault = null;
    var off: usize = 0;
    while (off < batch.num_rows) {
        scratch.nextRowGroup();
        const a = scratch.allocator();
        const n = @min(batch_rows, batch.num_rows - off);
        for (batch.cols, win_cols) |col, *out| out.* = try col.sliceRows(off, n);
        const win_sel = try sel.alignedWindow(off, n);
        const win: filter_eval.Batch = .{ .cols = win_cols, .num_rows = n, .sel = &win_sel };
        const values = switch (try plan.evaluateWindow(a, &win, lookup, best_fault)) {
            .cols => |v| v,
            .fault => |f| {
                if (best_fault == null or f.earlierThan(best_fault.?)) best_fault = f;
                off += n;
                continue;
            },
        };
        var window: ScalarWindow = .{};
        for (calls, accumulators, handled, roots) |call, *acc, h, root| {
            if (h) continue;
            const r = root orelse continue;
            try window.fold(a, gpa, call, acc, r, values[r], n, &win_sel);
        }
        off += n;
    }
    // Nodes append in call order. Ordinary calls before the first root that
    // contains a failing node must still get the chance to report their error.
    for (calls, accumulators, handled, roots) |call, *acc, h, root| {
        if (h) continue;
        if (root) |r| {
            if (best_fault) |f| if (r >= f.node) return f.err;
            continue;
        }
        try expr_agg.updateOneWithCharge(ra, gpa, acc, call, batch, lookup, sel, winner_charge);
    }
    return true;
}

/// How a row group decodes: whole, or in slices of rows.
const DecodePlan = struct {
    /// Set when the sliced decode already aggregated the row group: the rows it kept.
    kept: ?u64 = null,
    /// What the row group holds on the worker's decode budget while it decodes.
    reserved: usize = 0,
    /// The whole-decode estimate, which a restart over slices charges when a column outgrows its footer's.
    full_estimate: usize = 0,
    /// Pre-pruned page indexes from `planDecode` when page-index pruning keeps <= 50% of rows.
    pruned: ?pruning.PrunedPages = null,
};

fn rewriteInput(target: AggTarget) ?usize {
    if (target != .grouped or target.grouped.records != null or target.grouped.part != null or
        target.grouped.dense != null) return null;
    const source = agg_coded.rewriteSource(target.grouped.calls, target.grouped.keys) orelse return null;
    if (source.physical_type != .BYTE_ARRAY or target.grouped.table.discovery != null) return null;
    return source.col_idx;
}

fn planDecode(
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
    handled_via_stats: []const bool,
) !DecodePlan {
    const calls = target.planCalls();
    const num_rows: usize = @intCast(in.rg.num_rows);
    if (in.subgroup) |subgroup| {
        var fallback: DecodeBudget = .{ .limit = decode_options.expand_limit };
        const b = ws.budget orelse &fallback;
        const est = decodeEstimateWithKeys(in, in.read, calls, target.grouped.keys, true);
        const per_row = @max(1, est / @max(1, num_rows));
        const rows = subgroup.rows.hi - subgroup.rows.lo;
        dropRegion(ws);
        const kept = try scanRGSliced(
            gpa,
            in,
            stats,
            decode_options,
            target,
            ws,
            b,
            handled_via_stats,
            per_row *| rows,
            streamWindowRows(in, target, rows, b.workers),
        );
        return .{ .kept = kept orelse return error.NestedNotSupported };
    }
    const b = ws.budget orelse return .{};
    const keys: []const expr_ast.Expr = if (target == .grouped) target.grouped.keys else &.{};
    const ordinary = decodeEstimateWithKeys(in, in.read, calls, keys, target == .grouped);
    const full = if (target == .grouped and target.grouped.records != null)
        target.grouped.records.?.decodeReservation(ordinary)
    else
        ordinary;
    if (target == .grouped and target.grouped.table.countOnly()) {
        const keys_only = decodeEstimateWithKeys(in, in.read, &.{}, keys, true);
        std.debug.assert(full == keys_only);
    }
    var plan: DecodePlan = .{ .reserved = full, .full_estimate = full };
    // Too big for this worker's share, or for what the query's ledger has left: a slice of rows at a time when
    // every column has a sliced form, else one aggregate's columns at a time.
    const fits_share = full <= b.share();
    const discovering = target == .grouped and target.grouped.table.discovery != null;
    const exact = ws.decode_batch_rows != 0 and !discovering and !cacheExpressionsSafe(target) and
        exactTileTarget(in, target);
    const force_cache = ws.force_sliced or
        (ws.decode_batch_rows != 0 and (discovering or cacheExpressionsSafe(target) or exact));
    // A filter-only or hash-only string is hashed or compared per page. Decoding the chunk whole faults the
    // decompressed bytes into the row-group region and holds them until the scan releases every region.
    const stream_rows = streamWindowRows(in, target, num_rows, b.workers);
    var stream = stream_rows != std.math.maxInt(usize);
    const keep_dictionary = if (rewriteInput(target)) |ci| blk: {
        if (ci >= in.rg.columns.items.len) break :blk false;
        const cm = in.rg.columns.items[ci].meta_data orelse break :blk false;
        break :blk decode_options.encoded and cm.dictionary_page_offset != null and
            !@import("../filter/membership.zig").dictionaryCoversChunk(&cm);
    } else false;
    // A join the slices cannot take publishes on the whole decode alone: one that does not fit is refused, and the
    // query replays narrower (fewer workers, a larger share each), as any refused scan does.
    if (join_lookup.inFilter(in.filter) and !joinSliceable(target)) {
        if (fits_share and admitWhole(ws, full)) return plan;
        return error.ExceededMemoryBudget;
    }
    if (stream and !keep_dictionary and !force_cache and fits_share and admitWhole(ws, full)) {
        const maybe = pruning.prunePagesForCompaction(ws.rg_arena.allocator(), in, stats, target, ws.compaction) catch |err| blk: {
            if (refusedDraw(ws, err)) break :blk null;
            return err;
        };
        if (maybe) |pruned| {
            plan.pruned = pruned;
            stream = false;
        } else {
            ws.rg_arena.nextRowGroup();
        }
    }
    const whole = !keep_dictionary and !stream and !force_cache and fits_share and admitWhole(ws, full);
    if (whole) return plan;
    // A sliced row group gives the region back: the slices draw beside it, so a region kept across sliced groups
    // holds every worker's high water at once on top of them.
    if (ws.region) |r| if (fits_share) dropRegion(ws) else r.trim();
    const sliced = scanRGSlicedExact(
        gpa,
        in,
        stats,
        decode_options,
        target,
        ws,
        b,
        handled_via_stats,
        full,
        stream_rows,
        true,
    ) catch |err| switch (err) {
        // The exact tiles left the row group, untouched, to the established path: whole when only the tiles sliced
        // it, else the established slices, exactly as without them.
        error.ExactTilesAbandoned => blk: {
            ws.rg_arena.nextRowGroup();
            if (exact and !keep_dictionary and !stream and fits_share and admitWhole(ws, full)) return plan;
            break :blk try scanRGSliced(gpa, in, stats, decode_options, target, ws, b, handled_via_stats, full, stream_rows);
        },
        else => return err,
    };
    if (sliced) |kept| {
        plan.kept = kept;
        return plan;
    }
    // Only a repeated column declines the sliced decode, and only an empty row group reaches here with none.
    if (target == .grouped and target.grouped.records != null) return error.RetainedEncodingUnsupported;
    return plan;
}

/// Only a lone GROUP BY key under a filter can take the histogram filter (`filterHist`), so only that query gets the
/// instantiation that carries it: every other aggregate scan keeps the code it had without the branch, and its fold
/// loops do not move with it (grouped COUNT(DISTINCT) over long strings read 8% slower with the branch in).
fn scanRGForAggSpecialized(
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
) !u64 {
    if (in.filter != null and target == .grouped and
        agg_coded.histGroupKey(target.grouped.calls, target.grouped.keys) != null)
        return scanRGForAggImpl(true, gpa, in, stats, decode_options, target, ws);
    return scanRGForAggImpl(false, gpa, in, stats, decode_options, target, ws);
}

fn scanRGForAggImpl(
    comptime hist_filter: bool,
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
) !u64 {
    const calls = target.planCalls();
    const num_rows: usize = @intCast(in.rg.num_rows);

    // 1. Stats short-circuit pass. Aggregates answered from the row
    //    group's metadata alone are marked handled so the decode pass
    //    below skips them; the rest fall through to decode.
    const handled_via_stats = try gpa.alloc(bool, calls.len);
    defer gpa.free(handled_via_stats);
    @memset(handled_via_stats, false);
    const any_decode_required = if (in.subgroup != null) true else switch (target) {
        // A chunk statistic describes every group at once, so it answers none of them.
        .grouped => true,
        .scalar => |s| try foldFromStats(s.calls, s.accumulators, in, stats, handled_via_stats, ws.timings),
    };

    // Fast path: every agg answered from stats, no decode needed at
    // all. This is the headline win — `max(cost)`, `count(*)`, etc.
    // complete in microseconds because we never read any data pages.
    // An outer filter disables every stats answer, so here none is pending; with one it decodes to count its rows.
    if (!any_decode_required and in.filter == null) return num_rows;

    // 2. Decode path for the aggs that couldn't be stat-handled.
    // Rewound, not rebuilt: a fresh arena per row group hands its pages back to the OS and re-faults them every time.
    // The price is that each worker's arena holds its high-water mark (one row group) for the whole scan, which the
    // decode budget bounds: a row group past a worker's share decodes in slices, on memory handed back when it is done.
    ws.rg_arena.nextRowGroup();
    if (ws.region) |r| r.settle();
    const prof = ws.timings.prof;

    const plan = try planDecode(gpa, in, stats, decode_options, target, ws, handled_via_stats);
    if (plan.kept) |kept| return kept;
    const full_estimate = plan.full_estimate;
    if (ws.budget) |b| try b.acquire(plan.reserved);
    var held = plan.reserved;
    defer if (ws.budget) |b| b.release(held);
    const ra = ws.rg_arena.allocator();

    const prune_span = profile.Span.begin(prof);
    const page_indexes = if (plan.pruned) |p| p.page_indexes else try loadPageIndexes(ra, in, stats);
    var sel = if (plan.pruned) |p| p.sel else try filter_selection.SelectionVector.init(ra, num_rows);
    const filter_pages = if (plan.pruned) |p| p.filter_pages else try pruneFilterPages(ra, in, page_indexes, stats, &sel);
    // Page pruning left few rows: decode just those, and let them stand for the row group from here on.
    const keep = try compactRows(ra, in, page_indexes, &sel, target, ws.compaction);
    const batch_rows = if (keep != null) sel.count() else num_rows;

    const t_decode_start = nowMonoNs();
    const uses = try planCodeUses(ra, in, target);
    // A group-join folds its arguments' values itself: never as a histogram or codes alone.
    if (join_lookup.ofFilter(in.filter)) |j| if (j.group) |g| for (g.calls) |c| if (c.arg) |e| e.collectColumns(uses.value);
    var dec: ChunkDecoder = .{
        .in = in,
        .uses = uses,
        .page_indexes = page_indexes,
        .filter_pages = filter_pages,
        .num_rows = num_rows,
        .decode_options = decode_options,
        .ws = ws,
        .target = target,
        .keep = keep,
        .rows_out = if (keep != null) batch_rows else null,
    };
    var batch_cols: std.ArrayList(filter_eval.Batch.Column) = .empty;
    var lookup = try ra.alloc(?usize, in.meta.schema.items.len);
    @memset(lookup, null);
    // Pages are pruned by the rows the filter's page statistics leave, which compaction replaces with its own rows.
    const sel_pre = sel;
    // Compact columns: every kept row is selected so far.
    if (keep != null) sel = try filter_selection.SelectionVector.init(ra, batch_rows);
    // Payload columns decode after the filter, gated by its survivors.
    dec.payload = try payloadColumns(ra, in, target);
    var length_of = try ra.alloc(bool, in.read.len);
    @memset(length_of, false);
    var filtered = false;
    var survivors: usize = 0;
    var whole: []bool = &.{};
    // Compacted rows keep the ungated decode.
    var gated = if (keep == null) try GatedFilter.init(ra, in, target, dec.page_indexes) else null;
    // The lookup captures each row's slot as it narrows, once: the build columns publish, and a group-join folds, from
    // them. A plan that defers nothing decodes as no plan does.
    const pubs = try join_lookup.publishers(ra, in.filter);
    if (try joinSlotArrays(ra, pubs, in, batch_rows)) |per| {
        if (gated == null) gated = try GatedFilter.undeferred(ra, in);
        gated.?.slots = per;
    }
    if (gated) |*g| dec.filter_gated = g.deferred;
    reportGated(ws, in, dec.payload, if (gated) |g| g.deferred else null);
    const all_columns = try ra.alloc(usize, in.read.len);
    for (all_columns, 0..) |*c, i| c.* = i;
    for ([_]bool{ false, true }) |late| for (if (!late and gated != null) gated.?.order else all_columns) |ci| {
        const needed = in.read[ci];
        if (late and dec.payload == null) break;
        if (!needed or ci >= in.rg.columns.items.len) continue;
        if (dec.payload) |p| if (p[ci] != late) continue;
        if (!late) if (gated) |*g| if (g.deferred[ci]) {
            const now: filter_eval.Batch = .{
                .cols = batch_cols.items,
                .num_rows = batch_rows,
                .expr_batch_rows = ws.expr_batch_rows,
            };
            try g.evaluate(&now, &sel, lookup, ra, false);
            dec.gate = &sel;
        };
        if (late and !filtered) {
            const first: filter_eval.Batch = .{ .cols = batch_cols.items, .num_rows = batch_rows, .expr_batch_rows = ws.expr_batch_rows };
            if (gated) |*g|
                try g.evaluate(&first, &sel, lookup, ra, true)
            else
                try filter_eval.evaluate(in.filter.?, &first, &sel, lookup, ra);
            filtered = true;
            dec.gate = &sel;
            survivors = sel.count();
        }
        if (late and keep == null and flatGroupKey(target, ci)) if (in.rg.columns.items[ci].meta_data) |cm| {
            if (@import("../filter/membership.zig").dictionaryCoversChunk(&cm) and
                (foldWantsCodes(target, ci, in.rg) or keyCodesCheaper(cm, batch_rows, survivors)))
            {
                if (whole.len == 0) {
                    whole = try ra.alloc(bool, in.read.len);
                    @memset(whole, false);
                    dec.whole = whole;
                }
                whole[ci] = true;
            }
        };
        lookup[ci] = batch_cols.items.len;
        const col = dec.column(ra, ci, &sel_pre) catch |err| {
            // Values that expand past the budget read whole (a footer can understate them by any factor) may still
            // stream a slice at a time. Nothing is aggregated before every column decodes, so the row group starts
            // over; its reservation and what it decoded go back first.
            const b = ws.budget orelse return err;
            const refused = refusedDraw(ws, err);
            if (err != error.DecodeExceededBudget and !refused) return err;
            b.release(held);
            held = 0;
            if (refused) dropRegion(ws) else {
                ws.rg_arena.nextRowGroup();
                if (ws.region) |r| r.trim();
            }
            // No record has been emitted: release the failed whole-decode payload before rereading it in slices.
            if (target == .grouped) if (target.grouped.records) |records| records.rewindRetained();
            if (try scanRGSliced(
                gpa,
                in,
                stats,
                decode_options,
                target,
                ws,
                b,
                handled_via_stats,
                full_estimate,
                streamWindowRows(in, target, num_rows, b.workers),
            )) |kept|
                return kept;
            return err;
        };
        if (col == .string and col.string.byte_lengths != null) length_of[ci] = true;
        try batch_cols.append(ra, col);
    };
    const t_decode_end = nowMonoNs();
    ws.timings.decode_ns += @intCast(t_decode_end - t_decode_start);
    if (prof) |t| {
        t.record(.prune_pages, prune_span.start, t_decode_start, profile.args(.{ dec.pages_total, dec.pages_skipped }));
        const decode_args = profile.args(.{ in.file_index, in.rg_index, batch_cols.items.len });
        t.record(.decode, t_decode_start, t_decode_end, decode_args);
    }

    var batch: filter_eval.Batch = .{
        .cols = batch_cols.items,
        .num_rows = batch_rows,
        .expr_batch_rows = ws.expr_batch_rows,
    };
    // A lone GROUP BY key read as a histogram is filtered by that key alone (`planCodeUses`): per entry, not per row.
    var hist_rows: ?usize = null;
    if (hist_filter) if (in.filter) |f| if (!filtered) {
        if (agg_coded.histGroupKey(target.grouped.calls, target.grouped.keys)) |key| if (lookup[key]) |pos| {
            if (batch_cols.items[pos].hist() != null)
                hist_rows = try agg_coded.filterHist(ra, f, &batch_cols.items[pos], key, lookup.len);
        };
    };
    if (in.filter) |f| if (!filtered and hist_rows == null) {
        if (gated) |*g|
            try g.evaluate(&batch, &sel, lookup, ra, true)
        else
            try filter_eval.evaluate(f, &batch, &sel, lookup, ra);
    };
    const slots: []const []u32 = if (gated) |g| g.slots else &.{};
    for (pubs) |j| {
        const own: []const u32 = if (j.slot_index < slots.len) slots[j.slot_index] else &.{};
        try publishLookups(j, ra, in, &batch_cols, lookup, &sel, own, dec.uses.value);
        batch.cols = batch_cols.items;
    }
    // Length-only predicate columns refill here when the fold or an owner still reads the bytes, and only the
    // rows the filter kept. `codePlainKeys` has to see those bytes, not the empty length-only placeholders.
    if (dec.payload != null or in.filter != null) dec.gate = &sel;
    dec.allow_lengths = false;
    if (in.filter != null) {
        dec.refill = true;
        for (length_of, 0..) |was, ci| if (was and columnFeedsFold(target, ci)) {
            const pos = lookup[ci] orelse continue;
            batch_cols.items[pos] = try dec.column(ra, ci, &sel);
        };
        dec.refill = false;
    }
    // Tiles look values up by themselves, and take no codes but those of the file.
    const tiles = target == .grouped and if (target.grouped.dense) |d| d == .tiles else false;
    if (target == .grouped and target.grouped.records == null and decode_options.encoded and !tiles)
        try agg_coded.codePlainKeys(ra, target.grouped.keys, batch_cols.items, lookup);
    const t_eval_end = nowMonoNs();
    ws.timings.eval_ns += @intCast(t_eval_end - t_decode_end);
    const selected: usize = hist_rows orelse if (in.filter != null) sel.count() else num_rows;
    profile.record(prof, .filter, t_decode_end, t_eval_end, profile.args(.{ batch_rows, selected }));
    // A group-join folds into its build's slots: the query's group tables stay empty (`join/lookup.zig`).
    if (join_lookup.ofFilter(in.filter)) |j| if (j.group) |g| {
        try g.foldRowGroup(j, ra, in.rg_index, &batch, lookup, &sel, if (slots.len != 0) slots[0] else &.{});
        return selected;
    };

    switch (target) {
        .grouped => {
            if (try foldWholeGrouped(.{
                .ra = ra,
                .gpa = gpa,
                .in = in,
                .target = target,
                .ws = ws,
                .decode_options = decode_options,
                .batch_cols = &batch_cols,
                .batch = &batch,
                .lookup = lookup,
                .sel = &sel,
                .selected = selected,
                .t_eval_end = t_eval_end,
                .prof = prof,
            })) return selected;
        },
        .scalar => |scalar| try foldWholeScalar(.{
            .ra = ra,
            .gpa = gpa,
            .scalar = scalar,
            .winner_charge = ws.fold_context.winner_charge,
            .handled = handled_via_stats,
            .batch = &batch,
            .lookup = lookup,
            .sel = &sel,
        }),
    }
    const t_agg_end = nowMonoNs();
    ws.timings.encode_ns += @intCast(t_agg_end - t_eval_end);
    profile.record(prof, .aggregate, t_eval_end, t_agg_end, profile.args(.{ selected, calls.len }));
    return selected;
}

const WholeScalar = struct {
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    scalar: @FieldType(AggTarget, "scalar"),
    winner_charge: ?*expr_agg.WinnerCharge,
    handled: []const bool,
    batch: *const filter_eval.Batch,
    lookup: []?usize,
    sel: *filter_selection.SelectionVector,
};

fn foldWholeScalar(c: WholeScalar) !void {
    const ra = c.ra;
    const gpa = c.gpa;
    const s = c.scalar;
    const handled_via_stats = c.handled;
    const batch = c.batch.*;
    const lookup = c.lookup;
    const sel = c.sel;
    // Update only the aggs that weren't handled via stats. The agg's
    // own per-WHERE predicate (if any) is composed inside updateOne.
    if (try expr_agg.updateSharedInteger(
        ra,
        s.calls,
        s.accumulators,
        handled_via_stats,
        &batch,
        lookup,
        sel,
    )) return;
    if (try foldScalarFloatPlan(
        ra,
        gpa,
        s.calls,
        s.accumulators,
        handled_via_stats,
        &batch,
        lookup,
        sel,
        c.winner_charge,
    )) return;
    for (s.calls, s.accumulators, handled_via_stats) |call, *acc, handled| {
        if (handled) continue;
        // `ra` is per-RG scratch; `gpa` is the persist allocator for owned results (string min/max winner) that
        // outlive it and the cross-worker merge.
        try expr_agg.updateOneWithCharge(ra, gpa, acc, call, &batch, lookup, sel, c.winner_charge);
    }
}

const WholeGrouped = struct {
    ra: std.mem.Allocator,
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    target: AggTarget,
    ws: AggWorkspace,
    decode_options: DecodeOptions,
    batch_cols: *std.ArrayList(filter_eval.Batch.Column),
    batch: *const filter_eval.Batch,
    lookup: []?usize,
    sel: *filter_selection.SelectionVector,
    selected: usize,
    t_eval_end: i64,
    prof: ?*profile.Thread,
};

fn foldWholeGrouped(c: WholeGrouped) !bool {
    const ra = c.ra;
    const gpa = c.gpa;
    const in = c.in;
    const target = c.target;
    const ws = c.ws;
    const decode_options = c.decode_options;
    const batch_cols = c.batch_cols;
    const batch = c.batch.*;
    const lookup = c.lookup;
    const sel = c.sel;
    const selected = c.selected;
    const t_eval_end = c.t_eval_end;
    const prof = c.prof;
    const calls = target.planCalls();
    const g = target.grouped;
    if (g.records) |records| {
        // Partial selections gather into ascending `input_rows`. A full window stays `row_base + i`.
        try emitRecords(ra, records, &batch, sel, in.row_base, 0, lookup);
        const end = nowMonoNs();
        ws.timings.encode_ns += @intCast(end - t_eval_end);
        profile.record(prof, .aggregate, t_eval_end, end, profile.args(.{ selected, calls.len }));
        return true;
    }
    if (g.part != null) {
        try foldGroupedWindows(
            ra,
            gpa,
            target,
            batch_cols.items,
            lookup,
            sel,
            in.consumed,
            decode_options.encoded,
            ws.expr_batch_rows,
            ws.budget,
            ws.region,
            ws.fold_context,
        );
        const t_agg_end = nowMonoNs();
        ws.timings.encode_ns += @intCast(t_agg_end - t_eval_end);
        profile.record(prof, .aggregate, t_eval_end, t_agg_end, profile.args(.{ selected, calls.len }));
        return true;
    }
    const dense = if (g.dense) |d| switch (d) {
        .tiles => |t| taken: {
            try t.take(ra, g.keys, in.file_index, in.rg_index, g.pos_base, &batch, lookup, sel);
            ws.timings.paths.mark(.numbered_tiles);
            break :taken true;
        },
        .lanes => |l| folded: {
            const all = decode_options.encoded and try l.foldKeysWithFallback(
                ra,
                gpa,
                g.keys,
                in.file_index,
                in.rg_index,
                g.pos_base,
                &batch,
                lookup,
                sel,
                g.table,
            );
            if (all) ws.timings.paths.mark(.dense_fold);
            break :folded all;
        },
    } else false;
    if (dense or (decode_options.encoded and
        try agg_coded.groupedCodedWithContext(ra, gpa, g.calls, g.keys, g.table, g.pos_base, &batch, lookup, sel, ws.budget, ws.region, ws.fold_context)))
    {
        const t_agg_end = nowMonoNs();
        ws.timings.encode_ns += @intCast(t_agg_end - t_eval_end);
        profile.record(prof, .aggregate, t_eval_end, t_agg_end, profile.args(.{ selected, calls.len }));
        return true;
    }
    // The row path reads values: gather any column decoded as codes only, but not one only the outer filter
    // read, which it has evaluated already.
    for (lookup, 0..) |at, ci| if (at) |pos| if (ci < in.consumed.len and in.consumed[ci]) {
        batch_cols.items[pos] = try agg_coded.materialize(ra, batch_cols.items[pos]);
    };
    try foldGroupedRows(ra, gpa, g.table, g.calls, g.keys, &batch, lookup, sel, g.pos_base, ws.fold_context, true);
    // A partitioned table folded in windows and returned above.
    return false;
}

/// Tell a read-ahead (`AggWorkspace.gated`) which of this row group's columns decode behind the filter's gate: the
/// `payload`, and the filter columns `deferred`.
fn reportGated(ws: AggWorkspace, in: AggRowGroup, payload: ?[]const bool, deferred: ?[]const bool) void {
    const out = ws.gated orelse return;
    for (in.read, 0..) |needed, ci| if (needed and ci < out.len) {
        const behind = (if (payload) |p| p[ci] else false) or (if (deferred) |d| d[ci] else false);
        out[ci].store(behind, .monotonic);
    };
}

fn filterNames(f: filter_ast.Filter, ci: usize) bool {
    return filter_ast.reads(f, ci);
}

/// The LIKE a byte-array reader of `ci` checks as its pages decode (`plan.fusion`).
fn prefilterOf(in: AggRowGroup, target: AggTarget, ci: usize) ?SliceReader.Prefilter {
    const like = (fusion(in, target, ci) orelse return null).like orelse return null;
    return like;
}

/// The rows of a row group its filter keeps, reading only the columns before the payload a slice at a time.
/// `kept`: what the streamed strings the fold also reads keep for the payload pass (`Kept`).
fn filterSurvivors(
    a: std.mem.Allocator,
    side: std.mem.Allocator,
    in: AggRowGroup,
    target: AggTarget,
    decode_options: DecodeOptions,
    payload: []const bool,
    num_rows: usize,
    ws: AggWorkspace,
    stream_rows: usize,
    /// Read dictionary-encoded fixed-width filter columns as codes, as a whole coded chunk is filtered.
    codes: bool,
    gated: ?*GatedFilter,
    kept: []?Kept,
) !?filter_selection.SelectionVector {
    const pool = try poolOn(&ws.scratch.slice, side);
    const words = try pool.survivorWords(num_rows);
    var survivors = filter_selection.SelectionVector.borrowed(words, num_rows);
    const lookup = try a.alloc(?usize, in.meta.schema.items.len);
    // The whole decode's order (`GatedFilter`): every other filter column first, then each deferred one gated by the
    // survivors of the conjuncts before it, so a page those conjuncts rejected is not read here either.
    var first: std.ArrayList(usize) = .empty;
    for (in.read, payload, 0..) |needed, late, ci| {
        if (!needed or late or ci >= in.rg.columns.items.len) continue;
        if (gated) |g| if (g.deferred[ci]) continue;
        try first.append(a, ci);
    }
    if (try filterPhase(a, side, in, target, decode_options, first.items, &survivors, false, lookup, ws, stream_rows, codes, gated, kept) == null)
        return null;
    if (gated) |g| for (g.order) |ci| if (g.deferred[ci]) {
        if (try filterPhase(a, side, in, target, decode_options, &.{ci}, &survivors, true, lookup, ws, stream_rows, false, g, kept) == null)
            return null;
    };
    return survivors;
}

/// Next slice length from `done` of `num_rows`: respects `cap`, keeps every borrowed byte-array slice inside one
/// page or at most 64 rows, stays 64-aligned except where `page_cap` stops at a dictionary/PLAIN page border, and
/// re-aligns `done` to 64 on the next slice so `survivors.window` returns to borrowing whole words.
fn nextSliceRows(
    readers: []const SliceReader,
    cap: usize,
    done: usize,
    num_rows: usize,
    page_cap: ?usize,
) usize {
    var n = @min(cap, num_rows - done);
    if (done % 64 != 0) n = @min(n, 64 - done % 64);
    for (readers) |*r| if (r.borrow_page and r.raw.* == .bytes) {
        const left = r.raw.bytes.pageValuesLeft();
        if (left < n) n = if (left >= 64) left / 64 * 64 else @min(n, 64);
    };
    if (page_cap) |left| n = @min(n, left);
    return n;
}

/// Read `columns` a slice at a time and clear from `survivors` the rows the conjuncts they complete reject (the
/// whole filter, without a gated plan). `gate`: read them at `survivors`, which earlier phases have finished.
fn filterPhase(
    a: std.mem.Allocator,
    side: std.mem.Allocator,
    in: AggRowGroup,
    target: AggTarget,
    decode_options: DecodeOptions,
    columns: []const usize,
    survivors: *filter_selection.SelectionVector,
    gate: bool,
    lookup: []?usize,
    ws: AggWorkspace,
    stream_rows: usize,
    codes: bool,
    gated: ?*GatedFilter,
    kept: []?Kept,
) !?void {
    const num_rows = survivors.len;
    const pool = try poolOn(&ws.scratch.slice, side);
    pool.rewind();
    try pool.reserve(columns.len);
    @memset(lookup, null);
    var readers: std.ArrayList(SliceReader) = .empty;
    defer for (readers.items) |*r| r.deinit();
    for (columns) |ci| {
        const cm = in.rg.columns.items[ci].meta_data;
        const dict = cm != null and cm.?.dictionary_page_offset != null;
        const coded = codes and dict and (cm.?.type == .INT32 or cm.?.type == .INT64);
        var options = decode_options;
        // A dictionary string the filter alone reads here is matched by its codes, as the whole decode matches it:
        // one test per dictionary entry, not one string compare per row. A gated read keeps its values.
        if (coded or (dict and !gate and cm.?.type == .BYTE_ARRAY and fusion(in, target, ci) == null))
            options.any_dictionary = true;
        if (gate) {
            options.row_gate = survivors;
            adviseGated(in, ci, survivors, ws);
        }
        var r = try SliceReader.initPooled(a, side, in.rg, in.meta, in.src, ci, options, pool) orelse
            return null;
        r.borrow_page = true;
        if (coded) r.exact_codes = true;
        if (fusion(in, target, ci)) |f| {
            const fused = try a.create(SliceReader.Fused);
            fused.* = .{ .prefilter = prefilterOf(in, target, ci) };
            r.fused = fused;
            if (f.shared) {
                // The payload pass replays what this one copies, for the rows still alive when the pages are read.
                // More than a quarter of the chunk's bytes is more than the second read costs.
                const cap: usize = @intCast(@max(0, cm.?.total_uncompressed_size) / 4);
                kept[ci] = .{ .cap = cap, .arena = a };
                fused.keep = &kept[ci].?;
                if (gate) fused.active = survivors;
            }
        }
        if (in.subgroup) |subgroup| try r.seekSubgroup(a, subgroup);
        lookup[ci] = readers.items.len;
        try readers.append(a, r);
    }
    // The conjuncts this phase completes, narrowed on every slice of it.
    const which: []bool = if (gated) |g| blk: {
        const w = try a.alloc(bool, g.conjuncts.len);
        try g.ready(lookup, false, w, a);
        break :blk w;
    } else &.{};
    const slice = pool.valueArena();
    defer _ = slice.reset(.retain_capacity);
    // A memory granule over the filter's own columns; it never changes which rows survive. A streamed string
    // keeps that granule inside one worker's L2, so the copied page is reused instead of the whole chunk.
    const step: usize = sliceRows(@min(@as(usize, 1 << 16), stream_rows), num_rows);
    var done: usize = 0;
    while (done < num_rows) {
        _ = slice.reset(.retain_capacity);
        const sa = slice.allocator();
        const n = nextSliceRows(readers.items, step, done, num_rows, null);
        defer done += n;
        const cols = try sa.alloc(filter_eval.Batch.Column, readers.items.len);
        for (readers.items, cols) |*r, *c| c.* = try r.next(sa, n);
        const batch: filter_eval.Batch = .{ .cols = cols, .num_rows = n, .expr_batch_rows = ws.expr_batch_rows };
        // Whole words evaluate in place, at the rows earlier phases kept. Bits past `n` are clear only at the end.
        var sel = try survivors.alignedWindow(done, n);
        if (gated) |g| {
            g.at = done;
            try g.narrow(which, &batch, &sel, lookup, sa);
        } else try filter_eval.evaluate(in.filter.?, &batch, &sel, lookup, sa);
    }
    if (gated) |g| for (g.done, which) |*d, w| {
        d.* = d.* or w;
    };
}

fn openSlicedPayload(
    pages: std.mem.Allocator,
    side: std.mem.Allocator,
    in: AggRowGroup,
    decode_options: DecodeOptions,
    target: AggTarget,
    pool: *SliceScratch,
    readers: *std.ArrayList(SliceReader),
    lookup: []?usize,
    levels_only: []const bool,
    payload: ?[]const bool,
    survivors: ?*filter_selection.SelectionVector,
    /// Filter columns the first pass read gated (`GatedFilter`): an aggregate reading one is gated too.
    deferred: ?[]const bool,
    ws: AggWorkspace,
    exact: ?*const exact_tiles.ExactTiles,
    kept: []?Kept,
) !?void {
    @memset(lookup, null);
    var n_readers: usize = 0;
    for (in.read, 0..) |needed, ci| {
        if (!needed or ci >= in.rg.columns.items.len) continue;
        if (payload != null and ci < in.consumed.len and !in.consumed[ci]) continue;
        n_readers += 1;
    }
    pool.rewind();
    try pool.reserve(n_readers);
    for (in.read, 0..) |needed, ci| {
        if (!needed or ci >= in.rg.columns.items.len) continue;
        // The first pass already validated and evaluated filter-only columns. Keep only the values the consumer
        // reads; a column shared by the filter and an aggregate still needs its value lane here.
        if (payload != null and ci < in.consumed.len and !in.consumed[ci]) continue;
        var options = decode_options;
        const workers = if (ws.budget) |b| b.workers else 1;
        // A streamed string is compared or hashed from its bytes. Codes would take the dictionary fast path on a
        // pure-dictionary window and the value path on the next, which is not how the whole chunk folds.
        options.any_dictionary = rewriteInput(target) == ci or (target.codedKey(ci) and !streamByteArray(in, target, ci, workers)) or
            (decode_options.encoded and scalarByteDistinct(in, target, workers) == ci);
        options.decimal_exact_only = target.exactInputs();
        const late = if (payload) |p| p[ci] else false;
        const held = if (deferred) |d| d[ci] else false;
        const fused = fusion(in, target, ci);
        if (late or held) if (survivors) |sv| {
            options.row_gate = sv;
            adviseGated(in, ci, sv, ws);
        };
        var r = try SliceReader.initPooled(pages, side, in.rg, in.meta, in.src, ci, options, pool) orelse return null;
        if (fused) |f| {
            // A string only the filter reads copies just its matches. One the first pass kept is served from that.
            const state = try pages.create(SliceReader.Fused);
            state.* = .{};
            if (!f.shared) state.prefilter = prefilterOf(in, target, ci);
            if (ci < kept.len) if (kept[ci]) |*k| if (!k.overflow) {
                state.replay = k;
            };
            if (state.prefilter != null or state.replay != null) r.fused = state;
        }
        // The exact tiles read a dictionary DECIMAL through its codes, and every DECIMAL as its exact integers: a
        // scalar target's readers would otherwise scale each value to its f64 view too.
        if (exact) |x| {
            const dict = if (in.rg.columns.items[ci].meta_data) |m| m.dictionary_page_offset != null else false;
            if (x.readsLeaf(ci)) {
                r.exact_only = true;
                if (dict) r.exact_codes = true;
            }
            // Filter columns are buffered: the predicate reads their codes before the fold. A fold-only dictionary
            // page unpacks inside the fold when the slice does not cross a page or a null.
            const in_filter = if (in.filter) |f| filterNames(f, ci) else false;
            if (decode_options.encoded and dict and !in_filter and (x.readsLeaf(ci) or target.codedKey(ci)))
                r.allow_stream = true;
        }
        if (in.subgroup) |subgroup| try r.seekSubgroup(pages, subgroup);
        if (levels_only[ci]) r.levelsOnly();
        if (target == .grouped) if (target.grouped.records) |records| if (records.retention(ci)) |owner| {
            r.retainPayloads(owner);
            r.raw.bytes.pages.prof = ws.timings.prof;
        };
        if (!(target == .grouped and target.grouped.records != null)) r.borrow_page = true;
        lookup[ci] = readers.items.len;
        try readers.append(pages, r);
    }
}

/// The streamed scalar string DISTINCT can keep its source codes through the fold. Other calls retain their
/// established decode and expression/error ordering.
fn scalarByteDistinct(in: AggRowGroup, target: AggTarget, workers: usize) ?usize {
    if (in.filter != null or target != .scalar or target.scalar.calls.len != 1) return null;
    const call = target.scalar.calls[0];
    if (call.func != .count_distinct or call.where != null) return null;
    const arg = call.arg orelse return null;
    if (arg != .col_ref or arg.col_ref.physical_type != .BYTE_ARRAY or arg.col_ref.expr_type != .str) return null;
    const ci = arg.col_ref.col_idx;
    return if (streamByteArray(in, target, ci, workers)) ci else null;
}

/// One dictionary's observed codes, retained until its row group ends. The accumulator owns exact copies of the
/// strings; the bitmap is only a cache and can be refused without changing the answer.
threadlocal var test_scalar_distinct_inserts: usize = 0;
const ScalarDistinctSeen = struct {
    dict: ?[*]const []const u8 = null,
    dict_len: usize = 0,
    words: []u64 = &.{},
    disabled: bool = false,

    fn deinit(self: *ScalarDistinctSeen, allocator: std.mem.Allocator) void {
        if (self.words.len != 0) allocator.free(self.words);
        self.* = .{};
    }

    fn fold(
        self: *ScalarDistinctSeen,
        scratch: std.mem.Allocator,
        persist: std.mem.Allocator,
        acc: *expr_agg.DistinctAcc,
        col: filter_eval.ColumnT([]const u8),
        sel: *const filter_selection.SelectionVector,
    ) !void {
        const codes = col.codes.?;
        if (!self.disabled and (self.dict == null or self.dict.? != col.dict.ptr or self.dict_len != col.dict.len)) {
            if (self.words.len != 0) scratch.free(self.words);
            self.words = &.{};
            self.dict = null;
            const n = col.dict.len / 64 + @intFromBool(col.dict.len % 64 != 0);
            self.words = scratch.alloc(u64, n) catch blk: {
                self.disabled = true;
                break :blk &.{};
            };
            if (!self.disabled) {
                @memset(self.words, 0);
                self.dict = col.dict.ptr;
                self.dict_len = col.dict.len;
            }
        }
        for (codes, 0..) |code, row| {
            if (!sel.isActive(row)) continue;
            if (col.def_levels) |def| if (def[row] < col.max_def) continue;
            const word = @as(usize, code) / 64;
            const mask = @as(u64, 1) << @truncate(code % 64);
            if (!self.disabled and self.words[word] & mask != 0) continue;
            // Publish the bit only after the exact table has accepted the string.
            acc.insertBytes(persist, col.dict[code]) catch |err| {
                if (self.disabled or (err != error.ExceededMemoryBudget and err != error.OutOfMemory)) return err;
                // The optional bitmap may be the only thing keeping the exact table from growing.
                self.deinit(scratch);
                self.disabled = true;
                try acc.insertBytes(persist, col.dict[code]);
            };
            if (!self.disabled) {
                self.words[word] |= mask;
                if (builtin.is_test) test_scalar_distinct_inserts += 1;
            }
        }
    }
};

test "scalar dictionary distinct caches observed codes and falls back on memory refusal" {
    const t = std.testing;
    const a = t.allocator;
    const dict = [_][]const u8{ "", "same", "same", "unused", "later" };
    const codes = [_]u32{ 0, 1, 0, 2, 3, 4, 4, 1 };
    const defs = [_]u32{ 1, 1, 0, 1, 0, 1, 1, 1 };
    const col: filter_eval.ColumnT([]const u8) = .{
        .values = &.{},
        .codes = &codes,
        .dict = &dict,
        .def_levels = &defs,
        .max_def = 1,
        .has_nulls = true,
    };
    var sel = try filter_selection.SelectionVector.init(a, codes.len);
    defer sel.deinit();
    for ([_]bool{ false, true }) |refuse| {
        var budget: core_memory.SharedBudget = .{ .limit = if (refuse) 1 else 4096 };
        var charged: core_memory.Charged = .{ .child = a, .budget = &budget };
        var seen: ScalarDistinctSeen = .{};
        var acc: expr_agg.DistinctAcc = .{};
        try seen.fold(charged.allocator(), a, &acc, col, &sel);
        try seen.fold(charged.allocator(), a, &acc, col, &sel);
        try t.expectEqual(refuse, seen.disabled);
        try t.expectEqual(@as(usize, 3), acc.count());
        if (!refuse) try t.expectEqual(@as(u64, 0b10111), seen.words[0]);
        acc.deinit(a);
        seen.deinit(charged.allocator());
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
    // Refusal by the exact table must not publish a seen bit or leak either reservation.
    var table_budget: core_memory.SharedBudget = .{ .limit = 1 };
    var seen: ScalarDistinctSeen = .{};
    defer seen.deinit(a);
    var acc = expr_agg.DistinctAcc.initEmpty(&table_budget);
    defer acc.deinit(a);
    try t.expectError(error.ExceededMemoryBudget, seen.fold(a, a, &acc, col, &sel));
    try t.expect(seen.disabled and seen.words.len == 0);
    try t.expectEqual(@as(usize, 0), table_budget.used.load(.monotonic));

    // Measure the exact set and arena charge for an empty string; the bitmap must be returned to make it fit.
    var quote_budget: core_memory.SharedBudget = .{ .limit = 4096 };
    var quote = expr_agg.DistinctAcc.initEmpty(&quote_budget);
    defer quote.deinit(a);
    try quote.insertBytes(a, "");
    quote.heap().?.releaseSlack();
    const exact = quote_budget.used.load(.monotonic);
    quote.deinit(a);
    try t.expectEqual(@as(usize, 0), quote_budget.used.load(.monotonic));
    var tight: core_memory.SharedBudget = .{ .limit = exact };
    var tight_scratch: core_memory.Charged = .{ .child = a, .budget = &tight };
    var tight_seen: ScalarDistinctSeen = .{};
    var tight_acc = expr_agg.DistinctAcc.initEmpty(&tight);
    defer tight_seen.deinit(tight_scratch.allocator());
    defer tight_acc.deinit(a);
    var one = try filter_selection.SelectionVector.init(a, 1);
    defer one.deinit();
    var first = col;
    first.codes = codes[0..1];
    first.def_levels = defs[0..1];
    try tight_seen.fold(tight_scratch.allocator(), a, &tight_acc, first, &one);
    try t.expect(tight_seen.disabled and tight_seen.words.len == 0);
    try t.expectEqual(@as(usize, 1), tight_acc.count());
    tight_acc.deinit(a);
    tight_seen.deinit(tight_scratch.allocator());
    try t.expectEqual(@as(usize, 0), tight.used.load(.monotonic));
}

test "dictionary rewrite grouping and scalar distinct read mixed pages with nullable and unused entries" {
    const t = std.testing;
    const a = t.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ar = arena.allocator();
    const Fixture = struct {
        fn page(out: *std.ArrayList(u8), alloc: std.mem.Allocator, body: []const u8, count: i32, dict: bool, enc: schema.Encoding) !void {
            var w = thrift.Writer.init(alloc);
            try (schema.PageHeader{
                .type = if (dict) .DICTIONARY_PAGE else .DATA_PAGE,
                .uncompressed_page_size = @intCast(body.len),
                .compressed_page_size = @intCast(body.len),
                .crc = null,
                .data_page_header_v2 = null,
                .data_page_header = if (dict) null else .{
                    .num_values = count,
                    .encoding = enc,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
                .dictionary_page_header = if (dict) .{ .num_values = count, .encoding = .PLAIN, .is_sorted = null } else null,
            }).write(&w);
            try out.appendSlice(alloc, w.bytes());
            try out.appendSlice(alloc, body);
        }
        fn bytes(out: *std.ArrayList(u8), alloc: std.mem.Allocator, value: []const u8) !void {
            var size: [4]u8 = undefined;
            std.mem.writeInt(u32, &size, @intCast(value.len), .little);
            try out.appendSlice(alloc, &size);
            try out.appendSlice(alloc, value);
        }
        fn levels(out: *std.ArrayList(u8), alloc: std.mem.Allocator, defs: []const u32) !void {
            const encoded = try @import("../parquet/encoding/hybrid_rle.zig").encode(alloc, defs, 1);
            var size: [4]u8 = undefined;
            std.mem.writeInt(u32, &size, @intCast(encoded.len), .little);
            try out.appendSlice(alloc, &size);
            try out.appendSlice(alloc, encoded);
        }
    };
    var chunk: std.ArrayList(u8) = .empty;
    var dictionary: std.ArrayList(u8) = .empty;
    try Fixture.bytes(&dictionary, ar, "");
    try Fixture.bytes(&dictionary, ar, "alpha");
    for (0..128) |i| try Fixture.bytes(&dictionary, ar, try std.fmt.allocPrint(ar, "unused-{d}", .{i}));
    try Fixture.page(&chunk, ar, dictionary.items, 130, true, .PLAIN);
    var defs: [128]u32 = undefined;
    var codes: std.ArrayList(u32) = .empty;
    for (&defs, 0..) |*d, i| {
        d.* = @intFromBool(i % 7 != 0);
        if (d.* != 0) try codes.append(ar, @intCast(i % 2));
    }
    var coded: std.ArrayList(u8) = .empty;
    try Fixture.levels(&coded, ar, &defs);
    try coded.append(ar, 8);
    try coded.appendSlice(ar, try @import("../parquet/encoding/hybrid_rle.zig").encode(ar, codes.items, 8));
    try Fixture.page(&chunk, ar, coded.items, 128, false, .RLE_DICTIONARY);
    var plain_defs: [64]u32 = undefined;
    for (&plain_defs, 0..) |*d, i| d.* = @intFromBool(i % 9 != 0);
    var plain: std.ArrayList(u8) = .empty;
    try Fixture.levels(&plain, ar, &plain_defs);
    for (plain_defs, 0..) |d, i| if (d != 0) {
        try Fixture.bytes(&plain, ar, if (i % 2 == 0) "plain" else "alpha");
    };
    try Fixture.page(&chunk, ar, plain.items, 64, false, .PLAIN);
    var other_body: std.ArrayList(u8) = .empty;
    try Fixture.levels(&other_body, ar, &plain_defs);
    for (plain_defs, 0..) |d, i| if (d != 0) {
        try Fixture.bytes(&other_body, ar, if (i % 2 == 0) "new" else "alpha");
    };
    var plain_chunk: std.ArrayList(u8) = .empty;
    try Fixture.page(&plain_chunk, ar, other_body.items, 64, false, .PLAIN);

    const file = try metadata.readFileSlice("ci/fixtures/parquet/census_dictionary_review.parquet", a);
    defer a.free(file);
    var meta = try metadata.open(a, file);
    defer meta.deinit(a);
    var rg = meta.row_groups.items[0];
    rg.columns.items = try ar.dupe(schema.ColumnChunk, rg.columns.items);
    rg.num_rows = 192;
    const cm = &rg.columns.items[2].meta_data.?;
    cm.codec = .UNCOMPRESSED;
    cm.dictionary_page_offset = 0;
    cm.data_page_offset = 0;
    cm.total_compressed_size = @intCast(chunk.items.len);
    cm.total_uncompressed_size = @intCast(chunk.items.len);
    cm.num_values = 192;
    const input: AggRowGroup = .{
        .rg = &rg,
        .meta = &meta,
        .src = .{ .bytes = chunk.items, .byte_origin = 0 },
        .filter = null,
        .read = &.{ false, false, true, false },
        .consumed = &.{ false, false, true, false },
    };
    var plain_rg = rg;
    plain_rg.columns.items = try ar.dupe(schema.ColumnChunk, rg.columns.items);
    plain_rg.num_rows = 64;
    const plain_cm = &plain_rg.columns.items[2].meta_data.?;
    plain_cm.dictionary_page_offset = null;
    plain_cm.total_compressed_size = @intCast(plain_chunk.items.len);
    plain_cm.total_uncompressed_size = @intCast(plain_chunk.items.len);
    plain_cm.num_values = 64;
    var plain_input = input;
    plain_input.rg = &plain_rg;
    plain_input.src.bytes = plain_chunk.items;
    const call = [_]expr_agg.AggCall{.{
        .func = .count_distinct,
        .arg = .{ .col_ref = .{ .col_idx = 2, .physical_type = .BYTE_ARRAY, .expr_type = .str } },
        .where = null,
        .alias = "d",
        .result = .i64,
    }};
    for ([_]bool{ false, true }) |encoded| for ([_]usize{ 64, 128, 192 }) |window| {
        test_scalar_distinct_inserts = 0;
        var acc = [_]expr_agg.Accumulator{.{ .distinct = .{} }};
        defer acc[0].distinct.deinit(a);
        const target: AggTarget = .{ .scalar = .{ .calls = &call, .accumulators = &acc } };
        try t.expectEqual(@as(?usize, 2), scalarByteDistinct(input, target, 1));
        var scratch = DecodeScratch.init(a);
        defer scratch.deinit();
        var region = RowGroupArena.init(a);
        defer region.deinit();
        var timings: Timings = .{};
        var budget: DecodeBudget = .{ .limit = 1 << 20 };
        const ws: AggWorkspace = .{
            .scratch = &scratch,
            .rg_arena = &region,
            .timings = &timings,
            .budget = &budget,
            .decode_batch_rows = window,
        };
        const count = try scanRGSliced(a, input, .ignore, .{ .encoded = encoded }, target, ws, &budget, &.{false}, 8192, window);
        try t.expectEqual(@as(?u64, 192), count);
        try t.expectEqual(@as(usize, 3), acc[0].distinct.count());
        const next = try scanRGSliced(a, plain_input, .ignore, .{ .encoded = encoded }, target, ws, &budget, &.{false}, 4096, window);
        try t.expectEqual(@as(?u64, 64), next);
        try t.expectEqual(@as(usize, 4), acc[0].distinct.count());
        try t.expectEqual(@as(usize, if (encoded) 2 else 0), test_scalar_distinct_inserts);
    };
    const source: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const args = [_]*const expr_ast.Expr{&source};
    const length: expr_ast.Expr = .{ .call = .{
        .func = .strlen,
        .args = @ptrCast(&args),
        .result_type = .i64,
        .depth = 2,
    } };
    const replacement = try @import("../expr/regex.zig").Replace.compile(ar, "^()([^/]*).*$", "\\1", "g");
    const key: expr_ast.Expr = .{ .call = .{
        .func = .regexp_replace,
        .args = @ptrCast(&args),
        .result_type = .str,
        .depth = 2,
        .replace = &replacement,
    } };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 },
        .{ .func = .count, .arg = source, .where = null, .alias = "n", .result = .i64 },
        .{ .func = .sum, .arg = length, .where = null, .alias = "s", .result = .i64 },
        .{ .func = .avg, .arg = length, .where = null, .alias = "a", .result = .avg_f64 },
        .{ .func = .min, .arg = source, .where = null, .alias = "lo", .result = .bytes },
        .{ .func = .max, .arg = source, .where = null, .alias = "hi", .result = .bytes },
    };
    const handled: [calls.len]bool = @splat(false);
    for ([_]usize{ 64, 128, 192 }) |window| {
        var tables: [2]expr_agg.GroupTable = undefined;
        for (&tables) |*table| table.* = expr_agg.GroupTable.init(a, 1 << 20);
        defer for (&tables) |*table| table.deinit();
        for (&tables, [_]bool{ false, true }) |*table, encoded| {
            const target: AggTarget = .{ .grouped = .{ .calls = &calls, .keys = &.{key}, .table = table, .pos_base = 0 } };
            try t.expectEqual(@as(?usize, 2), rewriteInput(target));
            var scratch = DecodeScratch.init(a);
            defer scratch.deinit();
            var region = RowGroupArena.init(a);
            defer region.deinit();
            var timings: Timings = .{};
            var budget: DecodeBudget = .{ .limit = 1 << 20 };
            const ws: AggWorkspace = .{
                .scratch = &scratch,
                .rg_arena = &region,
                .timings = &timings,
                .budget = &budget,
                .decode_batch_rows = window,
            };
            const kept = try scanRGSliced(a, input, .ignore, .{ .encoded = encoded }, target, ws, &budget, &handled, 8192, window);
            try t.expectEqual(@as(?u64, 192), kept);
            var shifted = target;
            shifted.grouped.pos_base = 192;
            const next = try scanRGSliced(a, plain_input, .ignore, .{ .encoded = encoded }, shifted, ws, &budget, &handled, 4096, window);
            try t.expectEqual(@as(?u64, 64), next);
        }
        try t.expectEqual(@as(usize, 2), tables[0].groupCount());
        try t.expectEqual(tables[0].groupCount(), tables[1].groupCount());
        for (0..tables[0].groupCount()) |g| {
            const other = try tables[1].getOrInsert(tables[0].keyAt(@intCast(g)), &calls, tables[0].first.items[g]);
            try t.expectEqual(tables[0].first.items[g], tables[1].first.items[other]);
            for (calls, 0..) |c, ai| {
                const x = try @import("../scan/materialize.zig").materializeOne(a, c, tables[0].readAcc(g, ai, calls.len));
                defer if (x == .s) a.free(x.s);
                const y = try @import("../scan/materialize.zig").materializeOne(a, c, tables[1].readAcc(other, ai, calls.len));
                defer if (y == .s) a.free(y.s);
                try t.expectEqualDeep(x, y);
            }
        }
        try t.expectEqual(@as(usize, 2), tables[1].groupCount());
    }
}

/// `scanRGForAgg`'s decode and fold, a slice of rows at a time. Null when some column has no sliced form.
/// At the end of the group, retained scratch is at most one eighth of the ledger it is charged to. A group that
/// still does not fit is refused.
/// A join's build columns, read by the query, as coded columns over the rows its lookup kept: after the filter, so
/// every selected row has a match. Virtual leaves have no chunk in any row group, so the decode loop passed them.
fn publishLookups(
    j: *const join_lookup.Join,
    ra: std.mem.Allocator,
    in: AggRowGroup,
    batch_cols: *std.ArrayList(filter_eval.Batch.Column),
    lookup: []?usize,
    sel: *const filter_selection.SelectionVector,
    /// The rows' slots, when the lookup captured them; else they come from the FK here.
    slots: []const u32,
    values: []const bool,
) !void {
    var at: ?[]const u32 = if (slots.len != 0) slots else null;
    for (j.payloads, 0..) |_, p| {
        const ci = j.virtual_base + p;
        if (ci >= in.read.len or !in.read[ci]) continue;
        const fk_pos = lookup[j.fk_leaf] orelse return error.BadColumn;
        if (at == null) {
            const more = try join_lookup.moreColumns(ra, batch_cols.items, lookup, j.fk_more);
            at = try join_lookup.slotsFor(j, batch_cols.items[fk_pos], more, sel, ra);
        }
        // Codes alone serve coded consumers (filters, CASE conditions, grouping); values only where one reads them.
        const col = try join_lookup.column(j, p, at.?, sel, ra, ci < values.len and values[ci]);
        lookup[ci] = batch_cols.items.len;
        try batch_cols.append(ra, col);
    }
}

/// Whether a row group's slots are worth capturing: the query reads a build column or folds a group-join.
fn joinSlots(j: *const join_lookup.Join, in: AggRowGroup) bool {
    if (j.group != null) return true;
    for (j.payloads, 0..) |_, p| {
        const ci = j.virtual_base + p;
        if (ci < in.read.len and in.read[ci]) return true;
    }
    return false;
}

/// One slot array per publishing join that captures (`joinSlots`; empty for one that does not), `rows` long; null when
/// none does.
fn joinSlotArrays(a: std.mem.Allocator, pubs: []const *const join_lookup.Join, in: AggRowGroup, rows: usize) !?[]const []u32 {
    var any = false;
    for (pubs) |j| any = any or joinSlots(j, in);
    if (!any) return null;
    const per = try a.alloc([]u32, pubs.len);
    for (pubs, per) |j, *sl| sl.* = if (joinSlots(j, in)) try a.alloc(u32, rows) else &.{};
    return per;
}

/// Whether the sliced decode takes this join: it publishes the build columns per slice from the slots the lookup
/// captured on its filter pass. A record-owned decode keeps the whole row group.
fn joinSliceable(target: AggTarget) bool {
    return !(target == .grouped and target.grouped.records != null);
}

/// The build columns of `j` a slice reads, from `at`, the slots of its rows: each at the position `lookup` gave it.
fn publishSlice(
    j: *const join_lookup.Join,
    sa: std.mem.Allocator,
    in: AggRowGroup,
    cols: []filter_eval.Batch.Column,
    lookup: []const ?usize,
    sel: *const filter_selection.SelectionVector,
    at: []const u32,
    values: []const bool,
) !void {
    for (j.payloads, 0..) |_, p| {
        const ci = j.virtual_base + p;
        if (ci >= in.read.len or !in.read[ci]) continue;
        cols[lookup[ci].?] = try join_lookup.column(j, p, at, sel, sa, ci < values.len and values[ci]);
    }
}

fn scanRGSliced(
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
    budget: *DecodeBudget,
    handled: []const bool,
    full: usize,
    stream_rows: usize,
) !?u64 {
    // A join the slices cannot take publishes only on the whole-row-group decode: refuse rather than read a build
    // column as absent.
    if (join_lookup.inFilter(in.filter) and !joinSliceable(target)) return error.JoinNeedsWholeRowGroup;
    return scanRGSlicedExact(gpa, in, stats, decode_options, target, ws, budget, handled, full, stream_rows, false);
}

/// `scanRGSliced`, folding exact DECIMAL aggregates a tile at a time when `exact_ok` and the target admits it
/// (`exact_tiles`). `error.ExactTilesAbandoned` when the tiles cannot take the row group; nothing reached the target.
fn scanRGSlicedExact(
    gpa: std.mem.Allocator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    decode_options: DecodeOptions,
    target: AggTarget,
    ws: AggWorkspace,
    budget: *DecodeBudget,
    handled: []const bool,
    full: usize,
    stream_rows: usize,
    exact_ok: bool,
) !?u64 {
    const num_rows: usize = if (in.subgroup) |subgroup| subgroup.rows.hi - subgroup.rows.lo else @intCast(@max(0, in.rg.num_rows));
    if (num_rows == 0) return null;
    const side = ws.charged orelse gpa;
    // Bitmap admission is optional; its refusal must not mark the decoder's allocator as refused.
    const seen_alloc = ws.planning_charged orelse side;
    const distinct_ci = if (decode_options.encoded) scalarByteDistinct(in, target, if (ws.budget) |b| b.workers else 1) else null;
    // A join's build columns publish per slice from the slots its lookup captured on the filter pass; a group-join
    // folds the slices into one partial for the row group. Neither has a reader to window pages by.
    const join = join_lookup.ofFilter(in.filter);
    const group = if (join) |j| j.group else null;
    const rewrite_ci = if (decode_options.encoded and join == null) rewriteInput(target) else null;
    var distinct_seen: ScalarDistinctSeen = .{};
    defer distinct_seen.deinit(seen_alloc);
    const pool = try poolOn(&ws.scratch.slice, side);
    // One eighth of the ledger this pool draws from. The next group can use the other seven eighths.
    const carry = core_memory.retainedCarry(if (ws.ledger) |l| l.limit else decode_options.expand_limit);
    defer pool.trimAbove(carry);
    const pages = pool.rowGroupArena();
    const pubs = try join_lookup.publishers(pages.allocator(), in.filter);
    var readers: std.ArrayList(SliceReader) = .empty;
    defer for (readers.items) |*r| r.deinit();
    const lookup = try pages.allocator().alloc(?usize, in.meta.schema.items.len);
    @memset(lookup, null);
    // The columns the whole-chunk path reads as levels only (`decodeLevelsOnly`), read so here too.
    const uses = try planCodeUses(pages.allocator(), in, target);
    if (group) |g| for (g.calls) |c| if (c.arg) |e| e.collectColumns(uses.value);
    const levels_only = try pages.allocator().alloc(bool, in.read.len);
    for (levels_only, 0..) |*l, ci| l.* = decode_options.encoded and target == .scalar and ci < uses.levels.len and
        uses.levels[ci] and !uses.code[ci] and !uses.value[ci];
    // Exact DECIMAL folds through tiles whose sums reach the table only once the row group has folded, so their size
    // cannot change which error wins (`exact_tiles`).
    var exact: ?exact_tiles.ExactTiles = null;
    if (exact_ok and group == null and exactTileTarget(in, target)) {
        const no_stats = for (handled) |h| {
            if (h) break false;
        } else true;
        if (no_stats) exact = try exact_tiles.ExactTiles.init(pages.allocator(), target.calls(), switch (target) {
            .grouped => |g| g.keys,
            .scalar => &.{},
        }, in.meta.schema.items.len);
        if (exact == null) return error.ExactTilesAbandoned;
    }
    // Payload columns are gated by the filter's survivors over the whole row group, as when it decodes whole.
    // A row subgroup's survivors count from its first row, and every reader seeks there (`gate_lead`).
    const found = try payloadColumns(pages.allocator(), in, target);
    // So are the filter columns the whole decode defers. The page indexes it loads decide which those are: a
    // page-indexed column is pruned by its own statistics there, not deferred, so it is not deferred here either.
    const page_indexes = try loadPageIndexes(pages.allocator(), in, stats);
    var gated = try GatedFilter.init(pages.allocator(), in, target, page_indexes);
    var published: usize = 0;
    if (join != null) {
        if (gated == null) gated = try GatedFilter.undeferred(pages.allocator(), in);
        if (try joinSlotArrays(pages.allocator(), pubs, in, num_rows)) |per| gated.?.slots = per;
    }
    reportGated(ws, in, found, if (gated) |g| g.deferred else null);
    // A gated filter takes its own pass even when the aggregates read only its columns, none of them payload.
    const payload: ?[]const bool = found orelse if (gated != null) blk: {
        const none = try pages.allocator().alloc(bool, in.read.len);
        @memset(none, false);
        break :blk none;
    } else null;
    // What each streamed string the fold also reads keeps of its first pass for the second (`plan.fusion`).
    const carried = try pages.allocator().alloc(?Kept, in.rg.columns.items.len);
    @memset(carried, null);
    var survivors: filter_selection.SelectionVector = undefined;
    if (payload) |p| survivors = (try filterSurvivors(
        pages.allocator(),
        side,
        in,
        target,
        decode_options,
        p,
        num_rows,
        ws,
        // The tiles' filter columns, read as codes, stay in cache a tile at a time as their payload does.
        if (exact != null and ws.decode_batch_rows != 0) @min(stream_rows, ws.decode_batch_rows) else stream_rows,
        exact != null,
        if (gated) |*g| g else null,
        carried,
    )) orelse
        return null;
    // A cap that was hit says the filter keeps too many rows for the second pass to be saved: this worker's later
    // row groups read the string whole, as they did before.
    for (carried) |k| if (k) |keep| if (keep.overflow) {
        pool.fusion_declined = true;
    };
    // The filter pass has released its readers. The same slots decode the payload.
    try openSlicedPayload(
        pages.allocator(),
        side,
        in,
        decode_options,
        target,
        pool,
        &readers,
        lookup,
        levels_only,
        payload,
        if (payload != null) &survivors else null,
        if (gated) |g| g.deferred else null,
        ws,
        if (exact) |*x| x else null,
        carried,
    ) orelse return null;
    // Each slice's build columns follow its readers' columns.
    for (pubs) |j| for (j.payloads, 0..) |_, p| {
        const ci = j.virtual_base + p;
        if (ci >= in.read.len or !in.read[ci]) continue;
        lookup[ci] = readers.items.len + published;
        published += 1;
    };
    var fold: ?join_lookup.GroupJoin.Fold = if (group) |g| .{ .g = g } else null;
    errdefer if (fold) |*f| f.deinit();
    const per_row = @max(1, full / num_rows);
    // Half of what the ledger has left, so another worker's slice still fits beside this one; slicing changes no
    // answer, only how many rows decode at once.
    const room = if (ws.ledger) |l| l.sliceAvailable() / 2 else std.math.maxInt(usize);
    const discovering = target == .grouped and target.grouped.table.discovery != null;
    const forced = if (ws.decode_batch_rows != 0 and (discovering or cacheExpressionsSafe(target) or exact != null))
        ws.decode_batch_rows
    else
        std.math.maxInt(usize);
    const slice_rows = sliceRows(@min(@min(budget.share(), room) / per_row, @min(forced, stream_rows)), num_rows);
    const reserved = @min(budget.limit, slice_rows * per_row);
    try budget.acquire(reserved);
    defer budget.release(reserved);

    const prof = ws.timings.prof;
    const t0 = nowMonoNs();
    var done: usize = 0;
    // Under a ledger, slices are cut by what rows took, not the footer's estimate, which can understate values by any
    // factor (DELTA_BYTE_ARRAY copies a prefix into every one): the first slice is the least, each next is what the
    // reservation, or the ledger's room, holds at the bytes a row of the last one took.
    var rows_now = if (ws.ledger != null) @min(slice_rows, 64) else slice_rows;
    // One arena for every slice, its pages kept from one to the next rather than faulted in afresh; what a row took is
    // measured on the first, when the arena holds nothing else. The worker's own row-group arena when it is a region
    // (nothing is on it by now: the row group starts over here), whose blocks are what the slice asked for; an
    // `ArenaAllocator` reserves past that, and its reservation was charged as if used.
    const on_region = ws.region != null and ws.rg_arena.region != null;
    // Retained across row groups. A later group's first slice may see an earlier group's high water, so its
    // bytes-per-row comes out high and the next slice gets smaller; it does not come out low.
    const slice = pool.scanArena();
    defer _ = slice.reset(.retain_capacity);
    var took: ?usize = null;
    var matched: u64 = 0;
    while (done < num_rows) {
        var page_cap: ?usize = null;
        if (distinct_ci orelse rewrite_ci) |ci| {
            const at = lookup[ci] orelse return error.BadColumn;
            const reader = &readers.items[at];
            const raw = &reader.raw.bytes;
            if (raw.options.any_dictionary) {
                enterChunk(reader.site.rg, reader.site.column);
                raw.options.fast_levels = true;
                // Keep a dictionary/PLAIN transition out of one window: otherwise the decoder has to expand the
                // window's dictionary prefix and the already-seen entries are hashed again as individual values.
                while (raw.pageValuesLeft() == 0) {
                    reader.resetPages();
                    raw.releaseExpansion();
                    reader.armBytePage(raw);
                    if (!try raw.nextPage()) return error.ShortDecode;
                    try reader.holdDictionary(raw);
                }
                if (rewrite_ci != null and raw.active != .rle_dict) {
                    raw.options.any_dictionary = false;
                } else page_cap = raw.pageValuesLeft();
            }
        }
        const n = nextSliceRows(readers.items, rows_now, done, num_rows, page_cap);
        defer done += n;
        if (on_region) ws.rg_arena.nextRowGroup() else _ = slice.reset(.retain_capacity);
        defer if (ws.ledger) |l| {
            const kept = if (on_region) ws.region.?.end else slice.queryCapacity();
            if (took == null) took = @max(1, kept / n);
            rows_now = sliceRows(@min(@min(reserved, l.sliceAvailable() / 2 + kept) / took.?, @min(forced, stream_rows)), num_rows);
        };
        const sa = if (on_region) ws.rg_arena.allocator() else slice.allocator();
        const cols = try sa.alloc(filter_eval.Batch.Column, readers.items.len + published);
        for (readers.items, cols[0..readers.items.len]) |*r, *c| {
            c.* = r.next(sa, n) catch |err| {
                // A record slice may read pages that the ordinary indexed plan skips. Replay establishes its error.
                if (in.filter != null and target == .grouped and target.grouped.records != null and isDecodeError(err))
                    return error.RetainedEncodingUnsupported;
                return err;
            };
        }
        const batch: filter_eval.Batch = .{ .cols = cols, .num_rows = n, .expr_batch_rows = ws.expr_batch_rows };
        var sel = if (payload != null)
            try survivors.window(sa, done, n)
        else
            try filter_selection.SelectionVector.init(sa, n);
        if (payload == null) if (in.filter) |f| try filter_eval.evaluate(f, &batch, &sel, lookup, sa);
        matched += if (in.filter != null) sel.count() else n;
        if (join != null) {
            const slots = gated.?.slots;
            for (pubs) |j| if (j.slot_index < slots.len and slots[j.slot_index].len != 0)
                try publishSlice(j, sa, in, cols, lookup, &sel, slots[j.slot_index][done..][0..n], uses.value);
            if (fold) |*f| {
                try f.add(sa, slots[0][done..][0..n], &batch, lookup, &sel);
                continue;
            }
        }
        // A window the filter emptied folds nothing: no group, no accumulator and no error comes of it. A sparse filter
        // would otherwise pay each fold's per-window setup (a coded key copies its dictionary) once per window. After
        // the join's slice: a build side publishes and folds per slice whatever the window holds.
        if (in.filter != null and exact == null and !discovering and sel.count() == 0) continue;
        const input_base = std.math.add(u64, in.row_base, done) catch return error.BadColumn;
        const window = try selectedWindow(&batch, &sel, input_base, null, n);
        if (exact) |*x| {
            var any_pull = false;
            const pulls = try sa.alloc(?exact_tiles.CodePull, cols.len);
            @memset(pulls, null);
            for (readers.items, pulls[0..readers.items.len]) |*rd, *p| {
                if (rd.stream_left != 0) {
                    p.* = .{ .ctx = rd, .pull = SliceReader.pullStream, .rows = rd.stream_left };
                    any_pull = true;
                } else p.* = null;
            }
            if (try x.fold(pages.allocator(), sa, cols, lookup, &sel, done, if (any_pull) pulls else null) == .abandon) {
                _ = exact_tiles.counters.abandoned.fetchAdd(1, .monotonic);
                return error.ExactTilesAbandoned;
            }
            continue;
        }
        switch (target) {
            .scalar => |s| {
                if (distinct_ci) |ci| if (!handled[0]) {
                    const at = lookup[ci] orelse return error.BadColumn;
                    const col = cols[at];
                    if (col == .string) {
                        if (col.string.codes != null) {
                            try distinct_seen.fold(seen_alloc, gpa, &s.accumulators[0].distinct, col.string, &sel);
                            if (distinct_seen.disabled) readers.items[at].raw.bytes.options.any_dictionary = false;
                            continue;
                        }
                        // A PLAIN page may follow a dictionary page within this chunk. The normal fold handles it
                        // exactly and subsequent pages can remain in the value lane.
                        readers.items[at].raw.bytes.options.any_dictionary = false;
                    }
                };
                if (ws.decode_batch_rows != 0 and cacheExpressionsSafe(target) and
                    try foldScalarCache(sa, gpa, s.calls, s.accumulators, handled, window.batch, lookup, &sel))
                    continue;
                if (try expr_agg.updateSharedInteger(sa, s.calls, s.accumulators, handled, window.batch, lookup, &sel))
                    continue;
                if (try foldScalarFloatPlan(
                    sa,
                    gpa,
                    s.calls,
                    s.accumulators,
                    handled,
                    window.batch,
                    lookup,
                    &sel,
                    ws.fold_context.winner_charge,
                )) continue;
                for (s.calls, s.accumulators, handled) |call, *acc, h| {
                    if (h) continue;
                    try expr_agg.updateOneWithCharge(sa, gpa, acc, call, window.batch, lookup, &sel, ws.fold_context.winner_charge);
                }
            },
            .grouped => |g| {
                if (g.records) |records| {
                    const emit_start = nowMonoNs();
                    try emitRecords(sa, records, window.batch, &sel, window.input_base, done, lookup);
                    if (records.* == .msd) profile.record(prof, .msd_emit, emit_start, nowMonoNs(), profile.args(.{}));
                    continue;
                }
                if (g.part != null) {
                    var shifted = target;
                    shifted.grouped.pos_base = g.pos_base + @as(u64, @intCast(done));
                    try foldGroupedWindows(
                        sa,
                        gpa,
                        shifted,
                        cols,
                        lookup,
                        &sel,
                        in.consumed,
                        decode_options.encoded,
                        ws.expr_batch_rows,
                        ws.budget,
                        null,
                        ws.fold_context,
                    );
                    continue;
                }
                if (g.dense) |d| switch (d) {
                    .tiles => |t| {
                        try t.take(sa, g.keys, in.file_index, in.rg_index, g.pos_base + done, window.batch, lookup, &sel);
                        ws.timings.paths.mark(.numbered_tiles);
                        continue;
                    },
                    .lanes => |l| if (!discovering and decode_options.encoded and try l.foldKeysWithFallback(
                        sa,
                        gpa,
                        g.keys,
                        in.file_index,
                        in.rg_index,
                        g.pos_base + done,
                        window.batch,
                        lookup,
                        &sel,
                        g.table,
                    )) {
                        ws.timings.paths.mark(.dense_fold);
                        continue;
                    },
                };
                const try_coded = !discovering and decode_options.encoded and (rewrite_ci != null or
                    (ws.decode_batch_rows != 0 and cacheExpressionsSafe(target)));
                const chunks: ChunkFold = .{
                    .gpa = gpa,
                    .table = g.table,
                    .calls = g.calls,
                    .keys = g.keys,
                    .lookup = lookup,
                    .consumed = in.consumed,
                    .budget = ws.budget,
                    .context = ws.fold_context,
                    .expr_batch_rows = ws.expr_batch_rows,
                    .try_coded = try_coded,
                };
                // First appearance counts rows from the row group's start, as when it decodes whole.
                _ = try chunks.fold(sa, cols, n, &sel, g.pos_base + done);
            },
        }
        if (discovering and target.grouped.table.discoveryDone(target.grouped.pos_base + done + n)) break;
    }
    if (fold) |*f| try f.finish(in.rg_index);
    if (exact) |*x| switch (target) {
        .grouped => |g| {
            // A partitioned worker's local table flushes as `foldGroupedWindows` flushes it, around the row group.
            if (g.part) |part| if (part.needsFlush(g.local.?, g.table)) try part.pump(g.local.?, g.table, 0);
            try x.finish(pages.allocator(), g.table, &.{}, g.pos_base);
            if (g.part) |part| try part.pump(g.local.?, g.table, matched);
        },
        .scalar => |s| try x.finish(pages.allocator(), null, s.accumulators, 0),
    };
    const t1 = nowMonoNs();
    ws.timings.decode_ns += @intCast(t1 - t0);
    profile.record(prof, .decode, t0, t1, profile.args(.{ in.file_index, in.rg_index, readers.items.len }));
    return matched;
}

/// Fold every call statistics can answer for this row group into its accumulator and mark it in `handled`. Returns
/// whether any call still needs the row group decoded.
fn foldFromStats(
    calls: []const expr_agg.AggCall,
    accumulators: []expr_agg.Accumulator,
    in: AggRowGroup,
    stats: agg_plan.StatsUse,
    handled: []bool,
    timings: *Timings,
) !bool {
    std.debug.assert(calls.len == accumulators.len);
    const t_stats_start = nowMonoNs();
    var answered: usize = 0;
    defer {
        const t_stats_end = nowMonoNs();
        timings.eval_ns += @intCast(t_stats_end - t_stats_start);
        profile.record(timings.prof, .stats_fold, t_stats_start, t_stats_end, profile.args(.{answered}));
    }
    var any_decode_required = false;
    for (calls, accumulators, handled) |call, *acc, *h| {
        if (stats == .ignore or !expr_agg.canStatShortCircuit(call, in.filter != null, stats == .trust)) {
            any_decode_required = true;
            continue;
        }
        if (try expr_agg.updateOneFromStats(acc, call, in.rg, in.meta)) {
            h.* = true;
            answered += 1;
        } else {
            any_decode_required = true;
        }
    }
    return any_decode_required;
}

test "a partial record batch gathers ascending original rows" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const values = [_]i32{ 1, 2, 3, 4 };
    const cols = [_]filter_eval.Batch.Column{.{ .i32 = .{ .values = &values } }};
    const rows: filter_eval.Batch = .{ .cols = &cols, .num_rows = values.len };
    var sel = try filter_selection.SelectionVector.init(testing.allocator, values.len);
    defer sel.deinit();
    sel.set(0, false);
    sel.set(2, false);
    const Capture = struct {
        n: usize = 0,
        ords: [2]u64 = undefined,
        vals: [2]i32 = undefined,
        fn start(_: *anyopaque, _: u64, _: usize) void {}
        fn batch(ctx: *anyopaque, view: SelectedBatch, _: []const ?usize) !void {
            const c: *@This() = @ptrCast(@alignCast(ctx));
            for (0..view.batch.num_rows) |i| {
                c.ords[c.n] = try view.ordinal(i);
                c.vals[c.n] = view.batch.cols[0].i32.values[i];
                c.n += 1;
            }
        }
    };
    var cap: Capture = .{};
    var arm: RecordSink = .{ .selected = .{
        .ctx = @ptrCast(&cap),
        .startFn = Capture.start,
        .batchFn = Capture.batch,
    } };
    try emitRecords(arena, &arm, &rows, &sel, 50, 7, &.{});
    try testing.expectEqual(@as(u64, 51), cap.ords[0]);
    try testing.expectEqual(@as(u64, 53), cap.ords[1]);
    try testing.expectEqual(@as(i32, 2), cap.vals[0]);
    try testing.expectEqual(@as(i32, 4), cap.vals[1]);
}

fn checkPartitionWindowScratch(a: std.mem.Allocator, n: usize, coded: bool) !void {
    const strings = try a.alloc([]const u8, n);
    defer a.free(strings);
    const text = try a.alloc([96]u8, n);
    defer a.free(text);
    for (strings, text, 0..) |*s, *buf, i| {
        s.* = try std.fmt.bufPrint(buf, "a distinct long key whose bytes must outlive grouping window {d:0>8}", .{i});
    }
    const ints = try a.alloc(i64, n);
    defer a.free(ints);
    for (ints, 0..) |*v, i| v.* = @intCast(i);
    const codes = try a.alloc(u32, n);
    defer a.free(codes);
    for (codes, 0..) |*code, i| code.* = @intCast(i);
    var cols = [_]filter_eval.Batch.Column{
        .{ .string = .{
            .values = if (coded) &.{} else strings,
            .dict = if (coded) strings else &.{},
            .codes = if (coded) codes else null,
            .max_def = 0,
        } },
        .{ .i64 = .{ .values = ints, .max_def = 0 } },
    };
    const keys = [_]expr_ast.Expr{
        .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } },
        .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } },
    };
    const calls = [_]expr_agg.AggCall{.{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 }};
    const Merge = struct {
        fn count(dst: *expr_agg.Accumulator, src: *expr_agg.Accumulator, _: std.mem.Allocator) !void {
            dst.count += src.count;
        }
    };
    var budget: expr_agg.SharedBudget = .{ .limit = 64 << 20 };
    defer std.debug.assert(budget.used.load(.monotonic) == 0);
    var part = try partagg.PartAgg.init(a, &budget, &calls, 0, Merge.count, 4, 4, 1, true);
    defer part.deinit();
    part.compact = true;
    try std.testing.expect(try part.admitPrivate(n, 100));
    var table = expr_agg.GroupTable.init(a, 0);
    table.shared = &budget;
    table.compact.configure(&calls);
    defer table.deinit();
    var local: partagg.Local = .{ .runs = &part.runs[0] };
    var sel = try filter_selection.SelectionVector.init(a, n);
    defer sel.deinit();
    var scratch_budget: expr_agg.SharedBudget = .{ .limit = 512 << 10 };
    var charged: @import("../memory.zig").Charged = .{ .child = a, .budget = &scratch_budget };
    var arena = RowGroupArena.init(charged.allocator());
    defer arena.deinit();
    const target: AggTarget = .{ .grouped = .{
        .calls = &calls,
        .keys = &keys,
        .table = &table,
        .pos_base = 0,
        .part = &part,
        .local = &local,
    } };
    try foldGroupedWindows(
        arena.allocator(),
        a,
        target,
        &cols,
        &.{ 0, 1 },
        &sel,
        &.{ coded, false },
        coded,
        null,
        null,
        null,
        .{},
    );
    try part.flush(&local, &table);
    try part.foldRuns(1);
    var groups: usize = 0;
    for (part.parts) |*p| {
        groups += p.table.groupCount();
        for (0..p.table.groupCount()) |g| {
            var tmp: [16]expr_agg.Accumulator = undefined;
            try std.testing.expectEqual(@as(u64, 1), p.table.readGroup(g, 1, &tmp)[0].count);
            const k = p.table.keyAt(g);
            const id = std.mem.readInt(i64, k[k.len - 8 ..][0..8], .little);
            try std.testing.expectEqual(@as(u64, @intCast(id)), p.table.first.items[g]);
            const len = std.mem.readInt(u32, k[1..5], .little);
            try std.testing.expectEqualStrings(strings[@intCast(id)], k[5..][0..len]);
        }
    }
    try std.testing.expectEqual(@as(usize, n), groups);
}

test "partition windows reuse charged scratch instead of retaining a row group's windows" {
    try checkPartitionWindowScratch(std.testing.allocator, 32_768, false);
}

test "partition window scratch keeps materialized dictionaries live across resets" {
    try checkPartitionWindowScratch(std.testing.allocator, 8192, true);
}

test "partition window scratch returns every charge on allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkPartitionWindowScratch, .{ 32, false });
}

test "scalar cache DAG shares nullable inputs without changing canonical sum blocks, including allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testScalarCache, .{});
}

fn testScalarCache(backing: std.mem.Allocator) !void {
    const testing = std.testing;
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    const n = 193;
    const values = try a.alloc(f64, n);
    const defs = try a.alloc(u32, n);
    for (values, defs, 0..) |*v, *d, i| {
        v.* = switch (i % 6) {
            0 => 1e16,
            1 => 1,
            2 => -1e16,
            3 => 0.1,
            4 => -0.0,
            else => std.math.nan(f64),
        };
        d.* = @intFromBool(i % 17 != 0);
    }
    var x: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var one: expr_ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var base: expr_ast.Expr = .{ .binop = .{
        .op = .add,
        .left = &x,
        .right = &one,
        .result_type = .f64,
        .depth = 2,
    } };
    var repeated = base;
    const square: expr_ast.Expr = .{ .binop = .{
        .op = .mul,
        .left = &base,
        .right = &repeated,
        .result_type = .f64,
        .depth = 3,
    } };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .sum, .arg = base, .result = .f64, .where = null, .alias = "s" },
        .{ .func = .sum, .arg = square, .result = .f64, .where = null, .alias = "ss" },
        .{ .func = .avg, .arg = base, .result = .avg_f64, .where = null, .alias = "a" },
        .{ .func = .count, .arg = base, .result = .i64, .where = null, .alias = "n" },
        .{ .func = .min, .arg = base, .result = .f64, .where = null, .alias = "lo" },
    };
    const cols = [_]filter_eval.Batch.Column{.{ .f64 = .{
        .values = values,
        .def_levels = defs,
        .max_def = 1,
        .has_nulls = true,
    } }};
    const batch: filter_eval.Batch = .{ .cols = &cols, .num_rows = n };
    for ([_]bool{ false, true }) |empty| {
        var sel = try filter_selection.SelectionVector.init(a, n);
        for (0..n) |i| sel.set(i, !empty and i % 3 != 1);
        var want: [calls.len]expr_agg.Accumulator = undefined;
        var got: [calls.len]expr_agg.Accumulator = undefined;
        for (calls, &want, &got) |call, *w, *g| {
            w.* = .init(call);
            g.* = .init(call);
            try expr_agg.updateOne(a, a, w, call, &batch, &.{0}, &sel);
        }
        var off: usize = 0;
        while (off < n) : (off += 64) {
            const count = @min(64, n - off);
            const col = try cols[0].sliceRows(off, count);
            const part: filter_eval.Batch = .{ .cols = &.{col}, .num_rows = count };
            const mask = try sel.alignedWindow(off, count);
            try testing.expect(try foldScalarCache(
                a,
                a,
                &calls,
                &got,
                &@as([calls.len]bool, @splat(false)),
                &part,
                &.{0},
                &mask,
            ));
        }
        for (want, got) |w, g| switch (w) {
            .sum_f => |expected| {
                try testing.expectEqual(expected != null, g.sum_f != null);
                if (expected) |v| {
                    try testing.expectEqual(@as(u64, @bitCast(v.sum)), @as(u64, @bitCast(g.sum_f.?.result())));
                    try testing.expectEqual(@as(u64, @bitCast(v.comp)), @as(u64, @bitCast(g.sum_f.?.comp)));
                }
            },
            .min_f => |expected| {
                try testing.expectEqual(expected != null, g.min_f != null);
                if (expected) |v| try testing.expectEqual(@as(u64, @bitCast(v)), @as(u64, @bitCast(g.min_f.?)));
            },
            .avg => |avg| {
                try testing.expectEqual(avg.count, g.avg.count);
                if (avg.count != 0) {
                    const wf = avg.floatSum();
                    const gf = g.avg.floatSum();
                    try testing.expectEqual(@as(u64, @bitCast(wf.sum)), @as(u64, @bitCast(gf.sum)));
                    try testing.expectEqual(@as(u64, @bitCast(wf.comp)), @as(u64, @bitCast(gf.comp)));
                }
            },
            .count => |count| try testing.expectEqual(count, g.count),
            else => unreachable,
        };
    }
}

test "foldScalarFloatPlan enforces cross-window first-fault parity and skips a lone DOUBLE" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const n = 256; // 4 windows at expr_batch_rows = 64
    const av = try a.alloc(i64, n);
    const bv = try a.alloc(i64, n);
    const dv = try a.alloc(i64, n);
    const fv = try a.alloc(f64, n);
    for (0..n) |i| {
        av[i] = @intCast(i + 1);
        bv[i] = @intCast((i % 7) + 1);
        dv[i] = 1;
        fv[i] = @floatFromInt(i);
    }
    const cols = [_]filter_eval.Batch.Column{
        .{ .i64 = .{ .values = av } },
        .{ .i64 = .{ .values = bv } },
        .{ .i64 = .{ .values = dv } },
        .{ .f64 = .{ .values = fv } },
    };
    const lookup = [_]?usize{ 0, 1, 2, 3 };
    var sel = try filter_selection.SelectionVector.init(a, n);
    const batch: filter_eval.Batch = .{ .cols = &cols, .num_rows = n, .expr_batch_rows = 64 };

    var ca: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    var cb: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    var cd: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64 } };
    var cf: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var lit_two: expr_ast.Expr = .{ .literal = .{ .i64 = 2 } };
    var lit_one: expr_ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var lit_half: expr_ast.Expr = .{ .literal = .{ .f64 = 0.5 } };
    var a_div_d: expr_ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &ca, .right = &cd, .result_type = .i64, .int = .i64, .depth = 2 } };
    var b_mul_b: expr_ast.Expr = .{ .binop = .{ .op = .mul, .left = &cb, .right = &cb, .result_type = .i64, .int = .i64, .depth = 2 } };
    const div_plus_mul: expr_ast.Expr = .{ .binop = .{ .op = .add, .left = &a_div_d, .right = &b_mul_b, .result_type = .i64, .int = .i64, .depth = 3 } };
    const mul_plus_div: expr_ast.Expr = .{ .binop = .{ .op = .add, .left = &b_mul_b, .right = &a_div_d, .result_type = .i64, .int = .i64, .depth = 3 } };
    var a_mul_2: expr_ast.Expr = .{ .binop = .{ .op = .mul, .left = &ca, .right = &lit_two, .result_type = .i64, .int = .i64, .depth = 2 } };
    const int_chain: expr_ast.Expr = .{ .binop = .{ .op = .add, .left = &a_mul_2, .right = &cb, .result_type = .i64, .int = .i64, .depth = 3 } };
    var f_mul: expr_ast.Expr = .{ .binop = .{ .op = .mul, .left = &cf, .right = &lit_half, .result_type = .f64, .depth = 2 } };
    const dbl_plus_intlit: expr_ast.Expr = .{ .binop = .{ .op = .add, .left = &f_mul, .right = &lit_one, .result_type = .f64, .depth = 3 } };

    // A lone DOUBLE has no sibling to share with.
    const dbl_calls = [_]expr_agg.AggCall{.{ .func = .sum, .arg = dbl_plus_intlit, .result = .f64, .where = null, .alias = "f" }};
    var dbl_accs = [_]expr_agg.Accumulator{.init(dbl_calls[0])};
    try testing.expect(!try foldScalarFloatPlan(a, a, &dbl_calls, &dbl_accs, &.{false}, &batch, &lookup, &sel, null));

    // Clean mixed INT + DOUBLE matches updateOne bit-for-bit.
    const mix_calls = [_]expr_agg.AggCall{
        .{ .func = .sum, .arg = int_chain, .result = .i64, .where = null, .alias = "i" },
        .{ .func = .sum, .arg = dbl_plus_intlit, .result = .f64, .where = null, .alias = "f" },
    };
    var want = [_]expr_agg.Accumulator{ .init(mix_calls[0]), .init(mix_calls[1]) };
    var got = [_]expr_agg.Accumulator{ .init(mix_calls[0]), .init(mix_calls[1]) };
    for (mix_calls, &want) |c, *w| try expr_agg.updateOne(a, a, w, c, &batch, &lookup, &sel);
    try testing.expect(try foldScalarFloatPlan(a, a, &mix_calls, &got, &.{ false, false }, &batch, &lookup, &sel, null));
    try testing.expectEqual(want[0].sum_i, got[0].sum_i);
    try testing.expectEqual(@as(u64, @bitCast(want[1].sum_f.?.result())), @as(u64, @bitCast(got[1].sum_f.?.sum)));

    // A DECIMAL sibling keeps its exact fold without disabling either shared lane.
    const price: expr_ast.Expr = .{ .literal = .{ .dec = .{
        .unscaled = 150,
        .spec = .{ .precision = 3, .scale = 2 },
        .f = 1.5,
    } } };
    const money: expr_agg.AggCall = .{ .func = .sum, .arg = price, .result = .dec, .where = null, .alias = "p" };
    const siblings = [_]expr_agg.AggCall{ money, dbl_calls[0], mix_calls[0] };
    for (2..4) |len| {
        var actual = [_]expr_agg.Accumulator{ .init(money), .init(dbl_calls[0]), .init(mix_calls[0]) };
        var expected = actual;
        for (siblings[0..len], expected[0..len]) |c, *acc| try expr_agg.updateOne(a, a, acc, c, &batch, &lookup, &sel);
        const handled: [3]bool = @splat(false);
        try testing.expect(try foldScalarFloatPlan(a, a, siblings[0..len], actual[0..len], handled[0..len], &batch, &lookup, &sel, null));
        try testing.expectEqualDeep(expected, actual);
    }

    // The shared root never overrides AVG's own seed.
    const avg: expr_agg.AggCall = .{ .func = .avg, .arg = dbl_plus_intlit, .result = .avg_f64, .where = null, .alias = "avg" };
    const pair = [_]expr_agg.AggCall{ dbl_calls[0], avg };
    for ([_]expr_agg.AvgState{ .{}, .fromFloatVal(42, 1) }) |seed| {
        var actual = [_]expr_agg.Accumulator{ .init(pair[0]), .{ .avg = seed } };
        var expected = actual;
        for (pair, &expected) |c, *acc| try expr_agg.updateOne(a, a, acc, c, &batch, &lookup, &sel);
        try testing.expect(try foldScalarFloatPlan(a, a, &pair, &actual, &.{ false, false }, &batch, &lookup, &sel, null));
        try testing.expectEqualDeep(expected, actual);
    }

    // Competing faults across windows: Window 1 (row 70) overflows b*b; Window 3 (row 200) divides by zero a//d.
    bv[70] = std.math.maxInt(i64);
    dv[200] = 0;

    const c_div_first = [_]expr_agg.AggCall{.{ .func = .sum, .arg = div_plus_mul, .result = .i64, .where = null, .alias = "x" }};
    var acc1 = [_]expr_agg.Accumulator{.init(c_div_first[0])};
    try testing.expectError(error.DivisionByZero, foldScalarFloatPlan(a, a, &c_div_first, &acc1, &.{false}, &batch, &lookup, &sel, null));

    const c_mul_first = [_]expr_agg.AggCall{.{ .func = .sum, .arg = mul_plus_div, .result = .i64, .where = null, .alias = "x" }};
    var acc2 = [_]expr_agg.Accumulator{.init(c_mul_first[0])};
    try testing.expectError(error.IntegerOverflowMul, foldScalarFloatPlan(a, a, &c_mul_first, &acc2, &.{false}, &batch, &lookup, &sel, null));

    const c_two_roots = [_]expr_agg.AggCall{
        .{ .func = .sum, .arg = a_div_d, .result = .i64, .where = null, .alias = "x" },
        .{ .func = .sum, .arg = b_mul_b, .result = .i64, .where = null, .alias = "y" },
    };
    var acc3 = [_]expr_agg.Accumulator{ .init(c_two_roots[0]), .init(c_two_roots[1]) };
    try testing.expectError(error.DivisionByZero, foldScalarFloatPlan(a, a, &c_two_roots, &acc3, &.{ false, false }, &batch, &lookup, &sel, null));
}

const ChunkFoldTest = struct {
    const Column = filter_eval.Batch.Column;
    const keys = [_]expr_ast.Expr{.{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } }};
    const value: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64 } };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .count, .arg = null, .result = .i64, .where = null, .alias = "c" },
        .{ .func = .sum, .arg = value, .result = .i64, .where = null, .alias = "s" },
    };
    /// No key or call reads this one.
    const placeholder: Column = .{ .string = .{ .values = &.{} } };

    fn over(table: *expr_agg.GroupTable, try_coded: bool) ChunkFold {
        return .{
            .gpa = std.testing.allocator,
            .table = table,
            .calls = &calls,
            .keys = &keys,
            .lookup = &.{ 0, 1, 2 },
            .budget = null,
            .context = .{},
            .try_coded = try_coded,
        };
    }

    fn expectGroup(table: *const expr_agg.GroupTable, group: usize, count: u64, sum: i128) !void {
        try std.testing.expectEqual(count, table.accumulators.items[group * calls.len].count);
        try std.testing.expectEqual(@as(?i128, sum), table.accumulators.items[group * calls.len + 1].sum_i);
    }
};

test "ChunkFold groups by code or by row, a chunk after another, and leaves the caller's columns alone" {
    const testing = std.testing;
    const T = ChunkFoldTest;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const values = [_]i64{ 1, 2, 3, 4, 5 };
    const narrow = [_]i64{ 10, 20, 10, 20, 10 };
    // Too wide a range to code without a dictionary.
    const wide = [_]i64{ 10, 10_000, 10, 10_000, 10 };
    const cases = [_]struct { keys: []const i64, try_coded: bool, coded: bool }{
        .{ .keys = &narrow, .try_coded = true, .coded = true },
        .{ .keys = &wide, .try_coded = true, .coded = false },
        .{ .keys = &narrow, .try_coded = false, .coded = false },
    };
    for (cases) |case| {
        const cols = [_]T.Column{
            .{ .i64 = .{ .values = case.keys } },
            T.placeholder,
            .{ .i64 = .{ .values = &values } },
        };
        var table = expr_agg.GroupTable.init(testing.allocator, 16 << 20);
        defer table.deinit();
        const chunks = T.over(&table, case.try_coded);
        for (0..2) |i| {
            // The same columns again, once the memory of the first chunk is gone.
            _ = arena.reset(.free_all);
            var sel = try filter_selection.SelectionVector.init(arena.allocator(), values.len);
            const coded = try chunks.fold(arena.allocator(), &cols, values.len, &sel, i * values.len);
            try testing.expectEqual(case.coded, coded);
        }
        try testing.expect(cols[0].i64.codes == null);
        try testing.expectEqual(@as(usize, 2), table.groupCount());
        try T.expectGroup(&table, 0, 6, 18);
        try T.expectGroup(&table, 1, 4, 12);
    }
}

test "regression: ChunkFold gathers a sparse selection past a placeholder column" {
    const testing = std.testing;
    const T = ChunkFoldTest;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const sa = arena.allocator();
    const cols = [_]T.Column{
        .{ .i64 = .{ .values = &.{ 10, 20, 10, 20, 10 } } },
        T.placeholder,
        .{ .i64 = .{ .values = &.{ 1, 2, 3, 4, 5 } } },
    };
    var sel = try filter_selection.SelectionVector.init(sa, 5);
    sel.mask[0] = 0b11010;
    var table = expr_agg.GroupTable.init(testing.allocator, 16 << 20);
    defer table.deinit();
    try testing.expect(!try T.over(&table, false).fold(sa, &cols, 5, &sel, 0));
    try testing.expectEqual(@as(usize, 2), table.groupCount());
    try T.expectGroup(&table, 0, 2, 6);
    try T.expectGroup(&table, 1, 1, 5);
}

test "regression: ChunkFold evaluates a computed argument in batches past a placeholder column" {
    const testing = std.testing;
    const T = ChunkFoldTest;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const sa = arena.allocator();
    const rows = 1024;
    const ks = try sa.alloc(i64, rows);
    const vs = try sa.alloc(f64, rows);
    for (ks, vs, 0..) |*k, *v, i| {
        k.* = @intCast(i % 2);
        v.* = @floatFromInt(i);
    }
    var x: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const calls = [_]expr_agg.AggCall{.{
        .func = .sum,
        .arg = .{ .binop = .{ .op = .add, .left = &x, .right = &x, .result_type = .f64, .depth = 2 } },
        .result = .f64,
        .where = null,
        .alias = "s",
    }};
    const cols = [_]T.Column{ .{ .i64 = .{ .values = ks } }, T.placeholder, .{ .f64 = .{ .values = vs } } };
    var sel = try filter_selection.SelectionVector.init(sa, rows);
    var table = expr_agg.GroupTable.init(testing.allocator, 16 << 20);
    defer table.deinit();
    var chunks = T.over(&table, true);
    chunks.calls = &calls;
    chunks.expr_batch_rows = 128;
    try testing.expect(try chunks.fold(sa, &cols, rows, &sel, 0));
    try testing.expectEqual(@as(f64, 2 * 512 * 511), table.accumulators.items[0].sum_f.?.result());
    try testing.expectEqual(@as(f64, 2 * 512 * 512), table.accumulators.items[1].sum_f.?.result());
}
