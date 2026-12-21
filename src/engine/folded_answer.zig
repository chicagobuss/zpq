//! What was folded outside a scan, as the result a scan leaves for `aggregate.answerAggregate` to finish.

const std = @import("std");
const schema = @import("../core/schema.zig");
const core_memory = @import("../core/memory.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_agg = @import("../core/expr/agg.zig");
const result_program = @import("../core/result_program.zig");
const scan = @import("../core/scan.zig");
const scan_merge = @import("../core/scan/merge.zig");
const scan_worker = @import("../core/scan/worker.zig");
const owned_merge = @import("../core/scan/owned_merge.zig");
const materializeOne = @import("../core/scan/materialize.zig").materializeOne;
const scan_rows = @import("../core/scan/rows.zig");
const slot_sort = @import("../core/scan/slot_sort.zig");
const key_decode = @import("../core/scan/key_decode.zig");
const scan_count_cut = @import("../core/scan/count_cut.zig");
const scan_rank_cut = @import("../core/scan/rank_cut.zig");
const MergedSlot = scan_count_cut.MergedSlot;
const BoundQuery = @import("../core/scan/execute.zig").BoundQueryPhase;

pub const Answer = struct {
    result: scan.MultiAggResult,
    /// What the answer holds of the ledger until `deinit`.
    charge: usize,

    pub fn deinit(a: *Answer, gpa: std.mem.Allocator, budget: *core_memory.SharedBudget) void {
        a.result.deinit(gpa);
        budget.release(a.charge);
    }
};

/// The groups of `tables`, at least one, in the order their first rows came in. The caller still owns the tables, emptied
/// or not. `arena` outlives the answer, `scratch` only the call, and `lists` is charged to `budget`.
pub fn ofTables(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    lists: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    tables: []expr_agg.GroupTable,
    q: *const BoundQuery,
    meta: *const schema.FileMetaData,
    threads: usize,
    matched: u64,
    order: expr_ast.ResultOrder,
) !Answer {
    return ofTablesWith(gpa, arena, scratch, lists, budget, tables, q, meta, threads, matched, order, false);
}

/// Same as `ofTables`, but builds typed columns (`AggOutput.typed`) instead of an `AggValue` row slab.
pub fn ofTablesTyped(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    lists: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    tables: []expr_agg.GroupTable,
    q: *const BoundQuery,
    meta: *const schema.FileMetaData,
    threads: usize,
    matched: u64,
    order: expr_ast.ResultOrder,
) !Answer {
    return ofTablesWith(gpa, arena, scratch, lists, budget, tables, q, meta, threads, matched, order, true);
}

fn ofTablesWith(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    lists: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    tables: []expr_agg.GroupTable,
    q: *const BoundQuery,
    meta: *const schema.FileMetaData,
    threads: usize,
    matched: u64,
    order: expr_ast.ResultOrder,
    typed: bool,
) !Answer {
    for (tables) |*t| t.releaseSlack();
    // As past a scan: an answer of groups the tables admitted may hold the ceiling's slack past the limit.
    budget.limit += core_memory.finalize_allowance;
    defer budget.limit -= core_memory.finalize_allowance;

    const calls = q.calls;
    const keys = q.keys.?;
    const outputs = q.outputs.?;
    const key_types = try scratch.alloc(key_decode.KeyType, keys.len);
    for (keys, key_types) |k, *t| t.* = key_decode.keyTypeFromExpr(k);
    const cut_order = result_program.ResultProgram.cutOrder(order);
    var cut = scan_rank_cut.resultCut(outputs, calls, cut_order, false);
    if (cut) |*rc| {
        rc.key_types = key_types;
        rc.fixed_keys = tables[0].fixed_stride != 0;
        rc.memory = lists;
    }

    var groups: usize = 0;
    for (tables) |t| groups += t.groupCount();
    var slots: std.ArrayList(MergedSlot) = .empty;
    defer slots.deinit(lists);
    var accs: std.ArrayList(expr_agg.Accumulator) = .empty;
    defer {
        scan_merge.freeAccumulatorRanges(gpa, accs.items, threads);
        accs.deinit(lists);
    }
    const folded = tables.len > 1;
    const in_place = folded and scan_merge.mergesInPlace(calls, cut);
    if (groups > 0) {
        if (folded) {
            if (cut == null or !cut.?.ranking_first)
                try scan_merge.premergeLargeDistinctSets(gpa, scratch, lists, tables, calls, threads);
            const refs = try lists.alloc(scan_merge.MergeGroupRef, groups);
            defer lists.free(refs);
            scan_merge.finishGroupRanges(tables, refs, null, threads, false);
            try scan_merge.mergeFoldedRefs(gpa, lists, tables, refs, calls, threads, cut, in_place, &slots, &accs);
            if (cut) |rc| {
                if (rc.ranking_first) {
                    try scan_rank_cut.keepResultTop(gpa, lists, calls, rc, &slots, &accs);
                } else {
                    const count_cut: scan_count_cut.CountCut = .{ .a_idx = rc.a_idx, .k = rc.k };
                    try scan_count_cut.keepCountTop(gpa, lists, calls, count_cut, &slots, &accs);
                }
            }
        } else {
            const cut_ids = if (cut) |rc|
                try scan_rank_cut.resultLimitGroupsWithCut(scratch, &tables[0], calls, rc)
            else
                null;
            defer if (cut_ids) |ids| if (ids.len > 0) lists.free(ids);
            if (cut_ids) |ids| {
                try slots.ensureTotalCapacity(lists, ids.len);
                for (ids) |g| slots.appendAssumeCapacity(.{
                    .key = tables[0].keyAt(g),
                    .first = tables[0].first.items[g],
                    .idx = g,
                });
            } else {
                try slots.resize(lists, groups);
                scan_merge.finishGroupRanges(tables, null, slots.items, threads, false);
            }
        }
        try slot_sort.sortSlotsByFirst(lists, slots.items, threads);
    }

    const col_types = try scan.scan_binding.groupColTypes(arena, outputs, keys, calls, q.sources, meta);
    const src: scan_rows.RowSource = .{
        .slots = slots.items,
        .outputs = outputs,
        .calls = calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = if (folded) accs.items else tables[0].accumulators.items,
        .folded = folded,
        .in_place = if (in_place) tables else &.{},
        .single = if (folded) null else &tables[0],
        .fixed_keys = tables[0].fixed_stride != 0,
    };
    const bytes = scan_rows.answerBytesParallel(slots.items, col_types, key_types, typed, threads) +| src.winnerStringBytes();
    const charge = budget.drawExact(bytes) orelse return error.ExceededMemoryBudget;
    errdefer budget.release(charge);
    var output: scan.AggOutput = .{};
    errdefer output.deinit(gpa);
    if (typed) {
        output.typed = .{ .rows = 0, .columns = &.{} };
        try scan_rows.buildGroupColumns(gpa, &output.typed.?, src, col_types, threads);
    } else {
        const rows = try gpa.alloc([]const scan.AggValue, slots.items.len);
        @memset(rows, &.{});
        output.group_rows = rows;
        try scan_rows.buildGroupRows(gpa, &output.slab, src, rows, threads, null);
    }
    const names = try gpa.alloc([]const u8, outputs.len);
    @memset(names, "");
    output.group_cols = names;
    for (outputs, names) |out, *name| name.* = try gpa.dupe(u8, out.name);
    return .{ .charge = charge, .result = result(output, &.{}, col_types, q, matched) };
}

/// The one row of a query without GROUP BY. `sets` holds the states of all calls for one worker, then the next, and they
/// merge in that order; none at all is the answer over no rows. Their strings move into the answer, which alone is
/// charged from here on. `arena` outlives the answer.
pub fn ofAccumulators(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    sets: []expr_agg.Accumulator,
    q: *const BoundQuery,
    matched: u64,
) !Answer {
    const calls = q.calls;
    const states = try arena.alloc(expr_agg.Accumulator, calls.len);
    for (states, calls) |*state, call| state.* = .init(call);
    errdefer owned_merge.freeOwnedAccumulatorStrings(gpa, states);
    for (sets, 0..) |*from, i| try owned_merge.mergeOwnedAccumulator(&states[i % calls.len], from, gpa);
    // The states keep their strings beside the answer's copies.
    var bytes = 2 * scan_worker.ownedWinnerBytes(states);
    for (calls) |call| bytes += @sizeOf(scan.AggOutputItem) + call.alias.len;
    const charge = budget.drawExact(bytes) orelse return error.ExceededMemoryBudget;
    errdefer budget.release(charge);
    var output: scan.AggOutput = .{};
    errdefer output.deinit(gpa);
    const items = try gpa.alloc(scan.AggOutputItem, calls.len);
    @memset(items, .{ .alias = "", .value = .null_val });
    output.aggs = items;
    for (calls, states, items) |call, state, *item| {
        item.alias = try gpa.dupe(u8, call.alias);
        item.value = try materializeOne(gpa, call, state);
    }
    return .{ .charge = charge, .result = result(output, states, &.{}, q, matched) };
}

fn result(output: scan.AggOutput, states: []expr_agg.Accumulator, col_types: anytype, q: *const BoundQuery, matched: u64) scan.MultiAggResult {
    return .{
        .files_in = 0,
        .rows_in = @intCast(matched),
        .rows_scanned = @intCast(matched),
        .rows_matched = @intCast(matched),
        .bytes_in = 0,
        .row_groups_in = 0,
        .row_groups_pruned = 0,
        .cols_stat_pruned = 0,
        .timings = .{},
        .output = output,
        .state = .{
            .accumulators = states,
            .agg_calls = q.calls,
            .group_col_types = col_types,
            .agg_sources = q.sources,
        },
    };
}
