const std = @import("std");
const testing = std.testing;
const top_n = @import("top_n.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const BoundOutputColumn = @import("types.zig").BoundOutputColumn;
const Reason = @import("plan_types.zig").Reason;
const key_decode = @import("key_decode.zig");
const KeyType = key_decode.KeyType;
const output_values = @import("output_values.zig");
const SortKey = output_values.SortKey;
const orderSortKeys = output_values.orderSortKeys;
const orderByKey = output_values.orderByKey;
const sortKey = output_values.sortKey;
const materializeOne = @import("materialize.zig").materializeOne;
const freeOwnedAccumulatorStrings = @import("owned_merge.zig").freeOwnedAccumulatorStrings;
const count_cut = @import("count_cut.zig");
const MergedSlot = count_cut.MergedSlot;
const countCut = count_cut.countCut;
const countLimitGroups = count_cut.countLimitGroups;

pub const max_tie_keys = 4;

pub const TieKey = struct {
    key_idx: usize,
    descending: bool = false,
    nulls_first: bool = false,
};

pub const RankContext = struct {
    descending: bool = true,
    nulls_first: bool = false,
    tie_len: u8 = 0,
    tie_keys: [max_tie_keys]TieKey = undefined,
    key_types: []const KeyType = &.{},
    fixed_keys: bool = false,
};

pub const ResultCut = struct {
    a_idx: usize,
    k: usize,
    descending: bool = true,
    nulls_first: bool = false,
    ranking_first: bool = false,
    /// The ORDER BY starts with a group key: every order key is a tie key, `a_idx` ranks nothing, and its state
    /// merges as any payload's.
    key_rank: bool = false,
    tie_len: u8 = 0,
    tie_keys: [max_tie_keys]TieKey = undefined,
    key_types: []const KeyType = &.{},
    fixed_keys: bool = false,
    memory: ?std.mem.Allocator = null,

    /// The rank of `acc`, `a_idx`'s state; none under a key rank, whose order is all in the tie keys.
    pub fn rankOf(self: ResultCut, acc: expr_agg.Accumulator, calls: []const expr_agg.AggCall) !SortKey {
        return if (self.key_rank) .none else rankValue(acc, calls[self.a_idx]);
    }

    pub fn rankContext(self: ResultCut) RankContext {
        return .{
            .descending = self.descending,
            .nulls_first = self.nulls_first,
            .tie_len = self.tie_len,
            .tie_keys = self.tie_keys,
            .key_types = self.key_types,
            .fixed_keys = self.fixed_keys,
        };
    }
};

pub fn resultCutReason(
    outputs: []const BoundOutputColumn,
    calls: []const expr_agg.AggCall,
    order: expr_ast.ResultOrder,
    unordered: bool,
) Reason {
    if (countCut(outputs, calls, order) != null) return .result_cut;
    if (unordered) return .result_cut_unordered;
    if (order.keys.len == 0 or order.keys.len > 1 + max_tie_keys) return .result_cut_secondary_keys;
    if (order.keys[0].column < outputs.len and outputs[order.keys[0].column].source == .key) {
        // A group key first: the keys alone rank, the first-row ordinal breaking ties, as the answer's ORDER BY.
        if (order.keys.len > max_tie_keys or calls.len == 0 or calls[0].func == .count_distinct)
            return .result_cut_unsupported;
        for (order.keys) |ok| {
            if (ok.column >= outputs.len) return .result_cut_secondary_keys;
            const out = outputs[ok.column];
            if (out.source != .key or out.derived != null) return .result_cut_secondary_keys;
        }
        for (calls) |payload| if (payload.result == .avg_dec or (payload.result == .dec and payload.func == .sum))
            return .result_cut_fallible_payload;
        return .result_cut;
    }
    for (order.keys[1..]) |ok| {
        if (ok.column >= outputs.len) return .result_cut_secondary_keys;
        const out = outputs[ok.column];
        if (out.source != .key or out.derived != null) return .result_cut_secondary_keys;
    }
    if (order.keys[0].column >= outputs.len) return .result_cut_unsupported;
    const a = switch (outputs[order.keys[0].column].source) {
        .agg => |a| a,
        .key => return .result_cut_unsupported,
    };
    const call = calls[a];
    // A DOUBLE rank is cut only from final states: an order-sensitive plan merges ordered blocks into key-disjoint
    // parts before any cut (`planAggregate`'s `use_blocks`), and unordered plans stopped above.
    const numeric = switch (call.func) {
        .count => call.result == .i64,
        .sum, .min, .max => call.result == .i64 or call.result == .dec or call.result == .f64,
        .avg => call.result == .avg_dec or (call.result == .avg_f64 and call.arg != null),
        else => false,
    };
    if (!numeric) return .result_cut_unsupported;
    // Finalizing a losing DECIMAL sum/mean can error. Until its lane is also reduced, keep the full path.
    for (calls, 0..) |payload, i| if (i != a and
        (payload.result == .avg_dec or (payload.result == .dec and payload.func == .sum)))
        return .result_cut_fallible_payload;
    return .result_cut;
}

pub fn resultCut(
    outputs: []const BoundOutputColumn,
    calls: []const expr_agg.AggCall,
    order: expr_ast.ResultOrder,
    unordered: bool,
) ?ResultCut {
    // COUNT's established single-key descending paths, including unordered mode, remain unchanged.
    if (countCut(outputs, calls, order)) |c| return .{ .a_idx = c.a_idx, .k = c.k };
    const limit = order.limit orelse return null;
    if (order.keys.len == 0 or resultCutReason(outputs, calls, order, unordered) != .result_cut) return null;
    const key_rank = outputs[order.keys[0].column].source == .key;
    var cut: ResultCut = .{
        .a_idx = if (key_rank) 0 else outputs[order.keys[0].column].source.agg,
        .k = std.math.cast(usize, order.offset +| limit) orelse return null,
        .descending = order.keys[0].descending,
        .nulls_first = order.keys[0].nulls_first,
        .ranking_first = true,
        .key_rank = key_rank,
    };
    const ties = if (key_rank) order.keys else order.keys[1..];
    for (ties, 0..) |ok, ti| {
        cut.tie_keys[ti] = .{
            .key_idx = outputs[ok.column].source.key,
            .descending = ok.descending,
            .nulls_first = ok.nulls_first,
        };
    }
    cut.tie_len = @intCast(ties.len);
    return cut;
}

pub fn rankValue(acc: expr_agg.Accumulator, call: expr_agg.AggCall) !SortKey {
    return switch (acc) {
        .count => |c| .{ .int = @intCast(c) },
        .distinct => |d| .{ .int = @intCast(d.count()) },
        .sum_i, .min_i, .max_i => |v| if (v) |i| .{ .int = i } else .none,
        // Match sortKey(.avg): rounding the exact integer sum once, then dividing, also defines its ties.
        .avg => |a| if (expr_agg.avgSum(a)) |sum|
            .{ .float = sum / @as(f64, @floatFromInt(a.count)) }
        else
            .none,
        .sum_d => |d| decimalRank(try d.result(), call),
        // An avg and its avg_state pair rank by the same mean (`sortKey`), at the scale `Dec.avg` gives the argument.
        .avg_d => |d| if (try expr_agg.avgDecMean(call, d)) |v|
            .{ .dec = .{ .v = v, .spec = call.arg.?.decSpec().?.avg() } }
        else
            .none,
        .min_d, .max_d => |v| decimalRank(v, call),
        // The values `materializeOne` shows, so the cut ranks as the answer's ORDER BY does (`sortKey`).
        .sum_f => |v| if (v) |s| .{ .float = s.result() } else .none,
        .min_f, .max_f => |v| if (v) |f| .{ .float = f } else .none,
        else => unreachable,
    };
}

fn decimalRank(v: ?i128, call: expr_agg.AggCall) SortKey {
    return if (v) |i| .{ .dec = .{ .v = i, .spec = expr_agg.resultDec(call) } } else .none;
}

pub const RankItem = struct { value: SortKey, key: []const u8 = &.{}, first: u64, g: u32 };

fn orderPrimaryKey(a: SortKey, b: SortKey, descending: bool, nulls_first: bool) std.math.Order {
    const ord = orderSortKeys(a, b, descending);
    if (!nulls_first or (a == .none) == (b == .none)) return ord;
    return ord.invert();
}

fn worseRank(ctx: RankContext, a: RankItem, b: RankItem) std.math.Order {
    const ord = orderPrimaryKey(a.value, b.value, ctx.descending, ctx.nulls_first);
    if (ord != .eq) return top_n.worstFirst(ord, .eq);
    if (ctx.tie_len > 0 and ctx.key_types.len > 0) {
        var abuf: [48]u8 = undefined;
        var bbuf: [48]u8 = undefined;
        const ab = if (ctx.fixed_keys) expr_agg.canonicalKey(a.key, &abuf) else a.key;
        const bb = if (ctx.fixed_keys) expr_agg.canonicalKey(b.key, &bbuf) else b.key;
        for (ctx.tie_keys[0..ctx.tie_len]) |tk| {
            const va = key_decode.deserializeKeyColumnMode(undefined, ab, tk.key_idx, ctx.key_types, true) catch .null_val;
            const vb = key_decode.deserializeKeyColumnMode(undefined, bb, tk.key_idx, ctx.key_types, true) catch .null_val;
            const tord = orderByKey(va, vb, tk);
            if (tord != .eq) return top_n.worstFirst(tord, .eq);
        }
    }
    return top_n.worstFirst(.eq, std.math.order(a.first, b.first));
}
pub const RankHeap = std.PriorityQueue(RankItem, RankContext, worseRank);

pub fn pushRank(heap: *RankHeap, allocator: std.mem.Allocator, k: usize, item: RankItem) void {
    const compared = if (k != 0 and heap.count() == k) worseRank(heap.context, item, heap.peek().?) else .eq;
    switch (top_n.admission(k, heap.count(), compared)) {
        .skip => return,
        .append => {},
        .replace => _ = heap.pop(),
    }
    heap.push(allocator, item) catch unreachable; // capacity reserved before ranking
}

/// Scratch lives only during a cut, so quota follows actual allocation capacities, including reallocation overlap.
/// Source tables and their distinct sets keep their original allocator and ownership throughout the ranking pass.
pub const CutScratch = struct {
    parent: std.mem.Allocator,
    shared: ?*expr_agg.SharedBudget,
    denied: std.atomic.Value(bool) = .init(false),
    live: std.atomic.Value(usize) = .init(0),

    pub fn allocator(self: *CutScratch) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = noResize, .remap = noRemap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *CutScratch = @ptrCast(@alignCast(ctx));
        const charged = if (self.shared) |b| b.draw(len) orelse {
            self.denied.store(true, .monotonic);
            return null;
        } else 0;
        const ptr = self.parent.rawAlloc(len, alignment, ret) orelse {
            if (self.shared) |b| b.release(charged);
            return null;
        };
        if (self.shared) |b| b.release(charged - len);
        _ = self.live.fetchAdd(len, .monotonic);
        return ptr;
    }

    pub fn finish(self: *CutScratch) void {
        if (self.shared) |b| b.release(self.live.load(.monotonic));
    }

    fn noResize(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) bool {
        return false;
    }
    fn noRemap(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) ?[*]u8 {
        return null;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *CutScratch = @ptrCast(@alignCast(ctx));
        self.parent.rawFree(memory, alignment, ret);
        _ = self.live.fetchSub(memory.len, .monotonic);
        if (self.shared) |b| b.release(memory.len);
    }
};

pub fn resultLimitGroups(
    arena: std.mem.Allocator,
    table: *const expr_agg.GroupTable,
    outputs: []const BoundOutputColumn,
    calls: []const expr_agg.AggCall,
    order: expr_ast.ResultOrder,
    unordered: bool,
    memory: ?std.mem.Allocator,
) !?[]u32 {
    var cut = resultCut(outputs, calls, order, unordered) orelse return null;
    if (cut.tie_len > 0) return null;
    if (!cut.ranking_first) return countLimitGroups(arena, table, outputs, calls, order);
    cut.memory = memory;
    return resultLimitGroupsWithCut(arena, table, calls, cut);
}

pub fn resultLimitGroupsWithCut(
    arena: std.mem.Allocator,
    table: *const expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    cut: ResultCut,
) !?[]u32 {
    if (cut.tie_len > 0 and cut.key_types.len == 0) return null;
    if (!cut.ranking_first) {
        // Single-key descending COUNT cut: preserve exact fast integer heap.
        if (cut.k == 0) return &.{};
        if (table.groupCount() <= cut.k) return null;
        var scratch_c: CutScratch = .{ .parent = table.allocator, .shared = null };
        return rankLimitGroups(arena, table, calls, cut, &scratch_c) catch |e|
            return if (scratch_c.denied.load(.monotonic)) error.ExceededMemoryBudget else e;
    }
    var scratch: CutScratch = .{ .parent = table.allocator, .shared = null };
    return rankLimitGroups(arena, table, calls, cut, &scratch) catch |e|
        return if (scratch.denied.load(.monotonic)) error.ExceededMemoryBudget else e;
}

fn rankLimitGroups(
    arena: std.mem.Allocator,
    table: *const expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    cut: ResultCut,
    scratch: *CutScratch,
) !?[]u32 {
    if (table.groupCount() <= cut.k) return null;
    // A caller's charged allocator (`memory`) funds the heap beside the ids, so a partition cut running on many
    // workers draws the query ledger for both; its refusal is the caller's to translate.
    const sa = cut.memory orelse scratch.allocator();
    var heap = RankHeap.initContext(cut.rankContext());
    defer heap.deinit(sa);
    const k = @min(cut.k, table.groupCount());
    try heap.ensureTotalCapacity(sa, k);
    for (0..table.groupCount()) |g| {
        // Validate every rank, including losers and LIMIT 0, before dropping groups.
        const value = try cut.rankOf(table.readAcc(g, cut.a_idx, calls.len), calls);
        pushRank(&heap, sa, k, .{
            .value = value,
            .key = if (cut.tie_len > 0) table.keyAt(g) else &.{},
            .first = table.first.items[g],
            .g = @intCast(g),
        });
    }
    const ids = try (cut.memory orelse arena).alloc(u32, heap.count());
    for (ids, heap.items) |*id, item| id.* = item.g;
    return ids;
}

pub fn keepResultTop(
    gpa: std.mem.Allocator,
    lists: std.mem.Allocator,
    calls: []const expr_agg.AggCall,
    cut: ResultCut,
    slots: *std.ArrayList(MergedSlot),
    accs: *std.ArrayList(expr_agg.Accumulator),
) !void {
    if (slots.items.len <= cut.k) return;
    if (cut.tie_len > 0 and cut.key_types.len == 0) return;
    const ma = cut.memory orelse lists;
    var heap = RankHeap.initContext(cut.rankContext());
    defer heap.deinit(ma);
    try heap.ensureTotalCapacity(ma, cut.k);
    for (slots.items, 0..) |s, i| pushRank(&heap, ma, cut.k, .{
        .value = try cut.rankOf(accs.items[s.idx + cut.a_idx], calls),
        .key = if (cut.tie_len > 0) s.key else &.{},
        .first = s.first,
        .g = @intCast(i),
    });
    const kept = try ma.alloc(expr_agg.Accumulator, cut.k * calls.len);
    defer ma.free(kept);
    const keep = try ma.alloc(bool, slots.items.len);
    defer ma.free(keep);
    @memset(keep, false);
    for (heap.items) |item| keep[item.g] = true;
    var n: usize = 0;
    for (slots.items, keep) |s, kp| {
        const group = accs.items[s.idx..][0..calls.len];
        if (!kp) {
            freeOwnedAccumulatorStrings(gpa, group);
            continue;
        }
        @memcpy(kept[n * calls.len ..][0..calls.len], group);
        slots.items[n] = .{ .key = s.key, .first = s.first, .idx = n * calls.len };
        n += 1;
    }
    slots.shrinkRetainingCapacity(n);
    accs.clearRetainingCapacity();
    accs.appendSliceAssumeCapacity(kept);
}

test "result cut SUM: planner reports every explicit fallback" {
    const outputs = [_]BoundOutputColumn{.{ .source = .{ .agg = 0 }, .name = "s" }};
    var calls = [_]expr_agg.AggCall{.{ .func = .sum, .arg = null, .where = null, .alias = "s", .result = .i64 }};
    const order: expr_ast.ResultOrder = .{ .keys = &.{.{ .column = 0, .descending = false }}, .limit = 2 };
    try testing.expectEqual(.result_cut, resultCutReason(&outputs, &calls, order, false));
    try testing.expectEqual(.result_cut_unordered, resultCutReason(&outputs, &calls, order, true));
    try testing.expect(resultCut(&outputs, &calls, order, true) == null);
    const secondary: expr_ast.ResultOrder = .{
        .keys = &.{ .{ .column = 0, .descending = true }, .{ .column = 0, .descending = false } },
        .limit = 2,
    };
    try testing.expectEqual(.result_cut_secondary_keys, resultCutReason(&outputs, &calls, secondary, false));
    try testing.expect(resultCut(&outputs, &calls, secondary, false) == null);
    calls[0].result = .f64;
    try testing.expectEqual(.result_cut, resultCutReason(&outputs, &calls, order, false));
    try testing.expectEqual(.result_cut_unordered, resultCutReason(&outputs, &calls, order, true));
    calls[0].result = .i64;
    const payload = [_]expr_agg.AggCall{
        calls[0], .{ .func = .sum, .arg = null, .where = null, .alias = "d", .result = .dec },
    };
    try testing.expectEqual(.result_cut_fallible_payload, resultCutReason(&outputs, &payload, order, false));
    try testing.expect(resultCut(&outputs, &payload, order, false) == null);
    try testing.expect(resultCut(&outputs, &calls, .{ .keys = order.keys }, false) == null);
}

test "result cut extrema AVG DECIMAL: typed final ranks equal emitted sort keys including rounded ties" {
    const int_arg: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const dec_arg: expr_ast.Expr = .{ .col_ref = .{
        .col_idx = 0,
        .physical_type = .INT64,
        .expr_type = .dec,
        .dec = .{ .precision = 18, .scale = 4 },
    } };
    const states = [_]expr_agg.Accumulator{
        .{ .min_i = -(@as(i128, 1) << 100) }, .{ .max_i = (@as(i128, 1) << 100) },
        .{ .avg = expr_agg.AvgState.fromInt(9007199254740993, 1) }, // Distinct exact sums tie after f64 rounding.
        .{ .avg = expr_agg.AvgState.fromInt(9007199254740992, 1) },
        .{ .avg = .{} },
        .{ .min_d = -10001 },
        .{ .max_d = null },
        .{ .sum_d = .{ .lo = 12345, .n = 2 } },
        .{ .avg_d = .{ .lo = @bitCast(@as(i128, -5)), .hi = -1, .n = 2 } },
    };
    for (states) |state| for ([_]bool{ false, true }) |avg_state| {
        const dec = state == .min_d or state == .max_d or state == .sum_d or state == .avg_d;
        const func: expr_agg.AggFunc = switch (state) {
            .min_i, .min_d => .min,
            .max_i, .max_d => .max,
            .sum_d => .sum,
            else => .avg,
        };
        const call: expr_agg.AggCall = .{
            .func = func,
            .arg = if (dec) dec_arg else int_arg,
            .where = null,
            .alias = "v",
            .result = if (func == .avg)
                (if (dec) .avg_dec else .avg_f64)
            else
                (if (dec) .dec else .i64),
            .state = avg_state and func == .avg,
        };
        const got = try rankValue(state, call);
        const want = sortKey(try materializeOne(testing.allocator, call, state));
        for ([_]bool{ false, true }) |desc| try testing.expectEqual(.eq, orderSortKeys(want, got, desc));
    };
    const avg_call: expr_agg.AggCall = .{
        .func = .avg,
        .arg = int_arg,
        .where = null,
        .alias = "a",
        .result = .avg_f64,
    };
    try testing.expectEqual(.eq, orderSortKeys(
        try rankValue(states[2], avg_call),
        try rankValue(states[3], avg_call),
        true,
    ));
    const dec_call: expr_agg.AggCall = .{
        .func = .avg,
        .arg = dec_arg,
        .where = null,
        .alias = "a",
        .result = .avg_dec,
    };
    // -0.00025: avg's mean at DECIMAL(22, 8), which avg_state's pair ranks by as well.
    const exact = try rankValue(states[8], dec_call);
    try testing.expectEqual(@as(i128, -25000), exact.dec.v);
    try testing.expectEqual(@as(u8, 8), exact.dec.spec.scale);
    var state_call = dec_call;
    state_call.state = true;
    const pair = try rankValue(states[8], state_call);
    try testing.expectEqual(@as(i128, -25000), pair.dec.v);
    try testing.expectEqual(@as(u8, 8), pair.dec.spec.scale);
}

test "LE7 key-ordered tie-break cut: all-counts=1 strings, NULLS LAST/FIRST, ASC/DESC, and DECIMAL keys" {
    const a = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(a);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // 1. All counts = 1 over serialized STRING keys (including NULL key): ORDER BY c DESC, k ASC/DESC LIMIT 2.
    {
        const calls = [_]expr_agg.AggCall{.{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 }};
        const outputs = [_]BoundOutputColumn{
            .{ .source = .{ .key = 0 }, .name = "k" },
            .{ .source = .{ .agg = 0 }, .name = "c" },
        };
        var table = expr_agg.GroupTable.init(a, 1 << 20);
        defer table.deinit();

        const raw_keys = [_]?[]const u8{ "delta", null, "alpha", "charlie", "bravo" };
        for (raw_keys, 0..) |rk, i| {
            var kb: std.ArrayList(u8) = .empty;
            defer kb.deinit(a);
            if (rk) |s| {
                try kb.append(a, 1);
                try kb.appendSlice(a, &std.mem.toBytes(@as(u32, @intCast(s.len))));
                try kb.appendSlice(a, s);
            } else {
                try kb.append(a, 0);
            }
            const g = try table.getOrInsert(kb.items, &calls, i);
            table.accumulators.items[g].count = 1;
        }

        // ASC NULLS LAST -> keeps "alpha" (2) and "bravo" (4)
        const order_asc: expr_ast.ResultOrder = .{
            .keys = &.{
                .{ .column = 1, .descending = true },
                .{ .column = 0, .descending = false, .nulls_first = false },
            },
            .limit = 2,
        };
        var cut_asc = resultCut(&outputs, &calls, order_asc, false).?;
        cut_asc.key_types = &.{.string};
        const ids_asc = (try resultLimitGroupsWithCut(arena, &table, &calls, cut_asc)).?;
        try testing.expectEqual(@as(usize, 2), ids_asc.len);
        var saw_alpha = false;
        var saw_bravo = false;
        for (ids_asc) |g| {
            if (g == 2) saw_alpha = true;
            if (g == 4) saw_bravo = true;
        }
        try testing.expect(saw_alpha and saw_bravo);

        // DESC NULLS LAST -> keeps "delta" (0) and "charlie" (3)
        const order_desc: expr_ast.ResultOrder = .{
            .keys = &.{
                .{ .column = 1, .descending = true },
                .{ .column = 0, .descending = true, .nulls_first = false },
            },
            .limit = 2,
        };
        var cut_desc = resultCut(&outputs, &calls, order_desc, false).?;
        cut_desc.key_types = &.{.string};
        const ids_desc = (try resultLimitGroupsWithCut(arena, &table, &calls, cut_desc)).?;
        try testing.expectEqual(@as(usize, 2), ids_desc.len);
        var saw_delta = false;
        var saw_charlie = false;
        for (ids_desc) |g| {
            if (g == 0) saw_delta = true;
            if (g == 3) saw_charlie = true;
        }
        try testing.expect(saw_delta and saw_charlie);

        // ASC NULLS FIRST -> keeps NULL (1) and "alpha" (2)
        const order_nf: expr_ast.ResultOrder = .{
            .keys = &.{
                .{ .column = 1, .descending = true },
                .{ .column = 0, .descending = false, .nulls_first = true },
            },
            .limit = 2,
        };
        var cut_nf = resultCut(&outputs, &calls, order_nf, false).?;
        cut_nf.key_types = &.{.string};
        const ids_nf = (try resultLimitGroupsWithCut(arena, &table, &calls, cut_nf)).?;
        try testing.expectEqual(@as(usize, 2), ids_nf.len);
        var saw_null = false;
        saw_alpha = false;
        for (ids_nf) |g| {
            if (g == 1) saw_null = true;
            if (g == 2) saw_alpha = true;
        }
        try testing.expect(saw_null and saw_alpha);
    }

    // 2. DECIMAL(18,4) keys with ties at the cutoff (`g/dec_key` shape): fixed_keys = false serialized i128.
    {
        const calls = [_]expr_agg.AggCall{.{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 }};
        const outputs = [_]BoundOutputColumn{
            .{ .source = .{ .key = 0 }, .name = "dec" },
            .{ .source = .{ .agg = 0 }, .name = "c" },
        };
        var table = expr_agg.GroupTable.init(a, 1 << 20);
        defer table.deinit();
        const spec: expr_ast.Dec = .{ .precision = 18, .scale = 4 };
        const entries = [_]struct { v: i128, c: u64 }{
            .{ .v = 50000, .c = 5 }, // 5.0000, count 5 (clear winner)
            .{ .v = 30000, .c = 2 }, // 3.0000, tied at 2
            .{ .v = -10000, .c = 2 }, // -1.0000, tied at 2 (wins tie ASC!)
            .{ .v = 10000, .c = 2 }, // 1.0000, tied at 2
        };
        for (entries, 0..) |e, i| {
            var kb: [17]u8 = undefined;
            kb[0] = 1;
            std.mem.writeInt(i128, kb[1..17], e.v, .little);
            const g = try table.getOrInsert(&kb, &calls, i);
            table.accumulators.items[g].count = e.c;
        }
        const order: expr_ast.ResultOrder = .{
            .keys = &.{
                .{ .column = 1, .descending = true },
                .{ .column = 0, .descending = false },
            },
            .limit = 2,
        };
        var cut = resultCut(&outputs, &calls, order, false).?;
        cut.key_types = &.{.{ .dec = spec }};
        const ids = (try resultLimitGroupsWithCut(arena, &table, &calls, cut)).?;
        try testing.expectEqual(@as(usize, 2), ids.len);
        var saw0 = false;
        var saw2 = false;
        for (ids) |g| {
            if (g == 0) saw0 = true;
            if (g == 2) saw2 = true;
        }
        try testing.expect(saw0 and saw2);
    }
}
