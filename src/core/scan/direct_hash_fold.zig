//! Production adaptive direct hash-group fold (G2): folds decoded rows directly from ungathered
//! `SelectedBatch` callbacks into L1/L2-resident open-addressed hash tables, flushes partial-group
//! chunks into per-worker radix partitions backed by fixed-size ledger-charged slabs, folds each
//! partition in parallel inside L2 cache, and pushes small LIMIT top-K heaps down to Phase 2.
//!
//! Zero K1/K2 byte records, zero `gatherRows` batch copying, and zero multi-million-row `AggValue`
//! slab materialization when `LIMIT` is bounded.
//!
//! Planner entry contract (`selectForAuto`):
//! - The fold answers exactly the queries whose plan without it is the generic hash route. Each line
//!   is a fact about the plan or the footers, and the route that keeps a query it holds for:
//!   - a dense domain: `dense_fold`;
//!   - a key the run codes: `coded_group_by` for a dictionary the footers show on some row group
//!     (`membership.dictionaryCodesChunk`, with encoding stats or without), a join-published coded
//!     key, or an integer the footers bound to fewer than `agg_coded.max_int_range` values;
//!   - but a dictionary with more than one entry in `rows_per_entry` rows codes nothing, and its
//!     query is the fold's;
//!   - and where a `GroupSink` takes the groups, or `HAVING` or a `LIMIT` cuts the answer in Phase 2,
//!     a coded key whose run would still hash `piped_hashed_tenths` of the rows is the fold's too
//!     (`KeyCoding.hashed`): it drops, ranks, or drains groups before building answer rows;
//!   - a bare LIMIT's first keys, and a scalar query: their own routes;
//!   - a count cut with two or more aggregates beside the count, and no filter: the sketch finds the
//!     winners and computes the payload for those groups alone;
//!   - a filter that leaves fewer than one row in `rows_per_entry`: the incumbent groups the
//!     survivors alone.
//!   Every other incumbent (`owner_groups` included) keeps its query. The rule reads only the plan
//!   and the footers, never a cache size or a worker count.
//! - The fold also needs query-ledger headroom for worker tables, partitions, live partials, and the
//!   Phase 2 merge peak, estimated from the budget, the rows and a bounded sample of the keys; a
//!   query that lacks it keeps the incumbent. That check prices the fold for the workers that will
//!   run and the host's L2, so close to the memory limit the route can differ with `-j` or the
//!   machine; the answer does not. A DOUBLE or FLOAT sum or average is priced on one worker and a
//!   fixed cache size (`canonical_f64_l2_bytes`), so its route and digits are the same at every `-j`.
//! - Grouped DOUBLE `SUM`/`AVG` (`direct_hash_fold_f64`) uses Neumaier compensated binary64
//!   summation over deterministic `(work_item, sub)` partition chunk ordering, guaranteeing bit-exact
//!   determinism across repeats and `-j` worker counts for a given memory setting and route.

const std = @import("std");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
comptime {
    // V2 structural guard: any field added/renamed on `AggCall` (e.g., future DISTINCT flag) must be
    // reviewed explicitly in `classifyCall` before compiling.
    const field_names = @typeInfo(expr_agg.AggCall).@"struct".field_names;
    const expected = [_][]const u8{
        "func",   "arg",   "where",   "alias", "default_name", "result",
        "offset", "state", "as_date", "q",     "sep",          "arg2",
    };
    if (field_names.len != expected.len) @compileError("AggCall field count changed; update direct_hash_fold.classifyCall");
    for (field_names, expected) |f_name, name| {
        if (!std.mem.eql(u8, f_name, name)) {
            @compileError("AggCall field layout changed (" ++ f_name ++ " vs " ++ name ++ "); update direct_hash_fold.classifyCall");
        }
    }
}

// Test-only counter: folds that began, admitted.
// Test-only counter: last worker count chosen in `runOnce`.
// Test-only counter: number of times Phase-2b `drawExact(answer_charge)` refused at runtime.
const testing = std.testing;
test "direct_hash_fold: child fold_budget isolates concurrent parent ledger traffic" {
    // 1. Child budget attached to parent ledger enforces limit, updates peak, stays at 0 across concurrent
    //    parent traffic (e.g. gated local reader windows), and still catches unreleased fold allocations.
    var parent: core_memory.SharedBudget = .{ .limit = 64 << 10 };
    _ = parent.drawExact(8 << 10).?;
    defer parent.release(8 << 10);

    var fold_budget: core_memory.SharedBudget = .{ .limit = parent.limit, .parent = &parent };
    var charged: core_memory.Charged = .{ .child = testing.allocator, .budget = &fold_budget };
    const ca = charged.allocator();

    const a1 = try ca.alloc(u8, 16 << 10);
    // Simulate concurrent gated reader charging & releasing on the parent ledger while fold is live.
    _ = parent.drawExact(12 << 10).?;
    try testing.expectEqual(@as(usize, 36 << 10), parent.used.load(.monotonic));
    try testing.expectEqual(@as(usize, 16 << 10), fold_budget.used.load(.monotonic));
    // Over-limit draw through child is refused against parent's remaining headroom.
    try testing.expectError(error.OutOfMemory, ca.alloc(u8, 40 << 10));
    try testing.expect(charged.refused.load(.monotonic));

    // Real leak check: before freeing `a1`, `fold_budget.used` reports the exact unreleased byte count.
    try testing.expectEqual(@as(usize, 16 << 10), fold_budget.used.load(.monotonic));
    ca.free(a1);
    // After freeing `a1`, `fold_budget.used == 0` even while parent still holds the concurrent reader's draw.
    try testing.expectEqual(@as(usize, 0), fold_budget.used.load(.monotonic));
    try testing.expectEqual(@as(usize, 20 << 10), parent.used.load(.monotonic));
    parent.release(12 << 10);
    try testing.expect(parent.peak.load(.monotonic) >= 36 << 10);
}
