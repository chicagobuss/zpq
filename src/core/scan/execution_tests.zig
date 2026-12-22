const std = @import("std");
const test_skip = @import("../../test_skip.zig");
const thrift_mod = @import("../thrift.zig");
const spawn_util = @import("../spawn.zig");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const hw = @import("../hw.zig");
const metadata = @import("../parquet/metadata.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const partagg = @import("../partagg.zig");
const filter_parser = @import("../filter/parser.zig");
const filter_prune = @import("../filter/prune.zig");
const Diag = @import("../diag.zig").Diag;
const worker_contracts = @import("worker_contracts.zig");
const Worker = worker_contracts.Worker;
const loadFixture = @import("test_support.zig").loadFixture;
const scan_materialize = @import("materialize.zig");
const materializeOne = scan_materialize.materializeOne;
const plan_types = @import("plan_types.zig");
const PlanInputs = plan_types.PlanInputs;
const ScanPlan = plan_types.ScanPlan;
const full_match_fixture = @import("test_support.zig").full_match_fixture;
const loadFullMatchFixture = @import("test_support.zig").loadFullMatchFixture;
const scan_plan_impl = @import("plan.zig");
const planAggregate = scan_plan_impl.planAggregate;
const applyCostRules = scan_plan_impl.applyCostRules;
const scan_execute = @import("execute.zig");
const runMultiAggregate = scan_execute.runMultiAggregate;
const explainAggregate = scan_execute.explainAggregate;
const integration_support = @import("integration_support.zig");
const SPAWN_FIXTURE_AGG = integration_support.SPAWN_FIXTURE_AGG;
const sameValue = integration_support.sameValue;
const runSketchedAndFree = integration_support.runSketchedAndFree;
const runFirstCutAndFree = integration_support.runFirstCutAndFree;
const runCensusAndFree = integration_support.runCensusAndFree;
const runDistinctCensusAndFree = integration_support.runDistinctCensusAndFree;
const nested_key_fixture = integration_support.nested_key_fixture;
const loadNestedKeyFixture = integration_support.loadNestedKeyFixture;
const freeResult = integration_support.freeResult;
const FullMatchQuery = integration_support.FullMatchQuery;
const runFullMatchQuery = integration_support.runFullMatchQuery;
const expectSameAnswer = integration_support.expectSameAnswer;
const checkFullMatchQuery = integration_support.checkFullMatchQuery;
const poisonChunks = integration_support.poisonChunks;
const unsigned_order_fixture = integration_support.unsigned_order_fixture;
const expectCountSum = integration_support.expectCountSum;
const deprecated_stats_fixture = integration_support.deprecated_stats_fixture;
const column_order_fixture = integration_support.column_order_fixture;
const nan_stats_fixture = integration_support.nan_stats_fixture;
const rewritten = integration_support.rewritten;
const expectPoisonCases = integration_support.expectPoisonCases;
const rg1Stats = integration_support.rg1Stats;
const selectList = integration_support.selectList;
const NoInPlaceResize = integration_support.NoInPlaceResize;
const scan_types = @import("types.zig");
const MultiAggArgs = scan_types.MultiAggArgs;
const SketchTopK = scan_types.SketchTopK;
const Input = scan_types.Input;
const output_values = @import("output_values.zig");
const DecValue = output_values.DecValue;
const testing = std.testing;
const test_fixtures = @import("../parquet/test_fixtures.zig");

// ============================================================
// Compile-time API check. Behavioral coverage is via the CLI
// regression suite + lambda integration tests.
// ============================================================
// ============================================================ Partial thread-spawn failure.
//
// `Thread.spawn` can fail partway through a loop (EAGAIN); leftover work must still run and started threads must still
// be joined. Driven through the seam in spawn.zig, since real spawn failure is not reproducible.
// ============================================================

test "runMultiAggregate: injected spawn failures don't change the answer" {
    // The scan workers, unlike the footer parsers, are the loop whose old `try spawn` returned while earlier threads
    // still read the arena the caller frees. Sizing is by decode volume, so a small fixture would test nothing.
    const fixture = "data/bench_types.parquet";
    const bytes = metadata.readFileSlice(fixture, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(bytes);

    const parallelism = 4;
    const inputs = [_]Input{.{ .name = fixture, .bytes = bytes }};

    const Answer = struct { sum: i128, rows: i64 };
    var baseline: ?Answer = null;
    for ([_]?usize{ null, 0, 1, parallelism - 1 }) |fail_after| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();

        if (fail_after) |n| spawn_util.injectFailureAfter(n);
        defer spawn_util.resetFailure();

        const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .aggregate = "sum(id) AS s",
            .parallelism = parallelism,
            // Force a real decode; otherwise the sum is answered from statistics and no worker ever runs.
            .scan_all = true,
        });
        defer freeResult(res);

        try testing.expectEqual(@as(usize, 1), res.output.aggs.len);
        const got: Answer = .{ .sum = res.output.aggs[0].value.i, .rows = res.rows_in };
        // Work dropped by a failed spawn and never picked up inline would show as a short row count.
        try testing.expect(got.rows > 0);

        if (baseline) |b| {
            try testing.expectEqual(b.sum, got.sum);
            try testing.expectEqual(b.rows, got.rows);
            // Prove the run took the failure path; one worker means nothing was tested.
            if (spawn_util.failuresInjected() == 0) {
                std.debug.print(
                    "spawn injection never fired (fail_after={?d}) — test is vacuous\n",
                    .{fail_after},
                );
                return error.TestUnexpectedResult;
            }
        } else {
            baseline = got;
        }
    }
}

test "partagg: same GROUP BY answer as the per-worker tables at every -j" {
    const bytes = (try loadFixture(full_match_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};
    const Q = struct {
        aggregate: []const u8,
        group_by: []const u8,
        /// False: the query must stay on the per-worker tables (float merge, or count distinct).
        part: bool,
        cap: usize = 0,
        probe: u64 = 0,
    };
    const queries = [_]Q{
        .{ .aggregate = "count(*) AS c, sum(ts) AS sm, min(ts) AS mn, max(ts) AS mx, avg(ts) AS a", .group_by = "b", .part = true },
        .{ .aggregate = "count(*) AS c, min(s) AS mn, max(s) AS mx", .group_by = "b", .part = true, .cap = 40, .probe = 80 },
        .{ .aggregate = "count(*) AS c, sum(ts) AS sm", .group_by = "s", .part = true, .cap = 30, .probe = 50 },
        .{ .aggregate = "count(*) AS c, sum(ts) AS sm", .group_by = "n", .part = true, .cap = 40, .probe = 80 },
        .{ .aggregate = "sum(x) AS sx", .group_by = "b", .part = false },
        .{ .aggregate = "count(DISTINCT ts) AS d", .group_by = "b", .part = false },
    };
    for (queries) |q| for ([_]usize{ 1, 3, 8 }) |j| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const base = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .aggregate = q.aggregate,
            .group_by = q.group_by,
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .scan_all = true,
        });
        const want = try runMultiAggregate(testing.allocator, arena_state.allocator(), base);
        defer freeResult(want);
        var args = base;
        args.partagg = true;
        args.part_cap = q.cap;
        args.part_probe = q.probe;
        const got = try runMultiAggregate(testing.allocator, arena_state.allocator(), args);
        defer freeResult(got);
        try testing.expectEqual(q.part, got.part_agg);
        expectSameAnswer(want, got) catch |err| {
            std.debug.print("partagg -j{d} {s} GROUP BY {s}\n", .{ j, q.aggregate, q.group_by });
            return err;
        };
    };
}

test "partagg: shared partitions fit the small GROUP BY budget" {
    // Round 6 repro: one worker plus 32 shared tables. Worker-only block sizing strands quota during the flush.
    const path = "ci/fixtures/parquet/partagg_budget.parquet";
    const bytes = try metadata.readFileSlice(path, testing.allocator);
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const res = try @import("test_support.zig").runAgg(testing.allocator, arena.allocator(), .{
        .inputs = &inputs,
        .group_by = "k",
        .aggregate = "count(*) AS c",
        .partagg = true,
        .parallelism = 1,
        .max_memory = 256000,
    });
    defer freeResult(res);
    try testing.expect(res.part_agg);
    const rows = res.output.group_rows.?;
    try testing.expectEqual(@as(usize, 1000), rows.len);
    for (rows, 0..) |row, i| {
        try testing.expectEqual(@as(i64, @intCast(i)), row[0].i);
        try testing.expectEqual(@as(i64, 1), row[1].i);
    }
}

test "partagg: a spawn failure does not change the answer" {
    const bytes = (try loadFixture(full_match_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};
    // The baseline's accumulators borrow its arena, so that arena outlives the comparisons.
    var base_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer base_arena.deinit();
    const baseline = try @import("test_support.zig").runAgg(testing.allocator, base_arena.allocator(), .{
        .inputs = &inputs,
        .aggregate = "count(*) AS c, sum(ts) AS sm, min(s) AS mn",
        .group_by = "n",
        .parallelism = 4,
        .min_bytes_per_worker = 1,
        .partagg = true,
        .part_cap = 40,
        .part_probe = 80,
        .scan_all = true,
    });
    defer freeResult(baseline);
    try testing.expect(baseline.part_agg);
    for ([_]usize{ 0, 1, 3 }) |fail_after| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        spawn_util.injectFailureAfter(fail_after);
        defer spawn_util.resetFailure();
        const got = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(ts) AS sm, min(s) AS mn",
            .group_by = "n",
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .partagg = true,
            .part_cap = 40,
            .part_probe = 80,
            .scan_all = true,
        });
        defer freeResult(got);
        expectSameAnswer(baseline, got) catch |err| {
            std.debug.print("partagg spawn fail_after={d}\n", .{fail_after});
            return err;
        };
        if (spawn_util.failuresInjected() == 0) {
            std.debug.print("partagg spawn injection never fired (fail_after={d})\n", .{fail_after});
            return error.TestUnexpectedResult;
        }
    }
}

test "runMultiAggregate: skewed work does not let idle workers strand the budget" {
    // Its budget fits only a table that grows without a copy: off Linux each growth overlaps the old table.
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    // Blocks sized as a fraction of the whole budget rather than of each worker's share let fifteen barely-grouping
    // workers strand most of the pool at -j16. Admission cannot depend on worker count when live state fits the budget.
    const heavy = "ci/fixtures/parquet/spawn_budget_a.parquet";
    const light = "ci/fixtures/parquet/spawn_budget_b.parquet";
    var bytes: [2][]u8 = undefined;
    var loaded: usize = 0;
    defer for (bytes[0..loaded]) |b| testing.allocator.free(b);
    for ([_][]const u8{ heavy, light }, 0..) |f, i| {
        bytes[i] = metadata.readFileSlice(f, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{f});
                return error.SkipZigTest;
            }
            return err;
        };
        loaded += 1;
    }

    var inputs: [16]Input = undefined;
    inputs[0] = .{ .name = heavy, .bytes = bytes[0] };
    for (inputs[1..]) |*in| in.* = .{ .name = light, .bytes = bytes[1] };

    // The fixed budget includes modest headroom for the surviving groups and must be enough at any -j.
    for ([_]usize{ 1, 4, 16 }) |parallelism| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();

        const res = @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .filter = "group_key < 1001",
            .aggregate = SPAWN_FIXTURE_AGG,
            .group_by = "group_key",
            .parallelism = parallelism,
            .max_memory = 710000,
            // Per-worker tables: ordered float results need room for a block's partials too (the next test).
            .unordered = true,
        }) catch |err| {
            std.debug.print(
                "-j{d}: skewed work rejected a query with 10% headroom: {s}\n",
                .{ parallelism, @errorName(err) },
            );
            return err;
        };
        defer freeResult(res);
        try testing.expectEqual(@as(usize, 1001), (res.output.group_rows orelse return error.TestUnexpectedResult).len);
    }
}

test "runMultiAggregate: --max-memory means the same thing at every -j" {
    // One integer group in the fixed table: 16 slots, the 9-byte key, and the accumulator and first arrays at
    // their first growth step. That footprint has to be enough at -j1 and, because the tables share one budget,
    // at every larger -j too.
    const one_group = 1361;
    const files = [_][]const u8{
        "ci/fixtures/parquet/spawn_budget_a.parquet",
        "ci/fixtures/parquet/spawn_budget_b.parquet",
    };
    var bytes: [files.len][]u8 = undefined;
    var loaded: usize = 0;
    defer for (bytes[0..loaded]) |b| testing.allocator.free(b);
    for (files, 0..) |f, i| {
        bytes[i] = metadata.readFileSlice(f, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{f});
                return error.SkipZigTest;
            }
            return err;
        };
        loaded += 1;
    }
    var inputs: [files.len]Input = undefined;
    for (files, 0..) |f, i| inputs[i] = .{ .name = f, .bytes = bytes[i] };

    for ([_]usize{ 1, 2, 4 }) |parallelism| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();

        const res = @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .filter = "group_key = 0",
            .aggregate = SPAWN_FIXTURE_AGG,
            .group_by = "group_key",
            .parallelism = parallelism,
            .max_memory = one_group,
            .unordered = true,
        }) catch |err| {
            std.debug.print(
                "-j{d}: a GROUP BY that fits {d} bytes at -j1 was rejected: {s}\n",
                .{ parallelism, one_group, @errorName(err) },
            );
            return err;
        };
        defer freeResult(res);
        try testing.expectEqual(@as(usize, 1), (res.output.group_rows orelse return error.TestUnexpectedResult).len);
    }
    // Ordered float sums keep a block's partials beside the merged sums: twice one group's room is enough at every
    // -j. Integer results merge in any order, so they need no more than unordered (the min/max query below).
    for ([_]usize{ 1, 2, 4 }) |parallelism| {
        for ([_]struct { agg: []const u8, budget: usize }{
            .{ .agg = SPAWN_FIXTURE_AGG, .budget = one_group * 2 },
            .{ .agg = "count(*) AS n, min(group_key) AS lo, max(group_key) AS hi", .budget = 800 },
        }) |c| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const res = @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
                .inputs = &inputs,
                .filter = "group_key = 0",
                .aggregate = c.agg,
                .group_by = "group_key",
                .parallelism = parallelism,
                .max_memory = c.budget,
            }) catch |err| {
                std.debug.print("-j{d}: ordered {s} rejected at {d} bytes: {s}\n", .{
                    parallelism, c.agg[0..@min(c.agg.len, 24)], c.budget, @errorName(err),
                });
                return err;
            };
            defer freeResult(res);
            try testing.expectEqual(@as(usize, 1), (res.output.group_rows orelse return error.TestUnexpectedResult).len);
        }
    }
}

test "runMultiAggregate: a COUNT-descending cut merges only groups that can make it, and answers the same" {
    const path = "ci/fixtures/parquet/topk_skew.parquet";
    const bytes = metadata.readFileSlice(path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Cut = struct { order: expr_ast.ResultOrder, prunes: bool };
    const cuts = [_]Cut{
        .{ .order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 }, .prunes = true },
        .{ .order = .{ .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = true } }, .limit = 3, .offset = 5 }, .prunes = true },
        .{ .order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 1 }, .prunes = true },
        .{ .order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 0 }, .prunes = true },
        // No ORDER BY: the first groups to appear.
        .{ .order = .{ .limit = 10 }, .prunes = true },
        .{ .order = .{ .limit = 4, .offset = 7 }, .prunes = true },
        // Ascending COUNT also cuts via ResultCut; string aggregates and unlimited orders merge in full.
        .{ .order = .{ .keys = &.{.{ .column = 1, .descending = false }}, .limit = 10 }, .prunes = true },
        .{ .order = .{ .keys = &.{.{ .column = 2, .descending = true }}, .limit = 10 }, .prunes = false },
        .{ .order = .{ .keys = &.{.{ .column = 1, .descending = true }} }, .prunes = false },
    };
    // `v` is unique per row: every count ties at 1, the threshold cannot prune, and the cut falls to the merge's
    // per-partition count heap (or the one-table heap), which must break the ties as the full sort does.
    for ([_][]const u8{ "k", "n", "v" }) |key| {
        for ([_]usize{ 1, 2, 4, 8 }) |parallelism| {
            for (cuts) |cut| {
                var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
                defer arena_state.deinit();
                const arena = arena_state.allocator();
                const select_cols = try selectList(arena, &.{ key, "count(*) AS c", "min(v) AS lo", "max(v) AS hi" });
                var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                    .inputs = &inputs,
                    .aggregate = "count(*) AS c, min(v) AS lo, max(v) AS hi",
                    .group_by = key,
                    .select_cols = select_cols,
                    .parallelism = parallelism,
                });
                var whole = try runMultiAggregate(testing.allocator, arena, args);
                defer whole.deinit(testing.allocator);
                args.result_order = cut.order;
                var cut_res = try runMultiAggregate(testing.allocator, arena, args);
                defer cut_res.deinit(testing.allocator);

                const all_groups = whole.output.group_rows.?.len;
                const merged = cut_res.output.group_rows.?.len;
                // Key-ordered tie-breaks prune during the cut even when every group ties at count = 1.
                if (cut.prunes) try testing.expect(merged < all_groups / 10) else try testing.expectEqual(all_groups, merged);
                try whole.output.applyResultOrder(testing.allocator, cut.order);
                try cut_res.output.applyResultOrder(testing.allocator, cut.order);
                const want = whole.output.group_rows.?;
                const got = cut_res.output.group_rows.?;
                try testing.expectEqual(want.len, got.len);
                for (want, got) |w, g| for (w, g) |a, b| try testing.expect(sameValue(a, b));
            }
        }
    }
}

test "runMultiAggregate: a sketched COUNT cut answers as the full scan, certified or not" {
    const path = "ci/fixtures/parquet/topk_skew.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Outcome = SketchTopK.Outcome;
    const cuts = [_]expr_ast.ResultOrder{
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3 },
        // Ties at the cut broken by the key, past an offset.
        .{ .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } }, .limit = 4, .offset = 2 },
        // Not a COUNT-descending cut: never sketched.
        .{ .keys = &.{.{ .column = 1, .descending = false }}, .limit = 3 },
    };
    const configs = [_]SketchTopK{
        .{},
        // Few cells: collisions inflate the bound.
        .{ .cell_bits = 8, .admit_per_row = 1 },
        .{ .certify = false },
        // When the cells bail: the census riding along the count pass, then dropped early by a worker's cells, then
        // counting in a pass of its own, and none.
        .{ .cell_bits = 8, .admit_per_row = 1, .fuse_census = true },
        .{ .cell_bits = 8, .admit_per_row = 1, .fuse_census = true, .census_check_rows = 64 },
        .{ .cell_bits = 8, .admit_per_row = 1, .fuse_census = false },
        .{ .cell_bits = 8, .admit_per_row = 1, .census = false },
    };
    var seen = std.EnumSet(Outcome){};
    // `k` is skewed and has nulls, `n` is a fixed-width key, `v` is unique (every count ties at 1).
    for ([_][]const u8{ "k", "n", "v", "k, n" }) |key| for ([_]?[]const u8{ null, "n < 12" }) |filter| {
        for ([_]usize{ 1, 3 }) |parallelism| for (cuts) |cut| for (configs) |cfg_in| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const first_key = key[0 .. std.mem.indexOfScalar(u8, key, ',') orelse key.len];
            const select_cols = try selectList(arena, &.{ first_key, "count(*) AS c", "min(v) AS lo" });
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                .inputs = &inputs,
                .ndv_policy = false,
                .filter = filter,
                .aggregate = "count(*) AS c, min(v) AS lo",
                .group_by = key,
                .select_cols = if (std.mem.eql(u8, key, first_key)) select_cols else null,
                .parallelism = parallelism,
                .min_bytes_per_worker = 1,
                .result_order = cut,
            });
            var want = try runMultiAggregate(testing.allocator, arena, args);
            defer want.deinit(testing.allocator);
            var outcome: Outcome = .ineligible;
            var cfg = cfg_in;
            cfg.outcome = &outcome;
            args.sketch_topk = cfg;
            var got = try runMultiAggregate(testing.allocator, arena, args);
            defer got.deinit(testing.allocator);
            seen.insert(outcome);
            try testing.expectEqual(want.rows_in, got.rows_in);
            try testing.expectEqual(want.rows_scanned, got.rows_scanned);
            try testing.expectEqual(want.rows_matched, got.rows_matched);
            try want.output.applyResultOrder(testing.allocator, cut);
            try got.output.applyResultOrder(testing.allocator, cut);
            const w = want.output.group_rows.?;
            const g = got.output.group_rows.?;
            try testing.expectEqual(w.len, g.len);
            for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
        };
    };
    for ([_]Outcome{ .ineligible, .bailed, .certified, .fell_back, .census }) |o| try testing.expect(seen.contains(o));
}

test "runMultiAggregate: computed-key early bail stops scan, works with spill, and retries sketch on refusal" {
    // The stop needs two workers scanning at once, which one core never gives.
    if ((std.Thread.getCpuCount() catch 1) < 2) return error.SkipZigTest;
    const path = "ci/fixtures/parquet/topk_skew.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Outcome = SketchTopK.Outcome;
    const cut: expr_ast.ResultOrder = .{
        .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } },
        .limit = 5,
    };
    const agg = "count(*) AS c, sum(n) AS s, min(v) AS lo";

    // Computed string and integer keys with >1 worker, both without and with PartAgg spilling armed.
    for ([_][]const u8{ "substr(k, 1, 6) AS g", "upper(substr(k, 1, 5)) AS g", "n // 50 AS g" }) |key| {
        for ([_]bool{ false, true }) |spill| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const select_cols = try selectList(arena, &.{ "g", "count(*) AS c", "sum(n) AS s", "min(v) AS lo" });
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                .inputs = &inputs,
                .ndv_policy = false,
                .aggregate = agg,
                .group_by = key,
                .select_cols = select_cols,
                .parallelism = 2,
                .min_bytes_per_worker = 1,
                .result_order = cut,
                .spill = spill,
                .spill_groups = if (spill) @as(usize, 1) else 1 << 18,
                .spill_rows = if (spill) @as(u64, 1_000_000) else 4,
            });
            var want = try runMultiAggregate(testing.allocator, arena, args);
            defer want.deinit(testing.allocator);
            try want.output.applyResultOrder(testing.allocator, cut);

            // The stop needs both workers' rows before half the file is claimed, and on a busy host one worker can
            // take most of it alone. The answer is checked every time; the stop has to fire within `tries`.
            var tries: usize = 100;
            while (true) {
                var outcome: Outcome = .ineligible;
                args.sketch_topk = .{ .cell_bits = 12, .bail_check_rows = 1000, .outcome = &outcome };
                var got = try runMultiAggregate(testing.allocator, arena, args);
                defer got.deinit(testing.allocator);
                try testing.expectEqual(want.rows_in, got.rows_in);
                try testing.expectEqual(want.rows_scanned, got.rows_scanned);
                try testing.expectEqual(want.rows_matched, got.rows_matched);
                try got.output.applyResultOrder(testing.allocator, cut);
                const w = want.output.group_rows.?;
                const g = got.output.group_rows.?;
                try testing.expectEqual(w.len, g.len);
                for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
                tries -= 1;
                if (outcome != .bailed and tries != 0) continue;
                try testing.expectEqual(Outcome.bailed, outcome);
                if (!std.mem.startsWith(u8, key, "n ")) try testing.expectEqual(spill, got.part_agg);
                break;
            }
        }
    }

    // Early stop followed by a plain-hash memory refusal retries with the sketch, both with and without spill.
    const ref_cut: expr_ast.ResultOrder = .{
        .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } },
        .limit = 1,
    };
    for ([_]bool{ false, true }) |spill| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const key = "CASE WHEN n < 5000 THEN substr(k, 1, 2) ELSE v END AS g";
        const select_cols = try selectList(arena, &.{ "g", "count(*) AS c", "sum(n) AS s", "min(v) AS lo" });
        const base = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
            .inputs = &inputs,
            .ndv_policy = false,
            .aggregate = agg,
            .group_by = key,
            .select_cols = select_cols,
            .parallelism = 2,
            .min_bytes_per_worker = 1,
            .result_order = ref_cut,
            .spill = spill,
            .spill_groups = if (spill) 1 else 1 << 18,
            .spill_rows = if (spill) 1_000_000 else 4,
        });
        var want = try runMultiAggregate(testing.allocator, arena, base);
        defer want.deinit(testing.allocator);
        try want.output.applyResultOrder(testing.allocator, ref_cut);

        // Find a tight budget where plain hash refuses but early bail fires and the sketch retry certifies.
        var tight: usize = 256 << 10;
        var found = false;
        var sweeps: usize = 0;
        while (sweeps < 20) : (tight += 64 << 10) {
            var plain_budget: expr_agg.SharedBudget = .{ .limit = tight };
            var plain_args = base;
            plain_args.max_memory = tight;
            plain_args.ledger = &plain_budget;
            if (scan_execute.prepareAggregate(testing.allocator, arena, plain_args, false)) |r| {
                var rr = r;
                rr.deinit(testing.allocator);
                // Past every tight budget. The stop did not fire in any (see above): sweep them again.
                sweeps += 1;
                tight = 192 << 10;
                continue;
            } else |err| if (err != error.ExceededMemoryBudget) return err;

            var direct_budget: expr_agg.SharedBudget = .{ .limit = tight };
            var direct_outcome: Outcome = .ineligible;
            var direct_args = base;
            direct_args.max_memory = tight;
            direct_args.ledger = &direct_budget;
            direct_args.sketch_topk = .{ .cell_bits = 14, .bail_check_rows = 0, .outcome = &direct_outcome };
            var direct = scan_execute.prepareAggregate(testing.allocator, arena, direct_args, false) catch |err| {
                if (err == error.ExceededMemoryBudget) continue;
                return err;
            };
            direct.deinit(testing.allocator);
            if (direct_outcome != .certified) continue;

            var retry_budget: expr_agg.SharedBudget = .{ .limit = tight };
            var retry_outcome: Outcome = .ineligible;
            var retry_args = base;
            retry_args.max_memory = tight;
            retry_args.ledger = &retry_budget;
            retry_args.sketch_topk = .{ .cell_bits = 14, .bail_check_rows = 1000, .outcome = &retry_outcome };
            var got = try scan_execute.prepareAggregate(testing.allocator, arena, retry_args, false);
            defer got.deinit(testing.allocator);
            try testing.expectEqual(Outcome.certified, retry_outcome);
            try testing.expectEqual(want.rows_matched, got.rows_matched);
            try got.output.applyResultOrder(testing.allocator, ref_cut);
            const w = want.output.group_rows.?;
            const g = got.output.group_rows.?;
            try testing.expectEqual(w.len, g.len);
            for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
            if (retry_budget.peak.load(.monotonic) > direct_budget.peak.load(.monotonic) + (128 << 10)) {
                found = true;
                break;
            }
        }
        try testing.expect(found);
    }

    // Ordinary sketch fallback (early stop does not fire and cells do not certify) must not arm PartAgg.
    const census_path = "ci/fixtures/parquet/census_topk.parquet";
    const census_bytes = (try loadFixture(census_path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(census_bytes);
    const census_inputs = [_]Input{.{ .name = census_path, .bytes = census_bytes }};
    for ([_]u64{ 1000, 0 }) |check_rows| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const select_cols = try selectList(arena, &.{ "g", "count(*) AS c" });
        var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
            .inputs = &census_inputs,
            .ndv_policy = false,
            .aggregate = "count(*) AS c",
            .group_by = "upper(s) AS g",
            .select_cols = select_cols,
            .parallelism = 2,
            .min_bytes_per_worker = 1,
            .result_order = cut,
            .spill = true,
            .spill_groups = 1,
            .spill_rows = 1_000_000,
        });
        var want = try runMultiAggregate(testing.allocator, arena, args);
        defer want.deinit(testing.allocator);
        var outcome: Outcome = .ineligible;
        args.sketch_topk = .{
            .cell_bits = 12,
            .census = false,
            .bail_check_rows = check_rows,
            .outcome = &outcome,
        };
        var got = try runMultiAggregate(testing.allocator, arena, args);
        defer got.deinit(testing.allocator);
        try testing.expectEqual(Outcome.bailed, outcome);
        try testing.expect(!got.part_agg);
        try want.output.applyResultOrder(testing.allocator, cut);
        try got.output.applyResultOrder(testing.allocator, cut);
        const w = want.output.group_rows.?;
        const g = got.output.group_rows.?;
        try testing.expectEqual(w.len, g.len);
        for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
    }
}

test "runMultiAggregate: a census cut answers as the full scan, certified or not" {
    // Near-unique keys in shuffled order (tools/zpq-gen census): the cells bail, and the census decides.
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Outcome = SketchTopK.Outcome;
    const cuts = [_]expr_ast.ResultOrder{
        // `u` and `s` tie at 1 inside the cut, `t` at 3.
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3, .offset = 2 },
        // Ties broken by the key, which first appearance does not follow.
        .{ .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } }, .limit = 10 },
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 30 },
    };
    const configs = [_]SketchTopK{
        .{ .fuse_census = true },
        .{ .fuse_census = false },
        // Colliding fingerprints inflate every total: the census must not trust a cut they make up.
        .{ .fuse_census = true, .census_fp_bits = 3 },
        .{ .fuse_census = false, .census_fp_bits = 0 },
        .{ .census = false },
        // Each partition keeps only k fingerprints: the census must certify against the largest count it dropped, or
        // refuse, and collisions on top only make it refuse more.
        .{ .fuse_census = false, .admit_per_row = 1 },
        .{ .fuse_census = true, .admit_per_row = 1, .census_fp_bits = 6 },
    };
    var seen = std.EnumSet(Outcome){};
    // A count of a column, or under FILTER, can give the first keys to appear 0 (`n` is NULL through the first row
    // group): the census counts rows, an upper bound only.
    const counts = [_][]const u8{ "count(*) AS c", "count(n) AS c", "count(*) FILTER (WHERE n = 1) AS c" };
    for ([_][]const u8{ "u", "t", "s" }) |key| for ([_]?[]const u8{ null, "u > 300000000000" }) |filter| for (counts) |count| {
        for ([_]usize{ 1, 3 }) |parallelism| for (cuts) |cut| for (configs) |cfg_in| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const select_cols = try selectList(arena, &.{ key, count, "min(s) AS lo", "sum(t) AS st" });
            const aggregate = try std.fmt.allocPrint(arena, "{s}, min(s) AS lo, sum(t) AS st", .{count});
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                .inputs = &inputs,
                .ndv_policy = false,
                .filter = if (filter != null and std.mem.eql(u8, key, "u")) filter else null,
                .aggregate = aggregate,
                .group_by = key,
                .select_cols = select_cols,
                .parallelism = parallelism,
                .min_bytes_per_worker = 1,
                .result_order = cut,
            });
            var want = try runMultiAggregate(testing.allocator, arena, args);
            defer want.deinit(testing.allocator);
            var outcome: Outcome = .ineligible;
            var cfg = cfg_in;
            cfg.outcome = &outcome;
            args.sketch_topk = cfg;
            var got = try runMultiAggregate(testing.allocator, arena, args);
            defer got.deinit(testing.allocator);
            seen.insert(outcome);
            try testing.expectEqual(want.rows_in, got.rows_in);
            try testing.expectEqual(want.rows_scanned, got.rows_scanned);
            try testing.expectEqual(want.rows_matched, got.rows_matched);
            try want.output.applyResultOrder(testing.allocator, cut);
            try got.output.applyResultOrder(testing.allocator, cut);
            const w = want.output.group_rows.?;
            const g = got.output.group_rows.?;
            try testing.expectEqual(w.len, g.len);
            for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
        };
    };
    for ([_]Outcome{ .bailed, .fell_back, .census }) |o| try testing.expect(seen.contains(o));
}

test "runMultiAggregate: a count(DISTINCT) census cut answers as the full scan, certified or not" {
    // tools/zpq-gen census. By `t` four keys hold five rows and twelve hold three, so a cut of 10 ties at 3 and
    // each key's distinct `u` is its rows; by `u` three keys hold two rows, so every distinct count ties at the
    // census bound and nothing certifies; `s` is `u` as a string, hashed whole; `n` is NULL through the first row
    // group, so keys read only there count 0 distinct.
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Outcome = SketchTopK.Outcome;
    const cuts = [_]expr_ast.ResultOrder{
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3, .offset = 2 },
        // Ties broken by the key, which first appearance does not follow.
        .{ .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } }, .limit = 10 },
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 30 },
    };
    const configs = [_]SketchTopK{
        .{},
        // Ten fingerprints admitted tie at the bound; four times as many certify.
        .{ .admit_per_row = 1 },
        // Colliding fingerprints inflate every bound, and with none left the admitted rows are most of the input.
        .{ .census_fp_bits = 3 },
        .{ .census_fp_bits = 0 },
        // Workers judge after 64 rows that the fullest cells hold too much, and abandon mid row group.
        .{ .census_check_rows = 64 },
        .{ .certify = false },
        .{ .census = false },
    };
    var seen = std.EnumSet(Outcome){};
    const distincts = [_][]const u8{ "count(DISTINCT u) AS d", "count(DISTINCT n) AS d", "count(DISTINCT t) AS d" };
    for ([_][]const u8{ "t", "u", "s" }) |key| for (distincts) |distinct| {
        if (std.mem.eql(u8, key, "t") == std.mem.eql(u8, distinct, "count(DISTINCT t) AS d")) continue;
        for ([_]usize{ 1, 3, 16 }) |parallelism| for (cuts) |cut| for (configs) |cfg_in| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const select_cols = try selectList(arena, &.{ key, distinct, "count(*) AS c", "min(s) AS lo" });
            const aggregate = try std.fmt.allocPrint(arena, "{s}, count(*) AS c, min(s) AS lo", .{distinct});
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                .inputs = &inputs,
                .ndv_policy = false,
                .aggregate = aggregate,
                .group_by = key,
                .select_cols = select_cols,
                .parallelism = parallelism,
                .min_bytes_per_worker = 1,
                .result_order = cut,
            });
            var want = try runMultiAggregate(testing.allocator, arena, args);
            defer want.deinit(testing.allocator);
            var outcome: Outcome = .ineligible;
            var cfg = cfg_in;
            cfg.outcome = &outcome;
            args.sketch_topk = cfg;
            var got = try runMultiAggregate(testing.allocator, arena, args);
            defer got.deinit(testing.allocator);
            seen.insert(outcome);
            try testing.expectEqual(want.rows_in, got.rows_in);
            try want.output.applyResultOrder(testing.allocator, cut);
            try got.output.applyResultOrder(testing.allocator, cut);
            const w = want.output.group_rows.?;
            const g = got.output.group_rows.?;
            try testing.expectEqual(w.len, g.len);
            for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
        };
    };
    for ([_]Outcome{ .census, .fell_back, .bailed, .ineligible }) |o| try testing.expect(seen.contains(o));
}

test "runMultiAggregate: a count(DISTINCT) census never drops the error a computed argument raises" {
    // u = 368403641522 is the first row's, under a key of `t` seen once: a key the cut leaves out.
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const aggregates = [_][]const u8{
        "count(DISTINCT 100 // (u - 368403641522)) AS d",
        "count(DISTINCT u) AS d, sum(100 // (u - 368403641522)) AS s",
    };
    for (aggregates) |aggregate| for ([_]usize{ 1, 3, 16 }) |parallelism| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
            .inputs = &inputs,
            .ndv_policy = false,
            .aggregate = aggregate,
            .group_by = "t",
            .parallelism = parallelism,
            .min_bytes_per_worker = 1,
            .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
            .sketch_topk = .{},
        });
        const ex = try explainAggregate(testing.allocator, arena, args);
        try testing.expect(!ex.plan.dispatch.distinct_census);
        try testing.expectError(error.DivisionByZero, runMultiAggregate(testing.allocator, arena, args));
    };
}

test "runMultiAggregate: count and first-keys cuts never drop the error a computed argument raises" {
    // u = 573290335422 is the last row's, under a key of `t` seen once: neither a key the count cut admits nor one in
    // the first keys' prefix.
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const top: expr_ast.ResultOrder = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 };
    const Case = struct { aggregate: []const u8, order: expr_ast.ResultOrder };
    const cases = [_]Case{
        .{ .aggregate = "count(*) AS c, sum(100 // (u - 573290335422)) AS s", .order = top },
        .{ .aggregate = "sum(100 // (u - 573290335422)) AS s", .order = .{ .limit = 3 } },
    };
    for (cases) |case| for ([_]?bool{ true, false }) |fuse| for ([_]usize{ 1, 3, 16 }) |parallelism| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
            .inputs = &inputs,
            .ndv_policy = false,
            .aggregate = case.aggregate,
            .group_by = "t",
            .parallelism = parallelism,
            .min_bytes_per_worker = 1,
            .result_order = case.order,
            .sketch_topk = .{ .fuse_census = fuse },
        });
        const ex = try explainAggregate(testing.allocator, arena, args);
        try testing.expectEqual(.plain_hash, ex.plan.dispatch.strategy);
        try testing.expectError(error.DivisionByZero, runMultiAggregate(testing.allocator, arena, args));
    };
}

test "planAggregate: a count(DISTINCT) census needs a LIMIT HAVING leaves, a census that fits and a large domain" {
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const top: expr_ast.ResultOrder = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 };
    const having: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .gt, .literal = .{ .number = "1" } } };
    var with_having = top;
    with_having.having = &having;
    const Case = struct { order: expr_ast.ResultOrder, max_memory: usize = 512 << 20, census: bool };
    const cases = [_]Case{
        .{ .order = top, .census = true },
        // The engine hands the scan HAVING's cut order (`ResultProgram.cutOrder`): no limit, so no cut.
        .{ .order = @import("../result_program.zig").ResultProgram.cutOrder(with_having), .census = false },
        // A census of every row must fit a quarter of the budget, or the scan runs as usual.
        .{ .order = top, .max_memory = 40 << 10, .census = false },
    };
    for (cases) |case| {
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
            .inputs = &inputs,
            .ndv_policy = false,
            .aggregate = "count(DISTINCT u) AS d",
            .group_by = "t",
            .select_cols = try selectList(arena, &.{ "t", "count(DISTINCT u) AS d" }),
            .result_order = case.order,
            .max_memory = case.max_memory,
            .sketch_topk = .{},
        });
        const ex = try explainAggregate(testing.allocator, arena, args);
        try testing.expectEqual(case.census, ex.plan.dispatch.distinct_census);
        try testing.expectEqual(case.census, ex.plan.reasons.contains(.census_distinct));
    }
    // A proven domain too small for the census to leave most rows out keeps the plain scan.
    const plan: ScanPlan = .{ .dispatch = .{
        .strategy = .sketch,
        .use_blocks = false,
        .tables = 4,
        .count_columns = true,
        .sketch_fits = true,
        .keys_unique = false,
        .filter_small = true,
        .count_agg = 0,
        .census_allowed = true,
        .census_fused = true,
        .distinct_census = true,
    } };
    const calls = [_]expr_agg.AggCall{.{ .func = .count_distinct, .alias = "d", .result = .i64, .arg = null, .where = null }};
    const in: PlanInputs = .{
        .args = .{ .inputs = &inputs, .bound_aggregate = &@import("test_support.zig").empty_bound, .result_order = top, .sketch_topk = .{} },
        .metas = &.{},
        .work = &.{},
        .calls = &calls,
        .keys = &.{},
        .outputs = null,
        .filter_cols = &.{},
        .workers = 4,
    };
    for ([_]u64{ 10_239, 10_240 }, [_]bool{ false, true }) |hi, kept| {
        var p = plan;
        applyCostRules(in, .{ .source = .dictionary_union, .lo = 0, .hi = hi, .rows = 1 << 24, .covered_rows = 1 << 24, .confidence = .upper_bound }, &p);
        try testing.expectEqual(kept, p.dispatch.distinct_census);
        try testing.expectEqual(kept, p.dispatch.strategy == .sketch);
    }
}

test "runMultiAggregate: behind heavy keys a census cut certifies on a short prefix, and answers as the full scan" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;
    // tools/zpq-gen census: three keys hold 4500 of 8000 rows, the rest are unique, so a cut of 10 ties at 1.
    const path = "ci/fixtures/parquet/census_heavy.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Outcome = SketchTopK.Outcome;
    var seen = std.EnumSet(Outcome){};
    const cuts = [_]expr_ast.ResultOrder{
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 4, .offset = 3 },
        // More than the short prefix can hold: it must widen to the sure one, not certify short.
        .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 400 },
    };
    for ([_][]const u8{ "h", "g" }) |key| for ([_]usize{ 1, 3 }) |parallelism| for (cuts) |cut| {
        for ([_]bool{ true, false }) |fuse| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                .inputs = &inputs,
                .ndv_policy = false,
                .aggregate = "count(*) AS c, min(v) AS lo, sum(v) AS sv",
                .group_by = key,
                .select_cols = try selectList(arena, &.{ key, "count(*) AS c", "min(v) AS lo", "sum(v) AS sv" }),
                .parallelism = parallelism,
                .min_bytes_per_worker = 1,
                .result_order = cut,
                .direct_hash_fold = .off,
            });
            var want = try runMultiAggregate(testing.allocator, arena, args);
            defer want.deinit(testing.allocator);
            var outcome: Outcome = .ineligible;
            args.sketch_topk = .{ .fuse_census = fuse, .outcome = &outcome };
            var got = try runMultiAggregate(testing.allocator, arena, args);
            defer got.deinit(testing.allocator);
            seen.insert(outcome);
            try want.output.applyResultOrder(testing.allocator, cut);
            try got.output.applyResultOrder(testing.allocator, cut);
            const w = want.output.group_rows.?;
            const g = got.output.group_rows.?;
            try testing.expectEqual(w.len, g.len);
            for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
        }
    };
    try testing.expect(seen.contains(.census_short));
    try testing.expect(seen.contains(.census));
}

test "runMultiAggregate: a sketched COUNT cut frees everything on any allocation failure" {
    // One row group, string keys that own memory, one past the 16 bytes an unframed key needs.
    const path = "ci/fixtures/parquet/json_escape.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var meta_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer meta_arena.deinit();
    const meta = try metadata.open(meta_arena.allocator(), bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var fixed: NoInPlaceResize = .{ .child = testing.allocator };
    for ([_]bool{ true, false }) |certify| {
        try testing.checkAllAllocationFailures(fixed.allocator(), runSketchedAndFree, .{ &inputs, &meta, certify });
    }
}

test "runMultiAggregate: a LIMIT with no ORDER BY answers as the full scan through the first-keys cut" {
    for ([_][]const u8{ "ci/fixtures/parquet/topk_skew.parquet", "ci/fixtures/parquet/census_topk.parquet" }) |path| {
        const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
        defer testing.allocator.free(bytes);
        const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
        const census = std.mem.indexOf(u8, path, "census") != null;
        const keys: []const []const u8 = if (census) &.{ "u", "t", "s", "t, u" } else &.{ "k", "n", "v", "k, n" };
        const filter: []const u8 = if (census) "u > 300000000000" else "n < 12";
        for (keys) |key| for ([_]?[]const u8{ null, filter }) |f| for ([_]usize{ 1, 3 }) |parallelism| {
            // Within one row group, past it (the discovery doubles), past every key, and none.
            for ([_]expr_ast.ResultOrder{
                .{ .limit = 10 },
                .{ .limit = 4, .offset = 7 },
                .{ .limit = 1500 },
                .{ .limit = 30000 },
                .{ .limit = 0 },
            }) |cut| {
                var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
                defer arena_state.deinit();
                const arena = arena_state.allocator();
                const agg = if (census) "count(*) AS c, min(s) AS lo, sum(t) AS st" else "count(*) AS c, min(v) AS lo";
                var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena, .{
                    .inputs = &inputs,
                    .filter = f,
                    .aggregate = agg,
                    .group_by = key,
                    .parallelism = parallelism,
                    .min_bytes_per_worker = 1,
                    .result_order = cut,
                });
                var want = try runMultiAggregate(testing.allocator, arena, args);
                defer want.deinit(testing.allocator);
                args.sketch_topk = .{};
                var got = try runMultiAggregate(testing.allocator, arena, args);
                defer got.deinit(testing.allocator);
                try testing.expectEqual(want.rows_in, got.rows_in);
                try testing.expectEqual(want.rows_scanned, got.rows_scanned);
                try testing.expectEqual(want.rows_matched, got.rows_matched);
                try want.output.applyResultOrder(testing.allocator, cut);
                try got.output.applyResultOrder(testing.allocator, cut);
                const w = want.output.group_rows.?;
                const g = got.output.group_rows.?;
                try testing.expectEqual(w.len, g.len);
                for (w, g) |wr, gr| for (wr, gr) |a, b| try testing.expect(sameValue(a, b));
            }
        };
    }
}

test "runMultiAggregate: a first-keys cut frees everything on any allocation failure" {
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var meta_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer meta_arena.deinit();
    var meta = try metadata.open(meta_arena.allocator(), bytes);
    // Three row groups of key `n`: NULL through the first, 1 after. A cut of 1 ends inside the first; one of 2 makes
    // the discovery read two, then the admit pass reads the third; one of 3 has the discovery read everything.
    meta.row_groups.items.len = 3;
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var fixed: NoInPlaceResize = .{ .child = testing.allocator };
    for ([_]u64{ 1, 2, 3 }) |limit| {
        try testing.checkAllAllocationFailures(fixed.allocator(), runFirstCutAndFree, .{ &inputs, &meta, limit });
    }
}

test "runMultiAggregate: a count(DISTINCT) census cut frees everything on any allocation failure" {
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var meta_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer meta_arena.deinit();
    var meta = try metadata.open(meta_arena.allocator(), bytes);
    meta.row_groups.items.len = 1;
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var fixed: NoInPlaceResize = .{ .child = testing.allocator };
    // Certified, widened once, abandoned mid row group, and falling back after the admit passes.
    for ([_]SketchTopK{ .{}, .{ .admit_per_row = 1 }, .{ .census_check_rows = 64 }, .{ .certify = false } }) |cfg| {
        try testing.checkAllAllocationFailures(fixed.allocator(), runDistinctCensusAndFree, .{ &inputs, &meta, cfg });
    }
}

test "runMultiAggregate: a census cut frees everything on any allocation failure" {
    const path = "ci/fixtures/parquet/census_topk.parquet";
    const bytes = (try loadFixture(path)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var meta_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer meta_arena.deinit();
    var meta = try metadata.open(meta_arena.allocator(), bytes);
    // The first row group alone: every failure point runs the query again.
    meta.row_groups.items.len = 1;
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    var fixed: NoInPlaceResize = .{ .child = testing.allocator };
    // Riding along the count pass and dropped early, riding along, alone, and falling back after the admit pass.
    for ([_]SketchTopK{
        .{ .fuse_census = true, .census_check_rows = 64 },
        .{ .fuse_census = true },
        .{ .fuse_census = false },
        .{ .fuse_census = false, .certify = false },
    }) |cfg| {
        try testing.checkAllAllocationFailures(fixed.allocator(), runCensusAndFree, .{ &inputs, &meta, cfg });
    }
}

test "runMultiAggregate: a GROUP BY that fits its budget still fits when spawns fail" {
    // Its budget fits only a table that grows without a copy: off Linux each growth overlaps the old table.
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    // A spawn failure must not turn a query that fits `max_memory` into ExceededMemoryBudget. Reaching that path
    // needs four things at once:
    //
    //  1. GROUP BY, or there is no group table and no budget to get wrong.
    //  2. n_workers >= 2, hence twelve fetched columns to clear the 2 MiB-per-worker sizing threshold.
    //  3. Group keys disjoint per work item, so one worker holding the union really needs ~2x; shared keys hide it.
    //  4. A budget that fits only when the fallback worker gets the full shared allowance, not one worker's share.
    //
    // Metadata is passed in so every injected failure is necessarily a scan-worker spawn; otherwise footer-parse spawns
    // satisfy the "injection fired" check while the scan loop quietly runs single-threaded.
    //
    // Tracked fixtures, not data/ (gitignored, so a test pointed there would skip in a clean clone): regenerate with
    // tools/zpq-gen spawn_budget.
    const files = [_][]const u8{
        "ci/fixtures/parquet/spawn_budget_a.parquet",
        "ci/fixtures/parquet/spawn_budget_b.parquet",
    };
    const group_by = "group_key";
    const aggregate = SPAWN_FIXTURE_AGG;
    // A finished block stays live while it folds into the merge. Two thousand groups, with that overlap, sit a
    // little over 2 MiB once keys are a slot array instead of a per-entry charge.
    const budget = 2300 * 1024;
    const parallelism = 2;

    var bytes: [files.len][]u8 = undefined;
    var loaded: usize = 0;
    defer for (bytes[0..loaded]) |b| testing.allocator.free(b);
    for (files, 0..) |f, i| {
        bytes[i] = metadata.readFileSlice(f, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{f});
                return error.SkipZigTest;
            }
            return err;
        };
        loaded += 1;
    }

    var inputs: [files.len]Input = undefined;
    for (files, 0..) |f, i| inputs[i] = .{ .name = f, .bytes = bytes[i] };

    var baseline_groups: ?usize = null;
    for ([_]?usize{ null, 0, 1 }) |fail_after| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        var metas: [files.len]schema.FileMetaData = undefined;
        for (bytes[0..], 0..) |b, i| metas[i] = try metadata.open(arena, b);

        if (fail_after) |n| spawn_util.injectFailureAfter(n);
        defer spawn_util.resetFailure();

        const res = @import("test_support.zig").runAgg(testing.allocator, arena, .{
            .inputs = &inputs,
            .metas = &metas,
            .aggregate = aggregate,
            .group_by = group_by,
            .parallelism = parallelism,
            .max_memory = budget,
        }) catch |err| {
            std.debug.print(
                "fail_after={?d}: a GROUP BY that fits {d} KiB was rejected: {s}\n",
                .{ fail_after, budget / 1024, @errorName(err) },
            );
            return err;
        };
        defer freeResult(res);

        const groups = (res.output.group_rows orelse return error.TestUnexpectedResult).len;
        if (baseline_groups) |b| {
            try testing.expectEqual(b, groups);
            // Metadata was supplied, so this can only be a scan-worker spawn.
            if (spawn_util.failuresInjected() == 0) {
                std.debug.print(
                    "fail_after={?d}: no scan-worker spawn was refused — test is vacuous\n",
                    .{fail_after},
                );
                return error.TestUnexpectedResult;
            }
        } else {
            baseline_groups = groups;
        }
    }
}

// ============================================================ Group-key framing.
//
// Leaf-indexed framing read the wrong schema element for every column after the first nested one (see
// `leafLabel`). The fixture puts a MAP ahead of ordinary scalars to reproduce that shape.
// ============================================================

test "group key: a scalar column after a MAP is framed by its own type" {
    // `ts` is INT64 but leaf-indexed lookup resolved a BYTE_ARRAY element, so deserialization read the timestamp bytes
    // as a string length: "index out of bounds: index 2690342917, len 9".
    const bytes = (try loadNestedKeyFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    const inputs = [_]Input{.{ .name = nested_key_fixture, .bytes = bytes }};
    const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
        .inputs = &inputs,
        .aggregate = "count(*) AS n",
        .group_by = "ts",
        .parallelism = 1,
    });
    defer freeResult(res);

    const rows = res.output.group_rows orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 5), rows.len);
    var total: i128 = 0;
    for (rows) |r| total += r[1].i;
    try testing.expectEqual(@as(i128, 60), total);
    for (rows) |r| try testing.expect(r[0] == .i);

    // The output column name also depends on resolving the right leaf.
    const cols = res.output.group_cols orelse return error.TestUnexpectedResult;
    try testing.expectEqualStrings("ts", cols[0]);
}

test "group key: a BOOLEAN first column does not truncate the rest" {
    // BOOLEAN evaluates to the i64 lane (8 bytes) but the physical type said `boolean` and deserialization consumed 1,
    // so every later key column was read from the wrong offset: `name` came back null while counts looked fine.
    const bytes = (try loadNestedKeyFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    const inputs = [_]Input{.{ .name = nested_key_fixture, .bytes = bytes }};
    const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
        .inputs = &inputs,
        .aggregate = "count(*) AS n",
        .group_by = "flag, name",
        .parallelism = 1,
    });
    defer freeResult(res);

    const rows = res.output.group_rows orelse return error.TestUnexpectedResult;
    // 2 flags x 4 names, and every name must survive.
    try testing.expectEqual(@as(usize, 8), rows.len);
    for (rows) |r| {
        try testing.expect(r[0] == .i);
        try testing.expect(r[1] == .s);
        try testing.expect(std.mem.startsWith(u8, r[1].s, "name"));
    }
}

// ============================================================ Full-match row groups.
//
// Where statistics prove every row of a row group passes the filter, the scan neither evaluates the filter there nor
// fetches/decodes columns only the filter reads. Every answer is checked against `--scan-all`, which disables all
// statistics use and evaluates the filter on every row, so the two paths share nothing but the decoders and folds.
// Fixture layout (tools/zpq-gen full_match): 8 row groups x 200 rows, `ts` = 0..1599 sorted, so `ts >= 500`
// skips row groups 0-1, leaves 2 partial and proves 3-7.
// ============================================================

test "min-fill: a column the filter also reads under an OR decodes the pages its conjunct is proven on" {
    // ci/fixtures/parquet/min_fill_or.parquet (tools/zpq-gen min_fill): c alternates 1, 2 with no nulls, in
    // pages of 50 with a page index; b is 1 on every seventh row. Each page proves `c IS NOT NULL` (and, trusting
    // statistics, `c >= 0`); standing the page minimum in for c would drop every c = 2 row the OR keeps.
    const path = "ci/fixtures/parquet/min_fill_or.parquet";
    const bytes = metadata.readFileSlice(path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = path, .bytes = bytes }};
    const Case = struct { filter: []const u8, trust: bool, n: i128, sx: i128 };
    const cases = [_]Case{
        .{ .filter = "c IS NOT NULL AND (c = 2 OR b = 1)", .trust = false, .n = 572, .sx = 285784 },
        .{ .filter = "c >= 0 AND (c = 2 OR b = 1)", .trust = true, .n = 572, .sx = 285784 },
        .{ .filter = "(c = 2 OR b = 1) AND c IS NOT NULL", .trust = true, .n = 572, .sx = 285784 },
        // A column only mandatory conjuncts read may still be filled: the answer is the same either way.
        .{ .filter = "c IS NOT NULL AND b = 1", .trust = false, .n = 143, .sx = 71071 },
    };
    for (cases) |case| for ([_]usize{ 1, 3 }) |j| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        var r = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .filter = case.filter,
            .aggregate = "count(*) AS n, sum(x) AS sx",
            .parallelism = j,
            .trust_stats = case.trust,
            .min_bytes_per_worker = 1,
        });
        defer r.deinit(testing.allocator);
        testing.expectEqual(case.n, r.output.aggs[0].value.i) catch |err| {
            std.debug.print("min-fill: {s} at -j {d}\n", .{ case.filter, j });
            return err;
        };
        try testing.expectEqual(case.sx, r.output.aggs[1].value.i);
    };
}

test "SQL GROUP BY binds SELECT items to keys as bound expressions, not text" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};
    const syntax = @import("../expr/syntax.zig");
    const meaning = @import("../meaning.zig");
    const meta = try metadata.open(testing.allocator, bytes);
    defer @constCast(&meta).deinit(testing.allocator);
    const Case = struct {
        keys: []const syntax.SelectItem,
        cols: []const syntax.Column,
        names: []const []const u8,
        groups: usize,
    };
    const cases = [_]Case{
        // An unaliased expression key, named as written (ClickBench Q35's shape).
        .{
            .keys = &.{ .{ .expr = .{ .column = "b" } }, .{ .expr = .{ .binary = .{ .op = .sub, .left = &.{ .column = "b" }, .right = &.{ .number = .{ .token = "1", .floating = false } } } } } },
            .cols = &.{
                .{ .display = "b - 1", .role = .key, .expr = .{ .binary = .{ .op = .sub, .left = &.{ .column = "b" }, .right = &.{ .number = .{ .token = "1", .floating = false } } } } },
                .{ .display = "\"b\"", .role = .key, .expr = .{ .column = "b" } },
                .{ .display = "count(*)", .role = .agg },
            },
            .names = &.{ "b - 1", "b", "count(*)" },
            .groups = 16,
        },
        // A key the SELECT list names by its alias (`SELECT b * 2 AS k ... GROUP BY k`), and a constant key.
        .{
            .keys = &.{ .{ .expr = .{ .column = "k" } }, .{ .expr = .{ .number = .{ .token = "1", .floating = false } } } },
            .cols = &.{
                .{ .display = "1", .role = .key, .expr = .{ .number = .{ .token = "1", .floating = false } } },
                .{ .display = "b * 2", .alias = "k", .role = .key, .expr = .{ .binary = .{ .op = .mul, .left = &.{ .column = "b" }, .right = &.{ .number = .{ .token = "2", .floating = false } } } } },
                .{ .display = "count(*)", .alias = "n", .role = .agg },
            },
            .names = &.{ "1", "k", "n" },
            .groups = 16,
        },
    };
    for (cases) |case| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const ra = arena_state.allocator();
        const q: syntax.Query = .{
            .aggregate = true,
            .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = if (case.cols[2].alias) |al| al else "count(*)", .default_name = if (case.cols[2].alias == null) "count(*)" else null }},
            .keys = case.keys,
            .columns = case.cols,
        };
        const parsed = meaning.ParsedQuery.fromSyntax(&q, meaning.Rules.sql, .{}, null);
        const str = meaning.SingleTableResolver.init(&meta);
        const bound = try meaning.bindAggregate(ra, &parsed, str.resolver(), .{});
        var r = try runMultiAggregate(testing.allocator, ra, .{
            .inputs = &inputs,
            .metas = &.{meta},
            .bound_aggregate = &bound,
            .select_cols = bound.layout.?.select_cols,
        });
        defer r.deinit(testing.allocator);
        const cols = r.output.group_cols.?;
        try testing.expectEqual(case.names.len, cols.len);
        for (case.names, cols) |want, got| try testing.expectEqualStrings(want, got);
        try testing.expectEqual(case.groups, r.output.group_rows.?.len);
        var total: i128 = 0;
        for (r.output.group_rows.?) |row| total += row[2].i;
        try testing.expectEqual(@as(i128, 1600), total);
    }
    // `b + 1` is no key of `GROUP BY b - 1`, however alike the text.
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const bad_q: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "count(*)", .default_name = "count(*)" }},
        .keys = &.{.{ .expr = .{ .binary = .{ .op = .sub, .left = &.{ .column = "b" }, .right = &.{ .number = .{ .token = "1", .floating = false } } } } }},
        .columns = &.{
            .{ .display = "b + 1", .role = .key, .expr = .{ .binary = .{ .op = .add, .left = &.{ .column = "b" }, .right = &.{ .number = .{ .token = "1", .floating = false } } } } },
            .{ .display = "count(*)", .role = .agg },
        },
    };
    const bad_parsed = meaning.ParsedQuery.fromSyntax(&bad_q, meaning.Rules.sql, .{}, null);
    const bad_str = meaning.SingleTableResolver.init(&meta);
    try testing.expectError(error.ColumnMustBeGrouped, meaning.bindAggregate(arena_state.allocator(), &bad_parsed, bad_str.resolver(), .{}));
}

test "full match: proven row groups answer like --scan-all" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};

    const queries = [_]FullMatchQuery{
        // count(*) alone: proven row groups need no column at all.
        .{ .filter = "ts >= 500", .aggregate = "count(*) AS n", .full_match = 5 },
        .{ .filter = "ts >= 500", .aggregate = "count(*) AS n, sum(x) AS sx, min(x) AS mn", .full_match = 5 },
        // The filter column is also an aggregate argument / per-agg FILTER input, so it must still be decoded.
        .{ .filter = "ts >= 500", .aggregate = "sum(ts) AS st, max(ts) AS mt, count(*) AS n", .full_match = 5 },
        .{
            .filter = "ts >= 500",
            .aggregate = "count(*) AS n, sum(x) FILTER (WHERE ts < 1000) AS sx",
            .full_match = 5,
        },
        .{ .filter = "ts >= 500", .aggregate = "avg(x) AS a, count(x) AS cx", .full_match = 5 },
        // Strings: a min-side proof needs no exactness flag; a max-side one relies on is_max_value_exact.
        .{ .filter = "s >= 'k000500'", .aggregate = "count(*) AS n, sum(x) AS sx", .full_match = 5 },
        .{ .filter = "s < 'k000500'", .aggregate = "count(*) AS n, sum(x) AS sx", .full_match = 2 },
        // Nullable: group 1 is all null (skip), 0/2/3 have nulls (partial), 4-7 have none (proven).
        .{ .filter = "n IS NOT NULL", .aggregate = "count(*) AS c, sum(x) AS sx, count(n) AS cn", .full_match = 4 },
        .{ .filter = "n IS NULL", .aggregate = "count(*) AS c, sum(x) AS sx", .full_match = 1 },
        .{ .filter = "n >= 0", .aggregate = "count(*) AS c, sum(x) AS sx", .full_match = 4 },
        .{ .filter = "ts >= 500 AND n IS NOT NULL", .aggregate = "count(*) AS c, sum(n) AS sn", .full_match = 4 },
        .{ .filter = "ts >= 1400 OR x > 1000", .aggregate = "count(*) AS c, sum(x) AS sx", .full_match = 1 },
        .{ .filter = "NOT ts < 500", .aggregate = "count(*) AS c, sum(x) AS sx", .full_match = 5 },
        // Floats: NaN could hide outside [min, max].
        .{ .filter = "x >= -3", .aggregate = "count(*) AS n", .full_match = 0 },
    };
    for (queries) |q| {
        const res = try checkFullMatchQuery(&inputs, q);
        freeResult(res);
    }

    // Hand-known values, so agreement with --scan-all is not agreement on a shared mistake.
    const res = try checkFullMatchQuery(&inputs, queries[2]);
    defer freeResult(res);
    try testing.expectEqual(@as(i128, (500 + 1599) * 1100 / 2), res.output.aggs[0].value.i);
    try testing.expectEqual(@as(i128, 1599), res.output.aggs[1].value.i);
    try testing.expectEqual(@as(i128, 1100), res.output.aggs[2].value.i);
    try testing.expectEqual(@as(usize, 2), res.row_groups_pruned);
}

test "a file with no row groups aggregates to the empty answer" {
    // A valid empty table (pyarrow's ParquetWriter closed without writing). Splitting aggregates across workers
    // divided by the row-group count, and the leaf count was read from row group 0.
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/no_row_groups.parquet", testing.allocator);
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const inputs = [_]Input{.{ .name = "no_row_groups.parquet", .bytes = bytes }};
    for ([_]usize{ 1, 4 }) |parallelism| {
        const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .filter = "a > 1",
            .aggregate = "count(*) AS n",
            .parallelism = parallelism,
        });
        defer freeResult(res);
        try testing.expectEqual(@as(i128, 0), res.output.aggs[0].value.i);
    }
}

test "empty row group count and min/count over FLOAT, DOUBLE, and DECIMAL agree across worker counts" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const streaming = @import("../writer/streaming.zig");

    const empty_cols = [_]expr_agg.OutputCol{
        .{ .name = "i", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{}, .max_def = 1 } } },
        .{ .name = "fl", .parquet_type = .FLOAT, .nullable = true, .col = .{ .f32 = .{ .values = &.{}, .max_def = 1 } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &.{}, .max_def = 1 } } },
        .{
            .name = "dec4",
            .parquet_type = .INT32,
            .nullable = true,
            .dec = .{ .precision = 4, .scale = 2 },
            .col = .{ .i128 = .{ .values = &.{}, .max_def = 1 } },
        },
        .{
            .name = "dec10",
            .parquet_type = .INT64,
            .nullable = true,
            .dec = .{ .precision = 10, .scale = 2 },
            .col = .{ .i128 = .{ .values = &.{}, .max_def = 1 } },
        },
        .{
            .name = "dec30",
            .parquet_type = .FIXED_LEN_BYTE_ARRAY,
            .nullable = true,
            .dec = .{ .precision = 30, .scale = 6 },
            .col = .{ .i128 = .{ .values = &.{}, .max_def = 1 } },
        },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .logical_type = .STRING, .col = .{ .string = .{ .values = &.{}, .max_def = 1 } } },
    };

    var empty_sink: streaming.MemorySink = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, empty_sink.sink(), &empty_cols, 0, .SNAPPY, .{}, .{});
    const empty_inputs = [_]Input{.{ .name = "empty_one_rg.parquet", .bytes = empty_sink.buffer.items }};

    // File with one empty row group followed by one non-empty row group (4 rows, 1 NULL per value column).
    const full_i = [_]i64{ 1, 1, 2, 2 };
    const full_fl = [_]f32{ 3.5, 1.5, 0.0, 2.5 };
    const full_d = [_]f64{ 3.5, 1.5, 0.0, 2.5 };
    const full_dec4 = [_]i128{ 350, 150, 0, 250 };
    const full_dec10 = [_]i128{ 350, 150, 0, 250 };
    const full_dec30 = [_]i128{ 3_500_000, 1_500_000, 0, 2_500_000 };
    const full_s = [_][]const u8{ "c", "a", "", "b" };
    const full_def = [_]u32{ 1, 1, 0, 1 };
    const full_cols = [_]expr_agg.OutputCol{
        .{ .name = "i", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &full_i, .max_def = 1 } } },
        .{ .name = "fl", .parquet_type = .FLOAT, .nullable = true, .col = .{ .f32 = .{ .values = &full_fl, .def_levels = &full_def, .max_def = 1, .has_nulls = true } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &full_d, .def_levels = &full_def, .max_def = 1, .has_nulls = true } } },
        .{
            .name = "dec4",
            .parquet_type = .INT32,
            .nullable = true,
            .dec = .{ .precision = 4, .scale = 2 },
            .col = .{ .i128 = .{ .values = &full_dec4, .def_levels = &full_def, .max_def = 1, .has_nulls = true } },
        },
        .{
            .name = "dec10",
            .parquet_type = .INT64,
            .nullable = true,
            .dec = .{ .precision = 10, .scale = 2 },
            .col = .{ .i128 = .{ .values = &full_dec10, .def_levels = &full_def, .max_def = 1, .has_nulls = true } },
        },
        .{
            .name = "dec30",
            .parquet_type = .FIXED_LEN_BYTE_ARRAY,
            .nullable = true,
            .dec = .{ .precision = 30, .scale = 6 },
            .col = .{ .i128 = .{ .values = &full_dec30, .def_levels = &full_def, .max_def = 1, .has_nulls = true } },
        },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .logical_type = .STRING, .col = .{ .string = .{ .values = &full_s, .def_levels = &full_def, .max_def = 1, .has_nulls = true } } },
    };
    var mixed_sink: streaming.MemorySink = .{ .arena = a };
    var mixed_file = try consumer.AggregateFile.init(a, mixed_sink.sink());
    defer mixed_file.deinit();
    try mixed_file.append(&empty_cols, 0, .SNAPPY, .{}, .{});
    try mixed_file.append(&full_cols, full_i.len, .SNAPPY, .{}, .{});
    _ = try mixed_file.finish(&full_cols);
    const mixed_meta = try metadata.open(a, mixed_sink.buffer.items);
    try testing.expectEqual(@as(usize, 2), mixed_meta.row_groups.items.len);
    try testing.expectEqual(@as(i64, 0), mixed_meta.row_groups.items[0].num_rows);
    try testing.expectEqual(@as(i64, 4), mixed_meta.row_groups.items[1].num_rows);
    const mixed_inputs = [_]Input{.{ .name = "empty_plus_full.parquet", .bytes = mixed_sink.buffer.items }};

    for ([_][]const u8{ "i", "fl", "d", "dec4", "dec10", "dec30", "s" }) |col| {
        const min_and_count = try std.fmt.allocPrint(a, "min({s}) AS x, count({s}) AS n", .{ col, col });
        const count_only = try std.fmt.allocPrint(a, "count({s}) AS n", .{col});
        const count_filtered = try std.fmt.allocPrint(a, "count({s}) FILTER (WHERE i > 0) AS n", .{col});
        for ([_]usize{ 1, 2, 4 }) |parallelism| {
            const r1 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &empty_inputs,
                .aggregate = min_and_count,
                .parallelism = parallelism,
            });
            defer freeResult(r1);
            try testing.expect(r1.output.aggs[0].value == .null_val);
            try testing.expectEqual(@as(i128, 0), r1.output.aggs[1].value.i);

            const r2 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &empty_inputs,
                .aggregate = count_only,
                .parallelism = parallelism,
            });
            defer freeResult(r2);
            try testing.expectEqual(@as(i128, 0), r2.output.aggs[0].value.i);

            const r3 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &empty_inputs,
                .aggregate = count_filtered,
                .parallelism = parallelism,
            });
            defer freeResult(r3);
            try testing.expectEqual(@as(i128, 0), r3.output.aggs[0].value.i);

            const rg_empty = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &empty_inputs,
                .aggregate = count_only,
                .group_by = "i",
                .parallelism = parallelism,
            });
            defer freeResult(rg_empty);
            try testing.expectEqual(@as(usize, 0), rg_empty.output.group_rows.?.len);

            // Empty RG + full RG: scan_all avoids metadata shortcut so the empty RG decodes levels-only.
            const want_count: i128 = if (std.mem.eql(u8, col, "i")) 4 else 3;
            const m1 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &mixed_inputs,
                .aggregate = min_and_count,
                .parallelism = parallelism,
                .scan_all = true,
            });
            defer freeResult(m1);
            try testing.expect(m1.output.aggs[0].value != .null_val);
            try testing.expectEqual(want_count, m1.output.aggs[1].value.i);

            const m2 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &mixed_inputs,
                .aggregate = count_only,
                .parallelism = parallelism,
                .scan_all = true,
            });
            defer freeResult(m2);
            try testing.expectEqual(want_count, m2.output.aggs[0].value.i);

            const m3 = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &mixed_inputs,
                .aggregate = count_only,
                .group_by = "i",
                .parallelism = parallelism,
                .scan_all = true,
            });
            defer freeResult(m3);
            try testing.expectEqual(@as(usize, 2), m3.output.group_rows.?.len);
        }
    }
}

test "full match: per-row-group decisions on a real footer" {
    // Unsigned columns prune in unsigned order but are never proven fully matching.
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, bytes);

    // pyarrow declares TYPE_DEFINED_ORDER for every leaf and marks untruncated string bounds exact.
    const orders = meta.column_orders orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 6), orders.items.len);
    for (orders.items) |o| try testing.expectEqual(schema.COLUMN_ORDER_TYPE_DEFINED, o);
    const s_stats = meta.row_groups.items[0].columns.items[2].meta_data.?.statistics.?;
    try testing.expectEqual(@as(?bool, true), s_stats.is_max_value_exact);
    try testing.expectEqual(@as(?bool, true), s_stats.is_min_value_exact);

    const D = filter_prune.Decision;
    const all: D = .always_match;
    const cases = [_]struct { filter: []const u8, want: [8]D }{
        .{ .filter = "ts >= 600", .want = .{ .skip, .skip, .skip, all, all, all, all, all } },
        .{ .filter = "u >= 600", .want = .{ .skip, .skip, .skip, .keep, .keep, .keep, .keep, .keep } },
        .{ .filter = "x >= -3", .want = .{ .keep, .keep, .keep, .keep, .keep, .keep, .keep, .keep } },
        .{ .filter = "n IS NOT NULL", .want = .{ .keep, .skip, .keep, .keep, all, all, all, all } },
    };
    for (cases) |c| {
        const f = try filter_parser.parse(arena, c.filter, &meta, null);
        for (meta.row_groups.items, c.want, 0..) |*rg, want, i| {
            const got = filter_prune.pruneRowGroup(rg, f, &meta);
            testing.expectEqual(want, got) catch |err| {
                std.debug.print("{s}: row group {d} decided {s}, want {s}\n", .{
                    c.filter, i, @tagName(got), @tagName(want),
                });
                return err;
            };
        }
    }
}

test "full match: GROUP BY on the filter column" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};

    // b = ts / 100: group 2 holds b = 4, 5 (partial); groups 3-7 hold b = 6..15 (proven).
    const res = try checkFullMatchQuery(&inputs, .{
        .filter = "b >= 5",
        .aggregate = "count(*) AS n, sum(x) AS sx",
        .group_by = "b",
        .full_match = 5,
    });
    defer freeResult(res);
    const rows = res.output.group_rows orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 11), rows.len);
    for (rows) |r| try testing.expectEqual(@as(i128, 100), r[1].i);

    const keyed = try checkFullMatchQuery(&inputs, .{
        .filter = "ts >= 500",
        .aggregate = "count(*) AS n, sum(x) AS sx",
        .group_by = "b",
        .full_match = 5,
    });
    freeResult(keyed);
}

test "full match: several files keep their own decisions" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{
        .{ .name = full_match_fixture, .bytes = bytes },
        .{ .name = full_match_fixture, .bytes = bytes },
        .{ .name = full_match_fixture, .bytes = bytes },
    };
    const res = try checkFullMatchQuery(&inputs, .{
        .filter = "ts >= 500",
        .aggregate = "count(*) AS n, sum(ts) AS st",
        .full_match = 15,
    });
    defer freeResult(res);
    try testing.expectEqual(@as(i128, 3 * 1100), res.output.aggs[0].value.i);
}

test "full match: filter-only chunks of proven row groups are never read" {
    const clean = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(clean);

    var meta_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer meta_arena.deinit();
    const meta = try metadata.open(meta_arena.allocator(), clean);

    const cases = [_]struct { col: usize, rgs: []const usize, q: FullMatchQuery }{
        .{ .col = 0, .rgs = &.{ 3, 4, 5, 6, 7 }, .q = .{
            .filter = "ts >= 500",
            .aggregate = "count(*) AS n, sum(x) AS sx",
            .full_match = 5,
        } },
        .{ .col = 2, .rgs = &.{ 3, 4, 5, 6, 7 }, .q = .{
            .filter = "s >= 'k000500'",
            .aggregate = "count(*) AS n, sum(x) AS sx",
            .full_match = 5,
        } },
        .{ .col = 4, .rgs = &.{ 4, 5, 6, 7 }, .q = .{
            .filter = "n IS NOT NULL",
            .aggregate = "count(*) AS n, sum(x) AS sx",
            .full_match = 4,
        } },
    };
    for (cases) |c| {
        const poisoned = try testing.allocator.dupe(u8, clean);
        defer testing.allocator.free(poisoned);
        poisonChunks(poisoned, &meta, c.col, c.rgs);
        const poisoned_in = [_]Input{.{ .name = "poisoned", .bytes = poisoned }};

        var want_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer want_arena.deinit();
        const clean_in = [_]Input{.{ .name = "clean", .bytes = clean }};
        const want = try runFullMatchQuery(want_arena.allocator(), &clean_in, c.q, 1, false);
        defer freeResult(want);

        for ([_]usize{ 1, 16 }) |parallelism| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const got = try runFullMatchQuery(arena_state.allocator(), &poisoned_in, c.q, parallelism, false);
            defer freeResult(got);
            try expectSameAnswer(want, got);
            try testing.expectEqual(c.q.full_match, got.row_groups_full_match);
        }

        // Control: the poison is detectable once the column is read, or the checks above prove nothing.
        var ctl_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer ctl_arena.deinit();
        var ctl_q = c.q;
        ctl_q.aggregate = "count(*) AS n";
        if (runFullMatchQuery(ctl_arena.allocator(), &poisoned_in, ctl_q, 1, true)) |r| {
            freeResult(r);
            std.debug.print("full match: poisoned column {d} decoded cleanly under --scan-all\n", .{c.col});
            return error.TestUnexpectedResult;
        } else |_| {}
    }
}

// ------------------------------------------------------------
// Statistics order: filters and pruning on columns whose order is not the signed one their bytes suggest.
// Fixtures from tools/zpq-gen stats_order; expected answers are hand-computed from the generator's formulas.
// ------------------------------------------------------------

test "unsigned columns filter and prune in unsigned order" {
    try expectCountSum(unsigned_order_fixture, &.{
        .{ .filter = "u32 >= 2147483648", .n = 640, .sum_i = 450240 },
        .{ .filter = "u32 = 2147483648", .n = 1, .sum_i = 384 },
        .{ .filter = "u32 < 2147483648", .n = 384, .sum_i = 73536 },
        .{ .filter = "u32 != 3000000000", .n = 1023, .sum_i = 523264 },
        .{ .filter = "u32 IN (0, 4294967295)", .n = 2, .sum_i = 1023 },
        .{ .filter = "u64 > 9223372036854775807", .n = 640, .sum_i = 450240 },
        .{ .filter = "u64 = 18446744073709551615", .n = 1, .sum_i = 1023 },
        .{ .filter = "u8 >= 128", .n = 512, .sum_i = 294656 },
        .{ .filter = "u16 BETWEEN 32768 AND 65535", .n = 512, .sum_i = 293888 },
        .{ .filter = "n32 > 2147483647", .n = 256, .sum_i = 147456 },
        // Literals outside the column's range have a constant answer.
        .{ .filter = "u32 > -1", .n = 1024, .sum_i = 523776 },
        .{ .filter = "u32 = -5", .n = 0, .sum_i = 0 },
        .{ .filter = "u64 < 18446744073709551616", .n = 1024, .sum_i = 523776 },
        .{ .filter = "NOT u64 <= 18446744073709551615", .n = 0, .sum_i = 0 },
    });
}

test "unsigned columns: row-group decisions read bounds unsigned" {
    const bytes = (try loadFixture(unsigned_order_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, bytes);

    const D = filter_prune.Decision;
    const cases = [_]struct { filter: []const u8, want: [4]D }{
        .{ .filter = "u32 >= 3000000000", .want = .{ .skip, .skip, .keep, .keep } },
        .{ .filter = "u32 < 256", .want = .{ .keep, .skip, .skip, .skip } },
        .{ .filter = "u64 >= 18446744073709551360", .want = .{ .skip, .skip, .skip, .keep } },
        .{ .filter = "u64 = 9223372036854775808", .want = .{ .skip, .keep, .skip, .skip } },
        .{ .filter = "n32 IS NULL", .want = .{ .keep, .keep, .keep, .always_match } },
    };
    for (cases) |c| {
        const f = try filter_parser.parse(arena, c.filter, &meta, null);
        for (meta.row_groups.items, c.want, 0..) |*rg, want, i| {
            const got = filter_prune.pruneRowGroup(rg, f, &meta);
            testing.expectEqual(want, got) catch |err| {
                std.debug.print("{s}: row group {d} decided {s}, want {s}\n", .{
                    c.filter, i, @tagName(got), @tagName(want),
                });
                return err;
            };
        }
    }
}

test "deprecated min/max prune only where their signed order is the column's order" {
    try expectCountSum(deprecated_stats_fixture, &.{
        // Byte arrays, DECIMAL and unsigned: the signed pair excludes a stored value from its own row group.
        .{ .filter = "s = 'a'", .n = 1, .sum_i = 3 },
        .{ .filter = "s < 'b'", .n = 1, .sum_i = 3 },
        .{ .filter = "dec = 1.00", .n = 1, .sum_i = 1 },
        .{ .filter = "dec < 1.28", .n = 1, .sum_i = 1 },
        .{ .filter = "u = 1", .n = 1, .sum_i = 1 },
        .{ .filter = "u = 3000000000", .n = 1, .sum_i = 3 },
        // Signed integers and doubles: the pair is in their order and still prunes.
        .{ .filter = "i = 2", .n = 1, .sum_i = 2 },
        .{ .filter = "d >= 2.5", .n = 4, .sum_i = 309 },
        .{ .filter = "idec = 1.28", .n = 1, .sum_i = 2 },
    });

    const bytes = (try loadFixture(deprecated_stats_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, bytes);
    const D = filter_prune.Decision;
    const cases = [_]struct { filter: []const u8, want: [2]D }{
        .{ .filter = "s = 'a'", .want = .{ .unknown, .unknown } },
        .{ .filter = "dec = 6.00", .want = .{ .unknown, .unknown } },
        .{ .filter = "u = 11", .want = .{ .unknown, .unknown } },
        .{ .filter = "i > 100", .want = .{ .skip, .keep } },
        .{ .filter = "d < 1", .want = .{ .keep, .skip } },
        // DECIMAL over INT32 compares as its signed unscaled integer: the pair is in numeric order.
        .{ .filter = "idec > 6.50", .want = .{ .skip, .keep } },
        .{ .filter = "idec < 3", .want = .{ .keep, .skip } },
    };
    for (cases) |c| {
        const f = try filter_parser.parse(arena, c.filter, &meta, null);
        for (meta.row_groups.items, c.want, 0..) |*rg, want, i| {
            const got = filter_prune.pruneRowGroup(rg, f, &meta);
            testing.expectEqual(want, got) catch |err| {
                std.debug.print("{s}: row group {d} decided {s}, want {s}\n", .{
                    c.filter, i, @tagName(got), @tagName(want),
                });
                return err;
            };
        }
    }
}

test "deprecated min/max never answer a DECIMAL aggregate under --trust-stats" {
    const bytes = (try loadFixture(deprecated_stats_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = deprecated_stats_fixture, .bytes = bytes }};
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
        .inputs = &inputs,
        .aggregate = "min(dec) AS lo, max(dec) AS hi, max(i) AS mi",
        .parallelism = 1,
        .trust_stats = true,
    });
    defer freeResult(res);
    // DECIMAL(9,2): exact unscaled values.
    const d92: expr_ast.Dec = .{ .precision = 9, .scale = 2 };
    try testing.expectEqual(DecValue{ .v = 100, .spec = d92 }, res.output.aggs[0].value.dec);
    try testing.expectEqual(DecValue{ .v = 700, .spec = d92 }, res.output.aggs[1].value.dec);
    try testing.expectEqual(@as(i128, 103), res.output.aggs[2].value.i);
}

test "bounds in a declared column order zpq does not implement never prune" {
    // `s` declares an unknown order whose bounds, read bytewise, exclude 'B' and 'Y' from their row groups and pages.
    try expectCountSum(column_order_fixture, &.{
        .{ .filter = "s = 'B'", .n = 1, .sum_i = 1 },
        .{ .filter = "s = 'Y'", .n = 1, .sum_i = 102 },
        .{ .filter = "s < 'a'", .n = 2, .sum_i = 103 },
        .{ .filter = "s >= 'a'", .n = 4, .sum_i = 209 },
        .{ .filter = "i > 100", .n = 3, .sum_i = 306 },
    });

    const bytes = (try loadFixture(column_order_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, bytes);
    const D = filter_prune.Decision;
    const cases = [_]struct { filter: []const u8, want: [2]D }{
        .{ .filter = "s = 'B'", .want = .{ .unknown, .unknown } },
        .{ .filter = "s >= 'zz'", .want = .{ .unknown, .unknown } },
        // `i` keeps TYPE_DEFINED_ORDER.
        .{ .filter = "i > 100", .want = .{ .skip, .always_match } },
    };
    for (cases) |c| {
        const f = try filter_parser.parse(arena, c.filter, &meta, null);
        for (meta.row_groups.items, c.want, 0..) |*rg, want, i| {
            const got = filter_prune.pruneRowGroup(rg, f, &meta);
            testing.expectEqual(want, got) catch |err| {
                std.debug.print("{s}: row group {d} decided {s}, want {s}\n", .{
                    c.filter, i, @tagName(got), @tagName(want),
                });
                return err;
            };
        }
    }
}

test "!= on a float chunk whose bounds are the literal skips only when nan_count proves no NaN" {
    // Every row group records [-0, 0]; row groups 0 and 2 hold a NaN, which `!= 0` keeps.
    try expectCountSum(nan_stats_fixture, &.{
        .{ .filter = "d != 0", .n = 2, .sum_i = 8 },
        .{ .filter = "NOT d = 0", .n = 2, .sum_i = 8 },
        .{ .filter = "d = 0", .n = 7, .sum_i = 28 },
    });

    const bytes = (try loadFixture(nan_stats_fixture)) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, bytes);
    const rgs = meta.row_groups.items;
    try testing.expectEqual(@as(?i64, null), rgs[0].columns.items[0].meta_data.?.statistics.?.nan_count);
    try testing.expectEqual(@as(?i64, 0), rgs[1].columns.items[0].meta_data.?.statistics.?.nan_count);
    const f = try filter_parser.parse(arena, "d != 0", &meta, null);
    const D = filter_prune.Decision;
    for (meta.row_groups.items, [_]D{ .keep, .skip, .keep }, 0..) |*rg, want, i| {
        const got = filter_prune.pruneRowGroup(rg, f, &meta);
        testing.expectEqual(want, got) catch |err| {
            std.debug.print("d != 0: row group {d} decided {s}, want {s}\n", .{ i, @tagName(got), @tagName(want) });
            return err;
        };
    }
}

test "clashing output column names are rejected and named" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};

    const Case = struct {
        group_by: ?[]const u8 = null,
        aggregate: []const u8,
        select_cols: ?[]const []const u8 = null,
        want: anyerror,
        column: []const u8,
    };
    const cases = [_]Case{
        // A key renamed away from its source column and an aggregate named after it: `s` used to show the key.
        .{ .group_by = "s AS k", .aggregate = "sum(x) AS s", .want = error.AmbiguousOutputColumn, .column = "s" },
        .{ .group_by = "b", .aggregate = "count(*) AS b", .want = error.AmbiguousOutputColumn, .column = "b" },
        .{
            .group_by = "b",
            .aggregate = "sum(x) AS t, min(x) AS T",
            .want = error.DuplicateOutputColumn,
            .column = "T",
        },
        .{ .aggregate = "sum(x) AS t, min(x) AS t", .want = error.DuplicateOutputColumn, .column = "t" },
        .{
            .group_by = "b AS k, ts AS k",
            .aggregate = "count(*) AS c",
            .want = error.DuplicateOutputColumn,
            .column = "k",
        },
        // The SQL front end's select list: `SELECT s AS k, sum(x) AS s ... GROUP BY s`.
        .{
            .group_by = "s",
            .aggregate = "sum(x) AS s",
            .select_cols = &.{ "s AS k", "sum(x) AS s" },
            .want = error.AmbiguousOutputColumn,
            .column = "s",
        },
    };
    for (cases) |c| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        var diag: Diag = .{};
        const res = @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .aggregate = c.aggregate,
            .group_by = c.group_by,
            .select_cols = try selectList(arena_state.allocator(), c.select_cols),
            .parallelism = 1,
            .diag = &diag,
        });
        try testing.expectError(c.want, res);
        try testing.expectEqualStrings(c.column, diag.column.get());
    }
}

test "unaliased aggregates keep the function name unless it clashes, then take the call text" {
    const bytes = (try loadFullMatchFixture()) orelse return error.SkipZigTest;
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = full_match_fixture, .bytes = bytes }};

    const Case = struct {
        group_by: ?[]const u8 = null,
        aggregate: []const u8,
        select_cols: ?[]const []const u8 = null,
        want: []const []const u8,
    };
    const cases = [_]Case{
        .{ .aggregate = "sum(x)", .want = &.{"sum"} },
        .{ .aggregate = "sum(x), sum(ts), count(*)", .want = &.{ "sum(x)", "sum(ts)", "count" } },
        .{ .aggregate = "count(*) AS count, count(n)", .want = &.{ "count", "count(n)" } },
        .{
            .aggregate = "sum(x) FILTER (WHERE ts > 5), sum(x)",
            .want = &.{ "sum(x) FILTER (WHERE ts > 5)", "sum(x)" },
        },
        .{ .group_by = "b", .aggregate = "min(x), min(ts)", .want = &.{ "b", "min(x)", "min(ts)" } },
        // The SQL front end lists unaliased aggregates by call text, which used to resolve to nothing.
        .{
            .group_by = "b",
            .aggregate = "count(*), sum(x)",
            .select_cols = &.{ "b", "count(*)", "sum(x)" },
            .want = &.{ "b", "count(*)", "sum(x)" },
        },
    };
    for (cases) |c| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
            .inputs = &inputs,
            .aggregate = c.aggregate,
            .group_by = c.group_by,
            .select_cols = try selectList(arena_state.allocator(), c.select_cols),
            .parallelism = 1,
        });
        defer freeResult(res);
        if (res.output.group_cols) |cols| {
            try testing.expectEqual(c.want.len, cols.len);
            for (c.want, cols) |w, g| try testing.expectEqualStrings(w, g);
        } else {
            try testing.expectEqual(c.want.len, res.output.aggs.len);
            for (c.want, res.output.aggs) |w, g| try testing.expectEqualStrings(w, g.alias);
        }
    }
}

test "page-pruned row groups decode just their kept rows, with the answers of whole columns" {
    var compaction: consumer.CompactionControl = .{};
    // Tiny pages with a page index, dictionary and plain encoded, nullable columns of every common type.
    const files = [_][]const u8{
        "data/parquet-testing/data/alltypes_tiny_pages.parquet",
        "data/parquet-testing/data/alltypes_tiny_pages_plain.parquet",
    };
    // Only conjunctive leaves prune pages: the OR is a control that decodes whole columns.
    const filters = [_]struct { sql: []const u8, compacts: bool }{
        .{ .sql = "id >= 3000 AND id < 3100", .compacts = true },
        .{ .sql = "id < 50", .compacts = true },
        .{ .sql = "id >= 7000 OR id < 10", .compacts = false },
        .{ .sql = "id = 4242", .compacts = true },
        .{ .sql = "id >= 1000 AND id < 1400 AND int_col > 3", .compacts = true },
    };
    const shapes = [_]struct { agg: []const u8, group: ?[]const u8 }{
        .{ .agg = "count(*) AS n, sum(bigint_col) AS sb, count(float_col) AS cf, min(double_col) AS md, " ++
            "max(string_col) AS ms, min(date_string_col) AS mdate, sum(tinyint_col) AS st, count(bool_col) AS cb", .group = null },
        .{ .agg = "count(*) AS n, sum(int_col) AS si, max(id) AS hi", .group = "string_col" },
        .{ .agg = "count(*) AS n, min(id) AS lo", .group = "month, bool_col" },
    };
    for (files) |fixture| {
        const bytes = metadata.readFileSlice(fixture, testing.allocator) catch |err| {
            if (err == error.FileNotFound) return error.SkipZigTest;
            return err;
        };
        defer testing.allocator.free(bytes);
        const inputs = [_]Input{.{ .name = fixture, .bytes = bytes }};
        for (filters) |f| for (shapes) |shape| for ([_]usize{ 1, 4 }) |j| {
            var arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .filter = f.sql,
                .aggregate = shape.agg,
                .group_by = shape.group,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .compaction = &compaction,
                .direct_hash_fold = .off,
            });
            compaction.enabled = false;
            var want = try runMultiAggregate(testing.allocator, a, args);
            defer want.deinit(testing.allocator);
            compaction.enabled = true;
            const before = compaction.row_groups.load(.monotonic);
            var got = try runMultiAggregate(testing.allocator, a, args);
            defer got.deinit(testing.allocator);
            testing.expectEqual(f.compacts, compaction.row_groups.load(.monotonic) > before) catch |e| {
                std.debug.print("compaction: {s} {s}\n", .{ fixture, f.sql });
                return e;
            };
            testing.expectEqualDeep(want.output.aggs, got.output.aggs) catch |e| {
                std.debug.print("{s} filter {s} j{d}\n", .{ fixture, f.sql, j });
                return e;
            };
            testing.expectEqualDeep(want.output.group_rows, got.output.group_rows) catch |e| {
                std.debug.print("{s} grouped filter {s} j{d}\n", .{ fixture, f.sql, j });
                return e;
            };
            try testing.expectEqual(want.rows_matched, got.rows_matched);
        };
    }

    // Scalar string min/max with a memory budget still takes page-index compaction when <= 50% of rows survive.
    if (metadata.readFileSlice("data/parquet-testing/data/alltypes_tiny_pages_plain.parquet", testing.allocator)) |bytes| {
        defer testing.allocator.free(bytes);
        const inputs = [_]Input{.{ .name = "tiny_pages_plain.parquet", .bytes = bytes }};
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .filter = "id >= 3000 AND id < 3100",
            .aggregate = "min(string_col) AS mn, max(date_string_col) AS mx",
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .max_memory = 64 * 1024 * 1024,
            .decode_limit = 64 * 1024 * 1024,
            .compaction = &compaction,
        });
        compaction.enabled = false;
        var want = try runMultiAggregate(testing.allocator, a, args);
        defer want.deinit(testing.allocator);
        compaction.enabled = true;
        const before = compaction.row_groups.load(.monotonic);
        var got = try runMultiAggregate(testing.allocator, a, args);
        defer got.deinit(testing.allocator);
        try testing.expect(compaction.row_groups.load(.monotonic) > before);
        try testing.expectEqualDeep(want.output.aggs, got.output.aggs);
    } else |err| if (err != error.FileNotFound) return err;
}

test "page-pruned DECIMAL and INT96 columns decode whole and answer as with compaction off" {
    var compaction: consumer.CompactionControl = .{};
    // INT32/INT64/FLBA-backed DECIMAL(9/18/38) and INT96, required and optional, behind a page index: their exact
    // decoders read whole chunks, so a row group reading them decodes whole columns rather than compacting.
    const fixture = "ci/fixtures/parquet/decimal_int96_page_index.parquet";
    const bytes = metadata.readFileSlice(fixture, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(bytes);
    const inputs = [_]Input{.{ .name = fixture, .bytes = bytes }};
    const shapes = [_]struct { agg: []const u8, compacts: ?bool }{
        .{ .agg = "count(*) AS n, sum(d9) AS a, sum(d18) AS b, max(d38) AS c", .compacts = false },
        .{ .agg = "count(*) AS n, sum(d9o) AS a, min(d18o) AS b, max(d38o) AS c, count(d38o) AS cc", .compacts = false },
        .{ .agg = "count(*) AS n, min(ts) AS t, max(tso) AS u, count(tso) AS cu", .compacts = false },
        // A control reading neither: whether it compacts is not this test's subject, only that answers agree.
        .{ .agg = "count(*) AS n, max(id) AS hi", .compacts = null },
    };
    for ([_][]const u8{ "id >= 100 AND id < 140", "id >= 1490 AND id < 1510", "id = 2999" }) |f| for (shapes) |shape|
        for ([_]usize{ 1, 4 }) |j| {
            var arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .filter = f,
                .aggregate = shape.agg,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .compaction = &compaction,
            });
            compaction.enabled = false;
            var want = try runMultiAggregate(testing.allocator, a, args);
            defer want.deinit(testing.allocator);
            compaction.enabled = true;
            const before = compaction.row_groups.load(.monotonic);
            var got = try runMultiAggregate(testing.allocator, a, args);
            defer got.deinit(testing.allocator);
            if (shape.compacts) |c| try testing.expectEqual(c, compaction.row_groups.load(.monotonic) > before);
            try testing.expectEqualDeep(want.output.aggs, got.output.aggs);
        };
}

test "a payload page whose rows the filter rejects is not decoded; one with a selected row reports its corruption" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    const n = 100000;
    const k = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    const v_def = try a.alloc(u32, n);
    for (0..n) |i| {
        k[i] = @intCast(i);
        // Distinct values keep multiple value pages even when dictionary indices fit in a single page.
        v[i] = @intCast(i * 97);
        v_def[i] = @intFromBool(i % 5 != 0);
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = v, .def_levels = v_def, .max_def = 1 } } },
    };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, n, .SNAPPY, .{}, .{});
    const bytes = sink.buffer.items;
    // Corrupt the third data page of `v`: its snappy stream claims an impossible length.
    const meta = try metadata.open(a, bytes);
    const cm = meta.row_groups.items[0].columns.items[1].meta_data.?;
    var pos: usize = @intCast(cm.data_page_offset);
    var first_row: usize = 0;
    var page: usize = 0;
    var rows: usize = 0;
    while (true) : (page += 1) {
        var rdr = thrift_mod.Reader.init(bytes[pos..]);
        const header = try schema.PageHeader.read(&rdr);
        rows = @intCast(header.data_page_header.?.num_values);
        if (page == 2) {
            @memset(bytes[pos + rdr.pos ..][0..4], 0xff);
            break;
        }
        first_row += rows;
        pos += rdr.pos + @as(usize, @intCast(header.compressed_page_size));
    }
    const inputs = [_]Input{.{ .name = "corrupt-payload.parquet", .bytes = bytes }};
    // The canonical site: what an unfiltered scan, which decodes every page, reports.
    var whole: Diag = .{};
    try testing.expectError(error.DecompressionFailed, @import("test_support.zig").runAgg(testing.allocator, a, .{
        .inputs = &inputs,
        .aggregate = "count(*) AS n, sum(v) AS s",
        .parallelism = 1,
        .diag = &whole,
    }));
    var select_one_buf: [64]u8 = undefined;
    const select_one = try std.fmt.bufPrint(&select_one_buf, "k = {d}", .{first_row + rows / 2});
    for ([_]usize{ 1, 4 }) |j| for ([_]usize{ 1 << 20, 512 << 20 }) |budget| {
        // Every row of the corrupt page rejected (with others kept): the answer, from the other pages.
        for ([_][]const u8{ "k < 1000", "k >= 99000 OR k < 10" }) |rejecting| {
            var ok = try @import("test_support.zig").runAgg(testing.allocator, a, .{
                .inputs = &inputs,
                .filter = rejecting,
                .aggregate = "count(*) AS n, sum(v) AS s",
                .parallelism = j,
                .max_memory = budget,
            });
            defer ok.deinit(testing.allocator);
            try testing.expect(ok.output.aggs[0].value.i > 0);
        }
        // A filter keeping one of its rows reads the page, and reports the canonical decode error at that page.
        var diag: Diag = .{};
        const failed = @import("test_support.zig").runAgg(testing.allocator, a, .{
            .inputs = &inputs,
            .filter = select_one,
            .aggregate = "count(*) AS n, sum(v) AS s",
            .parallelism = j,
            .max_memory = budget,
            .diag = &diag,
        });
        if (failed) |res| {
            var r = res;
            r.deinit(testing.allocator);
            return error.TestExpectedError;
        } else |e| try testing.expectEqual(error.DecompressionFailed, e);
        try testing.expectEqual(@as(usize, 0), diag.detail.decode.row_group);
        try testing.expectEqualStrings("v", diag.detail.decode.column.get());
        try testing.expectEqual(whole.detail.decode.page, diag.detail.decode.page);
    };
}

test "page index: null pages a footer contradicts do not drop rows" {
    // These files flag every page of their two REQUIRED columns all-null in the ColumnIndex, while every page holds
    // values. Pruning on that claim answered 0 for filters every other row satisfies.
    const files = [_][]const u8{
        "data/parquet-testing/data/datapage_v1-snappy-compressed-checksum.parquet",
        "data/parquet-testing/data/datapage_v1-uncompressed-checksum.parquet",
        "data/parquet-testing/data/datapage_v1-corrupt-checksum.parquet",
    };
    const Query = struct { filter: []const u8, want: i128 };
    const queries = [_]Query{
        .{ .filter = "a > -66052", .want = 2560 },
        .{ .filter = "a IS NOT NULL", .want = 5120 },
        .{ .filter = "b < 0 OR b >= 0", .want = 5120 },
    };
    for (files) |fixture| {
        const bytes = metadata.readFileSlice(fixture, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{fixture});
                return error.SkipZigTest;
            }
            return err;
        };
        defer testing.allocator.free(bytes);
        const inputs = [_]Input{.{ .name = fixture, .bytes = bytes }};
        for (queries) |q| {
            var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena_state.deinit();
            const res = try @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
                .inputs = &inputs,
                .filter = q.filter,
                .aggregate = "count(*) AS n",
                .parallelism = 1,
            });
            defer freeResult(res);
            testing.expectEqual(q.want, res.output.aggs[0].value.i) catch |err| {
                std.debug.print("{s}: filter {s}\n", .{ fixture, q.filter });
                return err;
            };
        }
    }
}

test "runMultiAggregate: inputs whose nesting differs are a schema mismatch" {
    // Columns bind by leaf index against file 0. Here file 1 has the same element names in the same order, but
    // `name` is a top-level column rather than a field of `r`, so leaf 1 means different columns in the two files.
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const m0 = try test_fixtures.sharedLeafNameMeta(a);
    var m1 = try test_fixtures.sharedLeafNameMeta(a);
    m1.schema.items[0].num_children = 6;
    m1.schema.items[1].num_children = 1;

    const inputs = [_]Input{ .{ .name = "f0", .bytes = "" }, .{ .name = "f1", .bytes = "" } };
    const metas = [_]schema.FileMetaData{ m0, m1 };
    var diag: Diag = .{};
    try testing.expectError(error.SchemaMismatch, @import("test_support.zig").runAgg(testing.allocator, a, .{
        .inputs = &inputs,
        .metas = &metas,
        .aggregate = "sum(key) AS s",
        .parallelism = 1,
        .diag = &diag,
    }));
    try testing.expectEqualStrings("f1", diag.input.?);
    const mismatch = diag.detail.schema_mismatch;
    try testing.expectEqual(@as(usize, 1), mismatch.file);
    try testing.expectEqualStrings("f0", mismatch.first_input);
    try testing.expectEqualStrings(m0.schema.items[0].name, diag.column.get());
    try testing.expectEqualStrings(m1.schema.items[0].name, mismatch.other.get());
}

test "runMultiAggregate: an input that is not Parquet is named with the reason" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const inputs = [_]Input{.{ .name = "notes.txt", .bytes = "not a parquet file at all" }};
    var diag: Diag = .{};
    try testing.expectError(error.NotParquet, @import("test_support.zig").runAgg(testing.allocator, arena_state.allocator(), .{
        .inputs = &inputs,
        .aggregate = "count(*) AS n",
        .parallelism = 1,
        .diag = &diag,
    }));
    try testing.expectEqualStrings("notes.txt", diag.input.?);
    try testing.expect(diag.cause != null);
}

// ============================================================ Poisoned statistics.
//
// Checked-in fixtures with their footer, ColumnIndex or OffsetIndex rewritten in memory so they lie in the ways
// `statistics.chunkStats` and `statistics.pageIndexIsPlausible` check for. By default every answer is the decoded
// one. Under --trust-stats impossible claims are still refused, while contradictory or uncorroborated ones are taken
// as written, lie and all.
// ============================================================

test "poisoned stats: chunk bounds with min above max are refused, by default and under --trust-stats" {
    const edit = struct {
        fn f(meta: *schema.FileMetaData) void {
            for ([_]usize{ 0, 2, 3, 5 }) |ci| {
                const st = rg1Stats(meta, ci);
                std.mem.swap(?[]const u8, &st.min_value, &st.max_value);
                std.mem.swap(?[]const u8, &st.min, &st.max);
            }
        }
    }.f;
    try expectPoisonCases(full_match_fixture, .{ .footer = edit }, &.{
        .{ .filter = "ts = 300", .n = 1, .trusted = 1 },
        .{ .filter = "ts >= 250 AND ts <= 260", .n = 11, .trusted = 11 },
        .{ .filter = "s = 'k000300-pppppppppppppppppppppppp'", .n = 1, .trusted = 1 },
        .{ .filter = "u = 300", .n = 1, .trusted = 1 },
        .{ .filter = "x > 5 AND ts >= 200 AND ts < 400", .n = 29, .trusted = 29 },
    });
}

test "poisoned stats: an all-null count beside bounds decodes by default and is trusted under --trust-stats" {
    const edit = struct {
        fn f(meta: *schema.FileMetaData) void {
            rg1Stats(meta, 0).null_count = 200;
        }
    }.f;
    try expectPoisonCases(full_match_fixture, .{ .footer = edit }, &.{
        .{ .filter = "ts IS NULL", .n = 0, .trusted = 200 },
        .{ .filter = "ts IS NOT NULL", .n = 1600, .trusted = 1400 },
        .{ .filter = "ts = 300", .n = 1, .trusted = 1 },
    });
}

test "poisoned stats: a zero null count with no bounds decodes by default and is trusted under --trust-stats" {
    // Row group 1's n is all null, so its writer kept no bounds; the footer now claims no nulls either.
    const edit = struct {
        fn f(meta: *schema.FileMetaData) void {
            rg1Stats(meta, 4).null_count = 0;
        }
    }.f;
    try expectPoisonCases(full_match_fixture, .{ .footer = edit }, &.{
        .{ .filter = "n IS NULL", .n = 320, .trusted = 120 },
        .{ .filter = "n IS NOT NULL", .n = 1280, .trusted = 1480 },
    });
}

// ============================================================ Computed integer dense_fold tests.

fn writeIntTestParquet(
    a: std.mem.Allocator,
    x_vals: []const i64,
    x_defs: ?[]const u32,
    v_vals: []const i64,
    ts_vals: ?[]const i64,
    rg_rows: usize,
    as_i32: bool,
) ![]u8 {
    const streaming = @import("../writer/streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var cols_buf: [3]expr_agg.OutputCol = undefined;
    var ncols: usize = 0;
    if (as_i32) {
        const x32 = try a.alloc(i32, x_vals.len);
        for (x_vals, x32) |src, *dst| dst.* = @intCast(src);
        cols_buf[ncols] = .{
            .name = "x",
            .parquet_type = .INT32,
            .nullable = x_defs != null,
            .col = .{ .i32 = .{ .values = x32, .def_levels = x_defs, .max_def = if (x_defs != null) 1 else 0 } },
        };
    } else {
        cols_buf[ncols] = .{
            .name = "x",
            .parquet_type = .INT64,
            .nullable = x_defs != null,
            .col = .{ .i64 = .{ .values = x_vals, .def_levels = x_defs, .max_def = if (x_defs != null) 1 else 0 } },
        };
    }
    ncols += 1;
    cols_buf[ncols] = .{
        .name = "v",
        .parquet_type = .INT64,
        .nullable = false,
        .col = .{ .i64 = .{ .values = v_vals } },
    };
    ncols += 1;
    if (ts_vals) |ts| {
        cols_buf[ncols] = .{
            .name = "ts",
            .parquet_type = .INT64,
            .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } },
            .nullable = false,
            .col = .{ .i64 = .{ .values = ts } },
        };
        ncols += 1;
    }
    _ = try @import("../consumer/encode.zig").writeAggregateRowsEncoded(a, sink.sink(), cols_buf[0..ncols], @intCast(x_vals.len), rg_rows, .SNAPPY, .{}, .{});
    return sink.buffer.items;
}

test "dense_fold computed integer key: parity, first-seen order, NULLs, negatives, filters, HAVING, ORDER BY LIMIT ties" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n = 2000;
    const x = try a.alloc(i64, n);
    const x_def = try a.alloc(u32, n);
    const v = try a.alloc(i64, n);
    const ts = try a.alloc(i64, n);
    for (0..n) |i| {
        const ii: i64 = @intCast(i);
        // Mix negative, zero, positive values, and NULLs across 4 row groups.
        x[i] = @rem(ii * 37, 201) - 100;
        x_def[i] = @intFromBool(i % 13 != 0);
        v[i] = @rem(ii * 11, 50) - 20;
        ts[i] = 1_700_000_000_000_000 + ii * 1_800_000_000;
    }
    const bytes = try writeIntTestParquet(a, x, x_def, v, ts, 500, false);
    const inputs = [_]Input{.{ .name = "computed-dense.parquet", .bytes = bytes }};

    const order_desc_keys = [_]expr_ast.OrderKey{.{ .column = 1, .descending = true }};
    const having_gt: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .gt, .literal = .{ .number = "5" } } };

    const Case = struct {
        group_by: []const u8,
        aggregate: []const u8 = "count(*) AS c",
        filter: ?[]const u8 = null,
        order: expr_ast.ResultOrder = .{},
        expect_dense: bool = true,
    };
    const cases = [_]Case{
        .{ .group_by = "x // 7 AS k" },
        .{ .group_by = "x // -7 AS k" },
        .{ .group_by = "x % 7 AS k" },
        .{ .group_by = "x + 15 AS k" },
        .{ .group_by = "x - 15 AS k" },
        .{ .group_by = "x * 2 AS k" },
        .{ .group_by = "abs(x) AS k" },
        .{ .group_by = "date_part('hour', ts) AS k" },
        .{ .group_by = "CASE WHEN x < -20 THEN -1 WHEN x <= 20 THEN 0 ELSE 1 END AS k" },
        .{ .group_by = "x // 7 AS k", .aggregate = "count(*) AS c, sum(v) AS s, avg(v) AS a, min(v) AS mn, max(v) AS mx" },
        .{ .group_by = "x // 7 AS k", .filter = "v > 0", .order = .{ .having = &having_gt } },
        .{ .group_by = "x // 7 AS k", .order = .{ .keys = &order_desc_keys, .limit = 5 } },
        .{ .group_by = "x // 7 AS k", .order = .{ .limit = 4 } },
    };
    for (cases) |tc| for ([_]usize{ 1, 4 }) |j| {
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        const base_args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .group_by = tc.group_by,
            .aggregate = tc.aggregate,
            .filter = tc.filter,
            .result_order = tc.order,
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = false,
        });
        var want = try runMultiAggregate(testing.allocator, run_arena.allocator(), base_args);
        defer freeResult(want);
        try want.output.applyResultOrder(testing.allocator, tc.order);
        var dense_args = base_args;
        dense_args.dense = true;
        var got = try runMultiAggregate(testing.allocator, run_arena.allocator(), dense_args);
        defer freeResult(got);
        try got.output.applyResultOrder(testing.allocator, tc.order);
        if (tc.expect_dense and j == 1) try testing.expect(got.timings.core.paths.has(.dense_fold));
        try expectSameAnswer(want, got);
    };
    // SQL-parsed integer casts (CAST / TRY_CAST) bound through sql_parser -> BoundAggregate.
    const meta = try metadata.open(a, bytes);
    const expr_parser = @import("../expr/parser.zig");
    const sql_parser = @import("../expr/sql_parser.zig");
    for ([_][]const u8{
        "SELECT CAST(x AS SMALLINT) AS k FROM 't'",
        "SELECT TRY_CAST(x // 2 AS TINYINT) AS k FROM 't'",
    }) |sql| for ([_]usize{ 1, 4 }) |j| {
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        const plan = try sql_parser.parseSqlPlan(ra, sql);
        const key_expr = try expr_parser.bindSyntax(ra, plan.syntax.?.select.?[0].expr, &meta, null);
        const keys = [_]expr_ast.Expr{key_expr};
        const calls = try expr_parser.parseAggList(ra, "count(*) AS c", &meta, null);
        const outputs = [_]scan_types.BoundOutputColumn{
            .{ .name = "k", .source = .{ .key = 0 } },
            .{ .name = "c", .source = .{ .agg = 0 } },
        };
        const bound: scan_types.BoundAggregate = .{ .calls = calls, .keys = &keys, .outputs = &outputs, .filter = null };
        const base_args: MultiAggArgs = .{
            .inputs = &inputs,
            .bound_aggregate = &bound,
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = false,
        };
        const want = try runMultiAggregate(testing.allocator, ra, base_args);
        defer freeResult(want);
        var dense_args = base_args;
        dense_args.dense = true;
        const got = try runMultiAggregate(testing.allocator, ra, dense_args);
        defer freeResult(got);
        if (j == 1) try testing.expect(got.timings.core.paths.has(.dense_fold));
        try expectSameAnswer(want, got);
    };
}

test "dense_fold computed integer key: unused/filtered dictionary entry never raises error or creates a group" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Low-cardinality column -> dictionary-encoded; row 0 has x = 0, remaining rows have x in 1..20.
    const n = 2000;
    const x = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    for (0..n) |i| {
        x[i] = if (i % 500 == 0) 0 else @intCast((i % 20) + 1);
        v[i] = @intCast(i);
    }
    const bytes = try writeIntTestParquet(a, x, null, v, null, 500, false);
    const inputs = [_]Input{.{ .name = "dict-zero.parquet", .bytes = bytes }};

    // CASE has bounded integer outputs, but its THEN branch divides by zero on x = 0; WHERE x > 0 filters x = 0 out.
    const key_div = "CASE WHEN x = 0 THEN 100 // x ELSE x // 5 END AS k";
    for ([_]usize{ 1, 4 }) |j| {
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        const want = try @import("test_support.zig").runAgg(testing.allocator, run_arena.allocator(), .{
            .inputs = &inputs,
            .group_by = key_div,
            .aggregate = "count(*) AS c",
            .filter = "x > 0",
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = false,
        });
        defer freeResult(want);
        const got = try @import("test_support.zig").runAgg(testing.allocator, run_arena.allocator(), .{
            .inputs = &inputs,
            .group_by = key_div,
            .aggregate = "count(*) AS c",
            .filter = "x > 0",
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = true,
        });
        defer freeResult(got);
        try expectSameAnswer(want, got);
    }
    // Without the filter, x = 0 is selected and must raise DivisionByZero on both routes.
    var err_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer err_arena.deinit();
    try testing.expectError(error.DivisionByZero, @import("test_support.zig").runAgg(testing.allocator, err_arena.allocator(), .{
        .inputs = &inputs,
        .group_by = key_div,
        .aggregate = "count(*) AS c",
        .parallelism = 1,
        .dense = true,
    }));

    // Filtered-out non-erroring dictionary value (x in 0..9) must never create a group.
    for ([_]usize{ 1, 4 }) |j| {
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        const got = try @import("test_support.zig").runAgg(testing.allocator, run_arena.allocator(), .{
            .inputs = &inputs,
            .group_by = "x // 10 AS k",
            .aggregate = "count(*) AS c",
            .filter = "x >= 10",
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = true,
        });
        defer freeResult(got);
        if (j == 1) try testing.expect(got.timings.core.paths.has(.dense_fold));
        // Only x in 10..20 survive -> buckets 1 and 2, never bucket 0.
        for (got.output.group_rows.?) |row| try testing.expect(row[0].i >= 1);
    }
}

test "dense_fold computed integer key: wrong footer min/max routes out-of-range values to GroupTable in first-seen order" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n = 2000;
    const x = try a.alloc(i64, n);
    const x_def = try a.alloc(u32, n);
    const v = try a.alloc(i64, n);
    for (0..n) |i| {
        // Place out-of-range values before, between, and after in-range values [0, 100].
        x[i] = switch (i) {
            0 => -500,
            1 => 5000,
            500 => 9999,
            1000 => -9999,
            1999 => 12345,
            else => @intCast((i * 7) % 101),
        };
        x_def[i] = @intFromBool(i != 7 and i != 777);
        v[i] = @intCast(i % 31);
    }
    const raw = try writeIntTestParquet(a, x, x_def, v, null, 500, false);
    // Patch every RG footer to claim x is in [0, 100].
    const lo_bytes = std.mem.toBytes(std.mem.nativeToLittle(i64, 0));
    const hi_bytes = std.mem.toBytes(std.mem.nativeToLittle(i64, 100));
    const edit = struct {
        var lo: [8]u8 = undefined;
        var hi: [8]u8 = undefined;
        fn f(meta: *schema.FileMetaData) void {
            for (meta.row_groups.items) |*rg| {
                const st = &rg.columns.items[0].meta_data.?.statistics.?;
                st.min_value = &lo;
                st.max_value = &hi;
                st.min = &lo;
                st.max = &hi;
            }
        }
    };
    edit.lo = lo_bytes;
    edit.hi = hi_bytes;
    const poisoned = try rewritten(raw, .{ .footer = edit.f });
    defer testing.allocator.free(poisoned);
    const inputs = [_]Input{.{ .name = "wrong-bounds.parquet", .bytes = poisoned }};

    const order_desc_keys = [_]expr_ast.OrderKey{.{ .column = 1, .descending = true }};
    const Case = struct {
        aggregate: []const u8 = "count(*) AS c",
        order: expr_ast.ResultOrder = .{},
    };
    const queries = [_]Case{
        .{},
        .{ .order = .{ .limit = 4 } },
        .{ .order = .{ .keys = &order_desc_keys, .limit = 6 } },
        .{ .aggregate = "count(*) AS c, sum(v) AS s, min(v) AS mn, max(v) AS mx" },
    };
    for (queries) |q| for ([_]usize{ 1, 4 }) |j| {
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        var want = try @import("test_support.zig").runAgg(testing.allocator, run_arena.allocator(), .{
            .inputs = &inputs,
            .group_by = "x // 10 AS k",
            .aggregate = q.aggregate,
            .result_order = q.order,
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = false,
        });
        defer freeResult(want);
        try want.output.applyResultOrder(testing.allocator, q.order);
        var got = try @import("test_support.zig").runAgg(testing.allocator, run_arena.allocator(), .{
            .inputs = &inputs,
            .group_by = "x // 10 AS k",
            .aggregate = q.aggregate,
            .result_order = q.order,
            .parallelism = j,
            .min_bytes_per_worker = 1,
            .dense = true,
        });
        defer freeResult(got);
        try got.output.applyResultOrder(testing.allocator, q.order);
        try testing.expect(got.timings.core.paths.has(.dense_fold));
        try expectSameAnswer(want, got);
    };
}

test "dense_fold computed integer key: multi-file differing ranges, missing stats, all-NULL RG, mixed INT32/INT64" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n = 1000;
    const x1 = try a.alloc(i64, n);
    const x2 = try a.alloc(i64, n);
    const x_null = try a.alloc(i64, n);
    const def_all_null = try a.alloc(u32, n);
    const def_all_present = try a.alloc(u32, n);
    const v = try a.alloc(i64, n);
    for (0..n) |i| {
        x1[i] = @intCast(i % 100);
        x2[i] = @intCast(500 + (i % 100));
        x_null[i] = 0;
        def_all_null[i] = 0;
        def_all_present[i] = 1;
        v[i] = @intCast(i % 17);
    }
    const f1_i64 = try writeIntTestParquet(a, x1, def_all_present, v, null, 500, false);
    const f2_i64 = try writeIntTestParquet(a, x2, def_all_present, v, null, 500, false);
    const f_null_i64 = try writeIntTestParquet(a, x_null, def_all_null, v, null, 500, false);
    const f1_i32 = try writeIntTestParquet(a, x1, def_all_present, v, null, 500, true);
    const strip = struct {
        fn f(meta: *schema.FileMetaData) void {
            for (meta.row_groups.items) |*rg| {
                rg.columns.items[0].meta_data.?.statistics = null;
            }
        }
    }.f;
    const f2_no_stats = try rewritten(f2_i64, .{ .footer = strip });
    defer testing.allocator.free(f2_no_stats);

    // 1. Differing ranges across files: takes dense and preserves file-then-row order.
    {
        const inputs = [_]Input{ .{ .name = "f1", .bytes = f1_i64 }, .{ .name = "f2", .bytes = f2_i64 } };
        for ([_]usize{ 1, 4 }) |j| {
            var ra = std.heap.ArenaAllocator.init(testing.allocator);
            defer ra.deinit();
            const want = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = false });
            defer freeResult(want);
            const got = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = true });
            defer freeResult(got);
            if (j == 1) try testing.expect(got.timings.core.paths.has(.dense_fold));
            try expectSameAnswer(want, got);
        }
    }
    // 2. One file missing stats: // 10 declines dense, % 10 still takes dense; both match.
    {
        const inputs = [_]Input{ .{ .name = "f1", .bytes = f1_i64 }, .{ .name = "f2-nostats", .bytes = f2_no_stats } };
        var ra = std.heap.ArenaAllocator.init(testing.allocator);
        defer ra.deinit();
        const want_div = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = 2, .min_bytes_per_worker = 1, .dense = false });
        defer freeResult(want_div);
        const got_div = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = 2, .min_bytes_per_worker = 1, .dense = true });
        defer freeResult(got_div);
        try testing.expect(!got_div.timings.core.paths.has(.dense_fold));
        try expectSameAnswer(want_div, got_div);

        const want_mod = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x % 10 AS k", .aggregate = "count(*) AS c", .parallelism = 2, .min_bytes_per_worker = 1, .dense = false });
        defer freeResult(want_mod);
        const got_mod = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x % 10 AS k", .aggregate = "count(*) AS c", .parallelism = 2, .min_bytes_per_worker = 1, .dense = true });
        defer freeResult(got_mod);
        try testing.expect(got_mod.timings.core.paths.has(.dense_fold));
        try expectSameAnswer(want_mod, got_mod);
    }
    // 3. One file with an all-NULL RG: corroborated all-NULL RG is skipped in bounds, dense still runs.
    {
        const inputs = [_]Input{ .{ .name = "f1", .bytes = f1_i64 }, .{ .name = "fnull", .bytes = f_null_i64 } };
        for ([_]usize{ 1, 4 }) |j| {
            var ra = std.heap.ArenaAllocator.init(testing.allocator);
            defer ra.deinit();
            const want = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = false });
            defer freeResult(want);
            const got = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = true });
            defer freeResult(got);
            if (j == 1) try testing.expect(got.timings.core.paths.has(.dense_fold));
            try expectSameAnswer(want, got);
        }
    }
    // 4. Mixed INT32 and INT64 files: matches dense=false cleanly.
    {
        const inputs = [_]Input{ .{ .name = "f1-i32", .bytes = f1_i32 }, .{ .name = "f2-i64", .bytes = f2_i64 } };
        for ([_]usize{ 1, 4 }) |j| {
            var ra = std.heap.ArenaAllocator.init(testing.allocator);
            defer ra.deinit();
            const want = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = false });
            defer freeResult(want);
            const got = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = j, .min_bytes_per_worker = 1, .dense = true });
            defer freeResult(got);
            try expectSameAnswer(want, got);
        }
    }
}

test "dense_fold computed integer key: few rows and sparse ranges stay on hash route" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n = 50;
    const x = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    for (0..n) |i| {
        x[i] = if (i == 0) 0 else if (i == 1) 100_000 else @intCast(i * 10);
        v[i] = @intCast(i);
    }
    const bytes = try writeIntTestParquet(a, x, null, v, null, 50, false);
    const inputs = [_]Input{.{ .name = "few-sparse.parquet", .bytes = bytes }};
    var ra = std.heap.ArenaAllocator.init(testing.allocator);
    defer ra.deinit();
    const want = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = 1, .dense = false });
    defer freeResult(want);
    const got = try @import("test_support.zig").runAgg(testing.allocator, ra.allocator(), .{ .inputs = &inputs, .group_by = "x // 10 AS k", .aggregate = "count(*) AS c", .parallelism = 1, .dense = true });
    defer freeResult(got);
    try testing.expect(!got.timings.core.paths.has(.dense_fold));
    try expectSameAnswer(want, got);
}

fn formatGroupAnswerBytes(a: std.mem.Allocator, res: @import("result.zig").MultiAggResult) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    const rows = res.output.group_rows orelse &.{};
    for (rows) |row| {
        for (row, 0..) |cell, ci| {
            if (ci > 0) try out.append(a, ',');
            var num_buf: [64]u8 = undefined;
            switch (cell) {
                .null_val => try out.appendSlice(a, "NULL"),
                .i => |iv| try out.appendSlice(a, std.fmt.bufPrint(&num_buf, "{d}", .{iv}) catch unreachable),
                .f => |fv| try out.appendSlice(a, std.fmt.bufPrint(&num_buf, "{d}", .{fv}) catch unreachable),
                .s => |sv| try out.appendSlice(a, sv),
                else => try out.appendSlice(a, "?"),
            }
        }
        try out.append(a, '\n');
    }
    return out.items;
}

test "dense_fold computed integer key: late lying footer in last row group preserves earlier work across COUNT, SUM and first-appearance order" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // Test both dictionary-coded (scale=10) and PLAIN-encoded (scale=100000, all-distinct raw values) 20-RG files.
    // Every RG 0..18 has values strictly inside [0, 100 * scale]; RG 19 (the LAST RG) has in-range values overlapping
    // earlier RGs plus one late out-of-range value on its very last row, while ONLY RG 19's footer lies about max_value.
    const specs = [_]struct { name: []const u8, scale: i64, group_by: []const u8 }{
        .{ .name = "late-lie-dict.parquet", .scale = 10, .group_by = "x // 10 AS k" },
        .{ .name = "late-lie-plain.parquet", .scale = 100_000, .group_by = "x // 100000 AS k" },
    };
    const n_rgs: usize = 20;
    const rg_rows: usize = 500;
    const n: usize = n_rgs * rg_rows;
    for (specs) |sp| {
        const x = try a.alloc(i64, n);
        const x_def = try a.alloc(u32, n);
        const v = try a.alloc(i64, n);
        const true_max: i64 = 100 * sp.scale + (if (sp.scale > 10) @as(i64, @intCast(rg_rows - 1)) else 0);
        const late_bucket: i64 = 500;
        for (0..n) |i| {
            const bucket: i64 = @intCast((i * 17) % 101);
            x[i] = if (i == n - 1)
                late_bucket * sp.scale
            else if (sp.scale > 10)
                bucket * sp.scale + @as(i64, @intCast(i % rg_rows))
            else
                bucket * sp.scale;
            x_def[i] = @intFromBool(i % 97 != 0 or i == n - 1);
            v[i] = @as(i64, @intCast((i % 29) + 1));
        }
        const raw = try writeIntTestParquet(a, x, x_def, v, null, rg_rows, false);
        // Patch ONLY the LAST row group's footer min/max so it falsely claims [0, true_max].
        const edit = struct {
            var lo: [8]u8 = undefined;
            var hi: [8]u8 = undefined;
            fn f(meta: *schema.FileMetaData) void {
                const last = &meta.row_groups.items[meta.row_groups.items.len - 1];
                const st = &last.columns.items[0].meta_data.?.statistics.?;
                st.min_value = &lo;
                st.max_value = &hi;
                st.min = &lo;
                st.max = &hi;
            }
        };
        edit.lo = std.mem.toBytes(std.mem.nativeToLittle(i64, 0));
        edit.hi = std.mem.toBytes(std.mem.nativeToLittle(i64, true_max));
        const poisoned = try rewritten(raw, .{ .footer = edit.f });
        defer testing.allocator.free(poisoned);
        const inputs = [_]Input{.{ .name = sp.name, .bytes = poisoned }};

        const aggs = [_][]const u8{
            "count(*) AS c",
            "sum(v) AS s",
            "count(*) AS c, sum(v) AS s",
        };
        for (aggs) |agg_str| for ([_]usize{ 1, 16 }) |j| {
            var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer run_arena.deinit();
            const ra = run_arena.allocator();
            const want = try @import("test_support.zig").runAgg(testing.allocator, ra, .{
                .inputs = &inputs,
                .group_by = sp.group_by,
                .aggregate = agg_str,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .dense = false,
            });
            defer freeResult(want);
            const got = try @import("test_support.zig").runAgg(testing.allocator, ra, .{
                .inputs = &inputs,
                .group_by = sp.group_by,
                .aggregate = agg_str,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .dense = true,
            });
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.dense_fold));
            try expectSameAnswer(want, got);
            const want_bytes = try formatGroupAnswerBytes(ra, want);
            const got_bytes = try formatGroupAnswerBytes(ra, got);
            try testing.expectEqualStrings(want_bytes, got_bytes);
            // Verify the late out-of-range group appears last with count/sum from the last row,
            // and earlier groups retained all 20 RGs of work (total rows = n).
            const rows = got.output.group_rows.?;
            try testing.expectEqual(@as(usize, 103), rows.len); // 101 in-range + NULL + late_bucket
            try testing.expectEqual(@as(i128, late_bucket), rows[rows.len - 1][0].i);
            if (std.mem.startsWith(u8, agg_str, "count(*)")) {
                var total_rows: i128 = 0;
                for (rows) |row| total_rows += row[1].i;
                try testing.expectEqual(@as(i128, n), total_rows);
            }
        };
    }
}

test "direct_hash_fold: hidden HAVING and ORDER BY aggregates match hash route in first-appearance order" {
    const sql_parser = @import("../expr/sql_parser.zig");
    const result_program = @import("../result_program.zig");
    const streaming = @import("../writer/streaming.zig");
    const encode = @import("../consumer/encode.zig");

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // 16 RGs x 256 rows = 4096 rows; 64 distinct keys (including NULL) with INT, DECIMAL(12,2), and DOUBLE columns.
    // Group k=3 has all-NULL v, d, dec to exercise NULL sums/avgs/mins/maxes under HAVING.
    const n: usize = 4096;
    const k_vals = try a.alloc(i64, n);
    const k_defs = try a.alloc(u32, n);
    const v_vals = try a.alloc(i64, n);
    const v_defs = try a.alloc(u32, n);
    const dec_vals = try a.alloc(i128, n);
    const dec_defs = try a.alloc(u32, n);
    const d_vals = try a.alloc(f64, n);
    const d_defs = try a.alloc(u32, n);
    for (0..n) |i| {
        const g: i64 = @intCast((i * 17) % 64);
        k_vals[i] = g;
        k_defs[i] = @intFromBool(g != 0);
        const all_null_g = (g == 3);
        v_vals[i] = @as(i64, @intCast((i * 31) % 200)) - 90;
        v_defs[i] = @intFromBool(!all_null_g and (i % 7 != 0));
        dec_vals[i] = @as(i128, @intCast((i * 23) % 5000)) - 2000;
        dec_defs[i] = @intFromBool(!all_null_g and (i % 9 != 0));
        d_vals[i] = @as(f64, @floatFromInt(@as(i64, @intCast((i * 13) % 400)) - 180)) * 0.25;
        d_defs[i] = @intFromBool(!all_null_g and (i % 11 != 0));
    }
    var sink: streaming.MemorySink = .{ .arena = a };
    const dec_spec: expr_ast.Dec = .{ .precision = 12, .scale = 2 };
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = k_vals, .def_levels = k_defs, .max_def = 1 } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = v_vals, .def_levels = v_defs, .max_def = 1 } } },
        .{ .name = "dec", .parquet_type = dec_spec.physical(), .nullable = true, .dec = dec_spec, .col = .{ .i128 = .{ .values = dec_vals, .def_levels = dec_defs, .max_def = 1 } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = d_vals, .def_levels = d_defs, .max_def = 1 } } },
    };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, @intCast(n), 256, .SNAPPY, .{}, .{});
    const inputs = [_]Input{.{ .name = "hidden.parquet", .bytes = sink.buffer.items }};

    const queries = [_][]const u8{
        // Several hidden aggregates (INT), no ORDER BY (checks first-appearance order).
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING sum(v) > 0 AND count(*) >= 50 AND min(v) > -95 AND max(v) < 120 AND avg(v) > -20",
        // Hidden mixed with shown aggregates, no ORDER BY.
        "SELECT k, count(*) AS c, min(v) AS mn FROM 'hidden.parquet' GROUP BY k HAVING sum(v) > 100 AND max(v) > 50",
        // DECIMAL hidden sum & avg, no ORDER BY.
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING sum(dec) > 100.00 AND avg(dec) > 1.00",
        // DOUBLE hidden sum & avg, including NULL sum group (k=3).
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING sum(d) IS NULL OR sum(d) > 10.0",
        "SELECT k, count(d) AS cd FROM 'hidden.parquet' GROUP BY k HAVING sum(d) IS NOT NULL AND avg(d) < 5.0",
        // HAVING keeping nothing and keeping everything.
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING sum(v) > 99999999",
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING count(*) >= 1",
        // ORDER BY a hidden aggregate with LIMIT (ties broken by first-appearance order).
        "SELECT k FROM 'hidden.parquet' GROUP BY k ORDER BY count(*) DESC LIMIT 10",
        "SELECT k FROM 'hidden.parquet' GROUP BY k HAVING sum(v) > 0 ORDER BY sum(dec) DESC LIMIT 8",
    };

    const meta = try @import("../parquet/metadata.zig").open(a, sink.buffer.items);

    for (queries) |sql| {
        const pq = try sql_parser.parseSqlPlan(a, sql);
        const syn = pq.syntax.?;
        const meaning = @import("../meaning.zig");
        const parsed_q = meaning.ParsedQuery.fromSyntax(syn, meaning.Rules.sql, pq.result_order, null);
        const str = meaning.SingleTableResolver.init(&meta);
        const bound_agg = try meaning.bindAggregate(a, &parsed_q, str.resolver(), .{});
        const cut_order = bound_agg.layout.?.cut_order;
        var j1_bytes: ?[]u8 = null;
        for ([_]usize{ 1, 16 }) |j| {
            var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer run_arena.deinit();
            const ra = run_arena.allocator();
            var want = try runMultiAggregate(testing.allocator, ra, .{
                .inputs = &inputs,
                .bound_aggregate = &bound_agg,
                .select_cols = pq.select_cols,
                .result_order = cut_order,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .off,
            });
            defer freeResult(want);
            const prog_w: result_program.ResultProgram = .{
                .order = pq.result_order,
                .visible = want.visible_cols,
                .select = pq.select_cols,
                .calls = want.state.agg_calls,
                .sources = want.state.agg_sources,
                .workers = j,
            };
            try prog_w.finish(testing.allocator, &want.output, &want.state.group_col_types);

            var got = try runMultiAggregate(testing.allocator, ra, .{
                .inputs = &inputs,
                .bound_aggregate = &bound_agg,
                .select_cols = pq.select_cols,
                .result_order = cut_order,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .force,
            });
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            const prog_g: result_program.ResultProgram = .{
                .order = pq.result_order,
                .visible = got.visible_cols,
                .select = pq.select_cols,
                .calls = got.state.agg_calls,
                .sources = got.state.agg_sources,
                .workers = j,
            };
            try prog_g.finish(testing.allocator, &got.output, &got.state.group_col_types);

            const want_bytes = try formatGroupAnswerBytes(ra, want);
            const got_bytes = try formatGroupAnswerBytes(ra, got);
            try testing.expectEqualStrings(want_bytes, got_bytes);
            try testing.expectEqual(want.output.group_cols.?.len, got.output.group_cols.?.len);
            if (j1_bytes) |prev| {
                try testing.expectEqualStrings(prev, got_bytes);
            } else {
                j1_bytes = try a.dupe(u8, got_bytes);
            }
        }
    }
}

test "direct_hash_fold: post-aggregate ORDER BY LIMIT and HAVING match hash route and preserve faults" {
    const sql_parser = @import("../expr/sql_parser.zig");
    const result_program = @import("../result_program.zig");
    const streaming = @import("../writer/streaming.zig");
    const encode = @import("../consumer/encode.zig");

    const a_top = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a_top);
    defer arena.deinit();
    const a = arena.allocator();

    // Multi-RG file with tie groups, NULLs, and one group (k=99) whose max(v) - min(v) overflows i64.
    const n: usize = 600;
    const ks = try a.alloc(i64, n);
    const vs = try a.alloc(i64, n);
    const ws = try a.alloc(i64, n);
    const v_def = try a.alloc(u32, n);
    for (0..n) |i| {
        const g: i64 = @intCast(i % 20);
        ks[i] = if (i == 10 or i == 11) 99 else if (i % 41 == 0) 0 else g;
        v_def[i] = if (g == 7) 0 else 1;
        ws[i] = @as(i64, @intCast((i % 13) * 10)) - 30;
        vs[i] = if (i == 10)
            std.math.maxInt(i64)
        else if (i == 11)
            -10
        else if (g == 7)
            0
        else
            ws[i];
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs, .def_levels = v_def, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT64, .nullable = true },
        .{ .name = "w", .col = .{ .i64 = .{ .values = ws } }, .parquet_type = .INT64, .nullable = false },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, @intCast(n), 120, .SNAPPY, .{}, .{});
    const meta = try @import("../parquet/metadata.zig").open(a, sink.buffer.items);
    const inputs = [_]Input{.{ .name = "post_order.parquet", .bytes = sink.buffer.items }};

    // 1. Parity queries (excluding the overflowing group k=99 via WHERE k <> 99).
    const queries = [_][]const u8{
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k ORDER BY d DESC, k LIMIT 6",
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k ORDER BY d DESC LIMIT 6",
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k ORDER BY d DESC NULLS FIRST, k LIMIT 6 OFFSET 2",
        "SELECT k, sum(w) * 1.0 / count(*) AS r FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k ORDER BY r DESC, k LIMIT 5",
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k HAVING max(v) - min(v) > 50",
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' WHERE k <> 99 GROUP BY k HAVING max(v) - min(v) > 50 ORDER BY d DESC, k LIMIT 4",
        // Group k=99 overflows max(v) - min(v), but HAVING count(*) > 5 drops k=99 before computing d.
        "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' GROUP BY k HAVING count(*) > 5 ORDER BY d DESC, k LIMIT 5",
    };

    for (queries) |sql_text| {
        const pq = try sql_parser.parseSqlPlan(a, sql_text);
        const syn = pq.syntax.?;
        const meaning = @import("../meaning.zig");
        const parsed_q = meaning.ParsedQuery.fromSyntax(syn, meaning.Rules.sql, pq.result_order, null);
        const str = meaning.SingleTableResolver.init(&meta);
        const bound_agg = try meaning.bindAggregate(a, &parsed_q, str.resolver(), .{});
        const cut_order = bound_agg.layout.?.cut_order;
        var j1_bytes: ?[]u8 = null;
        for ([_]usize{ 1, 16 }) |j| {
            var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer run_arena.deinit();
            const ra = run_arena.allocator();
            var want = try runMultiAggregate(testing.allocator, ra, .{
                .inputs = &inputs,
                .bound_aggregate = &bound_agg,
                .select_cols = pq.select_cols,
                .result_order = cut_order,
                .result_width = pq.select_cols.len + pq.result_order.hidden.len,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .off,
            });
            defer freeResult(want);
            const prog_w: result_program.ResultProgram = .{
                .order = pq.result_order,
                .visible = want.visible_cols,
                .select = pq.select_cols,
                .calls = want.state.agg_calls,
                .sources = want.state.agg_sources,
                .workers = j,
            };
            try prog_w.finish(testing.allocator, &want.output, &want.state.group_col_types);

            var got = try runMultiAggregate(testing.allocator, ra, .{
                .inputs = &inputs,
                .bound_aggregate = &bound_agg,
                .select_cols = pq.select_cols,
                .result_order = cut_order,
                .post_order = pq.result_order,
                .result_width = pq.select_cols.len + pq.result_order.hidden.len,
                .parallelism = j,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .force,
            });
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            const prog_g: result_program.ResultProgram = .{
                .order = pq.result_order,
                .visible = got.visible_cols,
                .select = pq.select_cols,
                .calls = got.state.agg_calls,
                .sources = got.state.agg_sources,
                .workers = j,
            };
            try prog_g.finish(testing.allocator, &got.output, &got.state.group_col_types);

            const want_bytes = try formatGroupAnswerBytes(ra, want);
            const got_bytes = try formatGroupAnswerBytes(ra, got);
            try testing.expectEqualStrings(want_bytes, got_bytes);
            if (j1_bytes) |prev| {
                try testing.expectEqualStrings(prev, got_bytes);
            } else {
                j1_bytes = try a.dupe(u8, got_bytes);
            }
        }
    }

    // 2. Overflow fault on a non-top-K group (k=99 has count=2, NOT in top 3 by count(*) DESC):
    // direct_hash_fold must decline and ResultProgram must raise IntegerOverflowSub, never silently drop k=99.
    {
        const fault_sql = "SELECT k, max(v) - min(v) AS d FROM 'post_order.parquet' GROUP BY k ORDER BY count(*) DESC, k LIMIT 3";
        const pq = try sql_parser.parseSqlPlan(a, fault_sql);
        const syn = pq.syntax.?;
        const meaning = @import("../meaning.zig");
        const parsed_q = meaning.ParsedQuery.fromSyntax(syn, meaning.Rules.sql, pq.result_order, null);
        const str = meaning.SingleTableResolver.init(&meta);
        const bound_agg = try meaning.bindAggregate(a, &parsed_q, str.resolver(), .{});
        const cut_order = bound_agg.layout.?.cut_order;
        var run_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer run_arena.deinit();
        const ra = run_arena.allocator();
        var got = try runMultiAggregate(testing.allocator, ra, .{
            .inputs = &inputs,
            .bound_aggregate = &bound_agg,
            .select_cols = pq.select_cols,
            .result_order = cut_order,
            .post_order = pq.result_order,
            .result_width = pq.select_cols.len + pq.result_order.hidden.len,
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .force,
        });
        defer freeResult(got);
        try testing.expect(!got.timings.core.paths.has(.direct_hash_fold));
        const prog: result_program.ResultProgram = .{
            .order = pq.result_order,
            .visible = got.visible_cols,
            .select = pq.select_cols,
            .calls = got.state.agg_calls,
            .sources = got.state.agg_sources,
            .workers = 4,
        };
        try testing.expectError(error.IntegerOverflowSub, prog.finish(testing.allocator, &got.output, &got.state.group_col_types));
    }
}

test "wasm dialect: HAVING+ORDER BY+LIMIT and post-aggregate expressions" {
    const sql_parser = @import("../expr/sql_parser.zig");
    const streaming = @import("../writer/streaming.zig");
    const encode = @import("../consumer/encode.zig");

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Matches `p.parquet`: ('a', 1), ('a', 2), ('b', 3), ('c', 4), (null, null).
    const k_vals = [_][]const u8{ "a", "a", "b", "c", "" };
    const k_def = [_]u32{ 1, 1, 1, 1, 0 };
    const v_vals = [_]i64{ 1, 2, 3, 4, 0 };
    const v_def = [_]u32{ 1, 1, 1, 1, 0 };
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .BYTE_ARRAY, .nullable = true, .logical_type = .STRING, .col = .{ .string = .{ .values = &k_vals, .def_levels = &k_def, .max_def = 1, .has_nulls = true } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &v_vals, .def_levels = &v_def, .max_def = 1, .has_nulls = true } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, k_vals.len, k_vals.len, .SNAPPY, .{}, .{});
    const meta = try @import("../parquet/metadata.zig").open(a, sink.buffer.items);
    const inputs = [_]Input{.{ .name = "input", .bytes = sink.buffer.items }};

    const runWasm = struct {
        fn exec(alloc: std.mem.Allocator, file_meta: *const schema.FileMetaData, ins: []const Input, sql_text: []const u8) !@import("result.zig").MultiAggResult {
            const meaning = @import("../meaning.zig");
            const memory = @import("../memory.zig");
            const result_program = @import("../result_program.zig");
            const GroupColType = @import("types.zig").GroupColType;
            const AggValue = @import("output_values.zig").AggValue;
            const pq = try sql_parser.parseSqlPlanWith(testing.allocator, sql_text, .{ .max_memory = 16 << 20 });
            defer pq.deinit(testing.allocator);
            const syn = pq.syntax orelse return error.AggregateSqlOnly;
            var ledger: memory.SharedBudget = .{ .limit = 16 << 20 };
            const parsed = meaning.ParsedQuery.fromSyntax(syn, meaning.Rules.wasm, pq.result_order, null);
            const str = meaning.SingleTableResolver.init(file_meta);
            const bound = try meaning.bindAggregate(alloc, &parsed, str.resolver(), .{ .ledger = &ledger });
            defer ledger.release(bound.program_charged);
            const layout = bound.layout.?;
            var res = try runMultiAggregate(testing.allocator, alloc, .{
                .inputs = ins,
                .metas = file_meta[0..1],
                .bound_aggregate = &bound,
                .select_cols = if (layout.select_cols.len > 0) layout.select_cols else null,
                .result_order = layout.cut_order,
                .post_order = if (layout.semantic_order.post) layout.semantic_order else null,
                .result_width = if (layout.post_plan) |*pp| pp.width else 0,
                .max_memory = 16 << 20,
                .ledger = &ledger,
                .parallelism = 1,
            });
            errdefer freeResult(res);
            if (layout.semantic_order.post and res.output.group_rows == null) {
                const out = &res.output;
                const aggs = out.aggs;
                const types = try testing.allocator.alloc(GroupColType, aggs.len);
                errdefer testing.allocator.free(types);
                for (types, res.state.agg_calls, res.state.agg_sources) |*ty, call, source| ty.* = .ofAgg(call, source);
                const names = try testing.allocator.alloc([]const u8, aggs.len);
                errdefer testing.allocator.free(names);
                const slab = try testing.allocator.alloc(AggValue, aggs.len);
                errdefer testing.allocator.free(slab);
                const rows = try testing.allocator.alloc([]const AggValue, 1);
                for (aggs, names, slab) |item, *name, *cell| {
                    name.* = item.alias;
                    cell.* = item.value;
                }
                rows[0] = slab;
                testing.allocator.free(aggs);
                out.aggs = &.{};
                out.group_cols = names;
                out.group_rows = rows;
                out.slab = slab;
                out.owned_types = types;
                res.state.group_col_types = types;
            }
            const program: result_program.ResultProgram = .{
                .order = layout.semantic_order,
                .visible = res.visible_cols,
                .select = layout.select_cols,
                .calls = res.state.agg_calls,
                .sources = res.state.agg_sources,
                .workers = 1,
                .budget = &ledger,
                .post_plan = if (layout.post_plan) |*pp| pp else null,
                .post_plan_err = layout.post_plan_err,
            };
            try program.finish(testing.allocator, &res.output, &res.state.group_col_types);
            return res;
        }
    }.exec;

    // 1. HAVING + ORDER BY + LIMIT returns {"k":"b","n":1} (previously empty).
    {
        const r = try runWasm(a, &meta, &inputs, "SELECT k,count(*) AS n FROM input GROUP BY k HAVING count(*)=1 ORDER BY n DESC LIMIT 1");
        defer freeResult(r);
        try testing.expectEqual(@as(usize, 2), r.output.group_cols.?.len);
        try testing.expectEqualStrings("k", r.output.group_cols.?[0]);
        try testing.expectEqualStrings("n", r.output.group_cols.?[1]);
        try testing.expectEqual(@as(usize, 1), r.output.group_rows.?.len);
        try testing.expectEqualStrings("b", r.output.group_rows.?[0][0].s);
        try testing.expectEqual(@as(i128, 1), r.output.group_rows.?[0][1].i);
    }

    // 2. Scalar post-aggregate expression returns {"x":11} (previously __zpq_order_0=10).
    {
        const r = try runWasm(a, &meta, &inputs, "SELECT sum(v)+1 AS x FROM input");
        defer freeResult(r);
        try testing.expectEqual(@as(usize, 1), r.output.group_cols.?.len);
        try testing.expectEqualStrings("x", r.output.group_cols.?[0]);
        try testing.expectEqual(@as(usize, 1), r.output.group_rows.?.len);
        try testing.expectEqual(@as(i128, 11), r.output.group_rows.?[0][0].i);
    }

    // 3. Grouped post-aggregate expression keeps both visible columns.
    {
        const r = try runWasm(a, &meta, &inputs, "SELECT k,sum(v)+1 AS x FROM input GROUP BY k");
        defer freeResult(r);
        try testing.expectEqual(@as(usize, 2), r.output.group_cols.?.len);
        try testing.expectEqualStrings("k", r.output.group_cols.?[0]);
        try testing.expectEqualStrings("x", r.output.group_cols.?[1]);
        try testing.expectEqualStrings("a,4\nb,4\nc,5\nNULL,NULL\n", try formatGroupAnswerBytes(a, r));
    }
}
