//! Acceptance tests for the four held cases (`offset-cases.md`), cross-loop parity across lookup (dense-rank and
//! open-addressing with/without Bloom), hash, and selective filtering, checked against an independent nested loop.

const std = @import("std");
const testing = std.testing;
const ast = @import("../expr/ast.zig");
const schema = @import("../schema.zig");
const eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const core_memory = @import("../memory.zig");
const hash_join = @import("hash_join.zig");
const lookup = @import("lookup.zig");
const bound_key = @import("bound_key.zig");
const key_probe = @import("key_probe.zig");

const Batch = eval.Batch;
const Selection = selection.SelectionVector;
const Pair = [2]u32;

const probe_id: bound_key.BindingId = @fromBackingInt(@as(u32, 10));
const build_id: bound_key.BindingId = @fromBackingInt(@as(u32, 20));
const max32: i32 = std.math.maxInt(i32);
const min32: i32 = std.math.minInt(i32);
const max64: i64 = std.math.maxInt(i64);
const min64: i64 = std.math.minInt(i64);

fn readInt(comptime T: type, col: eval.ColumnT(T), row: usize) ?i128 {
    if (col.def_levels) |dl| if (dl[row] < col.max_def) return null;
    return if (col.codesOnly()) col.dict[col.codes.?[row]] else col.values[row];
}

fn evalRefKey(binding: bound_key.Binding, v: i128) !i128 {
    const lo = binding.sql.?.minValue();
    const hi = binding.sql.?.maxValue();
    return switch (binding.op) {
        .column => v,
        .add => |k| blk: {
            if (k < lo or k > hi) return error.JoinKeyType;
            const res = v + @as(i128, k);
            if (res < lo or res > hi) return error.IntegerOverflowAdd;
            break :blk res;
        },
        .sub => |k| blk: {
            if (k < lo or k > hi) return error.JoinKeyType;
            const res = v - @as(i128, k);
            if (res < lo or res > hi) return error.IntegerOverflowSub;
            break :blk res;
        },
    };
}

const RefResult = struct {
    pairs: []Pair,
    unmatched: []u32,

    fn deinit(r: RefResult, gpa: std.mem.Allocator) void {
        gpa.free(r.pairs);
        gpa.free(r.unmatched);
    }
};

/// Independent plain nested-loop reference: evaluates each kept non-NULL key in `i128` checked against its SQL type
/// bounds, emits ordered `(probe_row, build_row)` pairs, and records kept unmatched probe rows (for LEFT semantics).
fn nestedLoopRef(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    plan: key_probe.Plan,
    build_batch: *const Batch,
    probe_batch: *const Batch,
    probe_sel: ?*const Selection,
) !RefResult {
    var pairs: std.ArrayList(Pair) = .empty;
    errdefer pairs.deinit(gpa);
    var unmatched: std.ArrayList(u32) = .empty;
    errdefer unmatched.deinit(gpa);

    const bcol = @field(build_batch.cols[plan.build.col_idx], @typeName(B));
    const pcol = @field(probe_batch.cols[plan.probe.col_idx], @typeName(P));

    // Pre-evaluate build keys once (checking every non-NULL build row just like `KeyProbe.init`).
    const bkeys = try gpa.alloc(?i128, build_batch.num_rows);
    defer gpa.free(bkeys);
    for (0..build_batch.num_rows) |b| {
        bkeys[b] = if (readInt(B, bcol, b)) |v| try evalRefKey(plan.build, v) else null;
    }

    for (0..probe_batch.num_rows) |p| {
        if (probe_sel) |s| if (!s.isActive(p)) continue;
        const pval = readInt(P, pcol, p);
        if (pval == null) {
            try unmatched.append(gpa, @intCast(p));
            continue;
        }
        const pk = try evalRefKey(plan.probe, pval.?);
        var matched = false;
        for (bkeys, 0..) |bk, b| {
            if (bk != null and bk.? == pk) {
                try pairs.append(gpa, .{ @intCast(p), @intCast(b) });
                matched = true;
            }
        }
        if (!matched) try unmatched.append(gpa, @intCast(p));
    }
    return .{
        .pairs = try pairs.toOwnedSlice(gpa),
        .unmatched = try unmatched.toOwnedSlice(gpa),
    };
}

const RunOut = struct {
    pairs: []Pair,
    unmatched: []u32,
    kept: u64,
    probed: u64,
    loop: key_probe.Loop,
    lookup_kind: ?key_probe.LookupKind,
    peak: usize,

    fn deinit(r: RunOut, gpa: std.mem.Allocator) void {
        gpa.free(r.pairs);
        gpa.free(r.unmatched);
    }
};

fn runOneLoop(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    plan: key_probe.Plan,
    build_batch: *const Batch,
    probe_batch: *const Batch,
    probe_sel: ?*const Selection,
    control: key_probe.TestControl,
    refill: usize,
    limit: usize,
) !RunOut {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    var pairs_list: std.ArrayList(Pair) = .empty;
    errdefer pairs_list.deinit(gpa);
    var unmatched_list: std.ArrayList(u32) = .empty;
    errdefer unmatched_list.deinit(gpa);
    var kept: u64 = 0;
    var probed: u64 = 0;
    var active_loop: key_probe.Loop = undefined;
    var lk: ?key_probe.LookupKind = null;
    {
        var op: key_probe.KeyProbe(P, B) = undefined;
        const bsrc: bound_key.Source = .{ .producer = build_id, .rows = .{ .batch = build_batch } };
        try op.initForTest(gpa, &ledger, plan, bsrc, 1, control);
        defer op.deinit();
        active_loop = op.activeLoop();
        lk = op.lookupKind();

        const psrc: bound_key.Source = .{
            .producer = probe_id,
            .rows = .{ .batch = probe_batch, .selected = probe_sel },
        };
        const prepared = try op.begin(psrc);
        const counted = try op.countMatches(&prepared);
        var cursor: hash_join.Cursor = .{};
        const pbuf = try gpa.alloc(u32, refill);
        defer gpa.free(pbuf);
        const bbuf = try gpa.alloc(u32, refill);
        defer gpa.free(bbuf);
        var done = false;
        while (!done) {
            var pairs: hash_join.Pairs = .{ .probe = pbuf, .build = bbuf };
            done = try op.drain(&prepared, &cursor, &pairs);
            for (pbuf[0..pairs.len], bbuf[0..pairs.len]) |pr, br| {
                try pairs_list.append(gpa, .{ pr, br });
            }
        }
        try testing.expectEqual(counted, pairs_list.items.len);

        // Derive unmatched kept probe rows from ordered pairs (as a LEFT JOIN consumer does).
        var pi: usize = 0;
        for (0..probe_batch.num_rows) |r| {
            if (probe_sel) |s| if (!s.isActive(r)) continue;
            var hit = false;
            while (pi < pairs_list.items.len and pairs_list.items[pi][0] == r) : (pi += 1) hit = true;
            if (!hit) try unmatched_list.append(gpa, @intCast(r));
        }
        kept = op.stats.kept;
        probed = op.stats.probed;
    }
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    const out_pairs = try pairs_list.toOwnedSlice(gpa);
    errdefer gpa.free(out_pairs);
    const out_unmatched = try unmatched_list.toOwnedSlice(gpa);
    return .{
        .pairs = out_pairs,
        .unmatched = out_unmatched,
        .kept = kept,
        .probed = probed,
        .loop = active_loop,
        .lookup_kind = lk,
        .peak = ledger.peak.load(.monotonic),
    };
}

/// Verifies every eligible loop (`auto`, `lookup/dense` when `allow_dense`, `lookup/hash` bloom off/on, `hash`,
/// each with `selective = false` and `selective = true`) against the independent nested-loop reference.
fn verifyAllLoops(
    comptime P: type,
    comptime B: type,
    plan_base: key_probe.Plan,
    build_batch: *const Batch,
    probe_batch: *const Batch,
    probe_sel: ?*const Selection,
    unique_build: bool,
    allow_dense: bool,
    refills: []const usize,
) !void {
    const gpa = testing.allocator;
    const ref = try nestedLoopRef(P, B, gpa, plan_base, build_batch, probe_batch, probe_sel);
    defer ref.deinit(gpa);

    const unique_controls = [_]key_probe.TestControl{
        .{ .loop = .auto },
        .{ .loop = .lookup, .lookup_hash = false },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .off },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .on },
        .{ .loop = .hash },
    };
    const dup_controls = [_]key_probe.TestControl{
        .{ .loop = .auto },
        .{ .loop = .hash },
    };

    if (!unique_build) {
        // Forced lookup on a duplicate build must refuse cleanly with DuplicateBuildKey and zero leak.
        try testing.expectError(
            error.DuplicateBuildKey,
            runOneLoop(P, B, gpa, plan_base, build_batch, probe_batch, probe_sel, .{ .loop = .lookup }, 8, 64 << 20),
        );
    }

    const controls: []const key_probe.TestControl = if (unique_build) &unique_controls else &dup_controls;
    for ([_]bool{ false, true }) |selective| {
        var plan = plan_base;
        plan.selective = selective;
        for (controls) |ctrl| {
            if (ctrl.loop == .lookup and !ctrl.lookup_hash and !allow_dense) continue;
            for (refills) |refill| {
                const got = try runOneLoop(
                    P,
                    B,
                    gpa,
                    plan,
                    build_batch,
                    probe_batch,
                    probe_sel,
                    ctrl,
                    refill,
                    64 << 20,
                );
                defer got.deinit(gpa);
                try testing.expectEqualSlices(Pair, ref.pairs, got.pairs);
                try testing.expectEqualSlices(u32, ref.unmatched, got.unmatched);
                const want_loop: key_probe.Loop = if (ctrl.loop == .hash or !unique_build) .hash else .lookup;
                try testing.expectEqual(want_loop, got.loop);
                if (ctrl.loop == .lookup and !ctrl.lookup_hash) {
                    try testing.expect(got.lookup_kind == .dense or got.lookup_kind == .empty);
                } else if (ctrl.loop == .lookup and ctrl.lookup_hash) {
                    try testing.expect(got.lookup_kind == .hash or got.lookup_kind == .empty);
                }
                if (!selective) {
                    try testing.expectEqual(got.kept, got.probed);
                } else {
                    try testing.expect(got.probed <= got.kept);
                }
            }
        }
    }
}

fn expectErrorAllLoops(
    comptime P: type,
    comptime B: type,
    want_err: anyerror,
    plan_base: key_probe.Plan,
    build_batch: *const Batch,
    probe_batch: *const Batch,
    probe_sel: ?*const Selection,
    unique_build: bool,
    allow_dense: bool,
) !void {
    const gpa = testing.allocator;
    const unique_controls = [_]key_probe.TestControl{
        .{ .loop = .auto },
        .{ .loop = .lookup, .lookup_hash = false },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .off },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .on },
        .{ .loop = .hash },
    };
    const dup_controls = [_]key_probe.TestControl{
        .{ .loop = .auto },
        .{ .loop = .hash },
    };
    const controls: []const key_probe.TestControl = if (unique_build) &unique_controls else &dup_controls;
    for ([_]bool{ false, true }) |selective| {
        var plan = plan_base;
        plan.selective = selective;
        for (controls) |ctrl| {
            if (ctrl.loop == .lookup and !ctrl.lookup_hash and !allow_dense) continue;
            try testing.expectError(
                want_err,
                runOneLoop(P, B, gpa, plan, build_batch, probe_batch, probe_sel, ctrl, 8, 64 << 20),
            );
        }
    }
}

test "key probe: held case 1 — selective keys, bloom filters and LEFT unmatched rows on a.k+1=b.k" {
    // offset-cases.md #1: a.k in 0..9, b.k in 0..99,999, ON a.k + 1 = b.k, WHERE a.k = 2 -> exact pair (2, 3).
    const gpa = testing.allocator;
    const a_vals = [_]i32{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    const b_vals = try gpa.alloc(i32, 100_000);
    defer gpa.free(b_vals);
    for (b_vals, 0..) |*v, i| v.* = @intCast(i);

    const a_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &a_vals } }}, .num_rows = a_vals.len };
    const b_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = b_vals } }}, .num_rows = b_vals.len };
    var sel_bits = [_]u64{0};
    var where_k2 = Selection.borrowed(&sel_bits, a_vals.len);
    where_k2.clearAll();
    where_k2.set(2, true);

    const plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32 },
        .selective = false,
    };

    // Exact held case with WHERE a.k = 2: (2, 3) on every loop (dense, open-addressing, bloom on/off, hash, selective).
    const ref = try nestedLoopRef(i32, i32, gpa, plan, &b_batch, &a_batch, &where_k2);
    defer ref.deinit(gpa);
    try testing.expectEqualSlices(Pair, &.{.{ 2, 3 }}, ref.pairs);
    try testing.expectEqualSlices(u32, &.{}, ref.unmatched);
    try verifyAllLoops(i32, i32, plan, &b_batch, &a_batch, &where_k2, true, true, &.{ 1, 8 });

    // LEFT JOIN semantics with unmatched rows: a.k in 0..10 against b.k in 0..9 (rows 9 and 10 stay unmatched).
    const a_more = [_]i32{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    const a_more_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &a_more } }}, .num_rows = a_more.len };
    const b_small: Batch = .{ .cols = &.{.{ .i32 = .{ .values = b_vals[0..10] } }}, .num_rows = 10 };
    const left_ref = try nestedLoopRef(i32, i32, gpa, plan, &b_small, &a_more_batch, null);
    defer left_ref.deinit(gpa);
    try testing.expectEqual(@as(usize, 9), left_ref.pairs.len);
    try testing.expectEqualSlices(u32, &.{ 9, 10 }, left_ref.unmatched);
    try verifyAllLoops(i32, i32, plan, &b_small, &a_more_batch, null, true, true, &.{ 1, 3, 16 });

    // Same case with dictionary-coded probe column and duplicate build keys (hash loop).
    const a_codes = [_]u32{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    const a_coded: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &a_codes, .dict = &a_more } }},
        .num_rows = a_codes.len,
    };
    try verifyAllLoops(i32, i32, plan, &b_small, &a_coded, null, true, true, &.{ 1, 4 });
    const b_dup_vals = [_]i32{ 0, 1, 2, 3, 4, 3, 5, 6, 7, 8, 9 };
    const b_dup: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &b_dup_vals } }}, .num_rows = b_dup_vals.len };
    var sel_more_bits = [_]u64{0};
    var where_more_k2 = Selection.borrowed(&sel_more_bits, a_more.len);
    where_more_k2.clearAll();
    where_more_k2.set(2, true);
    try verifyAllLoops(i32, i32, plan, &b_dup, &a_coded, &where_more_k2, false, false, &.{ 1, 4 });
}

test "key probe: held case 2 — overflow checked in SQL width before widening, reversed sides, TINYINT and UINT32" {
    const gpa = testing.allocator;
    // 2a: INT32 2147483647 + 1 vs BIGINT 2147483648 (plus wrapped trap min32): must overflow, never match either.
    const imax: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{max32} } }}, .num_rows = 1 };
    const imaxp: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ @as(i64, max32) + 1, min32 } } }}, .num_rows = 2 };
    const plan_i32_i64: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = false,
    };
    try expectErrorAllLoops(i32, i64, error.IntegerOverflowAdd, plan_i32_i64, &imaxp, &imax, null, true, false);

    // 2b: Reversed sides — build INT32 2147483647 + 1 vs probe BIGINT 2147483648: fails during init on every loop.
    const rev_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64 },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .selective = false,
    };
    try expectErrorAllLoops(i64, i32, error.IntegerOverflowAdd, rev_plan, &imax, &imaxp, null, true, true);

    // 2c: Unsigned operands (UINT32 0 - 1 vs BIGINT -1, plus u8/u16/u64/i128): declined by name (`JoinKeyType`).
    const zero_i32: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{0} } }}, .num_rows = 1 };
    const neg1_i64: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{-1} } }}, .num_rows = 1 };
    for ([_]ast.IntType{ .u8, .u16, .u32, .u64, .i128 }) |uns| {
        const uns_plan: key_probe.Plan = .{
            .probe = .{ .producer = probe_id, .col_idx = 0, .sql = uns, .op = .{ .sub = 1 } },
            .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
            .selective = false,
        };
        try expectErrorAllLoops(i32, i64, error.JoinKeyType, uns_plan, &neg1_i64, &zero_i32, null, true, true);
    }

    // 2d: TINYINT 127 + 1 must not match another 127 + 1; -128 - 1 overflows sub; valid 126 + 1 = 127 matches.
    const t127: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{127} } }}, .num_rows = 1 };
    const tiny_add_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i8, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i8, .op = .{ .add = 1 } },
        .selective = false,
    };
    try expectErrorAllLoops(i32, i32, error.IntegerOverflowAdd, tiny_add_plan, &t127, &t127, null, true, true);

    const tmin: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{-128} } }}, .num_rows = 1 };
    const tzero: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{0} } }}, .num_rows = 1 };
    const tiny_sub_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i8, .op = .{ .sub = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i8 },
        .selective = false,
    };
    try expectErrorAllLoops(i32, i32, error.IntegerOverflowSub, tiny_sub_plan, &tzero, &tmin, null, true, true);

    // Out-of-range constant for TINYINT is declined by name (`JoinKeyType`).
    var bad_const = tiny_sub_plan;
    bad_const.probe.op = .{ .add = 200 };
    try expectErrorAllLoops(i32, i32, error.JoinKeyType, bad_const, &tzero, &tzero, null, true, true);

    // Valid TINYINT addition: 126 + 1 = 127 matches 127 on every loop; NULL filler 127 stays unmatched.
    const t_probe: Batch = .{ .cols = &.{.{ .i32 = .{
        .values = &.{ 126, 127 },
        .def_levels = &.{ 1, 0 },
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = 2 };
    const t_build: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{ 127, 128 } } }}, .num_rows = 2 };
    const tiny_ok_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i8, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32 },
        .selective = false,
    };
    const ok_ref = try nestedLoopRef(i32, i32, gpa, tiny_ok_plan, &t_build, &t_probe, null);
    defer ok_ref.deinit(gpa);
    try testing.expectEqualSlices(Pair, &.{.{ 0, 0 }}, ok_ref.pairs);
    try testing.expectEqualSlices(u32, &.{1}, ok_ref.unmatched);
    try verifyAllLoops(i32, i32, tiny_ok_plan, &t_build, &t_probe, null, true, true, &.{ 1, 4 });
}

test "key probe: held case 3 — INT64_MAX overflow, wide constants, and expression width" {
    const gpa = testing.allocator;
    // 3a: INT64_MAX + 1 must overflow, never wrap to INT64_MIN or fold to INT64_MAX.
    const lmax: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ max64, min64 } } }}, .num_rows = 2 };
    const p_lmax: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{max64} } }}, .num_rows = 1 };
    const lmax_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = false,
    };
    try expectErrorAllLoops(i64, i64, error.IntegerOverflowAdd, lmax_plan, &lmax, &p_lmax, null, true, false);

    // 3b: a.k + (50000*50000) in INT32 -> constant 2,500,000,000 is outside i32 -> declined with `JoinKeyType`.
    const zero_i32: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{0} } }}, .num_rows = 1 };
    const big_i64: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{2_500_000_000} } }}, .num_rows = 1 };
    const wide_const_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 2_500_000_000 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = false,
    };
    try expectErrorAllLoops(i32, i64, error.JoinKeyType, wide_const_plan, &big_i64, &zero_i32, null, true, true);

    // 3c: Both INT32_MAX widened to BIGINT (sql = .i64, op = +1) match (0, 0) on every loop; in i32 they overflow.
    const imax_wide: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{max32} } }}, .num_rows = 1 };
    const widened_plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } },
        .selective = false,
    };
    const wref = try nestedLoopRef(i64, i64, gpa, widened_plan, &imax_wide, &imax_wide, null);
    defer wref.deinit(gpa);
    try testing.expectEqualSlices(Pair, &.{.{ 0, 0 }}, wref.pairs);
    try verifyAllLoops(i64, i64, widened_plan, &imax_wide, &imax_wide, null, true, true, &.{ 1, 4 });
}

test "bound key: held case 4 — DATE columns are declined for arithmetic and stay plain equality in lookup" {
    const date_elem: schema.SchemaElement = .{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "k",
        .num_children = null,
        .logical_type = .{ .DATE = .{} },
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    // The rebuild binder declines DATE columns by name because `ast.IntType.ofElement` returns null.
    try testing.expectEqual(@as(?ast.IntType, null), ast.IntType.ofElement(date_elem));
    // `lookup.KeyDomain` treats DATE as its own plain-equality domain, never mixing with signed integer keys.
    try testing.expectEqual(@as(?lookup.KeyDomain, .date), lookup.KeyDomain.of(date_elem));
    const date_domain: lookup.KeyDomain = .date;
    try testing.expectEqual(@as(?lookup.KeyRead, null), date_domain.reads(.signed));
    try testing.expectEqual(@as(?lookup.KeyRead, .same), date_domain.reads(.date));
}

test "key probe: auto learns N:1 uniqueness during build and chooses dense/hash/empty" {
    const gpa = testing.allocator;
    // 1. Dense unique build with build-side arithmetic `b.k + 5` and probe-side `a.k - 2`.
    const dense_build_vals = [_]i32{ 14, 0, 10, 12, 0, 18 };
    const dense_build_defs = [_]u32{ 1, 0, 1, 1, 0, 1 }; // two NULLs do not make a duplicate
    const dense_build: Batch = .{ .cols = &.{.{ .i32 = .{
        .values = &dense_build_vals,
        .def_levels = &dense_build_defs,
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = dense_build_vals.len };
    const plan_both: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .sub = 2 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 5 } },
        .selective = false,
    };
    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var op: key_probe.KeyProbe(i32, i32) = undefined;
        try op.init(gpa, &ledger, plan_both, .{ .producer = build_id, .rows = .{ .batch = &dense_build } }, 1);
        defer op.deinit();
        try testing.expectEqual(key_probe.Loop.lookup, op.activeLoop());
        try testing.expectEqual(@as(?key_probe.LookupKind, .dense), op.lookupKind());
    }
    const probe_vals = [_]i32{ 17, 21, 99, 25, 0, 19 };
    const probe_defs = [_]u32{ 1, 1, 1, 1, 0, 1 };
    const probe_batch: Batch = .{ .cols = &.{.{ .i32 = .{
        .values = &probe_vals,
        .def_levels = &probe_defs,
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = probe_vals.len };
    try verifyAllLoops(i32, i32, plan_both, &dense_build, &probe_batch, null, true, true, &.{ 1, 2, 8 });

    // 2. Sparse unique build with extreme i64 boundaries (`min64`, `max64`, `0`, `-1`, `1`): auto picks lookup/hash.
    const extreme_vals = [_]i64{ max64, min64, 0, -1, 1 };
    const extreme_build: Batch = .{
        .cols = &.{.{ .i64 = .{ .values = &extreme_vals } }},
        .num_rows = extreme_vals.len,
    };
    const extreme_probe: Batch = .{
        .cols = &.{.{ .i64 = .{ .values = &.{ min64, 42, max64, -1, 0, 1, min64 + 1 } } }},
        .num_rows = 7,
    };
    const plan_i64: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64 },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = false,
    };
    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var op: key_probe.KeyProbe(i64, i64) = undefined;
        try op.init(gpa, &ledger, plan_i64, .{ .producer = build_id, .rows = .{ .batch = &extreme_build } }, 1);
        defer op.deinit();
        try testing.expectEqual(key_probe.Loop.lookup, op.activeLoop());
        try testing.expectEqual(@as(?key_probe.LookupKind, .hash), op.lookupKind());
    }
    try verifyAllLoops(i64, i64, plan_i64, &extreme_build, &extreme_probe, null, true, false, &.{ 1, 3, 8 });

    // 3. Single-element dense boundaries (`min64` alone and `max64` alone).
    for ([_]i64{ min64, max64 }) |edge| {
        const one_build: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{edge} } }}, .num_rows = 1 };
        try verifyAllLoops(i64, i64, plan_i64, &one_build, &extreme_probe, null, true, true, &.{ 1, 4 });
    }

    // 4. Empty and all-NULL builds: auto picks lookup (.empty), keyRange is null, all kept probe rows stay unmatched.
    const empty_build: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{} } }}, .num_rows = 0 };
    const null_build: Batch = .{ .cols = &.{.{ .i32 = .{
        .values = &.{ 1, 2 },
        .def_levels = &.{ 0, 0 },
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = 2 };
    for ([_]*const Batch{ &empty_build, &null_build }) |eb| {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var op: key_probe.KeyProbe(i32, i32) = undefined;
        try op.init(gpa, &ledger, plan_both, .{ .producer = build_id, .rows = .{ .batch = eb } }, 1);
        defer op.deinit();
        try testing.expectEqual(key_probe.Loop.lookup, op.activeLoop());
        try testing.expectEqual(@as(?key_probe.LookupKind, .empty), op.lookupKind());
        try verifyAllLoops(i32, i32, plan_both, eb, &probe_batch, null, true, true, &.{ 1, 4 });
    }

    // 5. Late duplicate (very last build row repeats first): auto switches to hash on both dense and sparse ranges.
    const late_dense: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{ 10, 11, 12, 13, 10 } } }}, .num_rows = 5 };
    const late_sparse: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ min64, 0, max64, min64 } } }}, .num_rows = 4 };
    try verifyAllLoops(i32, i32, plan_both, &late_dense, &probe_batch, null, false, false, &.{ 1, 4 });
    try verifyAllLoops(i64, i64, plan_i64, &late_sparse, &extreme_probe, null, false, false, &.{ 1, 4 });

    // 6. Dictionary-coded build: unique -> lookup, duplicate (both valid > dict.len and valid <= dict.len) -> hash.
    const b_dict = [_]i32{ 10, 12, 14, 18 };
    const b_uniq_codes = [_]u32{ 0, 1, 2, 3 };
    const b_uniq_coded: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &b_uniq_codes, .dict = &b_dict } }},
        .num_rows = 4,
    };
    try verifyAllLoops(i32, i32, plan_both, &b_uniq_coded, &probe_batch, null, true, true, &.{ 1, 4 });

    const b_dup_pigeon_codes = [_]u32{ 0, 1, 2, 3, 1 }; // 5 valid > 4 dict entries
    const b_dup_pigeon: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &b_dup_pigeon_codes, .dict = &b_dict } }},
        .num_rows = 5,
    };
    try verifyAllLoops(i32, i32, plan_both, &b_dup_pigeon, &probe_batch, null, false, false, &.{ 1, 4 });

    const b_dup_same_codes = [_]u32{ 0, 2, 0 }; // 3 valid <= 4 dict entries, still duplicate
    const b_dup_same: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &b_dup_same_codes, .dict = &b_dict } }},
        .num_rows = 3,
    };
    try verifyAllLoops(i32, i32, plan_both, &b_dup_same, &probe_batch, null, false, false, &.{ 1, 4 });
}

test "key probe: multi-word sparse selections and mixed widths match nested loop across every refill size" {
    const gpa = testing.allocator;
    // 200 probe rows crossing 4 u64 selection words (boundaries at 63/64, 127/128, 191/192), with NULLs and misses.
    var p_vals: [200]i64 = undefined;
    var p_defs: [200]u32 = undefined;
    for (&p_vals, &p_defs, 0..) |*v, *d, i| {
        d.* = if (i % 11 == 0) 0 else 1;
        v.* = if (i % 5 == 0) @as(i64, max32) + 100 else @as(i64, @intCast(i % 45)) - 1;
    }
    var b_vals: [40]i32 = undefined;
    for (&b_vals, 0..) |*v, i| v.* = @intCast(i);

    var sel_words = [_]u64{ 0, 0, 0, 0 };
    var sel = Selection.borrowed(&sel_words, p_vals.len);
    sel.clearAll();
    // Set bits on exact word edges (0, 63, 64, 127, 128, 191, 192, 199) and every 3rd row.
    for (0..p_vals.len) |i| {
        if (i % 3 == 0 or i == 63 or i == 64 or i == 127 or i == 128 or i == 191 or i == 192 or i == 199) {
            sel.set(i, true);
        }
    }

    const p_batch: Batch = .{ .cols = &.{.{ .i64 = .{
        .values = &p_vals,
        .def_levels = &p_defs,
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = p_vals.len };
    const b_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &b_vals } }}, .num_rows = b_vals.len };
    const plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32 },
        .selective = false,
    };
    const ref = try nestedLoopRef(i64, i32, gpa, plan, &b_batch, &p_batch, &sel);
    defer ref.deinit(gpa);
    try testing.expect(ref.pairs.len > 20 and ref.unmatched.len > 10);
    try verifyAllLoops(i64, i32, plan, &b_batch, &p_batch, &sel, true, true, &.{ 1, 2, 7, 17, 64 });
}

test "key probe: lookup loop FailingAllocator and tight ledger sweeps never leak or alter pairs" {
    const gpa = testing.allocator;
    // Unique build (250 keys): dense and open-addressing (with bloom), coded and plain probe batches.
    var build_vals: [250]i64 = undefined;
    for (&build_vals, 0..) |*v, i| v.* = @intCast(i * 3);
    const build_batch: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &build_vals } }}, .num_rows = build_vals.len };
    const p_dict = [_]i32{ -1, 5, 11, 2, 999, 14 };
    const p_codes = [_]u32{ 0, 1, 4, 2, 3, 5, 0, 4 };
    const p_coded: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &p_codes, .dict = &p_dict } }},
        .num_rows = p_codes.len,
    };
    const plan_on: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = true,
    };
    const ref = try nestedLoopRef(i32, i64, gpa, plan_on, &build_batch, &p_coded, null);
    defer ref.deinit(gpa);
    try testing.expect(ref.pairs.len == 6);

    // 1. Exhaustive FailingAllocator over lookup-dense and lookup-hash+bloom.
    for ([_]key_probe.TestControl{
        .{ .loop = .lookup, .lookup_hash = false },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .on },
    }) |ctrl| {
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var failing = std.testing.FailingAllocator.init(gpa, .{ .fail_index = fail_index });
            const got = runOneLoop(
                i32,
                i64,
                failing.allocator(),
                plan_on,
                &build_batch,
                &p_coded,
                null,
                ctrl,
                2,
                64 << 20,
            ) catch |err| {
                try testing.expect(err == error.OutOfMemory or err == error.ExceededMemoryBudget or
                    err == error.JoinBuildExceedsBudget);
                try testing.expect(failing.has_induced_failure);
                continue;
            };
            defer got.deinit(failing.allocator());
            try testing.expectEqualSlices(Pair, ref.pairs, got.pairs);
            if (!failing.has_induced_failure) break;
        }
        try testing.expect(fail_index > 3);
    }

    // 2. Tight ledger sweep on lookup-hash + bloom + selective + coded `by_code`: optional state yields cleanly.
    var plan_off = plan_on;
    plan_off.selective = false;
    const ctrl_off: key_probe.TestControl = .{ .loop = .lookup, .lookup_hash = true, .bloom = .off };
    const ctrl_on: key_probe.TestControl = .{ .loop = .lookup, .lookup_hash = true, .bloom = .on };
    // Use a 1024-row coded probe so optional filter+bloom+mask exceed the build-time scratch peak.
    var big_codes: [1024]u32 = undefined;
    for (&big_codes, 0..) |*cd, i| cd.* = @intCast(i % p_dict.len);
    const p_big: Batch = .{
        .cols = &.{.{ .i32 = .{ .values = &.{}, .codes = &big_codes, .dict = &p_dict } }},
        .num_rows = big_codes.len,
    };
    const big_ref = try nestedLoopRef(i32, i64, gpa, plan_on, &build_batch, &p_big, null);
    defer big_ref.deinit(gpa);
    const base = try runOneLoop(i32, i64, gpa, plan_off, &build_batch, &p_big, null, ctrl_off, 64, 64 << 20);
    defer base.deinit(gpa);
    const roomy = try runOneLoop(i32, i64, gpa, plan_on, &build_batch, &p_big, null, ctrl_on, 64, 64 << 20);
    defer roomy.deinit(gpa);
    try testing.expectEqualSlices(Pair, big_ref.pairs, base.pairs);
    try testing.expectEqualSlices(Pair, big_ref.pairs, roomy.pairs);
    try testing.expect(roomy.peak > base.peak);

    var limit = base.peak;
    while (limit <= roomy.peak + 64) : (limit += 32) {
        const got = try runOneLoop(i32, i64, gpa, plan_on, &build_batch, &p_big, null, ctrl_on, 64, limit);
        defer got.deinit(gpa);
        try testing.expectEqualSlices(Pair, big_ref.pairs, got.pairs);
        try testing.expect(got.peak <= limit);
    }

    // A ledger too small for the lookup index itself refuses cleanly with JoinBuildExceedsBudget.
    try testing.expectError(
        error.JoinBuildExceedsBudget,
        runOneLoop(i32, i64, gpa, plan_on, &build_batch, &p_coded, null, ctrl_on, 4, 64),
    );
}

fn checkSingleLoopAdd1(control: key_probe.TestControl, selective: bool) !void {
    const gpa = testing.allocator;
    const b_vals = [_]i64{ 10, 20, 30, 40, 50 };
    const p_vals = [_]i32{ 9, 10, 19, 29, 39, 99 };
    const b_batch: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &b_vals } }}, .num_rows = b_vals.len };
    const p_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &p_vals } }}, .num_rows = p_vals.len };
    const plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i64 },
        .selective = selective,
    };
    const ref = try nestedLoopRef(i32, i64, gpa, plan, &b_batch, &p_batch, null);
    defer ref.deinit(gpa);
    const got = try runOneLoop(i32, i64, gpa, plan, &b_batch, &p_batch, null, control, 2, 64 << 20);
    defer got.deinit(gpa);
    try testing.expectEqualSlices(Pair, &.{ .{ 0, 0 }, .{ 2, 1 }, .{ 3, 2 }, .{ 4, 3 } }, ref.pairs);
    try testing.expectEqualSlices(Pair, ref.pairs, got.pairs);
    try testing.expectEqualSlices(u32, ref.unmatched, got.unmatched);
}

/// The multi-word case on one loop with the filter on: 200 nullable probe rows under a WHERE selection that crosses
/// four selection words, key + 1 against 40 unique build keys. Draining 1 and 7 pairs at a time resumes the batch many
/// times; after every refill the filter and the probe must still be reading the same selected, nullable keys, or the
/// pairs leave the nested loop's. `probed < kept` shows the filter was on and dropped rows.
fn checkRefillSelective(control: key_probe.TestControl) !void {
    const gpa = testing.allocator;
    var p_vals: [200]i64 = undefined;
    var p_defs: [200]u32 = undefined;
    for (&p_vals, &p_defs, 0..) |*v, *d, i| {
        d.* = if (i % 11 == 0) 0 else 1;
        v.* = if (i % 5 == 0) @as(i64, max32) + 100 else @as(i64, @intCast(i % 45)) - 1;
    }
    var b_vals: [40]i32 = undefined;
    for (&b_vals, 0..) |*v, i| v.* = @intCast(i);
    var sel_words = [_]u64{ 0, 0, 0, 0 };
    var sel = Selection.borrowed(&sel_words, p_vals.len);
    sel.clearAll();
    for (0..p_vals.len) |i| sel.set(i, i % 3 == 0 or i % 64 == 63 or i % 64 == 0 or i == 199);
    const p_batch: Batch = .{ .cols = &.{.{ .i64 = .{
        .values = &p_vals,
        .def_levels = &p_defs,
        .max_def = 1,
        .has_nulls = true,
    } }}, .num_rows = p_vals.len };
    const b_batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &b_vals } }}, .num_rows = b_vals.len };
    const plan: key_probe.Plan = .{
        .probe = .{ .producer = probe_id, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } },
        .build = .{ .producer = build_id, .col_idx = 0, .sql = .i32 },
        .selective = true,
    };
    const ref = try nestedLoopRef(i64, i32, gpa, plan, &b_batch, &p_batch, &sel);
    defer ref.deinit(gpa);
    try testing.expect(ref.pairs.len > 20 and ref.unmatched.len > 10);
    for ([_]usize{ 1, 7 }) |refill| {
        const got = try runOneLoop(i64, i32, gpa, plan, &b_batch, &p_batch, &sel, control, refill, 64 << 20);
        defer got.deinit(gpa);
        try testing.expectEqualSlices(Pair, ref.pairs, got.pairs);
        try testing.expectEqualSlices(u32, ref.unmatched, got.unmatched);
        try testing.expectEqual(@as(u64, sel.count()), got.kept);
        try testing.expect(got.probed < got.kept);
        try testing.expectEqual(@as(key_probe.Loop, if (control.loop == .hash) .hash else .lookup), got.loop);
    }
}

test "key probe: per-loop refill — lookup dense, filter on" {
    try checkRefillSelective(.{ .loop = .lookup, .lookup_hash = false });
}

test "key probe: per-loop refill — lookup hash, filter on" {
    try checkRefillSelective(.{ .loop = .lookup, .lookup_hash = true, .bloom = .off });
}

test "key probe: per-loop refill — lookup hash+bloom, filter on" {
    try checkRefillSelective(.{ .loop = .lookup, .lookup_hash = true, .bloom = .on });
}

test "key probe: per-loop refill — hash, filter on" {
    try checkRefillSelective(.{ .loop = .hash });
}

test "key probe: per-loop add1 — lookup dense, selective off" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = false }, false);
}

test "key probe: per-loop add1 — lookup dense, selective on" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = false }, true);
}

test "key probe: per-loop add1 — lookup hash, selective off" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = true, .bloom = .off }, false);
}

test "key probe: per-loop add1 — lookup hash, selective on" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = true, .bloom = .off }, true);
}

test "key probe: per-loop add1 — lookup hash+bloom, selective off" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = true, .bloom = .on }, false);
}

test "key probe: per-loop add1 — lookup hash+bloom, selective on" {
    try checkSingleLoopAdd1(.{ .loop = .lookup, .lookup_hash = true, .bloom = .on }, true);
}

test "key probe: per-loop add1 — hash, selective off" {
    try checkSingleLoopAdd1(.{ .loop = .hash }, false);
}

test "key probe: per-loop add1 — hash, selective on" {
    try checkSingleLoopAdd1(.{ .loop = .hash }, true);
}
