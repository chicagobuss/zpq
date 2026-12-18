//! A raw-key probe returns only (5, 4) on this input. Evaluating the signed
//! addition first yields five different pairs, including repeated keys across refills.
const std = @import("std");
const t = std.testing;
const hash = @import("hash_join.zig");
const Batch = @import("../filter/eval.zig").Batch;
const Selection = @import("../filter/selection.zig").SelectionVector;
const bound = @import("bound_key.zig");
const Budget = @import("../memory.zig").SharedBudget;
const kp = @import("key_probe.zig");
const Probe = kp.KeyProbe(i32, i64);
const probe: bound.BindingId = @fromBackingInt(1);
const dim: bound.BindingId = @fromBackingInt(2);

fn start(op: *Probe, budget: *Budget, selective: bool, build: *const Batch) !void {
    const plan: kp.Plan = .{
        .probe = .{ .producer = probe, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = dim, .col_idx = 0, .sql = .i64 },
        .selective = selective,
    };
    try op.init(t.allocator, budget, plan, .{ .producer = dim, .rows = .{ .batch = build } }, 1);
}

fn startControlled(op: *Probe, budget: *Budget, selective: bool, build: *const Batch, control: kp.TestControl) !void {
    const plan: kp.Plan = .{
        .probe = .{ .producer = probe, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } },
        .build = .{ .producer = dim, .col_idx = 0, .sql = .i64 },
        .selective = selective,
    };
    try op.initForTest(t.allocator, budget, plan, .{ .producer = dim, .rows = .{ .batch = build } }, 1, control);
}

fn colIntAt(comptime T: type, c: @import("../filter/eval.zig").ColumnT(T), r: usize) ?i128 {
    if (c.def_levels) |dl| if (dl[r] < c.max_def) return null;
    return if (c.codesOnly()) c.dict[c.codes.?[r]] else c.values[r];
}

/// Independent plain nested-loop reference for `probe.k + 1 = build.k` (INT32 probe, INT64 build).
fn nestedLoopAdd1(
    probe_col: Batch.Column,
    probe_rows: usize,
    sel: ?*const Selection,
    build_col: Batch.Column,
    build_rows: usize,
    out: [][2]u32,
) usize {
    var n: usize = 0;
    for (0..probe_rows) |p| {
        if (sel) |s| if (!s.isActive(p)) continue;
        const pv = colIntAt(i32, probe_col.i32, p) orelse continue;
        const eval_k = pv + 1;
        std.debug.assert(eval_k >= std.math.minInt(i32) and eval_k <= std.math.maxInt(i32));
        for (0..build_rows) |b| {
            const bv = colIntAt(i64, build_col.i64, b) orelse continue;
            if (eval_k == bv) {
                out[n] = .{ @intCast(p), @intCast(b) };
                n += 1;
            }
        }
    }
    return n;
}

fn checkPairs(op: *Probe, src: bound.Source, expected: []const [2]u32) !void {
    const batch = try op.begin(src);
    try t.expectEqual(expected.len, try op.countMatches(&batch));
    var cursor: hash.Cursor = .{};
    var p: [1]u32 = undefined;
    var b: [1]u32 = undefined;
    var seen: usize = 0;
    while (true) {
        var pairs: hash.Pairs = .{ .probe = &p, .build = &b };
        const done = try op.drain(&batch, &cursor, &pairs);
        if (pairs.len == 1) {
            try t.expect(seen < expected.len);
            try t.expectEqual(expected[seen], [2]u32{ p[0], b[0] });
            seen += 1;
        } else try t.expect(done);
        if (done) break;
    }
    try t.expectEqual(expected.len, seen);
}

test "bound key: SQL width before hash widening, ordered duplicate pairs across refills" {
    var budget: Budget = .{ .limit = 1024 * 1024 };
    // A missing selection would let the excluded row's wrapped sum match the last build key.
    const build = Batch.Column{ .i64 = .{
        .values = &.{ 0, 3, 0, 0, 1, std.math.minInt(i32) },
        .def_levels = &.{ 1, 1, 1, 0, 1, 1 },
        .max_def = 1,
        .has_nulls = true,
    } };
    const want = [_][2]u32{ .{ 0, 0 }, .{ 0, 2 }, .{ 3, 1 }, .{ 4, 0 }, .{ 4, 2 } };
    const defs = [_]u32{ 1, 0, 1, 1, 1, 1 };
    const max = std.math.maxInt(i32);
    const dict = [_]i32{ -1, max, 2, 1, 0, 6, 99 };
    const codes = [_]u32{ 0, 1, 1, 2, 0, 3 };
    for ([_]bool{ false, true }) |selective| {
        // Forced lookup refuses the duplicate build cleanly without leaking.
        {
            var dup_op: Probe = undefined;
            const dup_batch: Batch = .{ .cols = &.{build}, .num_rows = 6 };
            try t.expectError(
                error.DuplicateBuildKey,
                startControlled(&dup_op, &budget, selective, &dup_batch, .{ .loop = .lookup }),
            );
            try t.expectEqual(0, budget.used.load(.monotonic));
        }
        for ([_]kp.TestControl{ .{}, .{ .loop = .hash } }) |ctrl| {
            var op: Probe = undefined;
            try startControlled(&op, &budget, selective, &.{ .cols = &.{build}, .num_rows = 6 }, ctrl);
            defer op.deinit();
            try t.expectEqual(kp.Loop.hash, op.activeLoop());
            for ([_]Batch.Column{
                .{ .i32 = .{ .values = &.{ -1, max, max, 2, -1, 1 } } },
                .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = dict[0..4] } },
                .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &dict } },
            }) |layout| {
                var col = layout;
                col.i32.def_levels = &defs;
                col.i32.max_def = 1;
                col.i32.has_nulls = true;
                var bits: [1]u64 = undefined;
                var sel = Selection.borrowed(&bits, 6);
                sel.clearRange(2, 3);
                var ref_buf: [16][2]u32 = undefined;
                const ref_n = nestedLoopAdd1(col, 6, &sel, build, 6, &ref_buf);
                try t.expectEqualSlices([2]u32, &want, ref_buf[0..ref_n]);
                const batch: Batch = .{ .cols = &.{col}, .num_rows = 6 };
                try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &batch, .selected = &sel } }, &want);
                const restricted = batch.restrictedTo(&sel);
                try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &restricted } }, &want);
                // Neither the selective filter nor a wider hash key may hide a kept INT32 overflow.
                const full: bound.Source = .{ .producer = probe, .rows = .{ .batch = &batch } };
                try t.expectError(error.IntegerOverflowAdd, op.begin(full));
            }
        }
    }
    try t.expectEqual(0, budget.used.load(.monotonic));
}

test "key probe: unique build gives identical ordered pairs on lookup (dense, hash, bloom) and hash loops" {
    var budget: Budget = .{ .limit = 1024 * 1024 };
    // Dense unique build and sparse unique build (with INT32_MIN as a wrapped overflow trap).
    const builds = [_]struct { col: Batch.Column, dense: bool }{
        .{ .dense = true, .col = .{ .i64 = .{
            .values = &.{ 0, 3, 99, 0, 1, -5 },
            .def_levels = &.{ 1, 1, 1, 0, 1, 1 },
            .max_def = 1,
            .has_nulls = true,
        } } },
        .{ .dense = false, .col = .{ .i64 = .{
            .values = &.{ 0, 3, 99, 0, 1, std.math.minInt(i32) },
            .def_levels = &.{ 1, 1, 1, 0, 1, 1 },
            .max_def = 1,
            .has_nulls = true,
        } } },
    };
    const defs = [_]u32{ 1, 0, 1, 1, 1, 1 };
    const max = std.math.maxInt(i32);
    const dict = [_]i32{ -1, max, 2, 1, 0, 6, 99 };
    const codes = [_]u32{ 0, 1, 1, 2, 0, 3 };
    const controls = [_]kp.TestControl{
        .{ .loop = .auto },
        .{ .loop = .lookup, .lookup_hash = false },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .off },
        .{ .loop = .lookup, .lookup_hash = true, .bloom = .on },
        .{ .loop = .hash },
    };
    for (builds) |bcase| for ([_]bool{ false, true }) |selective| {
        for (controls) |ctrl| {
            if (ctrl.loop == .lookup and !ctrl.lookup_hash and !bcase.dense) continue;
            var op: Probe = undefined;
            try startControlled(&op, &budget, selective, &.{ .cols = &.{bcase.col}, .num_rows = 6 }, ctrl);
            defer op.deinit();
            try t.expectEqual(if (ctrl.loop == .hash) kp.Loop.hash else kp.Loop.lookup, op.activeLoop());
            for ([_]Batch.Column{
                .{ .i32 = .{ .values = &.{ -1, max, max, 2, -1, 1 } } },
                .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = dict[0..4] } },
                .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &dict } },
            }) |layout| {
                var col = layout;
                col.i32.def_levels = &defs;
                col.i32.max_def = 1;
                col.i32.has_nulls = true;
                var bits: [1]u64 = undefined;
                var sel = Selection.borrowed(&bits, 6);
                sel.clearRange(2, 3);
                var ref_buf: [16][2]u32 = undefined;
                const ref_n = nestedLoopAdd1(col, 6, &sel, bcase.col, 6, &ref_buf);
                const want = ref_buf[0..ref_n];
                try t.expectEqualSlices([2]u32, &.{ .{ 0, 0 }, .{ 3, 1 }, .{ 4, 0 } }, want);
                const batch: Batch = .{ .cols = &.{col}, .num_rows = 6 };
                try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &batch, .selected = &sel } }, want);
                const restricted = batch.restrictedTo(&sel);
                try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &restricted } }, want);
                const full: bound.Source = .{ .producer = probe, .rows = .{ .batch = &batch } };
                try t.expectError(error.IntegerOverflowAdd, op.begin(full));
            }
        }
    };
    try t.expectEqual(0, budget.used.load(.monotonic));
}

// Optional filtering cannot consume the last bytes the hash table or a later batch needs.
fn probeAtLimit(budget: *Budget, selective: bool, n: usize) !void {
    const build: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ 5, 7, 5 } } }}, .num_rows = 3 };
    var op: Probe = undefined;
    try start(&op, budget, selective, &build);
    defer op.deinit();
    var vals: [1024]i32 = @splat(0);
    vals[0] = 4;
    for ([_]usize{ 1, n }) |size| {
        const batch: Batch = .{ .cols = &.{.{ .i32 = .{ .values = vals[0..size] } }}, .num_rows = size };
        const src = bound.Source{ .producer = probe, .rows = .{ .batch = &batch } };
        try checkPairs(&op, src, &.{ .{ 0, 0 }, .{ 0, 2 } });
    }
}

test "key probe: optional filtering fits the ordinary probe's measured peak" {
    for ([_]usize{ 1, 1024 }) |n| {
        var ordinary: Budget = .{ .limit = 1 << 20 };
        try probeAtLimit(&ordinary, false, n);
        try t.expectEqual(0, ordinary.used.load(.monotonic));
        var tight: Budget = .{ .limit = ordinary.peak.load(.monotonic) };
        try probeAtLimit(&tight, true, n);
        try t.expectEqual(0, tight.used.load(.monotonic));
    }
}
