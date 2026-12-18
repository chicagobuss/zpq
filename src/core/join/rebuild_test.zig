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

fn checkPairs(op: *Probe, src: bound.Source, expected: []const [2]u32) !void {
    const batch = try op.begin(src);
    try t.expectEqual(expected.len, try batch.chunk.table.countMatches(&batch.chunk, batch.selected));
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
        var op: Probe = undefined;
        try start(&op, &budget, selective, &.{ .cols = &.{build}, .num_rows = 6 });
        defer op.deinit();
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
            const batch: Batch = .{ .cols = &.{col}, .num_rows = 6 };
            try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &batch, .selected = &sel } }, &want);
            const restricted = batch.restrictedTo(&sel);
            try checkPairs(&op, .{ .producer = probe, .rows = .{ .batch = &restricted } }, &want);
            // Neither the selective filter nor a wider hash key may hide a kept INT32 overflow.
            try t.expectError(error.IntegerOverflowAdd, op.begin(.{ .producer = probe, .rows = .{ .batch = &batch } }));
        }
    }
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
