//! One equi-join probe operation: plan -> bound key batch -> selective key filter -> the existing hash probe.
//!
//! The plan names each side's key once (`bound_key.Binding`, typed by `ast.IntType`). The operation evaluates the
//! probe key once per batch (`bound_key.Reader`) and both consumers read that one evaluated column: the selective
//! filter (the build's keys as an `in_set.NumSet`, the set `IN (...)` already uses) and `hash_join.Table`. Neither
//! sees the raw column or the plan's operation, so the filter cannot test a different value than the join matches,
//! and it cannot run before the overflow check.
//!
//! The filter only narrows the selection handed to the probe. It changes no pair and no order: a row it drops has no
//! build match. It is legal only where an unmatched probe row may vanish, which the planner states in
//! `Plan.selective`. Rows keep their batch positions; the caller maps them to input ordinals from its own batch.
//!
//! The filter is optional, so it never costs the join an answer. Its set, mask and match bytes draw from the ledger
//! through their own allocator (`optional`), after the hash table and each batch's key and probe scratch have theirs.
//! When the ledger refuses the filter, the batch goes to the probe unfiltered. When it refuses the reader or the
//! probe while the filter holds bytes, the filter gives all of them back for good and that one step runs again, once,
//! over the batch already in hand: no input is read twice and every key is checked as before.

const std = @import("std");
const eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const in_set = @import("../filter/in_set.zig");
const core_memory = @import("../memory.zig");
const hash_join = @import("hash_join.zig");
const bound_key = @import("bound_key.zig");

pub const Plan = struct {
    probe: bound_key.Binding,
    build: bound_key.Binding,
    /// An unmatched probe row is not in the answer (INNER, SEMI), so it may be dropped before the probe. False for a
    /// preserved probe side (LEFT, ANTI), where dropping it would lose a row.
    selective: bool,
};

/// `P` and `B`: the probe and build key columns' decoded integers. Physical layout only.
pub fn KeyProbe(comptime P: type, comptime B: type) type {
    return struct {
        const Self = @This();
        const ProbeReader = bound_key.Reader(P);
        const BuildReader = bound_key.Reader(B);
        const Set = in_set.NumSet(P);

        /// What the join cannot run without draws from the ledger through this: the key scratch. Address held.
        charged: core_memory.Charged,
        /// What it can run without: the filter's set, mask and match. Address held.
        optional: core_memory.Charged,
        reader: ProbeReader,
        scratch: ProbeReader.Scratch,
        table: hash_join.Table,
        probe_scratch: hash_join.ProbeScratch,
        filter: Filter = .off,
        arena: std.heap.ArenaAllocator,
        mask: []u64 = &.{},
        match: []u8 = &.{},
        narrowed: selection.SelectionVector = undefined,
        stats: Stats = .{},

        /// `none`: the build holds no key, so no probe row matches.
        const Filter = union(enum) { off, none, set: Set };

        /// Rows WHERE kept, and rows that went on to the hash probe. Equal with the filter off.
        pub const Stats = struct { kept: u64 = 0, probed: u64 = 0 };

        /// One probe batch, ready to drain. Expires at the next `begin`.
        pub const Prepared = struct { chunk: hash_join.ProbeChunk, selected: ?*const selection.SelectionVector };

        pub const InitError = bound_key.OpenError || bound_key.Error || hash_join.BuildError;
        pub const Error = bound_key.Error || hash_join.ProbeError;
        const Selection = selection.SelectionVector;

        /// Reads the whole build side once. `op` must not move afterwards: its allocators and the chunks it hands out
        /// point into it. `build` must be compacted (no selection): the hash table indexes its rows by position.
        pub fn init(
            op: *Self,
            gpa: std.mem.Allocator,
            ledger: *core_memory.SharedBudget,
            plan: Plan,
            build: bound_key.Source,
            threads: usize,
        ) InitError!void {
            const reader = try ProbeReader.open(plan.probe);
            const build_reader = try BuildReader.open(plan.build);
            op.* = .{
                .charged = .{ .child = gpa, .budget = ledger },
                .optional = .{ .child = gpa, .budget = ledger },
                .reader = reader,
                .scratch = undefined,
                .table = undefined,
                .probe_scratch = undefined,
                .arena = undefined,
            };
            const a = op.charged.allocator();
            op.arena = .init(op.optional.allocator());
            errdefer op.arena.deinit();
            var build_scratch: BuildReader.Scratch = .{ .gpa = a };
            defer build_scratch.deinit();
            const keys = try build_reader.next(&build_scratch, build);
            if (keys.selected != null) return error.BadColumn;
            // INTEGER against INTEGER compares in 32 bits; any wider side widens both, exactly.
            const spec: hash_join.KeySpec = .{ .domain = if (P == i32 and B == i32) .i32 else .i64 };
            op.table = try hash_join.Table.build(gpa, ledger, &.{spec}, &.{keys.key}, keys.rows, threads);
            errdefer op.table.deinit();
            // The table has its bytes first. A set the ledger has no room for is left out; any other failure stands.
            if (plan.selective) op.filter = setOf(op.arena.allocator(), keys) catch |err| off: {
                if (!op.optional.refused.load(.monotonic)) return err;
                op.yield();
                break :off .off;
            };
            op.scratch = .{ .gpa = a };
            op.probe_scratch = .init(gpa, ledger);
        }

        /// Gives back every byte the filter holds and turns it off for the rest of the operation.
        fn yield(op: *Self) void {
            const a = op.optional.allocator();
            a.free(op.mask);
            a.free(op.match);
            op.mask = &.{};
            op.match = &.{};
            _ = op.arena.reset(.free_all);
            op.filter = .off;
            op.optional.refused.store(false, .monotonic);
        }

        pub fn deinit(op: *Self) void {
            const a = op.optional.allocator();
            op.probe_scratch.deinit();
            op.table.deinit();
            op.scratch.deinit();
            a.free(op.mask);
            a.free(op.match);
            op.arena.deinit();
            op.* = undefined;
        }

        /// The build's keys as the probe's type. A NULL key, or one the probe's type cannot hold, matches nothing.
        fn setOf(arena: std.mem.Allocator, keys: bound_key.Keys) error{OutOfMemory}!Filter {
            const c = @field(keys.key, @typeName(B));
            const vals = try arena.alloc(P, keys.rows);
            var n: usize = 0;
            for (0..keys.rows) |i| {
                if (c.def_levels) |dl| if (dl[i] < c.max_def) continue;
                const v: B = if (c.codesOnly()) c.dict[c.codes.?[i]] else c.values[i];
                vals[n] = std.math.cast(P, v) orelse continue;
                n += 1;
            }
            return if (n == 0) .none else .{ .set = try Set.init(arena, vals[0..n]) };
        }

        fn grown(op: *Self, comptime E: type, buf: *[]E, n: usize) error{OutOfMemory}![]E {
            if (buf.len < n) {
                const a = op.optional.allocator();
                a.free(buf.*);
                buf.* = &.{};
                buf.* = try a.alloc(E, n);
            }
            return buf.*[0..n];
        }

        /// Evaluates the batch's key once, prepares the hash probe over that evaluated column, and narrows the
        /// selection to rows whose key the build holds where the ledger has room for it.
        pub fn begin(op: *Self, src: bound_key.Source) Error!Prepared {
            op.charged.refused.store(false, .monotonic);
            const keys = op.reader.next(&op.scratch, src) catch |err| again: {
                // Only the ledger's own refusal, and only while the filter holds bytes it can give back.
                if (err != error.OutOfMemory or !op.charged.refused.load(.monotonic)) return err;
                if (op.filter == .off) return error.ExceededMemoryBudget;
                op.yield();
                break :again op.reader.next(&op.scratch, src) catch |e| return op.charged.refusal(e);
            };
            const n = keys.rows;
            op.stats.kept += if (keys.selected) |s| s.count() else n;
            const chunk = op.table.prepareProbe(&op.probe_scratch, &.{keys.key}, n) catch |err| again: {
                if (err != error.ExceededMemoryBudget or op.filter == .off) return err;
                op.yield();
                // A fresh scratch asks for this batch alone, never more than the retained one would hold.
                op.probe_scratch.deinit();
                op.probe_scratch = .init(op.charged.child, op.charged.budget);
                break :again try op.table.prepareProbe(&op.probe_scratch, &.{keys.key}, n);
            };
            const selected = op.narrow(keys) catch |err| unfiltered: {
                if (!op.optional.refused.load(.monotonic)) return err;
                // No room for this batch's mask: it goes unfiltered. The set stays for a batch that fits.
                const a = op.optional.allocator();
                a.free(op.mask);
                a.free(op.match);
                op.mask = &.{};
                op.match = &.{};
                op.optional.refused.store(false, .monotonic);
                break :unfiltered keys.selected;
            };
            op.stats.probed += if (selected) |s| s.count() else n;
            return .{ .chunk = chunk, .selected = selected };
        }

        /// `keys.selected` less the rows whose key the build does not hold, or `keys.selected` itself with no filter.
        fn narrow(op: *Self, keys: bound_key.Keys) error{OutOfMemory}!?*const Selection {
            const n = keys.rows;
            if (op.filter == .off or n == 0) return keys.selected;
            const c = @field(keys.key, @typeName(P));
            // Both buffers before either is written: a refusal leaves no half-made selection behind.
            const mask = try op.grown(u64, &op.mask, (n + 63) / 64);
            const coded = op.filter == .set and c.codesOnly();
            const match: []u8 = if (coded) try op.grown(u8, &op.match, c.dict.len) else &.{};
            if (keys.selected) |s| {
                @memcpy(mask, s.mask);
                op.narrowed = .{ .allocator = undefined, .len = n, .mask = mask, .owned = false };
            } else op.narrowed = .borrowed(mask, n);
            switch (op.filter) {
                .off => unreachable,
                .none => op.narrowed.clearAll(),
                .set => |*set| {
                    const dl: ?[]const u32 = if (c.def_levels) |d| d[0..n] else null;
                    if (c.codesOnly()) {
                        // One test per dictionary entry; the rows read the answer by code.
                        for (match, c.dict) |*m, v| m.* = @intFromBool(set.contains(v));
                        eval.applyCodeMatch(c.codes.?[0..n], match, dl, c.max_def, &op.narrowed);
                    } else in_set.filterWords(P, set, false, c.values[0..n], dl, c.max_def, mask);
                },
            }
            return &op.narrowed;
        }

        /// Fills `out` with `(probe row, build row)` pairs in probe order, a probe row's matches in build order. True
        /// when the batch is spent; otherwise call again with the same cursor.
        pub fn drain(
            op: *const Self,
            prepared: *const Prepared,
            cursor: *hash_join.Cursor,
            out: *hash_join.Pairs,
        ) Error!bool {
            return op.table.probe(&prepared.chunk, prepared.selected, cursor, out);
        }
    };
}

const testing = std.testing;
const Batch = eval.Batch;
const dim: bound_key.BindingId = @fromBackingInt(@intCast(0));
const fact: bound_key.BindingId = @fromBackingInt(@intCast(1));
const max32 = std.math.maxInt(i32);

const Pair = [2]u32;
const Ran = struct { pairs: [64]Pair = undefined, len: usize = 0, kept: u64 = 0, probed: u64 = 0, peak: usize = 0 };

fn planOf(selective: bool, probe_op: bound_key.Op) Plan {
    return .{
        .probe = .{ .producer = fact, .col_idx = 0, .sql = .i32, .op = probe_op },
        .build = .{ .producer = dim, .col_idx = 0, .sql = .i32 },
        .selective = selective,
    };
}

/// Runs every probe batch through one operation, draining `refill` pairs at a time so matches cross refills.
fn run(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    p: Plan,
    build: *const Batch,
    probes: []const bound_key.Source,
    refill: usize,
) !Ran {
    return runAt(P, B, gpa, p, build, probes, refill, 64 << 20);
}

fn runAt(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    p: Plan,
    build: *const Batch,
    probes: []const bound_key.Source,
    refill: usize,
    limit: usize,
) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    var out: Ran = .{};
    {
        var op: KeyProbe(P, B) = undefined;
        try op.init(gpa, &ledger, p, .{ .producer = dim, .rows = .{ .batch = build } }, 1);
        defer op.deinit();
        var base: u32 = 0;
        for (probes) |src| {
            const prepared = try op.begin(src);
            var cursor: hash_join.Cursor = .{};
            var done = false;
            while (!done) {
                var probe_rows: [8]u32 = undefined;
                var build_rows: [8]u32 = undefined;
                var pairs: hash_join.Pairs = .{ .probe = probe_rows[0..refill], .build = build_rows[0..refill] };
                done = try op.drain(&prepared, &cursor, &pairs);
                for (probe_rows[0..pairs.len], build_rows[0..pairs.len]) |pr, br| {
                    out.pairs[out.len] = .{ base + pr, br };
                    out.len += 1;
                }
            }
            base += @intCast(src.rows.batch.num_rows);
        }
        out.kept = op.stats.kept;
        out.probed = op.stats.probed;
    }
    // Scratch, set, masks and table are all back.
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    out.peak = ledger.peak.load(.monotonic);
    return out;
}

fn nullable(values: []const i32, defs: []const u32) Batch.Column {
    return .{ .i32 = .{ .values = values, .def_levels = defs, .max_def = 1, .has_nulls = true } };
}

test "key probe: selective on and off give the same ordered pairs, repeated keys included, and on probes fewer rows" {
    // dim.key = 5, 7, 5, NULL, 9. Probe key + 1 over two batches, one plain and one coded, with WHERE and a NULL.
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 5, 0, 9 }, &.{ 1, 1, 1, 0, 1 })}, .num_rows = 5 };
    // Row:      0  1   2     3  4  5      key + 1: 5, 100, NULL, 7, 5 (WHERE dropped, would overflow), 3
    const first = [_]Batch.Column{nullable(&.{ 4, 99, max32, 6, max32, 2 }, &.{ 1, 1, 0, 1, 1, 1 })};
    const plain: Batch = .{ .cols = &first, .num_rows = 6 };
    var bits = [_]u64{0};
    var where = selection.SelectionVector.borrowed(&bits, 6);
    where.set(4, false);
    // Row:      6  7  8  9      key + 1: 9, 5, 42, 7. The dictionary's last entry would overflow; no row holds it.
    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 2, 3 }, .dict = &.{ 8, 4, 41, 6, max32 } };
    coded.max_def = 0;
    const second: Batch = .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 };
    const probes = [_]bound_key.Source{
        .{ .producer = fact, .rows = .{ .batch = &plain, .selected = &where } },
        .{ .producer = fact, .rows = .{ .batch = &second } },
    };
    const want = [_]Pair{ .{ 0, 0 }, .{ 0, 2 }, .{ 3, 1 }, .{ 6, 4 }, .{ 7, 0 }, .{ 7, 2 }, .{ 9, 1 } };
    for ([_]usize{ 1, 3, 8 }) |refill| {
        const off = try run(i32, i32, testing.allocator, planOf(false, .{ .add = 1 }), &build, &probes, refill);
        const on = try run(i32, i32, testing.allocator, planOf(true, .{ .add = 1 }), &build, &probes, refill);
        try testing.expectEqualSlices(Pair, &want, off.pairs[0..off.len]);
        try testing.expectEqualSlices(Pair, &want, on.pairs[0..on.len]);
        // 9 rows survive WHERE. Off, all reach the probe (the NULL too). On, only the 5 whose key the build holds.
        try testing.expectEqual(@as(u64, 9), off.kept);
        try testing.expectEqual(@as(u64, 9), off.probed);
        try testing.expectEqual(@as(u64, 9), on.kept);
        try testing.expectEqual(@as(u64, 5), on.probed);
    }
}

test "key probe: the filter never hides an overflow, and an empty build still checks every kept key" {
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7 }, &.{ 1, 1 })}, .num_rows = 2 };
    const empty: Batch = .{ .cols = &.{nullable(&.{0}, &.{0})}, .num_rows = 1 };
    // max32 + 1 has no build match under any wrap the filter could be handed; it must fail, not be filtered.
    const bad: Batch = .{ .cols = &.{nullable(&.{ 4, max32 }, &.{ 1, 1 })}, .num_rows = 2 };
    const good: Batch = .{ .cols = &.{nullable(&.{ 4, 1 }, &.{ 1, 1 })}, .num_rows = 2 };
    for ([_]bool{ false, true }) |selective| {
        const p = planOf(selective, .{ .add = 1 });
        for ([_]*const Batch{ &build, &empty }) |b| {
            const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &bad } }};
            try testing.expectError(error.IntegerOverflowAdd, run(i32, i32, testing.allocator, p, b, &src, 8));
        }
        const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &good } }};
        const none = try run(i32, i32, testing.allocator, p, &empty, &src, 8);
        try testing.expectEqual(@as(usize, 0), none.len);
        try testing.expectEqual(@as(u64, if (selective) 0 else 2), none.probed);
        // A batch of another producer is refused before anything is read.
        const stranger = [_]bound_key.Source{.{ .producer = dim, .rows = .{ .batch = &good } }};
        try testing.expectError(error.WrongProducer, run(i32, i32, testing.allocator, p, &build, &stranger, 8));
    }
}

test "key probe: every set shape and mixed widths agree with the unfiltered probe" {
    // 40 build keys: dense (a bitmap), then spread over the whole range (a hash table); each with repeats.
    var dense: [40]i32 = undefined;
    var spread: [40]i32 = undefined;
    for (&dense, &spread, 0..) |*d, *s, i| {
        const k: i32 = @intCast(i % 30);
        d.* = k * 3;
        s.* = (k - 15) * 100_000_007 +% 5;
    }
    var probe_vals: [200]i32 = undefined;
    for (&probe_vals, 0..) |*v, i| v.* = if (i % 2 == 0) dense[i % 40] - 2 else spread[(i * 7) % 40] -% 2;
    probe_vals[17] = -1_000_000;
    for ([_][]const i32{ &dense, &spread }) |keys| {
        const build: Batch = .{ .cols = &.{.{ .i32 = .{ .values = keys } }}, .num_rows = keys.len };
        // 64 pairs fit `Ran`, so eight probe rows at a time; every slice's pairs are compared, in order.
        var matched: usize = 0;
        var dropped: u64 = 0;
        var at: usize = 0;
        while (at < 200) : (at += 8) {
            const slice: Batch = .{ .cols = &.{.{ .i32 = .{ .values = probe_vals[at..][0..8] } }}, .num_rows = 8 };
            const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &slice } }};
            const off = try run(i32, i32, testing.allocator, planOf(false, .{ .add = 2 }), &build, &src, 5);
            const on = try run(i32, i32, testing.allocator, planOf(true, .{ .add = 2 }), &build, &src, 5);
            try testing.expectEqualSlices(Pair, off.pairs[0..off.len], on.pairs[0..on.len]);
            try testing.expectEqual(off.kept, off.probed);
            try testing.expect(on.probed <= on.kept);
            matched += on.len;
            dropped += on.kept - on.probed;
        }
        try testing.expect(matched != 0 and dropped != 0);
    }

    // A BIGINT build under an INTEGER probe: the key no INTEGER holds matches nothing, filtered or not.
    const wide: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ 5, @as(i64, max32) + 1, 5 } } }}, .num_rows = 3 };
    const narrow: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{ max32, 5, 6 } } }}, .num_rows = 3 };
    const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &narrow } }};
    for ([_]bool{ false, true }) |selective| {
        var p = planOf(selective, .column);
        p.build.sql = .i64;
        const got = try run(i32, i64, testing.allocator, p, &wide, &src, 8);
        try testing.expectEqualSlices(Pair, &.{ .{ 1, 0 }, .{ 1, 2 } }, got.pairs[0..got.len]);
        try testing.expectEqual(@as(u64, if (selective) 1 else 3), got.probed);
    }
}

test "key probe: a build with a selection is refused, and no allocation failure leaks or changes the pairs" {
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 5 }, &.{ 1, 1, 1 })}, .num_rows = 3 };
    var bits = [_]u64{0};
    const some = selection.SelectionVector.borrowed(&bits, 3);
    var ledger: core_memory.SharedBudget = .{ .limit = 1 << 20 };
    var op: KeyProbe(i32, i32) = undefined;
    const selected: bound_key.Source = .{ .producer = dim, .rows = .{ .batch = &build, .selected = &some } };
    try testing.expectError(error.BadColumn, op.init(testing.allocator, &ledger, planOf(true, .column), selected, 1));
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));

    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 0, 2 }, .dict = &.{ 4, 6, 1 } };
    coded.max_def = 0;
    const probe: Batch = .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 };
    const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &probe } }};
    const want = [_]Pair{ .{ 0, 0 }, .{ 0, 2 }, .{ 1, 1 }, .{ 2, 0 }, .{ 2, 2 } };
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_index });
        const got = run(i32, i32, failing.allocator(), planOf(true, .{ .add = 1 }), &build, &src, 2) catch |err| {
            try testing.expect(err == error.OutOfMemory or err == error.ExceededMemoryBudget);
            try testing.expect(failing.has_induced_failure);
            continue;
        };
        try testing.expectEqualSlices(Pair, &want, got.pairs[0..got.len]);
        if (!failing.has_induced_failure) break;
    }
    try testing.expect(fail_index > 3);
}

test "key probe: at any ledger the unfiltered join fits, the filter yields instead of failing or changing a pair" {
    // A BIGINT build, repeated keys, and three batches that grow, so the filter's bytes meet a later batch's.
    var build_vals: [300]i64 = undefined;
    for (&build_vals, 0..) |*v, i| v.* = @intCast((i % 150) * 7);
    const build: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &build_vals } }}, .num_rows = 300 };
    var vals: [8]i32 = undefined;
    for (&vals, 0..) |*v, i| {
        const k: i32 = @intCast(i);
        v.* = k * 7 - 1 - 7 * @rem(k, 3);
    }
    var big: [1024]i32 = @splat(-5);
    big[1000] = 20;
    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 2, 1 }, .dict = &.{ 6, 2, 13 } };
    coded.max_def = 0;
    const batches = [_]Batch{
        .{ .cols = &.{.{ .i32 = .{ .values = &vals } }}, .num_rows = 8 },
        .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 },
        .{ .cols = &.{.{ .i32 = .{ .values = &big } }}, .num_rows = 1024 },
    };
    var probes: [3]bound_key.Source = undefined;
    for (&probes, &batches) |*s, *b| s.* = .{ .producer = fact, .rows = .{ .batch = b } };
    var p = planOf(false, .{ .add = 1 });
    p.build.sql = .i64;
    const off = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64 << 20);
    try testing.expect(off.len > 4);
    p.selective = true;
    const roomy = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64 << 20);
    try testing.expectEqualSlices(Pair, off.pairs[0..off.len], roomy.pairs[0..roomy.len]);
    try testing.expect(roomy.probed < roomy.kept);
    try testing.expect(roomy.peak > off.peak);

    // Every ledger from the unfiltered peak up to where the filter fits whole: the same pairs, never a refusal.
    var filtered_some = false;
    var yielded_some = false;
    var limit = off.peak;
    while (limit <= roomy.peak + 64) : (limit += 8) {
        const got = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, limit);
        try testing.expectEqualSlices(Pair, off.pairs[0..off.len], got.pairs[0..got.len]);
        try testing.expect(got.peak <= limit and got.probed <= got.kept and got.probed >= roomy.probed);
        if (got.probed < got.kept) filtered_some = true;
        if (got.probed > roomy.probed) yielded_some = true;
    }
    try testing.expect(filtered_some and yielded_some);

    // A ledger the hash table itself cannot fit is still the join's own refusal: the filter hides no failure. (Just
    // under the unfiltered peak the filtered run may fit, since a yield also restarts the probe scratch.)
    if (runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64)) |_| {
        return error.TestUnexpectedResult;
    } else |err| try testing.expectEqual(error.JoinBuildExceedsBudget, err);
}
