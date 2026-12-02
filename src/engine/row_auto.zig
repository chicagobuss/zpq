//! When the executor itself, with no knob set, orders a plain-row query on the worker-run route (`row_run`).
//!
//! The default decides its route first (`rank.gatherEligible`: the parallel gather through keep 65,536, else the serial
//! heap, or `row_full` without a LIMIT). The run replaces only the serial routes, and only where measurement shows it
//! winning over the serial default, with disjoint timing ranges, for the same query and output. Everything else stays on
//! the route the default chose, the gather above all: its answers differ from the serial heap's on damaged input, and
//! that is fixed for 0.7.0.
//!
//! The measured support (the granite map of the forced route, 168 cells at keeps 10 to 1,000,000, jobs 2 and 16, OFFSET
//! none and half the keep, six key and projection families, a 10M-row input, 8 GB): a strict win at every one of the 48
//! cells at keep 100,000 and 1,000,000, none at or below 65,536, nothing sampled between. Those are the bounds below; a
//! keep in the unsampled band stays on the heap, and no crossover is inferred in it.
//!
//! Funding comes second, not first: the run is chosen only for as many workers as the ledger funds (`fundedWorkers`),
//! and not at all with fewer than two. A run that still fails replays the serial heap (`rank.rankAndGatherWith`), so
//! this decision can waste work but cannot change an answer or turn one into a refusal.
const std = @import("std");
const rank = @import("rank.zig");
const schema = @import("../core/schema.zig");
const consumer = @import("../core/consumer.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_prune = @import("../core/filter/prune.zig");

/// The smallest and largest keep (OFFSET + LIMIT) of a win in the map.
pub const keep_min: usize = 100_000;
pub const keep_max: usize = 1_000_000;
/// The fewest input rows per kept row of a win in the map (10M rows at keep 1,000,000). Where the input is not much
/// larger than the keep, the serial heap keeps most of what it reads, a shape the map did not sample.
pub const rows_per_keep: usize = 10;
/// The fewest workers of a win in the map (jobs 2). One worker was never timed.
pub const workers_min: usize = 2;

/// A worker's decode region maps and charges in this unit.
const map_unit: usize = 2 << 20;
/// Bytes of a run entry (`row_sample_sort.Entry`) and of a gather entry (`rank.RankEntry`), as laid out.
const entry_bytes: usize = 48;

/// What a query's shape costs the run, from its footers alone: the row groups it would rank, and the widths of the
/// columns it reads. Every figure errs high, so that a run funded by it fits.
pub const Geometry = struct {
    /// The row groups the filter's statistics leave, their rows, and the most rows in one.
    groups: usize = 0,
    rows: usize = 0,
    max_rows: usize = 0,
    /// What the serial heap would read of them: it passes over a row group whose best first key sorts strictly after
    /// every worst first key of the row groups it read before it held `keep` rows (`TopRows.cutsOff`), and the footers
    /// alone prove some of that. Sorted input leaves it one row group where the run, which starts every worker on a
    /// row group before any cut exists, would read several. Where the statistics prove nothing, all of them.
    heap_groups: usize = 0,
    heap_rows: usize = 0,
    /// Bytes a row holds while the scan decodes it: every column the query reads, one lane each.
    scan_width: usize = 0,
    /// Bytes beyond a key's 16 inline ones that a kept row's key holds (a string key's tail).
    key_width: usize = 0,
    /// Bytes a row of the answer holds.
    out_width: usize = 0,
};

/// One lane of column `ci` of a row group, in bytes: a numeric lane, or a string's slice and its average length.
fn laneWidth(meta: *const schema.FileMetaData, rg: *const schema.RowGroup, ci: usize) usize {
    const cm = rg.columns.items[ci].meta_data orelse return 16;
    if (meta.getColumnSchema(cm.path_in_schema.items)) |element| {
        if (decimal_mod.exactKind(&element) != null) return 16;
    }
    return switch (cm.type) {
        .BOOLEAN => 1,
        .INT32, .FLOAT => 4,
        .INT64, .DOUBLE => 8,
        .INT96, .FIXED_LEN_BYTE_ARRAY => 16,
        .BYTE_ARRAY => 16 +| @as(usize, @intCast(@max(cm.total_uncompressed_size, 0))) / @max(@as(usize, @intCast(@max(rg.num_rows, 1))), 1),
    };
}

/// The shape of the row groups the query will read: those its filter's statistics do not rule out (`prune`, as the scan
/// decides it), so a mostly pruned input is not counted as the large one it is not.
pub fn geometry(
    items: []const rank.RankedRG,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    prune: bool,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const rank.RowSortKey,
    keep: usize,
) Geometry {
    var g: Geometry = .{};
    var widest: ?struct { meta: *const schema.FileMetaData, rg: *const schema.RowGroup } = null;
    // The serial heap's own order and cut, from footers: `items` are most promising first when the heap's bounds exist.
    var held: usize = 0;
    var cut: ?rank.SortCell = null;
    var cut_known = true;
    for (items) |item| {
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        if (prune) if (filter) |f| if (filter_prune.pruneRowGroup(rg, f, meta) == .skip) continue;
        const rows: usize = @intCast(@max(rg.num_rows, 0));
        g.groups += 1;
        g.rows +|= rows;
        if (rows >= g.max_rows) {
            g.max_rows = rows;
            widest = .{ .meta = meta, .rg = rg };
        }
        if (keys.len > 0 and held >= keep and cut_known) if (item.best) |best| if (cut) |c| if (rank.sortsAfter(keys[0], best, c)) continue;
        g.heap_groups += 1;
        g.heap_rows +|= rows;
        if (held < keep) {
            held +|= rows;
            const worst = if (keys.len > 0) rank.rowGroupWorst(rg, meta, keys[0]) else null;
            if (worst) |w| {
                cut = if (cut) |c| (if (rank.sortsAfter(keys[0], w, c)) w else c) else w;
            } else cut_known = false;
        }
    }
    const w = widest orelse return g;
    for (fetch, 0..) |needed, ci| if (needed and ci < w.rg.columns.items.len) {
        g.scan_width +|= laneWidth(w.meta, w.rg, ci);
    };
    for (specs) |spec| switch (spec) {
        .passthrough => |pt| if (pt.ci < w.rg.columns.items.len) {
            g.out_width +|= laneWidth(w.meta, w.rg, pt.ci);
        },
        .computed => g.out_width +|= 16,
    };
    for (keys) |key| switch (key.spec) {
        .passthrough => |pt| if (pt.ci < w.rg.columns.items.len) {
            g.key_width +|= laneWidth(w.meta, w.rg, pt.ci);
        },
        .computed => g.key_width +|= 16,
    };
    return g;
}

/// Bytes the run holds at its peak for `workers` of them, over `keep` (`maxInt` for no LIMIT): the workers' decode
/// regions, their entries and key tails, the merge's copy and the sort's target, the winners' entries, and the gather's
/// whole decoded chunks, all counted as if at once.
pub fn runBytes(g: Geometry, keep: usize, workers: usize, threads: usize) usize {
    const w = @max(workers, 1);
    const region = roundUp(g.max_rows *| (g.scan_width +| 4)) +| map_unit;
    // One worker may take a row group more than its share.
    const own_rows = @min(g.rows, ((std.math.divCeil(usize, g.groups, w) catch 1) +| 1) *| g.max_rows);
    const entries = @min(own_rows, keep *| 2);
    const kept = w *| (entries *| (entry_bytes + entry_bytes / 2 +| g.key_width));
    const retained = @min(g.rows, w *| @min(keep, own_rows));
    const merge = retained *| (2 * entry_bytes);
    const winners = @min(keep, g.rows);
    const answer = winners *| (entry_bytes +| 16 +| g.out_width);
    const runners = @min(@max(threads, 1), g.groups);
    const gather = runners *| g.max_rows *| (g.out_width +| 4);
    return w *| region +| kept +| merge +| answer +| gather;
}

fn roundUp(n: usize) usize {
    return (n +| map_unit - 1) / map_unit *| map_unit;
}

/// The most workers, up to `want`, whose run fits `budget`; 0 when not even one does.
pub fn fundedWorkers(g: Geometry, keep: usize, want: usize, threads: usize, budget: usize) usize {
    var w = want;
    while (w >= 1) : (w -= 1) {
        if (runBytes(g, keep, w, @min(threads, w)) <= budget) return w;
    }
    return 0;
}

pub const Input = struct {
    /// A force knob or the legacy switch is set: the executor chooses nothing.
    disabled: bool,
    /// The default would run the parallel gather for this query.
    legacy_gather: bool,
    /// `rank.runEligible`: bare columns, no gated input, no repeated output.
    eligible: bool,
    /// OFFSET + LIMIT, `maxInt` without a LIMIT.
    keep: usize,
    limited: bool,
    threads: usize,
    /// The query's budget (`rank.topnLimit`).
    budget: usize,
    geo: Geometry,
};

/// The workers to run on when the cost region admits the run, else null (the default's route stands).
pub fn choose(in: Input) ?usize {
    if (in.disabled or in.legacy_gather or !in.eligible or !in.limited) return null;
    if (in.keep < keep_min or in.keep > keep_max) return null;
    if (in.geo.heap_rows / rows_per_keep < in.keep) return null;
    const want = @min(in.threads, in.geo.heap_groups);
    if (want < workers_min) return null;
    const funded = fundedWorkers(in.geo, in.keep, want, in.threads, in.budget);
    return if (funded >= workers_min) funded else null;
}

/// Workers for the run that answers a query the serial heap was refused for memory (`print.printRows`): as many as
/// are funded, at least one. The refusal is the outcome the run may only improve.
pub fn recoveryWorkers(in: Input) usize {
    const want = @max(@min(in.threads, in.geo.groups), 1);
    return @max(fundedWorkers(in.geo, in.keep, want, in.threads, in.budget), 1);
}

fn input(keep: usize) Input {
    return .{
        .disabled = false,
        .legacy_gather = keep <= 65_536,
        .eligible = true,
        .keep = keep,
        .limited = true,
        .threads = 16,
        .budget = 8 << 30,
        .geo = .{ .groups = 10, .rows = 10_000_000, .max_rows = 1_000_000, .heap_groups = 10, .heap_rows = 10_000_000, .scan_width = 16, .out_width = 16 },
    };
}

test "the cost region is the measured keeps, both sides of each bound" {
    const t = std.testing;
    // The gather's own range, whatever its width: the default stands.
    for ([_]usize{ 10, 1_000, 10_000, 65_535, 65_536 }) |keep| try t.expect(choose(input(keep)) == null);
    // The sampled gap: nothing is inferred there.
    for ([_]usize{ 65_537, 80_000, 99_999 }) |keep| {
        var in = input(keep);
        in.legacy_gather = false;
        try t.expect(choose(in) == null);
    }
    // The measured keeps, and between them.
    for ([_]usize{ 100_000, 100_001, 500_000, 999_999, 1_000_000 }) |keep| {
        var in = input(keep);
        in.legacy_gather = false;
        try t.expect(choose(in) != null);
    }
    // Past the largest measured keep, and without a LIMIT (the full sort has one timed cell and no region).
    var big = input(1_000_001);
    big.legacy_gather = false;
    try t.expect(choose(big) == null);
    var full = input(std.math.maxInt(usize));
    full.legacy_gather = false;
    full.limited = false;
    try t.expect(choose(full) == null);
}

test "the cost region keeps the default's route, the force knobs and ineligible shapes out" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    try t.expect(choose(in) != null);
    // The gather the default selected is never replaced, whatever the keep.
    var gather = in;
    gather.legacy_gather = true;
    try t.expect(choose(gather) == null);
    var off = in;
    off.disabled = true;
    try t.expect(choose(off) == null);
    var ineligible = in;
    ineligible.eligible = false;
    try t.expect(choose(ineligible) == null);
}

test "the cost region needs rows enough beyond the keep and two funded workers" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    in.geo = .{ .groups = 11, .rows = 1_000_000, .max_rows = 100_000, .heap_groups = 11, .heap_rows = 1_000_000, .scan_width = 16, .out_width = 16 };
    try t.expect(choose(in) != null);
    in.geo.heap_rows = 999_999;
    try t.expect(choose(in) == null);
    in.geo.heap_rows = 1_000_000;
    // One worker was never timed: a single row group, or one thread, stays on the heap.
    in.threads = 1;
    try t.expect(choose(in) == null);
    in.threads = 2;
    try t.expectEqual(@as(?usize, 2), choose(in));
    in.threads = 16;
    in.geo.heap_groups = 1;
    try t.expect(choose(in) == null);
}

test "funding picks the most workers the ledger holds, and none when two do not fit" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    in.geo = .{ .groups = 10, .rows = 10_000_000, .max_rows = 1_000_000, .heap_groups = 10, .heap_rows = 10_000_000, .scan_width = 16, .out_width = 16 };
    const two = runBytes(in.geo, in.keep, 2, 2);
    const ten = runBytes(in.geo, in.keep, 10, 10);
    try t.expect(two > 0 and ten > two);
    in.budget = ten;
    try t.expectEqual(@as(?usize, 10), choose(in));
    in.budget = ten - 1;
    try t.expect(choose(in).? < 10 and choose(in).? >= 2);
    in.budget = two;
    try t.expectEqual(@as(?usize, 2), choose(in));
    in.budget = two - 1;
    try t.expect(choose(in) == null);
    // The refused heap's replacement runs on as many as fit, and at least one, however small the budget.
    in.budget = 0;
    try t.expectEqual(@as(usize, 1), recoveryWorkers(in));
    in.budget = 8 << 30;
    try t.expectEqual(@as(usize, 10), recoveryWorkers(in));
}

test "the heap's reads are what its statistics leave once it holds the keep: sorted input leaves it one row group" {
    const t = std.testing;
    const fixtures = @import("../core/parquet/test_fixtures.zig");
    const scan = @import("../core/scan.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const key: rank.RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false };
    // Each file is one row group of 100 rows holding the keys lo..hi.
    const ranges = [_][2]i64{ .{ 0, 99 }, .{ 50, 149 }, .{ 1000, 1099 }, .{ 2000, 2099 } };
    var metas: [ranges.len]schema.FileMetaData = undefined;
    var inputs: [ranges.len]scan.Input = undefined;
    for (ranges, &metas, &inputs) |range, *meta, *input_| {
        const lo = try a.alloc(u8, 8);
        const hi = try a.alloc(u8, 8);
        std.mem.writeInt(i64, lo[0..8], range[0], .little);
        std.mem.writeInt(i64, hi[0..8], range[1], .little);
        var column = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .min_value = lo, .max_value = hi });
        try column.fm.row_groups.append(a, column.rg);
        meta.* = column.fm;
        input_.* = .{ .name = "x", .bytes = "" };
    }
    const items = try rank.rankRowGroups(a, &inputs, &metas, key, true);
    const fetch = [_]bool{true};
    const specs = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys = [_]rank.RowSortKey{key};
    // Holding 100 rows after the first row group, whose worst key is 99: the second (best 50) overlaps and is read, the
    // third and fourth sort after and are passed over.
    var g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 100);
    try t.expectEqual(@as(usize, 4), g.groups);
    try t.expectEqual(@as(usize, 400), g.rows);
    try t.expectEqual(@as(usize, 2), g.heap_groups);
    try t.expectEqual(@as(usize, 200), g.heap_rows);
    // A keep the first row group alone does not fill has no cut yet when the second is read, but has when it fills.
    g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 150);
    try t.expectEqual(@as(usize, 2), g.heap_groups);
    // More than all of them: nothing is passed over.
    g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 1000);
    try t.expectEqual(@as(usize, 4), g.heap_groups);
}
