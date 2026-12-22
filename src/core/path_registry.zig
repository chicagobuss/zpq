//! The path registry: stable names for scan and row-ordering paths, marked where a path runs.
//! `--summary=json` prints the paths a query took (`paths`); `--explain` prints the ones its plan
//! commits to before any row group is read. A check case can then assert which path ran, not only the answer
//! (`took`, tools/check/README.md). The names are a contract with those cases: never rename one, add new ones at
//! the end. Marking is diagnostic only: no decision reads it.

const std = @import("std");

pub const Path = enum(u6) {
    /// GROUP BY keys evaluated per row, serialized and hashed into the generic group table.
    hash_group_by,
    /// GROUP BY keys grouped by their dictionary codes (one key, or a composite of coded keys).
    coded_group_by,
    /// A key expression evaluated once per dictionary entry of its source column, then grouped by code.
    entry_keys,
    /// An integer key folded by its id in an exact domain (`agg_dense`).
    dense_fold,
    /// The owner partitions answered: records scattered by key, each key completed inside one partition.
    owner_groups,
    /// Ordered blocks merged into hash parts by the workers that finish them (`BlockMerge.partsFor`).
    ordered_parts,
    /// A payload column the filter gates, read as codes because its fold reads them (`foldReadsCodes`).
    gated_codes,
    /// A filter predicate evaluated once per dictionary entry and applied to the codes.
    dict_filter,
    /// A bounded row heap and late gather produced the answer.
    row_gather,
    /// The serial row heap produced the answer without a failed gather reservation.
    row_heap,
    /// A gather reservation failed and the serial row heap produced the answer.
    row_heap_fallback,
    /// The serial row heap retained all rows for an unbounded ordering.
    row_full,
    /// Reserved ordinal (was `register_args`, retired when `FloatPlan` folded INT lanes and `expr/regs.zig` was removed).
    register_args,
    /// The forced sample-sort route ordered the worker survivors and gathered the answer.
    row_sample_sort,
    /// The forced sample-sort route declined and the serial heap answered.
    row_sort_fallback,
    /// Forced sorting had fewer than two survivors and needed no sort.
    row_sort_trivial,
    /// A forced normalized worker run produced the ordered answer.
    row_run,
    /// A forced normalized worker run declined and the serial heap answered.
    row_run_fallback,
    /// A forced normalized worker run cannot serve this shape and the existing path answered.
    row_run_unsupported,
    /// The forced normalized route found fewer than two rows to order.
    row_run_trivial,
    /// Normalized workers retained rows in bounded heaps.
    row_run_heap,
    /// Normalized workers retained rows in selection buffers.
    row_run_select,
    /// Normalized workers retained complete runs.
    row_run_full,
    /// A computed DOUBLE or checked INT32/INT64 argument evaluated through `FloatPlan`, made from the query's program
    /// (`expr/program.zig`) and not by flattening its tree. Absent from a query that should have taken it means the
    /// tree answered (`ZPQ_EXPR_PROGRAM_PLANS=0`, or no program).
    float_plan_program,
    /// A computed DECIMAL argument evaluated through `ExactPlan`, made from the query's program.
    exact_plan_program,
    /// A decode tile folded by the exact tiles (`expr/exact_tiles.zig`), whose nodes were read from the query's
    /// program.
    exact_tiles_program,
    /// The serial heap was refused for memory and the worker-run route answered at the identical budget.
    row_run_recovered = 26,
    /// The forced keyed partition fold answered over framework-owned byte records.
    keyed_fold = 27,
    /// Direct decoded-row hash-group fold without an intermediate byte-record stream.
    direct_hash_fold = 28,
    /// Deterministic compensated DOUBLE reduction path inside direct_hash_fold.
    direct_hash_fold_f64 = 29,
    /// Census certified a count(DISTINCT) top-k cut without scanning all groups.
    census_distinct = 30,
    /// A count(DISTINCT) census could not certify and handed off to the pair owner.
    census_distinct_handoff = 31,
    /// An aggregate argument over one dictionary column, evaluated once per entry and folded by code.
    entry_args = 32,
    /// `sum(a ± b)` of two dictionary columns folded as `sum(a) ± sum(b)`.
    split_sum = 33,
    /// A subquery's groups folded into the aggregate that reads them, without an answer of their own.
    piped_groups = 34,
    /// A filter expression comparison evaluated in L2-sized windows through `FloatPlan`.
    float_plan_filter = 35,
    /// Top-K `ORDER BY length(col) DESC` (or `strlen`) streamed page by page before string copies.
    length_top_k = 36,
    /// GROUP BY keys numbered before the scan, a group's record found by its number (`group/tiles.zig`).
    numbered_tiles = 37,
};

pub const Taken = struct {
    bits: u64 = 0,

    pub fn mark(t: *Taken, p: Path) void {
        t.bits |= bit(@backingInt(p));
    }

    pub fn unmark(t: *Taken, p: Path) void {
        t.bits &= ~bit(@backingInt(p));
    }

    pub fn merge(t: *Taken, o: Taken) void {
        t.bits |= o.bits;
    }

    pub fn has(t: Taken, p: Path) bool {
        return t.bits & bit(@backingInt(p)) != 0;
    }

    /// A JSON array of the names taken, in declaration order, so the same paths print the same bytes.
    pub fn writeJson(t: Taken, w: anytype) !void {
        try w.writeByte('[');
        var sep: []const u8 = "";
        for (std.enums.values(Path)) |p| if (t.has(p)) {
            try w.print("{s}\"{s}\"", .{ sep, @tagName(p) });
            sep = ",";
        };
        try w.writeByte(']');
    }

    fn bit(index: u6) u64 {
        return @as(u64, 1) << index;
    }
};

/// Marks made where no worker's counters are at hand (a filter leaf), on the thread that ran it. The row-group scan
/// that called it moves them into its worker's `Timings` (`drain`) before it returns, on the same thread.
threadlocal var pending: Taken = .{};

pub fn note(p: Path) void {
    pending.mark(p);
}

pub fn drain() Taken {
    const t = pending;
    pending = .{};
    return t;
}

test "taken paths print by name in declaration order, once each" {
    var t: Taken = .{};
    t.mark(.ordered_parts);
    t.mark(.hash_group_by);
    t.mark(.ordered_parts);
    var other: Taken = .{};
    other.mark(.entry_keys);
    t.merge(other);
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try t.writeJson(&w);
    try std.testing.expectEqualStrings("[\"hash_group_by\",\"entry_keys\",\"ordered_parts\"]", w.buffered());
    note(.dict_filter);
    try std.testing.expect(drain().has(.dict_filter));
    try std.testing.expect(drain().bits == 0);
}

test "taken paths pin u6/u64 mask, row_run_recovered at ordinal 26 and keyed_fold at 27" {
    try std.testing.expect(@typeInfo(Path).@"enum".tag_type == u6);
    try std.testing.expectEqual(@as(u6, 0), @backingInt(Path.hash_group_by));
    try std.testing.expectEqual(@as(u6, 22), @backingInt(Path.row_run_full));
    try std.testing.expectEqual(@as(u6, 23), @backingInt(Path.float_plan_program));
    try std.testing.expectEqual(@as(u6, 25), @backingInt(Path.exact_tiles_program));
    try std.testing.expectEqual(@as(u6, 26), @backingInt(Path.row_run_recovered));
    try std.testing.expectEqual(@as(u6, 27), @backingInt(Path.keyed_fold));
    try std.testing.expectEqual(@as(u6, 28), @backingInt(Path.direct_hash_fold));
    try std.testing.expectEqual(@as(u6, 29), @backingInt(Path.direct_hash_fold_f64));

    // Past the last registered ordinal the mask has room that no path owns: bits 38 and 63 survive a merge unnamed.
    var t: Taken = .{ .bits = Taken.bit(38) | Taken.bit(63) };
    try std.testing.expect(@TypeOf(t.bits) == u64);
    for (std.enums.values(Path)) |p| try std.testing.expect(!t.has(p));
    t.merge(.{ .bits = Taken.bit(26) });
    try std.testing.expect(t.has(.row_run_recovered) and !t.has(.keyed_fold));
    t.merge(.{ .bits = Taken.bit(27) });
    try std.testing.expect(t.has(.row_run_recovered) and t.has(.keyed_fold));

    // Both marks are positive, each its own bit, and print in declaration order whatever the order they were taken in.
    var both: Taken = .{};
    both.mark(.keyed_fold);
    both.mark(.row_run_recovered);
    both.mark(.row_run);
    var both_buf: [128]u8 = undefined;
    var both_w: std.Io.Writer = .fixed(&both_buf);
    try both.writeJson(&both_w);
    try std.testing.expectEqualStrings("[\"row_run\",\"row_run_recovered\",\"keyed_fold\"]", both_w.buffered());
    both.unmark(.row_run_recovered);
    try std.testing.expect(!both.has(.row_run_recovered) and both.has(.keyed_fold) and both.has(.row_run));

    var ord: Taken = .{};
    ord.mark(.keyed_fold);
    ord.mark(.owner_groups);
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try ord.writeJson(&w);
    try std.testing.expectEqualStrings("[\"owner_groups\",\"keyed_fold\"]", w.buffered());

    ord.unmark(.owner_groups);
    var w2: std.Io.Writer = .fixed(&buf);
    try ord.writeJson(&w2);
    try std.testing.expectEqualStrings("[\"keyed_fold\"]", w2.buffered());
}
