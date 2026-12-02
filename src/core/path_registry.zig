//! The path registry: stable names for scan and row-ordering paths, marked where a path runs.
//! `--summary=json` prints the paths a query took (`paths`); `--explain` prints the ones its plan
//! commits to before any row group is read. A check case can then assert which path ran, not only the answer
//! (`took`, tools/check/README.md). The names are a contract with those cases: never rename one, add new ones at
//! the end. Marking is diagnostic only: no decision reads it.

const std = @import("std");

pub const Path = enum(u5) {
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
    /// A numeric aggregate argument evaluated by the register evaluator (`expr/regs.zig`), which only a program forced to
    /// registers (`ZPQ_EXPR_REGISTERS=1`) takes. Absent from a query that asked for it means the tree answered.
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
    /// A computed DOUBLE argument evaluated through `FloatPlan`, made from the query's program (`expr/program.zig`) and
    /// not by flattening its tree. Absent from a query that should have taken it means the tree answered
    /// (`ZPQ_EXPR_PROGRAM_PLANS=0`, or no program).
    float_plan_program,
    /// A computed DECIMAL argument evaluated through `ExactPlan`, made from the query's program.
    exact_plan_program,
    /// A decode tile folded by the exact tiles (`expr/exact_tiles.zig`), whose nodes were read from the query's
    /// program.
    exact_tiles_program,
    /// The forced keyed partition fold answered over framework-owned byte records.
    keyed_fold,
};

pub const Taken = struct {
    bits: u32 = 0,

    pub fn mark(t: *Taken, p: Path) void {
        t.bits |= bit(p);
    }

    pub fn unmark(t: *Taken, p: Path) void {
        t.bits &= ~bit(p);
    }

    pub fn merge(t: *Taken, o: Taken) void {
        t.bits |= o.bits;
    }

    pub fn has(t: Taken, p: Path) bool {
        return t.bits & bit(p) != 0;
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

    fn bit(p: Path) u32 {
        return @as(u32, 1) << @backingInt(p);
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
