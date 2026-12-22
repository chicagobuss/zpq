//! What a GROUP BY does, decided before its scan starts: one immutable value that the scan runs and `--explain` prints.
//!
//! Checks run cheapest first. The query's shape and the files' footers decide most of it without a page read; only a
//! query that passes them has its dictionaries read, and only one whose keys then turn out few enough is scanned.
const std = @import("std");
const R = @import("record.zig");
const coded = @import("coded.zig");
const tiles = @import("tiles.zig");
const agg_coded = @import("../expr/agg_coded.zig");
const agg_dense = @import("../expr/agg_dense.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const column_types = @import("../parquet/column_types.zig");
const ndv = @import("../ndv.zig");
const owner_support = @import("../scan/owner_support.zig");
const scan_types = @import("../scan/types.zig");
const schema = @import("../schema.zig");
const slot_sort = @import("../scan/slot_sort.zig");
const MergedSlot = @import("../scan/count_cut.zig").MergedSlot;
const Values = @import("values.zig").Values;

/// Why this plan is not for a query. Each names what would have to be built for it.
pub const Decline = enum {
    /// Not one local file that is mapped: a reader's row groups come and go, and several files' types may differ.
    source,
    no_rows,
    /// More rows than a record's 32-bit numbers count.
    too_many_rows,
    /// A key that is not a flat integer column, or more than two of them.
    keys,
    /// A lone key that only counts read: the decoder counts its codes without handing them over.
    lone_count,
    /// Something other than `count(*)` and SUM of an integer column.
    calls,
    /// The answer is ranked, cut or computed on, which the scan would have to know of.
    result,
    /// Some data page of a key may not be coded by its chunk's dictionary.
    not_all_coded,
    /// A forced route, or an option this plan does not read.
    forced,
    /// The keys' values make more groups, over all workers, than the row groups' dictionaries have entries.
    too_many_keys,
    /// The memory limit has no room for it.
    memory,
};

/// How a phase finds a row's group: by arithmetic on numbers given out before the scan.
pub const Lookup = enum { indexed };
/// Who adds to a group: each worker to its own copy, which are merged at the end.
pub const Owner = enum { worker };
pub const PreScan = enum { dict_union };
/// What an attempt does if what it relied on does not hold, or if there is no memory for it.
pub const Next = enum {
    /// The scan as it was before there was a plan.
    established,
};

pub const Phase = struct {
    /// The leaves the keys are.
    keys: []const usize,
    /// Only rows that a filter keeps come in.
    filtered: bool,
    slot_lookup: Lookup = .indexed,
    slot_owner: Owner = .worker,
    /// A group's record and the loops that add to it.
    storage: R.Layout,
    /// The leaves that the storage's inputs are.
    inputs: []const usize,
    /// For each call its SUM in the storage, or null for `count(*)`.
    sums: []const ?u8,
};

pub const GroupPlan = struct {
    pre_scan: PreScan = .dict_union,
    /// How often the input may be read, by this attempt and those after it. Null: nothing bounds it, for the
    /// established scan starts again each time it finds that it needs another way or less memory.
    max_input_reads: ?u8 = null,
    workers: usize,
    phase: Phase,
    /// How many numbers the keys' values have between them, those of NULL included.
    ids: usize,
    /// What the scan and the merge hold beside decoded rows, drawn before the first row is read: each worker's table,
    /// the numbers by value where there is a filter, then the list of the groups and what sorting it takes.
    state_bytes: usize,
    on_not_proven: Next = .established,
};

/// What the query's shape and the footers allow, before anything else is read.
pub const Candidate = struct {
    keys: []const usize,
    filtered: bool,
    storage: R.Layout,
    inputs: []const usize,
    sums: []const ?u8,
    /// The rows of the largest row group, which no batch has more of.
    batch: usize,
};

pub const Query = struct {
    args: *const scan_types.MultiAggArgs,
    metas: []const schema.FileMetaData,
    calls: []const expr_agg.AggCall,
    keys: ?[]const expr_ast.Expr,
    outputs: ?[]const scan_types.BoundOutputColumn,
    filtered: bool,
};

fn Checked(comptime T: type) type {
    return union(enum) { ok: T, declined: Decline };
}

pub fn candidate(arena: std.mem.Allocator, q: Query) !Checked(Candidate) {
    const args = q.args;
    if (args.inputs.len != 1 or args.inputs[0].gate != null or std.mem.startsWith(u8, args.inputs[0].name, "s3://"))
        return .{ .declined = .source };
    if (column_types.anyStored(q.metas)) return .{ .declined = .source };
    if (!args.encoded or !args.dense or !args.ndv_union or !args.ndv_policy or args.partagg or args.group_sink != null or
        args.direct_hash_fold != .auto or args.decode_batch_rows != 0)
        return .{ .declined = .forced };
    const keys = q.keys orelse return .{ .declined = .keys };
    if (keys.len == 0 or keys.len > tiles.max_keys) return .{ .declined = .keys };
    const leaves = try arena.alloc(usize, keys.len);
    for (keys, leaves) |key, *leaf| {
        if (key != .col_ref) return .{ .declined = .keys };
        const c = key.col_ref;
        leaf.* = c.col_idx;
        if (c.expr_type != .i64 or c.fetch != null or (c.physical_type != .INT32 and c.physical_type != .INT64))
            return .{ .declined = .keys };
    }
    const o = args.result_order;
    if (o.keys.len != 0 or o.limit != null or o.offset != 0 or o.having != null or o.having_keep != null or
        o.hidden.len != 0 or o.post or o.rows.len != 0 or o.repeat != null or args.post_order != null)
        return .{ .declined = .result };
    for (q.outputs orelse return .{ .declined = .result }) |out| if (out.derived != null) return .{ .declined = .result };
    if (agg_coded.histGroupKey(q.calls, keys) != null) return .{ .declined = .lone_count };

    const meta = &q.metas[0];
    var rows: u64 = 0;
    var batch: u64 = 0;
    for (meta.row_groups.items) |*rg| {
        const n = std.math.cast(u64, rg.num_rows) orelse return .{ .declined = .source };
        rows +|= n;
        batch = @max(batch, n);
    }
    if (rows == 0) return .{ .declined = .no_rows };
    if (rows >= R.max_rows) return .{ .declined = .too_many_rows };

    // Each column once, however many SUMs read it: calls on the same column share a lane.
    const sums = try arena.alloc(?u8, q.calls.len);
    var inputs: std.ArrayList(usize) = .empty;
    var nullable = false;
    var narrow = !args.scan_all;
    for (q.calls, sums) |call, *sum| {
        if (call.where != null or call.offset != 0 or call.state or call.func.extended() or call.result != .i64)
            return .{ .declined = .calls };
        sum.* = null;
        const arg = call.arg orelse {
            if (call.func != .count) return .{ .declined = .calls };
            continue;
        };
        if (call.func != .sum or arg != .col_ref) return .{ .declined = .calls };
        const c = arg.col_ref;
        if (c.expr_type != .i64 or c.unsigned_32 or c.unsigned_64 or c.fetch != null or
            (c.physical_type != .INT32 and c.physical_type != .INT64)) return .{ .declined = .calls };
        const lane = std.mem.findScalar(usize, inputs.items, c.col_idx) orelse new: {
            if (inputs.items.len == R.Layout.max_sums) return .{ .declined = .calls };
            try inputs.append(arena, c.col_idx);
            nullable = nullable or c.nullable;
            // The footers only choose the narrower total. It is checked as it adds up, so they are not trusted.
            const fits = if (owner_support.footerIntBounds(q.metas, null, c)) |b|
                @max(@abs(b.lo), @abs(b.hi)) <= std.math.maxInt(i64) / @as(u128, rows)
            else
                false;
            narrow = narrow and fits;
            break :new inputs.items.len - 1;
        };
        sum.* = @intCast(lane);
    }
    for (meta.row_groups.items) |*rg| {
        for (inputs.items) |ci| if (!flat(meta, rg, ci)) return .{ .declined = .calls };
        for (leaves) |ci| {
            if (!flat(meta, rg, ci)) return .{ .declined = .keys };
            if (!ndv.fullCoverage(&rg.columns.items[ci].meta_data.?)) return .{ .declined = .not_all_coded };
        }
    }

    var storage: R.Layout = .init(nullable);
    var each: [R.Layout.max_sums]u8 = undefined;
    for (&each, 0..) |*x, i| x.* = @intCast(i);
    storage.add(if (narrow) .sum64 else .sum128, each[0..inputs.items.len]);
    return .{ .ok = .{
        .keys = leaves,
        .filtered = q.filtered,
        .storage = storage,
        .inputs = inputs.items,
        .sums = sums,
        .batch = batch,
    } };
}

/// Whether a row has one value of the column, or NULL.
fn flat(meta: *const schema.FileMetaData, rg: *const schema.RowGroup, ci: usize) bool {
    if (ci >= rg.columns.items.len) return false;
    const cm = rg.columns.items[ci].meta_data orelse return false;
    return cm.path_in_schema.items.len == 1 and meta.storedLevels(cm.path_in_schema.items).max_rep == 0;
}

/// The plan, now that every key's values are known and have numbers. `room`: the memory left beside the domain.
pub fn finish(c: Candidate, domain: *const agg_dense.Domain, workers: usize, room: usize) Checked(GroupPlan) {
    if (domain.hasRangeAxis() or !domain.globalFits(workers)) return .{ .declined = .too_many_keys };
    const ids = domain.ids();
    var state_bytes = workers *| coded.Table.most(&c.storage, ids, c.batch) +|
        ids *| @sizeOf(MergedSlot) +| slot_sort.scratchBytes(ids, workers);
    // A filter may leave rows that come as values.
    if (c.filtered) for (domain.axes) |*axis| {
        state_bytes +|= Values.bytes(axis.len());
    };
    if (state_bytes > room) return .{ .declined = .memory };
    return .{ .ok = .{
        .workers = workers,
        .phase = .{
            .keys = c.keys,
            .filtered = c.filtered,
            .storage = c.storage,
            .inputs = c.inputs,
            .sums = c.sums,
        },
        .ids = ids,
        .state_bytes = state_bytes,
    } };
}
