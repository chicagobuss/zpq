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
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");
const nowMonoNs = @import("../../clock.zig").monoNs;
const profile = @import("../../profile.zig");
const hw = @import("../hw.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const statistics = @import("../parquet/statistics.zig");
const consumer = @import("../consumer.zig");
const membership = @import("../filter/membership.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_selection = @import("../filter/selection.zig");
const agg_plan = @import("../agg_plan.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_eval = @import("../expr/eval.zig");
const result_program = @import("../result_program.zig");
const core_memory = @import("../memory.zig");
const eval = @import("../filter/eval.zig");
const join_lookup = @import("../join/lookup.zig");
const spawn_util = @import("../spawn.zig");
const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const types = @import("types.zig");
const TypedAnswer = @import("typed_answer.zig").TypedAnswer;
const MultiAggArgs = types.MultiAggArgs;
const WorkItem = types.WorkItem;
const BoundOutputColumn = types.BoundOutputColumn;
const GroupColType = types.GroupColType;
const plan_types = @import("plan_types.zig");
const ScanPlan = plan_types.ScanPlan;
const FoldDecline = plan_types.FoldDecline;
const record_workers = @import("record_workers.zig");
const ScanWorker = @import("worker_contracts.zig").Worker;
const scan_binding = @import("binding.zig");
const leafSchemaElem = scan_binding.leafSchemaElem;
const scan_count_cut = @import("count_cut.zig");
const MergedSlot = scan_count_cut.MergedSlot;
const key_decode = @import("key_decode.zig");
const KeyType = key_decode.KeyType;
const keyTypeFromExpr = key_decode.keyTypeFromExpr;
const owner_support = @import("owner_support.zig");
const outputNamesBytes = owner_support.outputNamesBytes;
const freeOwnedAccumulatorStrings = @import("owned_merge.zig").freeOwnedAccumulatorStrings;
const sortSlotsByFirst = @import("slot_sort.zig").sortSlotsByFirst;
const scan_rows = @import("rows.zig");
const RowSource = scan_rows.RowSource;
const buildGroupRows = scan_rows.buildGroupRows;
const buildGroupColumns = scan_rows.buildGroupColumns;
const answerBytesParallel = scan_rows.answerBytesParallel;
const scan_output = @import("output.zig");
const AggOutput = scan_output.AggOutput;
const output_values = @import("output_values.zig");
const AggValue = output_values.AggValue;
const orderByKey = output_values.orderByKey;
const scan_result = @import("result.zig");
const Timings = scan_result.Timings;
const MultiAggResult = scan_result.MultiAggResult;
const position_counts = @import("position_counts.zig");
const ndv = @import("../ndv.zig");
const agg_coded = @import("../expr/agg_coded.zig");
const column_mod = @import("../parquet/column.zig");

const max_calls = 16;
/// Integer lanes: two in the fast entries, up to eight in the general one (`NumSpec`'s `n`).
const max_fast_lanes = 8;
const max_f64_values = 8;
const max_parts = 512;
const min_parts = 64;
/// DOUBLE partials carry Neumaier sums whose bits depend on which rows pre-aggregate together, so the DOUBLE local
/// table keeps one capacity on every host. Exact integer lanes size theirs from the cache (`cachedLocalCap`).
const canonical_local_cap = 2048;
const max_local_cap: usize = 16384;
/// Promote `L2 / 4` to `max_local_cap` only when estimated groups need the bigger table and fit within 3/4 load.
const large_table_max_groups: u64 = max_local_cap * 3 / 4;
const merge_init_slots = 32768;
const max_pushdown_keep = 4096;
const fast_row_limit: u64 = 1 << 31;
const slab_bytes: usize = 64 << 10;
const max_slab_bytes: usize = 2 << 20;
const min_merge_slots: usize = 64;
const probe_init_slots: usize = 1024;
const tagged_slots_max: usize = 1 << 24;
const slot_idx_mask: u32 = (1 << 24) - 1;

inline fn slotTag(h: u64) u32 {
    // Partition routing consumes the top bits (>= 55 for max_parts = 512) and slot indexing
    // consumes the low bits (< 24 when tagged). Bits 40..47 are independent of both.
    return @as(u32, @truncate((h >> 40) & 0xFF)) << 24;
}

fn mergeSlotsForGroups(groups: usize) usize {
    const floored = @max(min_merge_slots, groups *| 2);
    return std.math.ceilPowerOfTwo(usize, floored) catch std.math.floorPowerOfTwo(usize, std.math.maxInt(usize));
}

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

pub const LaneOp = enum {
    count_star,
    count_val,
    sum_i,
    avg_i,
    sum_d,
    avg_d,
    sum_f,
    avg_f,
    min_i,
    max_i,
    min_f,
    max_f,
};

/// How a lane of the general entry (`NumSpec`) folds: a sum, or a max. A MIN folds `~v`, which reverses order and
/// never overflows; a DOUBLE folds its order-preserving bits (`orderedF64`).
pub const LaneKind = enum { sum, max, min };

/// One GROUP BY key as the fold holds it: 64 bits. `column` says what a row's bits are read from, `value` makes the
/// key of them again.
pub const KeyImage = union(enum) {
    /// INT32, INT64, BOOLEAN: the value. FLOAT, DOUBLE: canonical DOUBLE bits (`canonFloatBits`).
    leaf: expr_ast.ColRef,
    /// DECIMAL stored as INT32 or INT64: its unscaled integer. A column has one scale, so equal integers are equal
    /// values and their order is the values'.
    unscaled: expr_ast.ColRef,

    /// Null for a key that has no such image; nothing else decides it.
    fn of(key: expr_ast.Expr) ?KeyImage {
        if (key != .col_ref) return null;
        const c = key.col_ref;
        return switch (c.expr_type) {
            .i64, .f64 => switch (c.physical_type) {
                .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN => .{ .leaf = c },
                else => null,
            },
            .dec => switch (c.physical_type) {
                .INT32, .INT64 => .{ .unscaled = c },
                else => null,
            },
            .str => null,
        };
    }

    fn col(k: KeyImage) expr_ast.ColRef {
        return switch (k) {
            .leaf, .unscaled => |c| c,
        };
    }

    /// The batch column whose rows are the key's bits (`readNumericKeyBits`).
    fn column(k: KeyImage, view: *const eval.Batch, lookup: []const ?usize) !eval.Batch.Column {
        const decoded = try validateBatchCol(view, lookup, k.col().col_idx, true);
        return switch (k) {
            .leaf => decoded,
            .unscaled => unscaledColumn(decoded, view.num_rows),
        };
    }

    fn value(k: KeyImage, bits: u64) AggValue {
        return switch (k) {
            .leaf => |c| if (c.expr_type == .f64)
                .{ .f = @bitCast(bits) }
            else if (c.unsigned_64)
                .{ .i = bits }
            else
                .{ .i = @as(i64, @bitCast(bits)) },
            .unscaled => |c| .{ .dec = .{ .v = @as(i64, @bitCast(bits)), .spec = c.dec.? } },
        };
    }

    /// The bytes of a value of the key in the answer, after its presence byte (`expr_agg.serializeRowKey`).
    fn valueBytes(k: KeyImage) usize {
        return switch (k) {
            .leaf => 8,
            .unscaled => 16,
        };
    }

    fn write(k: KeyImage, bits: u64, dst: []u8) void {
        switch (k) {
            .leaf => std.mem.writeInt(u64, dst[0..8], bits, .little),
            .unscaled => std.mem.writeInt(i128, dst[0..16], @as(i64, @bitCast(bits)), .little),
        }
    }
};

pub const KeyMeta = struct {
    image: KeyImage,
    nullable: bool,
};

/// How a query's keys sit in one entry.
pub const Keys = union(enum) {
    /// One or two keys, a u64 and a NULL bit each.
    each: []const KeyMeta,
    /// Two INT32 keys that are never NULL, in one u64.
    pair_i32: []const KeyMeta,
    /// One string key, NULL-able (`StrKey`).
    str: expr_ast.ColRef,
    /// Two keys: one numeric (`KeyMeta`) and one string (`ColRef`), in either order (`num_first`).
    num_str: struct { num: KeyMeta, str: expr_ast.ColRef, num_first: bool },

    /// The keys held as 64-bit images: none for a string.
    fn images(k: Keys) []const KeyMeta {
        return switch (k) {
            .each, .pair_i32 => |ks| ks,
            .str, .num_str => &.{},
        };
    }

    fn two(k: Keys) bool {
        return k == .each and k.each.len == 2;
    }
};

const ValueSource = union(enum) {
    col: usize, // real leaf column index into schema/batch; NEVER a sentinel index
    expr: expr_ast.Expr,
};

const ValueMeta = struct {
    source: ValueSource,
    physical_type: schema.Type,
    expr_type: expr_ast.Type,
    unsigned_64: bool = false,
    unsigned_32: bool = false,
    dec: ?expr_ast.Dec = null,
    nullable: bool = true,
    temporal: ?expr_ast.Temporal = null,
};

const LaneTarget = union(enum) {
    group_count,
    /// `count(*) FILTER (WHERE p)`: counts active rows in `present[i]` with zero column reads.
    filtered_count,
    general_lane: struct { kind: LaneKind, nullable: bool },
    f64_value,
};

const CallSpec = struct {
    op: LaneOp,
    val: ?ValueMeta,
    filter: ?*const filter_ast.Filter,
    target: LaneTarget,
};

pub const CallSlot = union(enum) {
    group_count,
    general_lane: u8,
    f64_value: u3,
};

pub const CallMeta = struct {
    op: LaneOp,
    slot: CallSlot,
};

pub const Layout = struct {
    keys: Keys,
    calls: []const CallMeta,
    calls_raw: []const expr_agg.AggCall,
    /// The bytes of a group's keys in the answer where every group's are one width (`expr_agg.fixedGroupStride`),
    /// a NULL key padded to it; else 0, and they are framed as `expr_agg.serializeRowKey` frames them.
    key_stride_fixed: u8,
    rows: usize,
    fast_lanes: u8,
    /// Value source per integer/general lane (`null` iff `filtered_count` for `i < fast_lanes`).
    lane_values: [max_fast_lanes]?ValueMeta = @splat(null),
    lane_filters: [max_fast_lanes]?*const filter_ast.Filter = @splat(null),
    /// The DOUBLE entry's values and per-slot filters: up to eight columns/expressions (`F64Entry`'s `nv`).
    f64_values: [max_f64_values]?ValueMeta = @splat(null),
    f64_filters: [max_f64_values]?*const filter_ast.Filter = @splat(null),
    f64_len: u8 = 0,
    /// Some SUM lane needs i128 (`laneIsWide`).
    wide_lanes: bool = false,
    /// A NULL-able key or value, a filtered lane, or a MIN/MAX lane: the general entry (`NumSpec`).
    general: bool = false,
    lane_kinds: [max_fast_lanes]LaneKind = @splat(.sum),
    lane_nullable: [max_fast_lanes]bool = @splat(false),
    keep_limit: ?usize,

    /// Whether the query sums DOUBLEs, in the DOUBLE entry (`F64Entry`).
    pub fn isF64(l: *const Layout) bool {
        return l.f64_len > 0;
    }
};

/// Returns `false` iff every scanned work item's chunk for `col_idx` is guaranteed null-free either by REQUIRED
/// schema (`max_def == 0`) or by corroborated Parquet footer statistics (`null_count == 0`). Missing/uncorroborated
/// statistics or any chunk with `null_count > 0` conservatively return `true`.
fn isLeafNullable(metas: []const schema.FileMetaData, work: []const WorkItem, col_idx: usize) ?bool {
    var any_optional = false;
    var walk: schema.LeafIterator = undefined;
    for (metas) |*m| {
        const leaf = m.leafAt(col_idx, &walk) orelse return null;
        if (leaf.max_rep != 0) return null;
        if (leaf.max_def != 0) any_optional = true;
    }
    if (!any_optional) return false;
    for (work) |item| {
        const meta = &metas[item.file];
        const leaf = meta.leafAt(col_idx, &walk) orelse return null;
        if (leaf.max_def == 0) continue;
        const rg = &meta.row_groups.items[item.rg];
        if (rg.num_rows == 0) continue;
        const cs = statistics.chunkStats(rg, col_idx, meta, .corroborated);
        if ((cs.null_count orelse return true) != 0) return true;
    }
    return false;
}

fn isColumnNullable(val: ValueMeta, metas: []const schema.FileMetaData, work: []const WorkItem) ?bool {
    return switch (val.source) {
        .col => |ci| isLeafNullable(metas, work, ci),
        .expr => true,
    };
}

fn chunkStats(
    val: ValueMeta,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    trust: statistics.Trust,
) statistics.ChunkStats {
    return switch (val.source) {
        .col => |ci| statistics.chunkStats(rg, ci, meta, trust),
        .expr => .{},
    };
}

/// Whether a SUM lane over `val` needs i128. `admit` holds every fold under `fast_row_limit` (2^31) rows, so INT32
/// values (UINT32 included) sum below 2^63 in i64 and INT64 values, DECIMAL(10..18) included, below 2^95 in i128.
/// INT64 and narrow FLBA DECIMAL keep i64 where corroborated footers bound the sum; an understated footer costs a
/// checked-add rerun on i128 lanes (`run`), never a wrong sum. Expressions start narrow and never read footer stats.
fn laneIsWide(metas: []const schema.FileMetaData, work: []const WorkItem, val: ValueMeta) bool {
    const ci = switch (val.source) {
        .expr => return false,
        .col => |ci| ci,
    };
    if (val.physical_type == .INT32) return false;
    if (val.physical_type == .FIXED_LEN_BYTE_ARRAY) {
        const dec = val.dec orelse return true;
        if (dec.precision > 18) return true;
        var total: u128 = 0;
        for (work) |item| {
            const meta = &metas[item.file];
            const elem = metadata.leafSchemaElement(meta, ci) orelse return true;
            const kind = decimal_mod.kindFromSchema(&elem) orelse return true;
            const rg = &meta.row_groups.items[item.rg];
            const b = chunkStats(val, rg, meta, .corroborated).bounds orelse return true;
            const lo = decimal_mod.statToI128(b.min, kind) orelse return true;
            const hi = decimal_mod.statToI128(b.max, kind) orelse return true;
            const most: u128 = @max(@abs(lo), @abs(hi));
            total +|= @as(u128, @intCast(@max(0, rg.num_rows))) *| most;
        }
        return total > std.math.maxInt(i64);
    }
    if (val.physical_type != .INT64) return true;
    var total: u128 = 0;
    for (work) |item| {
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        const b = chunkStats(val, rg, meta, .corroborated).bounds orelse return true;
        if (b.min.len != 8 or b.max.len != 8) return true;
        const lo = std.mem.readInt(i64, b.min[0..8], .little);
        const hi = std.mem.readInt(i64, b.max[0..8], .little);
        const most: u64 = if (val.unsigned_64) @bitCast(hi) else @max(@abs(lo), @abs(hi));
        total +|= @as(u128, @intCast(@max(0, rg.num_rows))) * most;
    }
    return total > std.math.maxInt(i64);
}

/// A DECIMAL stored wider than 64 bits (or computed by an expression) sums in i128 when rows * 10^precision fits.
fn decimalSumFits(val: ValueMeta, rows: u64) bool {
    switch (val.source) {
        .col => if (val.physical_type == .INT32 or val.physical_type == .INT64) return true,
        .expr => {},
    }
    const limit = std.math.powi(u128, 10, (val.dec orelse return false).precision) catch return false;
    return (std.math.mul(u128, rows, limit) catch return false) <= std.math.maxInt(i128);
}

fn isTimeElement(elem: schema.SchemaElement) bool {
    if (elem.converted_type) |ct| {
        if (ct == .TIME_MILLIS or ct == .TIME_MICROS) return true;
    }
    if (elem.logical_type) |lt| {
        if (lt == .TIME) return true;
    }
    return false;
}

fn exprAllCols(
    e: expr_ast.Expr,
    ctx: anytype,
    comptime colFn: fn (@TypeOf(ctx), expr_ast.ColRef) bool,
    comptime walk_case_cond: bool,
) bool {
    return switch (e) {
        .literal => true,
        .col_ref => |c| colFn(ctx, c),
        .binop => |b| exprAllCols(b.left.*, ctx, colFn, walk_case_cond) and
            exprAllCols(b.right.*, ctx, colFn, walk_case_cond),
        .call => |c| for (c.args) |arg| {
            if (!exprAllCols(arg.*, ctx, colFn, walk_case_cond)) break false;
        } else true,
        .case_ => |c| blk: {
            for (c.whens) |w| {
                if (walk_case_cond and !filterAllCols(w.cond, ctx, colFn)) break :blk false;
                if (w.then) |t| if (!exprAllCols(t.*, ctx, colFn, walk_case_cond)) break :blk false;
            }
            if (c.else_) |x| if (!exprAllCols(x.*, ctx, colFn, walk_case_cond)) break :blk false;
            break :blk true;
        },
    };
}

fn filterAllCols(
    f: filter_ast.Filter,
    ctx: anytype,
    comptime colFn: fn (@TypeOf(ctx), expr_ast.ColRef) bool,
) bool {
    return switch (f) {
        .and_filter, .or_filter => |c| for (c.children) |child| {
            if (!filterAllCols(child, ctx, colFn)) break false;
        } else true,
        .lookup => false,
        .expr => |e| exprAllCols(e.left.*, ctx, colFn, true) and exprAllCols(e.right.*, ctx, colFn, true),
        .expr_like => |m| exprAllCols(m.expr.*, ctx, colFn, true),
        .expr_in => |e| exprAllCols(e.expr.*, ctx, colFn, true),
        .expr_null_check => |m| exprAllCols(m.expr.*, ctx, colFn, true),
        inline else => |leaf| colFn(ctx, .{
            .col_idx = leaf.col_idx,
            .physical_type = undefined,
            .expr_type = undefined,
        }),
    };
}

fn noFetchCol(_: void, c: expr_ast.ColRef) bool {
    return c.fetch == null;
}

fn noUnsignedCol(_: void, c: expr_ast.ColRef) bool {
    return !c.unsigned_64 and !c.unsigned_32;
}

fn valueMetaOf(
    arg: expr_ast.Expr,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
) ?ValueMeta {
    switch (arg) {
        .col_ref => |c| {
            if (c.fetch != null) return null;
            if (c.physical_type == .INT96) return null;
            for (metas) |*m| {
                if (metadata.leafSchemaElement(m, c.col_idx)) |e| if (isTimeElement(e)) return null;
            }
            var vm: ValueMeta = .{
                .source = .{ .col = c.col_idx },
                .physical_type = c.physical_type,
                .expr_type = c.expr_type,
                .unsigned_64 = c.unsigned_64,
                .unsigned_32 = c.unsigned_32,
                .dec = c.dec,
                .nullable = true,
                .temporal = c.temporal,
            };
            vm.nullable = isColumnNullable(vm, metas, work) orelse return null;
            return vm;
        },
        else => {
            if (arg.temporal() != null) return null;
            if (!exprAllCols(arg, {}, noFetchCol, true)) return null;
            const et = arg.typeOf();
            const phys: schema.Type = switch (et) {
                .i64 => .INT64,
                .f64 => .DOUBLE,
                .dec => .INT64,
                .str => return null,
            };
            const dec: ?expr_ast.Dec = if (et == .dec) (arg.decSpec() orelse return null) else null;
            return .{
                .source = .{ .expr = arg },
                .physical_type = phys,
                .expr_type = et,
                .dec = dec,
                .nullable = true,
            };
        },
    }
}

const FilterAdmitCtx = struct {
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    pubs: []const *const join_lookup.Join,

    fn col(ctx: @This(), c: expr_ast.ColRef) bool {
        if (c.fetch != null) return false;
        const ci = c.col_idx;
        for (ctx.pubs) |j| if (j.virtualPayload(ci) != null) return false;
        var walk: schema.LeafIterator = undefined;
        for (ctx.metas) |*m| {
            const leaf = m.leafAt(ci, &walk) orelse return false;
            if (leaf.max_rep != 0) return false;
        }
        for (ctx.work) |item| {
            if (ci >= item.columns.read.len or !item.columns.read[ci]) return false;
            if (ci >= item.columns.consumed.len or !item.columns.consumed[ci]) return false;
        }
        return true;
    }
};

/// Pure single-call classification: validates the function allowlist, FILTER predicate columns,
/// value metadata, type compatibility, and lane assignment before lane packing.
fn classifyCall(
    call: *const expr_agg.AggCall,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    pubs: []const *const join_lookup.Join,
    tally_rows: u64,
    wants_f64: bool,
) ?CallSpec {
    switch (call.func) {
        .count, .sum, .avg, .min, .max => {},
        else => return null,
    }
    if (call.state or call.offset != 0 or call.as_date) return null;
    const filter_ptr: ?*const filter_ast.Filter = if (call.where != null) blk: {
        const fctx: FilterAdmitCtx = .{ .metas = metas, .work = work, .pubs = pubs };
        if (!filterAllCols(call.where.?, fctx, FilterAdmitCtx.col)) return null;
        break :blk &call.where.?;
    } else null;

    const arg = call.arg orelse {
        if (call.func != .count) return null;
        return .{
            .op = .count_star,
            .val = null,
            .filter = filter_ptr,
            .target = if (filter_ptr != null) .filtered_count else .group_count,
        };
    };

    const val = valueMetaOf(arg, metas, work) orelse return null;
    // V1: decline unsigned columns ONLY under FILTER; unfiltered unsigned routes remain untouched.
    if (filter_ptr != null and !exprAllCols(arg, {}, noUnsignedCol, false)) return null;

    const op: LaneOp = switch (call.func) {
        .count => .count_val,
        .sum => if (call.result == .i64 and val.expr_type == .i64 and val.temporal == null and val.dec == null and
            (val.physical_type == .INT32 or val.physical_type == .INT64))
            .sum_i
        else if (call.result == .dec and val.expr_type == .dec and val.dec != null)
            .sum_d
        else if (call.result == .f64 and val.expr_type == .f64 and
            (val.physical_type == .DOUBLE or val.physical_type == .FLOAT))
            .sum_f
        else
            return null,
        .avg => if (val.expr_type == .i64 and val.temporal == null and val.dec == null and
            (val.physical_type == .INT32 or val.physical_type == .INT64))
            .avg_i
        else if (call.result == .avg_dec and val.expr_type == .dec and val.dec != null)
            .avg_d
        else if (val.expr_type == .f64 and
            (val.physical_type == .DOUBLE or val.physical_type == .FLOAT))
            .avg_f
        else
            return null,
        .min, .max => switch (val.physical_type) {
            .DOUBLE, .FLOAT => if (val.expr_type != .f64) return null else if (call.func == .min) .min_f else .max_f,
            .INT32, .INT64 => if (val.expr_type != .i64 or val.unsigned_64)
                return null
            else if (call.func == .min)
                .min_i
            else
                .max_i,
            else => return null,
        },
        else => unreachable,
    };

    if (op == .sum_d or op == .avg_d) {
        if (!decimalSumFits(val, tally_rows)) return null;
        switch (val.physical_type) {
            .INT32, .INT64, .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY => {},
            else => return null,
        }
    }

    const eff_nullable = val.nullable or filter_ptr != null;
    if (op == .count_val and eff_nullable) {
        if (val.physical_type != .INT32 and val.physical_type != .INT64 and
            val.physical_type != .DOUBLE and val.physical_type != .FLOAT)
        {
            return null;
        }
    }

    const target: LaneTarget = switch (op) {
        .sum_f, .avg_f => .f64_value,
        .count_val => if (!eff_nullable)
            .group_count
        else if (wants_f64 and val.expr_type == .f64 and (val.physical_type == .DOUBLE or val.physical_type == .FLOAT))
            .f64_value
        else
            .{ .general_lane = .{ .kind = .max, .nullable = eff_nullable } },
        .sum_i, .avg_i, .sum_d, .avg_d => .{ .general_lane = .{ .kind = .sum, .nullable = eff_nullable } },
        .min_i, .min_f => .{ .general_lane = .{ .kind = .min, .nullable = true } },
        .max_i, .max_f => .{ .general_lane = .{ .kind = .max, .nullable = true } },
        .count_star => unreachable,
    };

    return .{
        .op = op,
        .val = val,
        .filter = filter_ptr,
        .target = target,
    };
}

/// The physical type that holds the key column `c` as every file stores it, or null where no one type does. The files
/// agree on its type by now (`column_types`), but not on how they store a DECIMAL, or a column that holds only NULLs.
fn keyStorage(metas: []const schema.FileMetaData, c: expr_ast.ColRef) ?schema.Type {
    var held = c.physical_type;
    var walk: schema.LeafIterator = undefined;
    for (metas) |*m| {
        const stored = (m.leafAt(c.col_idx, &walk) orelse return null).element.type orelse return null;
        if (stored == c.physical_type) continue;
        for ([_]schema.Type{ stored, c.physical_type }) |t| if (t != .INT32 and t != .INT64) return null;
        held = .INT64;
    }
    return held;
}

/// How the fold holds the GROUP BY keys `exprs` over `rows` rows, or null where it cannot.
fn keysOf(
    arena: Allocator,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    exprs: []const expr_ast.Expr,
    rows: u64,
) !?Keys {
    if (exprs.len == 1 and exprs[0] == .col_ref) {
        const c = exprs[0].col_ref;
        if (c.expr_type == .str and c.physical_type == .BYTE_ARRAY) {
            if (keyStorage(metas, c) == null) return null;
            return if (isLeafNullable(metas, work, c.col_idx) == null) null else .{ .str = c };
        }
    }
    if (exprs.len == 0 or exprs.len > 2) return null;
    if (exprs.len == 2) {
        const strCol = struct {
            fn f(e: expr_ast.Expr) ?expr_ast.ColRef {
                if (e != .col_ref) return null;
                const c = e.col_ref;
                return if (c.expr_type == .str and c.physical_type == .BYTE_ARRAY) c else null;
            }
        }.f;
        const s0 = strCol(exprs[0]);
        const s1 = strCol(exprs[1]);
        if ((s0 != null) != (s1 != null)) {
            // Two NULL bits leave 30 bits of row ordinal (`ordMask`).
            if (rows >= 1 << 30) return null;
            const num_first = s1 != null;
            const num_e = if (num_first) exprs[0] else exprs[1];
            const str_c = if (num_first) s1.? else s0.?;
            const image = KeyImage.of(num_e) orelse return null;
            if (keyStorage(metas, image.col()) == null) return null;
            if (keyStorage(metas, str_c) == null) return null;
            const num_null = isLeafNullable(metas, work, image.col().col_idx) orelse return null;
            if (isLeafNullable(metas, work, str_c.col_idx) == null) return null;
            return .{ .num_str = .{ .num = .{ .image = image, .nullable = num_null }, .str = str_c, .num_first = num_first } };
        }
    }
    const keys = try arena.alloc(KeyMeta, exprs.len);
    var pair_i32 = exprs.len == 2;
    for (exprs, keys) |e, *km| {
        const image = KeyImage.of(e) orelse return null;
        const stored = keyStorage(metas, image.col()) orelse return null;
        const nullable = isLeafNullable(metas, work, image.col().col_idx) orelse return null;
        km.* = .{ .image = image, .nullable = nullable };
        if (nullable or stored != .INT32) pair_i32 = false;
    }
    if (pair_i32) return .{ .pair_i32 = keys };
    // Two NULL bits leave 30 bits of row ordinal (`ordMask`).
    if (keys.len == 2 and rows >= 1 << 30) return null;
    return .{ .each = keys };
}

/// Admit queries whose keys (`keysOf`) and aggregates can be folded directly from decoded batches.
pub fn admit(
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
) !?Layout {
    if (work.len == 0 or args.result_order.repeat != null) return null;
    if (args.start_reads != null and args.taken == null) return null;
    // HAVING and ORDER BY ... LIMIT over post-aggregate expressions evaluate in Phase 2 (`PostPlan`),
    // using the unmasked `post_order` while keeping `result_order` masked for every other strategy.
    const bound_layout = args.bound_aggregate.layout;
    const post_order: ?expr_ast.ResultOrder = if (args.result_order.post) blk: {
        const po = args.post_order orelse if (bound_layout) |lay| lay.semantic_order else return null;
        const sc = args.select_cols orelse if (bound_layout) |lay| lay.select_cols else return null;
        if (sc.len + po.hidden.len > result_program.max_post_cols) return null;
        break :blk po;
    } else null;
    // Group-joins fold inside `GroupJoin` and overwrite `group_rows`; decline cleanly so `GroupJoin` answers once.
    if (join_lookup.ofFilter(plan.query.filter)) |j| if (j.group != null) return null;
    for (args.inputs) |in| if (!in.rescannable()) return null;
    for (work) |item| if (item.subgroup != null or item.position != null) return null;

    var tally: position_counts.Tally = .{};
    for (work) |item| {
        if (!tally.add(metas[item.file].row_groups.items[item.rg].num_rows)) return null;
    }

    if (calls.len > max_calls) return null;

    const outputs = outputs_opt orelse return null;
    for (outputs) |out| if (out.derived != null) return null;
    const order = post_order orelse args.result_order;
    const order_width = if (post_order) |po| (args.select_cols orelse bound_layout.?.select_cols).len + po.hidden.len else outputs.len;
    if (order.having) |h| if (!havingInBounds(h.*, order_width)) return null;
    var keep_limit: ?usize = null;
    if (if (order.limit) |lim| order.offset +| lim else order.having_keep) |keep_u64| {
        // Past a small keep, a cut pays where it drops most rows: each merge worker holds at most 2 * keep.
        const keep_fits = keep_u64 <= max_pushdown_keep or keep_u64 *| 4 <= tally.rows;
        if (order.keys.len > 0 and keep_fits) {
            for (order.keys) |ok| if (ok.column >= order_width) return null;
            keep_limit = @intCast(keep_u64);
        }
    }

    if (tally.rows >= fast_row_limit) return null;
    const exprs = keys_opt orelse return null;
    const keys = (try keysOf(arena, metas, work, exprs, tally.rows)) orelse return null;

    // A DOUBLE sum or average puts the query in the DOUBLE entry, where every other call takes a general lane.
    const wants_f64 = for (calls) |call| {
        if ((call.func == .sum or call.func == .avg) and call.arg != null and call.arg.?.typeOf() == .f64) break true;
    } else false;
    // The fold adds DOUBLEs partial by partial, the general grouping row by row, and partials can pass the largest
    // DOUBLE where the rows' own order does not. Only a plain column's sums are the fold's.
    if (wants_f64) {
        for (keys.images()) |km| if (km.image != .leaf) return null;
        if (keys == .num_str and keys.num_str.num.image != .leaf) return null;
    }

    const pubs = try join_lookup.publishers(arena, plan.query.filter);
    const specs = try arena.alloc(CallSpec, calls.len);
    for (calls, specs) |*call, *sp| {
        sp.* = classifyCall(call, metas, work, pubs, tally.rows, wants_f64) orelse return null;
    }

    const call_metas = try arena.alloc(CallMeta, calls.len);
    var fast_lanes: u8 = 0;
    var lane_values: [max_fast_lanes]?ValueMeta = @splat(null);
    var lane_filters: [max_fast_lanes]?*const filter_ast.Filter = @splat(null);
    var lane_kinds: [max_fast_lanes]LaneKind = @splat(.sum);
    var lane_nullable: [max_fast_lanes]bool = @splat(false);

    var f64_len: u8 = 0;
    var f64_values: [max_f64_values]?ValueMeta = @splat(null);
    var f64_filters: [max_f64_values]?*const filter_ast.Filter = @splat(null);

    // `IntSpec`'s entry holds one u64 and no NULL bit.
    var general = keys == .str or keys == .num_str or keys.two() or (keys == .each and keys.each[0].nullable);
    for (specs, call_metas) |spec, *cm| {
        const slot: CallSlot = switch (spec.target) {
            .group_count => .group_count,
            .f64_value => blk: {
                const val = spec.val.?;
                var vi_found: ?u3 = null;
                if (spec.filter == null and val.source == .col) {
                    for (0..f64_len) |vi| {
                        if (f64_filters[vi] != null) continue;
                        const prev = f64_values[vi].?;
                        if (prev.source == .col and prev.source.col == val.source.col) {
                            vi_found = @intCast(vi);
                            break;
                        }
                    }
                }
                const vi: u3 = vi_found orelse blk2: {
                    if (f64_len >= max_f64_values) return null;
                    const idx: u3 = @intCast(f64_len);
                    f64_values[idx] = val;
                    f64_filters[idx] = spec.filter;
                    f64_len += 1;
                    break :blk2 idx;
                };
                break :blk .{ .f64_value = vi };
            },
            .filtered_count => blk: {
                general = true;
                if (fast_lanes >= max_fast_lanes) return null;
                const li = fast_lanes;
                lane_values[li] = null;
                lane_kinds[li] = .max;
                lane_nullable[li] = true;
                lane_filters[li] = spec.filter;
                fast_lanes += 1;
                break :blk .{ .general_lane = li };
            },
            .general_lane => |gl| blk: {
                if (gl.nullable or gl.kind != .sum or spec.filter != null) general = true;
                const val = spec.val.?;
                var li_found: ?u8 = null;
                if (spec.filter == null and val.source == .col) {
                    for (0..fast_lanes) |li| {
                        if (lane_filters[li] != null) continue;
                        const prev = lane_values[li] orelse continue;
                        if (prev.source == .col and prev.source.col == val.source.col and
                            prev.unsigned_32 == val.unsigned_32 and
                            prev.unsigned_64 == val.unsigned_64 and
                            prev.expr_type == val.expr_type and
                            (lane_kinds[li] == gl.kind or spec.op == .count_val))
                        {
                            li_found = @intCast(li);
                            break;
                        }
                    }
                }
                const li: u8 = li_found orelse blk2: {
                    if (fast_lanes >= max_fast_lanes) return null;
                    const idx = fast_lanes;
                    lane_values[idx] = val;
                    lane_kinds[idx] = gl.kind;
                    lane_nullable[idx] = gl.nullable;
                    lane_filters[idx] = spec.filter;
                    fast_lanes += 1;
                    break :blk2 idx;
                };
                break :blk .{ .general_lane = li };
            },
        };
        cm.* = .{
            .op = spec.op,
            .slot = slot,
        };
    }

    if (wants_f64 and f64_len == 0) return null;
    const wide_lanes = args.direct_fold_wide or for (0..fast_lanes) |li| {
        if (lane_kinds[li] == .sum) if (lane_values[li]) |val| {
            if (laneIsWide(metas, work, val)) break true;
        };
    } else false;
    // The general entry holds i64 lanes only, as do the DOUBLE entry's.
    // Past two lanes only the general entry folds them (`NumSpec`'s eight).
    if (fast_lanes > 2) general = true;
    if ((if (wants_f64) fast_lanes > 0 else general) and wide_lanes) return null;

    return .{
        .keys = keys,
        .calls = call_metas,
        .calls_raw = calls,
        .key_stride_fixed = expr_agg.fixedGroupStride(exprs) orelse 0,
        .rows = tally.rows,
        .fast_lanes = fast_lanes,
        .lane_values = lane_values,
        .lane_filters = lane_filters,
        .f64_values = if (wants_f64) f64_values else @splat(null),
        .f64_filters = if (wants_f64) f64_filters else @splat(null),
        .f64_len = if (wants_f64) f64_len else 0,
        .wide_lanes = wide_lanes,
        .general = !wants_f64 and general,
        .lane_kinds = lane_kinds,
        .lane_nullable = lane_nullable,
        .keep_limit = keep_limit,
    };
}

inline fn mix64(k: u64) u64 {
    var x = k;
    x ^= x >> 30;
    x *%= 0xbf58476d1ce4e5b9;
    x ^= x >> 27;
    x *%= 0x94d049bb133111eb;
    x ^= x >> 31;
    return x;
}

inline fn packTwoI32(a: i32, b: i32) u64 {
    return @as(u64, @as(u32, @bitCast(a))) | (@as(u64, @as(u32, @bitCast(b))) << 32);
}

inline fn unpackTwoI32(packed_key: u64, idx: usize, unsigned_32: bool) i64 {
    const bits: u32 = if (idx == 0)
        @truncate(packed_key)
    else
        @truncate(packed_key >> 32);
    return if (unsigned_32) @as(i64, bits) else @as(i32, @bitCast(bits));
}

inline fn hashF64Key(key: u64, key_is_null: bool) u64 {
    return mix64(key ^ (@as(u64, @intFromBool(key_is_null)) *% 0x9e3779b97f4a7c15));
}

/// Neumaier compensated f64 accumulator: shared canonical implementation (`expr_agg.F64Sum`), deterministic under
/// fixed work-item + sub-chunk order across arbitrary `-j` worker counts while mitigating catastrophic cancellation.
pub const F64Sum = expr_agg.F64Sum;

fn FastEntry(comptime Lane: type, comptime n_lanes: usize) type {
    return extern struct {
        key: u64,
        first: u32,
        count: u32,
        lanes: [n_lanes]Lane,
    };
}

/// `nv` DOUBLE values per group, each its own count and Neumaier sum; one value keeps the 40-byte entry. A query
/// that mixes other calls with them keeps those in `nl` general lanes (`GeneralLanes`); a DOUBLE-only one has none.
fn F64Entry(comptime K: type, comptime nv: comptime_int, comptime nl: comptime_int) type {
    return extern struct {
        key: K,
        first_and_null: u32,
        count: u32,
        agg_count: [nv]u32,
        _pad: [nv % 2]u32 = @splat(0),
        fsum: [nv]F64Sum,
        lanes: [nl]i64 = @splat(0),
        present: [nl]u32 = @splat(0),
    };
}
const FastF64Entry = F64Entry([1]u64, 1, 0);

/// A string key: up to `inline_str_bytes` bytes in place, else a pointer to its bytes: the batch's while a row is
/// built, then its copy in the worker's slab pool once an entry keeps it (`ownKey`). The copies live until Phase 2
/// has written the answer's keys (`spills`). `hash` saves rehashing a spilled key at every probe.
const inline_str_bytes = 24;
const StrKey = extern struct {
    bytes: [inline_str_bytes]u8,
    len: u32,
    hash: u32,

    fn of(s: []const u8) StrKey {
        var k: StrKey = .{ .bytes = @splat(0), .len = @intCast(s.len), .hash = @truncate(std.hash.Wyhash.hash(0, s)) };
        if (s.len <= inline_str_bytes) @memcpy(k.bytes[0..s.len], s) else k.setPtr(s.ptr);
        return k;
    }
    fn setPtr(k: *StrKey, p: [*]const u8) void {
        std.mem.writeInt(usize, k.bytes[0..@sizeOf(usize)], @intFromPtr(p), .little);
    }
    fn slice(k: *const StrKey) []const u8 {
        if (k.len <= inline_str_bytes) return k.bytes[0..k.len];
        const p: [*]const u8 = @ptrFromInt(std.mem.readInt(usize, k.bytes[0..@sizeOf(usize)], .little));
        return p[0..k.len];
    }
    fn eql(a: *const StrKey, b: *const StrKey) bool {
        if (a.hash != b.hash or a.len != b.len) return false;
        if (a.len <= inline_str_bytes) return std.mem.eql(u8, &a.bytes, &b.bytes);
        return std.mem.eql(u8, a.slice(), b.slice());
    }
};

const NumStrKey = extern struct {
    num: u64,
    str: StrKey,
};

fn keyCount(comptime K: type) usize {
    return if (K == StrKey) 1 else if (K == NumStrKey) 2 else @typeInfo(K).array.len;
}

/// The NULL-able keys of the general and DOUBLE entries: key `i`'s NULL bit is bit `31 - i` of `first_and_null`
/// (one key: bit 31), the rest the first row's ordinal (`admit` keeps two-key folds under 2^30 rows).
/// For `NumStrKey`, bit 31 tracks the numeric key's NULL and bit 30 the string key's NULL regardless of query order.
fn ordMask(comptime n_keys: usize) u32 {
    return (@as(u32, 1) << (32 - n_keys)) - 1;
}
inline fn firstOf(e: anytype) u32 {
    return e.first_and_null & ordMask(comptime keyCount(@TypeOf(e.key)));
}
inline fn keyNull(e: anytype, i: usize) bool {
    const bit: u5 = if (comptime keyCount(@TypeOf(e.key)) == 1) 31 else @intCast(31 - i);
    return (e.first_and_null >> bit) & 1 != 0;
}
inline fn packKeys(comptime K: type, keys: anytype, ord: u32) struct { K, u32 } {
    const null_bit: u32 = 1 << 31;
    if (K == StrKey) {
        return .{ StrKey.of(keys orelse ""), ord | if (keys == null) null_bit else 0 };
    } else if (K == NumStrKey) {
        var first = ord;
        if (keys.num == null) first |= null_bit;
        if (keys.str == null) first |= null_bit >> 1;
        return .{ .{ .num = keys.num orelse 0, .str = StrKey.of(keys.str orelse "") }, first };
    } else {
        const ks: [keyCount(K)]?u64 = if (comptime keyCount(K) == 1) .{keys} else keys;
        var vals: K = undefined;
        var first = ord;
        inline for (ks, &vals, 0..) |k, *v, i| {
            v.* = k orelse 0;
            if (k == null) first |= null_bit >> i;
        }
        return .{ vals, first };
    }
}
inline fn keysHash(e: anytype) u64 {
    const n_keys = comptime keyCount(@TypeOf(e.key));
    const nulls = e.first_and_null & ~ordMask(n_keys);
    if (@TypeOf(e.key) == StrKey)
        return mix64(e.key.hash ^ @as(u64, nulls))
    else if (@TypeOf(e.key) == NumStrKey)
        return mix64(e.key.num ^ mix64(e.key.str.hash ^ @as(u64, nulls)))
    else if (n_keys == 1)
        return hashF64Key(e.key[0], nulls != 0)
    else
        return mix64(e.key[0] ^ mix64(e.key[1] ^ nulls));
}
inline fn sameKeys(a: anytype, b: anytype) bool {
    const m = ~ordMask(comptime keyCount(@TypeOf(a.key)));
    if ((a.first_and_null & m) != (b.first_and_null & m)) return false;
    if (@TypeOf(a.key) == StrKey) return a.key.eql(&b.key);
    if (@TypeOf(a.key) == NumStrKey) return a.key.num == b.key.num and a.key.str.eql(&b.key.str);
    return std.mem.eql(u64, &a.key, &b.key);
}

/// An entry's key as one it keeps: a spilled string's bytes copied out of the batch into the worker's slab pool.
inline fn ownKey(pool: *SlabPool, e: anytype) !void {
    if (@TypeOf(e.key) == StrKey) {
        if (e.key.len > inline_str_bytes) {
            const copy = try pool.allocSlice(u8, e.key.len);
            @memcpy(copy, e.key.slice());
            e.key.setPtr(copy.ptr);
        }
    } else if (@TypeOf(e.key) == NumStrKey) {
        if (e.key.str.len > inline_str_bytes) {
            const copy = try pool.allocSlice(u8, e.key.str.len);
            @memcpy(copy, e.key.str.slice());
            e.key.str.setPtr(copy.ptr);
        }
    }
}

comptime {
    std.debug.assert(@sizeOf(FastEntry(i64, 2)) == 32 and @sizeOf(FastEntry(i128, 1)) == 32);
    std.debug.assert(@sizeOf(FastF64Entry) == 40 and @sizeOf(F64Entry([2]u64, 1, 0)) == 48);
    std.debug.assert(@sizeOf(StrKey) == 32 and @sizeOf(F64Entry(StrKey, 1, 0)) == 64);
    std.debug.assert(@sizeOf(F64Entry([1]u64, 2, 0)) == 56);
}

/// Cap `SlabPool`'s step size under tight budgets so the active tail slab stays <= ~0.8% of the
/// budget while unconstrained and >=256 MiB queries keep the full 2 MiB step size.
fn slabMaxBytes(budget_limit: usize) usize {
    return @min(max_slab_bytes, std.math.floorPowerOfTwo(usize, @max(slab_bytes, budget_limit / 128)));
}

fn slabStepBytes(total: u64, max_slab: u64) u64 {
    return @min(max_slab, std.math.floorPowerOfTwo(u64, @max(@as(u64, slab_bytes), total / 32)));
}

/// Upper bound on extra `SlabPool` bytes drawn across `workers` pools for `payload_bytes` of `unit`-byte
/// allocations starting after `initial_bytes` per pool, covering unequal worker loads up to `max_slab`.
fn slabPoolPartialsBytes(workers: u64, initial_bytes: u64, payload_bytes: u64, unit: u64, max_slab: u64) u64 {
    if (payload_bytes == 0) return 0;
    var total = initial_bytes;
    var need = std.math.divCeil(u64, payload_bytes, workers) catch unreachable;
    var s = slabStepBytes(total, max_slab);
    while (need > 0) {
        const usable = if (s >= unit) (s / unit) * unit else unit;
        const slab_len = @max(s, unit);
        const full_slabs = std.math.divCeil(u64, need, usable) catch unreachable;
        if (s >= max_slab) {
            total +|= full_slabs *| slab_len;
            break;
        }
        const take = @min(full_slabs, std.math.divCeil(u64, s *| 64 - total, slab_len) catch unreachable);
        total +|= take *| slab_len;
        need -|= take *| usable;
        s = @min(max_slab, s *| 2);
    }
    const tail = if (workers == 1)
        slabStepBytes(total, max_slab)
    else
        @min(workers *| max_slab, (workers - 1) *| slab_bytes +| @max(slab_bytes, (workers *| total) / 32));
    return workers *| (total - initial_bytes) +| tail;
}

/// Slab bump pool backed by a ledger-charged allocator: starts at 64 KiB and steps up by powers of two
/// to `max_slab` (up to 2 MiB) as held bytes grow, avoiding thousands of `mprotect` syscalls.
const SlabPool = struct {
    child: std.mem.Allocator,
    max_slab: usize,
    slabs: std.ArrayList([]align(16) u8) = .empty,
    cur: []align(16) u8 = &.{},
    pos: usize = 0,
    total_bytes: usize = 0,

    fn init(child: std.mem.Allocator, max_slab: usize) SlabPool {
        return .{ .child = child, .max_slab = max_slab };
    }

    fn deinit(self: *SlabPool) void {
        for (self.slabs.items) |s| self.child.free(s);
        self.slabs.deinit(self.child);
        self.cur = &.{};
        self.pos = 0;
        self.total_bytes = 0;
    }

    fn nextSlabBytes(self: *const SlabPool, min_size: usize) usize {
        return @max(min_size, @as(usize, @intCast(slabStepBytes(self.total_bytes, self.max_slab))));
    }

    fn create(self: *SlabPool, comptime T: type) !*T {
        const alignment = @alignOf(T);
        comptime std.debug.assert(alignment <= 16);
        const size = @sizeOf(T);
        const aligned_pos = std.mem.alignForward(usize, self.pos, alignment);
        if (aligned_pos + size <= self.cur.len) {
            const ptr: *T = @ptrCast(@alignCast(self.cur.ptr + aligned_pos));
            self.pos = aligned_pos + size;
            return ptr;
        }
        const need = self.nextSlabBytes(size);
        const slab = try self.child.alignedAlloc(u8, .@"16", need);
        errdefer self.child.free(slab);
        try self.slabs.append(self.child, slab);
        self.total_bytes += need;
        self.cur = slab;
        self.pos = size;
        return @ptrCast(@alignCast(slab.ptr));
    }

    fn allocSlice(self: *SlabPool, comptime T: type, len: usize) ![]T {
        const alignment = @alignOf(T);
        comptime std.debug.assert(alignment <= 16);
        const bytes = std.math.mul(usize, len, @sizeOf(T)) catch return error.OutOfMemory;
        if (bytes == 0) return &.{};
        const aligned_pos = std.mem.alignForward(usize, self.pos, alignment);
        if (aligned_pos + bytes <= self.cur.len) {
            const ptr: [*]T = @ptrCast(@alignCast(self.cur.ptr + aligned_pos));
            self.pos = aligned_pos + bytes;
            return ptr[0..len];
        }
        const need = self.nextSlabBytes(bytes);
        const slab = try self.child.alignedAlloc(u8, .@"16", need);
        errdefer self.child.free(slab);
        try self.slabs.append(self.child, slab);
        self.total_bytes += need;
        if (bytes < need) {
            self.cur = slab;
            self.pos = bytes;
        }
        const ptr: [*]T = @ptrCast(@alignCast(slab.ptr));
        return ptr[0..len];
    }
};

fn ChunkList(comptime Entry: type, comptime cap: usize) type {
    return struct {
        const Node = struct {
            next: ?*Node = null,
            len: u32 = 0,
            items: [cap]Entry = undefined,
        };

        head: ?*Node = null,
        tail: ?*Node = null,

        inline fn append(self: *@This(), pool: *SlabPool, entry: Entry) !void {
            const tail = self.tail orelse blk: {
                const n = try pool.create(Node);
                n.* = .{ .next = null, .len = 0 };
                self.head = n;
                self.tail = n;
                break :blk n;
            };
            if (tail.len < cap) {
                tail.items[tail.len] = entry;
                tail.len += 1;
                return;
            }
            const next_node = try pool.create(Node);
            next_node.* = .{ .next = null, .len = 1 };
            next_node.items[0] = entry;
            tail.next = next_node;
            self.tail = next_node;
        }
    };
}

/// Dense ordered chunk list keyed by `(item, sub)`. Because each `work_item` is claimed by at most one worker
/// and processed sequentially from first batch to last batch, breaking chunks only on `work_item` transitions
/// (or full `cap`) preserves the exact chronological partial stream within every `work_item` while achieving
/// near-100% slot density instead of wasting empty tail slots on every local-table flush.
fn OrderedChunkList(comptime Entry: type, comptime cap: usize) type {
    return struct {
        const Node = struct {
            next: ?*Node = null,
            item: u32 = 0,
            sub: u32 = 0,
            len: u32 = 0,
            items: [cap]Entry = undefined,
        };

        head: ?*Node = null,
        tail: ?*Node = null,

        inline fn appendOrdered(self: *@This(), pool: *SlabPool, entry: Entry, item: u32) !void {
            if (self.tail) |tail| {
                if (tail.item == item and tail.len < cap) {
                    tail.items[tail.len] = entry;
                    tail.len += 1;
                    return;
                }
                const next_node = try pool.create(Node);
                next_node.* = .{
                    .next = null,
                    .item = item,
                    .sub = if (tail.item == item) tail.sub + 1 else 0,
                    .len = 1,
                };
                next_node.items[0] = entry;
                tail.next = next_node;
                self.tail = next_node;
                return;
            }
            const n = try pool.create(Node);
            n.* = .{ .next = null, .item = item, .sub = 0, .len = 1 };
            n.items[0] = entry;
            self.head = n;
            self.tail = n;
        }
    };
}

/// Phase-1 per-worker state for one entry spec: a local table that folds rows in L1 and flushes the partials
/// into per-partition chunk lists for `mergePartition`.
fn WorkerState(comptime S: type) type {
    return struct {
        const W = @This();

        pool: SlabPool,
        /// Expression values for the current batch (`valueColumn`), reset per batch.
        scratch: std.heap.ArenaAllocator,
        parts: []S.Chunks = &.{},
        local_slots: []u32 = &.{},
        local: []S.Entry = &.{},
        local_len: usize = 0,
        use_local: bool = true,
        rows_since_flush: usize = 0,
        direct_rows: usize = 0,
        item_row_base: u64 = 0,
        current_item: u32 = std.math.maxInt(u32),
        pending_item: u32 = 0,
        part_shift: u6 = 55,
        partials_flushed: u64 = 0,
        entries_flushed: u64 = 0,
        deinited: bool = false,

        fn init(w: *W, child: std.mem.Allocator, n_parts: usize, max_slab: usize, est_groups: ?u64) !void {
            w.* = .{
                .pool = SlabPool.init(child, max_slab),
                .scratch = .init(child),
                .part_shift = @intCast(@min(63, 64 - @as(usize, std.math.log2_int(usize, n_parts)))),
            };
            errdefer w.pool.deinit();
            w.parts = try w.pool.allocSlice(S.Chunks, n_parts);
            @memset(w.parts, .{});
            const cap = S.localCap(max_slab, est_groups);
            w.local = try w.pool.allocSlice(S.Entry, cap);
            // Twice the entries keeps linear probing short; a power of two keeps the slot mask.
            w.local_slots = try w.pool.allocSlice(u32, 2 * cap);
            @memset(w.local_slots, 0);
        }

        fn deinit(w: *W) void {
            if (w.deinited) return;
            w.deinited = true;
            w.pool.deinit();
            w.scratch.deinit();
        }

        inline fn append(w: *W, e: *const S.Entry) !void {
            const pid: usize = @intCast((S.hash(e) >> w.part_shift) & (w.parts.len - 1));
            try S.append(&w.parts[pid], &w.pool, e.*, w.current_item);
        }

        fn flush(w: *W) !void {
            if (w.local_len == 0) return;
            w.partials_flushed += 1;
            w.entries_flushed += w.local_len;
            for (w.local[0..w.local_len]) |*e| try w.append(e);
            // If local aggregation reduced rows by < 1.33x, bypass probing for the current high-cardinality stretch.
            if (w.rows_since_flush < w.local_len + (w.local_len >> 2)) {
                w.use_local = false;
                w.direct_rows = 0;
            }
            w.local_len = 0;
            w.rows_since_flush = 0;
            @memset(w.local_slots, 0);
        }

        /// Folds one row's entry into the local table, or, while probing is bypassed, appends it to its partition.
        inline fn push(w: *W, row_in: S.Entry) !void {
            var row = row_in;
            if (!w.use_local) {
                if (w.direct_rows == 0) w.partials_flushed += 1;
                w.direct_rows += row.count;
                w.entries_flushed += 1;
                try ownKey(&w.pool, &row);
                try w.append(&row);
                // Re-arm local probing after 8192 direct rows in both table sizes: extending to `local.len * 4` (65536)
                // inflated ClickBench numeric RSS +7..+13% and slowed `UserID, SearchPhrase` +7..+9%.
                if (w.direct_rows >= 8192) {
                    w.use_local = true;
                    w.direct_rows = 0;
                    w.rows_since_flush = 0;
                }
                return;
            }
            w.rows_since_flush += row.count;
            const mask = w.local_slots.len - 1;
            const h = S.hash(&row);
            var slot: usize = @intCast(h & mask);
            while (true) {
                const cur = w.local_slots[slot];
                if (cur == 0) {
                    if (w.local_len == w.local.len) {
                        try w.flush();
                        slot = @intCast(h & mask);
                        continue;
                    }
                    try ownKey(&w.pool, &row);
                    w.local[w.local_len] = row;
                    w.local_len += 1;
                    w.local_slots[slot] = @intCast(w.local_len);
                    return;
                }
                const e = &w.local[cur - 1];
                if (S.sameKey(e, &row)) return S.merge(e, &row);
                slot = (slot + 1) & mask;
            }
        }
    };
}

inline fn allNonNull(def_levels: ?[]const u32, max_def: u32) bool {
    const levels = def_levels orelse return true;
    for (levels) |d| if (d < max_def) return false;
    return true;
}

const I32ColReader = struct {
    codes: ?[*]const u32,
    dict: [*]const i32,
    dict_len: usize,
    values: [*]const i32,

    inline fn init(col: eval.Batch.Column) error{ BadColumn, DirectFoldFallback }!I32ColReader {
        const c = switch (col) {
            .i32 => |ic| ic,
            else => return error.BadColumn,
        };
        if (!allNonNull(c.def_levels, c.max_def)) return error.DirectFoldFallback;
        return .{
            .codes = if (c.codes) |cs| cs.ptr else null,
            .dict = c.dict.ptr,
            .dict_len = c.dict.len,
            .values = c.values.ptr,
        };
    }

    inline fn read(self: I32ColReader, row: usize) error{BadColumn}!i32 {
        if (self.codes) |cs| {
            const code = cs[row];
            if (code >= self.dict_len) return error.BadColumn;
            return self.dict[code];
        }
        return self.values[row];
    }
};

/// DOUBLE as an i64 that orders as `minTotal`/`maxTotal` do: -0 below +0, and NaN, of any payload, made one and
/// above +inf.
inline fn orderedF64(f: f64) i64 {
    const bits: i64 = @bitCast(if (std.math.isNan(f)) std.math.nan(f64) else f);
    return bits ^ ((bits >> 63) & std.math.maxInt(i64));
}

inline fn fromOrderedF64(o: i64) f64 {
    return @bitCast(o ^ ((o >> 63) & std.math.maxInt(i64)));
}

/// A lane's count of values: the group's rows, or in the general entry the lane's own count.
inline fn laneCount(e: anytype, lane: u8) u32 {
    if (@hasField(@TypeOf(e), "present")) return e.present[lane] & present_mask;
    return e.count;
}

/// A MIN/MAX lane back as the value it folded (MIN lanes hold `~v`, DOUBLE ones `orderedF64` bits), NULL if none.
fn extremeValue(e: anytype, op: LaneOp, lane: u8) AggValue {
    if (@hasField(@TypeOf(e), "present")) {
        if (laneCount(e, lane) == 0) return .null_val;
        const v = if (op == .min_i or op == .min_f) ~e.lanes[lane] else e.lanes[lane];
        return if (op == .min_f or op == .max_f) .{ .f = fromOrderedF64(v) } else .{ .i = v };
    } else unreachable;
}

const FastLaneReader = union(enum) {
    i32_plain: struct { values: [*]const i32, unsigned_32: bool },
    i32_dict: struct { codes: [*]const u32, dict: [*]const i32, dict_len: usize, unsigned_32: bool },
    i64_plain: struct { values: [*]const i64, unsigned_64: bool },
    i64_dict: struct { codes: [*]const u32, dict: [*]const i64, dict_len: usize, unsigned_64: bool },
    i128_plain: struct { values: [*]const i128 },
    i128_dict: struct { codes: [*]const u32, dict: [*]const i128, dict_len: usize },
    /// DOUBLE or FLOAT, read as order-preserving bits (`orderedF64`) for MIN/MAX lanes.
    float: eval.Batch.Column,

    fn init(
        col: eval.Batch.Column,
        val: ValueMeta,
        num_rows: usize,
        nulls_ok: bool,
    ) error{ BadColumn, DirectFoldFallback }!FastLaneReader {
        if (val.expr_type == .f64) return .{ .float = col };
        if (val.expr_type == .dec) {
            switch (col) {
                .i128 => |c| {
                    if (!nulls_ok and !allNonNull(c.def_levels, c.max_def)) return error.DirectFoldFallback;
                    if (c.codes) |cs| {
                        return .{ .i128_dict = .{ .codes = cs.ptr, .dict = c.dict.ptr, .dict_len = c.dict.len } };
                    }
                    return .{ .i128_plain = .{ .values = c.values.ptr } };
                },
                inline .f64, .i32, .i64 => |c| {
                    if (!nulls_ok and !allNonNull(c.def_levels, c.max_def)) return error.DirectFoldFallback;
                    if (c.codes) |cs| {
                        const du = c.dict_unscaled orelse return error.DirectFoldFallback;
                        return switch (du) {
                            .i32 => |d| .{ .i32_dict = .{ .codes = cs.ptr, .dict = d.ptr, .dict_len = d.len, .unsigned_32 = false } },
                            .i64 => |d| .{ .i64_dict = .{ .codes = cs.ptr, .dict = d.ptr, .dict_len = d.len, .unsigned_64 = false } },
                            .i128 => |d| .{ .i128_dict = .{ .codes = cs.ptr, .dict = d.ptr, .dict_len = d.len } },
                        };
                    }
                    const u = c.unscaled orelse return error.DirectFoldFallback;
                    return switch (u) {
                        .i32 => |v| blk: {
                            if (v.len < num_rows) return error.BadColumn;
                            break :blk .{ .i32_plain = .{ .values = v.ptr, .unsigned_32 = false } };
                        },
                        .i64 => |v| blk: {
                            if (v.len < num_rows) return error.BadColumn;
                            break :blk .{ .i64_plain = .{ .values = v.ptr, .unsigned_64 = false } };
                        },
                        .i128 => |v| blk: {
                            if (v.len < num_rows) return error.BadColumn;
                            break :blk .{ .i128_plain = .{ .values = v.ptr } };
                        },
                    };
                },
                else => return error.DirectFoldFallback,
            }
        }
        return switch (col) {
            .i32 => |c| blk: {
                if (!nulls_ok and !allNonNull(c.def_levels, c.max_def)) return error.DirectFoldFallback;
                if (c.codes) |cs| {
                    break :blk .{ .i32_dict = .{ .codes = cs.ptr, .dict = c.dict.ptr, .dict_len = c.dict.len, .unsigned_32 = val.unsigned_32 } };
                }
                break :blk .{ .i32_plain = .{ .values = c.values.ptr, .unsigned_32 = val.unsigned_32 } };
            },
            .i64 => |c| blk: {
                if (!nulls_ok and !allNonNull(c.def_levels, c.max_def)) return error.DirectFoldFallback;
                if (c.codes) |cs| {
                    break :blk .{ .i64_dict = .{ .codes = cs.ptr, .dict = c.dict.ptr, .dict_len = c.dict.len, .unsigned_64 = val.unsigned_64 } };
                }
                break :blk .{ .i64_plain = .{ .values = c.values.ptr, .unsigned_64 = val.unsigned_64 } };
            },
            else => error.BadColumn,
        };
    }

    /// Reads in the lane's own width; `admit` pairs i64 lanes with INT32 values only (`laneIsWide`).
    inline fn read(self: FastLaneReader, comptime Lane: type, row: usize) error{ BadColumn, LaneOverflow }!Lane {
        return switch (self) {
            .i32_plain => |p| blk: {
                const v = p.values[row];
                break :blk if (p.unsigned_32) @as(u32, @bitCast(v)) else @as(i64, v);
            },
            .i32_dict => |d| blk: {
                const code = d.codes[row];
                if (code >= d.dict_len) return error.BadColumn;
                const v = d.dict[code];
                break :blk if (d.unsigned_32) @as(u32, @bitCast(v)) else @as(i64, v);
            },
            .i64_plain => |p| try unsigned64(Lane, p.values[row], p.unsigned_64),
            .i64_dict => |d| blk: {
                const code = d.codes[row];
                if (code >= d.dict_len) return error.BadColumn;
                break :blk try unsigned64(Lane, d.dict[code], d.unsigned_64);
            },
            .i128_plain => |p| std.math.cast(Lane, p.values[row]) orelse error.LaneOverflow,
            .i128_dict => |d| blk: {
                const code = d.codes[row];
                if (code >= d.dict_len) return error.BadColumn;
                break :blk std.math.cast(Lane, d.dict[code]) orelse error.LaneOverflow;
            },
            .float => |c| orderedF64(try readFloatVal(c, row)),
        };
    }
};

/// An INT64 value in `Lane`. A UINT64 at or past 2^63 cannot be one of an i64 lane's values: its footer understated
/// it (`laneIsWide`), so it costs the same rerun as an overflowing add rather than wrapping negative.
inline fn unsigned64(comptime Lane: type, v: i64, unsigned_64: bool) error{LaneOverflow}!Lane {
    if (!unsigned_64) return v;
    if (Lane == i64) return if (v < 0) error.LaneOverflow else v;
    return @as(u64, @bitCast(v));
}

fn validateBatchCol(view: *const eval.Batch, lookup: []const ?usize, col_idx: usize, need_val: bool) error{BadColumn}!eval.Batch.Column {
    if (col_idx >= lookup.len) return error.BadColumn;
    const pos = lookup[col_idx] orelse return error.BadColumn;
    if (pos >= view.cols.len) return error.BadColumn;
    const col = view.cols[pos];
    switch (col) {
        inline else => |c| {
            if (c.hist != null or c.max_rep != 0) return error.BadColumn;
            if (c.def_levels) |levels| if (levels.len != view.num_rows) return error.BadColumn;
            if (!need_val) return col;
            if (c.levels_only_rows != null) return error.BadColumn;
            if (c.codes) |codes| {
                if (codes.len != view.num_rows) return error.BadColumn;
            } else if (c.values.len < view.num_rows) return error.BadColumn;
        },
    }
    return col;
}

/// A decoded DECIMAL column as the INT32 or INT64 column of its unscaled integers, coded where it is. A file that
/// stores the column as bytes has neither, and its query takes another route.
fn unscaledColumn(decoded: eval.Batch.Column, rows: usize) error{ BadColumn, DirectFoldFallback }!eval.Batch.Column {
    switch (decoded) {
        inline .f64, .i32, .i64 => |c| {
            const coded = c.codes != null;
            switch ((if (coded) c.dict_unscaled else c.unscaled) orelse return error.DirectFoldFallback) {
                inline .i32, .i64 => |ints, tag| {
                    if (!coded and ints.len < rows) return error.BadColumn;
                    return @unionInit(eval.Batch.Column, @tagName(tag), .{
                        .values = if (coded) &.{} else ints,
                        .codes = c.codes,
                        .dict = if (coded) ints else &.{},
                        .def_levels = c.def_levels,
                        .max_def = c.max_def,
                        .has_nulls = c.has_nulls,
                    });
                },
                .i128 => return error.DirectFoldFallback,
            }
        },
        else => return error.DirectFoldFallback,
    }
}

inline fn canonFloatBits(v: f64) u64 {
    const canon: f64 = if (std.math.isNan(v)) std.math.nan(f64) else if (v == 0.0) 0.0 else v;
    return @bitCast(canon);
}

inline fn numericBitsAt(col: eval.Batch.Column, idx: usize, comptime from_dict: bool, unsigned_32: bool) error{BadColumn}!u64 {
    return switch (col) {
        .i32 => |c| blk: {
            const v = if (from_dict) c.dict[idx] else if (c.codes) |cs| blk2: {
                const code = cs[idx];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[idx];
            const wide: i64 = if (unsigned_32) @as(i64, @as(u32, @bitCast(v))) else v;
            break :blk @bitCast(wide);
        },
        .i64 => |c| blk: {
            const v = if (from_dict) c.dict[idx] else if (c.codes) |cs| blk2: {
                const code = cs[idx];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[idx];
            break :blk @bitCast(v);
        },
        .boolean => |c| blk: {
            const v = if (from_dict) c.dict[idx] else if (c.codes) |cs| blk2: {
                const code = cs[idx];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[idx];
            break :blk @as(u64, @intFromBool(v));
        },
        .f32 => |c| blk: {
            const v = if (from_dict) c.dict[idx] else if (c.codes) |cs| blk2: {
                const code = cs[idx];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[idx];
            break :blk canonFloatBits(@as(f64, v));
        },
        .f64 => |c| blk: {
            const v = if (from_dict) c.dict[idx] else if (c.codes) |cs| blk2: {
                const code = cs[idx];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[idx];
            break :blk canonFloatBits(v);
        },
        else => error.BadColumn,
    };
}

/// Inline: as a call it costs a one-key query up to a third of its time, and the compiler's own choice varies.
inline fn readNumericKeyBits(col: eval.Batch.Column, row: usize, unsigned_32: bool) error{BadColumn}!?u64 {
    if (expr_agg.isRowNull(col, row)) return null;
    return try numericBitsAt(col, row, false, unsigned_32);
}

fn readFloatVal(col: eval.Batch.Column, row: usize) error{BadColumn}!f64 {
    return switch (col) {
        .f32 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk @as(f64, v);
        },
        .f64 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk v;
        },
        else => error.BadColumn,
    };
}

/// What a key reader gives a row, for an entry whose key is a `K`.
fn KeyCell(comptime K: type) type {
    return if (K == StrKey) ?[]const u8 else if (K == NumStrKey) struct { num: ?u64, str: ?[]const u8 } else if (K == [2]u64) [2]?u64 else ?u64;
}

const CodedCol = struct {
    codes: [*]const u32,
    def_levels: ?[*]const u32,
    max_def: u32,
    dict_len: usize,

    fn fromBatchCol(col: eval.Batch.Column) ?CodedCol {
        const cs = col.codes() orelse return null;
        const dlen = col.dictLen();
        if (dlen == 0) return null;
        const ni = col.nullInfo();
        return .{
            .codes = cs.ptr,
            .def_levels = if (ni.def_levels) |dl| dl.ptr else null,
            .max_def = ni.max_def,
            .dict_len = dlen,
        };
    }

    inline fn slots(c: CodedCol) usize {
        return c.dict_len + @intFromBool(c.def_levels != null);
    }

    inline fn codeAt(c: CodedCol, r: usize) error{BadColumn}!usize {
        if (c.def_levels) |dl| if (dl[r] < c.max_def) return c.dict_len;
        const code = c.codes[r];
        if (code >= c.dict_len) return error.BadColumn;
        return code;
    }
};

const CodedPlan = union(enum) {
    one: struct { col: CodedCol, space: usize },
    two: struct { a: CodedCol, b: CodedCol, b_slots: usize, space: usize },

    fn fromPair(a_opt: ?CodedCol, b_opt: ?CodedCol) ?CodedPlan {
        const a = a_opt orelse return null;
        const b = b_opt orelse return null;
        const sb = b.slots();
        const space = std.math.mul(usize, a.slots(), sb) catch return null;
        return .{ .two = .{ .a = a, .b = b, .b_slots = sb, .space = space } };
    }

    inline fn totalSpace(p: CodedPlan) usize {
        return switch (p) {
            .one => |x| x.space,
            .two => |x| x.space,
        };
    }

    inline fn noNulls(p: CodedPlan) bool {
        return switch (p) {
            .one => |x| x.col.def_levels == null,
            .two => |x| x.a.def_levels == null and x.b.def_levels == null,
        };
    }

    inline fn slotAt(p: CodedPlan, r: usize) error{BadColumn}!usize {
        return switch (p) {
            .one => |x| x.col.codeAt(r),
            .two => |x| (try x.a.codeAt(r)) * x.b_slots + try x.b.codeAt(r),
        };
    }

    inline fn isNullSlot(p: CodedPlan, slot: usize) bool {
        return switch (p) {
            .one => |x| slot >= x.col.dict_len,
            .two => |x| (slot / x.b_slots) >= x.a.dict_len or (slot % x.b_slots) >= x.b.dict_len,
        };
    }
};

const PairKey = struct {
    const Cell = ?u64;
    k0: I32ColReader,
    k1: I32ColReader,

    inline fn read(k: PairKey, r: usize) !?u64 {
        return packTwoI32(try k.k0.read(r), try k.k1.read(r));
    }

    fn codedPlan(k: PairKey) ?CodedPlan {
        const c0 = k.k0.codes orelse return null;
        const c1 = k.k1.codes orelse return null;
        if (k.k0.dict_len == 0 or k.k1.dict_len == 0) return null;
        return CodedPlan.fromPair(
            .{ .codes = c0, .def_levels = null, .max_def = 0, .dict_len = k.k0.dict_len },
            .{ .codes = c1, .def_levels = null, .max_def = 0, .dict_len = k.k1.dict_len },
        );
    }

    inline fn readCoded(k: PairKey, slot: usize) error{BadColumn}!?u64 {
        return packTwoI32(k.k0.dict[slot / k.k1.dict_len], k.k1.dict[slot % k.k1.dict_len]);
    }
};

const OneKey = struct {
    const Cell = ?u64;
    col: eval.Batch.Column,
    unsigned_32: bool,

    fn init(km: KeyMeta, view: *const eval.Batch, lookup: []const ?usize) !OneKey {
        return .{ .col = try km.image.column(view, lookup), .unsigned_32 = km.image.col().unsigned_32 };
    }

    inline fn read(k: OneKey, r: usize) !?u64 {
        return readNumericKeyBits(k.col, r, k.unsigned_32);
    }

    fn codedCol(k: OneKey) ?CodedCol {
        return CodedCol.fromBatchCol(k.col);
    }

    fn codedPlan(k: OneKey) ?CodedPlan {
        const c = k.codedCol() orelse return null;
        return .{ .one = .{ .col = c, .space = c.slots() } };
    }

    inline fn readDict(k: OneKey, code: usize) error{BadColumn}!?u64 {
        if (code >= k.col.dictLen()) return null;
        return try numericBitsAt(k.col, code, true, k.unsigned_32);
    }

    inline fn readCoded(k: OneKey, slot: usize) error{BadColumn}!?u64 {
        return k.readDict(slot);
    }
};

const StrKeyReader = struct {
    const Cell = ?[]const u8;
    col: eval.Batch.Column,

    inline fn read(k: StrKeyReader, r: usize) !?[]const u8 {
        if (expr_agg.isRowNull(k.col, r)) return null;
        const c = switch (k.col) {
            .string => |c| c,
            else => return error.BadColumn,
        };
        const code = if (c.codes) |cs| cs[r] else return c.values[r];
        return if (code < c.dict.len) c.dict[code] else error.BadColumn;
    }

    fn codedCol(k: StrKeyReader) ?CodedCol {
        if (k.col != .string) return null;
        return CodedCol.fromBatchCol(k.col);
    }

    fn codedPlan(k: StrKeyReader) ?CodedPlan {
        const c = k.codedCol() orelse return null;
        return .{ .one = .{ .col = c, .space = c.slots() } };
    }

    inline fn readDict(k: StrKeyReader, code: usize) error{BadColumn}!?[]const u8 {
        const c = switch (k.col) {
            .string => |c| c,
            else => return error.BadColumn,
        };
        return if (code >= c.dict.len) null else c.dict[code];
    }

    inline fn readCoded(k: StrKeyReader, slot: usize) error{BadColumn}!?[]const u8 {
        return k.readDict(slot);
    }
};

const TwoKey = struct {
    const Cell = [2]?u64;
    k: [2]OneKey,

    inline fn read(k: TwoKey, r: usize) ![2]?u64 {
        return .{ try k.k[0].read(r), try k.k[1].read(r) };
    }

    fn codedPlan(k: TwoKey) ?CodedPlan {
        return CodedPlan.fromPair(k.k[0].codedCol(), k.k[1].codedCol());
    }

    inline fn readCoded(k: TwoKey, slot: usize) error{BadColumn}![2]?u64 {
        const sb = k.k[1].codedCol().?.slots();
        return .{ try k.k[0].readDict(slot / sb), try k.k[1].readDict(slot % sb) };
    }
};

const NumStrKeyReader = struct {
    const Cell = KeyCell(NumStrKey);
    num: OneKey,
    str: StrKeyReader,

    inline fn read(k: NumStrKeyReader, r: usize) !Cell {
        return .{ .num = try k.num.read(r), .str = try k.str.read(r) };
    }

    fn codedPlan(k: NumStrKeyReader) ?CodedPlan {
        return CodedPlan.fromPair(k.num.codedCol(), k.str.codedCol());
    }

    inline fn readCoded(k: NumStrKeyReader, slot: usize) error{BadColumn}!Cell {
        const sb = k.str.codedCol().?.slots();
        return .{ .num = try k.num.readDict(slot / sb), .str = try k.str.readDict(slot % sb) };
    }
};

/// The reader of a batch's keys, chosen once a batch. The scan and the selector's sample both read through it.
const KeyReader = union(enum) {
    one: OneKey,
    two: TwoKey,
    pair: PairKey,
    str: StrKeyReader,
    num_str: NumStrKeyReader,

    fn init(keys: Keys, view: *const eval.Batch, lookup: []const ?usize) !KeyReader {
        switch (keys) {
            .each => |ks| {
                const first: OneKey = try .init(ks[0], view, lookup);
                return if (ks.len == 1) .{ .one = first } else .{ .two = .{ .k = .{ first, try .init(ks[1], view, lookup) } } };
            },
            .pair_i32 => |ks| return .{ .pair = .{
                .k0 = try .init(try ks[0].image.column(view, lookup)),
                .k1 = try .init(try ks[1].image.column(view, lookup)),
            } },
            .str => |c| return .{ .str = .{ .col = try validateBatchCol(view, lookup, c.col_idx, true) } },
            .num_str => |ns| return .{ .num_str = .{
                .num = try .init(ns.num, view, lookup),
                .str = .{ .col = try validateBatchCol(view, lookup, ns.str.col_idx, true) },
            } },
        }
    }
};

/// Evaluates `flt` over `sb.selected` into a batch-scoped SelectionVector in `scratch`.
/// `FilterAdmitCtx` verifies every column and expression referenced by `flt` is read/published;
/// cloning `sb.selected` ensures outer-WHERE-excluded rows are never evaluated, and passing the
/// intersected mask to `valueColumn` likewise guards compound `.expr` aggregate args.
fn evalFilterMask(
    sb: SelectedBatch,
    lookup: []const ?usize,
    scratch: Allocator,
    flt: *const filter_ast.Filter,
) !filter_selection.SelectionVector {
    var sel = if (sb.selected) |s|
        try s.cloneAlloc(scratch)
    else
        try filter_selection.SelectionVector.init(scratch, sb.batch.num_rows);
    try eval.evaluate(flt.*, sb.batch, &sel, lookup, scratch);
    return sel;
}

inline fn maskActive(mask_opt: ?[]const u64, r: usize) bool {
    const mask = mask_opt orelse return true;
    return ((mask[r >> 6] >> @as(u6, @truncate(r))) & 1) == 1;
}

/// A value column: the batch's, or an expression's evaluated into the worker's batch scratch over `sel_override`
/// (outer `sb.selected ∧ FILTER`) or `sb.selected`, so a row excluded by outer WHERE or FILTER never faults.
fn valueColumn(
    sb: SelectedBatch,
    sel_override: ?*const filter_selection.SelectionVector,
    lookup: []const ?usize,
    scratch: std.mem.Allocator,
    val: ValueMeta,
) !eval.Batch.Column {
    return switch (val.source) {
        .col => |ci| validateBatchCol(sb.batch, lookup, ci, true),
        .expr => |e| blk: {
            const rows = if (sel_override orelse sb.selected) |sel| sb.batch.restrictedTo(sel) else sb.batch.*;
            break :blk expr_eval.evalGroupKeyExpr(scratch, &rows, lookup, e);
        },
    };
}

/// Per-worker scan sink for one entry spec; the batch loops feed rows straight into `WorkerState(S)`.
fn Sink(comptime S: type) type {
    return struct {
        const Self = @This();
        comptime {
            std.debug.assert(!S.ordered or S.flush_per_item);
        }

        worker: *WorkerState(S),
        layout: *const Layout,
        item_bases: []const u64,

        fn startErased(ctx: *anyopaque, _: u64, item: usize) void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            std.debug.assert(item < s.item_bases.len);
            s.worker.pending_item = @intCast(item);
            s.worker.item_row_base = s.item_bases[item];
            if (!S.flush_per_item) {
                s.worker.use_local = true;
                s.worker.direct_rows = 0;
                s.worker.rows_since_flush = 0;
            }
        }

        fn batchErased(ctx: *anyopaque, sb: SelectedBatch, lookup: []const ?usize) anyerror!void {
            // Eight values and eight lanes, inlined per key reader, pass the default quota.
            @setEvalBranchQuota(4000);
            const s: *Self = @ptrCast(@alignCast(ctx));
            try sb.validate();
            const view = sb.batch;
            if (view.num_rows == 0) return;
            const w = s.worker;
            if (S.flush_per_item and w.current_item != w.pending_item) {
                if (w.local_len > 0) try w.flush();
                w.current_item = w.pending_item;
                w.use_local = true;
                w.direct_rows = 0;
                w.rows_since_flush = 0;
            }
            const lay = s.layout;
            const base_pos = w.item_row_base + sb.input_base;
            _ = w.scratch.reset(.retain_capacity);
            const vals = try S.Values.init(sb, lookup, lay, w.scratch.allocator());
            switch (try KeyReader.init(lay.keys, view, lookup)) {
                inline else => |keys| {
                    // `specKind` picks the entry by the keys.
                    if (@TypeOf(keys).Cell != KeyCell(S.Key)) unreachable;
                    try s.feed(sb, keys, vals, base_pos);
                },
            }
        }

        inline fn feed(s: *Self, sb: SelectedBatch, keys: anytype, vals: S.Values, base_pos: u64) !void {
            if (try s.tryCodedFeed(sb, keys, vals, base_pos)) return;
            if (sb.selected) |sel| {
                for (sel.mask, 0..) |word_init, wi| {
                    var word = word_init;
                    while (word != 0) : (word &= word - 1) {
                        const r = wi * 64 + @as(usize, @ctz(word));
                        try s.worker.push(try vals.row(try keys.read(r), @intCast(base_pos + r), r));
                    }
                }
            } else for (0..sb.batch.num_rows) |r| {
                try s.worker.push(try vals.row(try keys.read(r), @intCast(base_pos + r), r));
            }
        }

        /// Folds a dictionary-coded batch by code in L2-sized scratch when the dictionary product is at most half the
        /// selected rows, pushing each seen code once into `WorkerState`.
        inline fn tryCodedFeed(s: *Self, sb: SelectedBatch, keys: anytype, vals: S.Values, base_pos: u64) !bool {
            if (comptime S.ordered) return false;
            const plan = keys.codedPlan() orelse return false;
            const space = plan.totalSpace();
            const selected_rows = if (sb.selected) |sel| sel.count() else sb.batch.num_rows;
            if (space *| 2 > selected_rows) return false;
            const max_code_table_bytes = @min(@as(usize, 256 << 10), s.worker.pool.max_slab / 2);
            const scratch = s.worker.scratch.allocator();
            if (s.layout.fast_lanes == 0) {
                const CountSlot = struct { count: u32, first: u32 };
                if (space *| @sizeOf(CountSlot) > max_code_table_bytes) return false;
                const slots = scratch.alloc(CountSlot, space) catch return false;
                @memset(slots, .{ .count = 0, .first = 0 });
                if (sb.selected) |sel| {
                    for (sel.mask, 0..) |word_init, wi| {
                        var word = word_init;
                        while (word != 0) : (word &= word - 1) {
                            const r = wi * 64 + @as(usize, @ctz(word));
                            const idx = try plan.slotAt(r);
                            if (S.Key == u64 and plan.isNullSlot(idx)) return error.DirectFoldFallback;
                            if (slots[idx].count == 0) slots[idx].first = @intCast(base_pos + r);
                            slots[idx].count += 1;
                        }
                    }
                } else if (plan.noNulls()) {
                    switch (plan) {
                        .one => |x| for (x.col.codes[0..sb.batch.num_rows], 0..) |code, r| {
                            if (code >= x.col.dict_len) return error.BadColumn;
                            if (slots[code].count == 0) slots[code].first = @intCast(base_pos + r);
                            slots[code].count += 1;
                        },
                        .two => |x| for (x.a.codes[0..sb.batch.num_rows], x.b.codes[0..sb.batch.num_rows], 0..) |ca, cb, r| {
                            if (ca >= x.a.dict_len or cb >= x.b.dict_len) return error.BadColumn;
                            const idx = @as(usize, ca) * x.b_slots + cb;
                            if (slots[idx].count == 0) slots[idx].first = @intCast(base_pos + r);
                            slots[idx].count += 1;
                        },
                    }
                } else for (0..sb.batch.num_rows) |r| {
                    const idx = try plan.slotAt(r);
                    if (S.Key == u64 and plan.isNullSlot(idx)) return error.DirectFoldFallback;
                    if (slots[idx].count == 0) slots[idx].first = @intCast(base_pos + r);
                    slots[idx].count += 1;
                }
                for (slots, 0..) |slot, idx| if (slot.count > 0) {
                    try s.worker.push(try S.countEntry(try keys.readCoded(idx), slot.first, slot.count));
                };
                return true;
            }
            if (space *| @sizeOf(S.Entry) > max_code_table_bytes) return false;
            const slots = scratch.alloc(S.Entry, space) catch return false;
            for (slots) |*slot| slot.count = 0;
            if (sb.selected) |sel| {
                for (sel.mask, 0..) |word_init, wi| {
                    var word = word_init;
                    while (word != 0) : (word &= word - 1) {
                        const r = wi * 64 + @as(usize, @ctz(word));
                        const idx = try plan.slotAt(r);
                        if (S.Key == u64 and plan.isNullSlot(idx)) return error.DirectFoldFallback;
                        const row = try vals.rowNoKey(@intCast(base_pos + r), r);
                        if (slots[idx].count == 0) slots[idx] = row else try S.merge(&slots[idx], &row);
                    }
                }
            } else for (0..sb.batch.num_rows) |r| {
                const idx = try plan.slotAt(r);
                if (S.Key == u64 and plan.isNullSlot(idx)) return error.DirectFoldFallback;
                const row = try vals.rowNoKey(@intCast(base_pos + r), r);
                if (slots[idx].count == 0) slots[idx] = row else try S.merge(&slots[idx], &row);
            }
            for (slots, 0..) |*slot, idx| if (slot.count > 0) {
                try S.setKey(slot, try keys.readCoded(idx));
                try s.worker.push(slot.*);
            };
            return true;
        }
    };
}

/// `ep` points at the entry, which outlives the value: a string key's value is a slice of it.
fn fastOrderValue(layout: *const Layout, outputs: []const BoundOutputColumn, ep: anytype, col_idx: usize) AggValue {
    const e = ep.*;
    const out = outputs[col_idx];
    switch (out.source) {
        .key => |k_idx| return fastKeyValue(layout, ep, k_idx),
        .agg => |a_idx| {
            const cm = layout.calls[a_idx];
            const li = switch (cm.slot) {
                .group_count => return .{ .i = e.count },
                .general_lane => |idx| idx,
                .f64_value => unreachable,
            };
            const n = laneCount(e, li);
            if (n == 0 and cm.op != .count_val and cm.op != .count_star) return .null_val;
            switch (cm.op) {
                .count_star, .count_val => return .{ .i = n },
                .sum_i => return .{ .i = e.lanes[li] },
                .avg_i => {
                    const sum = e.lanes[li];
                    return .{ .f = @as(f64, @floatFromInt(sum)) / @as(f64, @floatFromInt(n)) };
                },
                .sum_d => {
                    const sum = e.lanes[li];
                    return .{ .dec = .{ .v = sum, .spec = expr_agg.resultDec(layout.calls_raw[a_idx]) } };
                },
                .min_i, .max_i, .min_f, .max_f => return extremeValue(e, cm.op, li),
                .avg_d => {
                    var ds: expr_agg.DecSum = .{};
                    ds.add(e.lanes[li], n);
                    const call = layout.calls_raw[a_idx];
                    const mean = (expr_agg.avgDecMean(call, ds) catch unreachable).?;
                    return .{ .dec = .{ .v = mean, .spec = expr_agg.resultDec(call) } };
                },
                else => unreachable,
            }
        },
    }
}

fn fastF64OrderValue(layout: *const Layout, outputs: []const BoundOutputColumn, ep: anytype, col_idx: usize) AggValue {
    const e = ep.*;
    const out = outputs[col_idx];
    switch (out.source) {
        .key => |k_idx| return fastKeyValue(layout, ep, k_idx),
        .agg => |a_idx| {
            const cm = layout.calls[a_idx];
            const vi = switch (cm.slot) {
                .group_count => return .{ .i = @intCast(e.count) },
                .general_lane => if (e.lanes.len > 0) return fastOrderValue(layout, outputs, ep, col_idx) else unreachable,
                .f64_value => |idx| idx,
            };
            const n = e.agg_count[vi];
            const fs = e.fsum[vi];
            return switch (cm.op) {
                .count_val => .{ .i = @intCast(n) },
                .sum_f => if (n == 0) .null_val else .{ .f = fs.result() },
                .avg_f => if (n == 0) .null_val else .{ .f = fs.result() / @as(f64, @floatFromInt(n)) },
                else => unreachable,
            };
        },
    }
}

/// Type-erased slice view for `FastHeap`'s small tail fallback and final top-k sort: `std.sort.heap`
/// over the typed slice makes these same comparisons and swaps via `std.sort.heapContext`.
const ErasedEntries = struct {
    base: [*]u8,
    size: usize,
    ctx: *const anyopaque,
    less: *const fn (ctx: *const anyopaque, a: *const anyopaque, b: *const anyopaque) bool,

    pub fn lessThan(r: ErasedEntries, a: usize, b: usize) bool {
        return r.less(r.ctx, r.base + a * r.size, r.base + b * r.size);
    }

    pub fn swap(r: ErasedEntries, a: usize, b: usize) void {
        if (a == b) return;
        for ((r.base + a * r.size)[0..r.size], (r.base + b * r.size)[0..r.size]) |*x, *y| std.mem.swap(u8, x, y);
    }
};

/// Shared heap sort for `FastHeap`'s small tail fallback and final top-k sort, compiled once across all 30 specs.
noinline fn heapSortErased(len: usize, entries: ErasedEntries) void {
    if (len > 1) std.sort.heapContext(0, len, entries);
}

/// A LIMIT's winners in Phase 2: items buffer to twice the keep, then a select keeps the best `cap`, after which
/// nothing ranked past the worst kept is buffered. `before` breaks every tie on the group's first-row ordinal, a total
/// order, so the kept set and its final sort are stock's whatever order the merge workers offer in.
fn FastHeap(comptime S: type) type {
    comptime std.debug.assert(@sizeOf(S.Entry) > 0);
    return struct {
        items: std.ArrayList(S.Entry) = .empty,
        bar: ?S.Entry = null,
        cap: usize,
        layout: *const Layout,
        outputs: []const BoundOutputColumn,
        order_keys: []const expr_ast.OrderKey,
        post: ?*const result_program.PostPlan = null,

        fn before(self: *const @This(), a: S.Entry, b: S.Entry) bool {
            if (self.post) |post| {
                const Row = struct {
                    layout: *const Layout,
                    outputs: []const BoundOutputColumn,
                    e: *const S.Entry,
                    pub fn at(r: @This(), col: usize) AggValue {
                        return S.orderValue(r.layout, r.outputs, r.e, col);
                    }
                };
                for (post.order_keys) |ok| {
                    const va = post.valueAt(Row{ .layout = self.layout, .outputs = self.outputs, .e = &a }, ok.column);
                    const vb = post.valueAt(Row{ .layout = self.layout, .outputs = self.outputs, .e = &b }, ok.column);
                    const ord = orderByKey(va, vb, ok);
                    if (ord != .eq) return ord == .lt;
                }
                return S.first(a) < S.first(b);
            }
            for (self.order_keys) |ok| {
                const va = S.orderValue(self.layout, self.outputs, &a, ok.column);
                const vb = S.orderValue(self.layout, self.outputs, &b, ok.column);
                const ord = orderByKey(va, vb, ok);
                if (ord != .eq) return ord == .lt;
            }
            return S.first(a) < S.first(b);
        }

        fn beforeErased(ctx: *const anyopaque, a: *const anyopaque, b: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ctx));
            const x: *const S.Entry = @ptrCast(@alignCast(a));
            const y: *const S.Entry = @ptrCast(@alignCast(b));
            return self.before(x.*, y.*);
        }

        fn sortRange(self: *const @This(), slice: []S.Entry) void {
            if (slice.len <= 1) return;
            heapSortErased(slice.len, .{
                .base = @ptrCast(slice.ptr),
                .size = @sizeOf(S.Entry),
                .ctx = @ptrCast(self),
                .less = beforeErased,
            });
        }

        fn offer(self: *@This(), a: std.mem.Allocator, item: S.Entry) !void {
            if (self.cap == 0) return;
            if (self.bar) |worst| if (!self.before(item, worst)) return;
            // Grown to 2 * cap at most, as `mergeWorkerTableBytes` prices it.
            if (self.items.items.len == self.items.capacity) {
                const want = @min(self.cap *| 2, @max(64, self.items.capacity *| 2));
                try self.items.ensureTotalCapacityPrecise(a, want);
            }
            self.items.appendAssumeCapacity(item);
            if (self.items.items.len >= self.cap *| 2) self.cut();
        }

        /// Keeps the `cap` best items, in no order: a quickselect under `before`, a total order, so the kept set
        /// does not depend on the order items came in.
        fn cut(self: *@This()) void {
            const items = self.items.items;
            if (items.len <= self.cap) return;
            const k = self.cap;
            var lo: usize = 0;
            var hi: usize = items.len;
            var rounds: usize = 0;
            while (hi - lo > 16 and rounds < 64) : (rounds += 1) {
                const mid = lo + (hi - lo) / 2;
                const last = hi - 1;
                if (self.before(items[mid], items[lo])) std.mem.swap(S.Entry, &items[lo], &items[mid]);
                if (self.before(items[last], items[lo])) std.mem.swap(S.Entry, &items[lo], &items[last]);
                if (self.before(items[last], items[mid])) std.mem.swap(S.Entry, &items[mid], &items[last]);
                std.mem.swap(S.Entry, &items[mid], &items[last]);
                const pivot = items[last];
                var store = lo;
                for (lo..last) |i| if (self.before(items[i], pivot)) {
                    std.mem.swap(S.Entry, &items[store], &items[i]);
                    store += 1;
                };
                std.mem.swap(S.Entry, &items[store], &items[last]);
                if (store == k or store + 1 == k) break;
                if (store < k) lo = store + 1 else hi = store;
            } else self.sortRange(items[lo..hi]);
            self.items.shrinkRetainingCapacity(k);
            // Past a cut no item ranked after the worst kept can win.
            var worst = items[0];
            for (items[1..k]) |e| if (self.before(worst, e)) {
                worst = e;
            };
            self.bar = worst;
        }
    };
}

/// Key `k_idx`'s bits: packed INT32 pairs unpack; the general and DOUBLE entries hold `[n]u64` keys and NULL bits.
inline fn fastKeyBits(layout: *const Layout, e: anytype, k_idx: usize) ?u64 {
    const nullable = @hasField(@TypeOf(e), "first_and_null");
    if (nullable and keyNull(e, k_idx)) return null;
    const bits: u64 = if (nullable) e.key[if (e.key.len == 2) k_idx else 0] else e.key;
    return switch (layout.keys) {
        .pair_i32 => |ks| @bitCast(unpackTwoI32(bits, k_idx, ks[k_idx].image.col().unsigned_32)),
        .each => bits,
        .str, .num_str => unreachable,
    };
}

fn fastKeyValue(layout: *const Layout, ep: anytype, k_idx: usize) AggValue {
    if (@TypeOf(ep.key) == StrKey) {
        return if (keyNull(ep.*, 0)) .null_val else .{ .s = ep.key.slice() };
    } else if (@TypeOf(ep.key) == NumStrKey) {
        const ns = layout.keys.num_str;
        const is_num = (k_idx == 0) == ns.num_first;
        if (is_num) {
            return if (keyNull(ep.*, 0)) .null_val else ns.num.image.value(ep.key.num);
        }
        return if (keyNull(ep.*, 1)) .null_val else .{ .s = ep.key.str.slice() };
    } else {
        const bits = fastKeyBits(layout, ep.*, k_idx) orelse return .null_val;
        return layout.keys.images()[k_idx].image.value(bits);
    }
}

/// The bytes `writeFastKeys` writes for the entry at `ep`.
fn keyBytes(layout: *const Layout, ep: anytype) usize {
    if (@TypeOf(ep.key) == StrKey) return if (keyNull(ep.*, 0)) 1 else 5 + ep.key.len;
    if (@TypeOf(ep.key) == NumStrKey) {
        const num_n: usize = 1 + if (keyNull(ep.*, 0)) 0 else layout.keys.num_str.num.image.valueBytes();
        const str_n: usize = if (keyNull(ep.*, 1)) 1 else 5 + ep.key.str.len;
        return num_n + str_n;
    }
    if (layout.key_stride_fixed != 0) return layout.key_stride_fixed;
    var n: usize = 0;
    for (layout.keys.images(), 0..) |km, i|
        n += 1 + if (fastKeyBits(layout, ep.*, i) == null) 0 else km.image.valueBytes();
    return n;
}

/// Per key a presence byte, then its value (`KeyImage.write`). NULL has no value: in the fixed image
/// (`Layout.key_stride_fixed`) zeros stand for it. A string's value is its u32 length and bytes.
fn writeFastKeys(layout: *const Layout, e: anytype, dst: []u8) void {
    if (@TypeOf(e.key) == StrKey) {
        dst[0] = @intFromBool(!keyNull(e, 0));
        if (dst[0] == 0) return;
        std.mem.writeInt(u32, dst[1..5], e.key.len, .little);
        @memcpy(dst[5..], e.key.slice());
        return;
    }
    if (@TypeOf(e.key) == NumStrKey) {
        const ns = layout.keys.num_str;
        var at: usize = 0;
        inline for (0..2) |pos| {
            const is_num = (pos == 0) == ns.num_first;
            if (is_num) {
                const null_num = keyNull(e, 0);
                dst[at] = @intFromBool(!null_num);
                at += 1;
                if (!null_num) {
                    const vb = ns.num.image.valueBytes();
                    ns.num.image.write(e.key.num, dst[at..][0..vb]);
                    at += vb;
                }
            } else {
                const null_str = keyNull(e, 1);
                dst[at] = @intFromBool(!null_str);
                at += 1;
                if (!null_str) {
                    std.mem.writeInt(u32, dst[at..][0..4], e.key.str.len, .little);
                    @memcpy(dst[at + 4 ..][0..e.key.str.len], e.key.str.slice());
                    at += 4 + e.key.str.len;
                }
            }
        }
        return;
    }
    var at: usize = 0;
    for (layout.keys.images(), 0..) |km, i| {
        const bits = fastKeyBits(layout, e, i);
        dst[at] = @intFromBool(bits != null);
        at += 1;
        if (bits == null and layout.key_stride_fixed == 0) continue;
        const value = dst[at..][0..km.image.valueBytes()];
        if (bits) |b| km.image.write(b, value) else @memset(value, 0);
        at += value.len;
    }
}

fn fastEntryAcc(layout: *const Layout, e: anytype, ci: usize) expr_agg.Accumulator {
    const cm = layout.calls[ci];
    const li = switch (cm.slot) {
        .group_count => return .{ .count = e.count },
        .general_lane => |idx| idx,
        .f64_value => unreachable,
    };
    const n = laneCount(e, li);
    const sum = e.lanes[li];
    var ds: expr_agg.DecSum = .{};
    if (n != 0) ds.add(sum, n);
    return switch (cm.op) {
        .count_star, .count_val => .{ .count = n },
        .sum_i => .{ .sum_i = if (n == 0) null else sum },
        .avg_i => .{ .avg = if (n == 0) .{} else expr_agg.AvgState.fromInt(sum, n) },
        .sum_d => .{ .sum_d = ds },
        .avg_d => .{ .avg_d = ds },
        .min_i, .max_i => blk: {
            const v = extremeValue(e, cm.op, li);
            const x: ?i128 = if (v == .null_val) null else v.i;
            break :blk if (cm.op == .min_i) .{ .min_i = x } else .{ .max_i = x };
        },
        .min_f, .max_f => blk: {
            const v = extremeValue(e, cm.op, li);
            const x: ?f64 = if (v == .null_val) null else v.f;
            break :blk if (cm.op == .min_f) .{ .min_f = x } else .{ .max_f = x };
        },
        else => unreachable,
    };
}

fn fastF64EntryAcc(layout: *const Layout, e: anytype, ci: usize) expr_agg.Accumulator {
    const cm = layout.calls[ci];
    const vi = switch (cm.slot) {
        .group_count => return .{ .count = e.count },
        .general_lane => return if (e.lanes.len > 0) fastEntryAcc(layout, e, ci) else unreachable,
        .f64_value => |idx| idx,
    };
    const n = e.agg_count[vi];
    const fs = e.fsum[vi];
    return switch (cm.op) {
        .count_val => .{ .count = n },
        .sum_f => .{ .sum_f = if (n == 0) null else fs },
        .avg_f => .{ .avg = if (n == 0) .{} else expr_agg.AvgState.fromFloat(fs, n) },
        else => unreachable,
    };
}

/// Phase-2 entry specs. `mergePartition`, `FastHeap` and `runPhase2` monomorphize per spec, so the merge probe
/// loop carries no runtime entry-layout switch.
fn IntSpec(comptime Lane: type, comptime n_lanes: usize) type {
    return struct {
        const Entry = FastEntry(Lane, n_lanes);
        const Chunks = ChunkList(Entry, 128);
        /// A lone key or a packed INT32 pair.
        const Key = u64;
        const spills = false;
        /// Integer lanes are exact, so partials may merge in any order.
        const ordered = false;
        /// Partials may span work items; a new item only re-arms the local table's bypass heuristic.
        const flush_per_item = false;

        fn localCap(max_slab: usize, est_groups: ?u64) usize {
            return cachedLocalCap(@sizeOf(Entry), max_slab, est_groups);
        }
        const orderValue = fastOrderValue;
        const acc = fastEntryAcc;

        inline fn append(c: *Chunks, pool: *SlabPool, e: Entry, _: u32) !void {
            try c.append(pool, e);
        }

        /// A row's integer SUM lanes. The entry has no NULL-key slot, so a NULL key declines the fold. `admit` picks
        /// the lane width from the value type, so a lane cannot overflow (`laneIsWide`).
        const Values = struct {
            lanes: [n_lanes]FastLaneReader = undefined,
            n_lanes: u8,

            /// Expression and FILTER lanes take the general entry, so `IntSpec` sees bare non-null columns only.
            fn init(sb: SelectedBatch, lookup: []const ?usize, layout: *const Layout, _: Allocator) !Values {
                var v: Values = .{ .n_lanes = layout.fast_lanes };
                for (v.lanes[0..v.n_lanes], layout.lane_values[0..v.n_lanes], layout.lane_filters[0..v.n_lanes]) |*lane, val_opt, flt| {
                    std.debug.assert(flt == null);
                    const val = val_opt.?;
                    const batch_col = try validateBatchCol(sb.batch, lookup, val.source.col, true);
                    lane.* = try FastLaneReader.init(batch_col, val, sb.batch.num_rows, false);
                }
                return v;
            }

            inline fn row(v: Values, key: ?u64, ord: u32, r: usize) !Entry {
                const k = key orelse return error.DirectFoldFallback;
                var lanes: [n_lanes]Lane = undefined;
                inline for (&lanes, 0..) |*lane, i| lane.* = if (v.n_lanes > i) try v.lanes[i].read(Lane, r) else 0;
                return .{ .key = k, .first = ord, .count = 1, .lanes = lanes };
            }

            inline fn rowNoKey(v: Values, ord: u32, r: usize) !Entry {
                var lanes: [n_lanes]Lane = undefined;
                inline for (&lanes, 0..) |*lane, i| lane.* = if (v.n_lanes > i) try v.lanes[i].read(Lane, r) else 0;
                return .{ .key = 0, .first = ord, .count = 1, .lanes = lanes };
            }
        };
        inline fn countEntry(key: ?u64, ord: u32, count: u32) !Entry {
            const k = key orelse return error.DirectFoldFallback;
            return .{ .key = k, .first = ord, .count = count, .lanes = @splat(0) };
        }
        inline fn setKey(e: *Entry, key: ?u64) !void {
            e.key = key orelse return error.DirectFoldFallback;
        }
        inline fn hash(e: *const Entry) u64 {
            return mix64(e.key);
        }
        inline fn sameKey(a: *const Entry, b: *const Entry) bool {
            return a.key == b.key;
        }
        inline fn first(e: Entry) u32 {
            return e.first;
        }
        inline fn merge(dst: *Entry, src: *const Entry) error{LaneOverflow}!void {
            var lanes: [n_lanes]Lane = undefined;
            var overflow: u1 = 0;
            inline for (&lanes, dst.lanes, src.lanes) |*sum, d, l| {
                const r = @addWithOverflow(d, l);
                sum.* = r[0];
                // i128 lanes cannot overflow (`laneIsWide`); only i64 ones trust a footer.
                if (Lane == i64) overflow |= r[1];
            }
            if (overflow != 0) return error.LaneOverflow;
            dst.first = @min(dst.first, src.first);
            dst.count += src.count;
            dst.lanes = lanes;
        }
        const writeKey = writeFastKeys;
    };
}

const max_lane_bit: u32 = 1 << 31;
const present_mask: u32 = max_lane_bit - 1;

/// The general entry's lanes: per lane a sum, a MIN (held as `~v`) or a MAX with its count of values, the kind in the
/// count's top bit, so partials merge without the layout. `NumSpec` is these alone; the DOUBLE entry may carry them.
fn GeneralLanes(comptime n: comptime_int) type {
    return struct {
        lanes: [n]FastLaneReader = undefined,
        cols: [n]eval.Batch.Column = undefined,
        masks: [n]?[]const u64 = @splat(null),

        fn init(sb: SelectedBatch, lookup: []const ?usize, layout: *const Layout, scratch: Allocator) !@This() {
            var v: @This() = .{};
            for (0..layout.fast_lanes) |i| {
                var sel_hold: filter_selection.SelectionVector = undefined;
                const sel_ptr: ?*const filter_selection.SelectionVector = if (layout.lane_filters[i]) |flt| blk: {
                    sel_hold = try evalFilterMask(sb, lookup, scratch, flt);
                    v.masks[i] = sel_hold.mask;
                    break :blk &sel_hold;
                } else null;
                if (layout.lane_values[i]) |val| {
                    v.cols[i] = try valueColumn(sb, sel_ptr, lookup, scratch, val);
                    v.lanes[i] = try FastLaneReader.init(v.cols[i], val, sb.batch.num_rows, layout.lane_nullable[i]);
                }
            }
            return v;
        }

        const Row = struct { lanes: [n]i64, present: [n]u32 };

        inline fn row(v: @This(), layout: *const Layout, r: usize) !Row {
            var lanes: [n]i64 = undefined;
            var present: [n]u32 = undefined;
            inline for (&lanes, &present, 0..) |*lane, *count, i| {
                const kind = layout.lane_kinds[i];
                const kind_bit: u32 = if (kind == .sum) 0 else max_lane_bit;
                if (i >= layout.fast_lanes or !maskActive(v.masks[i], r)) {
                    lane.* = if (kind == .sum) 0 else std.math.minInt(i64);
                    count.* = kind_bit;
                } else if (layout.lane_values[i] == null) {
                    // `count(*) FILTER (WHERE p)`: zero column reads, counts active rows in `present[i]`.
                    lane.* = std.math.minInt(i64);
                    count.* = kind_bit | 1;
                } else if (layout.lane_nullable[i] and expr_agg.isRowNull(v.cols[i], r)) {
                    lane.* = if (kind == .sum) 0 else std.math.minInt(i64);
                    count.* = kind_bit;
                } else {
                    const x = try v.lanes[i].read(i64, r);
                    lane.* = if (kind == .min) ~x else x;
                    count.* = kind_bit | 1;
                }
            }
            return .{ .lanes = lanes, .present = present };
        }

        /// Two partials' lanes merged, checked before the caller writes any, so an overflow leaves its entry as it was.
        inline fn merged(lanes: *const [n]i64, present: *const [n]u32, src_lanes: *const [n]i64) error{LaneOverflow}![n]i64 {
            var out: [n]i64 = undefined;
            var overflow: u1 = 0;
            inline for (&out, lanes.*, src_lanes.*, present.*) |*o, d, l, p| {
                const sum = @addWithOverflow(d, l);
                const is_max = p & max_lane_bit != 0;
                o.* = if (is_max) @max(d, l) else sum[0];
                overflow |= sum[1] & @intFromBool(!is_max);
            }
            if (overflow != 0) return error.LaneOverflow;
            return out;
        }
    };
}

/// The general integer entry: a NULL-able key and, per lane, a sum or a max (`LaneKind`) with its count of values,
/// so a lane over a NULL-able column reads NULL where none came. A lane's count carries its kind in the top bit
/// (counts stay below `fast_row_limit`), so partials merge without the layout. Wider than `IntSpec`'s, so only
/// queries that need it take it.
/// `n` i64 lanes: two, or eight for the queries that need more.
fn NumSpec(comptime K: type, comptime n: comptime_int) type {
    return struct {
        const Key = K;
        const spills = K == StrKey or K == NumStrKey;
        const Entry = extern struct {
            key: K,
            first_and_null: u32,
            count: u32,
            lanes: [n]i64,
            present: [n]u32,
        };
        const Chunks = ChunkList(Entry, 128);
        const ordered = false;
        const flush_per_item = false;
        const orderValue = fastOrderValue;
        const acc = fastEntryAcc;

        /// Without an estimate (plain pages, no dictionary) a string table stays large: a group that misses it spills its
        /// key bytes into the slab pool, which costs far more than a wider table does.
        fn localCap(max_slab: usize, est_groups: ?u64) usize {
            return cachedLocalCap(@sizeOf(Entry), max_slab, est_groups orelse if (spills) large_table_max_groups else null);
        }
        inline fn append(c: *Chunks, pool: *SlabPool, e: Entry, _: u32) !void {
            try c.append(pool, e);
        }

        const Values = struct {
            general: GeneralLanes(n),
            layout: *const Layout,

            fn init(sb: SelectedBatch, lookup: []const ?usize, layout: *const Layout, scratch: Allocator) !Values {
                return .{ .general = try .init(sb, lookup, layout, scratch), .layout = layout };
            }

            inline fn row(v: Values, key: anytype, ord: u32, r: usize) !Entry {
                const lanes = try v.general.row(v.layout, r);
                const keys = packKeys(K, key, ord);
                return .{ .key = keys[0], .first_and_null = keys[1], .count = 1, .lanes = lanes.lanes, .present = lanes.present };
            }

            inline fn rowNoKey(v: Values, ord: u32, r: usize) !Entry {
                const lanes = try v.general.row(v.layout, r);
                return .{ .key = undefined, .first_and_null = ord, .count = 1, .lanes = lanes.lanes, .present = lanes.present };
            }
        };
        inline fn countEntry(key: anytype, ord: u32, count: u32) !Entry {
            const keys = packKeys(K, key, ord);
            return .{ .key = keys[0], .first_and_null = keys[1], .count = count, .lanes = @splat(0), .present = @splat(0) };
        }
        inline fn setKey(e: *Entry, key: anytype) !void {
            const keys = packKeys(K, key, e.first_and_null);
            e.key = keys[0];
            e.first_and_null = keys[1];
        }
        const hash = keysHash;
        const sameKey = sameKeys;
        const first = firstOf;
        inline fn merge(dst: *Entry, src: *const Entry) error{LaneOverflow}!void {
            const lanes = try GeneralLanes(n).merged(&dst.lanes, &dst.present, &src.lanes);
            // Equal keys share the NULL bit, so the min of the packed words is the min ordinal with it.
            dst.first_and_null = @min(dst.first_and_null, src.first_and_null);
            dst.count += src.count;
            dst.lanes = lanes;
            inline for (&dst.present, src.present) |*d, c| d.* += c & present_mask;
        }
        const writeKey = writeFastKeys;
    };
}

const F64Spec = F64SpecOf([1]u64, 1, 0);

fn F64SpecOf(comptime K: type, comptime nv: comptime_int, comptime nl: comptime_int) type {
    return struct {
        const Key = K;
        const spills = K == StrKey or K == NumStrKey;
        const Entry = F64Entry(K, nv, nl);
        const Chunks = OrderedChunkList(Entry, 64);
        /// Neumaier sums depend on merge order: partials fold in `(work_item, sub)` order, identical for every `-j`.
        const ordered = true;
        /// The local table flushes when the work item changes: no partial spans two items, so `ordered` can sort them.
        const flush_per_item = true;

        fn localCap(_: usize, _: ?u64) usize {
            return canonical_local_cap;
        }
        const orderValue = fastF64OrderValue;
        const acc = fastF64EntryAcc;
        const writeKey = writeFastKeys;
        const hash = keysHash;
        const sameKey = sameKeys;
        const first = firstOf;

        inline fn append(c: *Chunks, pool: *SlabPool, e: Entry, item: u32) !void {
            try c.appendOrdered(pool, e, item);
        }

        /// A row's DOUBLE value. A one-row entry merges exactly as `F64Sum.add` folds the value (`merge` adds `comp`
        /// only when nonzero), so rows and partials share `merge`.
        /// Three values ride the four-value entry, and five to seven the eight-value one, the rest absent: never
        /// present, never read.
        const Values = struct {
            vcols: [nv]?eval.Batch.Column,
            vmasks: [nv]?[]const u64 = @splat(null),
            general: GeneralLanes(nl),
            layout: *const Layout,

            fn init(sb: SelectedBatch, lookup: []const ?usize, layout: *const Layout, scratch: Allocator) !Values {
                var v: Values = .{ .vcols = undefined, .general = .{}, .layout = layout };
                for (&v.vcols, &v.vmasks, layout.f64_values[0..nv], layout.f64_filters[0..nv]) |*vc, *vmask, val_opt, flt_opt| {
                    var sel_hold: filter_selection.SelectionVector = undefined;
                    const sel_ptr: ?*const filter_selection.SelectionVector = if (flt_opt) |flt| blk: {
                        sel_hold = try evalFilterMask(sb, lookup, scratch, flt);
                        vmask.* = sel_hold.mask;
                        break :blk &sel_hold;
                    } else null;
                    vc.* = if (val_opt) |val| try valueColumn(sb, sel_ptr, lookup, scratch, val) else null;
                }
                if (nl > 0) v.general = try .init(sb, lookup, layout, scratch);
                return v;
            }

            inline fn row(v: Values, key: anytype, ord: u32, r: usize) !Entry {
                const keys = packKeys(K, key, ord);
                var e: Entry = .{
                    .key = keys[0],
                    .first_and_null = keys[1],
                    .count = 1,
                    .agg_count = undefined,
                    .fsum = undefined,
                };
                inline for (v.vcols, v.vmasks, 0..) |opt, mask, i| {
                    const present = if (opt) |col| maskActive(mask, r) and !expr_agg.isRowNull(col, r) else false;
                    e.agg_count[i] = @intFromBool(present);
                    e.fsum[i] = if (present) F64Sum.init(try readFloatVal(opt.?, r)) else .{};
                }
                if (nl > 0) {
                    const lanes = try v.general.row(v.layout, r);
                    e.lanes = lanes.lanes;
                    e.present = lanes.present;
                }
                return e;
            }
        };
        inline fn merge(dst: *Entry, src: *const Entry) error{LaneOverflow}!void {
            if (nl > 0) {
                dst.lanes = try GeneralLanes(nl).merged(&dst.lanes, &dst.present, &src.lanes);
                inline for (&dst.present, src.present) |*d, c| d.* += c & present_mask;
            }
            // Equal keys share their NULL bits, so the min of the packed words is the min ordinal with them.
            dst.first_and_null = @min(dst.first_and_null, src.first_and_null);
            dst.count += src.count;
            inline for (0..nv) |i| if (src.agg_count[i] != 0) {
                if (dst.agg_count[i] == 0) dst.fsum[i] = src.fsum[i] else dst.fsum[i].merge(src.fsum[i]);
                dst.agg_count[i] += src.agg_count[i];
            };
        }
    };
}

/// Where an ordered node keeps its `(item, sub)`: data, so one sort serves every spec's node type.
const NodeOrder = struct {
    item: usize,
    sub: usize,

    inline fn key(o: NodeOrder, node: *const anyopaque) u64 {
        const base: [*]const u8 = @ptrCast(node);
        const item: *const u32 = @ptrCast(@alignCast(base + o.item));
        const sub: *const u32 = @ptrCast(@alignCast(base + o.sub));
        return @as(u64, item.*) << 32 | sub.*;
    }

    fn lessThan(o: NodeOrder, x: *const anyopaque, y: *const anyopaque) bool {
        return o.key(x) < o.key(y);
    }
};

/// The `(item, sub)` sort of `mergePartition`, compiled once: `std.mem.sort` per node type was a 16-37 KiB body each.
noinline fn sortNodesByOrder(nodes: []*const anyopaque, order: NodeOrder) void {
    std.mem.sort(*const anyopaque, nodes, order, NodeOrder.lessThan);
}

/// Ensures partition scratch buffers hold at least `want_slots` / `want_slots / 2` before a partition
/// begins (`len == 0`), freeing the smaller buffer before allocating so setup never holds old + new at once.
fn ensureMergeCap(
    comptime S: type,
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]S.Entry,
    want_slots: usize,
) !void {
    if (want_slots > slots.*.len) {
        a.free(slots.*);
        slots.* = &.{};
        slots.* = try a.alloc(u32, want_slots);
    }
    const want_entries = want_slots / 2;
    if (want_entries > entries.*.len) {
        a.free(entries.*);
        entries.* = &.{};
        entries.* = try a.alloc(S.Entry, want_entries);
    }
}

/// Folds every worker's partials for partition `part_idx` into `entries`; returns the group count.
fn mergePartition(
    comptime S: type,
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]S.Entry,
    nodes: *std.ArrayList(*const S.Chunks.Node),
    worker_states: []const WorkerState(S),
    part_idx: usize,
    hint_groups: usize,
    seed_groups: usize,
) !usize {
    const Node = S.Chunks.Node;
    nodes.clearRetainingCapacity();
    var part_partials: usize = 0;
    for (worker_states) |*ws| {
        var cur = ws.parts[part_idx].head;
        while (cur) |node| : (cur = node.next) {
            try nodes.append(a, node);
            part_partials += node.len;
        }
    }
    if (part_partials == 0) return 0;
    if (S.ordered) {
        comptime {
            std.debug.assert(@TypeOf(@as(Node, undefined).item) == u32);
            std.debug.assert(@TypeOf(@as(Node, undefined).sub) == u32);
            std.debug.assert(@offsetOf(Node, "item") % @alignOf(u32) == 0);
            std.debug.assert(@offsetOf(Node, "sub") % @alignOf(u32) == 0);
        }
        sortNodesByOrder(
            @ptrCast(nodes.items),
            .{ .item = @offsetOf(Node, "item"), .sub = @offsetOf(Node, "sub") },
        );
    }

    var active_slots: usize = if (hint_groups > 0)
        mergeSlotsForGroups(@min(part_partials, hint_groups +| hint_groups / 16 +| 16))
    else if (seed_groups > 0)
        mergeSlotsForGroups(@min(part_partials, seed_groups))
    else
        @min(mergeSlotsForGroups(part_partials), probe_init_slots);
    try ensureMergeCap(S, a, slots, entries, active_slots);

    var len: usize = 0;
    @memset(slots.*[0..active_slots], 0);
    for (nodes.items) |node| for (node.items[0..node.len]) |*item| {
        if (len * 2 >= active_slots) try growActiveTable(S, a, slots, entries, &active_slots, len);
        const mask = active_slots - 1;
        const slot_slice = slots.*[0..active_slots];
        const ent_slice = entries.*;
        const h = S.hash(item);
        var slot: usize = @intCast(h & mask);
        if (active_slots <= tagged_slots_max) {
            const tag = slotTag(h);
            while (true) : (slot = (slot + 1) & mask) {
                const cur = slot_slice[slot];
                if (cur == 0) {
                    ent_slice[len] = item.*;
                    slot_slice[slot] = tag | @as(u32, @intCast(len + 1));
                    len += 1;
                    break;
                }
                if ((cur & ~slot_idx_mask) != tag) continue;
                const dst = &ent_slice[(cur & slot_idx_mask) - 1];
                if (S.sameKey(dst, item)) {
                    try S.merge(dst, item);
                    break;
                }
            }
        } else {
            while (true) : (slot = (slot + 1) & mask) {
                const idx1 = slot_slice[slot];
                if (idx1 == 0) {
                    ent_slice[len] = item.*;
                    slot_slice[slot] = @intCast(len + 1);
                    len += 1;
                    break;
                }
                const dst = &ent_slice[idx1 - 1];
                if (S.sameKey(dst, item)) {
                    try S.merge(dst, item);
                    break;
                }
            }
        }
    };
    return len;
}

fn growActiveTable(
    comptime S: type,
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]S.Entry,
    active_slots: *usize,
    len: usize,
) !void {
    const new_active = active_slots.* * 2;
    const tagged = new_active <= tagged_slots_max;
    const mask = new_active - 1;
    // Grow within an already-allocated backing buffer with zero heap allocations.
    const in_place = new_active <= slots.*.len and new_active / 2 <= entries.*.len;
    const dst_slots = if (in_place) slots.*[0..new_active] else try a.alloc(u32, new_active);
    errdefer if (!in_place) a.free(dst_slots);
    if (!in_place and new_active / 2 > entries.*.len) {
        const new_entries = try a.alloc(S.Entry, new_active / 2);
        @memcpy(new_entries[0..len], entries.*[0..len]);
        a.free(entries.*);
        entries.* = new_entries;
    }
    @memset(dst_slots, 0);
    for (entries.*[0..len], 0..) |*e, i| {
        const h = S.hash(e);
        var slot: usize = @intCast(h & mask);
        while (dst_slots[slot] != 0) slot = (slot + 1) & mask;
        const idx1: u32 = @intCast(i + 1);
        dst_slots[slot] = if (tagged) slotTag(h) | idx1 else idx1;
    }
    if (!in_place) {
        a.free(slots.*);
        slots.* = dst_slots;
    }
    active_slots.* = new_active;
}

/// Phase-1 workers of one spec and their type-erased scan sinks. Only these, the sinks and `runPhase2` are
/// monomorphized; the scan driver and the answer build in `runCharged` stay spec-free.
fn Workers(comptime S: type) type {
    return struct {
        const Spec = S;

        states: []WorkerState(S) = &.{},
        ready: usize = 0,

        fn start(
            self: *@This(),
            scratch: std.mem.Allocator,
            ca: std.mem.Allocator,
            layout: *const Layout,
            n_parts: usize,
            item_bases: []const u64,
            record_sinks: []consumer.RecordSink,
            max_slab: usize,
            est_groups: ?u64,
        ) !void {
            self.states = try scratch.alloc(WorkerState(S), record_sinks.len);
            for (self.states) |*ws| {
                try ws.init(ca, n_parts, max_slab, est_groups);
                self.ready += 1;
            }
            const sinks = try scratch.alloc(Sink(S), record_sinks.len);
            for (sinks, record_sinks, self.states) |*s, *rs, *ws| {
                s.* = .{ .worker = ws, .layout = layout, .item_bases = item_bases };
                rs.* = .{ .selected = .{
                    .ctx = s,
                    .startFn = Sink(S).startErased,
                    .batchFn = Sink(S).batchErased,
                    .gather_partial = false,
                } };
            }
        }

        fn deinit(self: *@This()) void {
            const live = self.states[0..self.ready];
            if (live.len > 1) {
                _ = spawn_util.runTree(WorkerState(S), live, .{ .stack_size = 256 << 10 }, WorkerState(S).deinit);
            }
            for (live) |*ws| ws.deinit();
            self.ready = 0;
        }
    };
}

const SpecKind = enum {
    int,
    wide1,
    wide2,
    general,
    general2,
    str,
    num_str,
    general8,
    general2_8,
    str8,
    num_str8,
    f64,
    f64_2,
    str_f64,
    num_str_f64,
    f64v2,
    f64_2v2,
    str_f64v2,
    num_str_f64v2,
    f64v4,
    f64_2v4,
    str_f64v4,
    num_str_f64v4,
    f64v8,
    f64_2v8,
    str_f64v8,
    num_str_f64v8,
    /// DOUBLE values beside general lanes, `n` of each: the most either needs, rounded up to 2, 4 or 8.
    mix2,
    mix2_2,
    str_mix2,
    num_str_mix2,
    mix4,
    mix2_4,
    str_mix4,
    num_str_mix4,
    mix8,
    mix2_8,
    str_mix8,
    num_str_mix8,
};

comptime {
    std.debug.assert(@typeInfo(SpecKind).@"enum".field_names.len == 39);
}

fn specKind(layout: *const Layout) SpecKind {
    const two = layout.keys.two();
    const str = layout.keys == .str;
    const num_str = layout.keys == .num_str;
    if (layout.isF64() and layout.fast_lanes > 0) {
        const n = @max(layout.f64_len, layout.fast_lanes);
        return if (n <= 2)
            (if (two) .mix2_2 else if (str) .str_mix2 else if (num_str) .num_str_mix2 else .mix2)
        else if (n <= 4)
            (if (two) .mix2_4 else if (str) .str_mix4 else if (num_str) .num_str_mix4 else .mix4)
        else if (two) .mix2_8 else if (str) .str_mix8 else if (num_str) .num_str_mix8 else .mix8;
    }
    if (layout.isF64()) return if (layout.f64_len <= 1)
        (if (two) .f64_2 else if (str) .str_f64 else if (num_str) .num_str_f64 else .f64)
    else if (layout.f64_len == 2)
        (if (two) .f64_2v2 else if (str) .str_f64v2 else if (num_str) .num_str_f64v2 else .f64v2)
    else if (layout.f64_len <= 4)
        (if (two) .f64_2v4 else if (str) .str_f64v4 else if (num_str) .num_str_f64v4 else .f64v4)
    else if (two) .f64_2v8 else if (str) .str_f64v8 else if (num_str) .num_str_f64v8 else .f64v8;
    if (layout.general) return if (layout.fast_lanes <= 2)
        (if (two) .general2 else if (str) .str else if (num_str) .num_str else .general)
    else if (two) .general2_8 else if (str) .str8 else if (num_str) .num_str8 else .general8;
    if (!layout.wide_lanes) return .int;
    return if (layout.fast_lanes == 1) .wide1 else .wide2;
}

fn Spec(comptime kind: SpecKind) type {
    return switch (kind) {
        // Two i64 lanes and one i128 lane both make a 32-byte entry; only two i128 lanes need 48.
        .int => IntSpec(i64, 2),
        .wide1 => IntSpec(i128, 1),
        .wide2 => IntSpec(i128, 2),
        .general => NumSpec([1]u64, 2),
        .general2 => NumSpec([2]u64, 2),
        .str => NumSpec(StrKey, 2),
        .num_str => NumSpec(NumStrKey, 2),
        .general8 => NumSpec([1]u64, 8),
        .general2_8 => NumSpec([2]u64, 8),
        .str8 => NumSpec(StrKey, 8),
        .num_str8 => NumSpec(NumStrKey, 8),
        .f64 => F64Spec,
        .f64_2 => F64SpecOf([2]u64, 1, 0),
        .str_f64 => F64SpecOf(StrKey, 1, 0),
        .num_str_f64 => F64SpecOf(NumStrKey, 1, 0),
        .f64v2 => F64SpecOf([1]u64, 2, 0),
        .f64_2v2 => F64SpecOf([2]u64, 2, 0),
        .str_f64v2 => F64SpecOf(StrKey, 2, 0),
        .num_str_f64v2 => F64SpecOf(NumStrKey, 2, 0),
        .f64v4 => F64SpecOf([1]u64, 4, 0),
        .f64_2v4 => F64SpecOf([2]u64, 4, 0),
        .str_f64v4 => F64SpecOf(StrKey, 4, 0),
        .num_str_f64v4 => F64SpecOf(NumStrKey, 4, 0),
        .f64v8 => F64SpecOf([1]u64, 8, 0),
        .f64_2v8 => F64SpecOf([2]u64, 8, 0),
        .str_f64v8 => F64SpecOf(StrKey, 8, 0),
        .num_str_f64v8 => F64SpecOf(NumStrKey, 8, 0),
        .mix2 => F64SpecOf([1]u64, 2, 2),
        .mix2_2 => F64SpecOf([2]u64, 2, 2),
        .str_mix2 => F64SpecOf(StrKey, 2, 2),
        .num_str_mix2 => F64SpecOf(NumStrKey, 2, 2),
        .mix4 => F64SpecOf([1]u64, 4, 4),
        .mix2_4 => F64SpecOf([2]u64, 4, 4),
        .str_mix4 => F64SpecOf(StrKey, 4, 4),
        .num_str_mix4 => F64SpecOf(NumStrKey, 4, 4),
        .mix8 => F64SpecOf([1]u64, 8, 8),
        .mix2_8 => F64SpecOf([2]u64, 8, 8),
        .str_mix8 => F64SpecOf(StrKey, 8, 8),
        .num_str_mix8 => F64SpecOf(NumStrKey, 8, 8),
    };
}

const AnyWorkers = union(SpecKind) {
    int: Workers(Spec(.int)),
    wide1: Workers(Spec(.wide1)),
    wide2: Workers(Spec(.wide2)),
    general: Workers(Spec(.general)),
    general2: Workers(Spec(.general2)),
    str: Workers(Spec(.str)),
    num_str: Workers(Spec(.num_str)),
    general8: Workers(Spec(.general8)),
    general2_8: Workers(Spec(.general2_8)),
    str8: Workers(Spec(.str8)),
    num_str8: Workers(Spec(.num_str8)),
    f64: Workers(Spec(.f64)),
    f64_2: Workers(Spec(.f64_2)),
    str_f64: Workers(Spec(.str_f64)),
    num_str_f64: Workers(Spec(.num_str_f64)),
    f64v2: Workers(Spec(.f64v2)),
    f64_2v2: Workers(Spec(.f64_2v2)),
    str_f64v2: Workers(Spec(.str_f64v2)),
    num_str_f64v2: Workers(Spec(.num_str_f64v2)),
    f64v4: Workers(Spec(.f64v4)),
    f64_2v4: Workers(Spec(.f64_2v4)),
    str_f64v4: Workers(Spec(.str_f64v4)),
    num_str_f64v4: Workers(Spec(.num_str_f64v4)),
    f64v8: Workers(Spec(.f64v8)),
    f64_2v8: Workers(Spec(.f64_2v8)),
    str_f64v8: Workers(Spec(.str_f64v8)),
    num_str_f64v8: Workers(Spec(.num_str_f64v8)),
    mix2: Workers(Spec(.mix2)),
    mix2_2: Workers(Spec(.mix2_2)),
    str_mix2: Workers(Spec(.str_mix2)),
    num_str_mix2: Workers(Spec(.num_str_mix2)),
    mix4: Workers(Spec(.mix4)),
    mix2_4: Workers(Spec(.mix2_4)),
    str_mix4: Workers(Spec(.str_mix4)),
    num_str_mix4: Workers(Spec(.num_str_mix4)),
    mix8: Workers(Spec(.mix8)),
    mix2_8: Workers(Spec(.mix2_8)),
    str_mix8: Workers(Spec(.str_mix8)),
    num_str_mix8: Workers(Spec(.num_str_mix8)),
};

const Phase2 = struct {
    slots: []MergedSlot,
    accs: []expr_agg.Accumulator,
    key_bytes: []u8,
    flushes: u64,
    entries: u64,
    merge_workers: usize,
    peak: usize,
};

/// Phase 2: tasks claim partitions, merge each across workers, and keep either a top-k heap or every group.
/// The survivors become fixed-width keys plus accumulators for the shared row builder.
fn runPhase2(
    comptime S: type,
    scratch: std.mem.Allocator,
    ca: std.mem.Allocator,
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    args: MultiAggArgs,
    workers: *Workers(S),
    fold_budget: *const core_memory.SharedBudget,
    ledger: *core_memory.SharedBudget,
    requested_workers: usize,
    can_leave: bool,
    sink: ?Drain,
    post_plan: ?*const result_program.PostPlan,
) !Phase2 {
    const w_states = workers.states;
    var flushes: u64 = 0;
    var flushed_entries: u64 = 0;
    for (w_states) |*ws| {
        try ws.flush();
        flushes += ws.partials_flushed;
        flushed_entries += ws.entries_flushed;
    }
    // Derive Phase 2 merge concurrency from remaining ledger headroom so live merge tables never spike past budget.
    const n_parts = w_states[0].parts.len;
    const avg_partials: usize = std.math.divCeil(usize, @intCast(flushed_entries), @max(@as(usize, 1), n_parts)) catch 0;
    const cap_slots = @max(probe_init_slots, @min(merge_init_slots, mergeSlotsForGroups(avg_partials)));
    const per_merge = mergeWorkerTableBytes(@sizeOf(S.Entry), layout.keep_limit, cap_slots);
    const budget_merge_cap = @max(@as(usize, 1), ledger.available() / @max(@as(usize, 1), per_merge *| 2));
    const merge_workers = @max(1, @min(@min(requested_workers, n_parts), budget_merge_cap));
    // Where Phase 1 folded >=2x, clustered partials are mostly distinct groups: seed Partition 0 near average size,
    // capped by remaining headroom. Otherwise start small in L1d and let Partition 0's exact count size the rest.
    const seed_groups: usize = if (flushed_entries *| 2 <= layout.rows) blk: {
        const raw_seed = avg_partials +| avg_partials / 16 +| 16;
        const headroom_per_worker = ledger.available() / @max(@as(usize, 1), merge_workers *| 2);
        const entry_pair_bytes = 2 * @sizeOf(u32) + @sizeOf(S.Entry);
        const max_seed = headroom_per_worker / @max(@as(usize, 1), entry_pair_bytes);
        break :blk @min(raw_seed, max_seed);
    } else 0;

    const Heap = FastHeap(S);
    const heap_init: Heap = .{
        .cap = layout.keep_limit orelse 0,
        .layout = layout,
        .outputs = outputs,
        .order_keys = if (post_plan) |p| p.order_keys else args.result_order.keys,
        .post = post_plan,
    };
    const Task = struct {
        heap: Heap,
        having: ?*const expr_ast.Having,
        post: ?*const result_program.PostPlan,
        worker_states: []const WorkerState(S),
        n_parts: usize,
        seed_groups: usize,
        cursor: *std.atomic.Value(usize),
        child_alloc: std.mem.Allocator,
        fold_budget: *const core_memory.SharedBudget,
        peak: usize = 0,
        worker: usize,
        sink: ?Drain,
        /// Without a LIMIT, each partition's groups at their exact size: the bytes held, and so the budget that
        /// refuses them, do not depend on how many tasks merge (one grown list per task would).
        groups: [][]S.Entry,
        err: ?anyerror = null,

        fn deinit(t: *@This()) void {
            t.heap.items.deinit(t.child_alloc);
            t.heap.items = .empty;
        }

        fn runTask(t: *@This()) void {
            t.mergeClaimed() catch |e| {
                t.err = e;
            };
        }

        fn mergeClaimed(t: *@This()) !void {
            const a = t.child_alloc;
            var slots: []u32 = &.{};
            defer a.free(slots);
            var entries: []S.Entry = &.{};
            defer a.free(entries);
            var hint_groups: usize = 0;
            var nodes: std.ArrayList(*const S.Chunks.Node) = .empty;
            defer nodes.deinit(a);
            while (true) {
                const pid = t.cursor.fetchAdd(1, .monotonic);
                if (pid >= t.n_parts) return t.heap.cut();
                const len = try mergePartition(S, a, &slots, &entries, &nodes, t.worker_states, pid, hint_groups, t.seed_groups);
                if (len > 0) hint_groups = @max(hint_groups, len);
                try declineOverflow(S, entries[0..len]);
                const kept = if (t.post) |p|
                    try keepPost(S, p, t.heap.layout, t.heap.outputs, entries[0..len])
                else
                    keepHaving(S, t.having, t.heap.layout, t.heap.outputs, entries[0..len]);
                if (t.sink) |to| {
                    try to.groups(S, a, t.worker, t.heap.layout, t.heap.outputs, kept);
                } else if (t.heap.layout.keep_limit == null) {
                    t.groups[pid] = try a.dupe(S.Entry, kept);
                } else for (kept) |item| try t.heap.offer(a, item);
                t.peak = @max(t.peak, t.fold_budget.used.load(.monotonic));
            }
        }
    };

    var cursor = std.atomic.Value(usize).init(0);
    const part_groups = try scratch.alloc([]S.Entry, if (layout.keep_limit == null) n_parts else 0);
    @memset(part_groups, &.{});
    defer for (part_groups) |g| ca.free(g);
    const tasks = try scratch.alloc(Task, merge_workers);
    if (sink) |s| s.to.begin(s.to.ctx, ledger, merge_workers) catch return error.GroupSinkDeclined;
    for (tasks, 0..) |*t, i| t.* = .{
        .worker = i,
        .sink = sink,
        .heap = heap_init,
        .having = args.result_order.having,
        .post = post_plan,
        .groups = part_groups,
        .worker_states = w_states,
        .n_parts = n_parts,
        .seed_groups = seed_groups,
        .cursor = &cursor,
        .child_alloc = ca,
        .fold_budget = fold_budget,
    };
    defer for (tasks) |*t| t.deinit();
    if (tasks.len == 1 or !spawn_util.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.runTask)) {
        for (tasks) |*t| t.runTask();
    }
    for (tasks) |t| if (t.err) |e| return e;
    var phase2_peak: usize = fold_budget.used.load(.monotonic);
    for (tasks) |t| phase2_peak = @max(phase2_peak, t.peak);

    if (sink != null) {
        for (tasks) |*t| t.deinit();
        workers.deinit();
        return .{
            .slots = &.{},
            .accs = &.{},
            .key_bytes = &.{},
            .flushes = flushes,
            .entries = flushed_entries,
            .merge_workers = merge_workers,
            .peak = phase2_peak,
        };
    }

    // Release Phase 1 partial slabs before materializing the merged output buffers, unless they hold spilled keys
    // or an exiting LIMIT process leaves them to exit cleanup.
    if (!S.spills and !can_leave) workers.deinit();

    var final_heap = heap_init;
    defer final_heap.items.deinit(ca);
    var n_groups: usize = 0;
    if (layout.keep_limit != null) {
        for (tasks) |t| for (t.heap.items.items) |item| try final_heap.offer(ca, item);
        for (tasks) |*t| t.deinit();
        final_heap.cut();
        // At most `keep_limit` winners, once a query, under a total order (ties fall to the first ordinal): a heap
        // sort gives the same answer as pdq without a pdq instance, and its inlined comparator, per entry spec.
        final_heap.sortRange(final_heap.items.items);
        n_groups = final_heap.items.items.len;
    } else {
        for (tasks) |*t| t.deinit();
        for (part_groups) |g| {
            n_groups += g.len;
        }
    }

    const out_slots = try ca.alloc(MergedSlot, n_groups);
    errdefer ca.free(out_slots);
    const out_accs = try ca.alloc(expr_agg.Accumulator, n_groups * layout.calls.len);
    errdefer ca.free(out_accs);
    var key_len = n_groups * layout.key_stride_fixed;
    if (layout.key_stride_fixed == 0) {
        for (final_heap.items.items) |*e| key_len += keyBytes(layout, e);
        for (part_groups) |g| for (g) |*e| {
            key_len += keyBytes(layout, e);
        };
    }
    const key_bytes = try ca.alloc(u8, key_len);
    errdefer ca.free(key_bytes);
    phase2_peak = @max(phase2_peak, fold_budget.used.load(.monotonic));
    const out: Phase2 = .{
        .slots = out_slots,
        .accs = out_accs,
        .key_bytes = key_bytes,
        .flushes = flushes,
        .entries = flushed_entries,
        .merge_workers = merge_workers,
        .peak = phase2_peak,
    };
    var key_at: usize = 0;
    const Emit = struct {
        fn groups(lay: *const Layout, o: Phase2, kb: []u8, at: *usize, start: usize, src: []const S.Entry) void {
            const calls_len = lay.calls.len;
            for (src, start..) |*ep, gi| {
                const e = ep.*;
                const key = kb[at.*..][0..keyBytes(lay, ep)];
                at.* += key.len;
                S.writeKey(lay, e, key);
                for (o.accs[gi * calls_len ..][0..calls_len], 0..) |*acc, ci| acc.* = S.acc(lay, e, ci);
                o.slots[gi] = .{ .key = key, .first = S.first(e), .idx = gi * calls_len };
            }
        }
    };
    if (layout.keep_limit != null) {
        Emit.groups(layout, out, key_bytes, &key_at, 0, final_heap.items.items);
    } else {
        var gi: usize = 0;
        for (part_groups) |*g| {
            Emit.groups(layout, out, key_bytes, &key_at, gi, g.*);
            gi += g.len;
            ca.free(g.*);
            g.* = &.{};
        }
        workers.deinit();
        if (!args.unordered) try sortSlotsByFirst(ca, out.slots, w_states.len);
        return out;
    }
    if (!can_leave) workers.deinit();
    return out;
}

/// Hands a partition's groups to a `GroupSink` as they finish.
const Drain = struct {
    to: types.GroupSink,
    /// The columns the sink reads, and their types.
    reads: []const usize,
    types: []const GroupColType,

    /// Whether `args.group_sink` takes the groups of `outputs`, all of them.
    fn init(scratch: Allocator, args: MultiAggArgs, layout: *const Layout, outputs: []const BoundOutputColumn, cols: []const GroupColType) !?Drain {
        const to = args.group_sink orelse return null;
        if (layout.keep_limit != null or args.result_order.hidden.len != 0 or args.result_order.post or !types.allRescannable(args.inputs)) return null;
        const n_keys: usize = switch (layout.keys) {
            .each, .pair_i32 => |ks| ks.len,
            .str => 1,
            .num_str => 2,
        };
        const reads = to.takes(to.ctx, outputs, cols, n_keys) orelse return null;
        const read_types = try scratch.alloc(GroupColType, reads.len);
        for (reads, read_types) |ci, *ty| ty.* = cols[ci];
        return .{ .to = to, .reads = reads, .types = read_types };
    }

    fn groups(d: Drain, comptime S: type, a: Allocator, worker: usize, layout: *const Layout, outputs: []const BoundOutputColumn, entries: []const S.Entry) !void {
        d.put(S, a, worker, layout, outputs, entries) catch return error.GroupSinkDeclined;
    }

    fn put(d: Drain, comptime S: type, a: Allocator, worker: usize, layout: *const Layout, outputs: []const BoundOutputColumn, entries: []const S.Entry) !void {
        if (entries.len == 0) return;
        if (d.reads.len == 0) return d.to.consume(d.to.ctx, worker, .{ .rows = entries.len, .columns = &.{} }, &.{});
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var lo: usize = 0;
        while (lo < entries.len) : (lo += types.row_block) {
            _ = arena.reset(.retain_capacity);
            const part = entries[lo..@min(entries.len, lo + types.row_block)];
            const ta = arena.allocator();
            var answer: TypedAnswer = undefined;
            try TypedAnswer.init(ta, d.types, part.len, &answer, 1);
            for (answer.columns, d.types, d.reads) |*col, ty, ci| for (part, 0..) |*e, i|
                try TypedAnswer.put(col, ty, i, S.orderValue(layout, outputs, e, ci));
            try answer.seal(d.types);
            const first = try ta.alloc(u32, part.len);
            for (part, first) |*e, *f| f.* = S.first(e.*);
            try d.to.consume(d.to.ctx, worker, answer, first);
        }
    }
};

/// The fold adds DOUBLEs in its own order, so where finite values overflow a sum it stops, before HAVING or a LIMIT
/// reads one, and the query runs again on the hash route.
fn declineOverflow(comptime S: type, entries: []const S.Entry) error{DirectFoldFallback}!void {
    if (!@hasField(S.Entry, "fsum")) return;
    for (entries) |*e| for (e.fsum) |f| if (f.overflowed()) return error.DirectFoldFallback;
}

fn havingInBounds(h: expr_ast.Having, n_outputs: usize) bool {
    return switch (h) {
        .all, .any => |terms| for (terms) |t| {
            if (!havingInBounds(t, n_outputs)) break false;
        } else true,
        .null_check => |nc| nc.column < n_outputs,
        .cmp => |c| c.column < n_outputs,
        .cmp_col => |c| c.left < n_outputs and c.right < n_outputs,
    };
}

/// The groups HAVING keeps, compacted in place. It runs before the heap ranks, so a LIMIT's winners are the
/// survivors' (`ResultProgram.cutOrder`'s `having_keep`); it reads each value as the answer shows it (`S.orderValue`),
/// so the answer's own HAVING drops nothing more.
fn keepHaving(
    comptime S: type,
    having: ?*const expr_ast.Having,
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    entries: []S.Entry,
) []S.Entry {
    const h = having orelse return entries;
    const Row = struct {
        layout: *const Layout,
        outputs: []const BoundOutputColumn,
        e: *const S.Entry,
        pub fn at(r: @This(), col: usize) AggValue {
            return S.orderValue(r.layout, r.outputs, r.e, col);
        }
    };
    var n: usize = 0;
    for (entries) |*e| {
        const row: Row = .{ .layout = layout, .outputs = outputs, .e = e };
        if (result_program.ResultProgram.truth(h.*, row) != true) continue;
        entries[n] = e.*;
        n += 1;
    }
    return entries[0..n];
}

/// Phase 2 post-aggregate filter & fault check: evaluates HAVING-referenced derived columns, tests HAVING,
/// and evaluates remaining derived columns on survivors so any overflow or type error falls back cleanly to
/// `ResultProgram.finishPost` rather than getting hidden by a LIMIT cut.
fn keepPost(
    comptime S: type,
    post: *const result_program.PostPlan,
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    entries: []S.Entry,
) error{DirectFoldFallback}![]S.Entry {
    const Row = struct {
        layout: *const Layout,
        outputs: []const BoundOutputColumn,
        e: *const S.Entry,
        pub fn at(r: @This(), col: usize) AggValue {
            return S.orderValue(r.layout, r.outputs, r.e, col);
        }
    };
    var n: usize = 0;
    for (entries) |*e| {
        const keep = post.filterAndCheck(Row{ .layout = layout, .outputs = outputs, .e = e }) catch
            return error.DirectFoldFallback;
        if (!keep) continue;
        entries[n] = e.*;
        n += 1;
    }
    return entries[0..n];
}

/// A quarter of the worker's L2 holds the local table by default (160-224 KiB on 1 MiB L2, keeping high-cardinality
/// numeric shapes and `g/s_hi_sumint` fast and bounded). When route choice estimates medium group counts that outgrow
/// `L2 / 4` (3/4 load) but fit within `large_table_max_groups` (`12,288` for `16,384` entries, e.g. `ndv=10K` with 30%
/// plain pages at `-j1`), promote to `max_slab` up to `max_local_cap` instead of spilling to `SlabPool`.
fn cachedLocalCap(entry_bytes: usize, max_slab: usize, est_groups: ?u64) usize {
    const l2 = hw.l2BytesPerWorkerOrDefault();
    const l2_budget = l2 / 4;
    const stride = entry_bytes + 2 * @sizeOf(u32);
    const l2_cap = std.math.floorPowerOfTwo(usize, @max(1, l2_budget / stride));
    if (est_groups) |est| {
        if (est > (l2_cap * 3) / 4 and est <= large_table_max_groups and l2 >= 256 << 10 and max_slab >= 512 << 10) {
            return @min(max_local_cap, std.math.floorPowerOfTwo(usize, @max(1, @max(l2_budget, max_slab) / stride)));
        }
    }
    return l2_cap;
}

fn localCapEstimate(ndv_stat: ?ndv.Stat) ?u64 {
    const st = ndv_stat orelse return null;
    if (st.estimate) |n| return n;
    if (st.confidence == .upper_bound and st.hi <= large_table_max_groups) return st.hi;
    return st.widest_dict;
}

/// The L2 a DOUBLE fold sizes its partitions by: its memory estimate picks its route under a tight budget
/// (`selectForAuto`), and a DOUBLE route may not depend on the host.
const canonical_f64_l2_bytes: usize = 1 << 20;

fn routeL2Bytes(is_f64: bool) usize {
    return if (is_f64) canonical_f64_l2_bytes else hw.l2BytesPerWorkerOrDefault();
}

fn partitionCount(rows: usize, entry_bytes: usize, is_f64: bool) usize {
    const want = std.math.divCeil(usize, rows *| entry_bytes, @max(1, routeL2Bytes(is_f64))) catch max_parts;
    return std.math.ceilPowerOfTwo(usize, std.math.clamp(want, min_parts, max_parts)) catch max_parts;
}

fn mergeWorkerTableBytes(entry_bytes: usize, keep_limit: ?usize, init_slots: usize) usize {
    const base = init_slots * @sizeOf(u32) + (init_slots / 2) * entry_bytes;
    // A cut buffers up to twice its keep before each select (`FastHeap.offer`).
    return base +| (if (keep_limit) |k| 2 *| k *| entry_bytes else 0);
}

/// The query's answer, or null before any read where the fold does not take its shape (`admit`). A fold that has begun
/// answers or stops the attempt, and `execute.zig: runMultiAggregate` alone runs one again.
pub fn run(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    est_groups: ?u64,
    membership_stats: membership.Stats,
    timings: Timings,
) !?MultiAggResult {
    var private: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private;
    const before = ledger.used.load(.monotonic);
    // Isolate direct_hash_fold's own allocations and worker decode draws in a child budget attached to
    // `ledger`. This enforces `ledger.limit`, updates `ledger.peak`, and catches any internal leak on
    // every exit even while a gated local reader concurrently charges/releases its read window on `ledger`.
    var fold_budget: core_memory.SharedBudget = .{ .limit = ledger.limit, .parent = ledger };
    var charged: core_memory.Charged = .{ .child = gpa, .budget = &fold_budget };
    var answer_charge: usize = 0;

    var left_fold = false;
    var piped = false;
    // Whatever ends it, a fold gives back all it drew, unless it leaves its tables for process exit with its answer.
    defer if (!left_fold) {
        std.debug.assert(fold_budget.used.load(.monotonic) == 0);
        if (args.start_reads == null) std.debug.assert(ledger.used.load(.monotonic) == before + answer_charge);
    };
    const out = runCharged(
        gpa,
        caller_arena,
        &charged,
        &fold_budget,
        ledger,
        args,
        metas,
        plan,
        work,
        calls,
        agg_sources,
        keys_opt,
        outputs_opt,
        requested_workers,
        est_groups,
        membership_stats,
        timings,
        &answer_charge,
        &left_fold,
        &piped,
    ) catch |e| {
        const why = charged.refusal(e);
        // With a sink beside it the fold held more than it does alone.
        if (why == error.ExceededMemoryBudget and piped) return error.GroupSinkDeclined;
        if (why == error.ExceededMemoryBudget) if (args.taken) |taken| {
            // Any direct fold that overruns on several workers tries one worker, which every -j runs alike, before
            // giving up to the incumbent, so the answering budget never drifts with `-j` (and DOUBLE keeps its
            // canonical tree).
            const serial = args.direct_fold_serial or args.estimate_serial or requested_workers <= 1;
            taken.insert(if (serial) .direct_hash_fold else .direct_fold_serial);
        };
        return why;
    };
    if (args.ledger == null and answer_charge != 0) {
        ledger.release(answer_charge);
        answer_charge = 0;
    }
    return out;
}

// Test-only counter: folds that began, admitted.
var test_run_attempts: std.atomic.Value(usize) = .init(0);
// Test-only counter: last worker count chosen in `runOnce`.
var test_last_workers: std.atomic.Value(usize) = .init(0);
// Test-only counter: number of times Phase-2b `drawExact(answer_charge)` refused at runtime.
var test_answer_draw_failed: std.atomic.Value(usize) = .init(0);

fn runCharged(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    charged: *core_memory.Charged,
    fold_budget: *core_memory.SharedBudget,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    est_groups: ?u64,
    membership_stats: membership.Stats,
    timings: Timings,
    answer_charge_out: *usize,
    left_fold_out: *bool,
    piped: *bool,
) !?MultiAggResult {
    left_fold_out.* = false;
    const ca = charged.allocator();
    var scratch_arena = std.heap.ArenaAllocator.init(ca);
    defer scratch_arena.deinit();
    const scratch = scratch_arena.allocator();

    const layout = (try admit(scratch, args, metas, plan, work, calls, keys_opt, outputs_opt)) orelse return null;
    if (@import("builtin").is_test) _ = test_run_attempts.fetchAdd(1, .monotonic);
    const keys = keys_opt.?;
    const outputs = outputs_opt.?;
    const is_f64 = layout.isF64();
    const entry_bytes: usize = switch (specKind(&layout)) {
        inline else => |k| @sizeOf(Spec(k).Entry),
    };
    const n_parts = partitionCount(layout.rows, entry_bytes, is_f64);
    const serial = args.direct_fold_serial or args.estimate_serial;
    const workers = if (serial) 1 else @max(1, @min(requested_workers, work.len));
    if (@import("builtin").is_test) test_last_workers.store(workers, .monotonic);

    const key_types = try scratch.alloc(KeyType, keys.len);
    for (keys, key_types) |key_expr, *kt| kt.* = keyTypeFromExpr(key_expr);
    const col_types_tmp = try scan_binding.groupColTypes(scratch, outputs, keys, calls, agg_sources, &metas[0]);
    var post_plan_val: result_program.PostPlan = undefined;
    const post_plan: ?*const result_program.PostPlan = if (args.result_order.post) blk: {
        if (args.bound_aggregate.layout) |lay| {
            if (lay.post_plan_err != null) return error.DirectFoldFallback;
            if (lay.post_plan) |*pp| {
                if (pp.width > result_program.max_post_cols) return error.DirectFoldFallback;
                break :blk pp;
            }
        }
        post_plan_val = result_program.PostPlan.init(
            scratch,
            args.select_cols.?,
            args.post_order.?,
            col_types_tmp,
            calls,
            agg_sources,
        ) catch return error.DirectFoldFallback;
        if (post_plan_val.width > result_program.max_post_cols) return error.DirectFoldFallback;
        break :blk &post_plan_val;
    } else null;
    const sink = try Drain.init(scratch, args, &layout, outputs, col_types_tmp);
    piped.* = sink != null;
    errdefer if (sink) |s| s.to.reset(s.to.ctx);

    const item_bases = try scratch.alloc(u64, work.len);
    var pos_cursor: u64 = 0;
    for (work, item_bases) |item, *base| {
        base.* = pos_cursor;
        pos_cursor += @intCast(metas[item.file].row_groups.items[item.rg].num_rows);
    }

    // One spec dispatch per query, at setup and at Phase 2; the scan reaches the workers through erased sinks.
    // Initializing every spec kind's workers at compile time takes more than the default quota.
    @setEvalBranchQuota(10000);
    var fold: AnyWorkers = switch (specKind(&layout)) {
        inline else => |k| @unionInit(AnyWorkers, @tagName(k), .{}),
    };
    var can_leave = layout.keep_limit != null and args.leave_regions and !std.debug.runtime_safety;
    var leave_fallback = false;
    var leave_fold = false;
    defer if (!leave_fold) switch (fold) {
        inline else => |*w| w.deinit(),
    };
    const max_slab = slabMaxBytes(ledger.limit);
    const record_sinks = try scratch.alloc(consumer.RecordSink, workers);
    switch (fold) {
        inline else => |*w| try w.start(scratch, ca, &layout, n_parts, item_bases, record_sinks, max_slab, est_groups),
    }
    const starts = try scratch.alloc(u32, work.len);
    @memset(starts, 0);

    var pass = args;
    pass.taken = null;
    pass.diag = null;
    pass.failure_probe = null;
    pass.ledger = fold_budget;
    pass.direct_hash_fold = .off;

    const prof = profile.threadOf(args.profiler, .main);
    const t0 = nowMonoNs();
    const scan = try record_workers.runRecordWorkers(
        null,
        gpa,
        scratch,
        pass,
        metas,
        plan,
        work,
        calls,
        keys,
        record_sinks,
        starts,
        outputs,
        timings,
    );
    const t1 = nowMonoNs();

    const merged = switch (fold) {
        inline else => |*w| try runPhase2(
            @TypeOf(w.*).Spec,
            scratch,
            ca,
            &layout,
            outputs,
            args,
            w,
            fold_budget,
            ledger,
            // Phase 2 merges on the workers Phase 1 ran on when serial, so one worker decides the whole run.
            if (serial) 1 else requested_workers,
            can_leave,
            sink,
            post_plan,
        ),
    };
    defer ca.free(merged.slots);
    defer ca.free(merged.accs);
    defer ca.free(merged.key_bytes);
    const total_flushes = merged.flushes;
    const total_entries_merged = merged.entries;
    const total_bytes_merged: u64 = total_entries_merged * @as(u64, entry_bytes);
    const merge_workers = merged.merge_workers;
    const kept_slots = merged.slots;
    const accs = merged.accs;
    const t2 = nowMonoNs();

    if (sink) |s| s.to.finish(s.to.ctx) catch return error.GroupSinkDeclined;

    var row_src: RowSource = .{
        .slots = kept_slots,
        .outputs = outputs,
        .result_width = args.result_width,
        .calls = calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = accs,
        .folded = true,
        .fixed_keys = layout.key_stride_fixed != 0,
    };

    const order = args.result_order;
    const as_is = !order.post and order.keys.len == 0 and order.limit == null and order.offset == 0 and order.having == null and
        order.hidden.len == 0;
    const typed = args.typed_answer and as_is and layout.keep_limit == null;

    var output: AggOutput = .{};
    errdefer output.deinit(gpa);
    var answer_charge: usize = 0;
    errdefer ledger.release(answer_charge);

    const reserved = if (typed) 0 else kept_slots.len *| (args.result_width -| outputs.len) *| @sizeOf(AggValue);
    const bytes = answerBytesParallel(kept_slots, col_types_tmp, key_types, typed, workers) +|
        outputNamesBytes(outputs);
    // Keeping `fold` live through the answer draw stays free only while `live + answer` remains within Phase 2's
    // already-observed peak (`merged.peak`); otherwise free `fold` first so Phase 2b stays inside `phase2b_peak`.
    // Keep the `drawExact` fallback below for concurrent holders on `ledger`.
    if (can_leave and fold_budget.used.load(.monotonic) +| bytes +| reserved > merged.peak) {
        switch (fold) {
            inline else => |*w| w.deinit(),
        }
        can_leave = false;
    }
    answer_charge = ledger.drawExact(bytes +| reserved) orelse blk: {
        if (can_leave) {
            switch (fold) {
                inline else => |*w| w.deinit(),
            }
            can_leave = false;
            leave_fallback = true;
            if (ledger.drawExact(bytes +| reserved)) |charge| break :blk charge;
        }
        if (reserved != 0) {
            row_src.result_width = 0;
            if (ledger.drawExact(bytes)) |charge| break :blk charge;
        }
        if (@import("builtin").is_test) _ = test_answer_draw_failed.fetchAdd(1, .monotonic);
        return error.ExceededMemoryBudget;
    };

    if (sink != null) {
        // The sink holds the groups.
    } else if (typed) {
        output.typed = .{ .rows = 0, .columns = &.{} };
        try buildGroupColumns(gpa, &output.typed.?, row_src, col_types_tmp, workers);
    } else {
        const out_rows = try gpa.alloc([]const AggValue, kept_slots.len);
        @memset(out_rows, &.{});
        output.group_rows = out_rows;
        try buildGroupRows(gpa, &output.slab, row_src, out_rows, workers, null);
    }
    const cols = try gpa.alloc([]const u8, outputs.len);
    @memset(cols, "");
    output.group_cols = cols;
    for (outputs, cols) |out, *col| col.* = try gpa.dupe(u8, out.name);

    const out_col_types = try caller_arena.dupe(GroupColType, col_types_tmp);
    for (work) |item| freeOwnedAccumulatorStrings(gpa, item.accumulators);

    var result_timings = scan.timings;
    result_timings.core.paths.unmark(.owner_groups);
    result_timings.core.paths.mark(.direct_hash_fold);
    if (is_f64) result_timings.core.paths.mark(.direct_hash_fold_f64);
    profile.record(prof, .merge, t1, t2, profile.args(.{ kept_slots.len, n_parts, total_flushes, total_bytes_merged, total_entries_merged }));
    leave_fold = can_leave;
    left_fold_out.* = leave_fold;
    if (args.probe_diag) {
        const peak = ledger.peak.load(.monotonic);
        std.debug.print(
            "{{\"type\":\"probe_g_counters\",\"route\":\"direct_hash_fold\",\"partials_flushed\":{d},\"entries_merged\":{d},\"bytes_merged\":{d},\"n_parts\":{d},\"kept_groups\":{d},\"keys\":\"{s}\",\"workers\":{d},\"merge_workers\":{d},\"ledger_peak\":{d},\"ledger_limit\":{d},\"leave_fallback\":{},\"left_fold\":{}}}\n",
            .{ total_flushes, total_entries_merged, total_bytes_merged, n_parts, kept_slots.len, @tagName(layout.keys), workers, merge_workers, peak, ledger.limit, leave_fallback, leave_fold },
        );
    }
    _ = t0;

    answer_charge_out.* = answer_charge;
    var bytes_in: u64 = 0;
    for (args.inputs) |in| bytes_in += if (in.logical_size != 0) in.logical_size else in.bytes.len;
    return .{
        .files_in = args.inputs.len,
        .rows_in = scan.rows_in,
        .rows_scanned = scan.rows_scanned,
        .rows_matched = scan.rows_matched,
        .bytes_in = bytes_in,
        .row_groups_in = scan.row_groups_in,
        .row_groups_pruned = scan.row_groups_pruned,
        .row_groups_full_match = scan.row_groups_full_match,
        .cols_stat_pruned = plan.cols_stat_pruned,
        .membership = membership_stats,
        .timings = result_timings,
        .output = output,
        .visible_cols = if (args.bound_aggregate.layout) |l|
            l.visible_count
        else if (args.result_order.hidden.len > 0)
            (if (args.select_cols) |sc| scan_binding.scanColumns(sc) else null)
        else
            null,
        .piped = sink != null,
        .part_agg = true,
        .state = .{
            .accumulators = &.{},
            .agg_calls = calls,
            .group_col_types = out_col_types,
            .agg_sources = agg_sources,
        },
    };
}

pub const AutoDecision = struct {
    use_direct: bool,
    incumbent: ?Incumbent = null,
    reason: FoldDecline,
    keys: []const u8 = "none",
    is_f64: bool = false,
    rows: u64 = 0,
    rg_count: usize = 0,
    ndv_hi: ?u64 = null,
    est_groups: ?u64 = null,
    covered_rows: u64 = 0,
    join_coded_key: bool = false,
    sample_rows: u64 = 0,
    sample_distinct: u64 = 0,
    local_groups_per_row: ?f64 = null,
    dense_active: bool = false,
    effective_workers: usize = 0,
    est_live_peak: u64 = 0,
    budget_available: u64 = 0,
    ledger_peak: u64 = 0,
};

const sample_row_limit = 4096;
const sample_min_rows = 256;
const sample_slots_len = 8192;

const SampleStats = struct {
    sampled: u64,
    distinct: u64,
    /// String keys: the bytes the sampled rows' keys serialize to, and those of the ones that spill (`StrKey`).
    key_bytes: u64 = 0,
    spill_bytes: u64 = 0,
};

const SampleOutcome = union(enum) {
    ok: SampleStats,
    budget,
    unknown,
};

const SampleSink = struct {
    layout: *const Layout,
    slots: [sample_slots_len]u32 = @splat(0),
    keys: [sample_row_limit]u64 = undefined,
    nulls: [sample_row_limit]u8 = undefined,
    distinct: usize = 0,
    sampled: usize = 0,
    key_bytes: u64 = 0,
    spill_bytes: u64 = 0,

    fn insert(self: *SampleSink, key: u64, key_is_null: bool) !void {
        if (self.sampled >= sample_row_limit) return error.SampleDone;
        self.sampled += 1;
        const null_u8: u8 = @intFromBool(key_is_null);
        const mask = sample_slots_len - 1;
        var slot: usize = @intCast(hashF64Key(key, key_is_null) & mask);
        while (true) {
            const cur = self.slots[slot];
            if (cur == 0) {
                const idx = self.distinct;
                self.keys[idx] = key;
                self.nulls[idx] = null_u8;
                self.slots[slot] = @intCast(idx + 1);
                self.distinct = idx + 1;
                break;
            }
            if (self.keys[cur - 1] == key and self.nulls[cur - 1] == null_u8) break;
            slot = (slot + 1) & mask;
        }
        if (self.sampled >= sample_row_limit) return error.SampleDone;
    }

    fn startErased(_: *anyopaque, _: u64, _: usize) void {}

    fn batchErased(ctx: *anyopaque, sb: SelectedBatch, lookup: []const ?usize) anyerror!void {
        const s: *SampleSink = @ptrCast(@alignCast(ctx));
        try sb.validate();
        if (sb.batch.num_rows == 0) return;
        switch (try KeyReader.init(s.layout.keys, sb.batch, lookup)) {
            inline else => |keys| try s.sampleRows(sb, keys),
        }
    }

    fn sampleRows(s: *SampleSink, sb: SelectedBatch, keys: anytype) !void {
        if (sb.selected) |sel| {
            for (sel.mask, 0..) |word_init, wi| {
                var word = word_init;
                while (word != 0) : (word &= word - 1) {
                    try s.insertKeys(try keys.read(wi * 64 + @as(usize, @ctz(word))));
                }
            }
        } else for (0..sb.batch.num_rows) |r| try s.insertKeys(try keys.read(r));
    }

    /// Two keys sample as one mixed key: the sample only estimates how often groups repeat.
    fn insertKeys(s: *SampleSink, keys: anytype) !void {
        if (@TypeOf(keys) == ?[]const u8) {
            const str = keys orelse "";
            s.key_bytes += if (keys == null) 1 else 5 + str.len;
            if (str.len > inline_str_bytes) s.spill_bytes += str.len;
            return s.insert(std.hash.Wyhash.hash(0, str), keys == null);
        }
        if (@TypeOf(keys) == KeyCell(NumStrKey)) {
            const str = keys.str orelse "";
            s.key_bytes += if (keys.str == null) 1 else 5 + str.len;
            if (str.len > inline_str_bytes) s.spill_bytes += str.len;
            const nulls = @as(u64, @intFromBool(keys.num == null)) | @as(u64, @intFromBool(keys.str == null)) << 1;
            return s.insert((keys.num orelse 0) ^ mix64(std.hash.Wyhash.hash(0, str) ^ nulls), nulls != 0);
        }
        if (@TypeOf(keys) == ?u64) return s.insert(keys orelse 0, keys == null);
        const nulls = @as(u64, @intFromBool(keys[0] == null)) | @as(u64, @intFromBool(keys[1] == null)) << 1;
        return s.insert((keys[0] orelse 0) ^ mix64((keys[1] orelse 0) ^ nulls), nulls != 0);
    }
};

/// Whether the sample can read `in` from its bytes: a gated input only through its planned bytes.
fn sampleReads(in: types.Input) bool {
    const bytes = in.plan_bytes orelse in.bytes;
    return !(in.gate != null and in.plan_bytes == null) and (in.logical_size == 0 or in.logical_size == bytes.len);
}

/// Bounded first-RG sample charged completely through `ledger` (all memory unwound before returning).
fn sampleFirstRg(
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    keys: []const expr_ast.Expr,
    layout: *const Layout,
) !SampleOutcome {
    const before = ledger.used.load(.monotonic);
    var sample_budget: core_memory.SharedBudget = .{ .limit = ledger.limit, .parent = ledger };
    defer {
        std.debug.assert(sample_budget.used.load(.monotonic) == 0);
        if (args.start_reads == null) std.debug.assert(ledger.used.load(.monotonic) == before);
    }

    var charged: core_memory.Charged = .{ .child = gpa, .budget = &sample_budget };
    const ca = charged.allocator();

    const state = ca.create(SampleSink) catch |e| switch (charged.refusal(e)) {
        error.ExceededMemoryBudget => return .budget,
        else => return e,
    };
    defer ca.destroy(state);
    state.* = .{ .layout = layout };

    const sink: consumer.RecordSink = .{ .selected = .{
        .ctx = state,
        .startFn = SampleSink.startErased,
        .batchFn = SampleSink.batchErased,
        .gather_partial = false,
    } };
    var dummy_table = expr_agg.GroupTable.init(ca, 0);
    defer dummy_table.deinit();

    const read = ca.alloc(bool, plan.filter_cols.len) catch |e| switch (charged.refusal(e)) {
        error.ExceededMemoryBudget => return .budget,
        else => return e,
    };
    defer ca.free(read);
    for (read, plan.filter_cols, plan.columns.read, 0..) |*r, f, whole, ci| {
        const is_key = for (keys) |k| {
            if (k.col_ref.col_idx == ci) break true;
        } else false;
        r.* = whole and (f or is_key);
    }
    const consumed = ca.alloc(bool, plan.filter_cols.len) catch |e| switch (charged.refusal(e)) {
        error.ExceededMemoryBudget => return .budget,
        else => return e,
    };
    defer ca.free(consumed);

    var rg_arena = consumer.RowGroupArena.init(ca);
    defer rg_arena.deinit();
    var scratch = consumer.DecodeScratch.init(ca);
    defer scratch.deinit();
    const avail = ledger.available();
    const cap = @min(args.decode_limit orelse (avail / 2), @max(@as(usize, 1 << 20), avail / 2));
    var budget: consumer.DecodeBudget = .{ .limit = cap };
    var timings: consumer.Timings = .{};

    var scanned_rgs: usize = 0;
    for (work) |item| {
        if (state.sampled >= sample_row_limit or scanned_rgs >= 4) break;
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        const decision = plan.decide(rg, meta);
        if (decision == .skip or rg.num_rows <= 0) continue;
        const in = args.inputs[item.file];
        if (!sampleReads(in)) return .unknown;
        const bytes = in.plan_bytes orelse in.bytes;

        scanned_rgs += 1;
        @memset(consumed, false);
        rg_arena.nextRowGroup();
        _ = consumer.scanRGForAgg(
            ca,
            .{
                .rg = rg,
                .file_index = item.file,
                .rg_index = item.rg,
                .meta = meta,
                .src = .{ .bytes = bytes, .byte_origin = 0 },
                .filter = plan.filterFor(decision),
                .read = read,
                .consumed = consumed,
            },
            plan.stats,
            .{
                .fast_levels = args.fast_levels,
                .level_runs = args.level_runs,
                .encoded = args.encoded,
                .expand_limit = @min(args.max_memory, avail),
            },
            .{ .grouped = .{
                .calls = &.{},
                .keys = keys,
                .table = &dummy_table,
                .pos_base = 0,
                .records = &sink,
            } },
            .{
                .defer_decode_errors = true,
                .decode_batch_rows = sample_row_limit,
                .force_sliced = true,
                .scratch = &scratch,
                .rg_arena = &rg_arena,
                .timings = &timings,
                .budget = &budget,
                .charged = ca,
                .planning_charged = ca,
                .ledger = &sample_budget,
            },
        ) catch |e| switch (charged.refusal(e)) {
            error.SampleDone => break,
            error.ExceededMemoryBudget => return .budget,
            error.OutOfMemory => return error.OutOfMemory,
            // The route that answers instead meets the fault at its own row and reports it.
            else => return .unknown,
        };
    }

    if (state.sampled < sample_min_rows) return .unknown;
    return .{ .ok = .{
        .sampled = @intCast(state.sampled),
        .distinct = @intCast(state.distinct),
        .key_bytes = state.key_bytes,
        .spill_bytes = state.spill_bytes,
    } };
}

/// What the footers say about how the run codes the keys, row group by row group: a key is coded where a dictionary
/// the footers show (`membership.dictionaryCodesChunk`) covers its chunk, and everywhere when it is an integer whose
/// footer bounds span fewer than `agg_coded.max_int_range` values (`codeIntRange` codes it by offset).
const KeyCoding = struct {
    /// Rows of the row groups whose every key is coded.
    rows: u64 = 0,
    /// A lone key's dictionary entries over the row groups, where the headers or the footers count them.
    entries: ?u64 = null,
    /// Every key is a small integer range.
    ranged: bool = false,
    /// What a run by codes hashes, in rows: each row of a row group where some key has no dictionary, and 2/5 for each
    /// dictionary entry of the others (of several keys, the widest one's, which the groups are at least). The footers'
    /// dictionary sizes count entries low where they are compressed.
    hashed: u64 = 0,
};

/// Whether the footers bound an integer key to fewer values than `agg_coded.max_int_range`.
fn rangeKey(args: MultiAggArgs, metas: []const schema.FileMetaData, work: []const WorkItem, key: expr_ast.ColRef) bool {
    if (args.scan_all or key.expr_type != .i64 or key.unsigned_64) return false;
    const b = owner_support.footerIntBounds(metas, work, key) orelse return false;
    return b.hi - b.lo < agg_coded.max_int_range;
}

fn footerKeyCoding(
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    keys: []const expr_ast.Expr,
    proven_entries: ?u64,
) KeyCoding {
    var ranged_buf: [16]bool = undefined;
    if (keys.len > ranged_buf.len) return .{};
    const ranged = ranged_buf[0..keys.len];
    var range_keys: usize = 0;
    for (keys, ranged) |key, *r| {
        r.* = rangeKey(args, metas, work, key.col_ref);
        range_keys += @intFromBool(r.*);
    }
    var out: KeyCoding = .{ .ranged = range_keys == keys.len };
    var likely: ?u64 = if (keys.len == 1 and !out.ranged) 0 else null;
    for (work) |item| {
        const rg = &metas[item.file].row_groups.items[item.rg];
        if (rg.num_rows <= 0) continue;
        const rg_rows: u64 = @intCast(rg.num_rows);
        var all_coded = true;
        var widest: u64 = 0;
        for (keys, ranged) |key, r| {
            if (r) continue;
            const ci = key.col_ref.col_idx;
            const cm = if (ci < rg.columns.items.len) rg.columns.items[ci].meta_data else null;
            if (cm == null or !membership.dictionaryCodesChunk(&cm.?)) {
                all_coded = false;
                likely = null;
                break;
            }
            if (likely) |n| likely = if (ndv.likelyEntries(&cm.?)) |e| n +| e else null;
            widest = @max(widest, ndv.storedEntries(cm.?) orelse 0);
        }
        if (all_coded) out.rows +|= rg_rows;
        // An entry counts 2/5 of a row: fitted to measurements, see `piped_hashed_tenths`.
        out.hashed +|= if (all_coded) @min(widest, rg_rows) * 2 / 5 else rg_rows;
    }
    out.entries = proven_entries orelse likely;
    if (out.entries) |n| out.hashed = n;
    return out;
}

/// The share of the rows a run by codes still hashes (`KeyCoding.hashed`), in tenths, from which the fold beats it where
/// a `GroupSink` takes the groups. This and the 2/5 are fitted to measurements, not derived: 2M to 100M rows with 20,000
/// groups and more, up to 30% of the rows plain, on 1, 4 and 16 workers. The bound is where one worker stops losing;
/// several already win well below it.
const piped_hashed_tenths = 3;

/// Whether a join publishes a coded dictionary for any of the keys.
fn joinKeyCoded(arena: std.mem.Allocator, plan: *const agg_plan.Plan, keys: []const expr_ast.Expr) !bool {
    const pubs = try join_lookup.publishers(arena, plan.query.filter);
    for (keys) |key| for (pubs) |j| {
        if (j.virtualPayload(key.col_ref.col_idx)) |pi| if (!j.payloads[pi].plain) return true;
    };
    return false;
}

/// The route a query takes without the fold, as far as the plan and the footers say. Only `hash_group_by` is the
/// fold's to take: it names the generic hash route whether the plan runs it plain, partitioned, sketched or in
/// ordered parts.
const Incumbent = enum {
    dense_fold,
    /// The run codes the key: a dictionary on some row group with more rows than entries to pay for, an integer
    /// range the footers bound, or a join publishing it coded.
    coded_group_by,
    /// A bare LIMIT's prefix: it stops before the last row, which no fold of every row does.
    first_keys,
    scalar,
    /// An unfiltered count cut with two or more aggregates beside the count: the sketch finds the winners and the
    /// payload is computed for those groups alone, where the fold computes and holds it for every group.
    count_cut,
    /// A filter that leaves fewer than one row in `rows_per_entry`: the incumbent groups the survivors alone, where the
    /// fold decodes every row's key to find them.
    few_rows,
    hash_group_by,
};

/// How many rows a dictionary entry must have on average before the run's codes pay: a coded incumbent hashes each
/// entry once a row group and the fold each row, so it loses where entries come near rows. The reader's own limit for
/// keeping a chunk's codes (`column.dictionary_rows_per_entry`), the crossover measured over 20M rows of fixed-width,
/// string and join keys.
const rows_per_entry = column_mod.dictionary_rows_per_entry;

fn classifyIncumbent(scan_plan: ScanPlan, dense_active: bool, coded: bool, cut_spares_payload: bool) Incumbent {
    if (dense_active) return .dense_fold;
    return switch (scan_plan.dispatch.strategy) {
        .first_keys => .first_keys,
        .scalar => .scalar,
        .plain_hash, .partitioned_hash => if (coded) .coded_group_by else .hash_group_by,
        .sketch => if (coded) .coded_group_by else if (cut_spares_payload) .count_cut else .hash_group_by,
    };
}

/// Whether the plan's count cut is worth keeping for the payload it spares: two or more aggregates beside the count,
/// which the fold would compute and hold for every group, and no filter, whose rows a second pass would read twice.
/// One aggregate costs the fold less than the sketch's second pass.
fn cutSparesPayload(calls: []const expr_agg.AggCall, filtered: bool) bool {
    if (filtered) return false;
    var payload: usize = 0;
    for (calls) |c| payload += @intFromBool(c.arg != null);
    return payload > 1;
}

/// Per-row bytes `answerBytesParallel` + unshown column `reserved` draw for Phase 2b output.
fn estimatedAnswerBytesPerRow(
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    args: MultiAggArgs,
    key_out: u64,
) u64 {
    const order = args.result_order;
    const as_is = !order.post and order.keys.len == 0 and order.limit == null and order.offset == 0 and order.having == null and
        order.hidden.len == 0;
    const typed = args.typed_answer and as_is and layout.keep_limit == null;
    const str_key = layout.keys == .str or layout.keys == .num_str;
    const str_per_row: u64 = if (str_key) (std.mem.alignForward(u64, @max(@as(u64, 1), key_out), 16) +| 16) else 0;
    if (!typed) {
        const width: u64 = @max(outputs.len, args.result_width);
        return width *| @sizeOf(AggValue) +| @sizeOf([]const AggValue) +| str_per_row;
    }
    var per_row: u64 = 0;
    for (outputs) |out| {
        per_row +|= @sizeOf(u32) + switch (out.source) {
            .key => |k_idx| if (layout.keys == .str)
                @as(u64, 16)
            else if (layout.keys == .num_str) blk: {
                const ns = layout.keys.num_str;
                break :blk if ((k_idx == 0) == ns.num_first) ns.num.image.valueBytes() else @as(u64, 16);
            } else layout.keys.images()[k_idx].image.valueBytes(),
            .agg => |a_idx| switch (layout.calls_raw[a_idx].func) {
                .avg => if (layout.calls[a_idx].op == .avg_d) @as(u64, 24) else @as(u64, 16),
                .sum => if (layout.calls[a_idx].op == .sum_d) @as(u64, 16) else @as(u64, 8),
                else => @as(u64, 8),
            },
        };
    }
    return per_row +| str_per_row;
}

/// What one worker holds decoding its largest row group: every column the fold reads at its lane's width (a byte
/// array as its bytes plus a slice a row), with a u32 definition level a row where the column is OPTIONAL.
fn decodeBytes(metas: []const schema.FileMetaData, work: []const WorkItem) u64 {
    var most: u64 = 0;
    var walk: schema.LeafIterator = undefined;
    for (work) |item| {
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        const rows: u64 = @intCast(@max(0, rg.num_rows));
        var bytes: u64 = 0;
        for (item.columns.read, 0..) |read, col| if (read and col < rg.columns.items.len) {
            const cm = rg.columns.items[col].meta_data orelse continue;
            const levels: u64 = if (meta.leafAt(col, &walk)) |leaf| (if (leaf.max_def != 0) rows *| 4 else 0) else 0;
            // A chunk that converts is decoded beside the lane of the settled type, a DECIMAL's two at most.
            const converts = if (meta.widened(cm.path_in_schema.items)) |w| w.converts() else false;
            if (converts) bytes +|= rows *| 24;
            bytes +|= levels +| switch (cm.type) {
                .BOOLEAN => rows,
                .INT32, .FLOAT => rows *| 4,
                .INT64, .DOUBLE => rows *| 8,
                .INT96 => rows *| 12,
                .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => @as(u64, @intCast(@max(0, cm.total_uncompressed_size))) +| rows *| 16,
            };
        };
        most = @max(most, bytes);
    }
    return most;
}

const LivePeakEstimate = struct {
    peak: u64,
    answer: u64,
};

/// `keys`: for string keys, the sampled per-row bytes the slab copies and the answer's keys take (zero bounds below).
fn estimateLivePeakBytes(
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    args: MultiAggArgs,
    est_sel: u64,
    ndv_hi: u64,
    ndv_proven: bool,
    local_groups_per_row: f64,
    eff_workers: usize,
    merge_req_workers: usize,
    rg_count: usize,
    decode: u64,
    est_groups_cap: ?u64,
    keys: struct { spill: f64 = 0, out: f64 = 0 },
) LivePeakEstimate {
    const max_slab: u64 = slabMaxBytes(if (args.ledger) |l| l.limit else args.max_memory);
    const sizes: struct { entry: u64, header: u64, node: u64, node_items: u64, cap: u64, per_item: bool, spills: bool } = switch (specKind(layout)) {
        inline else => |k| .{
            .entry = @sizeOf(Spec(k).Entry),
            .header = @sizeOf(Spec(k).Chunks),
            .node = @sizeOf(Spec(k).Chunks.Node),
            .node_items = @typeInfo(@FieldType(Spec(k).Chunks.Node, "items")).array.len,
            .cap = Spec(k).localCap(@intCast(max_slab), est_groups_cap),
            .per_item = Spec(k).flush_per_item,
            .spills = Spec(k).spills,
        },
    };
    const entry_bytes = sizes.entry;
    const n_parts: u64 = partitionCount(layout.rows, @intCast(entry_bytes), layout.isF64());
    const part_header_bytes = sizes.header;

    // Worker local open-addressed tables + per-worker partition heads inside `SlabPool` (>= 64 KiB slabs).
    const cap = sizes.cap;
    const per_worker_table: u64 = @max(slab_bytes, n_parts * part_header_bytes) + @max(slab_bytes, cap * entry_bytes) + @max(slab_bytes, 2 * cap * @sizeOf(u32));
    const worker_tables_bytes: u64 = @as(u64, eff_workers) *| per_worker_table;

    // Live Phase 1 partials held across all workers until Phase 2 merge finishes.
    const emit_factor: f64 = if (local_groups_per_row >= 0.50)
        1.0
    else
        std.math.clamp(local_groups_per_row * 1.5, 0.15, 1.0);
    const est_partials_f: f64 = @as(f64, @floatFromInt(est_sel)) * emit_factor;
    const est_partials: u64 = @min(est_sel, @as(u64, @intFromFloat(@ceil(est_partials_f))));
    // Partials sit in chunk nodes packed into stepped `SlabPool` slabs capped at `slabMaxBytes(limit)`.
    const streams: u64 = @as(u64, if (sizes.per_item) rg_count else eff_workers) *| n_parts;
    const nonempty: u64 = @min(streams, est_partials);
    const max_nodes: u64 = nonempty +| (est_partials - nonempty) / sizes.node_items;
    const spilled: u64 = @intFromFloat(@ceil(@as(f64, @floatFromInt(est_partials)) * keys.spill));
    const raw_nodes: u64 = max_nodes *| sizes.node +| spilled;
    const partials_bytes: u64 = slabPoolPartialsBytes(@max(@as(u64, 1), @as(u64, eff_workers)), per_worker_table, raw_nodes, sizes.node, max_slab);

    const decode_headroom: u64 = @as(u64, eff_workers) *| @max(2 << 20, decode);

    // Phase 2 surviving groups & full phase envelope:
    // For LIMIT/top-K or proven NDV upper bounds without HAVING, price full Phase 2a/emit/sort/2b output.
    // Under HAVING (even with a LIMIT, where the limit may still exceed post-HAVING survivors), the pre-HAVING
    // group count does not bound the answer size: admit on the Phase-1/merge envelope (which still prices the
    // top-K heap) and let Phase 2b `drawExact(answer_charge)` decide against the exact surviving count at runtime.
    const est_groups: u64 = @min(est_partials, ndv_hi);
    const has_having = if (args.post_order) |po| po.having != null else args.result_order.having != null;
    const full_envelope = !has_having and (layout.keep_limit != null or ndv_proven);
    const n_kept: u64 = if (layout.keep_limit) |k| @min(est_groups, k) else est_groups;
    const merge_workers: u64 = @min(@as(u64, @max(1, merge_req_workers)), n_parts);
    const est_part_groups: u64 = std.math.divCeil(u64, est_groups, @max(1, n_parts)) catch est_groups;
    const part_slots: u64 = @max(
        @as(u64, probe_init_slots),
        std.math.ceilPowerOfTwo(u64, (est_part_groups +| est_part_groups / 16 +| 16) *| 2) catch probe_init_slots,
    );
    const merge_table_bytes: u64 = part_slots *| @sizeOf(u32) +| (part_slots / 2) *| entry_bytes;
    const grow_overlap: u64 = if (part_slots > probe_init_slots) merge_table_bytes / 2 else 0;
    const heap_bytes: u64 = if (layout.keep_limit) |k| 2 *| @as(u64, k) *| entry_bytes else 0;
    const merge_tables_bytes: u64 = merge_workers *| (merge_table_bytes +| grow_overlap +| heap_bytes);

    // A string key's bytes are the sample's; any other key is priced present, the most it takes.
    var key_out: u64 = @intFromFloat(@ceil(keys.out));
    for (layout.keys.images()) |km| key_out += 1 + km.image.valueBytes();
    if (layout.keys == .num_str) key_out += 1 + layout.keys.num_str.num.image.valueBytes();
    const part_groups_bytes: u64 = if (layout.keep_limit == null and full_envelope) est_groups *| entry_bytes else 0;

    // `runCharged`'s `scratch_arena` (ScanWorker states, Sink/Task/ReadAhead arrays, arena slack) stays live through 2b.
    const scratch_overhead: u64 = (48 << 10) +|
        (@as(u64, eff_workers) *| (@sizeOf(ScanWorker) +| (2 << 10))) +|
        (merge_workers *| (2 << 10)) +|
        (n_parts *| 32) +|
        (@as(u64, rg_count) *| 64);

    const phase1_peak: u64 = worker_tables_bytes +| partials_bytes +| decode_headroom +| scratch_overhead;
    const phase2a_peak: u64 = worker_tables_bytes +| partials_bytes +| merge_tables_bytes +| part_groups_bytes +| scratch_overhead;
    if (!full_envelope) {
        return .{
            .peak = @max(phase1_peak, phase2a_peak),
            .answer = 0,
        };
    }
    const can_leave = layout.keep_limit != null and args.leave_regions and !std.debug.runtime_safety;
    const workers_retained: u64 = if (sizes.spills or can_leave) (worker_tables_bytes +| partials_bytes) else 0;
    const kept_entries: u64 = if (layout.keep_limit) |k| (2 *| @as(u64, k) *| entry_bytes) else part_groups_bytes;
    const out_struct_bytes: u64 = n_kept *| (@sizeOf(MergedSlot) +| @as(u64, layout.calls.len) *| @sizeOf(expr_agg.Accumulator) +| key_out);
    const phase2_emit_peak: u64 = workers_retained +| kept_entries +| out_struct_bytes +| scratch_overhead;
    const sort_chunks: u64 = if (!args.unordered and layout.keep_limit == null and n_kept >= 2)
        @max(@as(u64, 1), @min(@as(u64, eff_workers), n_kept / (1 << 16)))
    else
        0;
    const sort_scratch: u64 = if (!args.unordered and layout.keep_limit == null and n_kept >= 2)
        (n_kept *| @sizeOf(MergedSlot)) +| (sort_chunks *| (64 << 10))
    else
        0;
    const phase2_sort_peak: u64 = out_struct_bytes +| sort_scratch +| scratch_overhead;
    const est_answer_charge: u64 = n_kept *| estimatedAnswerBytesPerRow(layout, outputs, args, key_out) +| outputNamesBytes(outputs);
    const phase2b_peak: u64 = out_struct_bytes +| est_answer_charge +| scratch_overhead;

    return .{
        .peak = @max(@max(phase1_peak, phase2a_peak), @max(@max(phase2_emit_peak, phase2_sort_peak), phase2b_peak)),
        .answer = est_answer_charge,
    };
}

fn emitSelectorDiag(args: MultiAggArgs, d: AutoDecision) void {
    if (!args.probe_diag) return;
    var ndv_buf: [32]u8 = undefined;
    var lg_buf: [32]u8 = undefined;
    const ndv_s = if (d.ndv_hi) |v| std.fmt.bufPrint(&ndv_buf, "{d}", .{v}) catch "null" else "null";
    const lg_s = if (d.local_groups_per_row) |v| std.fmt.bufPrint(&lg_buf, "{d:.4}", .{v}) catch "null" else "null";
    std.debug.print(
        "{{\"type\":\"probe_g_selector\",\"incumbent\":\"{s}\",\"use_direct\":{},\"reason\":\"{s}\",\"keys\":\"{s}\",\"is_f64\":{},\"rows\":{d},\"rg_count\":{d},\"ndv_hi\":{s},\"covered_rows\":{d},\"join_coded_key\":{},\"sample_rows\":{d},\"sample_distinct\":{d},\"local_groups_per_row\":{s},\"dense_active\":{},\"effective_workers\":{d},\"est_live_peak\":{d},\"budget_available\":{d},\"ledger_peak\":{d}}}\n",
        .{
            if (d.incumbent) |i| @tagName(i) else "unknown",
            d.use_direct,
            @tagName(d.reason),
            d.keys,
            d.is_f64,
            d.rows,
            d.rg_count,
            ndv_s,
            d.covered_rows,
            d.join_coded_key,
            d.sample_rows,
            d.sample_distinct,
            lg_s,
            d.dense_active,
            d.effective_workers,
            d.est_live_peak,
            d.budget_available,
            d.ledger_peak,
        },
    );
}

/// Whether the fold's live peak is funded: within 60% of the available credit normally (80% when HAVING, a cutting
/// LIMIT, or a GroupSink drops groups before materialization, where declining hands every group to the incumbent and
/// a runtime overrun still falls back cleanly), or within all of it when the incumbent's own estimate
/// (`incumbentBytes`, null where none sizes it) is larger still. Declining on headroom must never hand the query to a
/// route that needs more memory than the fold.
/// The incumbent's group state as the plan sizes it: `group_bytes` prices the plain table's copies (or a dense
/// domain), which only a plain table spends. A partitioned, sketched or first-keys table, and a string key that
/// `owner_strings` answers in one shared table, hold far less, so those keep the margin.
fn incumbentBytes(scan_plan: ScanPlan, layout: *const Layout) ?u64 {
    const str_key = layout.keys == .str or layout.keys == .num_str;
    return if (scan_plan.dispatch.strategy == .plain_hash and !str_key) scan_plan.group_bytes else null;
}

fn peakFits(est: LivePeakEstimate, avail: u64, incumbent_state: ?u64, cuts: bool) bool {
    const cap_tenths: u64 = if (cuts) 8 else 6;
    if (est.peak <= (avail *| cap_tenths) / 10) return true;
    const incumbent_peak = if (incumbent_state) |s| s +| est.answer else return false;
    return est.peak +| est.peak / 64 <= avail and est.peak < incumbent_peak;
}

/// Whether `args.group_sink` takes the groups of this query.
fn sinkTakes(
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    layout: *const Layout,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys: []const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
) !bool {
    if (args.group_sink == null) return false;
    const outputs = outputs_opt orelse return false;
    const cols = try scan_binding.groupColTypes(arena, outputs, keys, calls, agg_sources, &metas[0]);
    return try Drain.init(arena, args, layout, outputs, cols) != null;
}

/// Auto route choice: the fold takes a query exactly when the plan without it is the generic hash route
/// (`Incumbent`), and the ledger funds its live peak. The incumbent comes from the plan and the footers, so the choice
/// reads no cache size and no worker count; only the headroom check does, where the budget is the limit.
pub fn selectForAuto(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    scan_plan: ScanPlan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    ndv_stat: ?ndv.Stat,
    pass_share: f64,
    dense_active: bool,
    requested_workers: usize,
) !AutoDecision {
    var private: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private;
    const avail: u64 = ledger.available();
    const serial = args.direct_fold_serial or args.estimate_serial;
    const eff_workers = if (serial) 1 else @max(1, @min(requested_workers, @max(@as(usize, 1), work.len)));

    var dec: AutoDecision = .{
        .use_direct = false,
        .reason = .not_admitted,
        .rg_count = work.len,
        .ndv_hi = if (ndv_stat) |s| s.hi else null,
        .dense_active = dense_active,
        .effective_workers = eff_workers,
        .budget_available = avail,
        .ledger_peak = ledger.peak.load(.monotonic),
    };
    defer {
        dec.ledger_peak = ledger.peak.load(.monotonic);
        emitSelectorDiag(args, dec);
    }

    const layout = (try admit(arena, args, metas, plan, work, calls, keys_opt, outputs_opt)) orelse return dec;
    dec.keys = @tagName(layout.keys);
    dec.is_f64 = layout.isF64();
    dec.rows = layout.rows;
    const frac = std.math.clamp(pass_share, 0.0, 1.0);
    const est_sel: u64 = @intFromFloat(@as(f64, @floatFromInt(layout.rows)) * frac);
    const coding = footerKeyCoding(args, metas, work, keys_opt.?, if (ndv_stat) |st| st.entries else null);
    dec.covered_rows = coding.rows;
    dec.join_coded_key = try joinKeyCoded(arena, plan, keys_opt.?);
    // A dictionary near as big as the rows it codes pays nothing: its key is no coded incumbent's, whichever cut the
    // plan makes of it.
    const codes_nothing = !coding.ranged and if (coding.entries) |n| n *| rows_per_entry > layout.rows else false;
    const coded = dec.join_coded_key or coding.ranged or (coding.rows > 0 and !codes_nothing);
    const ndv_hi: u64 = if (ndv_stat) |s| s.hi else layout.rows;
    // A LIMIT cuts the answer when it keeps at most `max_pushdown_keep` rows or a small fraction of rows and groups;
    // a LIMIT near the group count does not cut and would pay Phase 2's heap sort over the full table.
    const limit_cuts = if (layout.keep_limit) |k|
        k <= max_pushdown_keep or (k *| 64 <= layout.rows and k *| 64 <= ndv_hi)
    else
        false;
    const has_having = if (args.post_order) |po| po.having != null else args.result_order.having != null;
    const str_key = layout.keys == .str or layout.keys == .num_str;
    const sink_takes = try sinkTakes(arena, args, metas, &layout, calls, agg_sources, keys_opt.?, outputs_opt);
    const cuts = has_having or limit_cuts or sink_takes;
    // A string key on `.sketch` (e.g. `GROUP BY URL ORDER BY count(*) DESC LIMIT 20` without HAVING) already cuts
    // via a two-pass sketch without holding spilled strings in Phase 1.
    const sketch_str = str_key and scan_plan.dispatch.strategy == .sketch;
    // A DOUBLE sum keeps the route whose digits it has without a sink, HAVING, or a cutting LIMIT.
    const cuts_before_answer = coded and !dense_active and !dec.join_coded_key and !coding.ranged and
        !dec.is_f64 and !sketch_str and coding.hashed *| 10 >= layout.rows *| piped_hashed_tenths and cuts;
    const spares = cutSparesPayload(calls, args.filtered());
    var incumbent = classifyIncumbent(scan_plan, dense_active, coded and !cuts_before_answer, spares);
    if (incumbent == .hash_group_by and est_sel *| rows_per_entry < layout.rows) incumbent = .few_rows;
    dec.incumbent = incumbent;
    if (incumbent != .hash_group_by) {
        dec.reason = .incumbent_kept;
        return dec;
    }

    // Short of memory, a query that is the fold's only for its sink or HAVING runs as it does without one, reruns included.
    const unfunded: plan_types.FoldDecline = if (cuts_before_answer) .incumbent_kept else .insufficient_headroom;
    const ndv_proven = if (ndv_stat) |s| s.confidence == .upper_bound else false;
    const cap_est = localCapEstimate(ndv_stat);
    dec.est_groups = cap_est;

    // A DOUBLE fold's route must not depend on -j: price it on the one worker a refusal falls back to (`run`).
    const peak_workers: usize = if (dec.is_f64 or serial) 1 else eff_workers;
    const peak_merge_workers: usize = if (dec.is_f64 or serial) 1 else requested_workers;
    const incumbent_state = incumbentBytes(scan_plan, &layout);
    const outputs = outputs_opt orelse return dec;
    const decode = decodeBytes(metas, work);

    // Fast pre-sample headroom check: avoid paying sampling cost when even minimum worker/table peak cannot fit.
    const min_peak = estimateLivePeakBytes(&layout, outputs, args, est_sel, ndv_hi, ndv_proven, 0.15, peak_workers, peak_merge_workers, work.len, decode, cap_est, .{});
    dec.est_live_peak = min_peak.peak;
    if (!peakFits(min_peak, avail, incumbent_state, cuts)) {
        dec.reason = unfunded;
        return dec;
    }

    // The sample only tightens the peak estimate, which grows with the groups per row: when the worst case (every row
    // its own partial) fits, it cannot change the route, so its decode is skipped. A string key decides from the
    // sample itself, and an input the sample cannot read declines as it always has.
    const readable = for (args.inputs) |in| {
        if (!sampleReads(in)) break false;
    } else true;
    if (!str_key and readable) {
        const worst = estimateLivePeakBytes(&layout, outputs, args, est_sel, ndv_hi, ndv_proven, 1.0, peak_workers, peak_merge_workers, work.len, decode, cap_est, .{});
        if (peakFits(worst, avail, incumbent_state, cuts)) {
            dec.est_live_peak = worst.peak;
            dec.use_direct = true;
            dec.reason = .generic_hash;
            return dec;
        }
    }

    // Bounded ledger-charged first-RG observation (4096 rows, sliced decode).
    const stats = switch (try sampleFirstRg(gpa, ledger, args, metas, plan, work, keys_opt.?, &layout)) {
        .ok => |s| s,
        .budget => {
            dec.reason = if (cuts_before_answer) .incumbent_kept else .sample_budget;
            return dec;
        },
        .unknown => {
            dec.reason = if (cuts_before_answer) .incumbent_kept else .sample_unknown;
            return dec;
        },
    };
    dec.sample_rows = stats.sampled;
    dec.sample_distinct = stats.distinct;
    const sampled: f64 = @floatFromInt(stats.sampled);
    const lg = @as(f64, @floatFromInt(stats.distinct)) / sampled;
    dec.local_groups_per_row = lg;

    // Full live-peak funding check (worker tables + partitions + partials + merge peak), as `peakFits` funds it.
    const est_peak = estimateLivePeakBytes(&layout, outputs, args, est_sel, ndv_hi, ndv_proven, lg, peak_workers, peak_merge_workers, work.len, decode, cap_est, .{
        .spill = @as(f64, @floatFromInt(stats.spill_bytes)) / sampled,
        .out = @as(f64, @floatFromInt(stats.key_bytes)) / sampled,
    });
    dec.est_live_peak = est_peak.peak;
    if (!peakFits(est_peak, avail, incumbent_state, cuts)) {
        dec.reason = unfunded;
        return dec;
    }

    dec.use_direct = true;
    dec.reason = .generic_hash;
    return dec;
}

const testing = std.testing;
const scan_execute = @import("execute.zig");
const integration_support = @import("integration_support.zig");
const freeResult = integration_support.freeResult;
const expectSameAnswer = integration_support.expectSameAnswer;

test "direct_hash_fold: exact parity with default executor on multi-key top-K and nullable wide queries" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;
    const a = testing.allocator;
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/full_match.parquet", a);
    defer a.free(bytes);

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const inputs = [_]types.Input{.{ .name = "full_match.parquet", .bytes = bytes }};

    const Case = struct {
        agg: []const u8,
        group: []const u8,
        where: ?[]const u8 = null,
        limit: ?u64 = null,
        desc: bool = true,
        expect_direct: bool = true,
    };
    const cases = [_]Case{
        // Two keys of any width fold in the general entry.
        .{ .agg = "count(*) AS c, sum(ts) AS sm, avg(ts) AS av", .group = "b, n", .limit = 3 },
        .{ .agg = "count(*) AS c, count(ts) AS ct, min(x) AS mn, max(x) AS mx", .group = "b, ts", .limit = 5, .desc = false },
        .{ .agg = "count(*) AS c, sum(ts) AS sm", .group = "b", .where = "s <> ''" },
        .{ .agg = "sum(x) AS sx, avg(x) AS ax, count(x) AS cx", .group = "b", .expect_direct = true },
        .{ .agg = "count(DISTINCT ts) AS d", .group = "b", .expect_direct = false },
    };

    inline for (cases) |tc| {
        const order: expr_ast.ResultOrder = if (tc.limit) |l|
            .{ .keys = &.{.{ .column = if (std.mem.indexOfScalar(u8, tc.group, ',') != null) @as(usize, 2) else @as(usize, 1), .descending = tc.desc }}, .limit = l }
        else
            .{};
        var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena.allocator(), .{
            .inputs = &inputs,
            .aggregate = tc.agg,
            .group_by = tc.group,
            .filter = tc.where,
            .result_order = order,
            .parallelism = 2,
            .scan_all = true,
            .direct_hash_fold = .off,
        });
        var want = try scan_execute.runMultiAggregate(a, arena.allocator(), base);
        defer freeResult(want);
        try want.output.applyResultOrder(a, base.result_order);

        base.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(a, arena.allocator(), base);
        defer freeResult(got);
        try got.output.applyResultOrder(a, base.result_order);

        try testing.expectEqual(tc.expect_direct, got.timings.core.paths.has(.direct_hash_fold));
        try expectSameAnswer(want, got);

        base.direct_hash_fold = .auto;
        var auto_got = try scan_execute.runMultiAggregate(a, arena.allocator(), base);
        defer freeResult(auto_got);
        try auto_got.output.applyResultOrder(a, base.result_order);

        // Small fixture (< 500k rows): auto must decline and match default exact answer cleanly.
        try testing.expect(!auto_got.timings.core.paths.has(.direct_hash_fold));
        try testing.expect(!auto_got.timings.core.paths.has(.direct_hash_fold_f64));
        try expectSameAnswer(want, auto_got);
    }
}

test "direct_hash_fold: deterministic compensated F64Sum and multi-worker DOUBLE bit identity" {
    // Verify Neumaier compensation recovers catastrophic cancellation, negative zero, infinities, and NaN.
    var s: F64Sum = .{};
    s.add(1.0e16);
    s.add(1.0);
    s.add(-1.0e16);
    s.add(2.5);
    try testing.expectEqual(@as(f64, 3.5), s.result());

    var neg_zero: F64Sum = .{ .sum = @as(f64, -0.0), .comp = 0.0 };
    neg_zero.add(-0.0);
    try testing.expect(std.math.signbit(neg_zero.result()));
    try testing.expectEqual(@as(f64, 0.0), neg_zero.result());

    var inf_cancel: F64Sum = .{ .sum = std.math.inf(f64), .comp = 0.0 };
    inf_cancel.add(-std.math.inf(f64));
    try testing.expect(std.math.isNan(inf_cancel.result()));

    // Verify chunked merge preserves cancellation accuracy.
    var left: F64Sum = .{};
    left.add(1.0e16);
    left.add(1.0);
    var right: F64Sum = .{};
    right.add(-1.0e16);
    right.add(2.5);
    left.merge(right);
    try testing.expectEqual(@as(f64, 3.5), left.result());

    const a = testing.allocator;
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/full_match.parquet", a);
    defer a.free(bytes);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const inputs = [_]types.Input{.{ .name = "full_match.parquet", .bytes = bytes }};

    var baseline_bits: ?[]u64 = null;
    defer if (baseline_bits) |bb| a.free(bb);

    inline for ([_]usize{ 1, 2, 3, 4, 16, 2 }) |workers| {
        const q = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena.allocator(), .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, count(x) AS cx, sum(x) AS sx, avg(x) AS ax",
            .group_by = "b",
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
            .parallelism = workers,
            .scan_all = true,
            .direct_hash_fold = .force,
        });
        var res = try scan_execute.runMultiAggregate(a, arena.allocator(), q);
        defer freeResult(res);
        try res.output.applyResultOrder(a, q.result_order);
        try testing.expect(res.timings.core.paths.has(.direct_hash_fold));
        try testing.expect(res.timings.core.paths.has(.direct_hash_fold_f64));

        const rows = res.output.group_rows.?;
        const bits = try a.alloc(u64, rows.len * 3);
        for (rows, 0..) |row, ri| {
            bits[ri * 3 + 0] = switch (row[3]) {
                .f => |v| @bitCast(v),
                .null_val => 0x7ff8000000000000,
                else => unreachable,
            };
            bits[ri * 3 + 1] = switch (row[4]) {
                .f => |v| @bitCast(v),
                .null_val => 0x7ff8000000000000,
                else => unreachable,
            };
            bits[ri * 3 + 2] = switch (row[2]) {
                .i => |v| @bitCast(@as(i64, @intCast(v))),
                else => unreachable,
            };
        }
        if (baseline_bits) |want_bits| {
            defer a.free(bits);
            try testing.expectEqualSlices(u64, want_bits, bits);
        } else {
            baseline_bits = bits;
        }
    }

    // Empty WHERE result produces zero groups cleanly.
    const empty_q = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena.allocator(), .{
        .inputs = &inputs,
        .aggregate = "count(*) AS c, sum(x) AS sx, avg(x) AS ax",
        .group_by = "b",
        .filter = "x > 1e30",
        .parallelism = 2,
        .direct_hash_fold = .force,
    });
    var empty_res = try scan_execute.runMultiAggregate(a, arena.allocator(), empty_q);
    defer freeResult(empty_res);
    try testing.expect(empty_res.timings.core.paths.has(.direct_hash_fold_f64));
    try testing.expectEqual(@as(usize, 0), empty_res.output.rowCount());
}

test "direct_hash_fold: UINT64 keys/sums, NULL keys, IEEE specials, budget rollback, and fault parity" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // Build an 8-RG synthetic Parquet file with UINT64 keys/values, nullable DOUBLE with -0.0, +/-Inf, NaN, all-NULL group.
    const rows_per_rg = 256;
    const uk = try a.alloc(i64, rows_per_rg);
    const uk_def = try a.alloc(u32, rows_per_rg);
    const uv = try a.alloc(i64, rows_per_rg);
    const d = try a.alloc(f64, rows_per_rg);
    const d_def = try a.alloc(u32, rows_per_rg);
    const denom = try a.alloc(i32, rows_per_rg);

    for (0..rows_per_rg) |i| {
        const g = i % 8;
        uk_def[i] = @intFromBool(g != 0);
        // High-bit UINT64 keys (>= 2^63) to verify unsigned key & aggregate ordering.
        uk[i] = @bitCast(@as(u64, 0x8000_0000_0000_0000 + g));
        uv[i] = @bitCast(@as(u64, 0x8000_0000_0000_0001 + (i % 5)));
        d_def[i] = @intFromBool(g != 1); // g==1 is all-NULL DOUBLE group
        d[i] = switch (g) {
            2 => -0.0,
            3 => std.math.inf(f64),
            4 => -std.math.inf(f64),
            5 => if ((i / 8) % 2 == 0) std.math.inf(f64) else -std.math.inf(f64),
            6 => std.math.nan(f64),
            else => @as(f64, @floatFromInt(@as(i64, @intCast(i % 17)) - 8)) * 0.25,
        };
        denom[i] = if (i == 13) 0 else 1;
    }

    const cols = [_]expr_agg.OutputCol{
        .{
            .name = "uk",
            .col = .{ .i64 = .{ .values = uk, .def_levels = uk_def, .max_def = 1 } },
            .parquet_type = .INT64,
            .nullable = true,
            .converted_type = .UINT_64,
        },
        .{
            .name = "uv",
            .col = .{ .i64 = .{ .values = uv } },
            .parquet_type = .INT64,
            .nullable = false,
            .converted_type = .UINT_64,
        },
        .{
            .name = "d",
            .col = .{ .f64 = .{ .values = d, .def_levels = d_def, .max_def = 1 } },
            .parquet_type = .DOUBLE,
            .nullable = true,
        },
        .{
            .name = "denom",
            .col = .{ .i32 = .{ .values = denom } },
            .parquet_type = .INT32,
            .nullable = false,
        },
    };

    const sink = try a.create(streaming.MemorySink);
    sink.* = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, rows_per_rg, .SNAPPY, .{}, .{});
    var meta = try metadata.open(a, sink.buffer.items);
    const clones = try a.alloc(schema.RowGroup, 8);
    @memset(clones, meta.row_groups.items[0]);
    meta.row_groups.items = clones;
    meta.num_rows *= 8;
    const inputs = [_]types.Input{.{ .name = "g2-edge.parquet", .bytes = sink.buffer.items }};

    // 1. UINT64 key + UINT64 sum + ORDER BY key LIMIT 5 exact parity against incumbent.
    {
        var base = try @import("test_support.zig").makeArgs(a, .{
            .inputs = &inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c, sum(uv) AS su",
            .group_by = "uk",
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = true }}, .limit = 5 },
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        });
        var want = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, base.result_order);

        base.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(got);
        try got.output.applyResultOrder(gpa, base.result_order);

        try testing.expect(!got.timings.core.paths.has(.direct_hash_fold));
        try expectSameAnswer(want, got);
    }

    // 2. DOUBLE specials: NULL key, all-NULL group, -0.0 signbit, +/-Inf, +Inf + -Inf -> NaN, NaN, bit-exact across j=1/2/4.
    {
        var ref_rows: ?[]const []const AggValue = null;
        var ref_res: ?MultiAggResult = null;
        defer if (ref_res) |r| freeResult(r);

        inline for ([_]usize{ 1, 2, 4 }) |jobs| {
            const q = try @import("test_support.zig").makeArgs(a, .{
                .inputs = &inputs,
                .metas = &.{meta},
                .aggregate = "count(*) AS c, count(d) AS cd, sum(d) AS sd, avg(d) AS ad",
                .group_by = "uk",
                .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
                .parallelism = jobs,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .force,
            });
            var res = try scan_execute.runMultiAggregate(gpa, a, q);
            var res_kept = false;
            defer if (!res_kept) freeResult(res);
            try res.output.applyResultOrder(gpa, q.result_order);
            try testing.expect(res.timings.core.paths.has(.direct_hash_fold_f64));
            const rows = res.output.group_rows.?;
            try testing.expectEqual(@as(usize, 8), rows.len);

            var saw_null_key = false;
            var saw_all_null = false;
            var saw_neg_zero = false;
            var saw_pinf = false;
            var saw_ninf = false;
            var saw_nan_count: usize = 0;
            for (rows) |row| {
                if (row[0] == .null_val) {
                    saw_null_key = true;
                    continue;
                }
                const g = @as(u64, @intCast(row[0].i)) - 0x8000_0000_0000_0000;
                switch (g) {
                    1 => {
                        try testing.expectEqual(@as(i128, 0), row[2].i);
                        try testing.expect(row[3] == .null_val and row[4] == .null_val);
                        saw_all_null = true;
                    },
                    2 => {
                        try testing.expect(std.math.signbit(row[3].f));
                        saw_neg_zero = true;
                    },
                    3 => {
                        try testing.expect(std.math.isPositiveInf(row[3].f));
                        saw_pinf = true;
                    },
                    4 => {
                        try testing.expect(std.math.isNegativeInf(row[3].f));
                        saw_ninf = true;
                    },
                    5, 6 => {
                        try testing.expect(std.math.isNan(row[3].f) and std.math.isNan(row[4].f));
                        saw_nan_count += 1;
                    },
                    else => {},
                }
            }
            try testing.expect(saw_null_key and saw_all_null and saw_neg_zero and saw_pinf and saw_ninf);
            try testing.expectEqual(@as(usize, 2), saw_nan_count);

            if (ref_rows) |want_r| {
                for (want_r, rows) |wr, gr| {
                    try testing.expectEqual(wr.len, gr.len);
                    for (wr, gr) |wv, gv| {
                        switch (wv) {
                            .f => |wf| try testing.expectEqual(@as(u64, @bitCast(wf)), @as(u64, @bitCast(gv.f))),
                            .i => |wi| try testing.expectEqual(wi, gv.i),
                            .null_val => try testing.expect(gv == .null_val),
                            else => unreachable,
                        }
                    }
                }
            } else {
                ref_rows = rows;
                ref_res = res;
                res_kept = true;
            }
        }
    }

    // 3. Tight-budget rollback & same-budget parity: every budget produces the same answer or refusal with zero ledger leak.
    {
        var saw_direct = false;
        var saw_fallback = false;
        var limit: usize = 128 << 10;
        while (limit <= 64 << 20) : (limit *= 2) {
            var base_ledger: core_memory.SharedBudget = .{ .limit = limit };
            var base = try @import("test_support.zig").makeArgs(a, .{
                .inputs = &inputs,
                .metas = &.{meta},
                .aggregate = "count(*) AS c, sum(denom) AS sd",
                .group_by = "uv",
                .max_memory = limit,
                .ledger = &base_ledger,
                .parallelism = 4,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .off,
            });
            var want_err: ?anyerror = null;
            var want: ?MultiAggResult = null;
            if (scan_execute.runMultiAggregate(gpa, a, base)) |r| want = r else |e| want_err = e;
            defer if (want) |r| freeResult(r);
            if (want_err != null) try testing.expectEqual(@as(usize, 0), base_ledger.used.load(.monotonic));

            var cand_ledger: core_memory.SharedBudget = .{ .limit = limit };
            base.ledger = &cand_ledger;
            base.direct_hash_fold = .force;
            if (scan_execute.runMultiAggregate(gpa, a, base)) |got| {
                defer freeResult(got);
                try testing.expect(want_err == null);
                try expectSameAnswer(want.?, got);
                if (got.timings.core.paths.has(.direct_hash_fold)) {
                    saw_direct = true;
                } else {
                    saw_fallback = true;
                }
            } else |e| {
                try testing.expectEqual(want_err.?, e);
                try testing.expectEqual(@as(usize, 0), cand_ledger.used.load(.monotonic));
            }
        }
        try testing.expect(saw_direct and saw_fallback);
    }

    // 4. Same-budget fault parity: computed aggregate DivisionByZero matches incumbent error with zero ledger leak.
    {
        var base_ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var base = try @import("test_support.zig").makeArgs(a, .{
            .inputs = &inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c, sum(100 // denom) AS sd",
            .group_by = "uk",
            .max_memory = 64 << 20,
            .ledger = &base_ledger,
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        });
        const want_err = scan_execute.runMultiAggregate(gpa, a, base);
        try testing.expectError(error.DivisionByZero, want_err);
        try testing.expectEqual(@as(usize, 0), base_ledger.used.load(.monotonic));

        var cand_ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        base.ledger = &cand_ledger;
        base.direct_hash_fold = .force;
        const got_err = scan_execute.runMultiAggregate(gpa, a, base);
        try testing.expectError(error.DivisionByZero, got_err);
        try testing.expectEqual(@as(usize, 0), cand_ledger.used.load(.monotonic));
    }
}

test "direct_hash_fold: corrupt page fault parity and K2 covered-shape redirect" {
    const thrift_mod = @import("../thrift.zig");
    const loadFixture = @import("test_support.zig").loadFixture;
    const gpa = testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    const bytes = (try loadFixture("ci/fixtures/parquet/filtered_records_indexed.parquet")) orelse
        return error.SkipZigTest;
    defer gpa.free(bytes);
    const meta = try metadata.open(a, bytes);

    // Corrupt page fails identically to unforced scan at every worker count with zero ledger leak.
    const chunk = meta.row_groups.items[0].columns.items[0];
    var index_reader = thrift_mod.Reader.init(bytes[@intCast(chunk.offset_index_offset.?)..]);
    const index = try schema.OffsetIndex.read(a, &index_reader);
    const bad = try a.dupe(u8, bytes);
    const offset: usize = @intCast(index.page_locations.items[0].offset);
    var header_reader = thrift_mod.Reader.init(bad[offset..]);
    const header = try schema.PageHeader.read(&header_reader);
    const body = offset + header_reader.pos;
    @memset(bad[body..][0..@min(12, @as(usize, @intCast(header.compressed_page_size)))], 0xff);
    const bad_inputs = [_]types.Input{.{ .name = "corrupt.parquet", .bytes = bad }};

    for (1..5) |jobs| {
        var args = try @import("test_support.zig").makeArgs(a, .{
            .inputs = &bad_inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c",
            .group_by = "k,f",
            .max_memory = 512 << 20,
            .parallelism = jobs,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        });
        const plain = failed: {
            var r = scan_execute.prepareAggregate(gpa, a, args, false) catch |e| break :failed e;
            r.deinit(gpa);
            return error.TestUnexpectedResult;
        };
        try testing.expect(consumer.isDecodeError(plain));
        const column = consumer.decodeFailure().?.column;
        const page = consumer.decodeFailure().?.page;

        var budget: core_memory.SharedBudget = .{ .limit = args.max_memory };
        args.direct_hash_fold = .force;
        args.ledger = &budget;
        // The fold stops at the fault; the established scan then meets it and reports it.
        const forced = failed: {
            var r = scan_execute.runMultiAggregate(gpa, a, args) catch |e| break :failed e;
            r.deinit(gpa);
            return error.TestUnexpectedResult;
        };
        try testing.expectEqual(plain, forced);
        try testing.expectEqual(column, consumer.decodeFailure().?.column);
        try testing.expectEqual(page, consumer.decodeFailure().?.page);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        try testing.expectEqual(@as(usize, 2), scan_execute.test_attempts.load(.monotonic));

        // Under a filter too, and the fold is not run again on one worker.
        args.bound_aggregate = try @import("test_support.zig").bindFlags(a, &meta, .{ .aggregate = "count(*) AS c", .group_by = "k,f", .filter = "f < 160" });
        args.decode_batch_rows = 64;
        args.decode_limit = 1 << 12;
        test_run_attempts.store(0, .monotonic);
        try testing.expectError(plain, scan_execute.runMultiAggregate(gpa, a, args));
        try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 2), scan_execute.test_attempts.load(.monotonic));
    }
}

test "direct_hash_fold: the fold takes the generic hash route at any cache size and rolls back sampling budget" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 4096-row RG cloned 200x => 819,200 rows (>= 500k selector threshold).
    const rows_per_rg = 4096;
    const k = try a.alloc(i32, rows_per_rg);
    const v = try a.alloc(i64, rows_per_rg);
    const d = try a.alloc(f64, rows_per_rg);
    for (0..rows_per_rg) |i| {
        k[i] = @intCast(i * 5);
        v[i] = @intCast(i * 3);
        d[i] = @as(f64, @floatFromInt(i)) * 0.5;
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i32 = .{ .values = k } }, .parquet_type = .INT32, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = v } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = d } }, .parquet_type = .DOUBLE, .nullable = false },
    };
    const sink = try a.create(streaming.MemorySink);
    sink.* = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, rows_per_rg, .SNAPPY, .{}, .{});
    var meta = try metadata.open(a, sink.buffer.items);
    const clones = try a.alloc(schema.RowGroup, 200);
    @memset(clones, meta.row_groups.items[0]);
    meta.row_groups.items = clones;
    meta.num_rows *= 200;

    const inputs = [_]types.Input{.{ .name = "sel.parquet", .bytes = sink.buffer.items }};
    const sel_args = try @import("test_support.zig").makeArgs(a, .{
        .inputs = &inputs,
        .metas = &.{meta},
        .aggregate = "count(*) AS c, sum(v) AS sv",
        .group_by = "k",
        .parallelism = 4,
    });
    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(a, "count(*) AS c, sum(v) AS sv", &meta, null);
    const key_items = try expr_parser.parseGroupByOf(a, "k", &meta, null, &.{});
    const keys = try a.alloc(expr_ast.Expr, key_items.len);
    for (key_items, keys) |item, *dst| dst.* = item.expr;
    const outputs = [_]BoundOutputColumn{
        .{ .source = .{ .key = 0 }, .name = "k" },
        .{ .source = .{ .agg = 0 }, .name = "c" },
        .{ .source = .{ .agg = 1 }, .name = "sv" },
    };
    const plan: agg_plan.Plan = try .init(a, .{
        .filter = null,
        .calls = calls,
        .group_keys = keys,
    }, &.{meta}, .fromFlags(false, false));
    const sp: ScanPlan = .{
        .dispatch = .{
            .strategy = .plain_hash,
            .use_blocks = true,
            .tables = 1,
            .count_columns = false,
            .sketch_fits = false,
            .keys_unique = false,
            .filter_small = false,
            .count_agg = null,
            .census_allowed = false,
            .census_fused = false,
        },
    };

    const work = try a.alloc(WorkItem, clones.len);
    for (work, 0..) |*w, i| w.* = .{
        .file = 0,
        .rg = i,
        .agg_start = 0,
        .agg_len = calls.len,
        .columns = plan.columns,
        .accumulators = &.{},
    };

    // The route reads the plan and the footers, never the cache a worker keeps: every case answers alike on a host with
    // a roomy cache, a tight one (no L3), and none discovered.
    const hosts = [_]?hw.Cpu{
        .{ .l2 = .{ .bytes = 1 << 20, .max_sharing = 1 } },
        .{ .l2 = .{ .bytes = 64 << 10, .max_sharing = 1 } },
        .{},
    };
    defer hw.test_cpu = null;
    // How the key chunks read in the footers: no dictionary, one that proves its data pages (v1 signature), or one a
    // writer without encoding stats leaves behind (RLE_DICTIONARY with a dictionary page).
    const Footer = enum { plain, covered, legacy, mixed };
    const wide_calls = try expr_parser.parseAggList(a, "count(*) AS c, sum(v) AS sv, max(v) AS mx", &meta, null);
    const Case = struct {
        dense: bool = false,
        strategy: @TypeOf(sp.dispatch.strategy) = .plain_hash,
        filter: ?[]const u8 = null,
        limit: usize = 512 << 20,
        reason: FoldDecline,
        footer: Footer = .plain,
        entries: ?u64 = null,
        /// The share of rows the filter passes, as the planner estimates it.
        share: f64 = 1.0,
        /// Two aggregates beside the count, where the other cases have one.
        wide: bool = false,
        /// The key's footer bounds span fewer values than the run codes by offset.
        narrow: bool = false,
        /// A HAVING predicate filters groups in Phase 2 before building answer rows.
        having: bool = false,
        /// An ORDER BY ... LIMIT cuts groups in Phase 2 before building answer rows.
        order_limit: ?u64 = null,
    };
    // No dictionary bounds the groups; the footers' key bounds (0 to 4095) still do.
    const unknown_stat: ndv.Stat = .{
        .lo = 4096,
        .hi = 819_200,
        .confidence = .unknown,
        .covered_rows = 0,
        .entries = null,
    };
    const cases = [_]Case{
        // Every plan but the generic hash route keeps its query: a dense domain, a dictionary, a first-keys prefix.
        .{ .dense = true, .reason = .incumbent_kept },
        .{ .footer = .covered, .reason = .incumbent_kept },
        .{ .footer = .covered, .strategy = .sketch, .reason = .incumbent_kept },
        // A writer that leaves out the encoding stats still has a dictionary the run codes.
        .{ .footer = .legacy, .reason = .incumbent_kept },
        .{ .footer = .legacy, .strategy = .partitioned_hash, .reason = .incumbent_kept },
        .{ .strategy = .first_keys, .reason = .incumbent_kept },
        // A dictionary with an entry for one row in eight or more codes nothing: the fold takes it.
        .{ .footer = .covered, .entries = 819_200, .reason = .generic_hash },
        .{ .footer = .legacy, .entries = 400_000, .reason = .generic_hash },
        .{ .footer = .covered, .entries = 4096, .reason = .incumbent_kept },
        // HAVING on a coded key whose run still hashes >= 30% of rows goes to the fold (Phase 2 cuts before building
        // answer rows), unless dense, narrow-ranged, low-cardinality, or short of memory.
        .{ .footer = .mixed, .having = true, .reason = .generic_hash },
        .{ .footer = .mixed, .having = false, .reason = .incumbent_kept },
        .{ .footer = .mixed, .having = true, .limit = 2 << 20, .reason = .incumbent_kept },
        .{ .footer = .covered, .entries = 4096, .having = true, .reason = .incumbent_kept },
        .{ .footer = .mixed, .having = true, .dense = true, .reason = .incumbent_kept },
        .{ .narrow = true, .having = true, .reason = .incumbent_kept },
        // ORDER BY ... LIMIT on a coded key whose run still hashes >= 30% of rows goes to the fold (Phase 2 cuts
        // before building answer rows), unless dense, narrow-ranged, low-cardinality, or short of memory.
        .{ .footer = .mixed, .order_limit = 10, .reason = .generic_hash },
        .{ .footer = .mixed, .order_limit = 100_000, .reason = .incumbent_kept },
        .{ .footer = .mixed, .order_limit = 10, .limit = 2 << 20, .reason = .incumbent_kept },
        .{ .footer = .covered, .entries = 4096, .order_limit = 10, .reason = .incumbent_kept },
        .{ .footer = .mixed, .order_limit = 10, .dense = true, .reason = .incumbent_kept },
        .{ .narrow = true, .order_limit = 10, .reason = .incumbent_kept },
        // An integer key the footers bound to a few thousand values is coded by offset, dictionary or none.
        .{ .narrow = true, .reason = .incumbent_kept },
        .{ .narrow = true, .strategy = .sketch, .reason = .incumbent_kept },
        // The generic hash route, plain, partitioned or sketched, with or without a filter, goes to the fold.
        .{ .reason = .generic_hash },
        .{ .strategy = .partitioned_hash, .reason = .generic_hash },
        .{ .strategy = .sketch, .filter = "k >= 0", .reason = .generic_hash },
        // A filter that leaves under one row in eight keeps the incumbent, which groups the survivors alone.
        .{ .filter = "k >= 0", .share = 0.1, .reason = .incumbent_kept },
        .{ .strategy = .partitioned_hash, .filter = "k >= 0", .share = 0.1, .reason = .incumbent_kept },
        .{ .filter = "k >= 0", .share = 0.2, .reason = .generic_hash },
        // A count cut with two aggregates beside the count keeps its sketch, which computes them for the winners alone,
        // whether or not a dictionary that codes nothing covers the key. With one, the fold takes it.
        .{ .strategy = .sketch, .wide = true, .reason = .incumbent_kept },
        .{ .footer = .covered, .entries = 819_200, .strategy = .sketch, .wide = true, .reason = .incumbent_kept },
        .{ .footer = .covered, .entries = 819_200, .strategy = .sketch, .reason = .generic_hash },
        .{ .strategy = .sketch, .reason = .generic_hash },
        // Short of memory it stays with the incumbent.
        .{ .limit = 2 << 20, .reason = .insufficient_headroom },
        .{ .limit = 1 << 30, .reason = .generic_hash },
    };
    const cm = &meta.row_groups.items[0].columns.items[0].meta_data.?;
    const plain_encodings = cm.encodings.items;
    const plain_stats = cm.encoding_stats;
    const plain_dictionary = cm.dictionary_page_offset;
    const wide_stats = cm.statistics;
    var narrow_stats = cm.statistics.?;
    narrow_stats.min_value = &std.mem.toBytes(@as(i32, 0));
    narrow_stats.max_value = &std.mem.toBytes(@as(i32, 100));
    const plain_rg = clones[0];
    const mixed_plain_cols = try a.dupe(schema.ColumnChunk, plain_rg.columns.items);
    const mixed_plain_rg: schema.RowGroup = .{
        .columns = .fromOwnedSlice(mixed_plain_cols),
        .total_byte_size = plain_rg.total_byte_size,
        .num_rows = plain_rg.num_rows,
    };
    const having_gt1: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .gt, .literal = .{ .number = "1" } } };
    const order_by_sv = [_]expr_ast.OrderKey{.{ .column = 2, .descending = true }};
    for (cases) |c| {
        cm.statistics = if (c.narrow) narrow_stats else wide_stats;
        // Every row group's key chunk is dictionary-coded, as `membership.dictionaryCodesChunk` reads the footer;
        // `.mixed` leaves half plain so the key is coded yet still hashes >= 30% of rows.
        cm.encodings.items = switch (c.footer) {
            .plain => plain_encodings,
            .covered, .mixed => try a.dupe(schema.Encoding, &.{ .PLAIN_DICTIONARY, .RLE }),
            .legacy => try a.dupe(schema.Encoding, &.{ .RLE_DICTIONARY, .RLE }),
        };
        cm.encoding_stats = if (c.footer == .plain) plain_stats else null;
        cm.dictionary_page_offset = if (c.footer == .legacy) 4 else plain_dictionary;
        @memset(clones[100..], if (c.footer == .mixed) mixed_plain_rg else clones[0]);
        var stat = unknown_stat;
        stat.entries = c.entries;
        for (hosts) |host| {
            hw.test_cpu = host;
            var budget: core_memory.SharedBudget = .{ .limit = c.limit };
            var args = sel_args;
            args.max_memory = c.limit;
            args.ledger = &budget;
            if (c.filter != null) {
                args.bound_aggregate = try @import("test_support.zig").bindFlags(a, &meta, .{
                    .aggregate = "count(*) AS c, sum(v) AS sv",
                    .group_by = "k",
                    .filter = c.filter,
                });
            }
            if (c.having) args.result_order.having = &having_gt1;
            if (c.order_limit) |lim| {
                args.result_order.keys = &order_by_sv;
                args.result_order.limit = lim;
            }
            var routed = sp;
            routed.dispatch.strategy = c.strategy;
            const dec = try selectForAuto(gpa, a, args, &.{meta}, &plan, routed, work, if (c.wide) wide_calls else calls, &.{}, keys, &outputs, stat, c.share, c.dense, 4);
            try testing.expectEqual(c.reason, dec.reason);
            try testing.expectEqual(c.reason == .generic_hash, dec.use_direct);
            // Sampling draws on the ledger and gives every byte back.
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
    @memset(clones[100..], clones[0]);
    cm.encodings.items = plain_encodings;
    cm.encoding_stats = plain_stats;
    cm.dictionary_page_offset = plain_dictionary;
    cm.statistics = wide_stats;

    // With its worst-case peak at 75% of the credit, past the 60% margin, the fold still takes a query whose
    // incumbent estimates more: declining would hand it to a route that needs more memory. Measured on 8 DOUBLE sums
    // over 45M groups: a 16 GB fold declined at 24 GB and the ~27 GB incumbent refused after 104 s.
    hw.test_cpu = .{};
    var probe: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    var args = sel_args;
    args.max_memory = 1 << 30;
    args.ledger = &probe;
    const probe_worst = (try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, &.{}, keys, &outputs, unknown_stat, 1.0, false, 4)).est_live_peak;
    const tight_limit: usize = @intCast(probe_worst / 3 * 4);
    var tight_probe: core_memory.SharedBudget = .{ .limit = tight_limit };
    args.max_memory = tight_limit;
    args.ledger = &tight_probe;
    const worst = (try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, &.{}, keys, &outputs, unknown_stat, 1.0, false, 4)).est_live_peak;
    const worst_layout = (try admit(a, args, &.{meta}, &plan, work, calls, keys, &outputs)).?;
    const worst_est = estimateLivePeakBytes(&worst_layout, &outputs, args, worst_layout.rows, worst_layout.rows, false, 1.0, 4, 4, work.len, decodeBytes(&.{meta}, work), null, .{});
    const worst_table = worst -| worst_est.answer;
    // Only a plain table spends what `group_bytes` prices; shared partitions keep the margin.
    const Margin = struct { incumbent: ?u64, reason: FoldDecline, strategy: @TypeOf(sp.dispatch.strategy) = .plain_hash };
    for ([_]Margin{
        .{ .incumbent = null, .reason = .insufficient_headroom },
        .{ .incumbent = worst_table, .reason = .insufficient_headroom },
        .{ .incumbent = worst_table + 1, .reason = .generic_hash },
        .{ .incumbent = worst *| 1000, .reason = .insufficient_headroom, .strategy = .partitioned_hash },
    }) |c| {
        var budget: core_memory.SharedBudget = .{ .limit = tight_limit };
        args.max_memory = budget.limit;
        args.ledger = &budget;
        var with_incumbent = sp;
        with_incumbent.group_bytes = c.incumbent;
        with_incumbent.dispatch.strategy = c.strategy;
        const dec = try selectForAuto(gpa, a, args, &.{meta}, &plan, with_incumbent, work, calls, &.{}, keys, &outputs, unknown_stat, 1.0, false, 4);
        try testing.expectEqual(c.reason, dec.reason);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    // With HAVING (+ ORDER BY LIMIT), declining forces the incumbent to materialize every pre-HAVING group, so
    // `peakFits` admits up to 80% of available credit (75% fits, 90% declines) and does not price pre-HAVING output.
    var cut_args = sel_args;
    cut_args.result_order.having = &having_gt1;
    cut_args.result_order.keys = &order_by_sv;
    cut_args.result_order.limit = 20;
    const cut_layout = (try admit(a, cut_args, &.{meta}, &plan, work, calls, keys, &outputs)).?;
    const cut_est = estimateLivePeakBytes(&cut_layout, &outputs, cut_args, cut_layout.rows, cut_layout.rows, true, 1.0, 4, 4, work.len, decodeBytes(&.{meta}, work), null, .{});
    try testing.expectEqual(@as(u64, 0), cut_est.answer);
    for ([_]struct { limit: usize, want: FoldDecline }{
        .{ .limit = @intCast(cut_est.peak * 4 / 3), .want = .generic_hash }, // 75% <= 80%
        .{ .limit = @intCast(cut_est.peak * 10 / 9), .want = .insufficient_headroom }, // 90% > 80%
    }) |tc| {
        var budget: core_memory.SharedBudget = .{ .limit = tc.limit };
        cut_args.max_memory = tc.limit;
        cut_args.ledger = &budget;
        var part_sp = sp;
        part_sp.dispatch.strategy = .partitioned_hash;
        part_sp.group_bytes = null;
        const dec = try selectForAuto(gpa, a, cut_args, &.{meta}, &plan, part_sp, work, calls, &.{}, keys, &outputs, unknown_stat, 1.0, false, 4);
        try testing.expectEqual(tc.want, dec.reason);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "LE12: OPTIONAL zero-null stats, real/unknown/mixed nulls, and INT64/DECIMAL SUM/AVG overflow" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 1. OPTIONAL zero-null INT64 + DECIMAL(18,2) file (PyArrow/Polars style): fast lane admitted, exact parity.
    {
        const n = 256;
        const k = try a.alloc(i64, n);
        const k_def = try a.alloc(u32, n);
        const v64 = try a.alloc(i64, n);
        const v64_def = try a.alloc(u32, n);
        const vd = try a.alloc(i128, n);
        const vd_def = try a.alloc(u32, n);
        const big = try a.alloc(i64, n);
        const big_d = try a.alloc(i128, n);
        for (0..n) |i| {
            k[i] = @intCast(i % 17);
            k_def[i] = 1;
            v64[i] = @as(i64, @intCast(i)) * 1_000_000_000 - 50_000_000_000;
            v64_def[i] = 1;
            vd[i] = @as(i128, @intCast(i % 41)) * 123 - 1000;
            vd_def[i] = 1;
            // Repeated large values whose group sum overflows i64 (> 9.22e18) -> must fall back to i128 cleanly!
            big[i] = std.math.maxInt(i64) / 2;
            big_d[i] = @divTrunc(@as(i128, std.math.maxInt(i64)), 2);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = k, .def_levels = k_def, .max_def = 1 } }, .parquet_type = .INT64, .nullable = true },
            .{ .name = "v64", .col = .{ .i64 = .{ .values = v64, .def_levels = v64_def, .max_def = 1 } }, .parquet_type = .INT64, .nullable = true },
            .{
                .name = "vd",
                .col = .{ .i128 = .{ .values = vd, .def_levels = vd_def, .max_def = 1 } },
                .parquet_type = .FIXED_LEN_BYTE_ARRAY,
                .type_length = 8,
                .nullable = true,
                .dec = .{ .precision = 18, .scale = 2 },
            },
            .{ .name = "big", .col = .{ .i64 = .{ .values = big } }, .parquet_type = .INT64, .nullable = false },
            .{
                .name = "big_d",
                .col = .{ .i128 = .{ .values = big_d } },
                .parquet_type = .FIXED_LEN_BYTE_ARRAY,
                .type_length = 8,
                .nullable = false,
                .dec = .{ .precision = 18, .scale = 2 },
            },
        };
        const sink = try a.create(streaming.MemorySink);
        sink.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, n, .SNAPPY, .{}, .{});
        const meta = try metadata.open(a, sink.buffer.items);
        const work = [_]WorkItem{.{ .file = 0, .rg = 0, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} }};

        // Corroborated zero-null OPTIONAL columns must report nullable == false.
        try testing.expectEqual(@as(?bool, false), isLeafNullable(&.{meta}, &work, 0));
        try testing.expectEqual(@as(?bool, false), isLeafNullable(&.{meta}, &work, 1));
        try testing.expectEqual(@as(?bool, false), isLeafNullable(&.{meta}, &work, 2));

        // Stripping null_count stats (unknown nulls) must conservatively report nullable == true.
        var stripped_meta = meta;
        const stripped_rgs = try a.dupe(schema.RowGroup, meta.row_groups.items);
        const stripped_cols = try a.dupe(schema.ColumnChunk, stripped_rgs[0].columns.items);
        stripped_cols[0].meta_data.?.statistics.?.null_count = null;
        stripped_rgs[0].columns.items = stripped_cols;
        stripped_meta.row_groups.items = stripped_rgs;
        try testing.expectEqual(@as(?bool, true), isLeafNullable(&.{stripped_meta}, &work, 0));

        // Exact parity between forced direct_hash_fold and default executor on OPTIONAL INT64 + DECIMAL SUM/AVG + overflow!
        const inputs = [_]types.Input{.{ .name = "le12_opt.parquet", .bytes = sink.buffer.items }};
        const queries = [_]struct { agg: []const u8, order_col: usize }{
            .{ .agg = "count(*) AS c, sum(v64) AS s, avg(v64) AS m", .order_col = 2 },
            .{ .agg = "sum(vd) AS sd, avg(vd) AS ad", .order_col = 1 },
            .{ .agg = "sum(vd) AS sd, avg(vd) AS ad", .order_col = 2 },
            .{ .agg = "sum(big) AS sb", .order_col = 1 },
            .{ .agg = "sum(big_d) AS sbd", .order_col = 1 },
        };
        for (queries) |q| {
            var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = q.agg,
                .group_by = "k",
                .parallelism = 4,
                .result_order = .{
                    .keys = &.{ .{ .column = q.order_col, .descending = true }, .{ .column = 0, .descending = false } },
                    .limit = 10,
                },
            });
            base.direct_hash_fold = .off;
            var want = try scan_execute.runMultiAggregate(gpa, a, base);
            defer freeResult(want);
            try want.output.applyResultOrder(gpa, base.result_order);

            var forced = base;
            forced.direct_hash_fold = .force;
            var got = try scan_execute.runMultiAggregate(gpa, a, forced);
            defer freeResult(got);
            try got.output.applyResultOrder(gpa, base.result_order);

            try expectSameAnswer(want, got);
            // Verify exact DECIMAL result types/scales match default executor.
            const wcols = want.state.group_col_types.?;
            const gcols = got.state.group_col_types.?;
            try testing.expectEqual(wcols.len, gcols.len);
            for (wcols, gcols) |wc, gc| {
                try testing.expectEqual(wc.lane, gc.lane);
                try testing.expectEqual(wc.dec, gc.dec);
            }
        }
    }

    // 2. Mixed RGs (RG 0 zero-null, RG 1 with real nulls) -> isColumnNullable == true, exact answer parity!
    {
        const n = 64;
        const k0 = try a.alloc(i64, n);
        const d0 = try a.alloc(u32, n);
        const k1 = try a.alloc(i64, n);
        const d1 = try a.alloc(u32, n);
        const v = try a.alloc(i64, n);
        for (0..n) |i| {
            k0[i] = @intCast(i % 7);
            d0[i] = 1;
            k1[i] = @intCast(i % 7);
            d1[i] = if (i % 5 == 0) 0 else 1;
            v[i] = @intCast(i + 1);
        }
        const cols0 = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = k0, .def_levels = d0, .max_def = 1 } }, .parquet_type = .INT64, .nullable = true },
            .{ .name = "v", .col = .{ .i64 = .{ .values = v } }, .parquet_type = .INT64, .nullable = false },
        };
        const cols1 = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = k1, .def_levels = d1, .max_def = 1 } }, .parquet_type = .INT64, .nullable = true },
            .{ .name = "v", .col = .{ .i64 = .{ .values = v } }, .parquet_type = .INT64, .nullable = false },
        };
        const s0 = try a.create(streaming.MemorySink);
        s0.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, s0.sink(), &cols0, n, .SNAPPY, .{}, .{});
        const s1 = try a.create(streaming.MemorySink);
        s1.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, s1.sink(), &cols1, n, .SNAPPY, .{}, .{});
        const m0 = try metadata.open(a, s0.buffer.items);
        const m1 = try metadata.open(a, s1.buffer.items);
        const metas = [_]schema.FileMetaData{ m0, m1 };
        const work = [_]WorkItem{
            .{ .file = 0, .rg = 0, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} },
            .{ .file = 1, .rg = 0, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} },
        };
        try testing.expectEqual(@as(?bool, true), isLeafNullable(&metas, &work, 0));

        const inputs = [_]types.Input{
            .{ .name = "rg0.parquet", .bytes = s0.buffer.items },
            .{ .name = "rg1.parquet", .bytes = s1.buffer.items },
        };
        var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(v) AS s",
            .group_by = "k",
            .parallelism = 2,
            .result_order = .{ .keys = &.{ .{ .column = 2, .descending = true }, .{ .column = 0, .descending = false } } },
        });
        base.direct_hash_fold = .off;
        var want = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, base.result_order);
        var forced = base;
        forced.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(gpa, a, forced);
        defer freeResult(got);
        try got.output.applyResultOrder(gpa, base.result_order);
        try expectSameAnswer(want, got);
    }
}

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

test "direct_hash_fold: DOUBLE rows folded as one-row partials match F64Sum.add bit for bit" {
    const inf = std.math.inf(f64);
    const nan = std.math.nan(f64);
    const specials = [_]f64{ 1e16, 1.0, -1e16, 2.5, -0.0, 0.0, 0x1.0p-1074, -0x1.0p-1074, inf, -inf, nan, -nan };
    var prng = std.Random.DefaultPrng.init(0x5eed_f64);
    const rand = prng.random();
    for (0..2000) |round| {
        // Rows as the old push folded them: the first present value seeds the sum, later ones `add`.
        var seeded = false;
        var want: F64Sum = .{};
        var got: FastF64Entry = undefined;
        var got_init = false;
        const len = 1 + rand.uintLessThan(usize, 64);
        for (0..len) |i| {
            const present = rand.uintLessThan(u8, 8) != 0;
            const special = round % 4 != 0 and rand.uintLessThan(u8, 6) == 0;
            const mag = std.math.ldexp(rand.float(f64), rand.intRangeAtMost(i32, -70, 70));
            const signed = if (rand.boolean()) mag else -mag;
            const v = if (special) specials[rand.uintLessThan(usize, specials.len)] else signed;
            if (present) {
                if (seeded) want.add(v) else want = F64Sum.init(v);
                seeded = true;
            }
            const row: FastF64Entry = .{
                .key = .{7},
                .first_and_null = @intCast(i),
                .count = 1,
                .agg_count = .{@intFromBool(present)},
                .fsum = .{if (present) F64Sum.init(v) else .{}},
            };
            if (got_init) try F64Spec.merge(&got, &row) else got = row;
            got_init = true;
        }
        try testing.expectEqual(@as(u32, @intCast(len)), got.count);
        if (!seeded) {
            try testing.expectEqual(@as(u32, 0), got.agg_count[0]);
            continue;
        }
        try testing.expectEqual(@as(u64, @bitCast(want.sum)), @as(u64, @bitCast(got.fsum[0].sum)));
        try testing.expectEqual(@as(u64, @bitCast(want.comp)), @as(u64, @bitCast(got.fsum[0].comp)));
    }
}

/// Three keys for one grouping (`k` BIGINT, `d` DECIMAL(18, 2) = k / 100) over `v`, in row groups of `rg_rows`.
fn writeDoubleKeyFile(a: Allocator, k: []const i64, v: []const f64, rg_rows: usize) ![]const u8 {
    const streaming = @import("../writer/streaming.zig");
    const dec: expr_ast.Dec = .{ .precision = 18, .scale = 2 };
    const sink = try a.create(streaming.MemorySink);
    sink.* = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    var cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &.{} } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .i64 = .{ .values = &.{} } }, .parquet_type = .INT64, .nullable = false, .dec = dec },
        .{ .name = "v", .col = .{ .f64 = .{ .values = &.{} } }, .parquet_type = .DOUBLE, .nullable = false },
    };
    var at: usize = 0;
    while (at < k.len) : (at += rg_rows) {
        const end = @min(k.len, at + rg_rows);
        cols[0].col.i64.values = k[at..end];
        cols[1].col.i64.values = k[at..end];
        cols[2].col.f64.values = v[at..end];
        try file.append(&cols, end - at, .UNCOMPRESSED, .{}, .{});
    }
    _ = try file.finish(&cols);
    return sink.buffer.items;
}

/// The first group's `sum(v)` and `avg(v)`, in first-seen order, on the direct fold or off it; `folded` checks which
/// route answered.
fn firstGroupDouble(
    gpa: Allocator,
    a: Allocator,
    bytes: []const u8,
    key: []const u8,
    jobs: usize,
    fold: bool,
    folded: bool,
) ![2]f64 {
    const inputs = [_]types.Input{.{ .name = "double-keys.parquet", .bytes = bytes }};
    const res = try @import("test_support.zig").runAgg(gpa, a, .{
        .inputs = &inputs,
        .aggregate = "sum(v) AS s, avg(v) AS a",
        .group_by = key,
        .parallelism = jobs,
        .direct_hash_fold = if (fold) @as(@FieldType(types.MultiAggArgs, "direct_hash_fold"), .force) else .off,
    });
    defer freeResult(res);
    try testing.expectEqual(folded, res.timings.core.paths.has(.direct_hash_fold_f64));
    const row = res.output.group_rows.?[0];
    return .{ row[1].f, row[2].f };
}

test "direct_hash_fold: a DOUBLE sum that overflows only in the fold's order is run again, an Infinity or NaN is not" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    // Key 0 takes -1e308; keys 1 to 2047 fill the local table, so key 2048 flushes it; key 0 then takes 1e308 twice,
    // which is infinity in a partial of its own. In row order the sum is 1e308, as it is exactly.
    const fresh = 20_000;
    const k = try a.alloc(i64, 4098 + fresh);
    const v = try a.alloc(f64, k.len);
    @memset(v, 0);
    for (k, 0..) |*key, i| key.* = @intCast(switch (i) {
        0...2047 => i,
        2048...4094 => i - 2047,
        4095 => 2048,
        4096, 4097 => 0,
        else => i - 2049,
    });
    v[0] = -1e308;
    v[4096] = 1e308;
    v[4097] = 1e308;
    const exact = [2]f64{ 1e308, 1e308 / 3.0 };
    for ([_]usize{ k.len, 8192 }) |rg_rows| {
        const bytes = try writeDoubleKeyFile(a, k, v, rg_rows);
        for ([_]usize{ 1, 16 }) |jobs| {
            for ([_][]const u8{ "k + 1 AS g", "d" }) |key| for ([_]bool{ true, false }) |fold|
                try testing.expectEqual(exact, try firstGroupDouble(gpa, a, bytes, key, jobs, fold, false));
            try testing.expectEqual(exact, try firstGroupDouble(gpa, a, bytes, "k", jobs, false, false));
            // The fold's partials of a plain key overflow, so the hash route runs the query again.
            try testing.expectEqual(exact, try firstGroupDouble(gpa, a, bytes, "k", jobs, true, false));
        }
    }
    // Values that hold an Infinity or a NaN, met in different partials: the fold's answer stands.
    const inf = std.math.inf(f64);
    const nan = std.math.nan(f64);
    for ([_][3]f64{ .{ inf, 1e308, inf }, .{ inf, -inf, nan }, .{ nan, 1e308, nan } }) |case| {
        v[0] = case[0];
        v[4096] = case[1];
        v[4097] = 0;
        const bytes = try writeDoubleKeyFile(a, k, v, 8192);
        for (try firstGroupDouble(gpa, a, bytes, "k", 16, true, true)) |got|
            try testing.expect(if (std.math.isNan(case[2])) std.math.isNan(got) else got == case[2]);
    }
}

test "direct_hash_fold: cancelling DOUBLE sums answer alike on every route under a DECIMAL or computed key" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const n_rgs = 16;
    const rg_rows = 32768;
    const k = try a.alloc(i64, n_rgs * rg_rows);
    const v = try a.alloc(f64, k.len);
    @memset(v, 1);
    for (k, 0..) |*key, i| key.* = @intCast(i * 1000003 + 1000);
    const offsets = [_]usize{ 0, 11000, 11720, 12440, 13160, 13880 };
    const vals = [_]f64{ 1e100, 1e30, 1, -1e100, -1e30, 2 };
    for (0..n_rgs) |rg| for (offsets, vals) |off, val| for (0..720) |h| {
        k[rg * rg_rows + off + h] = @intCast(h);
        v[rg * rg_rows + off + h] = val;
    };
    const bytes = try writeDoubleKeyFile(a, k, v, rg_rows);
    // The exact sum is 48. Every route loses some of it: row order all, the fold's partials a third.
    for ([_]usize{ 1, 16 }) |jobs| {
        for ([_][]const u8{ "k + 1 AS g", "d" }) |key| for ([_]bool{ true, false }) |fold|
            try testing.expectEqual([2]f64{ 0, 0 }, try firstGroupDouble(gpa, a, bytes, key, jobs, fold, false));
        try testing.expectEqual([2]f64{ 0, 0 }, try firstGroupDouble(gpa, a, bytes, "k", jobs, false, false));
        try testing.expectEqual([2]f64{ 32, 32.0 / 96.0 }, try firstGroupDouble(gpa, a, bytes, "k", jobs, true, true));
    }
}

test "direct_hash_fold: a key column stored as another type in a second file takes the route that refuses it" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");
    const n = 4096;
    const k = try a.alloc(i64, n);
    const bits = try a.alloc(i64, n);
    const b = try a.alloc(bool, n);
    for (k, bits, b, 0..) |*key, *int, *flag, i| {
        key.* = @intCast(i);
        int.* = @intCast(i % 2);
        flag.* = i % 2 == 1;
    }
    // `b` is BOOLEAN in the first file and BIGINT in the second; `d` is DECIMAL(18, 2) in both.
    var files: [2][]const u8 = undefined;
    for (&files, 0..) |*bytes, f| {
        const sink = try a.create(streaming.MemorySink);
        sink.* = .{ .arena = a };
        var file = try consumer.AggregateFile.init(a, sink.sink());
        defer file.deinit();
        var cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = k } }, .parquet_type = .INT64, .nullable = false },
            .{
                .name = "d",
                .col = .{ .i64 = .{ .values = k } },
                .parquet_type = .INT64,
                .nullable = false,
                .dec = .{ .precision = 18, .scale = 2 },
            },
            if (f == 0)
                .{ .name = "b", .col = .{ .boolean = .{ .values = b } }, .parquet_type = .BOOLEAN, .nullable = false }
            else
                .{ .name = "b", .col = .{ .i64 = .{ .values = bits } }, .parquet_type = .INT64, .nullable = false },
        };
        try file.append(&cols, n, .UNCOMPRESSED, .{}, .{});
        _ = try file.finish(&cols);
        bytes.* = sink.buffer.items;
    }
    const inputs = [_]types.Input{
        .{ .name = "drift-0.parquet", .bytes = files[0] },
        .{ .name = "drift-1.parquet", .bytes = files[1] },
    };
    for ([_][]const u8{ "k, b", "d, b", "b" }) |keys| for ([_]usize{ 1, 16 }) |jobs| {
        try testing.expectError(error.SchemaMismatch, @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c",
            .group_by = keys,
            .parallelism = jobs,
            .direct_hash_fold = .force,
        }));
    };
}

test "direct_hash_fold: a key stored as INT32 in one file and INT64 in another keeps every value, in either order" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");
    const dec: expr_ast.Dec = .{ .precision = 9, .scale = 2 };
    // Cut to 32 bits, 2^32 + 7 would be the other file's 7.
    const wide = [_]i64{ 7, (1 << 32) + 7, std.math.minInt(i64), std.math.maxInt(i64), 1 << 31, -5 };
    const small = [_]i32{ 7, -5, std.math.minInt(i32), std.math.maxInt(i32), 0, 7 };
    const dec_wide = [_]i64{ 7, 999_999_999, -999_999_999, 0, 7, -5 };
    const dec_small = [_]i32{ 7, -5, 999_999_999, -999_999_999, 0, 7 };
    var files: [2][]const u8 = undefined;
    for (&files, 0..) |*bytes, f| {
        const sink = try a.create(streaming.MemorySink);
        sink.* = .{ .arena = a };
        var file = try consumer.AggregateFile.init(a, sink.sink());
        defer file.deinit();
        const t: schema.Type = if (f == 0) .INT32 else .INT64;
        const ints: @FieldType(expr_agg.OutputCol, "col") =
            if (f == 0) .{ .i32 = .{ .values = &small } } else .{ .i64 = .{ .values = &wide } };
        const decs: @FieldType(expr_agg.OutputCol, "col") =
            if (f == 0) .{ .i32 = .{ .values = &dec_small } } else .{ .i64 = .{ .values = &dec_wide } };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = ints, .parquet_type = t, .nullable = false },
            .{ .name = "m", .col = ints, .parquet_type = t, .nullable = false },
            .{ .name = "d", .col = decs, .parquet_type = t, .nullable = false, .dec = dec },
        };
        try file.append(&cols, small.len, .UNCOMPRESSED, .{}, .{});
        _ = try file.finish(&cols);
        bytes.* = sink.buffer.items;
    }
    for ([_][2]usize{ .{ 0, 1 }, .{ 1, 0 } }) |order| {
        const inputs = [_]types.Input{
            .{ .name = "first.parquet", .bytes = files[order[0]] },
            .{ .name = "second.parquet", .bytes = files[order[1]] },
        };
        for ([_][]const u8{ "k", "d", "k, m", "k, d" }) |keys| for ([_]usize{ 1, 16 }) |jobs| {
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = "count(*) AS c",
                .group_by = keys,
                .parallelism = jobs,
                .direct_hash_fold = .off,
            });
            const want = try scan_execute.runMultiAggregate(gpa, a, args);
            defer freeResult(want);
            args.direct_hash_fold = .force;
            const got = try scan_execute.runMultiAggregate(gpa, a, args);
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            try testing.expect(!want.timings.core.paths.has(.direct_hash_fold));
            try testing.expectEqualDeep(want.output.group_rows.?, got.output.group_rows.?);
        };
    }
}

test "direct_hash_fold: the route is the same with the cache sizes hidden, with two sets of them, and at any -j" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 640,000 rows of multi-scale cancellation in 4-row key bursts: the direct fold's partials and the incumbent's
    // running sums round differently here, so a cache-dependent route would change answer bits.
    const rows_per_rg = 64_000;
    const pattern = [_]f64{ 1e16, 0.1, -1e16, 1.0, 3.3e-3, -0.7, 2.5e15, -2.5e15 };
    const empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..10) |g| {
        const k = try a.alloc(i64, rows_per_rg);
        const d = try a.alloc(f64, rows_per_rg);
        for (k, d, 0..) |*key, *val, j| {
            const i = g * rows_per_rg + j;
            key.* = @intCast((i / 4) % 4500);
            val.* = pattern[i % pattern.len] * @as(f64, @floatFromInt(1 + i % 13));
        }
        var cols = empty;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .f64 = .{ .values = d } };
        try file.append(&cols, rows_per_rg, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&empty);

    const inputs = [_]types.Input{.{ .name = "cancel_dbl.parquet", .bytes = sink.buffer.items }};
    // The same query takes the same route with the cache sizes hidden and with two different sets, and at any -j: the
    // integer sums, and the DOUBLE sums, whose bits follow their route.
    var answers: [18]MultiAggResult = undefined;
    var n_answers: usize = 0;
    defer for (answers[0..n_answers]) |res| freeResult(res);
    defer hw.test_cpu = null;
    const hosts = [_]hw.Cpu{ .{}, .{ .l2 = .{ .bytes = 64 << 20, .max_sharing = 1 }, .l3 = .{ .bytes = 64 << 20 } }, .{ .l2 = .{ .bytes = 64 << 10, .max_sharing = 1 }, .l3 = .{ .bytes = 64 << 10 } } };
    const took = struct {
        fn direct(res: MultiAggResult) bool {
            return res.timings.core.paths.has(.direct_hash_fold);
        }
    }.direct;
    for ([_][]const u8{ "count(*) AS s", "sum(d) AS s" }) |agg| {
        const base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = agg,
            .group_by = "k",
            .parallelism = 4,
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
        });
        const first = n_answers;
        for (hosts) |host| for ([_]usize{ 1, 4, 16 }) |jobs| {
            hw.test_cpu = host;
            var args = base;
            args.parallelism = jobs;
            answers[n_answers] = try scan_execute.runMultiAggregate(gpa, a, args);
            n_answers += 1;
            try answers[n_answers - 1].output.applyResultOrder(gpa, args.result_order);
            try testing.expectEqual(took(answers[first]), took(answers[n_answers - 1]));
        };
        if (std.mem.startsWith(u8, agg, "sum")) for (answers[first + 1 .. n_answers]) |other| {
            for (answers[first].output.group_rows.?, other.output.group_rows.?) |x, y| {
                try testing.expectEqual(@as(u64, @bitCast(x[1].f)), @as(u64, @bitCast(y[1].f)));
            }
        };
    }
}

test "direct_hash_fold: a FLOAT sum and a DOUBLE sum take the same route and bytes at -j 1 and -j 16 where the fold stops fitting" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;

    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 65,536 keys in 4-row bursts over 16 row groups, with values that cancel across scales: the fold's partials and
    // the incumbent's running sums round differently, so a route that moved with `-j` would move the answer bits.
    const n_rgs = 16;
    const rg_rows = 16384;
    const pattern = [_]f32{ 1e30, 0.1, -1e30, 1.0, 3.3e-3, -0.7, 2.5e25, -2.5e25 };
    const keys = [_]expr_agg.OutputCol{.{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } }};
    var bytes: [2][]const u8 = undefined;
    for (&bytes, [_]bool{ true, false }) |*out, is_float| {
        const def = keys ++ [_]expr_agg.OutputCol{if (is_float)
            .{ .name = "v", .parquet_type = .FLOAT, .nullable = false, .col = .{ .f32 = .{ .values = &.{} } } }
        else
            .{ .name = "v", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } }};
        var sink: streaming.MemorySink = .{ .arena = a };
        var file = try consumer.AggregateFile.init(a, sink.sink());
        defer file.deinit();
        const k = try a.alloc(i64, rg_rows);
        const v32 = try a.alloc(f32, rg_rows);
        const v64 = try a.alloc(f64, rg_rows);
        for (0..n_rgs) |g| {
            for (0..rg_rows) |j| {
                const i = g * rg_rows + j;
                k[j] = @bitCast((i / 4) *% 1000003);
                v32[j] = pattern[i % pattern.len] * @as(f32, @floatFromInt(1 + i % 13));
                v64[j] = v32[j];
            }
            var cols = def;
            cols[0].col = .{ .i64 = .{ .values = k } };
            cols[1].col = if (is_float) .{ .f32 = .{ .values = v32 } } else .{ .f64 = .{ .values = v64 } };
            try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
        }
        _ = try file.finish(&def);
        out.* = sink.buffer.items;
    }

    // `min_bytes_per_worker = 1` lets `-j 16` run 16 workers over these small files.
    const order = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false }};
    for (bytes) |data| {
        const inputs = [_]types.Input{.{ .name = "float_sum.parquet", .bytes = data }};
        var took_fold = false;
        var left_fold = false;
        // From a limit where the query still runs on either route to well past the one where the fold begins to fit.
        var limit: usize = 12 << 20;
        while (limit <= 30 << 20) : (limit += 2 << 20) {
            var route: [2]bool = undefined;
            var peak: [2]u64 = undefined;
            var answer: [2][]u64 = undefined;
            for ([_]usize{ 1, 16 }, 0..) |jobs, ji| {
                var budget: core_memory.SharedBudget = .{ .limit = limit };
                const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                    .inputs = &inputs,
                    .aggregate = "sum(v) AS s",
                    .group_by = "k",
                    .parallelism = jobs,
                    .min_bytes_per_worker = 1,
                    .max_memory = budget.limit,
                    .ledger = &budget,
                    .result_order = .{ .keys = &order },
                });
                const explained = try scan_execute.explainAggregate(gpa, a, args);
                const priced = explained.direct_hash_fold orelse return error.TestUnexpectedResult;
                peak[ji] = priced.peak_bytes_estimate;
                try testing.expectEqual(jobs, priced.workers);
                var res = try scan_execute.runMultiAggregate(gpa, a, args);
                defer freeResult(res);
                route[ji] = res.timings.core.paths.has(.direct_hash_fold);
                try res.output.applyResultOrder(gpa, args.result_order);
                answer[ji] = try a.alloc(u64, res.output.group_rows.?.len);
                for (res.output.group_rows.?, answer[ji]) |row, *b| b.* = @bitCast(row[1].f);
            }
            // One worker and a fixed cache size price the fold, so the estimate, the route and the bits agree.
            try testing.expectEqual(peak[0], peak[1]);
            try testing.expectEqual(route[0], route[1]);
            try testing.expectEqualSlices(u64, answer[0], answer[1]);
            took_fold = took_fold or route[0];
            left_fold = left_fold or !route[0];
        }
        // The sweep crosses the limit where the fold stops fitting.
        try testing.expect(took_fold and left_fold);
    }

    // Control: a count is priced for the workers that will run, so at this limit one worker fits and sixteen do not.
    const inputs = [_]types.Input{.{ .name = "float_sum.parquet", .bytes = bytes[1] }};
    var admitted: [2]bool = undefined;
    var peaks: [2]u64 = undefined;
    for ([_]usize{ 1, 16 }, &admitted, &peaks) |jobs, *fits, *peak| {
        const explained = try @import("test_support.zig").explainAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS s",
            .group_by = "k",
            .parallelism = jobs,
            .min_bytes_per_worker = 1,
            .max_memory = 20 << 20,
        });
        const priced = explained.direct_hash_fold orelse return error.TestUnexpectedResult;
        fits.* = priced.admitted;
        peak.* = priced.peak_bytes_estimate;
    }
    try testing.expect(admitted[0] and !admitted[1]);
    try testing.expect(peaks[0] < peaks[1]);
}

fn wideDecimal(name: []const u8, precision: u8, scale: u8) expr_agg.OutputCol {
    return .{
        .name = name,
        .parquet_type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 16,
        .nullable = false,
        .dec = .{ .precision = precision, .scale = scale },
        .col = .{ .i128 = .{ .values = &.{} } },
    };
}

test "direct_hash_fold: INT64 and wide DECIMAL sums past i64 cancel exactly at any -j and row-group order" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // Row groups 0 and 1 add 2^62 (10^29 for the DECIMAL(30, 2)) per row and 2 and 3 subtract it: every row group's
    // partial for a key passes i64, while each key's total is small. The DECIMAL(38) column cannot be proven to fit.
    const rows = 1024;
    const empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        wideDecimal("d30", 30, 2),
        wideDecimal("d38", 38, 0),
    };
    var files: [2][]const u8 = undefined;
    for ([_][4]usize{ .{ 0, 1, 2, 3 }, .{ 2, 0, 3, 1 } }, &files) |order, *bytes| {
        var sink: streaming.MemorySink = .{ .arena = a };
        var file = try consumer.AggregateFile.init(a, sink.sink());
        defer file.deinit();
        for (order) |g| {
            const k = try a.alloc(i64, rows);
            const v = try a.alloc(i64, rows);
            const d30 = try a.alloc(i128, rows);
            const d38 = try a.alloc(i128, rows);
            const sign: i64 = if (g < 2) 1 else -1;
            for (0..rows) |i| {
                k[i] = @intCast(i % 8);
                v[i] = sign * (1 << 62) + @as(i64, @intCast(i % 5));
                d30[i] = @as(i128, sign) * std.math.pow(i128, 10, 29) + @as(i128, @intCast(i % 7));
                d38[i] = @intCast(i % 3);
            }
            var cols = empty;
            cols[0].col = .{ .i64 = .{ .values = k } };
            cols[1].col = .{ .i64 = .{ .values = v } };
            cols[2].col = .{ .i128 = .{ .values = d30 } };
            cols[3].col = .{ .i128 = .{ .values = d38 } };
            try file.append(&cols, rows, .SNAPPY, .{}, .{});
        }
        _ = try file.finish(&empty);
        bytes.* = sink.buffer.items;
    }

    for ([_][]const u8{ "sum(v) AS s, avg(v) AS m", "sum(d30) AS s, avg(d30) AS m", "sum(d38) AS s" }, 0..) |agg, qi| {
        var want: ?MultiAggResult = null;
        defer if (want) |w| freeResult(w);
        for (files) |bytes| for ([_]usize{ 1, 16 }) |jobs| {
            const inputs = [_]types.Input{.{ .name = "cancel.parquet", .bytes = bytes }};
            var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = agg,
                .group_by = "k",
                .parallelism = jobs,
                .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
            });
            if (want == null) {
                args.direct_hash_fold = .off;
                want = try scan_execute.runMultiAggregate(gpa, a, args);
                try want.?.output.applyResultOrder(gpa, args.result_order);
            }
            args.direct_hash_fold = .force;
            var got = try scan_execute.runMultiAggregate(gpa, a, args);
            defer freeResult(got);
            try got.output.applyResultOrder(gpa, args.result_order);
            try expectSameAnswer(want.?, got);
            // DECIMAL(38) over 4,096 rows could pass i128, so the fold declines it before scanning.
            try testing.expectEqual(qi != 2, got.timings.core.paths.has(.direct_hash_fold));
        };
    }
}

test "direct_hash_fold: a footer that understates INT64 values costs a rerun on i128 lanes, never a wrong sum" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const rows = 2048;
    const empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..4) |_| {
        const k = try a.alloc(i64, rows);
        const v = try a.alloc(i64, rows);
        for (k, v, 0..) |*key, *val, i| {
            key.* = @intCast(i % 4);
            val.* = 1 << 62;
        }
        var cols = empty;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = v } };
        try file.append(&cols, rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&empty);
    const honest = try metadata.open(a, sink.buffer.items);
    // Every row group's footer claims `v` lies in [0, 1], consistently enough to pass as corroborated.
    const lying = try metadata.open(a, sink.buffer.items);
    for (lying.row_groups.items) |*rg| {
        const st = &rg.columns.items[1].meta_data.?.statistics.?;
        const zero: [8]u8 = @splat(0);
        var one: [8]u8 = zero;
        one[0] = 1;
        st.min_value = try a.dupe(u8, &zero);
        st.max_value = try a.dupe(u8, &one);
        st.min = null;
        st.max = null;
    }

    const inputs = [_]types.Input{.{ .name = "lying.parquet", .bytes = sink.buffer.items }};
    var args = try @import("test_support.zig").makeArgs(a, .{
        .inputs = &inputs,
        .metas = &.{lying},
        .aggregate = "sum(v) AS s, count(*) AS c",
        .group_by = "k",
        .parallelism = 4,
        .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
    });
    // The lying footers pick an i64 lane; the honest ones already pick i128.
    const val_v: ValueMeta = .{ .source = .{ .col = 1 }, .expr_type = .i64, .physical_type = .INT64 };
    const work = try a.alloc(WorkItem, 4);
    for (work, 0..) |*w, i| w.* = .{ .file = 0, .rg = i, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} };
    try testing.expect(!laneIsWide(&.{lying}, work, val_v));
    try testing.expect(laneIsWide(&.{honest}, work, val_v));
    // A UINT64 past 2^63 under a lying footer would wrap negative in an i64 lane; it reruns instead.
    const big = [_]i64{-1};
    const reader: FastLaneReader = .{ .i64_plain = .{ .values = &big, .unsigned_64 = true } };
    try testing.expectError(error.LaneOverflow, reader.read(i64, 0));
    try testing.expectEqual(@as(i128, std.math.maxInt(u64)), try reader.read(i128, 0));

    args.direct_hash_fold = .off;
    var want = try scan_execute.runMultiAggregate(gpa, a, args);
    defer freeResult(want);
    try want.output.applyResultOrder(gpa, args.result_order);
    for ([_]usize{ 1, 4 }) |jobs| {
        args.direct_hash_fold = .force;
        args.parallelism = jobs;
        var got = try scan_execute.runMultiAggregate(gpa, a, args);
        defer freeResult(got);
        try testing.expectEqual(@as(usize, 2), scan_execute.test_attempts.load(.monotonic));
        try got.output.applyResultOrder(gpa, args.result_order);
        try expectSameAnswer(want, got);
        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
    }
}

test "direct_hash_fold: DOUBLE MIN/MAX keep the shared total order bit for bit at any -j" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // Per group: zeros of both signs in either order, NaN beside a number, infinities, plain values.
    const rows = 4096;
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const k = try a.alloc(i64, rows);
    const d = try a.alloc(f64, rows);
    for (k, d, 0..) |*key, *val, i| {
        key.* = @intCast(i % 5);
        const flip = (i / 5) % 2 == 0;
        val.* = switch (i % 5) {
            0 => if (flip) -0.0 else 0.0,
            1 => if (flip) 0.0 else -0.0,
            2 => if (flip) nan else 1.0,
            3 => if (flip) inf else -inf,
            else => @as(f64, @floatFromInt(i % 97)) / 4.0 - 12.0,
        };
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = k } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = d } }, .parquet_type = .DOUBLE, .nullable = false },
    };
    const sink = try a.create(streaming.MemorySink);
    sink.* = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, rows, .SNAPPY, .{}, .{});
    const inputs = [_]types.Input{.{ .name = "minmax.parquet", .bytes = sink.buffer.items }};
    for ([_]usize{ 1, 16 }) |jobs| {
        var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "min(d) AS mn, max(d) AS mx",
            .group_by = "k",
            .parallelism = jobs,
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
        });
        args.direct_hash_fold = .off;
        var want = try scan_execute.runMultiAggregate(gpa, a, args);
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, args.result_order);
        args.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(gpa, a, args);
        defer freeResult(got);
        try got.output.applyResultOrder(gpa, args.result_order);
        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
        for (want.output.group_rows.?, got.output.group_rows.?) |w, g| {
            try testing.expectEqual(w[0].i, g[0].i);
            for (w[1..3], g[1..3]) |wv, gv| try testing.expectEqual(@as(u64, @bitCast(wv.f)), @as(u64, @bitCast(gv.f)));
        }
    }
}

test "direct_hash_fold: string keys with any bytes and length frame as serialized keys, not fixed images" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // A fixed image reads a 0x00 at byte 9k of the key as a NULL column and reframes it into 48 bytes: here a 0x00
    // at key bytes 4 and 13 (image bytes 9 and 18), lengths off a multiple of 9, keys past 43 bytes, and non-UTF-8.
    const keys = [_][]const u8{
        "abc",
        "abcd\x00efgh",
        "\xff\xfe\x00\x00\x00\x00\xff",
        "0123\x00567890123\x00aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "long key without zeros, sixty bytes long..................!",
        "",
        "\x00",
    };
    const rows = 2048;
    const s = try a.alloc([]const u8, rows);
    const def = try a.alloc(u32, rows);
    const v = try a.alloc(i64, rows);
    for (s, def, v, 0..) |*key, *d, *val, i| {
        key.* = keys[i % keys.len];
        d.* = @intFromBool(i % 9 != 0);
        val.* = @intCast(i % 13);
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "s", .col = .{ .string = .{ .values = s, .def_levels = def, .max_def = 1 } }, .parquet_type = .BYTE_ARRAY, .nullable = true },
        .{ .name = "v", .col = .{ .i64 = .{ .values = v } }, .parquet_type = .INT64, .nullable = false },
    };
    const sink = try a.create(streaming.MemorySink);
    sink.* = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, rows, .SNAPPY, .{}, .{});
    const inputs = [_]types.Input{.{ .name = "keys.parquet", .bytes = sink.buffer.items }};
    for ([_]usize{ 1, 16 }) |jobs| {
        var args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(v) AS sv",
            .group_by = "s",
            .parallelism = jobs,
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
        });
        args.direct_hash_fold = .off;
        var want = try scan_execute.runMultiAggregate(gpa, a, args);
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, args.result_order);
        args.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(gpa, a, args);
        defer freeResult(got);
        try got.output.applyResultOrder(gpa, args.result_order);
        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
        try testing.expectEqual(keys.len + 1, got.output.group_rows.?.len);
        for (want.output.group_rows.?, got.output.group_rows.?) |w, g| {
            try testing.expectEqual(std.meta.activeTag(w[0]), std.meta.activeTag(g[0]));
            if (w[0] == .s) try testing.expectEqualSlices(u8, w[0].s, g[0].s);
            try testing.expectEqual(w[1].i, g[1].i);
            try testing.expectEqual(w[2].i, g[2].i);
        }
    }
}

test "direct_hash_fold: a key image's value and frame are those the general grouping gives the same row" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const spec: expr_ast.Dec = .{ .precision = 18, .scale = 4 };
    const def: []const u32 = &.{ 1, 1, 0, 1 };
    const ints: []const i64 = &.{ std.math.minInt(i64), -1, 0, std.math.maxInt(i64) };
    const small: []const i32 = &.{ -999_999_999, -1, 0, 999_999_999 };
    const view: []const f64 = &.{ 0, 0, 0, 0 };
    const Case = struct { ref: expr_ast.ColRef, col: eval.Batch.Column };
    const cases = [_]Case{
        .{
            .ref = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .INT64 },
            .col = .{ .i64 = .{ .values = ints, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .INT64, .unsigned_64 = true },
            .col = .{ .i64 = .{ .values = ints, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .INT32, .unsigned_32 = true },
            .col = .{ .i32 = .{ .values = small, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .BOOLEAN },
            .col = .{ .boolean = .{ .values = &.{ true, false, true, true }, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .f64, .physical_type = .DOUBLE },
            .col = .{ .f64 = .{ .values = &.{ -std.math.nan(f64), -0.0, 1, 1.5 }, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .dec, .physical_type = .INT64, .dec = spec },
            .col = .{ .f64 = .{ .values = view, .unscaled = .{ .i64 = ints }, .def_levels = def, .max_def = 1 } },
        },
        .{
            .ref = .{ .col_idx = 0, .expr_type = .dec, .physical_type = .INT32, .dec = spec },
            .col = .{ .i32 = .{ .values = small, .unscaled = .{ .i32 = small }, .def_levels = def, .max_def = 1 } },
        },
    };
    const lookup: []const ?usize = &.{0};
    const Entry = struct { key: [1]u64, first_and_null: u32 };
    const framed: Layout = .{
        .keys = .{ .each = &.{} },
        .calls = &.{},
        .calls_raw = &.{},
        .key_stride_fixed = 0,
        .rows = 4,
        .fast_lanes = 0,
        .keep_limit = null,
    };
    for (cases) |c| {
        const batch: eval.Batch = .{ .cols = &.{c.col}, .num_rows = 4 };
        const key: expr_ast.Expr = .{ .col_ref = c.ref };
        const km: KeyMeta = .{ .image = KeyImage.of(key).?, .nullable = true };
        const reader: OneKey = try .init(km, &batch, lookup);
        const general = try expr_eval.evalGroupKeyExpr(a, &batch, lookup, key);
        var layout = framed;
        layout.keys = .{ .each = &.{km} };
        var want: std.ArrayList(u8) = .empty;
        for (0..4) |r| {
            const key_bits = packKeys([1]u64, try reader.read(r), 0);
            const entry: Entry = .{ .key = key_bits[0], .first_and_null = key_bits[1] };
            try expr_agg.serializeRowKey(&want, a, &.{general}, r);
            const got = try a.alloc(u8, keyBytes(&layout, &entry));
            writeFastKeys(&layout, entry, got);
            try testing.expectEqualSlices(u8, want.items, got);
            const decoded = try key_decode.deserializeKeyColumn(a, want.items, 0, &.{keyTypeFromExpr(key)});
            const value = fastKeyValue(&layout, &entry, 0);
            // NaN is not equal to itself: the bits are.
            if (decoded == .f) {
                try testing.expectEqual(@as(u64, @bitCast(decoded.f)), @as(u64, @bitCast(value.f)));
            } else try testing.expectEqual(decoded, value);
        }
    }

    // A coded DECIMAL reads its dictionary's integers; bytes, or a column with no integers, take another route.
    const coded: eval.Batch.Column = .{ .f64 = .{
        .values = &.{},
        .codes = &.{ 1, 0, 1 },
        .dict = &.{ 0.5, -0.5 },
        .dict_unscaled = .{ .i64 = &.{ 5000, -5000 } },
    } };
    const c = try unscaledColumn(coded, 3);
    for ([_]i64{ -5000, 5000, -5000 }, 0..) |v, r|
        try testing.expectEqual(@as(u64, @bitCast(v)), (try readNumericKeyBits(c, r, false)).?);
    const wide: []const i128 = &.{1};
    const one: []const f64 = &.{1};
    try testing.expectError(
        error.DirectFoldFallback,
        unscaledColumn(.{ .f64 = .{ .values = one, .unscaled = .{ .i128 = wide } } }, 1),
    );
    try testing.expectError(error.DirectFoldFallback, unscaledColumn(.{ .f64 = .{ .values = one } }, 1));
    const bytes: expr_ast.ColRef = .{
        .col_idx = 0,
        .expr_type = .dec,
        .physical_type = .FIXED_LEN_BYTE_ARRAY,
        .dec = spec,
    };
    try testing.expectEqual(null, KeyImage.of(.{ .col_ref = bytes }));
}

test "direct_hash_fold: (number, string) in either order, mixed dict/plain RGs, NULLs, invalid UTF-8, and GroupSink" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 256-byte strings differing only at the very last byte, plus empty, NUL-containing, and invalid UTF-8.
    var long_a_buf: [256]u8 = @splat('x');
    long_a_buf[255] = 'a';
    var long_b_buf: [256]u8 = @splat('x');
    long_b_buf[255] = 'b';
    const long_a: []const u8 = &long_a_buf;
    const long_b: []const u8 = &long_b_buf;
    const strs = [_][]const u8{
        "",
        "x",
        "1",
        "\xff\xfe\x80",
        "abc\x00def",
        long_a,
        long_b,
    };
    const nums = [_]i64{ 1, 0, -1, 1, 42 };

    // RG 0: dictionary-coded (repeated keys); RG 1: PLAIN (>100k unique strings / high distinctness) plus overlapping
    // strings from RG 0 so the same string coded in RG 0 and plain in RG 1 must merge into one group.
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "f", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };
    for ([_]bool{ false, true }) |plain_rg| {
        const rg_rows: usize = 2048;
        const k = try a.alloc(i64, rg_rows);
        const k_def = try a.alloc(u32, rg_rows);
        const s = try a.alloc([]const u8, rg_rows);
        const s_def = try a.alloc(u32, rg_rows);
        const v = try a.alloc(i64, rg_rows);
        const v_def = try a.alloc(u32, rg_rows);
        const f = try a.alloc(f64, rg_rows);
        for (0..rg_rows) |i| {
            k[i] = nums[i % nums.len];
            k_def[i] = @intFromBool(i % 7 != 0);
            s_def[i] = @intFromBool(i % 11 != 0);
            s[i] = if (plain_rg and i >= 256)
                try std.fmt.allocPrint(a, "plain-{d:0>8}-tail-{d}", .{ i, i % 3 })
            else
                strs[i % strs.len];
            v[i] = @as(i64, @intCast(i % 29)) - 10;
            v_def[i] = @intFromBool(i % 5 != 0);
            f[i] = @as(f64, @floatFromInt(i % 17)) * 0.25;
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k, .def_levels = k_def, .max_def = 1 } };
        cols[1].col = .{ .string = .{ .values = s, .def_levels = s_def, .max_def = 1 } };
        cols[2].col = .{ .i64 = .{ .values = v, .def_levels = v_def, .max_def = 1 } };
        cols[3].col = .{ .f64 = .{ .values = f } };
        try file.append(&cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const meta = try metadata.open(a, sink.buffer.items);
    const inputs = [_]types.Input{.{ .name = "num_str.parquet", .bytes = sink.buffer.items }};

    // Verify exact parity and first-appearance order across (k, s), (s, k), and coded+plain s at -j 1 and -j 16.
    for ([_][]const u8{ "k, s", "s, k", "s" }) |group| {
        for ([_][]const u8{ "count(*) AS c, sum(v) AS sv, min(v) AS mn", "count(*) AS c, sum(f) AS sf, sum(v) AS sv" }) |agg| {
            var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = agg,
                .group_by = group,
                .parallelism = 1,
                .direct_hash_fold = .off,
            });
            const want = try scan_execute.runMultiAggregate(gpa, a, base);
            defer freeResult(want);
            for ([_]usize{ 1, 4, 16 }) |jobs| {
                base.parallelism = jobs;
                base.direct_hash_fold = .force;
                const got = try scan_execute.runMultiAggregate(gpa, a, base);
                defer freeResult(got);
                try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
                try expectSameAnswer(want, got);
            }
        }
    }

    // Coded string key + GroupSink: auto must route to direct_hash_fold when >=30% of rows are hashed.
    const pipe_count = struct {
        const S = struct {
            rows: usize = 0,
            fn takes(_: *anyopaque, _: []const BoundOutputColumn, _: []const GroupColType, _: usize) ?[]const usize {
                return &.{};
            }
            fn begin(_: *anyopaque, _: *core_memory.SharedBudget, _: usize) anyerror!void {}
            fn consume(ctx: *anyopaque, _: usize, g: TypedAnswer, _: []const u32) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.rows += g.rows;
            }
            fn finish(_: *anyopaque) anyerror!void {}
            fn reset(_: *anyopaque) void {}
        };
    };
    for ([_][]const u8{ "s", "k, s", "s, k" }) |group| {
        var counter: pipe_count.S = .{};
        const piped_res = try @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c",
            .group_by = group,
            .parallelism = 4,
            .direct_hash_fold = .auto,
            .group_sink = .{
                .ctx = &counter,
                .takes = pipe_count.S.takes,
                .begin = pipe_count.S.begin,
                .consume = pipe_count.S.consume,
                .finish = pipe_count.S.finish,
                .reset = pipe_count.S.reset,
            },
        });
        defer freeResult(piped_res);
        try testing.expect(piped_res.timings.core.paths.has(.direct_hash_fold));
        try testing.expect(piped_res.piped);
        try testing.expect(counter.rows > 0);
    }

    // Coded string key + HAVING: auto must route to direct_hash_fold when >=30% of rows are hashed,
    // and match the hash route in first-appearance order.
    const having_c_gt_2: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .gt, .literal = .{ .number = "2" } } };
    const having_c2_gt_2: expr_ast.Having = .{ .cmp = .{ .column = 2, .op = .gt, .literal = .{ .number = "2" } } };
    for ([_][]const u8{ "s", "k, s", "s, k" }) |group| {
        const is_two = std.mem.indexOfScalar(u8, group, ',') != null;
        const order: expr_ast.ResultOrder = .{ .having = if (is_two) &having_c2_gt_2 else &having_c_gt_2 };
        var want = try @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c",
            .group_by = group,
            .result_order = order,
            .parallelism = 1,
            .direct_hash_fold = .off,
        });
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, order);
        for ([_]usize{ 1, 4 }) |jobs| {
            var got = try @import("test_support.zig").runAgg(gpa, a, .{
                .inputs = &inputs,
                .aggregate = "count(*) AS c",
                .group_by = group,
                .result_order = order,
                .parallelism = jobs,
                .direct_hash_fold = .auto,
            });
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            try got.output.applyResultOrder(gpa, order);
            try expectSameAnswer(want, got);
        }
    }

    // Coded string key + ORDER BY ... LIMIT (DISTINCT key, and non-count aggregate): auto routes to direct_hash_fold
    // and matches the hash route including ties and NULLS FIRST.
    const ord_key_asc = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false }};
    const ord_key_nf = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false, .nulls_first = true }};
    const ord_min_asc = [_]expr_ast.OrderKey{.{ .column = 1, .descending = false }};
    for ([_]struct { agg: []const u8, order: expr_ast.ResultOrder }{
        .{ .agg = "", .order = .{ .keys = &ord_key_asc, .limit = 10 } },
        .{ .agg = "", .order = .{ .keys = &ord_key_nf, .limit = 10, .offset = 2 } },
        .{ .agg = "min(k) AS lo", .order = .{ .keys = &ord_min_asc, .limit = 10 } },
    }) |tc| {
        const cut = result_program.ResultProgram.cutOrder(tc.order);
        var want = try @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = tc.agg,
            .group_by = "s",
            .result_order = cut,
            .parallelism = 1,
            .direct_hash_fold = .off,
        });
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, tc.order);
        for ([_]usize{ 1, 4 }) |jobs| {
            var got = try @import("test_support.zig").runAgg(gpa, a, .{
                .inputs = &inputs,
                .aggregate = tc.agg,
                .group_by = "s",
                .result_order = cut,
                .parallelism = jobs,
                .direct_hash_fold = .auto,
            });
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            try got.output.applyResultOrder(gpa, tc.order);
            try expectSameAnswer(want, got);
        }
    }

    // Low max_memory sweeps at -j1 and -j16: fold never refuses a query that .off answers.
    for ([_]usize{ 1, 16 }) |jobs| {
        for ([_]usize{ 16 << 20, 4 << 20, 2 << 20, 1 << 20 }) |mem| {
            var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = "count(*) AS c, sum(v) AS sv",
                .group_by = "s, k",
                .parallelism = jobs,
                .max_memory = mem,
                .direct_hash_fold = .off,
            });
            const want_res = scan_execute.runMultiAggregate(gpa, a, base);
            base.direct_hash_fold = .auto;
            const auto_res = scan_execute.runMultiAggregate(gpa, a, base);
            if (want_res) |w| {
                defer freeResult(w);
                const g = try auto_res;
                defer freeResult(g);
                try expectSameAnswer(w, g);
            } else |e| {
                if (auto_res) |g| {
                    freeResult(g);
                } else |ge| {
                    try testing.expectEqual(e, ge);
                }
            }
        }
    }
    // F64SpecOf is always ordered (`ordered = true`), so `tryCodedFeed` is comptime-skipped,
    // while its `Values` and entry specs don't need `countEntry`/`setKey`/`rowNoKey`.
    _ = meta;
}

test "direct_hash_fold: coded-batch pre-fold matches uncoded parity across 1/2 keys, NULLs, -0.0/+0.0, FILTER, and tight memory" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 1. Write a dictionary-coded + plain mixed Parquet file exercising 1-key int, 1-key str, 2-key (int, int),
    // 2-key (int, str), 2-key (str, int), float -0.0/+0.0, NULLs, and FILTER.
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k1", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "k2", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "kn", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    const dict_strs = [_][]const u8{ "", "alpha", "spilled-dict-key-past-24-bytes-a", "\xff\xfe\x80", "spilled-dict-key-past-24-bytes-b" };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for ([_]bool{ false, true }) |plain_rg| {
        const rg_rows: usize = 8192;
        const k1 = try a.alloc(i32, rg_rows);
        const k2 = try a.alloc(i32, rg_rows);
        const kn = try a.alloc(i64, rg_rows);
        const kn_def = try a.alloc(u32, rg_rows);
        const s = try a.alloc([]const u8, rg_rows);
        const s_def = try a.alloc(u32, rg_rows);
        const v = try a.alloc(i64, rg_rows);
        const v_def = try a.alloc(u32, rg_rows);
        for (0..rg_rows) |i| {
            k1[i] = @intCast(i % 13);
            k2[i] = @intCast((i * 7) % 11);
            kn[i] = @intCast(i % 19);
            kn_def[i] = @intFromBool(i % 23 != 0);
            s_def[i] = @intFromBool(i % 29 != 0);
            s[i] = if (plain_rg and i >= 2048)
                try std.fmt.allocPrint(a, "plain-fallback-{d:0>8}-{d}", .{ i, i % 5 })
            else
                dict_strs[i % dict_strs.len];
            v[i] = @as(i64, @intCast(i % 101)) - 50;
            v_def[i] = @intFromBool(i % 17 != 0);
        }
        var cols = cols_def;
        cols[0].col = .{ .i32 = .{ .values = k1 } };
        cols[1].col = .{ .i32 = .{ .values = k2 } };
        cols[2].col = .{ .i64 = .{ .values = kn, .def_levels = kn_def, .max_def = 1 } };
        cols[3].col = .{ .string = .{ .values = s, .def_levels = s_def, .max_def = 1 } };
        cols[4].col = .{ .i64 = .{ .values = v, .def_levels = v_def, .max_def = 1 } };
        try file.append(&cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const inputs = [_]types.Input{.{ .name = "prefold.parquet", .bytes = sink.buffer.items }};

    const queries = [_]struct { agg: []const u8, group: []const u8, where: ?[]const u8 = null }{
        .{ .agg = "count(*) AS c", .group = "k1" },
        .{ .agg = "count(*) AS c, sum(v) AS sv, min(v) AS mn, count(*) FILTER (WHERE v > 0) AS cf", .group = "k1", .where = "k2 <> 3" },
        .{ .agg = "count(*) AS c", .group = "kn" },
        .{ .agg = "count(*) AS c, sum(v) AS sv", .group = "k1, k2" },
        .{ .agg = "count(*) AS c, max(v) AS mx", .group = "kn, s" },
        .{ .agg = "count(*) AS c, sum(v) AS sv", .group = "s, kn" },
        .{ .agg = "count(*) AS c", .group = "s" },
        .{ .agg = "count(*) AS c, sum(v) AS sv, count(v) AS cv", .group = "s", .where = "k1 >= 2" },
    };
    for (queries) |q| {
        var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = q.agg,
            .group_by = q.group,
            .filter = q.where,
            .parallelism = 1,
            .direct_hash_fold = .off,
        });
        const want = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(want);
        for ([_]usize{ 1, 4, 16 }) |jobs| {
            base.parallelism = jobs;
            base.direct_hash_fold = .force;
            const got = try scan_execute.runMultiAggregate(gpa, a, base);
            defer freeResult(got);
            try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
            try expectSameAnswer(want, got);
        }
    }

    // 2. Direct Sink unit test: duplicate dictionary entries (-0.0 / +0.0 and identical strings) + mid-stream
    // dict->plain batch transition in the same worker.
    {
        const dup_strs = [_][]const u8{ "dup", "dup", "other-long-string-exceeding-24b" };
        const codes_s = [_]u32{ 0, 1, 2, 0, 1, 2, 0, 1, 2, 0 };
        const plain_s = [_][]const u8{ "dup", "other-long-string-exceeding-24b", "fresh-plain-string-past-24b" };
        const f64_dict = [_]f64{ -0.0, 0.0, 1.5 };
        const codes_f = [_]u32{ 0, 1, 2, 0, 1, 2, 0, 1, 2, 0 };
        const vs = [_]i64{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };

        // String key: coded batch + plain batch into NumSpec(StrKey, 2).
        const str_col: expr_ast.ColRef = .{ .col_idx = 0, .expr_type = .str, .physical_type = .BYTE_ARRAY };
        const lay_str: Layout = .{
            .keys = .{ .str = str_col },
            .calls = &.{.{ .op = .count_star, .slot = .group_count }},
            .calls_raw = &.{},
            .key_stride_fixed = 0,
            .rows = 13,
            .fast_lanes = 0,
            .general = true,
            .keep_limit = null,
        };
        var ws_str: WorkerState(Spec(.str)) = undefined;
        try ws_str.init(a, 64, slab_bytes, null);
        defer ws_str.deinit();
        ws_str.current_item = 0;
        var sink_str: Sink(Spec(.str)) = .{ .worker = &ws_str, .layout = &lay_str, .item_bases = &.{0} };
        const lookup1 = [_]?usize{0};
        const batch_coded: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = &codes_s, .dict = &dup_strs } }}, .num_rows = codes_s.len };
        try Sink(Spec(.str)).batchErased(&sink_str, .{ .batch = &batch_coded, .input_base = 0 }, &lookup1);
        const batch_plain: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &plain_s } }}, .num_rows = plain_s.len };
        try Sink(Spec(.str)).batchErased(&sink_str, .{ .batch = &batch_plain, .input_base = codes_s.len }, &lookup1);
        try ws_str.flush();
        var merged_str = std.StringHashMap(struct { c: u32, first: u32 }).init(a);
        for (ws_str.parts) |part| {
            var cur = part.head;
            while (cur) |node| : (cur = node.next) for (node.items[0..node.len]) |*e| {
                const key = e.key.slice();
                const gop = try merged_str.getOrPut(key);
                if (!gop.found_existing) gop.value_ptr.* = .{ .c = e.count, .first = firstOf(e.*) } else {
                    gop.value_ptr.c += e.count;
                    gop.value_ptr.first = @min(gop.value_ptr.first, firstOf(e.*));
                }
            };
        }
        try testing.expectEqual(@as(u32, 8), merged_str.get("dup").?.c);
        try testing.expectEqual(@as(u32, 0), merged_str.get("dup").?.first);
        try testing.expectEqual(@as(u32, 4), merged_str.get("other-long-string-exceeding-24b").?.c);
        try testing.expectEqual(@as(u32, 2), merged_str.get("other-long-string-exceeding-24b").?.first);
        try testing.expectEqual(@as(u32, 1), merged_str.get("fresh-plain-string-past-24b").?.c);
        try testing.expectEqual(@as(u32, 12), merged_str.get("fresh-plain-string-past-24b").?.first);

        // Float -0.0 / +0.0 duplicate dictionary entries with a SUM lane.
        const f64_col: expr_ast.ColRef = .{ .col_idx = 0, .expr_type = .f64, .physical_type = .DOUBLE };
        var lane_vals: [max_fast_lanes]?ValueMeta = @splat(null);
        lane_vals[0] = .{ .source = .{ .col = 1 }, .physical_type = .INT64, .expr_type = .i64, .nullable = false };
        const lay_f64k: Layout = .{
            .keys = .{ .each = &.{.{ .image = .{ .leaf = f64_col }, .nullable = false }} },
            .calls = &.{.{ .op = .sum_i, .slot = .{ .general_lane = 0 } }},
            .calls_raw = &.{},
            .key_stride_fixed = 0,
            .rows = 10,
            .fast_lanes = 1,
            .lane_values = lane_vals,
            .general = true,
            .keep_limit = null,
        };
        var ws_f64: WorkerState(Spec(.general)) = undefined;
        try ws_f64.init(a, 64, slab_bytes, null);
        defer ws_f64.deinit();
        ws_f64.current_item = 0;
        var sink_f64: Sink(Spec(.general)) = .{ .worker = &ws_f64, .layout = &lay_f64k, .item_bases = &.{0} };
        const lookup2 = [_]?usize{ 0, 1 };
        const batch_f: eval.Batch = .{
            .cols = &.{
                .{ .f64 = .{ .values = &.{}, .codes = &codes_f, .dict = &f64_dict } },
                .{ .i64 = .{ .values = &vs } },
            },
            .num_rows = codes_f.len,
        };
        try Sink(Spec(.general)).batchErased(&sink_f64, .{ .batch = &batch_f, .input_base = 0 }, &lookup2);
        try ws_f64.flush();
        var merged_zero_sum: i64 = 0;
        var merged_zero_cnt: u32 = 0;
        for (ws_f64.parts) |part| {
            var cur = part.head;
            while (cur) |node| : (cur = node.next) for (node.items[0..node.len]) |*e| {
                if (e.key[0] == @as(u64, @bitCast(@as(f64, 0.0)))) {
                    merged_zero_cnt += e.count;
                    merged_zero_sum += e.lanes[0];
                }
            };
        }
        try testing.expectEqual(@as(u32, 7), merged_zero_cnt);
        try testing.expectEqual(@as(i64, 37), merged_zero_sum);
    }

    // 3. Invalid UTF-8 bytes + >24B tail-diff invalid UTF-8 + mid-item coded->plain merge on StrKey and NumStrKey.
    {
        const bad1 = "\xff\xfe\x80";
        const bad_tail_a = "\xff\xfd" ++ "aaaaaaaaaaaaaaaaaaaaaaaaa\x80";
        const bad_tail_b = "\xff\xfd" ++ "aaaaaaaaaaaaaaaaaaaaaaaaa\x81";
        const bad_dict = [_][]const u8{ bad1, bad_tail_a, bad_tail_b, "1" };
        const bad_codes = [_]u32{ 0, 1, 2, 0, 3, 1 };
        const bad_plain = [_][]const u8{ bad1, bad_tail_a, bad_tail_b, "1" };
        const num_dict = [_]i64{ 1, 2 };
        const num_codes = [_]u32{ 0, 0, 1, 1, 0, 0 };
        const num_def = [_]u32{ 1, 1, 1, 0, 1, 1 }; // row 3 has NULL num -> (NULL, bad1) vs row 0 (1, bad1)
        const str_def_p = [_]u32{ 1, 1, 1, 1 };
        const num_plain = [_]i64{ 1, 2, 2, 1 };
        const num_def_p = [_]u32{ 0, 1, 1, 1 }; // row 0 plain has (NULL, bad1) merging with coded row 3

        const i_col: expr_ast.ColRef = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .INT64 };
        const s_col: expr_ast.ColRef = .{ .col_idx = 1, .expr_type = .str, .physical_type = .BYTE_ARRAY };

        // StrKey invalid UTF-8 coded->plain within item 0.
        const lay_s: Layout = .{
            .keys = .{ .str = s_col },
            .calls = &.{.{ .op = .count_star, .slot = .group_count }},
            .calls_raw = &.{},
            .key_stride_fixed = 0,
            .rows = 10,
            .fast_lanes = 0,
            .general = true,
            .keep_limit = null,
        };
        var ws_s: WorkerState(Spec(.str)) = undefined;
        try ws_s.init(a, 64, slab_bytes, null);
        defer ws_s.deinit();
        ws_s.current_item = 0;
        var sink_s: Sink(Spec(.str)) = .{ .worker = &ws_s, .layout = &lay_s, .item_bases = &.{0} };
        const lu_s = [_]?usize{ null, 0 };
        const b_s_c: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = &bad_codes, .dict = &bad_dict } }}, .num_rows = bad_codes.len };
        try Sink(Spec(.str)).batchErased(&sink_s, .{ .batch = &b_s_c, .input_base = 0 }, &lu_s);
        const b_s_p: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &bad_plain } }}, .num_rows = bad_plain.len };
        try Sink(Spec(.str)).batchErased(&sink_s, .{ .batch = &b_s_p, .input_base = bad_codes.len }, &lu_s);
        try ws_s.flush();
        var map_s = std.StringHashMap(struct { c: u32, first: u32 }).init(a);
        for (ws_s.parts) |part| {
            var cur = part.head;
            while (cur) |node| : (cur = node.next) for (node.items[0..node.len]) |*e| {
                const gop = try map_s.getOrPut(e.key.slice());
                if (!gop.found_existing) gop.value_ptr.* = .{ .c = e.count, .first = firstOf(e.*) } else {
                    gop.value_ptr.c += e.count;
                    gop.value_ptr.first = @min(gop.value_ptr.first, firstOf(e.*));
                }
            };
        }
        try testing.expectEqual(@as(u32, 3), map_s.get(bad1).?.c);
        try testing.expectEqual(@as(u32, 0), map_s.get(bad1).?.first);
        try testing.expectEqual(@as(u32, 3), map_s.get(bad_tail_a).?.c);
        try testing.expectEqual(@as(u32, 1), map_s.get(bad_tail_a).?.first);
        try testing.expectEqual(@as(u32, 2), map_s.get(bad_tail_b).?.c);
        try testing.expectEqual(@as(u32, 2), map_s.get(bad_tail_b).?.first);

        // NumStrKey (num, str) coded->plain within item 0 with invalid UTF-8 and (1, k) vs (NULL, k).
        const lay_ns: Layout = .{
            .keys = .{ .num_str = .{ .num = .{ .image = .{ .leaf = i_col }, .nullable = true }, .str = s_col, .num_first = true } },
            .calls = &.{.{ .op = .count_star, .slot = .group_count }},
            .calls_raw = &.{},
            .key_stride_fixed = 0,
            .rows = 10,
            .fast_lanes = 0,
            .general = true,
            .keep_limit = null,
        };
        var ws_ns: WorkerState(Spec(.num_str)) = undefined;
        try ws_ns.init(a, 64, slab_bytes, null);
        defer ws_ns.deinit();
        ws_ns.current_item = 0;
        var sink_ns: Sink(Spec(.num_str)) = .{ .worker = &ws_ns, .layout = &lay_ns, .item_bases = &.{0} };
        const lu_ns = [_]?usize{ 0, 1 };
        const b_ns_c: eval.Batch = .{
            .cols = &.{
                .{ .i64 = .{ .values = &.{}, .codes = &num_codes, .dict = &num_dict, .def_levels = &num_def, .max_def = 1 } },
                .{ .string = .{ .values = &.{}, .codes = &bad_codes, .dict = &bad_dict } },
            },
            .num_rows = bad_codes.len,
        };
        try Sink(Spec(.num_str)).batchErased(&sink_ns, .{ .batch = &b_ns_c, .input_base = 0 }, &lu_ns);
        const b_ns_p: eval.Batch = .{
            .cols = &.{
                .{ .i64 = .{ .values = &num_plain, .def_levels = &num_def_p, .max_def = 1 } },
                .{ .string = .{ .values = &bad_plain, .def_levels = &str_def_p, .max_def = 1 } },
            },
            .num_rows = bad_plain.len,
        };
        try Sink(Spec(.num_str)).batchErased(&sink_ns, .{ .batch = &b_ns_p, .input_base = bad_codes.len }, &lu_ns);
        try ws_ns.flush();
        var n_groups_ns: usize = 0;
        var null_bad1_cnt: u32 = 0;
        var one_bad1_cnt: u32 = 0;
        var two_tail_a_cnt: u32 = 0;
        var two_tail_b_cnt: u32 = 0;
        for (ws_ns.parts) |part| {
            var cur = part.head;
            while (cur) |node| : (cur = node.next) for (node.items[0..node.len]) |*e| {
                n_groups_ns += 1;
                const nulls = e.first_and_null & ~ordMask(2);
                if (nulls != 0 and std.mem.eql(u8, e.key.str.slice(), bad1)) null_bad1_cnt += e.count;
                if (nulls == 0 and e.key.num == 1 and std.mem.eql(u8, e.key.str.slice(), bad1)) one_bad1_cnt += e.count;
                if (nulls == 0 and e.key.num == 2 and std.mem.eql(u8, e.key.str.slice(), bad_tail_a)) two_tail_a_cnt += e.count;
                if (nulls == 0 and e.key.num == 2 and std.mem.eql(u8, e.key.str.slice(), bad_tail_b)) two_tail_b_cnt += e.count;
            };
        }
        try testing.expectEqual(@as(u32, 2), null_bad1_cnt);
        try testing.expectEqual(@as(u32, 1), one_bad1_cnt);
        try testing.expectEqual(@as(u32, 1), two_tail_a_cnt);
        try testing.expectEqual(@as(u32, 2), two_tail_b_cnt);
        try testing.expectEqual(@as(usize, 6), n_groups_ns);
    }
}

test "direct_hash_fold: PhaseEnvelope estimate bounds actual ledger peak within 1.02x across kinds, LIMIT/no-LIMIT, and -j1/4/16" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 8 row groups × 4096 rows = 32,768 rows with ~8192 unique keys (plus 2-key and long string keys)
    // so partials flush cleanly, Phase 2 merges and outputs both LIMIT 20 and full no-LIMIT answers.
    const n_rgs = 8;
    const rg_rows = 4096;
    const total_rows = n_rgs * rg_rows;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "kn", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "k2", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v1", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v2", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v3", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "v4", .parquet_type = .INT32, .nullable = true, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "bw", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "bw2", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "d1", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "d2", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "d3", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "d4", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "d5", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
        .{
            .name = "kd",
            .parquet_type = .INT64,
            .nullable = false,
            .dec = .{ .precision = 18, .scale = 2 },
            .col = .{ .i64 = .{ .values = &.{} } },
        },
    };

    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..n_rgs) |ri| {
        const k = try a.alloc(i64, rg_rows);
        const kn = try a.alloc(i64, rg_rows);
        const kn_def = try a.alloc(u32, rg_rows);
        const k2 = try a.alloc(i64, rg_rows);
        const k2_def = try a.alloc(u32, rg_rows);
        const s = try a.alloc([]const u8, rg_rows);
        const s_def = try a.alloc(u32, rg_rows);
        const v1 = try a.alloc(i64, rg_rows);
        const v2 = try a.alloc(i64, rg_rows);
        const v2_def = try a.alloc(u32, rg_rows);
        const v3 = try a.alloc(i32, rg_rows);
        const v4 = try a.alloc(i32, rg_rows);
        const v4_def = try a.alloc(u32, rg_rows);
        const bw = try a.alloc(i64, rg_rows);
        const bw2 = try a.alloc(i64, rg_rows);
        const d1 = try a.alloc(f64, rg_rows);
        const d2 = try a.alloc(f64, rg_rows);
        const d2_def = try a.alloc(u32, rg_rows);
        const d3 = try a.alloc(f64, rg_rows);
        const d4 = try a.alloc(f64, rg_rows);
        const d4_def = try a.alloc(u32, rg_rows);
        const d5 = try a.alloc(f64, rg_rows);
        for (0..rg_rows) |j| {
            const idx = ri * rg_rows + j;
            const grp = (idx *% 2654435761) % 8192;
            k[j] = @intCast(grp);
            kn[j] = @intCast(grp);
            kn_def[j] = @intFromBool(idx % 97 != 0);
            k2[j] = @intCast(grp % 31);
            k2_def[j] = @intFromBool(idx % 89 != 0);
            s[j] = try std.fmt.allocPrint(a, "spilled-fold-key-{d:0>12}-tail", .{grp});
            s_def[j] = @intFromBool(idx % 101 != 0);
            v1[j] = @as(i64, @intCast(idx % 200)) - 50;
            v2[j] = @as(i64, @intCast(idx % 300)) - 100;
            v2_def[j] = @intFromBool(idx % 11 != 0);
            v3[j] = @as(i32, @intCast(idx % 150)) - 25;
            v4[j] = @as(i32, @intCast(idx % 175)) - 75;
            v4_def[j] = @intFromBool(idx % 13 != 0);
            bw[j] = (@as(i64, 1) << 62) / @as(i64, rg_rows) + @as(i64, @intCast(idx % 7));
            bw2[j] = (@as(i64, 1) << 62) / @as(i64, rg_rows) + @as(i64, @intCast(idx % 5));
            d1[j] = @as(f64, @floatFromInt(idx % 97)) * 0.25;
            d2[j] = @as(f64, @floatFromInt(idx % 83)) * 0.5;
            d2_def[j] = @intFromBool(idx % 7 != 0);
            d3[j] = @as(f64, @floatFromInt(idx % 71)) * 0.125;
            d4[j] = @as(f64, @floatFromInt(idx % 59)) * 0.75;
            d4_def[j] = @intFromBool(idx % 17 != 0);
            d5[j] = @as(f64, @floatFromInt(idx % 43)) * 0.25;
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = kn, .def_levels = kn_def, .max_def = 1 } };
        cols[2].col = .{ .i64 = .{ .values = k2, .def_levels = k2_def, .max_def = 1 } };
        cols[3].col = .{ .string = .{ .values = s, .def_levels = s_def, .max_def = 1 } };
        cols[4].col = .{ .i64 = .{ .values = v1 } };
        cols[5].col = .{ .i64 = .{ .values = v2, .def_levels = v2_def, .max_def = 1 } };
        cols[6].col = .{ .i32 = .{ .values = v3 } };
        cols[7].col = .{ .i32 = .{ .values = v4, .def_levels = v4_def, .max_def = 1 } };
        cols[8].col = .{ .i64 = .{ .values = bw } };
        cols[9].col = .{ .i64 = .{ .values = bw2 } };
        cols[10].col = .{ .f64 = .{ .values = d1 } };
        cols[11].col = .{ .f64 = .{ .values = d2, .def_levels = d2_def, .max_def = 1 } };
        cols[12].col = .{ .f64 = .{ .values = d3 } };
        cols[13].col = .{ .f64 = .{ .values = d4, .def_levels = d4_def, .max_def = 1 } };
        cols[14].col = .{ .f64 = .{ .values = d5 } };
        cols[15].col = .{ .i64 = .{ .values = k } };
        try file.append(&cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const meta = try metadata.open(a, sink.buffer.items);
    const inputs = [_]types.Input{.{ .name = "envelope.parquet", .bytes = sink.buffer.items }};

    const Case = struct { name: []const u8, agg: []const u8, group: []const u8, expect_kind: SpecKind };
    const cases = [_]Case{
        .{ .name = "int", .agg = "sum(v1) AS s", .group = "k", .expect_kind = .int },
        .{ .name = "wide1", .agg = "sum(bw) AS s", .group = "k", .expect_kind = .wide1 },
        .{ .name = "wide2", .agg = "sum(bw) AS s1, sum(bw2) AS s2", .group = "k", .expect_kind = .wide2 },
        .{ .name = "general", .agg = "sum(v2) AS s, min(v1) AS mn", .group = "kn", .expect_kind = .general },
        .{ .name = "general2", .agg = "sum(v2) AS s", .group = "kn, k2", .expect_kind = .general2 },
        .{ .name = "int, DECIMAL key", .agg = "sum(v1) AS s", .group = "kd", .expect_kind = .int },
        .{ .name = "general2, DECIMAL key", .agg = "sum(v2) AS s", .group = "kd, k2", .expect_kind = .general2 },
        .{ .name = "general8", .agg = "sum(v1) AS s1, sum(v2) AS s2, sum(v3) AS s3, sum(v4) AS s4, min(v1) AS mn", .group = "kn", .expect_kind = .general8 },
        .{ .name = "str", .agg = "sum(v1) AS s", .group = "s", .expect_kind = .str },
        .{ .name = "str8", .agg = "sum(v1) AS s1, sum(v2) AS s2, sum(v3) AS s3, sum(v4) AS s4, min(v1) AS mn", .group = "s", .expect_kind = .str8 },
        .{ .name = "num_str", .agg = "sum(v1) AS s", .group = "kn, s", .expect_kind = .num_str },
        .{ .name = "str_num", .agg = "sum(v1) AS s", .group = "s, kd", .expect_kind = .num_str },
        .{ .name = "num_str8", .agg = "sum(v1) AS s1, sum(v2) AS s2, sum(v3) AS s3, sum(v4) AS s4, min(v1) AS mn", .group = "kn, s", .expect_kind = .num_str8 },
        .{ .name = "f64", .agg = "sum(d1) AS s", .group = "k", .expect_kind = .f64 },
        .{ .name = "f64v4", .agg = "sum(d1) AS s1, sum(d2) AS s2, sum(d3) AS s3, sum(d4) AS s4", .group = "k", .expect_kind = .f64v4 },
        .{ .name = "f64v8", .agg = "sum(d1) AS s1, sum(d2) AS s2, sum(d3) AS s3, sum(d4) AS s4, sum(d5) AS s5", .group = "k", .expect_kind = .f64v8 },
        .{ .name = "mix2", .agg = "sum(d1) AS s1, sum(v2) AS s2", .group = "k", .expect_kind = .mix2 },
        .{ .name = "mix4", .agg = "sum(d1) AS s1, sum(d2) AS s2, sum(d3) AS s3, sum(v2) AS s4", .group = "k", .expect_kind = .mix4 },
        .{ .name = "mix8", .agg = "sum(d1) AS s1, sum(d2) AS s2, sum(d3) AS s3, sum(d4) AS s4, sum(d5) AS s5, sum(v2) AS s6", .group = "k", .expect_kind = .mix8 },
        .{ .name = "str_f64", .agg = "sum(d1) AS s1", .group = "s", .expect_kind = .str_f64 },
        .{ .name = "str_mix2", .agg = "sum(d1) AS s1, sum(v2) AS s2", .group = "s", .expect_kind = .str_mix2 },
        .{ .name = "num_str_f64", .agg = "sum(d1) AS s1", .group = "kn, s", .expect_kind = .num_str_f64 },
        .{ .name = "num_str_mix2", .agg = "sum(d1) AS s1, sum(v2) AS s2", .group = "s, k2", .expect_kind = .num_str_mix2 },
    };

    const expr_parser = @import("../expr/parser.zig");
    const Mode = enum { limit20, no_limit_rows, no_limit_typed };
    var failures: usize = 0;
    for (cases) |tc| {
        const calls = try expr_parser.parseAggList(a, tc.agg, &meta, null);
        const key_items = try expr_parser.parseGroupByOf(a, tc.group, &meta, null, &.{});
        const keys = try a.alloc(expr_ast.Expr, key_items.len);
        for (key_items, keys) |item, *dst| dst.* = item.expr;
        const agg_sources = try a.alloc(?schema.SchemaElement, calls.len);
        for (calls, agg_sources) |c, *src| {
            src.* = if (c.arg) |arg| if (arg == .col_ref) leafSchemaElem(&meta, arg.col_ref.col_idx) else null else null;
        }
        const outputs = try a.alloc(BoundOutputColumn, keys.len + calls.len);
        for (0..keys.len) |ki| outputs[ki] = .{ .source = .{ .key = ki }, .name = key_items[ki].alias orelse "k" };
        for (calls, 0..) |c, ci| outputs[keys.len + ci] = .{ .source = .{ .agg = ci }, .name = c.alias };

        for ([_]Mode{ .limit20, .no_limit_rows, .no_limit_typed }) |mode| {
            const limit: ?u64 = if (mode == .limit20) 20 else null;
            const order_keys: []const expr_ast.OrderKey = if (mode == .no_limit_typed)
                &.{}
            else
                &.{.{ .column = 0, .descending = false }};
            const plan: agg_plan.Plan = try .init(a, .{
                .filter = null,
                .calls = calls,
                .group_keys = keys,
            }, &.{meta}, .fromFlags(false, false));
            const work = try a.alloc(WorkItem, n_rgs);
            for (work, 0..) |*w, ri| w.* = .{
                .file = 0,
                .rg = ri,
                .agg_start = 0,
                .agg_len = calls.len,
                .columns = plan.columns,
                .accumulators = &.{},
            };

            const bound: types.BoundAggregate = .{ .calls = calls, .keys = keys, .outputs = outputs, .filter = null };
            for ([_]usize{ 1, 4, 16 }) |jobs| {
                var budget: core_memory.SharedBudget = .{ .limit = 2 << 30 };
                const args: MultiAggArgs = .{
                    .inputs = &inputs,
                    .metas = &.{meta},
                    .bound_aggregate = &bound,
                    .parallelism = jobs,
                    .typed_answer = mode == .no_limit_typed,
                    .direct_hash_fold = .force,
                    .max_memory = budget.limit,
                    .ledger = &budget,
                    .result_order = .{ .keys = order_keys, .limit = limit },
                };
                const layout = (try admit(a, args, &.{meta}, &plan, work, calls, keys, outputs)).?;
                try testing.expectEqual(tc.expect_kind, specKind(&layout));

                const eff_workers = @max(1, @min(jobs, @max(@as(usize, 1), work.len)));
                const str_key = layout.keys == .str or layout.keys == .num_str;
                const decode = decodeBytes(&.{meta}, work);
                const est = estimateLivePeakBytes(
                    &layout,
                    outputs,
                    args,
                    total_rows,
                    total_rows,
                    mode != .limit20,
                    0.5,
                    eff_workers,
                    jobs,
                    work.len,
                    decode,
                    null,
                    .{
                        .spill = if (str_key) 38.0 else 0,
                        .out = if (str_key) 42.0 else 0,
                    },
                ).peak;

                const res = (try run(
                    gpa,
                    a,
                    args,
                    &.{meta},
                    &plan,
                    work,
                    calls,
                    agg_sources,
                    keys,
                    outputs,
                    jobs,
                    null,
                    .{},
                    .{},
                )).?;
                freeResult(res);
                const peak: u64 = budget.peak.load(.monotonic);
                if (peak > est + est / 50) {
                    failures += 1;
                    std.debug.print(
                        "ENVELOPE OVERRUN kind={s} mode={s} j={d} peak={d} est={d} ratio={d:.3}\n",
                        .{ tc.name, @tagName(mode), jobs, peak, est, @as(f64, @floatFromInt(peak)) / @as(f64, @floatFromInt(est)) },
                    );
                }
            }
        }
    }
    try testing.expectEqual(@as(usize, 0), failures);
}

test "direct_hash_fold: runtime budget overrun runs fold at most once across narrowed retries" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const n_rgs = 16;
    const rg_rows = 4096;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v1", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v2", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v3", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v4", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v5", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..n_rgs) |ri| {
        const k = try a.alloc(i64, rg_rows);
        const v1 = try a.alloc(i64, rg_rows);
        const v2 = try a.alloc(i64, rg_rows);
        const v2_def = try a.alloc(u32, rg_rows);
        const v3 = try a.alloc(i64, rg_rows);
        const v4 = try a.alloc(i64, rg_rows);
        const v5 = try a.alloc(i64, rg_rows);
        for (0..rg_rows) |j| {
            const idx = ri * rg_rows + j;
            k[j] = @intCast((idx *% 2654435761) % 32768);
            v1[j] = @intCast(idx % 97);
            v2[j] = @intCast(idx % 53);
            v2_def[j] = @intFromBool(idx % 7 != 0);
            v3[j] = @intCast(idx % 41);
            v4[j] = @intCast(idx % 29);
            v5[j] = @intCast(idx % 19);
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = v1 } };
        cols[2].col = .{ .i64 = .{ .values = v2, .def_levels = v2_def, .max_def = 1 } };
        cols[3].col = .{ .i64 = .{ .values = v3 } };
        cols[4].col = .{ .i64 = .{ .values = v4 } };
        cols[5].col = .{ .i64 = .{ .values = v5 } };
        try file.append(&cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_def);

    const inputs = [_]types.Input{.{ .name = "overrun.parquet", .bytes = sink.buffer.items }};
    // Budget below `general8` 4-worker Phase 1/2 peak (~8-10 MiB) while allowing `narrowed()` retries
    // on the incumbent (`may_fit` via ordered_parts / partitioned / one-worker): fold must run once.
    for ([_]usize{ 2 << 20, 4 << 20, 6 << 20, 8 << 20, 10 << 20 }) |lim| {
        var budget: core_memory.SharedBudget = .{ .limit = lim };
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "sum(v1) AS s1, sum(v2) AS s2, sum(v3) AS s3, sum(v4) AS s4, min(v5) AS m5",
            .group_by = "k",
            .parallelism = 4,
            .direct_hash_fold = .force,
            .max_memory = budget.limit,
            .ledger = &budget,
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
        });
        test_run_attempts.store(0, .monotonic);
        const res = scan_execute.runMultiAggregate(gpa, a, args);
        if (res) |ok| {
            freeResult(ok);
            budget.release(budget.used.load(.monotonic));
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
        }
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        const attempts = test_run_attempts.load(.monotonic);
        if (attempts > 1) {
            std.debug.print("RED overrun attempts={d} at limit={d}\n", .{ attempts, lim });
        }
        try testing.expectEqual(@as(usize, 1), attempts);
    }
}

test "direct_hash_fold: no-LIMIT Phase-2b answer draw refusal falls back to incumbent with identical answer" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const n_rgs = 16;
    const rg_rows = 4096;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v1", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v2", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v3", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v4", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v5", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..n_rgs) |ri| {
        const k = try a.alloc(i64, rg_rows);
        const v1 = try a.alloc(i64, rg_rows);
        const v2 = try a.alloc(i64, rg_rows);
        const v3 = try a.alloc(i64, rg_rows);
        const v4 = try a.alloc(i64, rg_rows);
        const v5 = try a.alloc(i64, rg_rows);
        for (0..rg_rows) |j| {
            const idx = ri * rg_rows + j;
            k[j] = @intCast((idx *% 2654435761) % 32768);
            v1[j] = @intCast(idx % 97);
            v2[j] = @intCast(idx % 53);
            v3[j] = @intCast(idx % 41);
            v4[j] = @intCast(idx % 29);
            v5[j] = @intCast(idx % 19);
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = v1 } };
        cols[2].col = .{ .i64 = .{ .values = v2 } };
        cols[3].col = .{ .i64 = .{ .values = v3 } };
        cols[4].col = .{ .i64 = .{ .values = v4 } };
        cols[5].col = .{ .i64 = .{ .values = v5 } };
        try file.append(&cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_def);

    const inputs = [_]types.Input{.{ .name = "phase2b.parquet", .bytes = sink.buffer.items }};
    const base_args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
        .inputs = &inputs,
        .aggregate = "sum(v1) AS s1, sum(v2) AS s2, sum(v3) AS s3, sum(v4) AS s4, min(v5) AS m5",
        .group_by = "k",
        .parallelism = 2,
        .typed_answer = false,
        .direct_hash_fold = .off,
    });
    var want = try scan_execute.runMultiAggregate(gpa, a, base_args);
    defer freeResult(want);
    try want.output.applyResultOrder(gpa, .{ .keys = &.{.{ .column = 0, .descending = false }} });

    // Sweep upward until `drawExact(answer_charge)` fails on Phase 2b and the taken bit falls back
    // cleanly to the incumbent with the exact same answer.
    var saw_phase2b_fallback = false;
    var step: usize = 0;
    while (step < 48) : (step += 1) {
        const lim = (12 << 20) + step * (512 << 10);
        var budget: core_memory.SharedBudget = .{ .limit = lim };
        var args = base_args;
        args.direct_hash_fold = .force;
        args.max_memory = budget.limit;
        args.ledger = &budget;
        test_run_attempts.store(0, .monotonic);
        test_answer_draw_failed.store(0, .monotonic);

        const res = scan_execute.runMultiAggregate(gpa, a, args);
        if (res) |ok| {
            var owned = ok;
            const took_fold = owned.timings.core.paths.has(.direct_hash_fold);
            try owned.output.applyResultOrder(gpa, .{ .keys = &.{.{ .column = 0, .descending = false }} });
            try expectSameAnswer(want, owned);
            freeResult(owned);
            budget.release(budget.used.load(.monotonic));
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            if (!took_fold and test_answer_draw_failed.load(.monotonic) == 1) {
                try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
                saw_phase2b_fallback = true;
                break;
            }
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
    try testing.expect(saw_phase2b_fallback);
}

test "direct_hash_fold: classifyCall allowlist, ValueMeta helpers, R5b/R5c filter admission, and zero sentinel ColRef" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const streaming = @import("../writer/streaming.zig");
    const expr_parser = @import("../expr/parser.zig");
    const filter_parser = @import("../filter/parser.zig");

    const n = 64;
    const k = try aa.alloc(i64, n);
    const v = try aa.alloc(i64, n);
    const f = try aa.alloc(i64, n);
    const d15 = try aa.alloc(i128, n);
    const d30 = try aa.alloc(i128, n);
    for (0..n) |i| {
        k[i] = @intCast(i % 8);
        v[i] = @intCast(i + 1);
        f[i] = @intCast(i % 5);
        d15[i] = @intCast((i % 10) * 100);
        d30[i] = std.math.pow(i128, 10, 28) + @as(i128, @intCast(i));
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v } } },
        .{ .name = "f", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = f } } },
        wideDecimal("d15", 15, 2),
        wideDecimal("d30", 30, 2),
    };
    var cols_mut = cols;
    cols_mut[3].col = .{ .i128 = .{ .values = d15 } };
    cols_mut[4].col = .{ .i128 = .{ .values = d30 } };

    var sink: streaming.MemorySink = .{ .arena = aa };
    _ = try consumer.writeAggregateRows(aa, sink.sink(), &cols_mut, n, .SNAPPY, .{}, .{});
    const meta = try metadata.open(aa, sink.buffer.items);

    const calls_all = try expr_parser.parseAggList(
        aa,
        "count(*) FILTER (WHERE f > 1) AS cf, sum(v) FILTER (WHERE f > 1) AS sf, sum(v * 2) AS se, count(DISTINCT v) AS cd, approx_count_distinct(v) AS acd, quantile_cont(v, 0.5) AS qc, var_samp(v) AS vs, min_by(v, f) AS mb",
        &meta,
        null,
    );
    const plan: agg_plan.Plan = try .init(aa, .{
        .filter = null,
        .calls = calls_all,
        .group_keys = null,
    }, &.{meta}, .fromFlags(false, false));
    const work = [_]WorkItem{.{
        .file = 0,
        .rg = 0,
        .agg_start = 0,
        .agg_len = calls_all.len,
        .columns = plan.columns,
        .accumulators = &.{},
    }};

    // count(*) FILTER -> filtered_count with null ValueMeta (zero sentinel ColRef).
    const c_flt = classifyCall(&calls_all[0], &.{meta}, &work, &.{}, n, false).?;
    try testing.expect(c_flt.val == null);
    try testing.expect(c_flt.target == .filtered_count);
    try testing.expect(c_flt.filter != null);

    // Non-allowlisted / extended functions must decline deterministically in classifyCall.
    for (3..calls_all.len) |ci| {
        try testing.expect(classifyCall(&calls_all[ci], &.{meta}, &work, &.{}, n, false) == null);
    }

    // state = true, offset != 0, as_date = true must decline.
    var bad_state = calls_all[1];
    bad_state.state = true;
    try testing.expect(classifyCall(&bad_state, &.{meta}, &work, &.{}, n, false) == null);
    var bad_offset = calls_all[1];
    bad_offset.offset = 5;
    try testing.expect(classifyCall(&bad_offset, &.{meta}, &work, &.{}, n, false) == null);
    var bad_as_date = calls_all[1];
    bad_as_date.as_date = true;
    try testing.expect(classifyCall(&bad_as_date, &.{meta}, &work, &.{}, n, false) == null);

    // ValueMeta helpers on .col vs .expr.
    const c_expr = classifyCall(&calls_all[2], &.{meta}, &work, &.{}, n, false).?;
    const val_expr = c_expr.val.?;
    try testing.expect(val_expr.source == .expr);
    try testing.expectEqual(@as(?bool, true), isColumnNullable(val_expr, &.{meta}, &work));
    try testing.expect(chunkStats(val_expr, &meta.row_groups.items[0], &meta, .corroborated).bounds == null);
    try testing.expect(!laneIsWide(&.{meta}, &work, val_expr));

    const val_d15 = valueMetaOf(.{ .col_ref = .{ .col_idx = 3, .physical_type = .FIXED_LEN_BYTE_ARRAY, .expr_type = .dec, .dec = .{ .precision = 15, .scale = 2 } } }, &.{meta}, &work).?;
    const val_d30 = valueMetaOf(.{ .col_ref = .{ .col_idx = 4, .physical_type = .FIXED_LEN_BYTE_ARRAY, .expr_type = .dec, .dec = .{ .precision = 30, .scale = 2 } } }, &.{meta}, &work).?;
    try testing.expect(!laneIsWide(&.{meta}, &work, val_d15));
    try testing.expect(laneIsWide(&.{meta}, &work, val_d30));
    try testing.expect(decimalSumFits(val_d15, 1000));
    try testing.expect(!decimalSumFits(val_d30, 1_000_000_000));

    // R5c: FILTER referencing a column not marked in work[i].columns.read/consumed must decline.
    const short_read = try aa.dupe(bool, plan.columns.read);
    short_read[2] = false;
    var unmapped_work = work;
    unmapped_work[0].columns.read = short_read;
    try testing.expect(classifyCall(&calls_all[0], &.{meta}, &unmapped_work, &.{}, n, false) == null);

    // R5b: FILTER referencing a virtual join payload column (or expr Fetch) must decline.
    const payload_col = leafSchemaElem(&meta, 2);
    const join_mock: join_lookup.Join = .{
        .kind = .inner,
        .build_name = "dim",
        .key_name = "f",
        .n = 1,
        .keys = .{ .dense = .{ .lo = 0, .bits = &.{}, .rank = &.{} } },
        .payloads = &.{.{ .name = "f_virt", .element = payload_col, .codes = .{ .identity = 0 }, .dict = .{ .i64 = &.{} } }},
        .bytes = 0,
        .virtual_base = 2,
    };
    const pubs = [_]*const join_lookup.Join{&join_mock};
    try testing.expect(classifyCall(&calls_all[0], &.{meta}, &work, &pubs, n, false) == null);

    // Also decline .expr FILTER with Fetch inside col_ref.
    const fetch_fn_stub = struct {
        fn get(_: *const anyopaque, _: usize, _: i64, _: Allocator) anyerror!?expr_ast.FetchValue {
            return null;
        }
    };
    const fetch_meta: expr_ast.Fetch = .{
        .base = 0,
        .ctx = @ptrCast(&join_mock),
        .payload = 0,
        .value = fetch_fn_stub.get,
    };
    var col_a: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64, .fetch = &fetch_meta } };
    var col_b: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    var fetch_call = calls_all[0];
    fetch_call.where = .{ .expr = .{ .op = .Eq, .left = &col_a, .right = &col_b } };
    try testing.expect(classifyCall(&fetch_call, &.{meta}, &work, &.{}, n, false) == null);
    _ = filter_parser;
}

test "direct_hash_fold: g/hi_6aggs mix4, native FILTER semantics, unsigned V1, narrow/wide DECIMAL, temporals, f32, and DOUBLE DET" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const rows_per_rg = 256;
    const n_rgs = 4;
    const cols_empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "kn", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "u32v", .parquet_type = .INT32, .nullable = false, .converted_type = .UINT_32, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "u64v", .parquet_type = .INT64, .nullable = false, .converted_type = .UINT_64, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "f32v", .parquet_type = .FLOAT, .nullable = true, .col = .{ .f32 = .{ .values = &.{} } } },
        .{ .name = "f64a", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "f64b", .parquet_type = .DOUBLE, .nullable = true, .col = .{ .f64 = .{ .values = &.{} } } },
        .{ .name = "dec9", .parquet_type = .INT32, .nullable = true, .dec = .{ .precision = 9, .scale = 2 }, .col = .{ .i128 = .{ .values = &.{} } } },
        .{ .name = "dec18", .parquet_type = .INT64, .nullable = true, .dec = .{ .precision = 18, .scale = 4 }, .col = .{ .i128 = .{ .values = &.{} } } },
        .{ .name = "dec38", .parquet_type = .FIXED_LEN_BYTE_ARRAY, .type_length = 16, .nullable = true, .dec = .{ .precision = 38, .scale = 4 }, .col = .{ .i128 = .{ .values = &.{} } } },
        .{ .name = "dt", .parquet_type = .INT32, .nullable = true, .converted_type = .DATE, .logical_type = .{ .DATE = .{} }, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "ts", .parquet_type = .INT64, .nullable = true, .converted_type = .TIMESTAMP_MICROS, .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "tstz", .parquet_type = .INT64, .nullable = true, .converted_type = .TIMESTAMP_MICROS, .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "tm", .parquet_type = .INT64, .nullable = true, .converted_type = .TIME_MICROS, .logical_type = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "b", .parquet_type = .BOOLEAN, .nullable = true, .col = .{ .boolean = .{ .values = &.{} } } },
        .{ .name = "denom", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = &.{} } } },
        .{ .name = "flt", .parquet_type = .INT32, .nullable = true, .col = .{ .i32 = .{ .values = &.{} } } },
    };

    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..n_rgs) |rg| {
        const k = try a.alloc(i64, rows_per_rg);
        const kn = try a.alloc(i64, rows_per_rg);
        const kn_def = try a.alloc(u32, rows_per_rg);
        const s = try a.alloc([]const u8, rows_per_rg);
        const s_def = try a.alloc(u32, rows_per_rg);
        const v = try a.alloc(i64, rows_per_rg);
        const v_def = try a.alloc(u32, rows_per_rg);
        const u32v = try a.alloc(i32, rows_per_rg);
        const u64v = try a.alloc(i64, rows_per_rg);
        const f32v = try a.alloc(f32, rows_per_rg);
        const f32_def = try a.alloc(u32, rows_per_rg);
        const f64a = try a.alloc(f64, rows_per_rg);
        const f64a_def = try a.alloc(u32, rows_per_rg);
        const f64b = try a.alloc(f64, rows_per_rg);
        const f64b_def = try a.alloc(u32, rows_per_rg);
        const dec9 = try a.alloc(i128, rows_per_rg);
        const dec9_def = try a.alloc(u32, rows_per_rg);
        const dec18 = try a.alloc(i128, rows_per_rg);
        const dec18_def = try a.alloc(u32, rows_per_rg);
        const dec38 = try a.alloc(i128, rows_per_rg);
        const dec38_def = try a.alloc(u32, rows_per_rg);
        const dt = try a.alloc(i32, rows_per_rg);
        const dt_def = try a.alloc(u32, rows_per_rg);
        const ts = try a.alloc(i64, rows_per_rg);
        const ts_def = try a.alloc(u32, rows_per_rg);
        const tstz = try a.alloc(i64, rows_per_rg);
        const tstz_def = try a.alloc(u32, rows_per_rg);
        const tm = try a.alloc(i64, rows_per_rg);
        const tm_def = try a.alloc(u32, rows_per_rg);
        const b = try a.alloc(bool, rows_per_rg);
        const b_def = try a.alloc(u32, rows_per_rg);
        const denom = try a.alloc(i32, rows_per_rg);
        const flt = try a.alloc(i32, rows_per_rg);
        const flt_def = try a.alloc(u32, rows_per_rg);

        for (0..rows_per_rg) |j| {
            const i = rg * rows_per_rg + j;
            const g = i % 10;
            k[j] = @intCast(g);
            kn[j] = @intCast(g);
            kn_def[j] = @intFromBool(g != 9);
            s[j] = try std.fmt.allocPrint(a, "grp-{d}", .{g});
            s_def[j] = @intFromBool(g != 9);
            v[j] = @as(i64, @intCast((i * 17) % 100)) - 30;
            v_def[j] = @intFromBool(i % 7 != 0);
            u32v[j] = @bitCast(@as(u32, 0x8000_0000 + @as(u32, @intCast(i % 50))));
            u64v[j] = @bitCast(@as(u64, 0x8000_0000_0000_0001 + (i % 19)));
            f32v[j] = @as(f32, @floatFromInt(@as(i32, @intCast(i % 41)) - 20)) * 0.25;
            f32_def[j] = @intFromBool(i % 11 != 0);
            f64a[j] = switch (i % 6) {
                0 => 1e16,
                1 => 1.0,
                2 => -1e16,
                3 => 2.5,
                4 => -0.0,
                else => @as(f64, @floatFromInt(i % 37)) * 0.125,
            };
            f64a_def[j] = @intFromBool(i % 13 != 0);
            f64b[j] = @as(f64, @floatFromInt(@as(i64, @intCast(i % 53)) - 20)) * 0.5;
            f64b_def[j] = @intFromBool(i % 9 != 0);
            dec9[j] = @as(i128, @intCast((i % 200))) - 50;
            dec9_def[j] = @intFromBool(i % 5 != 0);
            dec18[j] = @as(i128, @intCast((i % 5000))) * 10 - 10000;
            dec18_def[j] = @intFromBool(i % 6 != 0);
            dec38[j] = @as(i128, @intCast(i % 900)) * 100;
            dec38_def[j] = @intFromBool(i % 4 != 0);
            dt[j] = @intCast(19000 + (i % 60));
            dt_def[j] = @intFromBool(i % 8 != 0);
            ts[j] = 1_700_000_000_000_000 + @as(i64, @intCast(i % 100)) * 1_000_000;
            ts_def[j] = @intFromBool(i % 12 != 0);
            tstz[j] = 1_700_000_000_000_000 + @as(i64, @intCast(i % 70)) * 1_000_000;
            tstz_def[j] = @intFromBool(i % 14 != 0);
            tm[j] = @intCast((i % 50) * 1_000_000);
            tm_def[j] = @intFromBool(i % 10 != 0);
            b[j] = (i % 3) == 0;
            b_def[j] = @intFromBool(i % 7 != 0);
            // Group 0 has flt == 0 everywhere; denom is 0 when flt == 0 so FILTER (WHERE denom <> 0) never divides by 0!
            denom[j] = if (g == 0 or (i % 4 == 0)) 0 else @intCast(1 + (i % 5));
            flt[j] = if (g == 0) 0 else @intCast((i % 5));
            flt_def[j] = @intFromBool(g == 0 or (i % 3 != 0));
        }
        var cols = cols_empty;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = kn, .def_levels = kn_def, .max_def = 1 } };
        cols[2].col = .{ .string = .{ .values = s, .def_levels = s_def, .max_def = 1 } };
        cols[3].col = .{ .i64 = .{ .values = v, .def_levels = v_def, .max_def = 1 } };
        cols[4].col = .{ .i32 = .{ .values = u32v } };
        cols[5].col = .{ .i64 = .{ .values = u64v } };
        cols[6].col = .{ .f32 = .{ .values = f32v, .def_levels = f32_def, .max_def = 1 } };
        cols[7].col = .{ .f64 = .{ .values = f64a, .def_levels = f64a_def, .max_def = 1 } };
        cols[8].col = .{ .f64 = .{ .values = f64b, .def_levels = f64b_def, .max_def = 1 } };
        cols[9].col = .{ .i128 = .{ .values = dec9, .def_levels = dec9_def, .max_def = 1 } };
        cols[10].col = .{ .i128 = .{ .values = dec18, .def_levels = dec18_def, .max_def = 1 } };
        cols[11].col = .{ .i128 = .{ .values = dec38, .def_levels = dec38_def, .max_def = 1 } };
        cols[12].col = .{ .i32 = .{ .values = dt, .def_levels = dt_def, .max_def = 1 } };
        cols[13].col = .{ .i64 = .{ .values = ts, .def_levels = ts_def, .max_def = 1 } };
        cols[14].col = .{ .i64 = .{ .values = tstz, .def_levels = tstz_def, .max_def = 1 } };
        cols[15].col = .{ .i64 = .{ .values = tm, .def_levels = tm_def, .max_def = 1 } };
        cols[16].col = .{ .boolean = .{ .values = b, .def_levels = b_def, .max_def = 1 } };
        cols[17].col = .{ .i32 = .{ .values = denom } };
        cols[18].col = .{ .i32 = .{ .values = flt, .def_levels = flt_def, .max_def = 1 } };
        try file.append(&cols, rows_per_rg, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&cols_empty);
    const inputs = [_]types.Input{.{ .name = "w5-matrix.parquet", .bytes = sink.buffer.items }};

    const Case = struct {
        agg: []const u8,
        group: []const u8 = "kn",
        where: ?[]const u8 = null,
        expect_direct: bool = true,
        expect_f64: bool = false,
    };
    const cases = [_]Case{
        // g/hi_6aggs mix4 closure (dec18 + f64 + f64b).
        .{
            .agg = "count(*) AS c, sum(f64a) AS sf, avg(f64b) AS af, min(f64a) AS mn, max(f64b) AS mx, sum(dec18) AS sd",
            .group = "k",
            .expect_direct = true,
            .expect_f64 = true,
        },
        // Native FILTER semantics: count(*), count(v), sum/avg/min/max, NULL predicates, group 0 all-false.
        .{
            .agg = "count(*) AS tot, count(*) FILTER (WHERE flt > 1) AS cf, count(v) FILTER (WHERE flt > 1) AS cv, sum(v) FILTER (WHERE flt > 1) AS sv, avg(v) FILTER (WHERE flt > 1) AS av, min(v) FILTER (WHERE flt > 1) AS mn, max(v) FILTER (WHERE flt > 1) AS mx",
            .group = "kn",
            .expect_direct = true,
        },
        // Compound .expr + FILTER (no div-by-zero on filtered-out rows), outer WHERE interaction.
        .{
            .agg = "sum(100 // denom) FILTER (WHERE denom <> 0) AS sdiv, count(*) FILTER (WHERE denom > 1) AS cd",
            .group = "kn",
            .where = "k <> 5",
            .expect_direct = true,
        },
        // V1: unsigned WITH FILTER declines cleanly with exact parity.
        .{ .agg = "count(*) AS c, sum(u64v) FILTER (WHERE flt > 1) AS su64", .group = "k", .expect_direct = false },
        .{ .agg = "sum(u32v) FILTER (WHERE flt > 1) AS su32", .group = "k", .expect_direct = false },
        // V1: unfiltered unsigned preserves existing routes (u64 sum + u32 sum/max fold; u64 min/max decline).
        .{ .agg = "count(*) AS c, sum(u64v) AS su64", .group = "k", .expect_direct = true },
        .{ .agg = "sum(u32v) AS su32, max(u32v) AS xu32", .group = "k", .expect_direct = true },
        .{ .agg = "min(u64v) AS mu64, max(u64v) AS xu64", .group = "k", .expect_direct = false },
        // DECIMAL(9,2) and DECIMAL(18,4) + FILTER fold; DECIMAL(38,4) + FILTER declines cleanly.
        .{ .agg = "sum(dec9) FILTER (WHERE flt > 0) AS s9, avg(dec18) FILTER (WHERE flt > 1) AS a18", .group = "kn", .expect_direct = true },
        .{ .agg = "sum(dec38) FILTER (WHERE flt > 0) AS s38", .group = "kn", .expect_direct = false },
        // Temporal DATE/TIMESTAMP/TIMESTAMPTZ and FLOAT32 + FILTER fold; TIME, BOOLEAN, VARCHAR min/max + FILTER decline.
        .{ .agg = "min(dt) FILTER (WHERE flt > 0) AS mdt, max(ts) FILTER (WHERE flt > 0) AS xts, min(tstz) FILTER (WHERE flt > 0) AS mtz, min(f32v) FILTER (WHERE flt > 0) AS mf32, max(f32v) FILTER (WHERE flt > 0) AS xf32", .group = "kn", .expect_direct = true },
        .{ .agg = "min(tm) FILTER (WHERE flt > 0) AS mtm", .group = "kn", .expect_direct = false },
        .{ .agg = "min(b) FILTER (WHERE flt > 0) AS mb", .group = "kn", .expect_direct = false },
        .{ .agg = "min(s) FILTER (WHERE flt > 0) AS ms", .group = "kn", .expect_direct = false },
        // String key + DOUBLE + FILTER + dec18.
        .{ .agg = "count(*) FILTER (WHERE flt > 0) AS cf, sum(f64a) FILTER (WHERE flt > 1) AS sf, sum(dec18) FILTER (WHERE flt > 1) AS sd", .group = "s", .expect_direct = true, .expect_f64 = true },
    };

    for (cases) |tc| {
        for ([_]usize{ 1, 4 }) |jobs| {
            var base = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = tc.agg,
                .group_by = tc.group,
                .filter = tc.where,
                .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
                .parallelism = jobs,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .off,
            });
            var want = try scan_execute.runMultiAggregate(gpa, a, base);
            defer freeResult(want);
            try want.output.applyResultOrder(gpa, base.result_order);

            base.direct_hash_fold = .force;
            var got = try scan_execute.runMultiAggregate(gpa, a, base);
            defer freeResult(got);
            try got.output.applyResultOrder(gpa, base.result_order);

            try testing.expectEqual(tc.expect_direct, got.timings.core.paths.has(.direct_hash_fold));
            if (tc.expect_f64) try testing.expect(got.timings.core.paths.has(.direct_hash_fold_f64));
            try expectSameAnswer(want, got);
        }
    }

    // Check specKind == .mix4 explicitly for g/hi_6aggs.
    {
        const expr_parser = @import("../expr/parser.zig");
        const meta = try metadata.open(a, sink.buffer.items);
        const hi_calls = try expr_parser.parseAggList(a, "count(*) AS c, sum(f64a) AS sf, avg(f64b) AS af, min(f64a) AS mn, max(f64b) AS mx, sum(dec18) AS sd", &meta, null);
        const hi_keys = try expr_parser.parseGroupByOf(a, "k", &meta, null, &.{});
        var keys_buf = [_]expr_ast.Expr{hi_keys[0].expr};
        var out_buf: [7]BoundOutputColumn = undefined;
        out_buf[0] = .{ .source = .{ .key = 0 }, .name = "k" };
        for (hi_calls, 0..) |c, ci| out_buf[1 + ci] = .{ .source = .{ .agg = ci }, .name = c.alias };
        const plan: agg_plan.Plan = try .init(a, .{ .filter = null, .calls = hi_calls, .group_keys = &keys_buf }, &.{meta}, .fromFlags(false, false));
        const work = try a.alloc(WorkItem, n_rgs);
        for (work, 0..) |*w, ri| w.* = .{ .file = 0, .rg = ri, .agg_start = 0, .agg_len = hi_calls.len, .columns = plan.columns, .accumulators = &.{} };
        const layout = (try admit(a, .{ .inputs = &inputs, .bound_aggregate = &.{ .calls = hi_calls, .keys = &keys_buf, .outputs = &out_buf, .filter = null } }, &.{meta}, &plan, work, hi_calls, &keys_buf, &out_buf)).?;
        try testing.expectEqual(SpecKind.mix4, specKind(&layout));
    }

    // DOUBLE bit-exact determinism under FILTER across -j 1/4/16 and 5 cache profiles.
    {
        const det_profiles = [_]?hw.Cpu{
            null,
            .{},
            .{ .l2 = .{ .bytes = 64 << 10, .max_sharing = 1 } },
            hw.test_x86_typical,
            .{ .l2 = .{ .bytes = 1 << 20, .max_sharing = 1 }, .l3 = .{ .bytes = 64 << 20 } },
        };
        defer hw.test_cpu = null;
        var ref_bits: ?[]u64 = null;
        defer if (ref_bits) |rb| gpa.free(rb);

        for (det_profiles) |prof_cpu| {
            hw.test_cpu = prof_cpu;
            for ([_]usize{ 1, 4, 16 }) |jobs| {
                const q = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                    .inputs = &inputs,
                    .aggregate = "count(*) AS c, sum(f64a) FILTER (WHERE flt > 1) AS sf, avg(f64b) FILTER (WHERE flt > 1) AS af, sum(dec18) FILTER (WHERE flt > 1) AS sd",
                    .group_by = "k",
                    .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
                    .parallelism = jobs,
                    .min_bytes_per_worker = 1,
                    .direct_hash_fold = .force,
                });
                var res = try scan_execute.runMultiAggregate(gpa, a, q);
                defer freeResult(res);
                try res.output.applyResultOrder(gpa, q.result_order);
                try testing.expect(res.timings.core.paths.has(.direct_hash_fold_f64));
                const rows = res.output.group_rows.?;
                const bits = try gpa.alloc(u64, rows.len * 2);
                for (rows, 0..) |row, ri| {
                    bits[ri * 2 + 0] = if (row[2] == .f) @bitCast(row[2].f) else 0x7ff8_0000_0000_0000;
                    bits[ri * 2 + 1] = if (row[3] == .f) @bitCast(row[3].f) else 0x7ff8_0000_0000_0000;
                }
                if (ref_bits) |want_b| {
                    defer gpa.free(bits);
                    try testing.expectEqualSlices(u64, want_b, bits);
                } else {
                    ref_bits = bits;
                }
            }
        }
    }
}

test "W5 fix: F1 non-DOUBLE direct_hash_fold retries direct_fold_serial so answering budget does not drift with -j" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 8 RGs x 4096 rows: RG 0 has 16 keys (skewed sample), RGs 1..7 have high cardinality.
    // Non-DOUBLE FILTER query in `auto` mode overruns `-j 4`/`-j 8` at `-j 1`'s minimum budget
    // unless `run()` retries with `direct_fold_serial = true`.
    const rows_per_rg = 4096;
    const n_rgs = 8;
    var rgs_bytes = std.ArrayList([]const u8).empty;
    for (0..n_rgs) |ri| {
        const k = try a.alloc(i32, rows_per_rg);
        const v = try a.alloc(i64, rows_per_rg);
        const flt = try a.alloc(i32, rows_per_rg);
        for (0..rows_per_rg) |i| {
            const idx = ri * rows_per_rg + i;
            k[i] = if (ri == 0) @intCast(i % 16) else @intCast((idx *% 7919) % 24000);
            v[i] = @as(i64, @intCast(i % 97)) - 30;
            flt[i] = @intCast(i % 5);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i32 = .{ .values = k } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "v", .col = .{ .i64 = .{ .values = v } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "flt", .col = .{ .i32 = .{ .values = flt } }, .parquet_type = .INT32, .nullable = false },
        };
        const rg_sink = try a.create(streaming.MemorySink);
        rg_sink.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, rg_sink.sink(), &cols, rows_per_rg, .SNAPPY, .{}, .{});
        try rgs_bytes.append(a, rg_sink.buffer.items);
    }
    const inputs = try a.alloc(types.Input, n_rgs);
    const metas = try a.alloc(schema.FileMetaData, n_rgs);
    for (rgs_bytes.items, 0..) |buf, ri| {
        inputs[ri] = .{ .name = try std.fmt.allocPrint(a, "rg{d}.parquet", .{ri}), .bytes = buf };
        metas[ri] = try metadata.open(a, buf);
    }

    const q_agg = "count(*) AS c, count(*) FILTER (WHERE flt > 1) AS cf, sum(v) FILTER (WHERE flt > 1) AS sv";
    const order_keys = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false }};
    const order: @FieldType(MultiAggArgs, "result_order") = .{
        .keys = &order_keys,
        .limit = 20,
    };

    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(a, q_agg, &metas[0], null);
    const key_items = try expr_parser.parseGroupByOf(a, "k", &metas[0], null, &.{});
    const keys = [_]expr_ast.Expr{key_items[0].expr};
    const agg_sources = try a.alloc(?schema.SchemaElement, calls.len);
    for (calls, agg_sources) |c, *src| {
        src.* = if (c.arg) |arg| if (arg == .col_ref) leafSchemaElem(&metas[0], arg.col_ref.col_idx) else null else null;
    }
    const outputs = try a.alloc(BoundOutputColumn, 1 + calls.len);
    outputs[0] = .{ .source = .{ .key = 0 }, .name = "k" };
    for (calls, 0..) |c, ci| outputs[1 + ci] = .{ .source = .{ .agg = ci }, .name = c.alias };
    const plan: agg_plan.Plan = try .init(a, .{ .filter = null, .calls = calls, .group_keys = &keys }, metas, .fromFlags(false, false));
    const work = try a.alloc(WorkItem, n_rgs);
    for (work, 0..) |*w, ri| w.* = .{
        .file = @intCast(ri),
        .rg = 0,
        .agg_start = 0,
        .agg_len = calls.len,
        .columns = plan.columns,
        .accumulators = &.{},
    };
    const mstats: membership.Stats = .{};
    const empty_timings: Timings = .{};

    // Binary-search minimum answering budget of `direct_hash_fold.run` at `-j 1` (in 4 KiB steps).
    var lo: usize = 64 << 10;
    var hi: usize = 32 << 20;
    while (lo < hi) {
        const mid = ((lo + hi) / 2) & ~@as(usize, (4 << 10) - 1);
        const test_lim = @max(lo, mid);
        var b: core_memory.SharedBudget = .{ .limit = test_lim };
        const attempt = try @import("test_support.zig").makeArgs(a, .{
            .inputs = inputs,
            .metas = metas,
            .aggregate = q_agg,
            .group_by = "k",
            .result_order = order,
            .max_memory = test_lim,
            .ledger = &b,
            .parallelism = 1,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .force,
        });
        if (run(gpa, a, attempt, metas, &plan, work, calls, agg_sources, &keys, outputs, 1, null, mstats, empty_timings)) |r| {
            freeResult(r.?);
            if (test_lim == lo) break;
            hi = test_lim;
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
            try testing.expectEqual(@as(usize, 0), b.used.load(.monotonic));
            lo = test_lim + (4 << 10);
        }
    }

    // At the `-j 1` minimum answering budget, `-j 4` and `-j 16` must also answer via `direct_fold_serial`
    // with identical output and route.
    var want_b: core_memory.SharedBudget = .{ .limit = lo };
    var want = (try run(gpa, a, try @import("test_support.zig").makeArgs(a, .{
        .inputs = inputs,
        .metas = metas,
        .aggregate = q_agg,
        .group_by = "k",
        .result_order = order,
        .max_memory = lo,
        .ledger = &want_b,
        .parallelism = 1,
        .min_bytes_per_worker = 1,
        .direct_hash_fold = .force,
    }), metas, &plan, work, calls, agg_sources, &keys, outputs, 1, null, mstats, empty_timings)).?;
    defer freeResult(want);
    try want.output.applyResultOrder(gpa, order);
    try testing.expect(want.timings.core.paths.has(.direct_hash_fold));

    for ([_]usize{ 4, 16 }) |jobs| {
        var jb: core_memory.SharedBudget = .{ .limit = lo };
        test_run_attempts.store(0, .monotonic);
        var got = try @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = inputs,
            .metas = metas,
            .aggregate = q_agg,
            .group_by = "k",
            .result_order = order,
            .max_memory = lo,
            .ledger = &jb,
            .parallelism = jobs,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .force,
        });
        defer freeResult(got);
        try testing.expectEqual(@as(usize, 2), scan_execute.test_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 2), test_run_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_last_workers.load(.monotonic));
        try got.output.applyResultOrder(gpa, order);
        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
        try expectSameAnswer(want, got);
    }
}

test "W5 fix: F2 laneIsWide reads FLBA decimal schema element per file across mixed FLBA(8) and FLBA(16)" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // File 0: FLBA(8) DECIMAL(18,2) with small value 100 (modern logical_type preserves type_length = 8).
    const s0 = blk: {
        const k = [_]i64{ 1, 2, 1, 2 };
        const d = [_]i128{ 100, 100, 100, 100 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = &k } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "d", .col = .{ .i128 = .{ .values = &d } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .type_length = 8, .nullable = false, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 18 } } },
        };
        const sk = try a.create(streaming.MemorySink);
        sk.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, sk.sink(), &cols, k.len, .SNAPPY, .{}, .{});
        break :blk sk.buffer.items;
    };
    // File 1: FLBA(16) DECIMAL(18,2) whose values are 10^17 so 128 * 10^17 > maxInt(i64),
    // while leading 8 big-endian bytes are zero.
    const s1 = blk: {
        const n1 = 128;
        const k = try a.alloc(i64, n1);
        const d = try a.alloc(i128, n1);
        for (0..n1) |i| {
            k[i] = 1;
            d[i] = 100_000_000_000_000_000;
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = k } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "d", .col = .{ .i128 = .{ .values = d } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .type_length = 16, .nullable = false, .dec = .{ .precision = 18, .scale = 2 } },
        };
        const sk = try a.create(streaming.MemorySink);
        sk.* = .{ .arena = a };
        _ = try consumer.writeAggregateRows(a, sk.sink(), &cols, n1, .SNAPPY, .{}, .{});
        break :blk sk.buffer.items;
    };

    const m0 = try metadata.open(a, s0);
    const m1 = try metadata.open(a, s1);
    const metas = [_]schema.FileMetaData{ m0, m1 };
    const work = [_]WorkItem{
        .{ .file = 0, .rg = 0, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} },
        .{ .file = 1, .rg = 0, .agg_start = 0, .agg_len = 0, .columns = std.mem.zeroes(agg_plan.Columns), .accumulators = &.{} },
    };
    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(a, "sum(d) AS sd", &m0, null);
    const vm = valueMetaOf(calls[0].arg.?, &metas, &work).?;
    try testing.expect(laneIsWide(&metas, &work, vm));

    // Also verify end-to-end exact parity between forced direct_hash_fold and default executor across mixed FLBA widths.
    const inputs = [_]types.Input{
        .{ .name = "flba8.parquet", .bytes = s0 },
        .{ .name = "flba16.parquet", .bytes = s1 },
    };
    const order_keys = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false }};
    const order: @FieldType(MultiAggArgs, "result_order") = .{ .keys = &order_keys };
    var want = try @import("test_support.zig").runAgg(gpa, a, .{
        .inputs = &inputs,
        .metas = &metas,
        .aggregate = "sum(d) AS sd",
        .group_by = "k",
        .result_order = order,
        .parallelism = 2,
        .min_bytes_per_worker = 1,
        .direct_hash_fold = .off,
    });
    defer freeResult(want);
    try want.output.applyResultOrder(gpa, order);
    var got = try @import("test_support.zig").runAgg(gpa, a, .{
        .inputs = &inputs,
        .metas = &metas,
        .aggregate = "sum(d) AS sd",
        .group_by = "k",
        .result_order = order,
        .parallelism = 2,
        .min_bytes_per_worker = 1,
        .direct_hash_fold = .force,
    });
    defer freeResult(got);
    try got.output.applyResultOrder(gpa, order);
    try expectSameAnswer(want, got);
}

test "direct hash fold sortNodesByOrder matches std.mem.sort and preserves ties across layouts" {
    const gpa = testing.allocator;
    const NodeA = struct {
        next: ?*@This() = null,
        item: u32,
        sub: u32,
        tag: u64,
    };
    const NodeB = struct {
        prefix: [3]u64 = .{ 11, 22, 33 },
        sub: u32,
        pad: u16 = 0,
        item: u32,
        tag: u64,
    };

    inline for (.{ NodeA, NodeB }) |N| {
        for ([_]usize{ 0, 1, 2, 17, 128 }) |n| {
            const storage = try gpa.alloc(N, n);
            defer gpa.free(storage);
            const got = try gpa.alloc(*const N, n);
            defer gpa.free(got);
            const ref = try gpa.alloc(*const N, n);
            defer gpa.free(ref);

            for (0..n) |i| {
                // Reverse & colliding (item, sub) pairs with distinct `tag` values to pin block-sort stability.
                const item: u32 = @intCast((n - 1 - i) / 5);
                const sub: u32 = @intCast((i * 7) % 3);
                storage[i] = .{ .item = item, .sub = sub, .tag = i };
                got[i] = &storage[i];
                ref[i] = &storage[i];
            }

            std.mem.sort(*const N, ref, {}, struct {
                fn lessThan(_: void, x: *const N, y: *const N) bool {
                    return if (x.item != y.item) x.item < y.item else x.sub < y.sub;
                }
            }.lessThan);
            sortNodesByOrder(@ptrCast(got), .{
                .item = @offsetOf(N, "item"),
                .sub = @offsetOf(N, "sub"),
            });
            try testing.expectEqualSlices(*const N, ref, got);
        }
    }
}

test "direct hash fold heapSortErased matches std.sort.heap across empty, total, and tie-producing comparators" {
    const gpa = testing.allocator;
    const Entry = struct {
        key: i64,
        ord: u32,
        payload: u64,
    };
    const TotalCtx = struct {
        desc: bool,
        fn before(ctx: @This(), a: Entry, b: Entry) bool {
            if (a.key != b.key) return if (ctx.desc) a.key > b.key else a.key < b.key;
            return a.ord < b.ord;
        }
    };
    const TieCtx = struct {
        desc: bool,
        fn before(ctx: @This(), a: Entry, b: Entry) bool {
            return if (ctx.desc) a.key > b.key else a.key < b.key;
        }
    };

    inline for (.{
        .{ TotalCtx, TotalCtx{ .desc = false }, TotalCtx.before },
        .{ TotalCtx, TotalCtx{ .desc = true }, TotalCtx.before },
        .{ TieCtx, TieCtx{ .desc = false }, TieCtx.before },
        .{ TieCtx, TieCtx{ .desc = true }, TieCtx.before },
    }) |spec| {
        const Ctx = spec[0];
        const ctx = spec[1];
        const before = spec[2];
        const Wrapper = struct {
            fn lessErased(raw_ctx: *const anyopaque, a: *const anyopaque, b: *const anyopaque) bool {
                const c: *const Ctx = @ptrCast(@alignCast(raw_ctx));
                const x: *const Entry = @ptrCast(@alignCast(a));
                const y: *const Entry = @ptrCast(@alignCast(b));
                return before(c.*, x.*, y.*);
            }
        };

        for ([_]usize{ 0, 1, 2, 16, 17, 128 }) |n| {
            const got = try gpa.alloc(Entry, n);
            defer gpa.free(got);
            const ref = try gpa.alloc(Entry, n);
            defer gpa.free(ref);
            for (0..n) |i| {
                const e: Entry = .{
                    .key = @as(i64, @intCast((i * 19) % 5)) - 2,
                    .ord = @intCast((i * 37) % 101),
                    .payload = @intCast(i),
                };
                got[i] = e;
                ref[i] = e;
            }
            std.sort.heap(Entry, ref, ctx, before);
            heapSortErased(got.len, .{
                .base = @ptrCast(got.ptr),
                .size = @sizeOf(Entry),
                .ctx = @ptrCast(&ctx),
                .less = Wrapper.lessErased,
            });
            try testing.expectEqualSlices(Entry, ref, got);
        }
    }
}

test "W6: mergePartition adaptive active_slots, tagged probe collisions, zero-alloc growth, and F64 bit parity" {
    const gpa = testing.allocator;
    const Counting = struct {
        child: Allocator,
        allocs: usize = 0,

        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{
                .alloc = countAlloc,
                .resize = countResize,
                .remap = countRemap,
                .free = countFree,
            } };
        }
        fn countAlloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.allocs += 1;
            return self.child.rawAlloc(n, a, ra);
        }
        fn countResize(ctx: *anyopaque, mem: []u8, a: std.mem.Alignment, new_len: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.child.rawResize(mem, a, new_len, ra);
        }
        fn countRemap(ctx: *anyopaque, mem: []u8, a: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.child.rawRemap(mem, a, new_len, ra);
        }
        fn countFree(ctx: *anyopaque, mem: []u8, a: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.child.rawFree(mem, a, ra);
        }
    };

    // 1. General/NumSpec: tiny partition -> 64 slots; unknown-cardinality 195 groups -> 512 slots;
    //    subsequent partition reuses backing capacity with zero alloc even when growing from 512 -> 1024;
    //    growing beyond backing buffer reallocates & rehashes tags cleanly; hash-tag mismatches & same-tag
    //    key collisions merge accurately.
    {
        const S = Spec(.general8);
        var ws: [1]WorkerState(S) = undefined;
        try ws[0].init(gpa, 8, max_slab_bytes, null);
        defer ws[0].deinit();

        const makeEntry = struct {
            fn make(key: u64, ord: u32, val: i64) S.Entry {
                var lanes: [8]i64 = @splat(0);
                var present: [8]u32 = @splat(1);
                lanes[0] = val;
                present[0] = 1;
                return .{ .key = .{key}, .first_and_null = ord, .count = 1, .lanes = lanes, .present = present };
            }
        }.make;

        // Partition 0 (empty): len=0, 0 allocs.
        // Partition 1 (tiny: 10 partials / 5 distinct keys): backing grows to min_merge_slots = 64.
        for (0..10) |i| {
            try S.append(&ws[0].parts[1], &ws[0].pool, makeEntry(@intCast(i % 5), @intCast(i), 3), 0);
        }
        // Partition 2 (195 distinct keys x 2 partials): seed=0 probes at 1024 -> backing grows to 1024.
        for (0..390) |i| {
            try S.append(&ws[0].parts[2], &ws[0].pool, makeEntry(@intCast(100 + (i % 195)), @intCast(i), 2), 0);
        }
        // Partition 3 (240 distinct keys): hint=195 starts active=512, mid-partition grows 512 -> 1024
        // strictly inside existing 1024-slot backing buffer with ZERO heap allocations!
        for (0..240) |i| {
            try S.append(&ws[0].parts[3], &ws[0].pool, makeEntry(@intCast(1000 + i), @intCast(i), 5), 0);
        }
        // Partition 4 (900 distinct keys): exceeds 1024 backing buffer -> reallocates & rehashes tags.
        for (0..1800) |i| {
            try S.append(&ws[0].parts[4], &ws[0].pool, makeEntry(@intCast(5000 + (i % 900)), @intCast(i), 7), 0);
        }

        // Partition 5: explicit same-tag same-slot collision + different-tag slot collision (mask=63).
        // Craft two distinct keys sharing identical (h & 63) and identical slotTag(h) = bits 40..47, plus a third
        // key with same (h & 63) and different slotTag(h).
        const mask63: u64 = 63;
        const k_base: u64 = 42;
        const h_base = S.hash(&makeEntry(k_base, 0, 1));
        const b_slot = h_base & mask63;
        const b_tag = slotTag(h_base);
        var k_same_tag: u64 = 0;
        var found_same = false;
        var k_diff_tag: u64 = 0;
        var found_diff = false;
        var probe: u64 = 100_000;
        while (!found_same or !found_diff) : (probe += 1) {
            const h_p = S.hash(&makeEntry(probe, 0, 1));
            if ((h_p & mask63) == b_slot) {
                if (slotTag(h_p) == b_tag and !found_same) {
                    k_same_tag = probe;
                    found_same = true;
                } else if (slotTag(h_p) != b_tag and !found_diff) {
                    k_diff_tag = probe;
                    found_diff = true;
                }
            }
        }
        try S.append(&ws[0].parts[5], &ws[0].pool, makeEntry(k_base, 1, 10), 0);
        try S.append(&ws[0].parts[5], &ws[0].pool, makeEntry(k_same_tag, 2, 20), 0);
        try S.append(&ws[0].parts[5], &ws[0].pool, makeEntry(k_diff_tag, 3, 30), 0);
        try S.append(&ws[0].parts[5], &ws[0].pool, makeEntry(k_same_tag, 4, 5), 0);
        try S.append(&ws[0].parts[5], &ws[0].pool, makeEntry(k_base, 5, 4), 0);

        var cnt: Counting = .{ .child = gpa };
        const ca = cnt.allocator();
        var slots: []u32 = &.{};
        defer ca.free(slots);
        var entries: []S.Entry = &.{};
        defer ca.free(entries);
        var nodes: std.ArrayList(*const S.Chunks.Node) = .empty;
        defer nodes.deinit(gpa);

        try testing.expectEqual(@as(usize, 0), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 0, 0, 0));
        try testing.expectEqual(@as(usize, 0), slots.len);

        try testing.expectEqual(@as(usize, 5), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 1, 0, 0));
        try testing.expectEqual(@as(usize, min_merge_slots), slots.len);

        try testing.expectEqual(@as(usize, 195), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 2, 0, 0));
        try testing.expectEqual(@as(usize, probe_init_slots), slots.len);

        // Partition 3 with hint=195 starts at 512 active slots inside existing 1024-slot backing, then grows
        // to 1024 mid-partition with ZERO child allocations!
        const allocs_before_p3 = cnt.allocs;
        try testing.expectEqual(@as(usize, 240), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 3, 195, 0));
        try testing.expectEqual(allocs_before_p3, cnt.allocs);

        // Partition 4 exceeds 1024-slot backing -> reallocates to 2048 slots / 1024 entries.
        try testing.expectEqual(@as(usize, 900), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 4, 240, 0));
        try testing.expectEqual(@as(usize, 2048), slots.len);
        for (entries[0..900]) |e| try testing.expectEqual(@as(i64, 14), e.lanes[0]);

        // Partition 5 checks exact tag-match / tag-mismatch / same-key merge outcomes.
        try testing.expectEqual(@as(usize, 3), try mergePartition(S, ca, &slots, &entries, &nodes, &ws, 5, 0, 0));
        var got_sums: [3]i64 = undefined;
        for (entries[0..3]) |e| {
            if (e.key[0] == k_base) got_sums[0] = e.lanes[0];
            if (e.key[0] == k_same_tag) got_sums[1] = e.lanes[0];
            if (e.key[0] == k_diff_tag) got_sums[2] = e.lanes[0];
        }
        try testing.expectEqualSlices(i64, &.{ 14, 25, 30 }, &got_sums);
    }

    // 2. F64SpecOf ordered Neumaier sums stay bit-identical regardless of hint_groups / seed_groups.
    {
        const S = Spec(.f64v4);
        var ws: [2]WorkerState(S) = undefined;
        try ws[0].init(gpa, 4, max_slab_bytes, null);
        defer ws[0].deinit();
        try ws[1].init(gpa, 4, max_slab_bytes, null);
        defer ws[1].deinit();

        const vals = [_]f64{ 1e16, 0.1, -1e16, 1.0, 3.3e-3, -0.7, 2.5e15, -2.5e15 };
        for (0..600) |i| {
            const wi: usize = i % 2;
            const e: S.Entry = .{
                .key = .{@intCast(i % 200)},
                .first_and_null = @intCast(i),
                .count = 1,
                .agg_count = .{ 1, 1, 1, 1 },
                .fsum = .{
                    F64Sum.init(vals[i % vals.len]),
                    F64Sum.init(vals[(i + 1) % vals.len]),
                    F64Sum.init(vals[(i + 2) % vals.len]),
                    F64Sum.init(vals[(i + 3) % vals.len]),
                },
            };
            try S.append(&ws[wi].parts[0], &ws[wi].pool, e, @intCast(wi));
        }

        const runWithHint = struct {
            fn go(a: Allocator, states: []const WorkerState(S), hint: usize, seed: usize) ![200]u64 {
                var slots: []u32 = &.{};
                defer a.free(slots);
                var entries: []S.Entry = &.{};
                defer a.free(entries);
                var nodes: std.ArrayList(*const S.Chunks.Node) = .empty;
                defer nodes.deinit(a);
                const n = try mergePartition(S, a, &slots, &entries, &nodes, states, 0, hint, seed);
                try testing.expectEqual(@as(usize, 200), n);
                var out: [200]u64 = undefined;
                for (entries[0..n]) |e| out[@intCast(e.key[0])] = @bitCast(e.fsum[0].result());
                return out;
            }
        }.go;

        const b0 = try runWithHint(gpa, &ws, 0, 0);
        const b1 = try runWithHint(gpa, &ws, 200, 0);
        const b2 = try runWithHint(gpa, &ws, 0, 200);
        const b3 = try runWithHint(gpa, &ws, 32, 32);
        try testing.expectEqualSlices(u64, &b0, &b1);
        try testing.expectEqualSlices(u64, &b0, &b2);
        try testing.expectEqualSlices(u64, &b0, &b3);
    }
}

test "W6: stepped SlabPool growth and idempotent parallel Workers.deinit" {
    const gpa = testing.allocator;

    // 1. Stepped SlabPool starts at 64 KiB and grows by powers of two up to max_slab as total_bytes crosses 32x.
    {
        var pool = SlabPool.init(gpa, max_slab_bytes);
        defer pool.deinit();

        const S = Spec(.general8);
        const first = try pool.create(S.Chunks.Node);
        _ = first;
        try testing.expectEqual(@as(usize, slab_bytes), pool.slabs.items[0].len);

        // Allocate enough chunk nodes to push total_bytes well past 32 * 64 KiB = 2 MiB and then 4 MiB.
        var last_slab_len: usize = pool.slabs.items[0].len;
        var saw_128k = false;
        var saw_256k = false;
        while (pool.total_bytes < (12 << 20)) {
            _ = try pool.create(S.Chunks.Node);
            const cur_len = pool.slabs.items[pool.slabs.items.len - 1].len;
            if (cur_len == 128 << 10) saw_128k = true;
            if (cur_len == 256 << 10) saw_256k = true;
            try testing.expect(cur_len >= last_slab_len);
            try testing.expect(cur_len <= max_slab_bytes);
            last_slab_len = cur_len;
        }
        try testing.expect(saw_128k);
        try testing.expect(saw_256k);
    }

    // 2. Budget-capped SlabPool respects max_slab and stays bounded by slabPoolPartialsBytes across specs.
    {
        try testing.expectEqual(@as(usize, 512 << 10), slabMaxBytes(78 << 20));
        try testing.expectEqual(@as(usize, max_slab_bytes), slabMaxBytes(std.math.maxInt(usize)));

        inline for (.{ Spec(.int), Spec(.general8), Spec(.f64v8) }) |S| {
            for ([_]usize{ slab_bytes, 512 << 10, max_slab_bytes }) |cap| {
                var pool = SlabPool.init(gpa, cap);
                defer pool.deinit();
                const node_sz: u64 = @sizeOf(S.Chunks.Node);
                var n: u64 = 0;
                while (n < 600) : (n += 1) {
                    _ = try pool.create(S.Chunks.Node);
                    const cur_len = pool.slabs.items[pool.slabs.items.len - 1].len;
                    try testing.expect(cur_len <= @max(@as(usize, node_sz), cap));
                    const bound = slabPoolPartialsBytes(1, 0, (n + 1) * node_sz, node_sz, cap);
                    try testing.expect(pool.total_bytes <= bound);
                }
            }
        }

        // Unequal worker splits across W = 4 workers (including all-to-one and 50/50 spikes) stay within
        // W * per_worker_table + slabPoolPartialsBytes(W, per_worker_table, N * node_sz, node_sz, cap).
        const n_parts: usize = 64;
        const n_nodes: usize = 1200;
        const splits = [_][4]usize{
            .{ n_nodes, 0, 0, 0 },
            .{ n_nodes - 3, 1, 1, 1 },
            .{ n_nodes / 2, n_nodes / 2, 0, 0 },
            .{ n_nodes / 4, n_nodes / 4, n_nodes / 4, n_nodes / 4 },
        };
        inline for (.{ Spec(.int), Spec(.f64), Spec(.general8) }) |S| {
            const node_sz: u64 = @sizeOf(S.Chunks.Node);
            for ([_]usize{ slab_bytes, 512 << 10, max_slab_bytes }) |cap| {
                const cap_loc = S.localCap(cap, null);
                const per_table: u64 = @max(slab_bytes, n_parts * @sizeOf(S.Chunks)) +
                    @max(slab_bytes, cap_loc * @sizeOf(S.Entry)) +
                    @max(slab_bytes, 2 * cap_loc * @sizeOf(u32));
                const bound = 4 * per_table + slabPoolPartialsBytes(4, per_table, n_nodes * node_sz, node_sz, cap);
                for (splits) |sp| {
                    var sum_bytes: u64 = 0;
                    for (sp) |cnt| {
                        var ws: WorkerState(S) = undefined;
                        try ws.init(gpa, n_parts, cap, null);
                        defer ws.deinit();
                        for (0..cnt) |_| _ = try ws.pool.create(S.Chunks.Node);
                        sum_bytes += ws.pool.total_bytes;
                    }
                    try testing.expect(sum_bytes <= bound);
                }
            }
        }
    }

    // 3. Stepped-slab estimate + tight slab cap fits 78 MiB for an sf1-scale serial LIMIT plan (`auto` mode).
    {
        const cols_raw = [_]expr_agg.AggCall{
            .{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 },
            .{ .func = .sum, .arg = .{ .col_ref = .{ .col_idx = 1, .expr_type = .i64, .physical_type = .INT32 } }, .where = null, .alias = "s", .result = .i64 },
        };
        const call_metas = [_]CallMeta{
            .{ .op = .count_star, .slot = .group_count },
            .{ .op = .sum_i, .slot = .{ .general_lane = 0 } },
        };
        const keys = [_]KeyMeta{
            .{ .image = .{ .leaf = .{ .col_idx = 0, .expr_type = .i64, .physical_type = .INT64 } }, .nullable = false },
        };
        const outputs = [_]BoundOutputColumn{
            .{ .source = .{ .key = 0 }, .name = "k" },
            .{ .source = .{ .agg = 0 }, .name = "c" },
            .{ .source = .{ .agg = 1 }, .name = "s" },
        };
        const lay: Layout = .{
            .rows = 6_001_215,
            .key_stride_fixed = 9,
            .fast_lanes = 1,
            .keep_limit = 20,
            .calls = &call_metas,
            .calls_raw = &cols_raw,
            .keys = .{ .each = &keys },
        };
        const avail: u64 = 78 << 20;
        const tight_args: MultiAggArgs = .{
            .inputs = &.{},
            .bound_aggregate = &@import("test_support.zig").empty_bound,
            .max_memory = avail,
        };
        const est = estimateLivePeakBytes(&lay, &outputs, tight_args, lay.rows, lay.rows, false, 1012.0 / 4096.0, 1, 1, 49, 0, null, .{});
        try testing.expect(est.peak + est.peak / 64 <= avail);
    }

    // 4. Workers.deinit runs WorkerState.deinit across >1 workers in parallel and is idempotent on repeat calls.
    {
        var budget: core_memory.SharedBudget = .{ .limit = 16 << 20 };
        var charged: core_memory.Charged = .{ .child = gpa, .budget = &budget };
        const ca = charged.allocator();
        var scratch_arena = std.heap.ArenaAllocator.init(gpa);
        defer scratch_arena.deinit();
        const scratch = scratch_arena.allocator();

        const S = Spec(.int);
        var fold: Workers(S) = .{};
        defer fold.deinit();

        const sinks = try scratch.alloc(consumer.RecordSink, 4);
        const item_bases = [_]u64{0};
        const layout: Layout = .{
            .rows = 1000,
            .key_stride_fixed = 9,
            .fast_lanes = 0,
            .keep_limit = null,
            .calls = &.{},
            .calls_raw = &.{},
            .keys = .{ .each = &.{} },
        };
        try fold.start(scratch, ca, &layout, min_parts, &item_bases, sinks, max_slab_bytes, null);
        try testing.expectEqual(@as(usize, 4), fold.ready);
        try testing.expect(budget.used.load(.monotonic) > 0);

        fold.deinit();
        try testing.expectEqual(@as(usize, 0), fold.ready);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        for (fold.states) |ws| try testing.expect(ws.deinited);
        // Repeat deinit is a no-op.
        fold.deinit();
    }
}

test "W6: ordered DOUBLE chunk tail bound covers multi-RG streams and -j1/4/16" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const n_rgs: usize = 1024;
    const rg_rows: usize = 1024;
    const total_rows: usize = n_rgs * rg_rows;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };

    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const k_buf = try a.alloc(i64, rg_rows);
    const v_buf = try a.alloc(f64, rg_rows);
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx: u64 = @intCast(ri * rg_rows + j);
            k_buf[j] = @bitCast(idx *% 1000003);
            v_buf[j] = @as(f64, @floatFromInt((idx % 97) + 1)) * 0.25;
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k_buf } };
        cols[1].col = .{ .f64 = .{ .values = v_buf } };
        try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const meta = try metadata.open(a, sink.buffer.items);
    const inputs = [_]types.Input{.{ .name = "dbl_1024x1024.parquet", .bytes = sink.buffer.items }};

    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(a, "sum(v) AS s", &meta, null);
    const key_items = try expr_parser.parseGroupByOf(a, "k", &meta, null, &.{});
    const keys = try a.alloc(expr_ast.Expr, key_items.len);
    for (key_items, keys) |item, *dst| dst.* = item.expr;
    const agg_sources = [_]?schema.SchemaElement{leafSchemaElem(&meta, calls[0].arg.?.col_ref.col_idx)};
    const outputs = [_]BoundOutputColumn{
        .{ .source = .{ .key = 0 }, .name = "k" },
        .{ .source = .{ .agg = 0 }, .name = "s" },
    };
    const order_keys = [_]expr_ast.OrderKey{
        .{ .column = 1, .descending = true },
        .{ .column = 0, .descending = false },
    };
    const plan: agg_plan.Plan = try .init(a, .{
        .filter = null,
        .calls = calls,
        .group_keys = keys,
    }, &.{meta}, .fromFlags(false, false));
    const work = try a.alloc(WorkItem, n_rgs);
    for (work, 0..) |*w, ri| w.* = .{
        .file = 0,
        .rg = ri,
        .agg_start = 0,
        .agg_len = calls.len,
        .columns = plan.columns,
        .accumulators = &.{},
    };
    const unknown_stat: ndv.Stat = .{
        .lo = 4096,
        .hi = total_rows,
        .confidence = .unknown,
        .covered_rows = 0,
        .entries = null,
    };
    const sp: ScanPlan = .{
        .dispatch = .{
            .strategy = .plain_hash,
            .use_blocks = true,
            .tables = 1,
            .count_columns = false,
            .sketch_fits = false,
            .keys_unique = false,
            .filter_small = false,
            .count_agg = null,
            .census_allowed = false,
            .census_fused = false,
        },
    };

    try testing.expectEqual(@as(usize, 64), partitionCount(total_rows, @sizeOf(FastF64Entry), true));

    for ([_]usize{ 1, 4, 16 }) |jobs| {
        for ([_]usize{ 256 << 20, 512 << 20 }) |limit| {
            var sel_budget: core_memory.SharedBudget = .{ .limit = limit };
            const auto_args = try @import("test_support.zig").makeArgs(a, .{
                .inputs = &inputs,
                .metas = &.{meta},
                .aggregate = "sum(v) AS s",
                .group_by = "k",
                .parallelism = jobs,
                .max_memory = limit,
                .ledger = &sel_budget,
                .result_order = .{ .keys = &order_keys, .limit = 20 },
            });
            const dec = try selectForAuto(gpa, a, auto_args, &.{meta}, &plan, sp, work, calls, &.{}, keys, &outputs, unknown_stat, 1.0, false, jobs);
            const layout = (try admit(a, auto_args, &.{meta}, &plan, work, calls, keys, &outputs)).?;
            const decode = decodeBytes(&.{meta}, work);
            const unsampled_serial = estimateLivePeakBytes(&layout, &outputs, auto_args, total_rows, total_rows, false, 1.0, 1, 1, work.len, decode, null, .{}).peak;
            try testing.expect(unsampled_serial > 169_000_000);
            if (limit == (512 << 20)) {
                try testing.expect(dec.use_direct);
                try testing.expectEqual(.generic_hash, dec.reason);
            }

            var run_budget: core_memory.SharedBudget = .{ .limit = limit };
            var run_args = auto_args;
            run_args.direct_hash_fold = .force;
            run_args.ledger = &run_budget;
            const res = (try run(
                gpa,
                a,
                run_args,
                &.{meta},
                &plan,
                work,
                calls,
                &agg_sources,
                keys,
                &outputs,
                jobs,
                null,
                .{},
                .{},
            )).?;
            freeResult(res);
            const peak: u64 = run_budget.peak.load(.monotonic);
            try testing.expect(peak <= unsampled_serial);
            if (limit == (512 << 20)) {
                try testing.expect(peak <= dec.est_live_peak);
            }
        }
    }
}

test "W6: last-resort serial fold rescues File 1 at 46 MiB across -j1/4/16 and tries at most once" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const n_rgs: usize = 16;
    const rg_rows: usize = 65536;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };

    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const k_buf = try a.alloc(i64, rg_rows);
    const v_buf = try a.alloc(f64, rg_rows);
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx: u64 = @intCast(ri * rg_rows + j);
            k_buf[j] = @bitCast(idx *% 1000003);
            v_buf[j] = @as(f64, @floatFromInt((idx % 97) + 1));
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k_buf } };
        cols[1].col = .{ .f64 = .{ .values = v_buf } };
        try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const inputs = [_]types.Input{.{ .name = "file1_16rg.parquet", .bytes = sink.buffer.items }};
    const order_keys = [_]expr_ast.OrderKey{
        .{ .column = 1, .descending = true },
        .{ .column = 0, .descending = false },
    };

    var ref: ?MultiAggResult = null;
    defer if (ref) |r| freeResult(r);

    for ([_]usize{ 1, 4, 16 }) |jobs| {
        // 46 MiB: auto declines headroom (~49.1M w/ 1/64 margin) and incumbent (103M) refuses,
        // so last-resort serial fold answers at every -j with identical results and 1 attempt.
        {
            var budget: core_memory.SharedBudget = .{ .limit = 46 << 20 };
            const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = "sum(v) AS s",
                .group_by = "k",
                .parallelism = jobs,
                .max_memory = budget.limit,
                .ledger = &budget,
                .result_order = .{ .keys = &order_keys, .limit = 20 },
            });
            test_run_attempts.store(0, .monotonic);
            const res = try scan_execute.runMultiAggregate(gpa, a, args);
            errdefer freeResult(res);
            try testing.expect(res.timings.core.paths.has(.direct_hash_fold));
            try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
            if (ref) |expected| {
                try expectSameAnswer(expected, res);
                freeResult(res);
            } else {
                ref = res;
            }
            budget.release(budget.used.load(.monotonic));
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }

        // 32 MiB: too small even for serial fold -> at most one attempt, returns ExceededMemoryBudget cleanly.
        {
            var budget: core_memory.SharedBudget = .{ .limit = 32 << 20 };
            const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                .inputs = &inputs,
                .aggregate = "sum(v) AS s",
                .group_by = "k",
                .parallelism = jobs,
                .max_memory = budget.limit,
                .ledger = &budget,
                .result_order = .{ .keys = &order_keys, .limit = 20 },
            });
            test_run_attempts.store(0, .monotonic);
            try testing.expectError(error.ExceededMemoryBudget, scan_execute.runMultiAggregate(gpa, a, args));
            try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
}

test "W6: a DOUBLE query whose incumbent is kept never falls back to the fold, so --max-memory cannot flip its answer" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;

    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const n_rgs: usize = 16;
    const rg_rows: usize = 32768;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };

    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const k_buf = try a.alloc(i64, rg_rows);
    const v_buf = try a.alloc(f64, rg_rows);
    const offsets = [_]usize{ 0, 11000, 11720, 12440, 13160, 13880 };
    const vals = [_]f64{ 1e100, 1e30, 1.0, -1e100, -1e30, 2.0 };
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx: u64 = @intCast(ri * rg_rows + j);
            // 1,024 keys repeat 32 times in every row group, so the writer codes them and the coded incumbent keeps the query.
            k_buf[j] = @intCast(1000 + idx *% 1000003 % 1024);
            v_buf[j] = 1.0;
        }
        for (0..720) |h| {
            for (offsets, vals) |off, val| {
                k_buf[h + off] = @intCast(h);
                v_buf[h + off] = val;
            }
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k_buf } };
        cols[1].col = .{ .f64 = .{ .values = v_buf } };
        try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const inputs = [_]types.Input{.{ .name = "uniform.parquet", .bytes = sink.buffer.items }};
    const order_keys = [_]expr_ast.OrderKey{.{ .column = 0, .descending = false }};
    const having_gt10: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .gt, .literal = .{ .number = "10" } } };

    for ([_]bool{ false, true }) |with_having| {
        const order: expr_ast.ResultOrder = .{
            .keys = &order_keys,
            .limit = 720,
            .having = if (with_having) &having_gt10 else null,
        };
        var first: ?[]u64 = null;
        for ([_]usize{ 1, 4, 16 }) |jobs| {
            // Whatever the budget, the coded incumbent answers: neither a headroom decline nor the last resort hands
            // a DOUBLE sum to the fold's different reduction tree.
            for ([_]usize{ 32 << 20, 512 << 20 }) |limit| {
                var budget: core_memory.SharedBudget = .{ .limit = limit };
                const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
                    .inputs = &inputs,
                    .aggregate = "sum(v) AS s",
                    .group_by = "k",
                    .parallelism = jobs,
                    .max_memory = budget.limit,
                    .ledger = &budget,
                    .result_order = order,
                });
                test_run_attempts.store(0, .monotonic);
                var res = try scan_execute.runMultiAggregate(gpa, a, args);
                defer freeResult(res);
                try testing.expect(!res.timings.core.paths.has(.direct_hash_fold));
                try testing.expectEqual(@as(usize, 0), test_run_attempts.load(.monotonic));
                try res.output.applyResultOrder(gpa, order);
                const bits = try a.alloc(u64, res.output.group_rows.?.len);
                for (res.output.group_rows.?, bits) |row, *b| b.* = @bitCast(row[1].f);
                if (first) |expected| try testing.expectEqualSlices(u64, expected, bits) else first = bits;
            }
        }
    }
}

test "W6/term(e): explainAggregate reports direct_hash_fold peak_bytes_estimate and reason" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    var small_cache = hw.test_x86_typical;
    small_cache.l2.bytes = 64 << 10;
    small_cache.l3.bytes = 64 << 10;
    hw.test_cpu = small_cache;

    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    const rg_rows: usize = 32768;
    const cols_def = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const k_buf = try a.alloc(i64, rg_rows);
    const v_buf = try a.alloc(i64, rg_rows);
    for (0..8) |ri| {
        for (0..rg_rows) |j| {
            const idx: u64 = @intCast(ri * rg_rows + j);
            k_buf[j] = @bitCast(idx *% 1000003);
            v_buf[j] = @intCast((idx % 97) + 1);
        }
        var cols = cols_def;
        cols[0].col = .{ .i64 = .{ .values = k_buf } };
        cols[1].col = .{ .i64 = .{ .values = v_buf } };
        try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
    }
    _ = try file.finish(&cols_def);
    const inputs = [_]types.Input{.{ .name = "explain_fold.parquet", .bytes = sink.buffer.items }};
    const order_keys = [_]expr_ast.OrderKey{.{ .column = 1, .descending = true }};

    const big = try @import("test_support.zig").explainAgg(gpa, a, .{
        .inputs = &inputs,
        .aggregate = "sum(v) AS s",
        .group_by = "k",
        .parallelism = 4,
        .max_memory = 512 << 20,
        .result_order = .{ .keys = &order_keys, .limit = 20 },
    });
    const f_big = big.direct_hash_fold orelse return error.TestUnexpectedResult;
    try testing.expect(f_big.admitted);
    try testing.expect(f_big.peak_bytes_estimate > 0);
    try testing.expect(f_big.workers >= 1);

    const tight = try @import("test_support.zig").explainAgg(gpa, a, .{
        .inputs = &inputs,
        .aggregate = "sum(v) AS s",
        .group_by = "k",
        .parallelism = 4,
        .max_memory = 8 << 20,
        .result_order = .{ .keys = &order_keys, .limit = 20 },
    });
    const f_tight = tight.direct_hash_fold orelse return error.TestUnexpectedResult;
    try testing.expect(!f_tight.admitted);
    try testing.expectEqual(.insufficient_headroom, f_tight.reason);
    try testing.expect(f_tight.peak_bytes_estimate > 0);
}

test "P1 fix: explainAggregate shares route order with execution for wide strings and top-k COUNT" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    var small_cache = hw.test_x86_typical;
    small_cache.l2.bytes = 64 << 10;
    small_cache.l3.bytes = 64 << 10;
    hw.test_cpu = small_cache;

    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // 1. Wide 40B string GROUP BY with unique keys: the shared string table owns it before the fold is asked, at any
    // budget, so explain reports that owner and no fold decision.
    const rg_rows: usize = 32768;
    const n_rgs: usize = 16;
    var str_sink: streaming.MemorySink = .{ .arena = a };
    var str_file = try consumer.AggregateFile.init(a, str_sink.sink());
    defer str_file.deinit();
    const s_vals = try a.alloc([]const u8, rg_rows);
    const v_vals = try a.alloc(i64, rg_rows);
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx = ri * rg_rows + j;
            s_vals[j] = try std.fmt.allocPrint(a, "ssssssssssssssssssssssssssssss-{d:0>9}", .{idx});
            v_vals[j] = @intCast((idx % 241) + 1);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = s_vals } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v_vals } } },
        };
        try str_file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{ .parquet_version = .v1 });
    }
    _ = try str_file.finish(&[_]expr_agg.OutputCol{
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    });
    const str_inputs = [_]types.Input{.{ .name = "glarge_explain.parquet", .bytes = str_sink.buffer.items }};
    const str_order = [_]expr_ast.OrderKey{
        .{ .column = 1, .descending = true },
        .{ .column = 0, .descending = false },
    };

    for ([_]usize{ 512 << 20, 32 << 20 }) |limit| {
        const owned = try @import("test_support.zig").explainAgg(gpa, a, .{
            .inputs = &str_inputs,
            .aggregate = "count(*) AS c, sum(v) AS n",
            .group_by = "s",
            .parallelism = 4,
            .max_memory = limit,
            .min_bytes_per_worker = 1,
            .result_order = .{ .keys = &str_order, .limit = 20 },
        });
        try testing.expect(owned.direct_hash_fold == null);
        try testing.expect(owned.record_path != null);
        try testing.expectEqual(@as(@TypeOf(owned.record_path.?.layout), .shared_string_table), owned.record_path.?.layout);
        try testing.expectEqualStrings("shared_string_table", owned.strategyName());
    }

    // 2. High-NDV INT64 COUNT top-20 with tiebreak (incumbent sketch, the generic hash route): direct_hash_fold admits,
    // so strategyName must report direct_hash_fold rather than sketch.
    var int_sink: streaming.MemorySink = .{ .arena = a };
    var int_file = try consumer.AggregateFile.init(a, int_sink.sink());
    defer int_file.deinit();
    const k_vals = try a.alloc(i64, rg_rows);
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx: u64 = @intCast(ri * rg_rows + j);
            k_vals[j] = @bitCast(idx *% 1000003);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k_vals } } },
        };
        try int_file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{});
    }
    _ = try int_file.finish(&[_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    });
    const int_inputs = [_]types.Input{.{ .name = "count_top20_explain.parquet", .bytes = int_sink.buffer.items }};
    const int_order = [_]expr_ast.OrderKey{
        .{ .column = 1, .descending = true },
        .{ .column = 0, .descending = false },
    };
    const int_admitted = try @import("test_support.zig").explainAgg(gpa, a, .{
        .inputs = &int_inputs,
        .aggregate = "count(*) AS c",
        .group_by = "k",
        .parallelism = 4,
        .max_memory = 512 << 20,
        .min_bytes_per_worker = 1,
        .sketch_topk = .{},
        .result_order = .{ .keys = &int_order, .limit = 20 },
    });
    try testing.expect(int_admitted.direct_hash_fold != null);
    try testing.expect(int_admitted.direct_hash_fold.?.admitted);
    try testing.expectEqual(@as(@TypeOf(int_admitted.plan.dispatch.strategy), .sketch), int_admitted.plan.dispatch.strategy);
    try testing.expectEqualStrings("direct_hash_fold", int_admitted.strategyName());

    // 3. With two aggregates beside the count the sketch keeps it: it computes them for the winners alone, where the
    // fold computes them for every group. Filtered, it has no such saving and goes to the fold.
    const payload = try @import("test_support.zig").explainAgg(gpa, a, .{
        .inputs = &int_inputs,
        .aggregate = "count(*) AS c, max(k) AS m, min(k) AS n",
        .group_by = "k",
        .parallelism = 4,
        .max_memory = 512 << 20,
        .min_bytes_per_worker = 1,
        .sketch_topk = .{},
        .result_order = .{ .keys = &int_order, .limit = 20 },
    });
    try testing.expectEqualStrings("sketch", payload.strategyName());
    const filtered = try @import("test_support.zig").explainAgg(gpa, a, .{
        .inputs = &int_inputs,
        .aggregate = "count(*) AS c, max(k) AS m, min(k) AS n",
        .group_by = "k",
        .filter = "k >= 0",
        .parallelism = 4,
        .max_memory = 512 << 20,
        .min_bytes_per_worker = 1,
        .sketch_topk = .{},
        .result_order = .{ .keys = &int_order, .limit = 20 },
    });
    try testing.expectEqualStrings("direct_hash_fold", filtered.strategyName());
}

test "P1 fix: query allows at most one estimate restart across direct_hash_fold and shared_string_table" {
    const owner_strings = @import("owner_strings.zig");
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    var small_cache = hw.test_x86_typical;
    small_cache.l2.bytes = 64 << 10;
    small_cache.l3.bytes = 64 << 10;
    hw.test_cpu = small_cache;

    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("../writer/streaming.zig");

    // Skewed PLAIN string fixture matching glarge_skew: first 4096 rows of RG0 repeat 128 short keys
    // so sampleFirstRg admits parallel direct_hash_fold, while the remaining rows are unique 40B keys.
    const rg_rows: usize = 32768;
    const n_rgs: usize = 16;
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const s_vals = try a.alloc([]const u8, rg_rows);
    const v_vals = try a.alloc(i64, rg_rows);
    for (0..n_rgs) |ri| {
        for (0..rg_rows) |j| {
            const idx = ri * rg_rows + j;
            s_vals[j] = if (idx < 4096)
                try std.fmt.allocPrint(a, "{d}", .{idx % 128})
            else
                try std.fmt.allocPrint(a, "ssssssssssssssssssssssssssssss-{d:0>9}", .{idx});
            v_vals[j] = @intCast((idx % 241) + 1);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = s_vals } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v_vals } } },
        };
        try file.append(&cols, rg_rows, .UNCOMPRESSED, .{}, .{ .parquet_version = .v1 });
    }
    _ = try file.finish(&[_]expr_agg.OutputCol{
        .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    });
    const inputs = [_]types.Input{.{ .name = "skew_p1.parquet", .bytes = sink.buffer.items }};
    const order = [_]expr_ast.OrderKey{
        .{ .column = 1, .descending = true },
        .{ .column = 0, .descending = false },
    };

    // Reverse end-to-end order (shared_string_table -> direct_hash_fold) at 48M / 56M with small_cache:
    // parallel direct_hash_fold declines headroom, so shared_strings runs first, overruns parallel -> takes
    // the query's 1 estimate restart -> direct_hash_fold starts serially with fw=1 (and at 48M falls through
    // to shared_strings with sw=1, restarts=1).
    var saw_order2_reverse = false;
    for ([_]usize{ 56 << 20, 48 << 20 }) |lim| {
        var budget: core_memory.SharedBudget = .{ .limit = lim };
        scan_execute.test_estimate_restarts.store(0, .monotonic);
        test_run_attempts.store(0, .monotonic);
        test_last_workers.store(0, .monotonic);
        owner_strings.test_run_calls.store(0, .monotonic);
        owner_strings.test_last_workers.store(0, .monotonic);
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(v) AS n",
            .group_by = "s",
            .parallelism = 4,
            .max_memory = lim,
            .min_bytes_per_worker = 1,
            .ledger = &budget,
            .result_order = .{ .keys = &order, .limit = 20 },
        });
        if (scan_execute.runMultiAggregate(gpa, a, args)) |res| {
            freeResult(res);
            budget.release(budget.used.load(.monotonic));
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
        }
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        const restarts = scan_execute.test_estimate_restarts.load(.monotonic);
        const attempts = test_run_attempts.load(.monotonic);
        const str_calls = owner_strings.test_run_calls.load(.monotonic);
        try testing.expectEqual(@as(usize, 1), restarts);
        try testing.expectEqual(@as(usize, 1), attempts);
        try testing.expectEqual(@as(usize, 1), test_last_workers.load(.monotonic));
        if (str_calls >= 2) {
            try testing.expectEqual(@as(usize, 2), str_calls);
            try testing.expectEqual(@as(usize, 1), owner_strings.test_last_workers.load(.monotonic));
            saw_order2_reverse = true;
        }
    }
    try testing.expect(saw_order2_reverse);

    // The same order on exact 1M-row glarge_skew geometry at 96M -j4: shared_strings runs parallel (4w), restarts
    // serially (1w, restarts=1) and overruns again, and direct_hash_fold gets one serial attempt (1w) without a second
    // estimate restart.
    {
        hw.test_cpu = hw.test_x86_typical;
        var o1_arena = std.heap.ArenaAllocator.init(gpa);
        defer o1_arena.deinit();
        const o1a = o1_arena.allocator();
        const o1_rg_rows: usize = 65536;
        const o1_rgs: usize = 16;
        var o1_sink: streaming.MemorySink = .{ .arena = o1a };
        var o1_file = try consumer.AggregateFile.init(o1a, o1_sink.sink());
        defer o1_file.deinit();
        const o1_s = try o1a.alloc([]const u8, o1_rg_rows);
        const o1_v = try o1a.alloc(i64, o1_rg_rows);
        for (0..o1_rgs) |ri| {
            for (0..o1_rg_rows) |j| {
                const idx = ri * o1_rg_rows + j;
                o1_s[j] = if (idx < 4096)
                    try std.fmt.allocPrint(o1a, "{d}", .{idx % 128})
                else
                    try std.fmt.allocPrint(o1a, "ssssssssssssssssssssssssssssss-{d:0>9}", .{idx});
                o1_v[j] = @intCast(idx % 241);
            }
            const o1_cols = [_]expr_agg.OutputCol{
                .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = o1_s } } },
                .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = o1_v } } },
            };
            try o1_file.append(&o1_cols, o1_rg_rows, .UNCOMPRESSED, .{}, .{ .parquet_version = .v1 });
        }
        _ = try o1_file.finish(&[_]expr_agg.OutputCol{
            .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = &.{} } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        });
        const o1_inputs = [_]types.Input{.{ .name = "glarge_skew_1m.parquet", .bytes = o1_sink.buffer.items }};
        var o1_budget: core_memory.SharedBudget = .{ .limit = 100_663_296 };
        scan_execute.test_estimate_restarts.store(0, .monotonic);
        test_run_attempts.store(0, .monotonic);
        test_last_workers.store(0, .monotonic);
        owner_strings.test_run_calls.store(0, .monotonic);
        owner_strings.test_last_workers.store(0, .monotonic);
        try testing.expectError(error.ExceededMemoryBudget, @import("test_support.zig").runAgg(gpa, o1a, .{
            .inputs = &o1_inputs,
            .aggregate = "count(*) AS c, sum(v) AS n",
            .group_by = "s",
            .parallelism = 4,
            .max_memory = 100_663_296,
            .min_bytes_per_worker = 1,
            .ledger = &o1_budget,
            .result_order = .{ .keys = &order, .limit = 20 },
        }));
        try testing.expectEqual(@as(usize, 0), o1_budget.used.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), scan_execute.test_estimate_restarts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_last_workers.load(.monotonic));
        try testing.expectEqual(@as(usize, 2), owner_strings.test_run_calls.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), owner_strings.test_last_workers.load(.monotonic));
        hw.test_cpu = small_cache;
    }

    // Order 2 & `estimate_serial` propagation:
    // (a) When `estimate_serial = true`, direct_hash_fold both plans and executes with 1 worker at `-j 4`,
    // and never inserts `.direct_fold_serial` or takes an estimate restart on overrun.
    {
        var ok_budget: core_memory.SharedBudget = .{ .limit = 160 << 20 };
        scan_execute.test_estimate_restarts.store(0, .monotonic);
        test_run_attempts.store(0, .monotonic);
        test_last_workers.store(0, .monotonic);
        const res = try @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(v) AS n",
            .group_by = "s",
            .parallelism = 4,
            .max_memory = 160 << 20,
            .min_bytes_per_worker = 1,
            .estimate_serial = true,
            .direct_hash_fold = .force,
            .ledger = &ok_budget,
            .result_order = .{ .keys = &order, .limit = 20 },
        });
        freeResult(res);
        ok_budget.release(ok_budget.used.load(.monotonic));
        try testing.expectEqual(@as(usize, 0), scan_execute.test_estimate_restarts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_last_workers.load(.monotonic));
    }
    {
        // Tight overrun with `estimate_serial = true` must refuse without taking an estimate restart.
        var tight_budget: core_memory.SharedBudget = .{ .limit = 12 << 20 };
        scan_execute.test_estimate_restarts.store(0, .monotonic);
        test_run_attempts.store(0, .monotonic);
        test_last_workers.store(0, .monotonic);
        owner_strings.test_run_calls.store(0, .monotonic);
        const res = @import("test_support.zig").runAgg(gpa, a, .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, sum(v) AS n",
            .group_by = "s",
            .parallelism = 4,
            .max_memory = 12 << 20,
            .min_bytes_per_worker = 1,
            .estimate_serial = true,
            .direct_hash_fold = .force,
            .ledger = &tight_budget,
            .result_order = .{ .keys = &order, .limit = 20 },
        });
        if (res) |ok| {
            freeResult(ok);
            tight_budget.release(tight_budget.used.load(.monotonic));
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
        }
        try testing.expectEqual(@as(usize, 0), scan_execute.test_estimate_restarts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_run_attempts.load(.monotonic));
        try testing.expectEqual(@as(usize, 1), test_last_workers.load(.monotonic));
        if (owner_strings.test_run_calls.load(.monotonic) > 0) {
            try testing.expectEqual(@as(usize, 1), owner_strings.test_last_workers.load(.monotonic));
        }
    }

    // (b) Reverse end-to-end query order starting in `shared_string_table` (scalar count(DISTINCT s),
    // which the shared-strings owner tries before the fold): over tight budgets at `-j 4`, at most 1 estimate restart fires.
    var saw_strings_serial_restart = false;
    for ([_]usize{ 56 << 20, 48 << 20, 40 << 20, 32 << 20, 24 << 20, 18 << 20 }) |lim| {
        var budget: core_memory.SharedBudget = .{ .limit = lim };
        scan_execute.test_estimate_restarts.store(0, .monotonic);
        owner_strings.test_run_calls.store(0, .monotonic);
        owner_strings.test_last_workers.store(0, .monotonic);
        const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, a, .{
            .inputs = &inputs,
            .aggregate = "count(DISTINCT s) AS d",
            .parallelism = 4,
            .max_memory = lim,
            .min_bytes_per_worker = 1,
            .ledger = &budget,
        });
        if (scan_execute.runMultiAggregate(gpa, a, args)) |res| {
            freeResult(res);
            budget.release(budget.used.load(.monotonic));
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
        }
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        const restarts = scan_execute.test_estimate_restarts.load(.monotonic);
        try testing.expect(restarts <= 1);
        if (restarts == 1) {
            saw_strings_serial_restart = true;
            try testing.expectEqual(@as(usize, 2), owner_strings.test_run_calls.load(.monotonic));
            try testing.expectEqual(@as(usize, 1), owner_strings.test_last_workers.load(.monotonic));
        }
    }
    try testing.expect(saw_strings_serial_restart);
}

test "direct_hash_fold: group-count local table sizing and 10x mis-estimate parity" {
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = .{}; // default x86_64 1 MiB L2/worker => L2/4 = 256 KiB

    // Small/null/over-cap estimates stay at L2/4 (4096 int, 2048 str); medium estimates (10K) promote to 16384.
    const int_entry = @sizeOf(Spec(.int).Entry);
    const str_entry = @sizeOf(Spec(.str).Entry);
    try testing.expectEqual(@as(usize, 4096), cachedLocalCap(int_entry, max_slab_bytes, null));
    try testing.expectEqual(@as(usize, 4096), cachedLocalCap(int_entry, max_slab_bytes, 64));
    try testing.expectEqual(@as(usize, 4096), cachedLocalCap(int_entry, max_slab_bytes, 3072));
    try testing.expectEqual(@as(usize, 16384), cachedLocalCap(int_entry, max_slab_bytes, 10_000));
    try testing.expectEqual(@as(usize, 16384), cachedLocalCap(int_entry, max_slab_bytes, 12_288));
    try testing.expectEqual(@as(usize, 4096), cachedLocalCap(int_entry, max_slab_bytes, 12_289));
    try testing.expectEqual(@as(usize, 2048), cachedLocalCap(str_entry, max_slab_bytes, 1536));
    try testing.expectEqual(@as(usize, 16384), cachedLocalCap(str_entry, max_slab_bytes, 10_000));
    try testing.expectEqual(@as(usize, 2048), cachedLocalCap(str_entry, max_slab_bytes, 12_289));
    // Tight slab cap or F64 stays bounded.
    try testing.expectEqual(@as(usize, 2048), cachedLocalCap(str_entry, slab_bytes, 10_000));
    try testing.expectEqual(@as(usize, canonical_local_cap), Spec(.f64).localCap(max_slab_bytes, 10_000));

    // localCapEstimate prefers complete union estimate, then bounded upper_bound, else widest_dict.
    try testing.expectEqual(@as(?u64, null), localCapEstimate(null));
    try testing.expectEqual(@as(?u64, 9_500), localCapEstimate(.{ .estimate = 9_500, .hi = 50_000, .widest_dict = 50_000 }));
    try testing.expectEqual(@as(?u64, 10_000), localCapEstimate(.{ .confidence = .upper_bound, .hi = 10_000, .widest_dict = 20_000 }));
    try testing.expectEqual(@as(?u64, 10_000), localCapEstimate(.{ .confidence = .upper_bound, .hi = 3_700_000, .widest_dict = 10_000 }));
    try testing.expectEqual(@as(?u64, null), localCapEstimate(.{ .confidence = .unknown, .hi = 10_000_000, .widest_dict = null }));

    // 10x under-estimate (est=1K) and 10x over-estimate (est=100K) match null baseline on exact results.
    const a = testing.allocator;
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/full_match.parquet", a);
    defer a.free(bytes);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const inputs = [_]types.Input{.{ .name = "full_match.parquet", .bytes = bytes }};
    var meta = try metadata.open(aa, bytes);
    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(aa, "count(*) AS c, sum(x) AS s", &meta, null);
    const key_items = try expr_parser.parseGroupByOf(aa, "n", &meta, null, &.{});
    const keys = [_]expr_ast.Expr{key_items[0].expr};
    const agg_sources = try aa.alloc(?schema.SchemaElement, calls.len);
    for (calls, agg_sources) |c, *src| src.* = if (c.arg) |arg| if (arg == .col_ref) leafSchemaElem(&meta, arg.col_ref.col_idx) else null else null;
    const outputs = try aa.alloc(BoundOutputColumn, 1 + calls.len);
    outputs[0] = .{ .source = .{ .key = 0 }, .name = "n" };
    for (calls, 0..) |c, ci| outputs[1 + ci] = .{ .source = .{ .agg = ci }, .name = c.alias };
    const args = try @import("test_support.zig").makeArgsGpa(testing.allocator, arena.allocator(), .{ .inputs = &inputs, .aggregate = "count(*) AS c, sum(x) AS s", .group_by = "n", .max_memory = 1 << 30, .direct_hash_fold = .force });
    const plan: agg_plan.Plan = try .init(aa, .{ .filter = null, .calls = calls, .group_keys = &keys }, &.{meta}, .fromFlags(false, false));
    const work = try aa.alloc(WorkItem, meta.row_groups.items.len);
    for (work, 0..) |*w, ri| w.* = .{ .file = 0, .rg = @intCast(ri), .agg_start = 0, .agg_len = calls.len, .columns = plan.columns, .accumulators = &.{} };
    const base_res = (try run(a, aa, args, &.{meta}, &plan, work, calls, agg_sources, &keys, outputs, 2, null, .{}, .{})).?;
    defer freeResult(base_res);
    for ([_]?u64{ 1_000, 100_000 }) |wrong_est| {
        const res = (try run(a, aa, args, &.{meta}, &plan, work, calls, agg_sources, &keys, outputs, 2, wrong_est, .{}, .{})).?;
        defer freeResult(res);
        try expectSameAnswer(base_res, res);
    }
}
