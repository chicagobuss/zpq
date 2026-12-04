//! Production adaptive direct hash-group fold (G2): folds decoded rows directly from ungathered
//! `SelectedBatch` callbacks into L1/L2-resident open-addressed hash tables, flushes partial-group
//! chunks into per-worker radix partitions backed by fixed-size ledger-charged slabs, folds each
//! partition in parallel inside L2 cache, and pushes small LIMIT top-K heaps down to Phase 2.
//!
//! Zero K1/K2 byte records, zero `gatherRows` batch copying, and zero multi-million-row `AggValue`
//! slab materialization when `LIMIT` is bounded.
//!
//! Planner entry contract (`selectForAuto`):
//! - Existing eligible `dense_fold`, `coded_group_by`, `ordered_parts`, `owner_groups`, and join
//!   coded-dictionary paths have priority by default.
//! - Direct hash overrides the incumbent only in a prequalified high-cardinality / skewed region
//!   with measured end-to-end win over that actual incumbent and sufficient query-ledger headroom
//!   for worker tables, partitions, live partials, and Phase 2 merge peak.
//! - Grouped DOUBLE `SUM`/`AVG` (`direct_hash_fold_f64`) uses Neumaier compensated binary64
//!   summation over deterministic `(work_item, sub)` partition chunk ordering, guaranteeing bit-exact
//!   determinism across repeats and `-j` worker counts for a given memory setting and route.

const std = @import("std");
const builtin = @import("builtin");
const nowMonoNs = @import("../../clock.zig").monoNs;
const profile = @import("../../profile.zig");
const hw = @import("../hw.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const consumer = @import("../consumer.zig");
const membership = @import("../filter/membership.zig");
const agg_plan = @import("../agg_plan.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
const eval = @import("../filter/eval.zig");
const join_lookup = @import("../join/lookup.zig");
const spawn_util = @import("../spawn.zig");
const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const types = @import("types.zig");
const MultiAggArgs = types.MultiAggArgs;
const WorkItem = types.WorkItem;
const BoundOutputColumn = types.BoundOutputColumn;
const GroupColType = types.GroupColType;
const plan_types = @import("plan_types.zig");
const ScanPlan = plan_types.ScanPlan;
const record_workers = @import("record_workers.zig");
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
const contracts = @import("../expr/aggregate/contracts.zig");
const ndv = @import("../ndv.zig");

const max_keys = 4;
const max_calls = 8;
const max_fast_lanes = 2;
const max_parts = 512;
const min_parts = 64;
const local_slots_len = 4096;
const local_cap = 2048;
const merge_init_slots = 32768;
const max_pushdown_keep = 4096;
const fast_row_limit: u64 = 1 << 31;
const null_key_bit: u32 = 1 << 31;
const ord_mask: u32 = null_key_bit - 1;
const slab_bytes: usize = 64 << 10;

pub const LaneOp = enum {
    count_star,
    count_val,
    sum_i,
    avg_i,
    sum_f,
    avg_f,
    min_i,
    max_i,
    min_f,
    max_f,
};

pub const KeyMeta = struct {
    col: expr_ast.ColRef,
    nullable: bool,
};

pub const CallMeta = struct {
    op: LaneOp,
    col: ?expr_ast.ColRef,
    nullable: bool,
    /// Index into fast payload lanes (`0..1`) for `FastEntry`, or `call_idx` for `WideEntry`.
    fast_lane: u8 = 0xff,
};

pub const Layout = struct {
    keys: []const KeyMeta,
    calls: []const CallMeta,
    key_stride_fixed: u8,
    rows: usize,
    fast_mode: FastMode,
    fast_lanes: u8,
    fast_lane_cols: [max_fast_lanes]expr_ast.ColRef,
    f64_col: ?expr_ast.ColRef = null,
    keep_limit: ?usize,
};

pub const FastMode = enum {
    none,
    one_u64,
    two_i32,
    one_u64_f64,
    two_i32_f64,

    pub inline fn isFloatFast(m: FastMode) bool {
        return m == .one_u64_f64 or m == .two_i32_f64;
    }
};

const TableKind = enum { fast_int, fast_f64, wide };

fn isColumnNullable(metas: []const schema.FileMetaData, col_idx: usize) ?bool {
    var nullable = false;
    var walk: schema.LeafIterator = undefined;
    for (metas) |*m| {
        const leaf = m.leafAt(col_idx, &walk) orelse return null;
        if (leaf.max_rep != 0) return null;
        if (leaf.max_def != 0) nullable = true;
    }
    return nullable;
}

/// Admit queries whose fixed-width numeric keys and aggregates can be folded directly from decoded batches.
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
    if (work.len == 0 or args.start_reads != null or args.result_order.repeat != null) return null;
    if (args.result_order.having != null or args.result_order.post or args.result_order.hidden.len != 0) return null;
    // Group-joins fold inside `GroupJoin` and overwrite `group_rows`; decline cleanly so `GroupJoin` answers once.
    if (join_lookup.ofFilter(plan.query.filter)) |j| if (j.group != null) return null;
    for (args.inputs) |in| if (in.gate != null or !in.rescannable()) return null;
    for (work) |item| if (item.subgroup != null or item.position != null) return null;

    var tally: position_counts.Tally = .{};
    for (work) |item| {
        if (!tally.add(metas[item.file].row_groups.items[item.rg].num_rows)) return null;
    }

    const keys = keys_opt orelse return null;
    if (keys.len == 0 or keys.len > max_keys) return null;
    const key_stride_fixed = expr_agg.fixedGroupStride(keys) orelse return null;
    if (calls.len > max_calls) return null;

    const outputs = outputs_opt orelse return null;
    for (outputs) |out| if (out.derived != null) return null;
    var keep_limit: ?usize = null;
    if (args.result_order.limit) |lim| {
        const keep_u64 = args.result_order.offset +| lim;
        if (args.result_order.keys.len > 0 and keep_u64 <= max_pushdown_keep) {
            for (args.result_order.keys) |ok| if (ok.column >= outputs.len) return null;
            keep_limit = @intCast(keep_u64);
        }
    }

    const key_metas = try arena.alloc(KeyMeta, keys.len);
    var any_nullable = false;
    for (keys, key_metas) |k, *km| {
        if (k != .col_ref) return null;
        const c = k.col_ref;
        switch (c.expr_type) {
            .i64, .f64 => {},
            .str, .dec => return null,
        }
        switch (c.physical_type) {
            .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN => {},
            else => return null,
        }
        const nullable = isColumnNullable(metas, c.col_idx) orelse return null;
        if (nullable) any_nullable = true;
        km.* = .{ .col = c, .nullable = nullable };
    }

    const call_metas = try arena.alloc(CallMeta, calls.len);
    var fast_lanes: u8 = 0;
    var fast_lane_cols: [max_fast_lanes]expr_ast.ColRef = undefined;
    var has_f64_agg = false;
    var f64_col_opt: ?expr_ast.ColRef = null;
    const rows_fit_fast = tally.rows < fast_row_limit;
    var f64_fast_ok = rows_fit_fast and (key_metas.len == 1 or
        (key_metas.len == 2 and !key_metas[0].nullable and !key_metas[1].nullable and
            key_metas[0].col.physical_type == .INT32 and key_metas[1].col.physical_type == .INT32));
    var fast_ok = !any_nullable and rows_fit_fast;
    if (fast_ok) {
        if (key_metas.len == 1) {
            fast_ok = true;
        } else if (key_metas.len == 2 and
            key_metas[0].col.physical_type == .INT32 and key_metas[1].col.physical_type == .INT32)
        {
            fast_ok = true;
        } else {
            fast_ok = false;
        }
    }

    for (calls, call_metas) |call, *cm| {
        if (call.where != null or call.state or call.func.extended() or call.func == .count_distinct or
            call.offset != 0 or call.as_date) return null;
        const arg = call.arg orelse {
            if (call.func != .count) return null;
            cm.* = .{ .op = .count_star, .col = null, .nullable = false };
            continue;
        };
        if (arg != .col_ref) return null;
        const c = arg.col_ref;
        const nullable = isColumnNullable(metas, c.col_idx) orelse return null;
        if (nullable) any_nullable = true;
        const op: LaneOp = switch (call.func) {
            .count => .count_val,
            .sum => if (call.result == .i64)
                .sum_i
            else if (call.result == .f64 and c.expr_type == .f64 and
                (c.physical_type == .DOUBLE or c.physical_type == .FLOAT))
                .sum_f
            else
                return null,
            .avg => if (c.expr_type == .i64)
                .avg_i
            else if (c.expr_type == .f64 and
                (c.physical_type == .DOUBLE or c.physical_type == .FLOAT))
                .avg_f
            else
                return null,
            .min => if (c.expr_type == .i64) .min_i else if (c.expr_type == .f64) .min_f else return null,
            .max => if (c.expr_type == .i64) .max_i else if (c.expr_type == .f64) .max_f else return null,
            else => return null,
        };
        if (op != .count_val) switch (c.physical_type) {
            .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN => {},
            else => return null,
        };

        if (op == .sum_f or op == .avg_f) {
            has_f64_agg = true;
            if (f64_col_opt) |prev| {
                if (prev.col_idx != c.col_idx) f64_fast_ok = false;
            } else {
                f64_col_opt = c;
            }
        } else if (op == .count_val) {
            if (c.expr_type != .f64 or (c.physical_type != .DOUBLE and c.physical_type != .FLOAT)) {
                f64_fast_ok = false;
            } else if (f64_col_opt) |prev| {
                if (prev.col_idx != c.col_idx) f64_fast_ok = false;
            } else {
                f64_col_opt = c;
            }
        } else {
            f64_fast_ok = false;
        }

        var lane_idx: u8 = 0xff;
        if (fast_ok) {
            if (nullable) {
                fast_ok = false;
            } else if (op == .count_val) {
                // Non-null count shares the single u32 group count.
            } else if ((op == .sum_i or op == .avg_i) and c.physical_type == .INT32) {
                var found: ?u8 = null;
                for (0..fast_lanes) |li| {
                    if (fast_lane_cols[li].col_idx == c.col_idx and
                        fast_lane_cols[li].unsigned_32 == c.unsigned_32)
                    {
                        found = @intCast(li);
                        break;
                    }
                }
                if (found) |li| {
                    lane_idx = li;
                } else if (fast_lanes < max_fast_lanes) {
                    lane_idx = fast_lanes;
                    fast_lane_cols[fast_lanes] = c;
                    fast_lanes += 1;
                } else {
                    fast_ok = false;
                }
            } else {
                fast_ok = false;
            }
        }
        cm.* = .{ .op = op, .col = c, .nullable = nullable, .fast_lane = lane_idx };
    }

    if (has_f64_agg and (!f64_fast_ok or f64_col_opt == null)) return null;

    const fast_mode: FastMode = if (has_f64_agg)
        (if (key_metas.len == 1) .one_u64_f64 else .two_i32_f64)
    else if (!fast_ok)
        .none
    else if (key_metas.len == 1)
        .one_u64
    else
        .two_i32;

    return .{
        .keys = key_metas,
        .calls = call_metas,
        .key_stride_fixed = key_stride_fixed,
        .rows = tally.rows,
        .fast_mode = fast_mode,
        .fast_lanes = fast_lanes,
        .fast_lane_cols = fast_lane_cols,
        .f64_col = if (has_f64_agg) f64_col_opt else null,
        .keep_limit = keep_limit,
    };
}

/// True when `direct_hash_fold` covers this grouped shape with equivalent semantics (superseding K2 byte-record
/// scatter/fold for fixed-width numeric keys without string/DECIMAL/multi-float/HAVING/offset).
pub fn coversK2Shape(
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
) !bool {
    return (try admit(arena, args, metas, plan, work, calls, keys_opt, outputs_opt)) != null;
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

inline fn hashWide(keys: []const u64, null_mask: u8) u64 {
    var h: u64 = mix64(@as(u64, null_mask) ^ 0x9e3779b97f4a7c15);
    for (keys) |k| h = mix64(h ^ k);
    return h;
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

/// Neumaier compensated f64 accumulator: deterministic under fixed work-item + sub-chunk order
/// across arbitrary `-j` worker counts while mitigating catastrophic cancellation.
pub const F64Sum = extern struct {
    sum: f64 = 0.0,
    comp: f64 = 0.0,

    pub inline fn add(self: *F64Sum, v: f64) void {
        if (std.math.isFinite(self.sum) and std.math.isFinite(v)) {
            const t = self.sum + v;
            if (!std.math.isFinite(t)) {
                self.sum = t;
                self.comp = 0.0;
                return;
            }
            if (@abs(self.sum) >= @abs(v)) {
                self.comp += (self.sum - t) + v;
            } else {
                self.comp += (v - t) + self.sum;
            }
            self.sum = t;
            return;
        }
        self.sum = self.sum + v;
        self.comp = 0.0;
    }

    pub inline fn merge(dst: *F64Sum, src: F64Sum) void {
        dst.add(src.sum);
        if (src.comp != 0.0) dst.add(src.comp);
    }

    pub inline fn result(self: F64Sum) f64 {
        if (!std.math.isFinite(self.sum) or self.comp == 0.0) return self.sum;
        return self.sum + self.comp;
    }
};

const FastEntry = extern struct {
    key: u64,
    first: u32,
    count: u32,
    lane0: i64,
    lane1: i64,
};

const FastF64Entry = extern struct {
    key: u64,
    first_and_null: u32,
    count: u32,
    agg_count: u32,
    _pad: u32 = 0,
    fsum: F64Sum,

    inline fn first(self: FastF64Entry) u32 {
        return self.first_and_null & ord_mask;
    }

    inline fn isNull(self: FastF64Entry) bool {
        return (self.first_and_null & null_key_bit) != 0;
    }

    inline fn packFirstNull(ord: u32, key_is_null: bool) u32 {
        return ord | (if (key_is_null) null_key_bit else 0);
    }
};

comptime {
    std.debug.assert(@sizeOf(FastEntry) == 32);
    std.debug.assert(@sizeOf(FastF64Entry) == 40);
}

const WideEntry = struct {
    keys: [max_keys]u64 = @splat(0),
    null_mask: u8 = 0,
    agg_present: u8 = 0,
    first: u64 = std.math.maxInt(u64),
    count: u64 = 0,
    agg_counts: [max_calls]u64 = @splat(0),
    vals: [max_calls]i128 = @splat(0),
};

/// Fixed-size 64 KiB slab bump pool backed by a ledger-charged allocator: eliminates `ArenaAllocator`'s 1.5x
/// geometric overshoot so live ledger usage tracks physical partial-chunk storage within one slab per worker.
const SlabPool = struct {
    child: std.mem.Allocator,
    slabs: std.ArrayList([]align(16) u8) = .empty,
    cur: []align(16) u8 = &.{},
    pos: usize = 0,

    fn init(child: std.mem.Allocator) SlabPool {
        return .{ .child = child };
    }

    fn deinit(self: *SlabPool) void {
        for (self.slabs.items) |s| self.child.free(s);
        self.slabs.deinit(self.child);
        self.cur = &.{};
        self.pos = 0;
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
        const need = @max(slab_bytes, size);
        const slab = try self.child.alignedAlloc(u8, .@"16", need);
        errdefer self.child.free(slab);
        try self.slabs.append(self.child, slab);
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
        const need = @max(slab_bytes, bytes);
        const slab = try self.child.alignedAlloc(u8, .@"16", need);
        errdefer self.child.free(slab);
        try self.slabs.append(self.child, slab);
        if (bytes < slab_bytes) {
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

const FastChunks = ChunkList(FastEntry, 128);
const WideChunks = ChunkList(WideEntry, 32);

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

const FastF64Chunks = OrderedChunkList(FastF64Entry, 64);

const WorkerState = struct {
    pool: SlabPool,
    fast_parts: []FastChunks = &.{},
    f64_parts: []FastF64Chunks = &.{},
    wide_parts: []WideChunks = &.{},
    local_slots: [local_slots_len]u32 = @splat(0),
    local_fast: []FastEntry = &.{},
    local_f64: []FastF64Entry = &.{},
    local_wide: []WideEntry = &.{},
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

    fn init(
        w: *WorkerState,
        child: std.mem.Allocator,
        n_parts: usize,
        kind: TableKind,
    ) !void {
        w.* = .{
            .pool = SlabPool.init(child),
            .part_shift = @intCast(@min(63, 64 - @as(usize, std.math.log2_int(usize, n_parts)))),
        };
        errdefer w.pool.deinit();
        switch (kind) {
            .fast_int => {
                w.fast_parts = try w.pool.allocSlice(FastChunks, n_parts);
                @memset(w.fast_parts, .{});
                w.local_fast = try w.pool.allocSlice(FastEntry, local_cap);
            },
            .fast_f64 => {
                w.f64_parts = try w.pool.allocSlice(FastF64Chunks, n_parts);
                @memset(w.f64_parts, .{});
                w.local_f64 = try w.pool.allocSlice(FastF64Entry, local_cap);
            },
            .wide => {
                w.wide_parts = try w.pool.allocSlice(WideChunks, n_parts);
                @memset(w.wide_parts, .{});
                w.local_wide = try w.pool.allocSlice(WideEntry, local_cap);
            },
        }
    }

    fn deinit(w: *WorkerState) void {
        w.pool.deinit();
    }

    fn flushFast(w: *WorkerState) !void {
        if (w.local_len == 0) return;
        w.partials_flushed += 1;
        w.entries_flushed += w.local_len;
        const mask = w.fast_parts.len - 1;
        for (w.local_fast[0..w.local_len]) |e| {
            const pid: usize = @intCast((mix64(e.key) >> w.part_shift) & mask);
            try w.fast_parts[pid].append(&w.pool, e);
        }
        // If local aggregation reduced rows by < 1.33x, bypass probing for the current high-cardinality stretch.
        if (w.rows_since_flush < w.local_len + (w.local_len >> 2)) {
            w.use_local = false;
            w.direct_rows = 0;
        }
        w.local_len = 0;
        w.rows_since_flush = 0;
        @memset(&w.local_slots, 0);
    }

    fn flushWide(w: *WorkerState, n_keys: usize) !void {
        if (w.local_len == 0) return;
        w.partials_flushed += 1;
        w.entries_flushed += w.local_len;
        const mask = w.wide_parts.len - 1;
        for (w.local_wide[0..w.local_len]) |e| {
            const pid: usize = @intCast((hashWide(e.keys[0..n_keys], e.null_mask) >> w.part_shift) & mask);
            try w.wide_parts[pid].append(&w.pool, e);
        }
        w.local_len = 0;
        w.rows_since_flush = 0;
        @memset(&w.local_slots, 0);
    }

    inline fn pushFastRow(w: *WorkerState, key: u64, ord: u32, l0: i64, l1: i64) !void {
        if (!w.use_local) {
            if (w.direct_rows == 0) w.partials_flushed += 1;
            w.direct_rows += 1;
            w.entries_flushed += 1;
            const pid: usize = @intCast((mix64(key) >> w.part_shift) & (w.fast_parts.len - 1));
            try w.fast_parts[pid].append(&w.pool, .{
                .key = key,
                .first = ord,
                .count = 1,
                .lane0 = l0,
                .lane1 = l1,
            });
            if (w.direct_rows >= 8192) {
                w.use_local = true;
                w.direct_rows = 0;
                w.rows_since_flush = 0;
            }
            return;
        }
        w.rows_since_flush += 1;
        const mask = local_slots_len - 1;
        const h = mix64(key);
        var slot: usize = @intCast(h & mask);
        while (true) {
            const cur = w.local_slots[slot];
            if (cur == 0) {
                if (w.local_len == local_cap) {
                    try w.flushFast();
                    slot = @intCast(h & mask);
                    continue;
                }
                const idx = w.local_len;
                w.local_fast[idx] = .{
                    .key = key,
                    .first = ord,
                    .count = 1,
                    .lane0 = l0,
                    .lane1 = l1,
                };
                w.local_slots[slot] = @intCast(idx + 1);
                w.local_len = idx + 1;
                return;
            }
            const e = &w.local_fast[cur - 1];
            if (e.key == key) {
                e.first = @min(e.first, ord);
                e.count += 1;
                e.lane0 += l0;
                e.lane1 += l1;
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn pushWideRow(
        w: *WorkerState,
        n_keys: usize,
        calls: []const CallMeta,
        candidate: WideEntry,
    ) !void {
        const mask = local_slots_len - 1;
        const h = hashWide(candidate.keys[0..n_keys], candidate.null_mask);
        var slot: usize = @intCast(h & mask);
        while (true) {
            const cur = w.local_slots[slot];
            if (cur == 0) {
                if (w.local_len == local_cap) {
                    try w.flushWide(n_keys);
                    slot = @intCast(h & mask);
                    continue;
                }
                const idx = w.local_len;
                w.local_wide[idx] = candidate;
                w.local_slots[slot] = @intCast(idx + 1);
                w.local_len = idx + 1;
                return;
            }
            const dst = &w.local_wide[cur - 1];
            if (wideKeyEql(dst, &candidate, n_keys)) {
                mergeWideEntry(dst, &candidate, calls);
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn flushFastF64(w: *WorkerState) !void {
        if (w.local_len == 0) return;
        w.partials_flushed += 1;
        w.entries_flushed += w.local_len;
        const mask = w.f64_parts.len - 1;
        const item = w.current_item;
        for (w.local_f64[0..w.local_len]) |e| {
            const pid: usize = @intCast((hashF64Key(e.key, e.isNull()) >> w.part_shift) & mask);
            try w.f64_parts[pid].appendOrdered(&w.pool, e, item);
        }
        // Bypass L1 probing when the flush achieved < 1.33x reduction.
        if (w.rows_since_flush < w.local_len + (w.local_len >> 2)) {
            w.use_local = false;
            w.direct_rows = 0;
        }
        w.local_len = 0;
        w.rows_since_flush = 0;
        @memset(&w.local_slots, 0);
    }

    inline fn pushFastF64Row(w: *WorkerState, key: u64, key_is_null: bool, ord: u32, val_present: bool, fv: f64) !void {
        if (!w.use_local) {
            if (w.direct_rows == 0) w.partials_flushed += 1;
            w.direct_rows += 1;
            w.entries_flushed += 1;
            const pid: usize = @intCast((hashF64Key(key, key_is_null) >> w.part_shift) & (w.f64_parts.len - 1));
            const entry: FastF64Entry = .{
                .key = key,
                .first_and_null = FastF64Entry.packFirstNull(ord, key_is_null),
                .count = 1,
                .agg_count = if (val_present) 1 else 0,
                .fsum = if (val_present) .{ .sum = fv, .comp = 0.0 } else .{},
            };
            try w.f64_parts[pid].appendOrdered(&w.pool, entry, w.current_item);
            if (w.direct_rows >= 8192) {
                w.use_local = true;
                w.direct_rows = 0;
                w.rows_since_flush = 0;
            }
            return;
        }
        w.rows_since_flush += 1;
        const mask = local_slots_len - 1;
        const h = hashF64Key(key, key_is_null);
        var slot: usize = @intCast(h & mask);
        while (true) {
            const cur = w.local_slots[slot];
            if (cur == 0) {
                if (w.local_len == local_cap) {
                    try w.flushFastF64();
                    slot = @intCast(h & mask);
                    continue;
                }
                const idx = w.local_len;
                w.local_f64[idx] = .{
                    .key = key,
                    .first_and_null = FastF64Entry.packFirstNull(ord, key_is_null),
                    .count = 1,
                    .agg_count = if (val_present) 1 else 0,
                    .fsum = if (val_present) .{ .sum = fv, .comp = 0.0 } else .{},
                };
                w.local_slots[slot] = @intCast(idx + 1);
                w.local_len = idx + 1;
                return;
            }
            const e = &w.local_f64[cur - 1];
            if (e.key == key and e.isNull() == key_is_null) {
                const new_first = @min(e.first(), ord);
                e.first_and_null = FastF64Entry.packFirstNull(new_first, key_is_null);
                e.count += 1;
                if (val_present) {
                    if (e.agg_count == 0) {
                        e.fsum = .{ .sum = fv, .comp = 0.0 };
                        e.agg_count = 1;
                    } else {
                        e.fsum.add(fv);
                        e.agg_count += 1;
                    }
                }
                return;
            }
            slot = (slot + 1) & mask;
        }
    }
};

inline fn wideKeyEql(a: *const WideEntry, b: *const WideEntry, n_keys: usize) bool {
    if (a.null_mask != b.null_mask) return false;
    for (0..n_keys) |i| {
        if (a.keys[i] != b.keys[i]) return false;
    }
    return true;
}

inline fn mergeWideEntry(dst: *WideEntry, src: *const WideEntry, calls: []const CallMeta) void {
    dst.first = @min(dst.first, src.first);
    dst.count +|= src.count;
    for (calls, 0..) |c, ci| {
        const bit = @as(u8, 1) << @intCast(ci);
        switch (c.op) {
            .count_star => {},
            .count_val => dst.agg_counts[ci] += src.agg_counts[ci],
            .sum_i => if (src.agg_present & bit != 0) {
                if (dst.agg_present & bit == 0) {
                    dst.agg_present |= bit;
                    dst.vals[ci] = src.vals[ci];
                } else {
                    dst.vals[ci] += src.vals[ci];
                }
            },
            .avg_i => {
                dst.agg_counts[ci] += src.agg_counts[ci];
                dst.vals[ci] += src.vals[ci];
            },
            .min_i => if (src.agg_present & bit != 0) {
                if (dst.agg_present & bit == 0) {
                    dst.agg_present |= bit;
                    dst.vals[ci] = src.vals[ci];
                } else {
                    dst.vals[ci] = @min(dst.vals[ci], src.vals[ci]);
                }
            },
            .max_i => if (src.agg_present & bit != 0) {
                if (dst.agg_present & bit == 0) {
                    dst.agg_present |= bit;
                    dst.vals[ci] = src.vals[ci];
                } else {
                    dst.vals[ci] = @max(dst.vals[ci], src.vals[ci]);
                }
            },
            .min_f => if (src.agg_present & bit != 0) {
                const sv: f64 = @bitCast(@as(u64, @truncate(@as(u128, @bitCast(src.vals[ci])))));
                if (dst.agg_present & bit == 0) {
                    dst.agg_present |= bit;
                    dst.vals[ci] = src.vals[ci];
                } else {
                    const dv: f64 = @bitCast(@as(u64, @truncate(@as(u128, @bitCast(dst.vals[ci])))));
                    dst.vals[ci] = @as(i128, @as(u64, @bitCast(contracts.minTotal(dv, sv))));
                }
            },
            .max_f => if (src.agg_present & bit != 0) {
                const sv: f64 = @bitCast(@as(u64, @truncate(@as(u128, @bitCast(src.vals[ci])))));
                if (dst.agg_present & bit == 0) {
                    dst.agg_present |= bit;
                    dst.vals[ci] = src.vals[ci];
                } else {
                    const dv: f64 = @bitCast(@as(u64, @truncate(@as(u128, @bitCast(dst.vals[ci])))));
                    dst.vals[ci] = @as(i128, @as(u64, @bitCast(contracts.maxTotal(dv, sv))));
                }
            },
            .sum_f, .avg_f => unreachable,
        }
    }
}

const I32ColReader = struct {
    codes: ?[*]const u32,
    dict: [*]const i32,
    dict_len: usize,
    values: [*]const i32,

    inline fn init(col: eval.Batch.Column) error{BadColumn}!I32ColReader {
        const c = switch (col) {
            .i32 => |ic| ic,
            else => return error.BadColumn,
        };
        if (c.def_levels != null) return error.BadColumn;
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
            if (c.levels_only_rows != 0) return error.BadColumn;
            if (c.codes) |codes| {
                if (codes.len != view.num_rows) return error.BadColumn;
            } else if (c.values.len < view.num_rows) return error.BadColumn;
        },
    }
    return col;
}

inline fn canonFloatBits(v: f64) u64 {
    const canon: f64 = if (std.math.isNan(v)) std.math.nan(f64) else if (v == 0.0) 0.0 else v;
    return @bitCast(canon);
}

fn readNumericKeyBits(col: eval.Batch.Column, row: usize, unsigned_32: bool) error{BadColumn}!?u64 {
    if (expr_agg.isRowNull(col, row)) return null;
    return switch (col) {
        .i32 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            const wide: i64 = if (unsigned_32) @as(i64, @as(u32, @bitCast(v))) else v;
            break :blk @bitCast(wide);
        },
        .i64 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk @bitCast(v);
        },
        .boolean => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk @as(u64, @intFromBool(v));
        },
        .f32 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk canonFloatBits(@as(f64, v));
        },
        .f64 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk canonFloatBits(v);
        },
        else => error.BadColumn,
    };
}

fn readIntVal(col: eval.Batch.Column, row: usize, unsigned_32: bool, unsigned_64: bool) error{BadColumn}!i128 {
    return switch (col) {
        .i32 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk if (unsigned_32) @as(i128, @as(u32, @bitCast(v))) else @as(i128, v);
        },
        .i64 => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk if (unsigned_64) @as(i128, @as(u64, @bitCast(v))) else @as(i128, v);
        },
        .boolean => |c| blk: {
            const v = if (c.codes) |cs| blk2: {
                const code = cs[row];
                if (code >= c.dict.len) return error.BadColumn;
                break :blk2 c.dict[code];
            } else c.values[row];
            break :blk @intFromBool(v);
        },
        else => error.BadColumn,
    };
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

const Sink = struct {
    worker: *WorkerState,
    layout: *const Layout,
    item_bases: []const u64,

    fn startErased(ctx: *anyopaque, _: u64, item: usize) void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        std.debug.assert(item < s.item_bases.len);
        s.worker.pending_item = @intCast(item);
        s.worker.item_row_base = s.item_bases[item];
        if (!s.layout.fast_mode.isFloatFast()) {
            s.worker.use_local = true;
            s.worker.direct_rows = 0;
            s.worker.rows_since_flush = 0;
        }
    }

    fn batchErased(ctx: *anyopaque, sb: SelectedBatch, lookup: []const ?usize) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        try sb.validate();
        return switch (s.layout.fast_mode) {
            .two_i32 => s.batchFastTwoI32(sb, lookup),
            .one_u64 => s.batchFastOneU64(sb, lookup),
            .one_u64_f64, .two_i32_f64 => s.batchFastF64(sb, lookup),
            .none => s.batchWide(sb, lookup),
        };
    }

    fn batchFastF64(s: *Sink, sb: SelectedBatch, lookup: []const ?usize) !void {
        const view = sb.batch;
        const n = view.num_rows;
        if (n == 0) return;
        if (s.worker.current_item != s.worker.pending_item) {
            if (s.worker.local_len > 0) try s.worker.flushFastF64();
            s.worker.current_item = s.worker.pending_item;
            s.worker.use_local = true;
            s.worker.direct_rows = 0;
            s.worker.rows_since_flush = 0;
        }
        const vcol = try validateBatchCol(view, lookup, s.layout.f64_col.?.col_idx, true);
        const base_pos = s.worker.item_row_base + sb.input_base;

        switch (s.layout.fast_mode) {
            .two_i32_f64 => {
                const k0 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[0].col.col_idx, true));
                const k1 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[1].col.col_idx, true));
                if (sb.selected) |sel| {
                    for (sel.mask, 0..) |word_init, wi| {
                        var word = word_init;
                        const row_base = wi * 64;
                        while (word != 0) {
                            const bit: usize = @ctz(word);
                            word &= word - 1;
                            const r = row_base + bit;
                            const key = packTwoI32(try k0.read(r), try k1.read(r));
                            const present = !expr_agg.isRowNull(vcol, r);
                            const fv: f64 = if (present) try readFloatVal(vcol, r) else 0.0;
                            try s.worker.pushFastF64Row(key, false, @intCast(base_pos + r), present, fv);
                        }
                    }
                } else {
                    for (0..n) |r| {
                        const key = packTwoI32(try k0.read(r), try k1.read(r));
                        const present = !expr_agg.isRowNull(vcol, r);
                        const fv: f64 = if (present) try readFloatVal(vcol, r) else 0.0;
                        try s.worker.pushFastF64Row(key, false, @intCast(base_pos + r), present, fv);
                    }
                }
            },
            .one_u64_f64 => {
                const km = s.layout.keys[0];
                const kcol = try validateBatchCol(view, lookup, km.col.col_idx, true);
                if (sb.selected) |sel| {
                    for (sel.mask, 0..) |word_init, wi| {
                        var word = word_init;
                        const row_base = wi * 64;
                        while (word != 0) {
                            const bit: usize = @ctz(word);
                            word &= word - 1;
                            const r = row_base + bit;
                            const key_opt = try readNumericKeyBits(kcol, r, km.col.unsigned_32);
                            const key = key_opt orelse 0;
                            const key_is_null = key_opt == null;
                            const present = !expr_agg.isRowNull(vcol, r);
                            const fv: f64 = if (present) try readFloatVal(vcol, r) else 0.0;
                            try s.worker.pushFastF64Row(key, key_is_null, @intCast(base_pos + r), present, fv);
                        }
                    }
                } else {
                    for (0..n) |r| {
                        const key_opt = try readNumericKeyBits(kcol, r, km.col.unsigned_32);
                        const key = key_opt orelse 0;
                        const key_is_null = key_opt == null;
                        const present = !expr_agg.isRowNull(vcol, r);
                        const fv: f64 = if (present) try readFloatVal(vcol, r) else 0.0;
                        try s.worker.pushFastF64Row(key, key_is_null, @intCast(base_pos + r), present, fv);
                    }
                }
            },
            else => unreachable,
        }
    }

    fn batchFastTwoI32(s: *Sink, sb: SelectedBatch, lookup: []const ?usize) !void {
        const view = sb.batch;
        const n = view.num_rows;
        if (n == 0) return;
        const k0 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[0].col.col_idx, true));
        const k1 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[1].col.col_idx, true));
        const has_l0 = s.layout.fast_lanes >= 1;
        const has_l1 = s.layout.fast_lanes >= 2;
        const c0 = if (has_l0) try I32ColReader.init(
            try validateBatchCol(view, lookup, s.layout.fast_lane_cols[0].col_idx, true),
        ) else undefined;
        const c1 = if (has_l1) try I32ColReader.init(
            try validateBatchCol(view, lookup, s.layout.fast_lane_cols[1].col_idx, true),
        ) else undefined;
        const unsig0 = has_l0 and s.layout.fast_lane_cols[0].unsigned_32;
        const unsig1 = has_l1 and s.layout.fast_lane_cols[1].unsigned_32;
        const base_pos = s.worker.item_row_base + sb.input_base;

        if (sb.selected) |sel| {
            for (sel.mask, 0..) |word_init, wi| {
                var word = word_init;
                const row_base = wi * 64;
                while (word != 0) {
                    const bit: usize = @ctz(word);
                    word &= word - 1;
                    const r = row_base + bit;
                    const key = packTwoI32(try k0.read(r), try k1.read(r));
                    const l0: i64 = if (has_l0) blk: {
                        const v = try c0.read(r);
                        break :blk if (unsig0) @as(i64, @as(u32, @bitCast(v))) else v;
                    } else 0;
                    const l1: i64 = if (has_l1) blk: {
                        const v = try c1.read(r);
                        break :blk if (unsig1) @as(i64, @as(u32, @bitCast(v))) else v;
                    } else 0;
                    try s.worker.pushFastRow(key, @intCast(base_pos + r), l0, l1);
                }
            }
        } else {
            for (0..n) |r| {
                const key = packTwoI32(try k0.read(r), try k1.read(r));
                const l0: i64 = if (has_l0) blk: {
                    const v = try c0.read(r);
                    break :blk if (unsig0) @as(i64, @as(u32, @bitCast(v))) else v;
                } else 0;
                const l1: i64 = if (has_l1) blk: {
                    const v = try c1.read(r);
                    break :blk if (unsig1) @as(i64, @as(u32, @bitCast(v))) else v;
                } else 0;
                try s.worker.pushFastRow(key, @intCast(base_pos + r), l0, l1);
            }
        }
    }

    fn batchFastOneU64(s: *Sink, sb: SelectedBatch, lookup: []const ?usize) !void {
        const view = sb.batch;
        const n = view.num_rows;
        if (n == 0) return;
        const km = s.layout.keys[0];
        const kcol = try validateBatchCol(view, lookup, km.col.col_idx, true);
        const has_l0 = s.layout.fast_lanes >= 1;
        const has_l1 = s.layout.fast_lanes >= 2;
        const c0 = if (has_l0) try I32ColReader.init(
            try validateBatchCol(view, lookup, s.layout.fast_lane_cols[0].col_idx, true),
        ) else undefined;
        const c1 = if (has_l1) try I32ColReader.init(
            try validateBatchCol(view, lookup, s.layout.fast_lane_cols[1].col_idx, true),
        ) else undefined;
        const unsig0 = has_l0 and s.layout.fast_lane_cols[0].unsigned_32;
        const unsig1 = has_l1 and s.layout.fast_lane_cols[1].unsigned_32;
        const base_pos = s.worker.item_row_base + sb.input_base;

        if (sb.selected) |sel| {
            for (sel.mask, 0..) |word_init, wi| {
                var word = word_init;
                const row_base = wi * 64;
                while (word != 0) {
                    const bit: usize = @ctz(word);
                    word &= word - 1;
                    const r = row_base + bit;
                    const key = (try readNumericKeyBits(kcol, r, km.col.unsigned_32)) orelse return error.BadColumn;
                    const l0: i64 = if (has_l0) blk: {
                        const v = try c0.read(r);
                        break :blk if (unsig0) @as(i64, @as(u32, @bitCast(v))) else v;
                    } else 0;
                    const l1: i64 = if (has_l1) blk: {
                        const v = try c1.read(r);
                        break :blk if (unsig1) @as(i64, @as(u32, @bitCast(v))) else v;
                    } else 0;
                    try s.worker.pushFastRow(key, @intCast(base_pos + r), l0, l1);
                }
            }
        } else {
            for (0..n) |r| {
                const key = (try readNumericKeyBits(kcol, r, km.col.unsigned_32)) orelse return error.BadColumn;
                const l0: i64 = if (has_l0) blk: {
                    const v = try c0.read(r);
                    break :blk if (unsig0) @as(i64, @as(u32, @bitCast(v))) else v;
                } else 0;
                const l1: i64 = if (has_l1) blk: {
                    const v = try c1.read(r);
                    break :blk if (unsig1) @as(i64, @as(u32, @bitCast(v))) else v;
                } else 0;
                try s.worker.pushFastRow(key, @intCast(base_pos + r), l0, l1);
            }
        }
    }

    fn batchWide(s: *Sink, sb: SelectedBatch, lookup: []const ?usize) !void {
        const view = sb.batch;
        const n = view.num_rows;
        if (n == 0) return;
        var kcols: [max_keys]eval.Batch.Column = undefined;
        for (s.layout.keys, 0..) |km, ki| {
            kcols[ki] = try validateBatchCol(view, lookup, km.col.col_idx, true);
        }
        var ccols: [max_calls]eval.Batch.Column = undefined;
        for (s.layout.calls, 0..) |cm, ci| {
            if (cm.col) |col_ref| {
                ccols[ci] = try validateBatchCol(view, lookup, col_ref.col_idx, cm.op != .count_val);
            }
        }
        const base_pos = s.worker.item_row_base + sb.input_base;

        var row: usize = 0;
        while (row < n) : (row += 1) {
            if (sb.selected) |sel| if (!sel.isActive(row)) continue;
            var cand: WideEntry = .{ .first = base_pos + row, .count = 1 };
            for (s.layout.keys, 0..) |km, ki| {
                if (try readNumericKeyBits(kcols[ki], row, km.col.unsigned_32)) |bits| {
                    cand.keys[ki] = bits;
                } else {
                    cand.null_mask |= @as(u8, 1) << @intCast(ki);
                }
            }
            for (s.layout.calls, 0..) |cm, ci| {
                const bit = @as(u8, 1) << @intCast(ci);
                switch (cm.op) {
                    .count_star => {},
                    .count_val => {
                        if (!expr_agg.isRowNull(ccols[ci], row)) cand.agg_counts[ci] = 1;
                    },
                    .sum_i, .min_i, .max_i => {
                        if (!expr_agg.isRowNull(ccols[ci], row)) {
                            cand.agg_present |= bit;
                            cand.vals[ci] = try readIntVal(ccols[ci], row, cm.col.?.unsigned_32, cm.col.?.unsigned_64);
                        }
                    },
                    .avg_i => {
                        if (!expr_agg.isRowNull(ccols[ci], row)) {
                            cand.agg_counts[ci] = 1;
                            cand.vals[ci] = try readIntVal(ccols[ci], row, cm.col.?.unsigned_32, cm.col.?.unsigned_64);
                        }
                    },
                    .min_f, .max_f => {
                        if (!expr_agg.isRowNull(ccols[ci], row)) {
                            cand.agg_present |= bit;
                            const fv = try readFloatVal(ccols[ci], row);
                            cand.vals[ci] = @as(i128, @as(u64, @bitCast(fv)));
                        }
                    },
                    .sum_f, .avg_f => unreachable,
                }
            }
            try s.worker.pushWideRow(s.layout.keys.len, s.layout.calls, cand);
        }
    }
};

fn keyBitsToOrderValue(km: KeyMeta, bits: u64) AggValue {
    if (km.col.expr_type == .f64) return .{ .f = @bitCast(bits) };
    if (km.col.unsigned_64) return .{ .i = @as(i128, bits) };
    return .{ .i = @as(i64, @bitCast(bits)) };
}

fn fastOrderValue(layout: *const Layout, outputs: []const BoundOutputColumn, e: FastEntry, col_idx: usize) AggValue {
    const out = outputs[col_idx];
    switch (out.source) {
        .key => |k_idx| {
            const km = layout.keys[k_idx];
            return switch (layout.fast_mode) {
                .two_i32 => .{ .i = unpackTwoI32(e.key, k_idx, km.col.unsigned_32) },
                .one_u64 => keyBitsToOrderValue(km, e.key),
                .one_u64_f64, .two_i32_f64, .none => unreachable,
            };
        },
        .agg => |a_idx| {
            const cm = layout.calls[a_idx];
            switch (cm.op) {
                .count_star, .count_val => return .{ .i = e.count },
                .sum_i => return .{ .i = if (cm.fast_lane == 0) e.lane0 else e.lane1 },
                .avg_i => {
                    const sum: i64 = if (cm.fast_lane == 0) e.lane0 else e.lane1;
                    return .{ .f = @as(f64, @floatFromInt(sum)) / @as(f64, @floatFromInt(e.count)) };
                },
                else => unreachable,
            }
        },
    }
}

fn wideOrderValue(layout: *const Layout, outputs: []const BoundOutputColumn, e: WideEntry, col_idx: usize) AggValue {
    const out = outputs[col_idx];
    switch (out.source) {
        .key => |k_idx| {
            if (e.null_mask & (@as(u8, 1) << @intCast(k_idx)) != 0) return .null_val;
            return keyBitsToOrderValue(layout.keys[k_idx], e.keys[k_idx]);
        },
        .agg => |a_idx| {
            const cm = layout.calls[a_idx];
            const bit = @as(u8, 1) << @intCast(a_idx);
            return switch (cm.op) {
                .count_star => .{ .i = @intCast(e.count) },
                .count_val => .{ .i = @intCast(e.agg_counts[a_idx]) },
                .sum_i, .min_i, .max_i => if (e.agg_present & bit != 0) .{ .i = e.vals[a_idx] } else .null_val,
                .avg_i => if (e.agg_counts[a_idx] != 0)
                    .{ .f = @as(f64, @floatFromInt(e.vals[a_idx])) / @as(f64, @floatFromInt(e.agg_counts[a_idx])) }
                else
                    .null_val,
                .min_f, .max_f => if (e.agg_present & bit != 0)
                    .{ .f = @bitCast(@as(u64, @truncate(@as(u128, @bitCast(e.vals[a_idx]))))) }
                else
                    .null_val,
                .sum_f, .avg_f => unreachable,
            };
        },
    }
}

fn fastF64OrderValue(layout: *const Layout, outputs: []const BoundOutputColumn, e: FastF64Entry, col_idx: usize) AggValue {
    const out = outputs[col_idx];
    switch (out.source) {
        .key => |k_idx| {
            if (e.isNull()) return .null_val;
            const km = layout.keys[k_idx];
            return switch (layout.fast_mode) {
                .two_i32_f64 => .{ .i = unpackTwoI32(e.key, k_idx, km.col.unsigned_32) },
                .one_u64_f64 => keyBitsToOrderValue(km, e.key),
                else => unreachable,
            };
        },
        .agg => |a_idx| {
            const cm = layout.calls[a_idx];
            return switch (cm.op) {
                .count_star => .{ .i = @intCast(e.count) },
                .count_val => .{ .i = @intCast(e.agg_count) },
                .sum_f => if (e.agg_count == 0) .null_val else .{ .f = e.fsum.result() },
                .avg_f => if (e.agg_count == 0)
                    .null_val
                else
                    .{ .f = e.fsum.result() / @as(f64, @floatFromInt(e.agg_count)) },
                else => unreachable,
            };
        },
    }
}

fn fastBefore(
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    order_keys: []const expr_ast.OrderKey,
    a: FastEntry,
    b: FastEntry,
) bool {
    for (order_keys) |ok| {
        const va = fastOrderValue(layout, outputs, a, ok.column);
        const vb = fastOrderValue(layout, outputs, b, ok.column);
        const ord = orderByKey(va, vb, ok);
        if (ord != .eq) return ord == .lt;
    }
    return a.first < b.first;
}

fn fastF64Before(
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    order_keys: []const expr_ast.OrderKey,
    a: FastF64Entry,
    b: FastF64Entry,
) bool {
    for (order_keys) |ok| {
        const va = fastF64OrderValue(layout, outputs, a, ok.column);
        const vb = fastF64OrderValue(layout, outputs, b, ok.column);
        const ord = orderByKey(va, vb, ok);
        if (ord != .eq) return ord == .lt;
    }
    return a.first() < b.first();
}

fn wideBefore(
    layout: *const Layout,
    outputs: []const BoundOutputColumn,
    order_keys: []const expr_ast.OrderKey,
    a: WideEntry,
    b: WideEntry,
) bool {
    for (order_keys) |ok| {
        const va = wideOrderValue(layout, outputs, a, ok.column);
        const vb = wideOrderValue(layout, outputs, b, ok.column);
        const ord = orderByKey(va, vb, ok);
        if (ord != .eq) return ord == .lt;
    }
    return a.first < b.first;
}

fn FastHeap(comptime Entry: type) type {
    return struct {
        items: std.ArrayList(Entry) = .empty,
        cap: usize,
        layout: *const Layout,
        outputs: []const BoundOutputColumn,
        order_keys: []const expr_ast.OrderKey,

        fn before(self: *const @This(), a: Entry, b: Entry) bool {
            if (Entry == FastEntry) return fastBefore(self.layout, self.outputs, self.order_keys, a, b);
            if (Entry == FastF64Entry) return fastF64Before(self.layout, self.outputs, self.order_keys, a, b);
            return wideBefore(self.layout, self.outputs, self.order_keys, a, b);
        }

        fn offer(self: *@This(), a: std.mem.Allocator, item: Entry) !void {
            if (self.cap == 0) return;
            if (self.items.items.len < self.cap) {
                try self.items.append(a, item);
                var i = self.items.items.len - 1;
                while (i > 0) {
                    const p = (i - 1) >> 1;
                    // Max-heap by rank (worst at root) so root is evicted cleanly.
                    if (!self.before(self.items.items[p], self.items.items[i])) break;
                    std.mem.swap(Entry, &self.items.items[p], &self.items.items[i]);
                    i = p;
                }
                return;
            }
            if (!self.before(item, self.items.items[0])) return;
            self.items.items[0] = item;
            var i: usize = 0;
            const n = self.items.items.len;
            while (true) {
                const l = i * 2 + 1;
                const r = l + 1;
                var worst = i;
                if (l < n and self.before(self.items.items[worst], self.items.items[l])) worst = l;
                if (r < n and self.before(self.items.items[worst], self.items.items[r])) worst = r;
                if (worst == i) break;
                std.mem.swap(Entry, &self.items.items[i], &self.items.items[worst]);
                i = worst;
            }
        }
    };
}

fn writeFastFixedKey(layout: *const Layout, key_bits: u64, dst: []u8) void {
    for (layout.keys, 0..) |km, ki| {
        const base = ki * 9;
        dst[base] = 1;
        const payload: u64 = switch (layout.fast_mode) {
            .two_i32, .two_i32_f64 => blk: {
                const v = unpackTwoI32(key_bits, ki, km.col.unsigned_32);
                break :blk @bitCast(v);
            },
            .one_u64, .one_u64_f64 => key_bits,
            .none => unreachable,
        };
        std.mem.writeInt(u64, dst[base + 1 ..][0..8], payload, .little);
    }
}

fn writeFastF64FixedKey(layout: *const Layout, e: FastF64Entry, dst: []u8) void {
    if (e.isNull()) {
        @memset(dst[0..layout.key_stride_fixed], 0);
        return;
    }
    writeFastFixedKey(layout, e.key, dst);
}

fn writeWideFixedKey(layout: *const Layout, e: *const WideEntry, dst: []u8) void {
    for (layout.keys, 0..) |_, ki| {
        const base = ki * 9;
        if (e.null_mask & (@as(u8, 1) << @intCast(ki)) != 0) {
            @memset(dst[base..][0..9], 0);
        } else {
            dst[base] = 1;
            std.mem.writeInt(u64, dst[base + 1 ..][0..8], e.keys[ki], .little);
        }
    }
}

fn fastEntryAcc(layout: *const Layout, e: FastEntry, ci: usize) expr_agg.Accumulator {
    const cm = layout.calls[ci];
    return switch (cm.op) {
        .count_star, .count_val => .{ .count = e.count },
        .sum_i => .{ .sum_i = if (cm.fast_lane == 0) e.lane0 else e.lane1 },
        .avg_i => .{ .avg = .{
            .sum = 0,
            .count = e.count,
            .isum = if (cm.fast_lane == 0) e.lane0 else e.lane1,
        } },
        else => unreachable,
    };
}

fn fastF64EntryAcc(layout: *const Layout, e: FastF64Entry, ci: usize) expr_agg.Accumulator {
    const cm = layout.calls[ci];
    return switch (cm.op) {
        .count_star => .{ .count = e.count },
        .count_val => .{ .count = e.agg_count },
        .sum_f => .{ .sum_f = if (e.agg_count == 0) null else e.fsum.result() },
        .avg_f => .{ .avg = .{
            .sum = if (e.agg_count == 0) 0.0 else e.fsum.result(),
            .count = e.agg_count,
            .isum = 0,
        } },
        else => unreachable,
    };
}

fn wideEntryAcc(layout: *const Layout, e: WideEntry, ci: usize) expr_agg.Accumulator {
    const cm = layout.calls[ci];
    const bit = @as(u8, 1) << @intCast(ci);
    return switch (cm.op) {
        .count_star => .{ .count = e.count },
        .count_val => .{ .count = e.agg_counts[ci] },
        .sum_i => .{ .sum_i = if (e.agg_present & bit != 0) e.vals[ci] else null },
        .avg_i => .{ .avg = .{ .sum = 0, .count = e.agg_counts[ci], .isum = e.vals[ci] } },
        .min_i => .{ .min_i = if (e.agg_present & bit != 0) e.vals[ci] else null },
        .max_i => .{ .max_i = if (e.agg_present & bit != 0) e.vals[ci] else null },
        .min_f => .{ .min_f = if (e.agg_present & bit != 0)
            @as(f64, @bitCast(@as(u64, @truncate(@as(u128, @bitCast(e.vals[ci]))))))
        else
            null },
        .max_f => .{ .max_f = if (e.agg_present & bit != 0)
            @as(f64, @bitCast(@as(u64, @truncate(@as(u128, @bitCast(e.vals[ci]))))))
        else
            null },
        .sum_f, .avg_f => unreachable,
    };
}

fn mergeFastPartition(
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]FastEntry,
    worker_states: []const WorkerState,
    part_idx: usize,
) !usize {
    var len: usize = 0;
    @memset(slots.*, 0);
    for (worker_states) |*ws| {
        var cur = ws.fast_parts[part_idx].head;
        while (cur) |node| {
            for (node.items[0..node.len]) |item| {
                if (len * 2 >= slots.*.len) {
                    try growFastMergeTable(a, slots, entries, len);
                }
                const mask = slots.*.len - 1;
                var slot: usize = @intCast(mix64(item.key) & mask);
                while (true) {
                    const idx1 = slots.*[slot];
                    if (idx1 == 0) {
                        entries.*[len] = item;
                        slots.*[slot] = @intCast(len + 1);
                        len += 1;
                        break;
                    }
                    const dst = &entries.*[idx1 - 1];
                    if (dst.key == item.key) {
                        dst.first = @min(dst.first, item.first);
                        dst.count += item.count;
                        dst.lane0 += item.lane0;
                        dst.lane1 += item.lane1;
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
            }
            cur = node.next;
        }
    }
    return len;
}

fn growFastMergeTable(
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]FastEntry,
    len: usize,
) !void {
    const new_slots_len = slots.*.len * 2;
    const new_slots = try a.alloc(u32, new_slots_len);
    errdefer a.free(new_slots);
    @memset(new_slots, 0);
    if (new_slots_len / 2 > entries.*.len) {
        const new_entries = try a.alloc(FastEntry, new_slots_len / 2);
        @memcpy(new_entries[0..len], entries.*[0..len]);
        a.free(entries.*);
        entries.* = new_entries;
    }
    const mask = new_slots_len - 1;
    for (entries.*[0..len], 0..) |e, i| {
        var slot: usize = @intCast(mix64(e.key) & mask);
        while (new_slots[slot] != 0) slot = (slot + 1) & mask;
        new_slots[slot] = @intCast(i + 1);
    }
    a.free(slots.*);
    slots.* = new_slots;
}

fn mergeWidePartition(
    a: std.mem.Allocator,
    layout: *const Layout,
    slots: *[]u32,
    entries: *[]WideEntry,
    worker_states: []const WorkerState,
    part_idx: usize,
) !usize {
    var len: usize = 0;
    @memset(slots.*, 0);
    const n_keys = layout.keys.len;
    for (worker_states) |*ws| {
        var cur = ws.wide_parts[part_idx].head;
        while (cur) |node| {
            for (node.items[0..node.len]) |item| {
                if (len * 2 >= slots.*.len) {
                    try growWideMergeTable(a, n_keys, slots, entries, len);
                }
                const mask = slots.*.len - 1;
                var slot: usize = @intCast(hashWide(item.keys[0..n_keys], item.null_mask) & mask);
                while (true) {
                    const idx1 = slots.*[slot];
                    if (idx1 == 0) {
                        entries.*[len] = item;
                        slots.*[slot] = @intCast(len + 1);
                        len += 1;
                        break;
                    }
                    const dst = &entries.*[idx1 - 1];
                    if (wideKeyEql(dst, &item, n_keys)) {
                        mergeWideEntry(dst, &item, layout.calls);
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
            }
            cur = node.next;
        }
    }
    return len;
}

fn growWideMergeTable(
    a: std.mem.Allocator,
    n_keys: usize,
    slots: *[]u32,
    entries: *[]WideEntry,
    len: usize,
) !void {
    const new_slots_len = slots.*.len * 2;
    const new_slots = try a.alloc(u32, new_slots_len);
    errdefer a.free(new_slots);
    @memset(new_slots, 0);
    if (new_slots_len / 2 > entries.*.len) {
        const new_entries = try a.alloc(WideEntry, new_slots_len / 2);
        @memcpy(new_entries[0..len], entries.*[0..len]);
        a.free(entries.*);
        entries.* = new_entries;
    }
    const mask = new_slots_len - 1;
    for (entries.*[0..len], 0..) |e, i| {
        var slot: usize = @intCast(hashWide(e.keys[0..n_keys], e.null_mask) & mask);
        while (new_slots[slot] != 0) slot = (slot + 1) & mask;
        new_slots[slot] = @intCast(i + 1);
    }
    a.free(slots.*);
    slots.* = new_slots;
}

fn fastF64NodeLessThan(_: void, a: *const FastF64Chunks.Node, b: *const FastF64Chunks.Node) bool {
    if (a.item != b.item) return a.item < b.item;
    return a.sub < b.sub;
}

fn mergeFastF64Partition(
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]FastF64Entry,
    nodes_buf: *std.ArrayList(*const FastF64Chunks.Node),
    worker_states: []const WorkerState,
    part_idx: usize,
) !usize {
    nodes_buf.clearRetainingCapacity();
    for (worker_states) |*ws| {
        var cur = ws.f64_parts[part_idx].head;
        while (cur) |node| {
            try nodes_buf.append(a, node);
            cur = node.next;
        }
    }
    // Sort partial chunk nodes into deterministic (work_item, sub) order across all -j values.
    std.mem.sort(*const FastF64Chunks.Node, nodes_buf.items, {}, fastF64NodeLessThan);

    var len: usize = 0;
    @memset(slots.*, 0);
    for (nodes_buf.items) |node| {
        for (node.items[0..node.len]) |item| {
            if (len * 2 >= slots.*.len) {
                try growFastF64MergeTable(a, slots, entries, len);
            }
            const mask = slots.*.len - 1;
            const item_null = item.isNull();
            var slot: usize = @intCast(hashF64Key(item.key, item_null) & mask);
            while (true) {
                const idx1 = slots.*[slot];
                if (idx1 == 0) {
                    entries.*[len] = item;
                    slots.*[slot] = @intCast(len + 1);
                    len += 1;
                    break;
                }
                const dst = &entries.*[idx1 - 1];
                if (dst.key == item.key and dst.isNull() == item_null) {
                    const new_first = @min(dst.first(), item.first());
                    dst.first_and_null = FastF64Entry.packFirstNull(new_first, item_null);
                    dst.count += item.count;
                    if (item.agg_count > 0) {
                        if (dst.agg_count == 0) {
                            dst.fsum = item.fsum;
                            dst.agg_count = item.agg_count;
                        } else {
                            dst.fsum.merge(item.fsum);
                            dst.agg_count += item.agg_count;
                        }
                    }
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }
    }
    return len;
}

fn growFastF64MergeTable(
    a: std.mem.Allocator,
    slots: *[]u32,
    entries: *[]FastF64Entry,
    len: usize,
) !void {
    const new_slots_len = slots.*.len * 2;
    const new_slots = try a.alloc(u32, new_slots_len);
    errdefer a.free(new_slots);
    @memset(new_slots, 0);
    if (new_slots_len / 2 > entries.*.len) {
        const new_entries = try a.alloc(FastF64Entry, new_slots_len / 2);
        @memcpy(new_entries[0..len], entries.*[0..len]);
        a.free(entries.*);
        entries.* = new_entries;
    }
    const mask = new_slots_len - 1;
    for (entries.*[0..len], 0..) |e, i| {
        var slot: usize = @intCast(hashF64Key(e.key, e.isNull()) & mask);
        while (new_slots[slot] != 0) slot = (slot + 1) & mask;
        new_slots[slot] = @intCast(i + 1);
    }
    a.free(slots.*);
    slots.* = new_slots;
}

fn partitionCount(rows: usize, entry_bytes: usize) usize {
    const l2 = hw.l2BytesPerWorkerOr(640 << 10);
    const want = std.math.divCeil(usize, rows *| entry_bytes, @max(1, l2)) catch max_parts;
    return std.math.ceilPowerOfTwo(usize, std.math.clamp(want, min_parts, max_parts)) catch max_parts;
}

fn mergeWorkerTableBytes(entry_bytes: usize, keep_limit: ?usize) usize {
    const base = merge_init_slots * @sizeOf(u32) + (merge_init_slots / 2) * entry_bytes;
    return base +| (if (keep_limit) |k| k *| entry_bytes else 0);
}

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
    membership_stats: membership.Stats,
    timings: Timings,
) !?MultiAggResult {
    var private: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private;
    const before = ledger.used.load(.monotonic);
    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    var answer_charge: usize = 0;

    const out = runCharged(
        gpa,
        caller_arena,
        &charged,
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
        membership_stats,
        timings,
        &answer_charge,
    ) catch |e| switch (charged.refusal(e)) {
        error.ExceededMemoryBudget => {
            std.debug.assert(ledger.used.load(.monotonic) == before);
            core_memory.trimHeap();
            return null;
        },
        else => |other| {
            std.debug.assert(ledger.used.load(.monotonic) == before);
            return other;
        },
    };
    if (out == null) {
        std.debug.assert(ledger.used.load(.monotonic) == before);
        return null;
    }
    if (args.ledger == null and answer_charge != 0) {
        ledger.release(answer_charge);
        answer_charge = 0;
    }
    std.debug.assert(ledger.used.load(.monotonic) == before + answer_charge);
    return out;
}

fn runCharged(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    charged: *core_memory.Charged,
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
    membership_stats: membership.Stats,
    timings: Timings,
    answer_charge_out: *usize,
) !?MultiAggResult {
    const ca = charged.allocator();
    var scratch_arena = std.heap.ArenaAllocator.init(ca);
    defer scratch_arena.deinit();
    const scratch = scratch_arena.allocator();

    const layout = (try admit(scratch, args, metas, plan, work, calls, keys_opt, outputs_opt)) orelse return null;
    const keys = keys_opt.?;
    const outputs = outputs_opt.?;
    const table_kind: TableKind = if (layout.fast_mode.isFloatFast())
        .fast_f64
    else if (layout.fast_mode != .none)
        .fast_int
    else
        .wide;
    const entry_bytes: usize = switch (table_kind) {
        .fast_int => @sizeOf(FastEntry),
        .fast_f64 => @sizeOf(FastF64Entry),
        .wide => @sizeOf(WideEntry),
    };
    const n_parts = partitionCount(layout.rows, entry_bytes);
    const workers = @max(1, @min(requested_workers, work.len));

    const item_bases = try scratch.alloc(u64, work.len);
    var pos_cursor: u64 = 0;
    for (work, item_bases) |item, *base| {
        base.* = pos_cursor;
        pos_cursor += @intCast(metas[item.file].row_groups.items[item.rg].num_rows);
    }

    const w_states = try scratch.alloc(WorkerState, workers);
    var ready: usize = 0;
    defer for (w_states[0..ready]) |*ws| ws.deinit();
    for (w_states) |*ws| {
        try ws.init(ca, n_parts, table_kind);
        ready += 1;
    }

    const sinks = try scratch.alloc(Sink, workers);
    const record_sinks = try scratch.alloc(consumer.RecordSink, workers);
    for (sinks, record_sinks, w_states) |*s, *rs, *ws| {
        s.* = .{ .worker = ws, .layout = &layout, .item_bases = item_bases };
        rs.* = .{ .selected = .{
            .ctx = s,
            .startFn = Sink.startErased,
            .batchFn = Sink.batchErased,
            .gather_partial = false,
        } };
    }
    const starts = try scratch.alloc(u32, work.len);
    @memset(starts, 0);

    var pass = args;
    pass.taken = null;
    pass.diag = null;
    pass.failure_probe = null;
    pass.ledger = ledger;
    pass.direct_hash_fold = .off;
    pass.keyed_records = false;

    const prof = profile.threadOf(args.profiler, .main);
    const t0 = nowMonoNs();
    const scan = record_workers.runRecordWorkers(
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
    ) catch |e| switch (e) {
        error.OutOfMemory => return e,
        error.ExceededMemoryBudget => {
            core_memory.trimHeap();
            return null;
        },
        // Established scan meets the exact same data and budget and reports the canonical first fault.
        else => return null,
    };
    const t1 = nowMonoNs();

    for (w_states) |*ws| {
        switch (table_kind) {
            .fast_int => try ws.flushFast(),
            .fast_f64 => try ws.flushFastF64(),
            .wide => try ws.flushWide(layout.keys.len),
        }
    }

    var total_flushes: u64 = 0;
    var total_entries_merged: u64 = 0;
    for (w_states) |*ws| {
        total_flushes += ws.partials_flushed;
        total_entries_merged += ws.entries_flushed;
    }
    const total_bytes_merged: u64 = total_entries_merged * @as(u64, entry_bytes);

    // Derive Phase 2 merge concurrency from remaining ledger headroom so live merge tables never spike past budget.
    const per_merge = mergeWorkerTableBytes(entry_bytes, layout.keep_limit);
    const rem_avail = ledger.available();
    const budget_merge_cap = @max(@as(usize, 1), rem_avail / @max(@as(usize, 1), per_merge *| 2));
    const merge_workers = @max(1, @min(@min(requested_workers, n_parts), budget_merge_cap));
    var cursor = std.atomic.Value(usize).init(0);

    var kept_slots: []MergedSlot = &.{};
    var accs: []expr_agg.Accumulator = &.{};

    if (table_kind == .fast_int) {
        const Task = struct {
            layout: *const Layout,
            outputs: []const BoundOutputColumn,
            order_keys: []const expr_ast.OrderKey,
            worker_states: []const WorkerState,
            n_parts: usize,
            cursor: *std.atomic.Value(usize),
            child_alloc: std.mem.Allocator,
            keep_limit: ?usize,
            heap_items: std.ArrayList(FastEntry) = .empty,
            all_groups: std.ArrayList(FastEntry) = .empty,
            groups_seen: usize = 0,
            err: ?anyerror = null,

            fn deinit(t: *@This()) void {
                t.heap_items.deinit(t.child_alloc);
                t.heap_items = .empty;
                t.all_groups.deinit(t.child_alloc);
                t.all_groups = .empty;
            }

            fn runTask(t: *@This()) void {
                var slots = t.child_alloc.alloc(u32, merge_init_slots) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(slots);
                var entries = t.child_alloc.alloc(FastEntry, merge_init_slots / 2) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(entries);
                var heap: FastHeap(FastEntry) = .{
                    .cap = t.keep_limit orelse 0,
                    .layout = t.layout,
                    .outputs = t.outputs,
                    .order_keys = t.order_keys,
                };
                defer heap.items.deinit(t.child_alloc);
                while (true) {
                    const pid = t.cursor.fetchAdd(1, .monotonic);
                    if (pid >= t.n_parts) break;
                    const len = mergeFastPartition(t.child_alloc, &slots, &entries, t.worker_states, pid) catch |e| {
                        t.err = e;
                        return;
                    };
                    t.groups_seen += len;
                    if (t.keep_limit != null) {
                        for (entries[0..len]) |item| {
                            heap.offer(t.child_alloc, item) catch |e| {
                                t.err = e;
                                return;
                            };
                        }
                    } else {
                        t.all_groups.appendSlice(t.child_alloc, entries[0..len]) catch |e| {
                            t.err = e;
                            return;
                        };
                    }
                }
                t.heap_items = heap.items;
                heap.items = .empty;
            }
        };

        const tasks = try scratch.alloc(Task, merge_workers);
        for (tasks) |*t| t.* = .{
            .layout = &layout,
            .outputs = outputs,
            .order_keys = args.result_order.keys,
            .worker_states = w_states,
            .n_parts = n_parts,
            .cursor = &cursor,
            .child_alloc = ca,
            .keep_limit = layout.keep_limit,
        };
        defer for (tasks) |*t| t.deinit();
        if (tasks.len == 1 or !spawn_util.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.runTask)) {
            for (tasks) |*t| t.runTask();
        }
        for (tasks) |t| if (t.err) |e| return e;

        // Release Phase 1 partial slabs before materializing the merged output buffers.
        for (w_states[0..ready]) |*ws| ws.deinit();
        ready = 0;

        var total_groups: usize = 0;
        for (tasks) |t| total_groups += t.groups_seen;

        if (layout.keep_limit) |keep_lim| {
            var final_heap: FastHeap(FastEntry) = .{
                .cap = keep_lim,
                .layout = &layout,
                .outputs = outputs,
                .order_keys = args.result_order.keys,
            };
            defer final_heap.items.deinit(ca);
            for (tasks) |t| for (t.heap_items.items) |item| try final_heap.offer(ca, item);
            const winners = final_heap.items.items;
            std.mem.sortUnstable(FastEntry, winners, &final_heap, FastHeap(FastEntry).before);

            kept_slots = try scratch.alloc(MergedSlot, winners.len);
            accs = try scratch.alloc(expr_agg.Accumulator, winners.len * calls.len);
            const key_bytes = try scratch.alloc(u8, winners.len * layout.key_stride_fixed);
            for (winners, kept_slots, 0..) |e, *slot, gi| {
                const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                writeFastFixedKey(&layout, e.key, kb);
                const acc_base = gi * calls.len;
                for (0..calls.len) |ci| accs[acc_base + ci] = fastEntryAcc(&layout, e, ci);
                slot.* = .{ .key = kb, .first = e.first, .idx = acc_base };
            }
        } else {
            kept_slots = try scratch.alloc(MergedSlot, total_groups);
            accs = try scratch.alloc(expr_agg.Accumulator, total_groups * calls.len);
            const key_bytes = try scratch.alloc(u8, total_groups * layout.key_stride_fixed);
            var gi: usize = 0;
            for (tasks) |*t| {
                for (t.all_groups.items) |e| {
                    const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                    writeFastFixedKey(&layout, e.key, kb);
                    const acc_base = gi * calls.len;
                    for (0..calls.len) |ci| accs[acc_base + ci] = fastEntryAcc(&layout, e, ci);
                    kept_slots[gi] = .{ .key = kb, .first = e.first, .idx = acc_base };
                    gi += 1;
                }
                t.deinit();
            }
            if (!args.unordered) try sortSlotsByFirst(scratch, kept_slots, workers);
        }
    } else if (table_kind == .fast_f64) {
        const Task = struct {
            layout: *const Layout,
            outputs: []const BoundOutputColumn,
            order_keys: []const expr_ast.OrderKey,
            worker_states: []const WorkerState,
            n_parts: usize,
            cursor: *std.atomic.Value(usize),
            child_alloc: std.mem.Allocator,
            keep_limit: ?usize,
            heap_items: std.ArrayList(FastF64Entry) = .empty,
            all_groups: std.ArrayList(FastF64Entry) = .empty,
            groups_seen: usize = 0,
            err: ?anyerror = null,

            fn deinit(t: *@This()) void {
                t.heap_items.deinit(t.child_alloc);
                t.heap_items = .empty;
                t.all_groups.deinit(t.child_alloc);
                t.all_groups = .empty;
            }

            fn runTask(t: *@This()) void {
                var slots = t.child_alloc.alloc(u32, merge_init_slots) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(slots);
                var entries = t.child_alloc.alloc(FastF64Entry, merge_init_slots / 2) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(entries);
                var nodes_buf: std.ArrayList(*const FastF64Chunks.Node) = .empty;
                defer nodes_buf.deinit(t.child_alloc);
                var heap: FastHeap(FastF64Entry) = .{
                    .cap = t.keep_limit orelse 0,
                    .layout = t.layout,
                    .outputs = t.outputs,
                    .order_keys = t.order_keys,
                };
                defer heap.items.deinit(t.child_alloc);
                while (true) {
                    const pid = t.cursor.fetchAdd(1, .monotonic);
                    if (pid >= t.n_parts) break;
                    const len = mergeFastF64Partition(t.child_alloc, &slots, &entries, &nodes_buf, t.worker_states, pid) catch |e| {
                        t.err = e;
                        return;
                    };
                    t.groups_seen += len;
                    if (t.keep_limit != null) {
                        for (entries[0..len]) |item| {
                            heap.offer(t.child_alloc, item) catch |e| {
                                t.err = e;
                                return;
                            };
                        }
                    } else {
                        t.all_groups.appendSlice(t.child_alloc, entries[0..len]) catch |e| {
                            t.err = e;
                            return;
                        };
                    }
                }
                t.heap_items = heap.items;
                heap.items = .empty;
            }
        };

        const tasks = try scratch.alloc(Task, merge_workers);
        for (tasks) |*t| t.* = .{
            .layout = &layout,
            .outputs = outputs,
            .order_keys = args.result_order.keys,
            .worker_states = w_states,
            .n_parts = n_parts,
            .cursor = &cursor,
            .child_alloc = ca,
            .keep_limit = layout.keep_limit,
        };
        defer for (tasks) |*t| t.deinit();
        if (tasks.len == 1 or !spawn_util.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.runTask)) {
            for (tasks) |*t| t.runTask();
        }
        for (tasks) |t| if (t.err) |e| return e;

        for (w_states[0..ready]) |*ws| ws.deinit();
        ready = 0;

        var total_groups: usize = 0;
        for (tasks) |t| total_groups += t.groups_seen;

        if (layout.keep_limit) |keep_lim| {
            var final_heap: FastHeap(FastF64Entry) = .{
                .cap = keep_lim,
                .layout = &layout,
                .outputs = outputs,
                .order_keys = args.result_order.keys,
            };
            defer final_heap.items.deinit(ca);
            for (tasks) |t| for (t.heap_items.items) |item| try final_heap.offer(ca, item);
            const winners = final_heap.items.items;
            std.mem.sortUnstable(FastF64Entry, winners, &final_heap, FastHeap(FastF64Entry).before);

            kept_slots = try scratch.alloc(MergedSlot, winners.len);
            accs = try scratch.alloc(expr_agg.Accumulator, winners.len * calls.len);
            const key_bytes = try scratch.alloc(u8, winners.len * layout.key_stride_fixed);
            for (winners, kept_slots, 0..) |e, *slot, gi| {
                const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                writeFastF64FixedKey(&layout, e, kb);
                const acc_base = gi * calls.len;
                for (0..calls.len) |ci| accs[acc_base + ci] = fastF64EntryAcc(&layout, e, ci);
                slot.* = .{ .key = kb, .first = e.first(), .idx = acc_base };
            }
        } else {
            kept_slots = try scratch.alloc(MergedSlot, total_groups);
            accs = try scratch.alloc(expr_agg.Accumulator, total_groups * calls.len);
            const key_bytes = try scratch.alloc(u8, total_groups * layout.key_stride_fixed);
            var gi: usize = 0;
            for (tasks) |*t| {
                for (t.all_groups.items) |e| {
                    const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                    writeFastF64FixedKey(&layout, e, kb);
                    const acc_base = gi * calls.len;
                    for (0..calls.len) |ci| accs[acc_base + ci] = fastF64EntryAcc(&layout, e, ci);
                    kept_slots[gi] = .{ .key = kb, .first = e.first(), .idx = acc_base };
                    gi += 1;
                }
                t.deinit();
            }
            if (!args.unordered) try sortSlotsByFirst(scratch, kept_slots, workers);
        }
    } else {
        const Task = struct {
            layout: *const Layout,
            outputs: []const BoundOutputColumn,
            order_keys: []const expr_ast.OrderKey,
            worker_states: []const WorkerState,
            n_parts: usize,
            cursor: *std.atomic.Value(usize),
            child_alloc: std.mem.Allocator,
            keep_limit: ?usize,
            heap_items: std.ArrayList(WideEntry) = .empty,
            all_groups: std.ArrayList(WideEntry) = .empty,
            groups_seen: usize = 0,
            err: ?anyerror = null,

            fn deinit(t: *@This()) void {
                t.heap_items.deinit(t.child_alloc);
                t.heap_items = .empty;
                t.all_groups.deinit(t.child_alloc);
                t.all_groups = .empty;
            }

            fn runTask(t: *@This()) void {
                var slots = t.child_alloc.alloc(u32, merge_init_slots) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(slots);
                var entries = t.child_alloc.alloc(WideEntry, merge_init_slots / 2) catch |e| {
                    t.err = e;
                    return;
                };
                defer t.child_alloc.free(entries);
                var heap: FastHeap(WideEntry) = .{
                    .cap = t.keep_limit orelse 0,
                    .layout = t.layout,
                    .outputs = t.outputs,
                    .order_keys = t.order_keys,
                };
                defer heap.items.deinit(t.child_alloc);
                while (true) {
                    const pid = t.cursor.fetchAdd(1, .monotonic);
                    if (pid >= t.n_parts) break;
                    const len = mergeWidePartition(t.child_alloc, t.layout, &slots, &entries, t.worker_states, pid) catch |e| {
                        t.err = e;
                        return;
                    };
                    t.groups_seen += len;
                    if (t.keep_limit != null) {
                        for (entries[0..len]) |item| {
                            heap.offer(t.child_alloc, item) catch |e| {
                                t.err = e;
                                return;
                            };
                        }
                    } else {
                        t.all_groups.appendSlice(t.child_alloc, entries[0..len]) catch |e| {
                            t.err = e;
                            return;
                        };
                    }
                }
                t.heap_items = heap.items;
                heap.items = .empty;
            }
        };

        const tasks = try scratch.alloc(Task, merge_workers);
        for (tasks) |*t| t.* = .{
            .layout = &layout,
            .outputs = outputs,
            .order_keys = args.result_order.keys,
            .worker_states = w_states,
            .n_parts = n_parts,
            .cursor = &cursor,
            .child_alloc = ca,
            .keep_limit = layout.keep_limit,
        };
        defer for (tasks) |*t| t.deinit();
        if (tasks.len == 1 or !spawn_util.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.runTask)) {
            for (tasks) |*t| t.runTask();
        }
        for (tasks) |t| if (t.err) |e| return e;

        for (w_states[0..ready]) |*ws| ws.deinit();
        ready = 0;

        var total_groups: usize = 0;
        for (tasks) |t| total_groups += t.groups_seen;

        if (layout.keep_limit) |keep_lim| {
            var final_heap: FastHeap(WideEntry) = .{
                .cap = keep_lim,
                .layout = &layout,
                .outputs = outputs,
                .order_keys = args.result_order.keys,
            };
            defer final_heap.items.deinit(ca);
            for (tasks) |t| for (t.heap_items.items) |item| try final_heap.offer(ca, item);
            const winners = final_heap.items.items;
            std.mem.sortUnstable(WideEntry, winners, &final_heap, FastHeap(WideEntry).before);

            kept_slots = try scratch.alloc(MergedSlot, winners.len);
            accs = try scratch.alloc(expr_agg.Accumulator, winners.len * calls.len);
            const key_bytes = try scratch.alloc(u8, winners.len * layout.key_stride_fixed);
            for (winners, kept_slots, 0..) |e, *slot, gi| {
                const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                writeWideFixedKey(&layout, &e, kb);
                const acc_base = gi * calls.len;
                for (0..calls.len) |ci| accs[acc_base + ci] = wideEntryAcc(&layout, e, ci);
                slot.* = .{ .key = kb, .first = e.first, .idx = acc_base };
            }
        } else {
            kept_slots = try scratch.alloc(MergedSlot, total_groups);
            accs = try scratch.alloc(expr_agg.Accumulator, total_groups * calls.len);
            const key_bytes = try scratch.alloc(u8, total_groups * layout.key_stride_fixed);
            var gi: usize = 0;
            for (tasks) |*t| {
                for (t.all_groups.items) |e| {
                    const kb = key_bytes[gi * layout.key_stride_fixed ..][0..layout.key_stride_fixed];
                    writeWideFixedKey(&layout, &e, kb);
                    const acc_base = gi * calls.len;
                    for (0..calls.len) |ci| accs[acc_base + ci] = wideEntryAcc(&layout, e, ci);
                    kept_slots[gi] = .{ .key = kb, .first = e.first, .idx = acc_base };
                    gi += 1;
                }
                t.deinit();
            }
            if (!args.unordered) try sortSlotsByFirst(scratch, kept_slots, workers);
        }
    }
    const t2 = nowMonoNs();

    const key_types = try scratch.alloc(KeyType, keys.len);
    for (keys, key_types) |key_expr, *kt| kt.* = keyTypeFromExpr(key_expr);
    const col_types_tmp = try scratch.alloc(GroupColType, outputs.len);
    for (outputs, col_types_tmp) |out, *ct| ct.* = switch (out.source) {
        .key => |k_idx| .{
            .nullable = true,
            .lane = switch (key_types[k_idx]) {
                .i64, .u64 => .i64,
                .f64 => .f64,
                .string => .string,
                .dec => .dec,
            },
            .dec = if (key_types[k_idx] == .dec) key_types[k_idx].dec else null,
            .source = leafSchemaElem(&metas[0], keys[k_idx].col_ref.col_idx),
        },
        .agg => |a_idx| GroupColType.ofAgg(calls[a_idx], agg_sources[a_idx]),
    };

    var row_src: RowSource = .{
        .slots = kept_slots,
        .outputs = outputs,
        .result_width = args.result_width,
        .calls = calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = accs,
        .folded = true,
        .fixed_keys = true,
    };

    const order = args.result_order;
    const as_is = order.keys.len == 0 and order.limit == null and order.offset == 0 and order.having == null and
        order.hidden.len == 0;
    const typed = args.typed_answer and as_is and layout.keep_limit == null;

    var output: AggOutput = .{};
    errdefer output.deinit(gpa);
    var answer_charge: usize = 0;
    errdefer ledger.release(answer_charge);

    const reserved = if (typed) 0 else kept_slots.len *| (args.result_width -| outputs.len) *| @sizeOf(AggValue);
    const bytes = answerBytesParallel(kept_slots, col_types_tmp, key_types, typed, workers) +|
        outputNamesBytes(outputs);
    answer_charge = ledger.drawExact(bytes +| reserved) orelse blk: {
        if (reserved != 0) {
            row_src.result_width = 0;
            if (ledger.drawExact(bytes)) |charge| break :blk charge;
        }
        return error.ExceededMemoryBudget;
    };

    if (typed) {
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
    if (table_kind == .fast_f64) result_timings.core.paths.mark(.direct_hash_fold_f64);
    profile.record(prof, .merge, t1, t2, profile.args(.{ kept_slots.len, n_parts, total_flushes, total_bytes_merged, total_entries_merged }));
    if (args.probe_diag) {
        const peak = ledger.peak.load(.monotonic);
        std.debug.print(
            "{{\"type\":\"probe_g_counters\",\"route\":\"direct_hash_fold\",\"partials_flushed\":{d},\"entries_merged\":{d},\"bytes_merged\":{d},\"n_parts\":{d},\"kept_groups\":{d},\"fast_mode\":\"{s}\",\"workers\":{d},\"merge_workers\":{d},\"ledger_peak\":{d},\"ledger_limit\":{d}}}\n",
            .{ total_flushes, total_entries_merged, total_bytes_merged, n_parts, kept_slots.len, @tagName(layout.fast_mode), workers, merge_workers, peak, ledger.limit },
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
    incumbent: []const u8 = "unknown",
    reason: []const u8,
    fast_mode: FastMode = .none,
    is_f64: bool = false,
    rows: u64 = 0,
    rg_count: usize = 0,
    ndv_hi: ?u64 = null,
    covered_rows: u64 = 0,
    entries: ?u64 = null,
    dict_entries_per_row: ?f64 = null,
    join_coded_key: bool = false,
    join_dict_len: ?u64 = null,
    sample_rows: u64 = 0,
    sample_distinct: u64 = 0,
    local_groups_per_row: ?f64 = null,
    top_k_share: ?f64 = null,
    sketch_strategy: bool = false,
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
    top_k_share: f64,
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
    counts: [sample_row_limit]u32 = undefined,
    distinct: usize = 0,
    sampled: usize = 0,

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
                self.counts[idx] = 1;
                self.slots[slot] = @intCast(idx + 1);
                self.distinct = idx + 1;
                break;
            }
            if (self.keys[cur - 1] == key and self.nulls[cur - 1] == null_u8) {
                self.counts[cur - 1] += 1;
                break;
            }
            slot = (slot + 1) & mask;
        }
        if (self.sampled >= sample_row_limit) return error.SampleDone;
    }

    fn startErased(_: *anyopaque, _: u64, _: usize) void {}

    fn batchErased(ctx: *anyopaque, sb: SelectedBatch, lookup: []const ?usize) anyerror!void {
        const s: *SampleSink = @ptrCast(@alignCast(ctx));
        try sb.validate();
        const view = sb.batch;
        const n = view.num_rows;
        if (n == 0) return;

        switch (s.layout.fast_mode) {
            .two_i32, .two_i32_f64 => {
                const k0 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[0].col.col_idx, true));
                const k1 = try I32ColReader.init(try validateBatchCol(view, lookup, s.layout.keys[1].col.col_idx, true));
                if (sb.selected) |sel| {
                    for (sel.mask, 0..) |word_init, wi| {
                        var word = word_init;
                        const row_base = wi * 64;
                        while (word != 0) {
                            const bit: usize = @ctz(word);
                            word &= word - 1;
                            const r = row_base + bit;
                            try s.insert(packTwoI32(try k0.read(r), try k1.read(r)), false);
                        }
                    }
                } else {
                    for (0..n) |r| {
                        try s.insert(packTwoI32(try k0.read(r), try k1.read(r)), false);
                    }
                }
            },
            .one_u64, .one_u64_f64 => {
                const km = s.layout.keys[0];
                const kcol = try validateBatchCol(view, lookup, km.col.col_idx, true);
                if (sb.selected) |sel| {
                    for (sel.mask, 0..) |word_init, wi| {
                        var word = word_init;
                        const row_base = wi * 64;
                        while (word != 0) {
                            const bit: usize = @ctz(word);
                            word &= word - 1;
                            const r = row_base + bit;
                            const key_opt = try readNumericKeyBits(kcol, r, km.col.unsigned_32);
                            try s.insert(key_opt orelse 0, key_opt == null);
                        }
                    }
                } else {
                    for (0..n) |r| {
                        const key_opt = try readNumericKeyBits(kcol, r, km.col.unsigned_32);
                        try s.insert(key_opt orelse 0, key_opt == null);
                    }
                }
            },
            .none => return error.BadColumn,
        }
    }
};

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
    defer std.debug.assert(ledger.used.load(.monotonic) == before);

    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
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
        const is_key = (ci == layout.keys[0].col.col_idx) or (layout.keys.len > 1 and ci == layout.keys[1].col.col_idx);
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
        const bytes = in.plan_bytes orelse in.bytes;
        if (in.gate != null or (in.logical_size != 0 and in.logical_size != bytes.len)) return .unknown;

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
                .ledger = ledger,
            },
        ) catch |e| switch (charged.refusal(e)) {
            error.SampleDone => break,
            error.ExceededMemoryBudget => return .budget,
            else => |other| if (consumer.isDecodeError(other) or other == error.JoinNeedsWholeRowGroup)
                return .unknown
            else
                return other,
        };
    }

    if (state.sampled < sample_min_rows) return .unknown;
    const k = @min(state.distinct, @min(layout.keep_limit orelse 10, 32));
    var used: [sample_row_limit]bool = @splat(false);
    var top_sum: u64 = 0;
    for (0..k) |_| {
        var best_idx: ?usize = null;
        var best_cnt: u32 = 0;
        for (0..state.distinct) |i| {
            if (!used[i] and state.counts[i] > best_cnt) {
                best_cnt = state.counts[i];
                best_idx = i;
            }
        }
        if (best_idx) |idx| {
            used[idx] = true;
            top_sum += best_cnt;
        } else break;
    }
    return .{ .ok = .{
        .sampled = @intCast(state.sampled),
        .distinct = @intCast(state.distinct),
        .top_k_share = @as(f64, @floatFromInt(top_sum)) / @as(f64, @floatFromInt(state.sampled)),
    } };
}

fn footerDictCoveredRows(metas: []const schema.FileMetaData, work: []const WorkItem, keys: []const KeyMeta) u64 {
    var covered: u64 = 0;
    for (work) |item| {
        const rg = &metas[item.file].row_groups.items[item.rg];
        if (rg.num_rows <= 0) continue;
        var all_coded = true;
        for (keys) |km| {
            const ci = km.col.col_idx;
            if (ci >= rg.columns.items.len) {
                all_coded = false;
                break;
            }
            const cm = rg.columns.items[ci].meta_data orelse {
                all_coded = false;
                break;
            };
            if (!membership.dictionaryCoversChunk(&cm)) {
                all_coded = false;
                break;
            }
        }
        if (all_coded) covered +|= @intCast(rg.num_rows);
    }
    return covered;
}

const JoinKeyInfo = struct {
    coded: bool = false,
    max_dict_len: u64 = 0,
};

fn inspectJoinKeyCoding(arena: std.mem.Allocator, plan: *const agg_plan.Plan, keys: []const KeyMeta) !JoinKeyInfo {
    const pubs = try join_lookup.publishers(arena, plan.query.filter);
    if (pubs.len == 0) return .{};
    var info: JoinKeyInfo = .{};
    for (keys) |km| {
        for (pubs) |j| {
            if (j.virtualPayload(km.col.col_idx)) |pi| {
                const p = j.payloads[pi];
                if (!p.plain) {
                    info.coded = true;
                    const dlen: u64 = switch (p.dict) {
                        inline else => |v| v.len,
                    };
                    info.max_dict_len = @max(info.max_dict_len, dlen);
                }
            }
        }
    }
    return info;
}

fn classifyIncumbent(
    scan_plan: ScanPlan,
    dense_active: bool,
    dict_covered: bool,
    join_coded: bool,
) []const u8 {
    if (dense_active) return "dense_fold";
    const coded = dict_covered or join_coded;
    if (scan_plan.dispatch.use_blocks) {
        return if (coded) "coded_group_by+ordered_parts" else "hash_group_by+ordered_parts";
    }
    return switch (scan_plan.dispatch.strategy) {
        .sketch => "sketch",
        .partitioned_hash => "partitioned_hash",
        .first_keys => "first_keys",
        .plain_hash => if (coded) "coded_group_by" else "hash_group_by",
        .scalar => "scalar",
    };
}

fn estimateLivePeakBytes(
    layout: *const Layout,
    est_sel: u64,
    ndv_hi: u64,
    local_groups_per_row: f64,
    eff_workers: usize,
    rg_count: usize,
) u64 {
    const is_f64 = layout.fast_mode.isFloatFast();
    const entry_bytes: u64 = if (is_f64) @sizeOf(FastF64Entry) else @sizeOf(FastEntry);
    const n_parts: u64 = partitionCount(layout.rows, @intCast(entry_bytes));
    const part_header_bytes: u64 = if (is_f64) @sizeOf(FastF64Chunks) else @sizeOf(FastChunks);

    // Worker local open-addressed tables + per-worker partition heads.
    const per_worker_table: u64 = (local_slots_len * @sizeOf(u32)) +
        (local_cap * entry_bytes) +
        (n_parts * part_header_bytes);
    const worker_tables_bytes: u64 = @as(u64, eff_workers) *| per_worker_table;

    // Live Phase 1 partials held across all workers until Phase 2 merge finishes.
    const emit_factor: f64 = if (local_groups_per_row >= 0.50)
        1.0
    else
        std.math.clamp(local_groups_per_row * 1.5, 0.15, 1.0);
    const est_partials_f: f64 = @as(f64, @floatFromInt(est_sel)) * emit_factor;
    const est_partials: u64 = @min(est_sel, @as(u64, @intFromFloat(@ceil(est_partials_f))));
    const chunk_node_bytes: u64 = if (is_f64) @sizeOf(FastF64Chunks.Node) else @sizeOf(FastChunks.Node);
    const tail_nodes: u64 = if (is_f64)
        @as(u64, rg_count) *| n_parts
    else
        @as(u64, eff_workers) *| n_parts;
    // Average half-full tail node plus 1 slab per worker.
    const tail_overhead: u64 = (tail_nodes *| (chunk_node_bytes / 2)) +| (@as(u64, eff_workers) *| slab_bytes);
    const partials_bytes: u64 = (est_partials *| entry_bytes) +| tail_overhead;

    // Concurrent Phase 1 decode buffers vs Phase 2 merge tables + materialized output groups.
    const decode_headroom: u64 = @as(u64, eff_workers) *| (2 << 20);
    const merge_workers: u64 = @min(@as(u64, eff_workers), n_parts);
    const merge_tables_bytes: u64 = merge_workers *| mergeWorkerTableBytes(@intCast(entry_bytes), layout.keep_limit);
    const output_groups_bytes: u64 = if (layout.keep_limit) |k|
        (merge_workers +| 1) *| @as(u64, k) *| entry_bytes
    else
        @min(est_sel, ndv_hi) *| (entry_bytes +| @sizeOf(MergedSlot) +| (@as(u64, layout.calls.len) *| @sizeOf(expr_agg.Accumulator)));

    return worker_tables_bytes +| partials_bytes +| @max(decode_headroom, merge_tables_bytes +| output_groups_bytes);
}

fn emitSelectorDiag(args: MultiAggArgs, d: AutoDecision) void {
    if (!args.probe_diag) return;
    var ndv_buf: [32]u8 = undefined;
    var ent_buf: [32]u8 = undefined;
    var dr_buf: [32]u8 = undefined;
    var jd_buf: [32]u8 = undefined;
    var lg_buf: [32]u8 = undefined;
    var tk_buf: [32]u8 = undefined;
    const ndv_s = if (d.ndv_hi) |v| std.fmt.bufPrint(&ndv_buf, "{d}", .{v}) catch "null" else "null";
    const ent_s = if (d.entries) |v| std.fmt.bufPrint(&ent_buf, "{d}", .{v}) catch "null" else "null";
    const dr_s = if (d.dict_entries_per_row) |v| std.fmt.bufPrint(&dr_buf, "{d:.4}", .{v}) catch "null" else "null";
    const jd_s = if (d.join_dict_len) |v| std.fmt.bufPrint(&jd_buf, "{d}", .{v}) catch "null" else "null";
    const lg_s = if (d.local_groups_per_row) |v| std.fmt.bufPrint(&lg_buf, "{d:.4}", .{v}) catch "null" else "null";
    const tk_s = if (d.top_k_share) |v| std.fmt.bufPrint(&tk_buf, "{d:.4}", .{v}) catch "null" else "null";
    std.debug.print(
        "{{\"type\":\"probe_g_selector\",\"incumbent\":\"{s}\",\"use_direct\":{},\"reason\":\"{s}\",\"fast_mode\":\"{s}\",\"is_f64\":{},\"rows\":{d},\"rg_count\":{d},\"ndv_hi\":{s},\"covered_rows\":{d},\"entries\":{s},\"dict_entries_per_row\":{s},\"join_coded_key\":{},\"join_dict_len\":{s},\"sample_rows\":{d},\"sample_distinct\":{d},\"local_groups_per_row\":{s},\"top_k_share\":{s},\"sketch_strategy\":{},\"dense_active\":{},\"effective_workers\":{d},\"est_live_peak\":{d},\"budget_available\":{d},\"ledger_peak\":{d}}}\n",
        .{
            d.incumbent,
            d.use_direct,
            d.reason,
            @tagName(d.fast_mode),
            d.is_f64,
            d.rows,
            d.rg_count,
            ndv_s,
            d.covered_rows,
            ent_s,
            dr_s,
            d.join_coded_key,
            jd_s,
            d.sample_rows,
            d.sample_distinct,
            lg_s,
            tk_s,
            d.sketch_strategy,
            d.dense_active,
            d.effective_workers,
            d.est_live_peak,
            d.budget_available,
            d.ledger_peak,
        },
    );
}

/// Frozen Production G2 Selector: gives eligible `dense_fold`, `coded_group_by`, `ordered_parts`, and join
/// coded-dictionary incumbents first claim; permits direct hash only in the prequalified high-cardinality /
/// skewed win region with funded live-peak headroom.
pub fn selectForAuto(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    scan_plan: ScanPlan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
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
    const eff_workers = @max(1, @min(requested_workers, @max(@as(usize, 1), work.len)));

    var dec: AutoDecision = .{
        .use_direct = false,
        .reason = "not_admitted",
        .rg_count = work.len,
        .ndv_hi = if (ndv_stat) |s| s.hi else null,
        .covered_rows = if (ndv_stat) |s| s.covered_rows else 0,
        .entries = if (ndv_stat) |s| s.entries else null,
        .sketch_strategy = scan_plan.dispatch.strategy == .sketch,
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
    dec.fast_mode = layout.fast_mode;
    dec.is_f64 = layout.fast_mode.isFloatFast();
    dec.rows = layout.rows;
    if (ndv_stat == null) {
        dec.covered_rows = footerDictCoveredRows(metas, work, layout.keys);
    }
    if (layout.rows > 0) if (dec.entries) |ents| {
        dec.dict_entries_per_row = @as(f64, @floatFromInt(ents)) / @as(f64, @floatFromInt(layout.rows));
    };

    const join_info = try inspectJoinKeyCoding(arena, plan, layout.keys);
    dec.join_coded_key = join_info.coded;
    if (join_info.coded) dec.join_dict_len = join_info.max_dict_len;

    const dict_covered = layout.rows > 0 and dec.covered_rows *| 4 >= layout.rows *| 3;
    dec.incumbent = classifyIncumbent(scan_plan, dense_active, dict_covered, join_info.coded);

    if (layout.fast_mode == .none) {
        dec.reason = "wide_entry";
        return dec;
    }
    const frac = std.math.clamp(pass_share, 0.0, 1.0);
    const est_sel: u64 = @intFromFloat(@as(f64, @floatFromInt(layout.rows)) * frac);
    if (est_sel < 500_000) {
        dec.reason = "too_few_rows";
        return dec;
    }
    const ndv_hi: u64 = if (ndv_stat) |s| s.hi else layout.rows;

    // 1. Protect admitted `dense_fold` incumbents before any sampling.
    if (dense_active and
        (ndv_hi <= 16_384 or work.len <= 64 or (dec.dict_entries_per_row orelse 1.0) <= 0.06))
    {
        dec.reason = "dense_protected";
        return dec;
    }

    // 2. Protect join-published coded-dictionary incumbents (`j/fact_dim2m_grp`, `j/big_big_pk_grp`) before sampling.
    if (join_info.coded and (dec.is_f64 or join_info.max_dict_len <= 65_536)) {
        dec.reason = "join_coded_incumbent";
        return dec;
    }

    // 3. Protect proven tiny-NDV incumbents (`ndv_hi <= 16_384`) for both integer and DOUBLE queries.
    if (ndv_stat) |s| {
        if (s.confidence == .upper_bound and s.hi <= 16_384) {
            dec.reason = "tiny_ndv_bound";
            return dec;
        }
    }

    // 4. Protect coded-dictionary DOUBLE incumbents (`w/cte_two_aggs`, `g/i32_mid_sum`, `g/null_key`,
    //    `ho_dbl_zipf125_c3m_rg128k`): `coded_group_by + ordered_parts` wins on wall time and/or 4x lower RSS.
    if (dec.is_f64 and dict_covered) {
        dec.reason = "coded_f64_incumbent";
        return dec;
    }

    // 5. Protect cheap coded-dictionary integer incumbents (`ctrl_fast_clustzipf`, dict/row <= 0.05).
    if (!dec.is_f64) if (ndv_stat) |s| {
        if (layout.keys.len == 1 and s.covered_rows == layout.rows) {
            if (dec.dict_entries_per_row) |ratio| if (ratio <= 0.05) {
                dec.reason = "cheap_coded_dict";
                return dec;
            };
        }
    };

    // 6. Fast pre-sample headroom check: avoid paying sampling cost when even minimum worker/table peak cannot fit.
    const min_peak = estimateLivePeakBytes(&layout, est_sel, ndv_hi, 0.15, eff_workers, work.len);
    dec.est_live_peak = min_peak;
    if (min_peak > (avail *| 6) / 10) {
        dec.reason = "insufficient_headroom";
        return dec;
    }

    // 7. Bounded ledger-charged first-RG observation (4096 rows, sliced decode).
    const stats = switch (try sampleFirstRg(gpa, ledger, args, metas, plan, work, keys_opt.?, &layout)) {
        .ok => |s| s,
        .budget => {
            dec.reason = "sample_budget";
            return dec;
        },
        .unknown => {
            dec.reason = "sample_unknown";
            return dec;
        },
    };
    dec.sample_rows = stats.sampled;
    dec.sample_distinct = stats.distinct;
    const lg = @as(f64, @floatFromInt(stats.distinct)) / @as(f64, @floatFromInt(stats.sampled));
    dec.local_groups_per_row = lg;
    dec.top_k_share = stats.top_k_share;

    // 8. Prequalified win region check.
    const win_reason: []const u8 = if (dec.is_f64) blk: {
        // Uncovered/PLAIN DOUBLE wins over `hash_group_by+ordered_parts` only in the high-cardinality regime.
        if (lg < 0.50 or stats.distinct <= 256 or stats.top_k_share > 0.25) {
            dec.reason = "skewed_or_low_f64";
            return dec;
        }
        break :blk "direct_f64_det";
    } else blk: {
        if (stats.distinct <= 64 or lg < 0.05) {
            dec.reason = "low_local_groups";
            return dec;
        }
        break :blk if (lg >= 0.35) "high_card_direct" else "skew_l1_direct";
    };

    // 9. Full live-peak funding check (worker tables + partitions + partials + merge peak <= 60% of available credit).
    const est_peak = estimateLivePeakBytes(&layout, est_sel, ndv_hi, lg, eff_workers, work.len);
    dec.est_live_peak = est_peak;
    if (est_peak > (avail *| 6) / 10) {
        dec.reason = "insufficient_headroom";
        return dec;
    }

    dec.use_direct = true;
    dec.reason = win_reason;
    return dec;
}

const testing = std.testing;
const scan_execute = @import("execute.zig");
const integration_support = @import("integration_support.zig");
const freeResult = integration_support.freeResult;
const expectSameAnswer = integration_support.expectSameAnswer;

test "direct_hash_fold: exact parity with default executor on multi-key top-K and nullable wide queries" {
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
        var base: MultiAggArgs = .{
            .inputs = &inputs,
            .aggregate = tc.agg,
            .group_by = tc.group,
            .filter = tc.where,
            .result_order = order,
            .parallelism = 2,
            .scan_all = true,
            .direct_hash_fold = .off,
        };
        var want = try scan_execute.runMultiAggregate(a, arena.allocator(), base);
        defer freeResult(want);
        try want.output.applyResultOrder(a, base.result_order);

        base.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(a, arena.allocator(), base);
        defer freeResult(got);
        try got.output.applyResultOrder(a, base.result_order);

        try testing.expectEqual(tc.expect_direct, got.timings.core.paths.has(.direct_hash_fold));
        try testing.expect(!got.timings.core.paths.has(.keyed_fold));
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
        const q: MultiAggArgs = .{
            .inputs = &inputs,
            .aggregate = "count(*) AS c, count(x) AS cx, sum(x) AS sx, avg(x) AS ax",
            .group_by = "b",
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
            .parallelism = workers,
            .scan_all = true,
            .direct_hash_fold = .force,
        };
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
    const empty_q: MultiAggArgs = .{
        .inputs = &inputs,
        .aggregate = "count(*) AS c, sum(x) AS sx, avg(x) AS ax",
        .group_by = "b",
        .filter = "x > 1e30",
        .parallelism = 2,
        .direct_hash_fold = .force,
    };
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
        var base: MultiAggArgs = .{
            .inputs = &inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c, sum(uv) AS su",
            .group_by = "uk",
            .result_order = .{ .keys = &.{.{ .column = 0, .descending = true }}, .limit = 5 },
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        };
        var want = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(want);
        try want.output.applyResultOrder(gpa, base.result_order);

        base.direct_hash_fold = .force;
        var got = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(got);
        try got.output.applyResultOrder(gpa, base.result_order);

        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
        try expectSameAnswer(want, got);
    }

    // 2. DOUBLE specials: NULL key, all-NULL group, -0.0 signbit, +/-Inf, +Inf + -Inf -> NaN, NaN, bit-exact across j=1/2/4.
    {
        var ref_rows: ?[]const []const AggValue = null;
        var ref_res: ?MultiAggResult = null;
        defer if (ref_res) |r| freeResult(r);

        inline for ([_]usize{ 1, 2, 4 }) |jobs| {
            const q: MultiAggArgs = .{
                .inputs = &inputs,
                .metas = &.{meta},
                .aggregate = "count(*) AS c, count(d) AS cd, sum(d) AS sd, avg(d) AS ad",
                .group_by = "uk",
                .result_order = .{ .keys = &.{.{ .column = 0, .descending = false }} },
                .parallelism = jobs,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .force,
            };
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
            var base: MultiAggArgs = .{
                .inputs = &inputs,
                .metas = &.{meta},
                .aggregate = "count(*) AS c, sum(uv) AS su",
                .group_by = "uk",
                .max_memory = limit,
                .ledger = &base_ledger,
                .parallelism = 4,
                .min_bytes_per_worker = 1,
                .direct_hash_fold = .off,
            };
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
        var base: MultiAggArgs = .{
            .inputs = &inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c, sum(100 // denom) AS sd",
            .group_by = "uk",
            .max_memory = 64 << 20,
            .ledger = &base_ledger,
            .parallelism = 4,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        };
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

    // 1. K2 covered fixed-width shape redirects to direct_hash_fold instead of keyed_fold.
    {
        const clean_inputs = [_]types.Input{.{ .name = "clean.parquet", .bytes = bytes }};
        const base: MultiAggArgs = .{
            .inputs = &clean_inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c, sum(f) AS sf",
            .group_by = "k,f",
            .parallelism = 2,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        };
        const want = try scan_execute.runMultiAggregate(gpa, a, base);
        defer freeResult(want);

        var k2 = base;
        k2.direct_hash_fold = .auto;
        k2.keyed_records = true;
        const got = try scan_execute.runMultiAggregate(gpa, a, k2);
        defer freeResult(got);

        try testing.expect(got.timings.core.paths.has(.direct_hash_fold));
        try testing.expect(!got.timings.core.paths.has(.keyed_fold));
        try expectSameAnswer(want, got);
    }

    // 2. Corrupt page fails identically to unforced scan at every worker count with zero ledger leak.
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
        var args: MultiAggArgs = .{
            .inputs = &bad_inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c",
            .group_by = "k,f",
            .max_memory = 512 << 20,
            .parallelism = jobs,
            .min_bytes_per_worker = 1,
            .direct_hash_fold = .off,
        };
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
        const forced = failed: {
            var r = scan_execute.prepareAggregate(gpa, a, args, false) catch |e| break :failed e;
            r.deinit(gpa);
            return error.TestUnexpectedResult;
        };
        try testing.expectEqual(plain, forced);
        try testing.expectEqual(column, consumer.decodeFailure().?.column);
        try testing.expectEqual(page, consumer.decodeFailure().?.page);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "direct_hash_fold: selector protects incumbents and rolls back sampling budget" {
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
        k[i] = @intCast(i);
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
    const dbl_args: MultiAggArgs = .{
        .inputs = &inputs,
        .metas = &.{meta},
        .aggregate = "count(*) AS c, sum(d) AS sd",
        .group_by = "k",
        .parallelism = 4,
    };
    const expr_parser = @import("../expr/parser.zig");
    const calls = try expr_parser.parseAggList(a, dbl_args.aggregate, &meta, null);
    const key_items = try expr_parser.parseGroupByOf(a, dbl_args.group_by.?, &meta, null, &.{});
    const keys = try a.alloc(expr_ast.Expr, key_items.len);
    for (key_items, keys) |item, *dst| dst.* = item.expr;
    const outputs = [_]BoundOutputColumn{
        .{ .source = .{ .key = 0 }, .name = "k" },
        .{ .source = .{ .agg = 0 }, .name = "c" },
        .{ .source = .{ .agg = 1 }, .name = "sd" },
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

    // 1. Dense incumbent protected before sampling.
    {
        var budget: core_memory.SharedBudget = .{ .limit = 512 << 20 };
        var args = dbl_args;
        args.ledger = &budget;
        const dec = try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, keys, &outputs, .{
            .lo = 4096,
            .hi = 4096,
            .confidence = .upper_bound,
            .covered_rows = @intCast(meta.num_rows),
            .entries = 4096 * 200,
        }, 1.0, true, 4);
        try testing.expect(!dec.use_direct);
        try testing.expectEqualStrings("dense_protected", dec.reason);
        try testing.expectEqual(@as(usize, 0), dec.sample_rows);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    // 2. Coded DOUBLE incumbent protected before sampling.
    {
        var budget: core_memory.SharedBudget = .{ .limit = 512 << 20 };
        var args = dbl_args;
        args.ledger = &budget;
        const dec = try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, keys, &outputs, .{
            .lo = 50_000,
            .hi = 500_000,
            .confidence = .upper_bound,
            .covered_rows = @intCast(meta.num_rows),
            .entries = 500_000,
        }, 1.0, false, 4);
        try testing.expect(!dec.use_direct);
        try testing.expectEqualStrings("coded_f64_incumbent", dec.reason);
        try testing.expectEqual(@as(usize, 0), dec.sample_rows);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    // 3. Uncovered high-card DOUBLE samples cleanly, releases sampling budget, and respects tight headroom.
    {
        var tight: core_memory.SharedBudget = .{ .limit = 2 << 20 };
        var args = dbl_args;
        args.max_memory = 2 << 20;
        args.ledger = &tight;
        const dec_tight = try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, keys, &outputs, .{
            .lo = 4096,
            .hi = 819_200,
            .confidence = .unknown,
            .covered_rows = 0,
            .entries = 0,
        }, 1.0, false, 4);
        try testing.expect(!dec_tight.use_direct);
        try testing.expectEqualStrings("insufficient_headroom", dec_tight.reason);
        try testing.expectEqual(@as(usize, 0), tight.used.load(.monotonic));

        var roomy: core_memory.SharedBudget = .{ .limit = 1 << 30 };
        args.max_memory = 1 << 30;
        args.ledger = &roomy;
        const dec_ok = try selectForAuto(gpa, a, args, &.{meta}, &plan, sp, work, calls, keys, &outputs, .{
            .lo = 4096,
            .hi = 819_200,
            .confidence = .unknown,
            .covered_rows = 0,
            .entries = 0,
        }, 1.0, false, 4);
        try testing.expect(dec_ok.use_direct);
        try testing.expectEqualStrings("direct_f64_det", dec_ok.reason);
        try testing.expectEqual(@as(usize, 4096), dec_ok.sample_rows);
        try testing.expectEqual(@as(usize, 0), roomy.used.load(.monotonic));
        try testing.expect(roomy.peak.load(.monotonic) > 0);
    }
}
