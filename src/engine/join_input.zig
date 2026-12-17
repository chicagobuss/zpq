//! Join stage plan descriptors, streaming consumer seam, and build-side schema/data loading.

const std = @import("std");
const local_fs = @import("../local_fs.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const schema_tree = @import("../core/parquet/schema_tree.zig");
const column_mod = @import("../core/parquet/column.zig");
const column_types = @import("../core/parquet/column_types.zig");
const decodeAggColumn = @import("../core/consumer/agg_column.zig").decodeAggColumn;
const checkRowShape = @import("../core/consumer/column.zig").checkRowShape;
const expr_eval = @import("../core/expr/eval.zig");
const Diag = @import("../core/diag.zig").Diag;
const decimal_mod = @import("../core/parquet/decimal.zig");
const expr_ast = @import("../core/expr/ast.zig");
const filter_eval = @import("../core/filter/eval.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const hash_join = @import("../core/join/hash_join.zig");
const syntax = @import("../core/expr/syntax.zig");
const engine_types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const lane_load = @import("lane_load.zig");

pub const Column = filter_eval.Batch.Column;
pub const LaneTag = lane_load.LaneTag;
pub const CHUNK_ROWS: usize = 65_536;

pub const Error = error{ JoinAborted, BadColumn, UnsupportedColumnType } ||
    hash_join.BuildError ||
    hash_join.ProbeError ||
    engine_types.Error;

/// An INT96 or a FLOAT16 reads as another type than its file stores, so no lane here holds one: a table with such a
/// column joins through its own query (`sql_join_run.load`).
pub fn validateReadableColumn(elem: schema.SchemaElement, dec: ?expr_ast.Dec) !void {
    const phys = elem.type orelse return error.BadColumn;
    if (phys == .INT96) return error.UnsupportedColumnType;
    if (phys == .FIXED_LEN_BYTE_ARRAY and dec == null and !lane_load.fixedBytes(elem)) return error.UnsupportedColumnType;
}

pub const Input = union(enum) { mem: *const mem_stage.MemTable, parquet: *const ParquetSource };
pub const KeyPair = struct { left_step: usize = 0, left_col: usize, right_col: usize };

pub const StepKind = enum {
    inner,
    left,
};

pub const ResidualCol = struct {
    side: usize,
    col: usize,
    name: []const u8,
};

pub const ResidualSpec = struct {
    cols: []const ResidualCol,
    predicate: syntax.Predicate,
};

pub const PassMode = struct {
    probe_matched: ?[]std.atomic.Value(u64) = null,
    final_slice: bool = true,
};

pub const StepSpec = struct {
    build: Input,
    kind: StepKind = .inner,
    keys: []const KeyPair,
    residual: ?ResidualSpec = null,
};
pub const OutCol = struct { side: usize, col: usize, name: []const u8 };

pub const Plan = struct {
    probe: Input,
    steps: []const StepSpec,
    outputs: []const OutCol,
    /// The file the joined rows end in; without one they are a table in memory, or don't fit.
    spill_path: ?[]const u8 = null,
    /// Hard output-byte cap enforced while emitting rows when a keyless cross join can multiply rows.
    max_output_bytes: ?u64 = null,
    pass: PassMode = .{},
    probe_calls_out: ?*usize = null,
    threads: usize = 1,
    diag: ?*Diag = null,
};

pub fn sideCanNull(steps: []const StepSpec, side: usize) bool {
    return side > 0 and side <= steps.len and steps[side - 1].kind == .left;
}

/// Joined row batch handed to a consumer without materializing combined tuples first.
/// `side_rows[0]` indexes `probe_cols`; `side_rows[1 + s]` indexes `build_cols[s]`.
pub const MatchedBatch = struct {
    /// Which of the runner's workers hands it over, below the `workers` of `Consumer.begin`.
    worker: usize = 0,
    chunk_id: usize,
    probe_cols: []const Column,
    build_cols: []const []const Column,
    side_rows: []const []const u32,
    len: usize,
};

pub const Consumer = struct {
    ptr: *anyopaque,
    consume: *const fn (ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void,
    finish_chunk: *const fn (ptr: *anyopaque, chunk_id: usize) anyerror!void,
    wait_window: ?*const fn (ptr: *anyopaque, chunk_id: usize) anyerror!void = null,
    consume_count: ?*const fn (ptr: *anyopaque, chunk_id: usize, count: u64) anyerror!void = null,
    /// Job `job` failed. The jobs below it still run, so the error reported is the first in input order.
    on_abort: ?*const fn (ptr: *anyopaque, job: usize) void = null,
    /// Once, when the inputs are open and the builds done. A job is what one worker takes at a time, in input order: a
    /// Parquet probe's row group, or a chunk of a probe in memory. Neither depends on `workers`.
    begin: ?*const fn (ptr: *anyopaque, workers: usize, jobs: usize) anyerror!void = null,
    /// Around each job, one with no rows too. `start_job` may wait for the jobs below to finish: the worker holds no
    /// decoded rows yet, so none of them waits for it. The job's rows are readable until `finish_job` returns.
    start_job: ?*const fn (ptr: *anyopaque, worker: usize, job: usize) anyerror!void = null,
    finish_job: ?*const fn (ptr: *anyopaque, worker: usize, job: usize) anyerror!void = null,
    /// What a worker needs beside its decoded rows. A tight limit runs fewer workers.
    worker_bytes: usize = 2 << 20,
};

pub fn laneFor(elem: schema.SchemaElement, dec: ?expr_ast.Dec) LaneTag {
    return if (dec != null) .i128 else lane_load.laneOf(elem.type.?);
}

pub const RgSpan = struct {
    file: usize,
    rg: usize,
    row_start: usize,
    num_rows: usize,
    chunk_base: usize,
    num_chunks: usize,
};

pub const ParquetSource = struct {
    arena: std.heap.ArenaAllocator,
    paths: []const []const u8,
    mmaps: []local_fs.Mapped,
    /// Every column at the one type its files settle at (`column_types.settle`).
    metas: []const schema.FileMetaData,
    leaf_elems: []schema.SchemaElement,
    leaf_decs: []?expr_ast.Dec,
    leaf_kinds: []?decimal_mod.Kind,
    rg_spans: []RgSpan,
    total_rows: usize,

    pub fn open(gpa: std.mem.Allocator, paths: []const []const u8) !ParquetSource {
        if (paths.len == 0) return error.NoInputs;
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        errdefer arena_state.deinit();
        const a = arena_state.allocator();

        const mmaps = try a.alloc(local_fs.Mapped, paths.len);
        const metas = try a.alloc(schema.FileMetaData, paths.len);
        var mapped: usize = 0;
        errdefer for (mmaps[0..mapped]) |m| m.unmap();
        for (paths, 0..) |path, fi| {
            mmaps[fi] = try local_fs.mapFile(path);
            mapped = fi + 1;
            metas[fi] = try metadata.open(a, mmaps[fi].bytes);
            if (metadata.schemaMismatch(metas[0].schema.items, metas[fi].schema.items, .values) != null)
                return error.SchemaMismatch;
        }
        const settled = try column_types.settle(a, metas);

        const tree = try schema_tree.SchemaTree.build(a, settled[0].schema.items);
        const ncols = tree.leaves.len;
        const leaf_elems = try a.alloc(schema.SchemaElement, ncols);
        const leaf_decs = try a.alloc(?expr_ast.Dec, ncols);
        const leaf_kinds = try a.alloc(?decimal_mod.Kind, ncols);
        for (tree.leaves, 0..) |leaf, ci| {
            if (leaf.path.len != 1 or leaf.max_rep > 0 or ci + 1 >= settled[0].schema.items.len) return error.BadColumn;
            const elem = settled[0].schema.items[ci + 1];
            if ((elem.num_children orelse 0) > 0 or elem.repetition_type == .REPEATED or elem.type == null) {
                return error.BadColumn;
            }
            const dk = decimal_mod.kindFromSchema(&elem);
            leaf_decs[ci] = if (dk) |k| blk: {
                if (!expr_ast.Dec.valid(k.precision, k.scale)) return error.JoinKeyType;
                break :blk .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) };
            } else null;
            leaf_elems[ci] = elem;
            leaf_kinds[ci] = dk;
        }

        var spans: std.ArrayList(RgSpan) = .empty;
        var total_rows: usize = 0;
        var total_chunks: usize = 0;
        for (metas, 0..) |*m, fi| for (m.row_groups.items, 0..) |*rg, ri| {
            if (rg.num_rows < 0) return error.BadColumn;
            const nr: usize = @intCast(rg.num_rows);
            const nc = if (nr == 0) 0 else std.math.divCeil(usize, nr, CHUNK_ROWS) catch unreachable;
            try spans.append(a, .{
                .file = fi,
                .rg = ri,
                .row_start = total_rows,
                .num_rows = nr,
                .chunk_base = total_chunks,
                .num_chunks = nc,
            });
            total_rows += nr;
            total_chunks += nc;
        };
        return .{
            .arena = arena_state,
            .paths = paths,
            .mmaps = mmaps,
            .metas = settled,
            .leaf_elems = leaf_elems,
            .leaf_decs = leaf_decs,
            .leaf_kinds = leaf_kinds,
            .rg_spans = try spans.toOwnedSlice(a),
            .total_rows = total_rows,
        };
    }

    pub fn deinit(self: *ParquetSource) void {
        for (self.mmaps) |m| m.unmap();
        self.arena.deinit();
        self.* = undefined;
    }

    /// `error.InputChanged` once a file changed under its mapping (`local_fs.Mapped.intact`).
    pub fn intact(self: *const ParquetSource) !void {
        for (self.mmaps, self.paths) |m, path| try m.intact(path);
    }

    /// Refuses a read of a column no lane holds, or of one whose files share no type (naming both in `diag`).
    pub fn checkReads(self: *const ParquetSource, need: []const bool, diag: ?*Diag) !void {
        for (need, self.leaf_elems, self.leaf_decs) |n, elem, dec| if (n) try validateReadableColumn(elem, dec);
        if (self.metas.len < 2) return;
        var tmp = std.heap.ArenaAllocator.init(self.arena.child_allocator);
        defer tmp.deinit();
        const names = try tmp.allocator().alloc(struct { name: []const u8 }, self.paths.len);
        for (names, self.paths) |*n, path| n.* = .{ .name = path };
        try column_types.refuse(self.metas, .{ .any = need, .values = need }, names, diag);
    }

    /// Decodes `need` columns across `rgs` (`rows_total` rows from `base_row`) into `cols_out`.
    /// When `shared_arena` is null, allocates persistent per-column `ColOwner`s into `owners_out`.
    pub fn decodeRgs(
        self: *const ParquetSource,
        gpa: std.mem.Allocator,
        budget: *core_memory.SharedBudget,
        shared_arena: ?*std.heap.ArenaAllocator,
        rgs: []const RgSpan,
        base_row: usize,
        rows_total: usize,
        need: []const bool,
        cols_out: []Column,
        owners_out: ?[]?*mem_stage.ColOwner,
        threads: usize,
    ) !void {
        var tmp = std.heap.ArenaAllocator.init(gpa);
        defer tmp.deinit();
        const a = tmp.allocator();

        var need_list: std.ArrayList(usize) = .empty;
        for (need, 0..) |n, ci| if (n) {
            try validateReadableColumn(self.leaf_elems[ci], self.leaf_decs[ci]);
            try need_list.append(a, ci);
        };
        const need_idx = need_list.items;
        if (need_idx.len == 0) return;

        const col_defs = try a.alloc(?[]u32, need_idx.len);
        const col_hn = try a.alloc(std.atomic.Value(bool), need_idx.len);
        const tmp_cols = try a.alloc(Column, need_idx.len);
        const dst_allocs = try a.alloc(std.mem.Allocator, need_idx.len);
        for (need_idx, 0..) |ci, oi| {
            const ca = if (shared_arena) |sa| sa.allocator() else blk: {
                const owner = try mem_stage.ColOwner.create(gpa, budget);
                owners_out.?[ci] = owner;
                break :blk owner.allocator();
            };
            dst_allocs[oi] = ca;
            col_hn[oi] = .init(false);
            const elem = self.leaf_elems[ci];
            const nl = (elem.repetition_type orelse .REQUIRED) != .REQUIRED;
            col_defs[oi] = if (nl and rows_total > 0) try ca.alloc(u32, rows_total) else null;
            tmp_cols[oi] = try lane_load.allocColumn(
                ca,
                laneFor(elem, self.leaf_decs[ci]),
                rows_total,
                col_defs[oi],
                @intFromBool(nl),
            );
        }

        const n_rgs = rgs.len;
        const n_jobs = need_idx.len * n_rgs;
        if (n_jobs > 0 and rows_total > 0) {
            const jobs = try a.alloc(lane_load.Job, n_jobs);
            for (0..need_idx.len) |oi| for (0..n_rgs) |ri| {
                jobs[oi * n_rgs + ri] = .{ .ci = oi, .ri = ri };
            };
            defer for (jobs) |*j| j.release(gpa);

            const order = try lane_load.buildJobOrder(a, tmp_cols, n_rgs);
            var cursor: std.atomic.Value(usize) = .init(0);
            const W = struct {
                gpa: std.mem.Allocator,
                budget: *core_memory.SharedBudget,
                src: *const ParquetSource,
                rgs: []const RgSpan,
                base_row: usize,
                need_idx: []const usize,
                cols: []Column,
                col_defs: []const ?[]u32,
                col_hn: []std.atomic.Value(bool),
                jobs: []lane_load.Job,
                order: []const usize,
                cursor: *std.atomic.Value(usize),

                fn run(w: *@This()) void {
                    var sc: core_memory.Charged = .{ .child = w.gpa, .budget = w.budget };
                    var sa = std.heap.ArenaAllocator.init(sc.allocator());
                    defer sa.deinit();
                    while (true) {
                        const slot = w.cursor.fetchAdd(1, .monotonic);
                        if (slot >= w.order.len) return;
                        const job = &w.jobs[w.order[slot]];
                        const sp = w.rgs[job.ri];
                        if (sp.num_rows == 0) continue;
                        const oi = job.ci;
                        const ci = w.need_idx[oi];
                        const meta = &w.src.metas[sp.file];
                        const cm = meta.row_groups.items[sp.rg].columns.items[ci].meta_data orelse {
                            job.err = error.BadColumn;
                            continue;
                        };
                        const chunk = lane_load.chunkOf(w.src.mmaps[sp.file].bytes, cm) catch |e| {
                            job.err = e;
                            continue;
                        };
                        const sink: lane_load.Sink = .{
                            .col = w.cols[oi],
                            .defs = w.col_defs[oi],
                            .has_nulls = &w.col_hn[oi],
                            .kind = w.src.leaf_kinds[ci],
                            .width = lane_load.widthOf(w.src.leaf_elems[ci]),
                        };
                        const opts = column_mod.chunkOptions(.{ .fast_levels = false }, meta, cm);
                        if (meta.widened(cm.path_in_schema.items)) |wide| if (wide.converts()) {
                            decodeConverted(&sa, sink, chunk, cm, meta, &wide.from.element, opts, sp.row_start - w.base_row, sp.num_rows) catch |e| {
                                job.err = e;
                            };
                            continue;
                        };
                        lane_load.decodeChunk(
                            w.gpa,
                            w.budget,
                            &sa,
                            .free_all,
                            sink,
                            job,
                            chunk,
                            cm,
                            meta.storedLevels(cm.path_in_schema.items),
                            opts,
                            sp.row_start - w.base_row,
                            sp.num_rows,
                            error.BadColumn,
                        ) catch |e| {
                            job.err = e;
                        };
                    }
                }
            };
            var max_chunk_bytes: usize = 0;
            for (need_idx) |ci| {
                const elem = self.leaf_elems[ci];
                const lane = laneFor(elem, self.leaf_decs[ci]);
                const nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED;
                for (rgs) |sp| {
                    if (sp.num_rows == 0) continue;
                    const cm = self.metas[sp.file].row_groups.items[sp.rg].columns.items[ci].meta_data orelse continue;
                    const uncomp: usize = @intCast(@max(0, cm.total_uncompressed_size));
                    const est = lane_load.chunkScratchBytes(sp.num_rows, uncomp, lane, nullable);
                    max_chunk_bytes = @max(max_chunk_bytes, est);
                }
            }
            const funded = lane_load.fundedWorkers(threads, order.len, budget.available(), max_chunk_bytes);
            const nw = @min(@as(usize, 64), funded);
            const ws = try a.alloc(W, nw);
            for (ws) |*w| w.* = .{
                .gpa = gpa,
                .budget = budget,
                .src = self,
                .rgs = rgs,
                .base_row = base_row,
                .need_idx = need_idx,
                .cols = tmp_cols,
                .col_defs = col_defs,
                .col_hn = col_hn,
                .jobs = jobs,
                .order = order,
                .cursor = &cursor,
            };
            if (nw > 1) _ = spawn.runTree(W, ws, .{ .stack_size = 1 << 20 }, W.run);
            W.run(&ws[0]);
            for (jobs) |j| if (j.err) |e| return if (e == error.OutOfMemory) error.ExceededMemoryBudget else e;

            const row_starts = try a.alloc(usize, n_rgs);
            for (rgs, row_starts) |sp, *rs| rs.* = sp.row_start - base_row;
            for (0..need_idx.len) |oi| {
                if (tmp_cols[oi] == .string) {
                    const jslice = jobs[oi * n_rgs ..][0..n_rgs];
                    try lane_load.mergeText(gpa, dst_allocs[oi], tmp_cols[oi].string.values, jslice, row_starts);
                }
                lane_load.settle(&tmp_cols[oi], col_hn[oi].load(.monotonic));
            }
        }
        for (need_idx, 0..) |ci, oi| cols_out[ci] = tmp_cols[oi];
    }
};

/// `lane_load.decodeChunk` for a chunk whose file stores another type (`from`) than its column settled at: decoded and
/// converted as a scan's is.
fn decodeConverted(
    scratch: *std.heap.ArenaAllocator,
    sink: lane_load.Sink,
    chunk: []const u8,
    cm: schema.ColumnMetaData,
    meta: *const schema.FileMetaData,
    from: *const schema.SchemaElement,
    opts: column_mod.DecodeOptions,
    row_start: usize,
    n: usize,
) !void {
    _ = scratch.reset(.free_all);
    const a = scratch.allocator();
    var decode_scratch = column_mod.DecodeScratch.init(a);
    const got = try decodeAggColumn(a, chunk, cm, meta, null, opts, &decode_scratch);
    checkRowShape(got, n) catch return error.BadColumn;
    lane_load.recordLevels(sink, got.nullInfo().def_levels, got.nullInfo().max_def, row_start, n);
    switch (sink.col) {
        // Only a column of no type becomes text, and it is all NULL.
        .string => |c| if (from.isNullType()) @memset(@constCast(c.values)[row_start..][0..n], "") else return error.BadColumn,
        .i128 => |c| @memcpy(@constCast(c.values)[row_start..][0..n], (try expr_eval.unscaledView(a, got)).values),
        inline else => |c, tag| switch (got) {
            inline else => |g, stored| if (comptime stored == tag)
                @memcpy(@constCast(c.values)[row_start..][0..n], g.values)
            else
                return error.BadColumn,
        },
    }
}

pub const SideMeta = struct {
    elems: []const schema.SchemaElement,
    decs: []const ?expr_ast.Dec,
    mem_tbl: ?*const mem_stage.MemTable = null,
    pq: ?*const ParquetSource = null,
    rows: usize,
    diag: ?*Diag = null,

    pub fn of(input: Input) SideMeta {
        return switch (input) {
            .mem => |tbl| .{ .elems = tbl.elems, .decs = tbl.decs, .mem_tbl = tbl, .rows = tbl.rows },
            .parquet => |pq| .{ .elems = pq.leaf_elems, .decs = pq.leaf_decs, .pq = pq, .rows = pq.total_rows },
        };
    }
};

/// The schema of a plan's joined rows, a leaf for each output in order, for a query over them to bind to.
pub fn joinedSchema(gpa: std.mem.Allocator, arena: std.mem.Allocator, plan: Plan) !schema.FileMetaData {
    const elems = try arena.alloc(schema.SchemaElement, plan.outputs.len);
    for (0..plan.steps.len + 1) |side| {
        const meta: SideMeta = .of(if (side == 0) plan.probe else plan.steps[side - 1].build);
        const need = try gpa.alloc(bool, meta.elems.len);
        defer gpa.free(need);
        @memset(need, false);
        for (plan.outputs, elems) |out, *e| if (out.side == side) {
            if (out.col >= meta.elems.len) return error.BadColumn;
            need[out.col] = true;
            e.* = try mem_stage.cloneSchemaElem(arena, meta.elems[out.col], out.name);
            if (sideCanNull(plan.steps, out.side)) e.*.repetition_type = .OPTIONAL;
        };
        // Before a query binds to the first file's types: unlike ones are the same refusal in either file order.
        if (meta.pq) |pq| try pq.checkReads(need, plan.diag);
    }
    return mem_stage.metaOf(arena, elems, 0);
}

pub const BuiltStep = struct {
    gpa: std.mem.Allocator,
    cols: []Column,
    owners: []?*mem_stage.ColOwner,
    elems: []const schema.SchemaElement,
    decs: []const ?expr_ast.Dec,
    table: hash_join.Table,

    pub fn deinit(self: *BuiltStep) void {
        self.table.deinit();
        for (self.owners) |o_opt| if (o_opt) |o| o.release();
        if (self.owners.len > 0) self.gpa.free(self.owners);
        if (self.cols.len > 0) self.gpa.free(self.cols);
        self.* = undefined;
    }
};

pub fn buildStep(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    step_idx: usize,
    spec: StepSpec,
    probe_meta: SideMeta,
    prior_steps: []const BuiltStep,
    outputs: []const OutCol,
    later_steps: []const StepSpec,
    threads: usize,
) !BuiltStep {
    const meta: SideMeta = .of(spec.build);

    const ncols = meta.elems.len;
    const keep_cols = try gpa.alloc(bool, ncols);
    defer gpa.free(keep_cols);
    @memset(keep_cols, false);
    for (outputs) |oc| if (oc.side == step_idx + 1) {
        if (oc.col >= ncols) return error.BadColumn;
        keep_cols[oc.col] = true;
    };
    for (later_steps) |later| for (later.keys) |kp| if (kp.left_step == step_idx + 1) {
        if (kp.left_col >= ncols) return error.BadColumn;
        keep_cols[kp.left_col] = true;
    };
    if (spec.residual) |res| for (res.cols) |rc| if (rc.side == step_idx + 1) {
        if (rc.col >= ncols) return error.BadColumn;
        keep_cols[rc.col] = true;
    };
    for (later_steps) |later| if (later.residual) |res| for (res.cols) |rc| if (rc.side == step_idx + 1) {
        if (rc.col >= ncols) return error.BadColumn;
        keep_cols[rc.col] = true;
    };

    const cols = try gpa.alloc(Column, ncols);
    errdefer gpa.free(cols);
    const owners = try gpa.alloc(?*mem_stage.ColOwner, ncols);
    errdefer gpa.free(owners);
    @memset(owners, null);
    errdefer for (owners) |o_opt| if (o_opt) |o| o.release();

    const need_load = try gpa.alloc(bool, ncols);
    defer gpa.free(need_load);
    @memcpy(need_load, keep_cols);

    const key_specs = try gpa.alloc(hash_join.KeySpec, spec.keys.len);
    defer gpa.free(key_specs);
    for (spec.keys, 0..) |kp, ki| {
        if (kp.left_step > step_idx) return error.BadColumn;
        const left_elems = if (kp.left_step == 0) probe_meta.elems else prior_steps[kp.left_step - 1].elems;
        if (kp.left_col >= left_elems.len or kp.right_col >= ncols) return error.BadColumn;
        key_specs[ki] = try hash_join.KeySpec.resolvePair(left_elems[kp.left_col], meta.elems[kp.right_col]);
        need_load[kp.right_col] = true;
    }

    if (meta.mem_tbl) |tbl| {
        @memcpy(cols, tbl.cols);
    } else if (meta.pq) |pq| {
        try pq.checkReads(need_load, probe_meta.diag);
        pq.decodeRgs(gpa, budget, null, pq.rg_spans, 0, pq.total_rows, need_load, cols, owners, threads) catch |e| {
            return if (e == error.OutOfMemory or e == error.ExceededMemoryBudget)
                error.JoinBuildExceedsBudget
            else
                e;
        };
    }

    const b_key_cols = try gpa.alloc(Column, spec.keys.len);
    defer gpa.free(b_key_cols);
    for (spec.keys, 0..) |kp, ki| b_key_cols[ki] = cols[kp.right_col];

    var table = try hash_join.Table.build(gpa, budget, key_specs, b_key_cols, meta.rows, threads);
    errdefer table.deinit();

    for (owners, 0..) |*o_opt, ci| if (!keep_cols[ci]) {
        if (o_opt.*) |o| {
            o.release();
            o_opt.* = null;
        }
    };
    return .{
        .gpa = gpa,
        .cols = cols,
        .owners = owners,
        .elems = meta.elems,
        .decs = meta.decs,
        .table = table,
    };
}
