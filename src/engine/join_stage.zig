//! Hash join stage runner: streams probe chunks through hash tables into a `Consumer` or `JoinSink`.
//!
//! Companion modules:
//!   - `join_input.zig`: plan descriptors, consumer seam (`MatchedBatch`, `Consumer`), build loading, schema checks.
//!   - `join_sink.zig`: bounded `2 * workers` reorder sink assembling `MemTable` or spilling to Parquet.

const std = @import("std");
const schema = @import("../core/schema.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_program = @import("../core/expr/program.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_parser = @import("../core/filter/parser.zig");
const filter_eval = @import("../core/filter/eval.zig");
const filter_selection = @import("../core/filter/selection.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const consumer = @import("../core/consumer.zig");
const hash_join = @import("../core/join/hash_join.zig");
const engine_types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const join_input = @import("join_input.zig");
const join_sink = @import("join_sink.zig");

pub const CHUNK_ROWS = join_input.CHUNK_ROWS;
pub const Error = join_input.Error;
pub const Input = join_input.Input;
pub const KeyPair = join_input.KeyPair;
pub const StepKind = join_input.StepKind;
pub const ResidualCol = join_input.ResidualCol;
pub const ResidualSpec = join_input.ResidualSpec;
pub const PassMode = join_input.PassMode;
pub const StepSpec = join_input.StepSpec;
pub const OutCol = join_input.OutCol;
pub const Plan = join_input.Plan;
pub const MatchedBatch = join_input.MatchedBatch;
pub const Consumer = join_input.Consumer;
pub const Result = join_sink.Result;

const BoundResidual = struct {
    filter: filter_ast.Filter,
    cols: []const ResidualCol,
    lookup: []const ?usize,
};

const Column = join_input.Column;
const RgSpan = join_input.RgSpan;
const SideMeta = join_input.SideMeta;
const ParquetSource = join_input.ParquetSource;
const BuiltStep = join_input.BuiltStep;
const JoinSink = join_sink.JoinSink;

const PAIR_BUF_CAP: usize = 32_768;

const ProbeChunkDesc = struct { chunk_id: usize, mem_lo: usize, num_rows: usize };

const RunnerCtx = struct {
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    io: std.Io,
    plan: Plan,
    probe_meta: SideMeta,
    probe_need: []const bool,
    steps: []const BuiltStep,
    residuals: []const ?BoundResidual,
    build_cols: []const []const Column,
    pq_rg_list: []const RgSpan,
    pq_rg_ests: []const usize = &.{},
    decode_budget: ?*consumer.DecodeBudget = null,
    decode_order_mu: std.Io.Mutex = .init,
    decode_order_cond: std.Io.Condition = .init,
    next_decode_rg: usize = 0,
    chunks: []const ProbeChunkDesc,
    cons: Consumer,
    cursor: std.atomic.Value(usize),
    err_lock: std.Io.Mutex = .init,
    /// The error of the lowest job that failed, `err_job`, which a single worker would have met. Jobs from `fail_job`
    /// on stop; those below it run on.
    first_err: ?anyerror = null,
    err_job: usize = 0,
    fail_job: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    max_rows: ?u64 = null,
    emitted_rows: std.atomic.Value(u64) = .init(0),
    probe_calls: std.atomic.Value(usize) = .init(0),

    fn setError(self: *RunnerCtx, job: usize, e: anyerror) void {
        self.err_lock.lockUncancelable(self.io);
        // A worker the consumer aborted can get here before the one whose error aborted it.
        if (self.first_err == null or (e != error.JoinAborted and
            (self.first_err.? == error.JoinAborted or job < self.err_job)))
        {
            self.first_err = e;
            self.err_job = job;
        }
        _ = self.fail_job.fetchMin(job, .release);
        self.err_lock.unlock(self.io);
        self.decode_order_mu.lockUncancelable(self.io);
        self.decode_order_cond.broadcast(self.io);
        self.decode_order_mu.unlock(self.io);
        if (self.cons.on_abort) |abort_fn| abort_fn(self.cons.ptr, job);
    }

    fn stopped(self: *RunnerCtx, job: usize) bool {
        return job >= self.fail_job.load(.acquire);
    }
};

const WorkerBuffers = struct {
    worker: usize,
    job: usize = 0,
    buf_arena: std.heap.ArenaAllocator,
    charged: core_memory.Charged,
    cascade_arenas: []std.heap.ArenaAllocator,
    cascade_inited: usize = 0,
    res_arenas: []std.heap.ArenaAllocator,
    res_inited: usize = 0,
    scratches: []hash_join.ProbeScratch,
    pairs: []hash_join.Pairs,
    side_stacks: [][][]u32,
    out_stacks: [][][]u32,
    res_tmp_idx: []u32,
    mb_slices: [][]const u32,
    key_cols_buf: [][]Column,

    fn init(gpa: std.mem.Allocator, budget: *core_memory.SharedBudget, steps: []const StepSpec, worker: usize) !WorkerBuffers {
        const k = steps.len;
        var ba = std.heap.ArenaAllocator.init(gpa);
        errdefer ba.deinit();
        const a = ba.allocator();
        const scratches = try a.alloc(hash_join.ProbeScratch, k);
        for (scratches) |*sc| sc.* = hash_join.ProbeScratch.init(gpa, budget);
        const pairs = try a.alloc(hash_join.Pairs, k);
        for (pairs) |*p| p.* = .{ .probe = try a.alloc(u32, PAIR_BUF_CAP), .build = try a.alloc(u32, PAIR_BUF_CAP) };
        const side_stacks = try a.alloc([][]u32, k);
        const out_stacks = try a.alloc([][]u32, k);
        for (side_stacks, out_stacks, 0..) |*arr, *oarr, s| {
            arr.* = try a.alloc([]u32, s + 2);
            for (arr.*) |*b| b.* = try a.alloc(u32, PAIR_BUF_CAP);
            oarr.* = try a.alloc([]u32, s + 2);
            for (oarr.*) |*b| b.* = try a.alloc(u32, PAIR_BUF_CAP);
        }
        const key_cols_buf = try a.alloc([]Column, k);
        for (steps, key_cols_buf) |sp, *kc| kc.* = try a.alloc(Column, sp.keys.len);
        return .{
            .worker = worker,
            .buf_arena = ba,
            .charged = .{ .child = gpa, .budget = budget },
            .cascade_arenas = try a.alloc(std.heap.ArenaAllocator, k),
            .res_arenas = try a.alloc(std.heap.ArenaAllocator, k),
            .scratches = scratches,
            .pairs = pairs,
            .side_stacks = side_stacks,
            .out_stacks = out_stacks,
            .res_tmp_idx = try a.alloc(u32, PAIR_BUF_CAP),
            .mb_slices = try a.alloc([]const u32, k + 1),
            .key_cols_buf = key_cols_buf,
        };
    }

    fn initCascadeArenas(self: *WorkerBuffers) void {
        for (self.cascade_arenas) |*ca| {
            ca.* = std.heap.ArenaAllocator.init(self.charged.allocator());
            self.cascade_inited += 1;
        }
        for (self.res_arenas) |*ra| {
            ra.* = std.heap.ArenaAllocator.init(self.charged.allocator());
            self.res_inited += 1;
        }
    }

    fn deinit(self: *WorkerBuffers) void {
        for (self.cascade_arenas[0..self.cascade_inited]) |*ca| ca.deinit();
        for (self.res_arenas[0..self.res_inited]) |*ra| ra.deinit();
        for (self.scratches) |*sc| sc.deinit();
        self.buf_arena.deinit();
        self.* = undefined;
    }
};

fn runWorker(ctx: *RunnerCtx, worker: usize) void {
    var wb = WorkerBuffers.init(ctx.gpa, ctx.budget, ctx.plan.steps, worker) catch |e| {
        ctx.setError(0, e);
        return;
    };
    wb.initCascadeArenas();
    defer wb.deinit();

    const ncols = ctx.probe_meta.elems.len;
    const probe_cols = wb.buf_arena.allocator().alloc(Column, ncols) catch |e| {
        ctx.setError(0, e);
        return;
    };
    const rg_cols = wb.buf_arena.allocator().alloc(Column, ncols) catch |e| {
        ctx.setError(0, e);
        return;
    };
    var rg_charged: core_memory.Charged = .{ .child = ctx.gpa, .budget = ctx.budget };
    var rg_arena = std.heap.ArenaAllocator.init(rg_charged.allocator());
    defer rg_arena.deinit();

    const jobs = if (ctx.probe_meta.pq != null) ctx.pq_rg_list.len else ctx.chunks.len;
    while (true) {
        const job = ctx.cursor.fetchAdd(1, .monotonic);
        if (job >= jobs or ctx.stopped(job)) return;
        runJob(ctx, &wb, &rg_charged, &rg_arena, rg_cols, probe_cols, job) catch |e| return ctx.setError(job, e);
    }
}

fn runJob(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    rg_charged: *core_memory.Charged,
    rg_arena: *std.heap.ArenaAllocator,
    rg_cols: []Column,
    probe_cols: []Column,
    job: usize,
) !void {
    wb.job = job;
    if (ctx.cons.start_job) |start| try start(ctx.cons.ptr, wb.worker, job);
    if (ctx.probe_meta.pq != null) return processParquetRg(ctx, wb, rg_charged, rg_arena, rg_cols, probe_cols, job);
    const desc = ctx.chunks[job];
    if (ctx.cons.wait_window) |wf| try wf(ctx.cons.ptr, desc.chunk_id);
    for (ctx.probe_meta.mem_tbl.?.cols, ctx.probe_need, probe_cols) |c, needed, *dst|
        dst.* = if (needed) try c.sliceRows(desc.mem_lo, desc.num_rows) else c;
    try processProbeChunk(ctx, wb, desc.chunk_id, desc.mem_lo, probe_cols, desc.num_rows);
    if (ctx.cons.finish_job) |finish| try finish(ctx.cons.ptr, wb.worker, job);
}

fn processParquetRg(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    rg_charged: *core_memory.Charged,
    rg_arena: *std.heap.ArenaAllocator,
    full_rg_cols: []Column,
    probe_cols: []Column,
    rg_idx: usize,
) !void {
    const pq = ctx.probe_meta.pq.?;
    const sp = ctx.pq_rg_list[rg_idx];
    const has_work = sp.num_rows > 0 and sp.num_chunks > 0;
    if (has_work) if (ctx.cons.wait_window) |wf| try wf(ctx.cons.ptr, sp.chunk_base);

    const db_opt = ctx.decode_budget;
    const est = if (ctx.pq_rg_ests.len > rg_idx) ctx.pq_rg_ests[rg_idx] else 0;
    if (db_opt != null) {
        ctx.decode_order_mu.lockUncancelable(ctx.io);
        while (!ctx.stopped(rg_idx) and rg_idx != ctx.next_decode_rg) {
            ctx.decode_order_cond.waitUncancelable(ctx.io, &ctx.decode_order_mu);
        }
        ctx.decode_order_mu.unlock(ctx.io);
        if (ctx.stopped(rg_idx)) return error.JoinAborted;
    }
    var held_est: usize = 0;
    if (db_opt) |db| {
        defer {
            ctx.decode_order_mu.lockUncancelable(ctx.io);
            ctx.next_decode_rg = rg_idx + 1;
            ctx.decode_order_cond.broadcast(ctx.io);
            ctx.decode_order_mu.unlock(ctx.io);
        }
        if (has_work and est > 0) {
            db.acquire(est) catch |e| {
                return if (e == error.RowGroupTooLarge) error.ExceededMemoryBudget else e;
            };
            held_est = est;
        }
    }
    defer if (db_opt) |db| if (held_est > 0) db.release(held_est);
    defer _ = rg_arena.reset(.free_all);

    if (!has_work) {
        if (ctx.cons.finish_job) |finish| try finish(ctx.cons.ptr, wb.worker, rg_idx);
        return;
    }
    if (ctx.stopped(rg_idx)) return error.JoinAborted;

    rg_charged.refused.store(false, .monotonic);
    pq.decodeRgs(
        ctx.gpa,
        ctx.budget,
        rg_arena,
        &.{sp},
        sp.row_start,
        sp.num_rows,
        ctx.probe_need,
        full_rg_cols,
        null,
        1,
    ) catch |e| {
        return if (e == error.OutOfMemory or rg_charged.refused.load(.monotonic)) error.ExceededMemoryBudget else e;
    };

    for (0..sp.num_chunks) |sub| {
        const chunk_id = sp.chunk_base + sub;
        if (sub > 0) if (ctx.cons.wait_window) |wf| try wf(ctx.cons.ptr, chunk_id);
        const lo = sub * CHUNK_ROWS;
        const n = @min(CHUNK_ROWS, sp.num_rows - lo);
        for (ctx.probe_need, 0..) |needed, ci| {
            probe_cols[ci] = if (needed) try full_rg_cols[ci].sliceRows(lo, n) else undefined;
        }
        try processProbeChunk(ctx, wb, chunk_id, sp.row_start + lo, probe_cols, n);
    }
    if (ctx.cons.finish_job) |finish| try finish(ctx.cons.ptr, wb.worker, rg_idx);
}

fn processProbeChunk(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    chunk_id: usize,
    chunk_row_start: usize,
    probe_cols: []const Column,
    rows: usize,
) !void {
    const step0 = &ctx.steps[0];
    const keys0 = wb.key_cols_buf[0];
    for (ctx.plan.steps[0].keys, 0..) |kp, ki| keys0[ki] = probe_cols[kp.left_col];

    const chunk0 = try step0.table.prepareProbe(&wb.scratches[0], keys0, rows);
    if (ctx.steps.len == 1 and ctx.plan.steps[0].kind == .inner and ctx.residuals[0] == null) if (ctx.cons.consume_count) |cc| {
        try cc(ctx.cons.ptr, chunk_id, try step0.table.countMatches(&chunk0, null));
        try ctx.cons.finish_chunk(ctx.cons.ptr, chunk_id);
        return;
    };

    if (ctx.plan.steps[0].kind == .inner and ctx.residuals[0] == null) {
        var cursor0: hash_join.Cursor = .{};
        var pairs0 = &wb.pairs[0];
        while (true) {
            if (ctx.stopped(wb.job)) return error.JoinAborted;
            pairs0.len = 0;
            _ = ctx.probe_calls.fetchAdd(1, .monotonic);
            const done = try step0.table.probe(&chunk0, null, &cursor0, pairs0);
            if (pairs0.len > 0) {
                const side_rows = wb.side_stacks[0];
                @memcpy(side_rows[0][0..pairs0.len], pairs0.probe[0..pairs0.len]);
                @memcpy(side_rows[1][0..pairs0.len], pairs0.build[0..pairs0.len]);
                try cascadeOrEmit(ctx, wb, chunk_id, probe_cols, 1, side_rows, pairs0.len);
            }
            if (done) break;
        }
    } else {
        try probeLeftOrResidual(ctx, wb, chunk_id, chunk_row_start, probe_cols, 0, &chunk0, null, rows);
    }
    try ctx.cons.finish_chunk(ctx.cons.ptr, chunk_id);
}

inline fn atomicBitSet(bits: []std.atomic.Value(u64), idx: usize) bool {
    const mask = @as(u64, 1) << @as(u6, @intCast(idx & 63));
    return (bits[idx >> 6].load(.monotonic) & mask) != 0;
}

inline fn setAtomicBit(bits: []std.atomic.Value(u64), idx: usize) void {
    const mask = @as(u64, 1) << @as(u6, @intCast(idx & 63));
    if ((bits[idx >> 6].load(.monotonic) & mask) == 0) {
        _ = bits[idx >> 6].fetchOr(mask, .acq_rel);
    }
}

fn evalResidual(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    step_idx: usize,
    probe_cols: []const Column,
    prev_rows: ?[][]u32,
    pairs: *const hash_join.Pairs,
    res: BoundResidual,
) !filter_selection.SelectionVector {
    _ = wb.res_arenas[step_idx].reset(.retain_capacity);
    const ra = wb.res_arenas[step_idx].allocator();
    const res_cols = try ra.alloc(Column, res.cols.len);
    for (res.cols, res_cols) |rc, *dst| {
        const src = if (rc.side == 0) probe_cols[rc.col] else ctx.build_cols[rc.side - 1][rc.col];
        const idx = if (rc.side == step_idx + 1)
            pairs.build[0..pairs.len]
        else if (prev_rows) |pr| blk: {
            const tmp = wb.res_tmp_idx[0..pairs.len];
            for (pairs.probe[0..pairs.len], tmp) |pi, *d| d.* = pr[rc.side][pi];
            break :blk tmp;
        } else pairs.probe[0..pairs.len];
        const can_null = join_input.sideCanNull(ctx.plan.steps[0..step_idx], rc.side);
        dst.* = (if (can_null)
            gatherColumnMaybeNull(ra, src, idx)
        else
            gatherColumn(ra, src, idx)) catch |e| {
            return if (e == error.OutOfMemory and wb.charged.refused.load(.monotonic))
                error.ExceededMemoryBudget
            else
                e;
        };
    }
    var sel = try filter_selection.SelectionVector.init(ra, pairs.len);
    try filter_eval.evaluate(res.filter, &.{ .cols = res_cols, .num_rows = pairs.len }, &sel, res.lookup, ra);
    return sel;
}

fn probeLeftOrResidual(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    chunk_id: usize,
    chunk_row_start: usize,
    probe_cols: []const Column,
    step_idx: usize,
    pchunk: *const hash_join.ProbeChunk,
    prev_rows: ?[][]u32,
    probe_len: usize,
) anyerror!void {
    const step = &ctx.steps[step_idx];
    const is_left = ctx.plan.steps[step_idx].kind == .left;
    const emit_unmatched = is_left and (step_idx > 0 or ctx.plan.pass.final_slice);
    const pm = if (step_idx == 0) ctx.plan.pass.probe_matched else null;
    const res_opt = ctx.residuals[step_idx];
    const out_rows = wb.out_stacks[step_idx];
    var out_len: usize = 0;

    var cursor: hash_join.Cursor = .{};
    var pairs = &wb.pairs[step_idx];
    var emitted_up_to: usize = 0;
    var cur_p: usize = std.math.maxInt(usize);
    var cur_matched = false;

    const emitRow = struct {
        inline fn push(
            c: *RunnerCtx,
            w: *WorkerBuffers,
            cid: usize,
            pc: []const Column,
            sidx: usize,
            pr_opt: ?[][]u32,
            orows: [][]u32,
            olen: *usize,
            p: usize,
            b: u32,
        ) !void {
            if (pr_opt) |pr| {
                for (0..sidx + 1) |s| orows[s][olen.*] = pr[s][p];
            } else {
                orows[0][olen.*] = @intCast(p);
            }
            orows[sidx + 1][olen.*] = b;
            olen.* += 1;
            if (olen.* == PAIR_BUF_CAP) {
                try cascadeOrEmit(c, w, cid, pc, sidx + 1, orows, olen.*);
                olen.* = 0;
            }
        }
    }.push;

    while (true) {
        if (ctx.stopped(wb.job)) return error.JoinAborted;
        pairs.len = 0;
        _ = ctx.probe_calls.fetchAdd(1, .monotonic);
        const done = try step.table.probe(pchunk, null, &cursor, pairs);
        if (pairs.len > 0) {
            const sel_opt: ?filter_selection.SelectionVector = if (res_opt) |res|
                try evalResidual(ctx, wb, step_idx, probe_cols, prev_rows, pairs, res)
            else
                null;
            for (0..pairs.len) |k| {
                const p: usize = pairs.probe[k];
                if (p != cur_p) {
                    if (cur_p != std.math.maxInt(usize)) {
                        if (!cur_matched and emit_unmatched) {
                            if (pm == null or !atomicBitSet(pm.?, chunk_row_start + cur_p)) {
                                try emitRow(ctx, wb, chunk_id, probe_cols, step_idx, prev_rows, out_rows, &out_len, cur_p, hash_join.EMPTY);
                            }
                        }
                        emitted_up_to = cur_p + 1;
                    }
                    if (emit_unmatched) {
                        for (emitted_up_to..p) |u| {
                            if (pm == null or !atomicBitSet(pm.?, chunk_row_start + u)) {
                                try emitRow(ctx, wb, chunk_id, probe_cols, step_idx, prev_rows, out_rows, &out_len, u, hash_join.EMPTY);
                            }
                        }
                    }
                    emitted_up_to = p;
                    cur_p = p;
                    cur_matched = false;
                }
                const survived = if (sel_opt) |sel| sel.isActive(k) else true;
                if (survived) {
                    cur_matched = true;
                    if (pm) |bits| setAtomicBit(bits, chunk_row_start + p);
                    try emitRow(ctx, wb, chunk_id, probe_cols, step_idx, prev_rows, out_rows, &out_len, p, pairs.build[k]);
                }
            }
        }
        if (done) break;
    }

    if (cur_p != std.math.maxInt(usize)) {
        if (!cur_matched and emit_unmatched) {
            if (pm == null or !atomicBitSet(pm.?, chunk_row_start + cur_p)) {
                try emitRow(ctx, wb, chunk_id, probe_cols, step_idx, prev_rows, out_rows, &out_len, cur_p, hash_join.EMPTY);
            }
        }
        emitted_up_to = cur_p + 1;
    }
    if (emit_unmatched) {
        for (emitted_up_to..probe_len) |u| {
            if (pm == null or !atomicBitSet(pm.?, chunk_row_start + u)) {
                try emitRow(ctx, wb, chunk_id, probe_cols, step_idx, prev_rows, out_rows, &out_len, u, hash_join.EMPTY);
            }
        }
    }
    if (out_len > 0) {
        try cascadeOrEmit(ctx, wb, chunk_id, probe_cols, step_idx + 1, out_rows, out_len);
    }
}

fn cascadeOrEmit(
    ctx: *RunnerCtx,
    wb: *WorkerBuffers,
    chunk_id: usize,
    probe_cols: []const Column,
    step_idx: usize,
    prev_rows: [][]u32,
    prev_len: usize,
) anyerror!void {
    if (step_idx == ctx.steps.len) {
        if (ctx.stopped(wb.job)) return error.JoinAborted;
        if (ctx.max_rows) |limit| {
            if (ctx.emitted_rows.fetchAdd(prev_len, .monotonic) +| prev_len > limit)
                return error.ExceededMemoryBudget;
        }
        for (prev_rows, wb.mb_slices) |r, *dst| dst.* = r[0..prev_len];
        const mb: MatchedBatch = .{
            .worker = wb.worker,
            .chunk_id = chunk_id,
            .probe_cols = probe_cols,
            .build_cols = ctx.build_cols,
            .side_rows = wb.mb_slices,
            .len = prev_len,
        };
        return ctx.cons.consume(ctx.cons.ptr, &mb);
    }

    _ = wb.cascade_arenas[step_idx].reset(.retain_capacity);
    const ca = wb.cascade_arenas[step_idx].allocator();
    const step = &ctx.steps[step_idx];
    const kcols = wb.key_cols_buf[step_idx];
    for (ctx.plan.steps[step_idx].keys, 0..) |kp, ki| {
        const src = if (kp.left_step == 0) probe_cols[kp.left_col] else ctx.steps[kp.left_step - 1].cols[kp.left_col];
        const can_null = join_input.sideCanNull(ctx.plan.steps[0..step_idx], kp.left_step);
        kcols[ki] = (if (can_null)
            gatherColumnMaybeNull(ca, src, prev_rows[kp.left_step][0..prev_len])
        else
            gatherColumn(ca, src, prev_rows[kp.left_step][0..prev_len])) catch |e| {
            return if (e == error.OutOfMemory and wb.charged.refused.load(.monotonic))
                error.ExceededMemoryBudget
            else
                e;
        };
    }

    const pchunk = try step.table.prepareProbe(&wb.scratches[step_idx], kcols, prev_len);
    if (step_idx + 1 == ctx.steps.len and ctx.plan.steps[step_idx].kind == .inner and ctx.residuals[step_idx] == null) if (ctx.cons.consume_count) |cc| {
        if (ctx.stopped(wb.job)) return error.JoinAborted;
        return cc(ctx.cons.ptr, chunk_id, try step.table.countMatches(&pchunk, null));
    };
    if (ctx.plan.steps[step_idx].kind == .inner and ctx.residuals[step_idx] == null) {
        var cursor: hash_join.Cursor = .{};
        var pairs = &wb.pairs[step_idx];
        const next_rows = wb.side_stacks[step_idx];
        while (true) {
            if (ctx.stopped(wb.job)) return error.JoinAborted;
            pairs.len = 0;
            _ = ctx.probe_calls.fetchAdd(1, .monotonic);
            const done = try step.table.probe(&pchunk, null, &cursor, pairs);
            if (pairs.len > 0) {
                for (0..step_idx + 1) |s| {
                    const pr = prev_rows[s];
                    const nr = next_rows[s];
                    for (pairs.probe[0..pairs.len], 0..) |idx, k| nr[k] = pr[idx];
                }
                @memcpy(next_rows[step_idx + 1][0..pairs.len], pairs.build[0..pairs.len]);
                try cascadeOrEmit(ctx, wb, chunk_id, probe_cols, step_idx + 1, next_rows, pairs.len);
            }
            if (done) break;
        }
    } else {
        try probeLeftOrResidual(ctx, wb, chunk_id, 0, probe_cols, step_idx, &pchunk, prev_rows, prev_len);
    }
}

fn gatherColumnMaybeNull(a: std.mem.Allocator, src: Column, idx: []const u32) !Column {
    const n = idx.len;
    const src_ni = src.nullInfo();
    var any = false;
    const defs = try a.alloc(u32, n);
    if (src_ni.def_levels) |dl| {
        for (idx, defs) |r, *d| {
            const v: u32 = if (r == hash_join.EMPTY) 0 else @intFromBool(dl[r] >= src_ni.max_def);
            if (v == 0) any = true;
            d.* = v;
        }
    } else {
        for (idx, defs) |r, *d| {
            const v: u32 = @intFromBool(r != hash_join.EMPTY);
            if (v == 0) any = true;
            d.* = v;
        }
    }
    const out_defs: ?[]u32 = if (any) defs else null;
    switch (src) {
        inline else => |c, tag| {
            const T = @typeInfo(@TypeOf(c.values)).pointer.child;
            const empty_val: T = switch (T) {
                bool => false,
                []const u8 => &.{},
                else => 0,
            };
            const out_v = try a.alloc(T, n);
            if (c.codesOnly()) {
                for (idx, out_v) |r, *d| d.* = if (r == hash_join.EMPTY) empty_val else c.dict[c.codes.?[r]];
            } else {
                for (idx, out_v) |r, *d| d.* = if (r == hash_join.EMPTY) empty_val else c.values[r];
            }
            return @unionInit(Column, @tagName(tag), .{
                .values = out_v,
                .def_levels = out_defs,
                .max_def = @intFromBool(out_defs != null),
                .has_nulls = out_defs != null,
            });
        },
    }
}

fn gatherColumn(a: std.mem.Allocator, src: Column, idx: []const u32) !Column {
    const n = idx.len;
    const src_ni = src.nullInfo();
    const defs: ?[]u32 = if (src_ni.def_levels) |dl| blk: {
        var any = false;
        const out_d = try a.alloc(u32, n);
        for (idx, out_d) |r, *d| {
            const v: u32 = @intFromBool(dl[r] >= src_ni.max_def);
            if (v == 0) any = true;
            d.* = v;
        }
        break :blk if (any) out_d else null;
    } else null;

    switch (src) {
        inline else => |c, tag| {
            const T = @typeInfo(@TypeOf(c.values)).pointer.child;
            const out_v = try a.alloc(T, n);
            if (c.codesOnly()) {
                for (idx, out_v) |r, *d| d.* = c.dict[c.codes.?[r]];
            } else {
                for (idx, out_v) |r, *d| d.* = c.values[r];
            }
            return @unionInit(Column, @tagName(tag), .{
                .values = out_v,
                .def_levels = defs,
                .max_def = @intFromBool(defs != null),
                .has_nulls = defs != null,
            });
        },
    }
}

fn runStage(
    gpa: std.mem.Allocator,
    io: std.Io,
    budget: *core_memory.SharedBudget,
    plan: Plan,
    ext_cons: ?Consumer,
) !?Result {
    if (plan.steps.len == 0) return error.BadColumn;
    var probe_meta: SideMeta = .of(plan.probe);
    probe_meta.diag = plan.diag;

    const probe_need = try gpa.alloc(bool, probe_meta.elems.len);
    defer gpa.free(probe_need);
    @memset(probe_need, false);
    for (plan.outputs) |oc| {
        if (oc.side > plan.steps.len) return error.BadColumn;
        if (oc.side == 0) {
            if (oc.col >= probe_meta.elems.len) return error.BadColumn;
            probe_need[oc.col] = true;
        }
    }
    for (plan.steps, 0..) |st, si| {
        for (st.keys) |kp| {
            if (kp.left_step > si) return error.BadColumn;
            if (kp.left_step == 0) {
                if (kp.left_col >= probe_meta.elems.len) return error.BadColumn;
                probe_need[kp.left_col] = true;
            }
        }
        if (st.residual) |res| for (res.cols) |rc| {
            if (rc.side > si + 1) return error.BadColumn;
            if (rc.side == 0) {
                if (rc.col >= probe_meta.elems.len) return error.BadColumn;
                probe_need[rc.col] = true;
            }
        };
    }
    if (probe_meta.pq) |pq| try pq.checkReads(probe_need, plan.diag);

    var built_steps = try gpa.alloc(BuiltStep, plan.steps.len);
    defer gpa.free(built_steps);
    var built_count: usize = 0;
    defer for (built_steps[0..built_count]) |*bs| bs.deinit();

    for (plan.steps, 0..) |st, si| {
        built_steps[si] = try join_input.buildStep(
            gpa,
            budget,
            si,
            st,
            probe_meta,
            built_steps[0..si],
            plan.outputs,
            plan.steps[si + 1 ..],
            plan.threads,
        );
        built_count = si + 1;
    }

    var res_arena = std.heap.ArenaAllocator.init(gpa);
    defer res_arena.deinit();
    const ra = res_arena.allocator();
    const residuals = try ra.alloc(?BoundResidual, plan.steps.len);
    @memset(residuals, null);
    var res_program_charge: usize = 0;
    defer budget.release(res_program_charge);
    for (plan.steps, 0..) |st, si| if (st.residual) |res| {
        const res_elems = try ra.alloc(schema.SchemaElement, res.cols.len);
        const lookup = try ra.alloc(?usize, res.cols.len);
        for (res.cols, res_elems, lookup, 0..) |rc, *e, *lk, idx| {
            const elems = if (rc.side == 0) probe_meta.elems else built_steps[rc.side - 1].elems;
            if (rc.col >= elems.len) return error.BadColumn;
            e.* = try mem_stage.cloneSchemaElem(ra, elems[rc.col], rc.name);
            if (join_input.sideCanNull(plan.steps[0..si], rc.side)) e.*.repetition_type = .OPTIONAL;
            lk.* = idx;
        }
        const res_meta = try mem_stage.metaOf(ra, res_elems, 0);
        var flt = try filter_parser.bindSyntax(ra, res.predicate, &res_meta, plan.diag);
        const roots: expr_program.RowRoots = .{ .filter = &flt };
        res_program_charge += try roots.attach(ra, &res_meta, budget);
        residuals[si] = .{ .filter = flt, .cols = res.cols, .lookup = lookup };
    };

    const out_elems = try gpa.alloc(schema.SchemaElement, plan.outputs.len);
    defer gpa.free(out_elems);
    const out_decs = try gpa.alloc(?expr_ast.Dec, plan.outputs.len);
    defer gpa.free(out_decs);
    const out_can_null = try gpa.alloc(bool, plan.outputs.len);
    defer gpa.free(out_can_null);
    var row_bytes: u64 = 0;
    for (plan.outputs, 0..) |oc, oi| {
        const elems = if (oc.side == 0) probe_meta.elems else built_steps[oc.side - 1].elems;
        const decs = if (oc.side == 0) probe_meta.decs else built_steps[oc.side - 1].decs;
        if (oc.col >= elems.len) return error.BadColumn;
        out_elems[oi] = elems[oc.col];
        if (join_input.sideCanNull(plan.steps, oc.side)) out_elems[oi].repetition_type = .OPTIONAL;
        out_decs[oi] = decs[oc.col];
        out_can_null[oi] = join_input.sideCanNull(plan.steps, oc.side);
        row_bytes += switch (join_input.laneFor(out_elems[oi], out_decs[oi])) {
            .boolean => 1,
            .i32, .f32 => 4,
            .i64, .f64 => 8,
            .i128, .string => 16,
        };
    }
    const max_rows: ?u64 = if (plan.max_output_bytes) |lim| lim / @max(@as(u64, 8), row_bytes) else null;

    const avail_after_build = budget.available();
    const budget_workers: usize = if (ext_cons) |c|
        @max(@as(usize, 1), avail_after_build / c.worker_bytes)
    else
        @max(@as(usize, 1), (avail_after_build -| (4 << 20)) / (8 << 20));
    const max_workers = @min(@max(@as(usize, 1), plan.threads), budget_workers);

    var sink_opt: ?JoinSink = if (ext_cons == null)
        try JoinSink.init(gpa, io, budget, plan.outputs, out_elems, out_decs, out_can_null, plan.spill_path, max_workers)
    else
        null;
    defer if (sink_opt) |*s| s.deinit();
    const cons = ext_cons orelse sink_opt.?.asConsumer();

    var skip_probe = probe_meta.rows == 0;
    for (plan.steps, built_steps[0..built_count]) |st, bs| if (bs.table.num_rows == 0 and st.kind == .inner) {
        skip_probe = true;
    };
    if (!skip_probe) {
        const build_cols = try gpa.alloc([]const Column, built_count);
        defer gpa.free(build_cols);
        for (built_steps[0..built_count], 0..) |bs, i| build_cols[i] = bs.cols;

        var chunks_list: std.ArrayList(ProbeChunkDesc) = .empty;
        defer chunks_list.deinit(gpa);
        const pq_rgs: []const RgSpan = if (probe_meta.pq) |pq| pq.rg_spans else &.{};
        if (probe_meta.mem_tbl) |tbl| {
            var lo: usize = 0;
            var cid: usize = 0;
            while (lo < tbl.rows) {
                const hi = @min(tbl.rows, lo + CHUNK_ROWS);
                try chunks_list.append(gpa, .{ .chunk_id = cid, .mem_lo = lo, .num_rows = hi - lo });
                lo = hi;
                cid += 1;
            }
        }
        const num_jobs = if (probe_meta.pq != null) pq_rgs.len else chunks_list.items.len;
        if (num_jobs > 0) {
            const w_count = @min(max_workers, num_jobs);
            if (cons.begin) |begin| try begin(cons.ptr, w_count, num_jobs);
            const pq_rg_ests: []usize = if (probe_meta.pq != null)
                try gpa.alloc(usize, pq_rgs.len)
            else
                @as([]usize, &.{});
            defer if (probe_meta.pq != null) gpa.free(pq_rg_ests);

            var decode_budget_val: consumer.DecodeBudget = undefined;
            var decode_budget_ptr: ?*consumer.DecodeBudget = null;
            if (probe_meta.pq) |pq| {
                var max_rg_est: usize = 0;
                for (pq_rgs, 0..) |sp, ri| {
                    if (sp.num_rows == 0 or sp.num_chunks == 0) {
                        pq_rg_ests[ri] = 0;
                    } else {
                        const agg_rg: consumer.AggRowGroup = .{
                            .src = .{ .bytes = pq.mmaps[sp.file].bytes, .byte_origin = 0 },
                            .file_index = sp.file,
                            .rg_index = sp.rg,
                            .meta = &pq.metas[sp.file],
                            .rg = &pq.metas[sp.file].row_groups.items[sp.rg],
                            .filter = null,
                            .read = probe_need,
                            .consumed = probe_need,
                        };
                        const est = consumer.decodeEstimate(agg_rg, probe_need, &.{}, false);
                        pq_rg_ests[ri] = est;
                        max_rg_est = @max(max_rg_est, est);
                    }
                }
                const avail = budget.available();
                const base_share = if (ext_cons == null) avail / 3 else (avail * 3) / 4;
                const decode_limit = @min(avail, @max(base_share, max_rg_est));
                decode_budget_val = .{ .limit = decode_limit, .workers = w_count };
                decode_budget_ptr = &decode_budget_val;
            }
            var ctx: RunnerCtx = .{
                .gpa = gpa,
                .budget = budget,
                .io = io,
                .plan = plan,
                .probe_meta = probe_meta,
                .probe_need = probe_need,
                .steps = built_steps[0..built_count],
                .residuals = residuals,
                .build_cols = build_cols,
                .pq_rg_list = pq_rgs,
                .pq_rg_ests = pq_rg_ests,
                .decode_budget = decode_budget_ptr,
                .chunks = chunks_list.items,
                .cons = cons,
                .cursor = .init(0),
                .max_rows = max_rows,
            };
            const W = struct {
                ctx: *RunnerCtx,
                worker: usize,
                fn go(w: *@This()) void {
                    runWorker(w.ctx, w.worker);
                }
            };
            const ws = try gpa.alloc(W, w_count);
            defer gpa.free(ws);
            for (ws, 0..) |*w, i| w.* = .{ .ctx = &ctx, .worker = i };
            // The workers that start take every job; with none, worker 0 runs them here.
            if (w_count == 1 or !spawn.runTree(W, ws, .{ .stack_size = 1 << 20 }, W.go)) ws[0].go();
            if (plan.probe_calls_out) |pco| pco.* = ctx.probe_calls.load(.monotonic);
            if (ctx.first_err) |e| return e;
        }
    }
    if (sink_opt) |*s| return try s.finalize();
    return null;
}

pub fn runWithConsumer(
    gpa: std.mem.Allocator,
    io: std.Io,
    budget: *core_memory.SharedBudget,
    plan: Plan,
    cons: Consumer,
) !void {
    _ = try runStage(gpa, io, budget, plan, cons);
}

pub fn run(gpa: std.mem.Allocator, io: std.Io, budget: *core_memory.SharedBudget, plan: Plan) !Result {
    return (try runStage(gpa, io, budget, plan, null)).?;
}

// ============================================================================
// Tests
// ============================================================================

const local_fs = @import("../local_fs.zig");
const expr_agg = @import("../core/expr/agg.zig");
const engine_write = @import("write.zig");
const test_scratch = @import("../test_scratch.zig");

const TestColDef = struct {
    name: []const u8,
    elem: schema.SchemaElement,
    dec: ?expr_ast.Dec = null,
    col: Column,
};

fn buildTestMemTable(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    defs: []const TestColDef,
    rows: usize,
) !*mem_stage.MemTable {
    const tbl = try gpa.create(mem_stage.MemTable);
    errdefer gpa.destroy(tbl);
    tbl.* = .{
        .gpa = gpa,
        .rows = rows,
        .cols = try gpa.alloc(Column, defs.len),
        .elems = try gpa.alloc(schema.SchemaElement, defs.len),
        .decs = try gpa.alloc(?expr_ast.Dec, defs.len),
        .names = try gpa.alloc([]const u8, defs.len),
        .owners = try gpa.alloc(*mem_stage.ColOwner, defs.len),
        .meta_arena = std.heap.ArenaAllocator.init(gpa),
    };
    const ma = tbl.meta_arena.allocator();
    for (defs, 0..) |d, i| {
        const owner = try mem_stage.ColOwner.create(gpa, budget);
        tbl.owners[i] = owner;
        const ca = owner.allocator();
        tbl.elems[i] = try mem_stage.cloneSchemaElem(ma, d.elem, d.name);
        tbl.names[i] = tbl.elems[i].name;
        tbl.decs[i] = d.dec;

        const ni = d.col.nullInfo();
        const dl: ?[]u32 = if (ni.def_levels) |src_dl| blk: {
            const copy = try ca.alloc(u32, rows);
            @memcpy(copy, src_dl[0..rows]);
            break :blk copy;
        } else null;

        tbl.cols[i] = switch (d.col) {
            .string => |sc| blk: {
                var tb: usize = 0;
                for (sc.values[0..rows]) |s| tb += s.len;
                const blob = if (tb > 0) try ca.alloc(u8, tb) else @as([]u8, &.{});
                const vals = try ca.alloc([]const u8, rows);
                var at: usize = 0;
                for (sc.values[0..rows], vals) |s, *dst| {
                    if (s.len > 0) {
                        @memcpy(blob[at..][0..s.len], s);
                        dst.* = blob[at..][0..s.len];
                        at += s.len;
                    } else {
                        dst.* = &.{};
                    }
                }
                break :blk .{ .string = .{
                    .values = vals,
                    .def_levels = dl,
                    .max_def = ni.max_def,
                    .has_nulls = sc.has_nulls,
                } };
            },
            inline else => |sc, tag| blk: {
                const T = @typeInfo(@TypeOf(sc.values)).pointer.child;
                const vals = try ca.alloc(T, rows);
                @memcpy(vals, sc.values[0..rows]);
                break :blk @unionInit(Column, @tagName(tag), .{
                    .values = vals,
                    .def_levels = dl,
                    .max_def = ni.max_def,
                    .has_nulls = sc.has_nulls,
                });
            },
        };
    }
    return tbl;
}

fn testElem(name: []const u8, phys: schema.Type, nullable: bool, lt: ?schema.LogicalType) schema.SchemaElement {
    return .{
        .name = name,
        .type = phys,
        .type_length = null,
        .repetition_type = if (nullable) .OPTIONAL else .REQUIRED,
        .num_children = null,
        .logical_type = lt,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn testDecElem(name: []const u8, precision: i32, scale: i32) schema.SchemaElement {
    return .{
        .name = name,
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 16,
        .repetition_type = .REQUIRED,
        .num_children = null,
        .precision = precision,
        .scale = scale,
        .field_id = null,
        .logical_type = .{ .DECIMAL = .{ .scale = scale, .precision = precision } },
    };
}

fn expectMemTablesEqual(a: *const mem_stage.MemTable, b: *const mem_stage.MemTable) !void {
    try std.testing.expectEqual(a.rows, b.rows);
    try std.testing.expectEqual(a.cols.len, b.cols.len);
    for (0..a.cols.len) |ci| {
        try std.testing.expectEqual(@as(std.meta.Tag(Column), a.cols[ci]), @as(std.meta.Tag(Column), b.cols[ci]));
        switch (a.cols[ci]) {
            .f64 => |ac| {
                const bc = b.cols[ci].f64;
                for (ac.values[0..a.rows], bc.values[0..b.rows]) |av, bv| {
                    try std.testing.expectEqual(@as(u64, @bitCast(av)), @as(u64, @bitCast(bv)));
                }
            },
            .f32 => |ac| {
                const bc = b.cols[ci].f32;
                for (ac.values[0..a.rows], bc.values[0..b.rows]) |av, bv| {
                    try std.testing.expectEqual(@as(u32, @bitCast(av)), @as(u32, @bitCast(bv)));
                }
            },
            .string => |ac| {
                const bc = b.cols[ci].string;
                for (ac.values[0..a.rows], bc.values[0..b.rows]) |av, bv| {
                    try std.testing.expectEqualStrings(av, bv);
                }
            },
            inline else => |ac, tag| {
                const bc = @field(b.cols[ci], @tagName(tag));
                try std.testing.expectEqualSlices(@TypeOf(ac.values[0]), ac.values[0..a.rows], bc.values[0..b.rows]);
            },
        }
        const adl = a.cols[ci].nullInfo().def_levels;
        const bdl = b.cols[ci].nullInfo().def_levels;
        if (adl != null and bdl != null) {
            try std.testing.expectEqual(a.rows, adl.?.len);
            for (0..a.rows) |r| {
                const an = adl.?[r] < a.cols[ci].nullInfo().max_def;
                const bn = bdl.?[r] < b.cols[ci].nullInfo().max_def;
                try std.testing.expectEqual(an, bn);
            }
        } else if (adl != null or bdl != null) {
            const non_null_dl = adl orelse bdl.?;
            const md = if (adl != null) a.cols[ci].nullInfo().max_def else b.cols[ci].nullInfo().max_def;
            for (non_null_dl[0..a.rows]) |d| try std.testing.expect(d >= md);
        }
    }
}

test "join_stage single-step types, cross-scale decimal keys, and 3-table cascade" {
    const t = std.testing;
    const gpa = t.allocator;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const p_id = [_]i32{ 1, 2, 3, 2 };
    const p_dec = [_]i128{ 10, 25, 30, 25 }; // scale 1: 1.0, 2.5, 3.0, 2.5
    const p_tag = [_][]const u8{ "alpha", "beta", "gamma", "delta" };
    const p_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "pid", .elem = testElem("pid", .INT32, false, null), .col = .{ .i32 = .{ .values = &p_id } } },
        .{
            .name = "pdec",
            .elem = testDecElem("pdec", 10, 1),
            .dec = .{ .precision = 10, .scale = 1 },
            .col = .{ .i128 = .{ .values = &p_dec } },
        },
        .{
            .name = "ptag",
            .elem = testElem("ptag", .BYTE_ARRAY, false, .{ .STRING = .{} }),
            .col = .{ .string = .{ .values = &p_tag } },
        },
    }, 4);
    defer p_tbl.deinit();

    const b0_id = [_]i64{ 2, 1, 2 };
    const b0_dec = [_]i128{ 2500, 1000, 9999 }; // scale 3: 2.500, 1.000, 9.999
    const b0_sub = [_]i32{ 20, 10, 30 };
    const b0_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "b0k", .elem = testElem("b0k", .INT64, false, null), .col = .{ .i64 = .{ .values = &b0_id } } },
        .{
            .name = "b0_dec",
            .elem = testDecElem("b0_dec", 12, 3),
            .dec = .{ .precision = 12, .scale = 3 },
            .col = .{ .i128 = .{ .values = &b0_dec } },
        },
        .{
            .name = "b0_sub",
            .elem = testElem("b0_sub", .INT32, false, null),
            .col = .{ .i32 = .{ .values = &b0_sub } },
        },
    }, 3);
    defer b0_tbl.deinit();

    const b1_sub = [_]i32{ 10, 20 };
    const b1_name = [_][]const u8{ "one", "two" };
    const b1_dl = [_]u32{ 1, 0 };
    const b1_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "b1k", .elem = testElem("b1k", .INT32, false, null), .col = .{ .i32 = .{ .values = &b1_sub } } },
        .{
            .name = "b1_name",
            .elem = testElem("b1_name", .BYTE_ARRAY, true, .{ .STRING = .{} }),
            .col = .{ .string = .{ .values = &b1_name, .def_levels = &b1_dl, .max_def = 1, .has_nulls = true } },
        },
    }, 2);
    defer b1_tbl.deinit();

    const res = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{
            .{
                .build = .{ .mem = b0_tbl },
                .keys = &.{
                    .{ .left_step = 0, .left_col = 0, .right_col = 0 },
                    .{ .left_step = 0, .left_col = 1, .right_col = 1 },
                },
            },
            .{
                .build = .{ .mem = b1_tbl },
                .keys = &.{.{ .left_step = 1, .left_col = 2, .right_col = 0 }},
            },
        },
        .outputs = &.{
            .{ .side = 0, .col = 2, .name = "tag" },
            .{ .side = 1, .col = 2, .name = "sub" },
            .{ .side = 2, .col = 1, .name = "bname" },
        },
        .threads = 2,
    });
    defer res.deinit(gpa);

    const out = res.mem;
    try t.expectEqual(@as(usize, 3), out.rows);
    for ([_][]const u8{ "alpha", "beta", "delta" }, out.cols[0].string.values) |exp_s, got_s| {
        try t.expectEqualStrings(exp_s, got_s);
    }
    try t.expectEqualSlices(i32, &.{ 10, 20, 20 }, out.cols[1].i32.values);
    try t.expectEqual(@as(u32, 1), out.cols[2].string.def_levels.?[0]);
    try t.expectEqual(@as(u32, 0), out.cols[2].string.def_levels.?[1]);
    try t.expectEqual(@as(u32, 0), out.cols[2].string.def_levels.?[2]);
    try t.expectEqualStrings("one", out.cols[2].string.values[0]);
}

test "join_stage 4-table cascade across multiple intermediate probe refills (PAIR_BUF_CAP)" {
    const t = std.testing;
    const gpa = t.allocator;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    // Probe: 100 rows (pk = 1) -> step 0 (10 rows, b0k = 1) => 1,000 rows into step 1.
    // Step 1 (80 rows, 40 matching b1_next = 0 and 40 matching b1_next = 1) => 40,000 rows (> PAIR_BUF_CAP=32,768),
    // forcing cascadeOrEmit(step_idx=1) to probe twice while recursing into step_idx=2 each iteration.
    // Step 2 matches half of b1_tag (even indices) => 20,000 final rows.
    const p_k = try gpa.alloc(i32, 100);
    defer gpa.free(p_k);
    @memset(p_k, 1);
    const p_w = try gpa.alloc(i64, 100);
    defer gpa.free(p_w);
    for (p_w, 0..) |*w, i| w.* = @intCast(i);
    const p_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "pk", .elem = testElem("pk", .INT32, false, null), .col = .{ .i32 = .{ .values = p_k } } },
        .{ .name = "pw", .elem = testElem("pw", .INT64, false, null), .col = .{ .i64 = .{ .values = p_w } } },
    }, 100);
    defer p_tbl.deinit();

    const b0_k: [10]i32 = @splat(1);
    const b0_next = [_]i32{ 0, 1, 0, 1, 0, 1, 0, 1, 0, 1 };
    const b0_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "b0k", .elem = testElem("b0k", .INT32, false, null), .col = .{ .i32 = .{ .values = &b0_k } } },
        .{
            .name = "b0_next",
            .elem = testElem("b0_next", .INT32, false, null),
            .col = .{ .i32 = .{ .values = &b0_next } },
        },
    }, 10);
    defer b0_tbl.deinit();

    const b1_k = try gpa.alloc(i32, 80);
    defer gpa.free(b1_k);
    const b1_next = try gpa.alloc(i32, 80);
    defer gpa.free(b1_next);
    for (0..80) |i| {
        b1_k[i] = @intCast(i % 2);
        b1_next[i] = @intCast(i % 2);
    }
    const b1_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "b1k", .elem = testElem("b1k", .INT32, false, null), .col = .{ .i32 = .{ .values = b1_k } } },
        .{
            .name = "b1_next",
            .elem = testElem("b1_next", .INT32, false, null),
            .col = .{ .i32 = .{ .values = b1_next } },
        },
    }, 80);
    defer b1_tbl.deinit();

    const b2_k = [_]i32{0};
    const b2_val = [_]i64{7};
    const b2_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "b2k", .elem = testElem("b2k", .INT32, false, null), .col = .{ .i32 = .{ .values = &b2_k } } },
        .{ .name = "b2v", .elem = testElem("b2v", .INT64, false, null), .col = .{ .i64 = .{ .values = &b2_val } } },
    }, 1);
    defer b2_tbl.deinit();

    const res = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{
            .{ .build = .{ .mem = b0_tbl }, .keys = &.{.{ .left_step = 0, .left_col = 0, .right_col = 0 }} },
            .{ .build = .{ .mem = b1_tbl }, .keys = &.{.{ .left_step = 1, .left_col = 1, .right_col = 0 }} },
            .{ .build = .{ .mem = b2_tbl }, .keys = &.{.{ .left_step = 2, .left_col = 1, .right_col = 0 }} },
        },
        .outputs = &.{
            .{ .side = 0, .col = 1, .name = "pw" },
            .{ .side = 3, .col = 1, .name = "b2v" },
        },
        .threads = 2,
    });
    defer res.deinit(gpa);

    try t.expectEqual(@as(usize, 20_000), res.mem.rows);
    var sum_pw: i64 = 0;
    for (res.mem.cols[0].i64.values, res.mem.cols[1].i64.values) |pw, b2v| {
        try t.expectEqual(@as(i64, 7), b2v);
        sum_pw += pw;
    }
    // Each probe row (pw=0..99, sum=4950) keeps b0_next in {0,1} (10) -> half of 40 b1 matches have b1_next=0 => 200x.
    try t.expectEqual(@as(i64, 4950 * 200), sum_pw);
}

test "join_stage deterministic across thread counts including f64, strings, and partial pool start" {
    const t = std.testing;
    const gpa = t.allocator;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const n_probe = 140_000;
    const p_k = try gpa.alloc(i32, n_probe);
    defer gpa.free(p_k);
    const p_f = try gpa.alloc(f64, n_probe);
    defer gpa.free(p_f);
    for (0..n_probe) |i| {
        p_k[i] = @intCast((i * 13) % 100);
        p_f[i] = if (i % 7 == 0) -0.0 else @as(f64, @floatFromInt(i)) * 0.25;
    }
    const p_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "k", .elem = testElem("k", .INT32, false, null), .col = .{ .i32 = .{ .values = p_k } } },
        .{ .name = "f", .elem = testElem("f", .DOUBLE, false, null), .col = .{ .f64 = .{ .values = p_f } } },
    }, n_probe);
    defer p_tbl.deinit();

    const n_build = 100;
    const b_k = try gpa.alloc(i32, n_build);
    defer gpa.free(b_k);
    const b_s = try gpa.alloc([]const u8, n_build);
    defer gpa.free(b_s);
    var sb_buf: [100][16]u8 = undefined;
    for (0..n_build) |i| {
        b_k[i] = @intCast((i * 2) % 60);
        b_s[i] = try std.fmt.bufPrint(&sb_buf[i], "val_{d:03}", .{i});
    }
    const b_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "bk", .elem = testElem("bk", .INT32, false, null), .col = .{ .i32 = .{ .values = b_k } } },
        .{
            .name = "bs",
            .elem = testElem("bs", .BYTE_ARRAY, false, .{ .STRING = .{} }),
            .col = .{ .string = .{ .values = b_s } },
        },
    }, n_build);
    defer b_tbl.deinit();

    const outs = [_]OutCol{
        .{ .side = 0, .col = 0, .name = "k" },
        .{ .side = 0, .col = 1, .name = "f" },
        .{ .side = 1, .col = 1, .name = "bs" },
    };
    const steps = [_]StepSpec{.{ .build = .{ .mem = b_tbl }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }};

    const r1 = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &steps,
        .outputs = &outs,
        .threads = 1,
    });
    defer r1.deinit(gpa);
    const r8 = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &steps,
        .outputs = &outs,
        .threads = 8,
    });
    defer r8.deinit(gpa);
    try expectMemTablesEqual(r1.mem, r8.mem);

    spawn.injectFailureAfter(1);
    defer spawn.resetFailure();
    const rpart = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &steps,
        .outputs = &outs,
        .threads = 8,
    });
    defer rpart.deinit(gpa);
    try t.expect(spawn.failuresInjected() > 0);
    spawn.resetFailure();
    try expectMemTablesEqual(r1.mem, rpart.mem);
}

test "join_stage heavy skew across refills, zero-row, and zero-column outputs" {
    const t = std.testing;
    const gpa = t.allocator;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const b_skew = try gpa.alloc(i32, 400);
    defer gpa.free(b_skew);
    @memset(b_skew, 7);
    const p_skew = try gpa.alloc(i32, 400);
    defer gpa.free(p_skew);
    @memset(p_skew, 7);

    const p_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "k", .elem = testElem("k", .INT32, false, null), .col = .{ .i32 = .{ .values = p_skew } } },
    }, 400);
    defer p_tbl.deinit();
    const b_tbl = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "bk", .elem = testElem("bk", .INT32, false, null), .col = .{ .i32 = .{ .values = b_skew } } },
    }, 400);
    defer b_tbl.deinit();

    const r_skew = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{.{ .build = .{ .mem = b_tbl }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 0, .name = "pk" }, .{ .side = 1, .col = 0, .name = "bk" } },
        .threads = 2,
    });
    defer r_skew.deinit(gpa);
    try t.expectEqual(@as(usize, 160_000), r_skew.mem.rows);

    const r_zcol = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{.{ .build = .{ .mem = b_tbl }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{},
        .threads = 1,
    });
    defer r_zcol.deinit(gpa);
    try t.expectEqual(@as(usize, 160_000), r_zcol.mem.rows);
    try t.expectEqual(@as(usize, 0), r_zcol.mem.cols.len);

    const b_nomatch = try buildTestMemTable(gpa, &budget, &.{
        .{ .name = "bk", .elem = testElem("bk", .INT32, false, null), .col = .{ .i32 = .{ .values = &.{999} } } },
    }, 1);
    defer b_nomatch.deinit();
    const r_empty = try run(gpa, t.io, &budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{.{ .build = .{ .mem = b_nomatch }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{.{ .side = 0, .col = 0, .name = "pk" }},
        .threads = 2,
    });
    defer r_empty.deinit(gpa);
    try t.expectEqual(@as(usize, 0), r_empty.mem.rows);
}

test "join_stage spills transparently to Parquet under tight budget with exact readback parity" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const spill_path = try std.fmt.allocPrint(gpa, "{s}/spill/spill.parquet", .{tmp.path});
    defer gpa.free(spill_path);

    var big_budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const n_rows = 20_000;
    const pk = try gpa.alloc(i64, n_rows);
    defer gpa.free(pk);
    const pv = try gpa.alloc(i64, n_rows);
    defer gpa.free(pv);
    for (0..n_rows) |i| {
        pk[i] = @intCast(i % 500);
        pv[i] = @intCast(i * 3);
    }
    const p_tbl = try buildTestMemTable(gpa, &big_budget, &.{
        .{ .name = "pk", .elem = testElem("pk", .INT64, false, null), .col = .{ .i64 = .{ .values = pk } } },
        .{ .name = "pv", .elem = testElem("pv", .INT64, false, null), .col = .{ .i64 = .{ .values = pv } } },
    }, n_rows);
    defer p_tbl.deinit();

    const bk = try gpa.alloc(i64, 1500);
    defer gpa.free(bk);
    const bs = try gpa.alloc([]const u8, 1500);
    defer gpa.free(bs);
    var bufs: [1500][24]u8 = undefined;
    for (0..1500) |i| {
        bk[i] = @intCast(i % 500);
        bs[i] = try std.fmt.bufPrint(&bufs[i], "spill_row_{d:04}", .{i});
    }
    const b_tbl = try buildTestMemTable(gpa, &big_budget, &.{
        .{ .name = "bk", .elem = testElem("bk", .INT64, false, null), .col = .{ .i64 = .{ .values = bk } } },
        .{
            .name = "bs",
            .elem = testElem("bs", .BYTE_ARRAY, false, .{ .STRING = .{} }),
            .col = .{ .string = .{ .values = bs } },
        },
    }, 1500);
    defer b_tbl.deinit();

    const outs = [_]OutCol{
        .{ .side = 0, .col = 0, .name = "pk" },
        .{ .side = 0, .col = 1, .name = "pv" },
        .{ .side = 1, .col = 1, .name = "bs" },
    };
    const steps = [_]StepSpec{.{ .build = .{ .mem = b_tbl }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }};

    const ref_res = try run(gpa, t.io, &big_budget, .{
        .probe = .{ .mem = p_tbl },
        .steps = &steps,
        .outputs = &outs,
        .threads = 2,
    });
    defer ref_res.deinit(gpa);
    try t.expectEqual(@as(usize, 60_000), ref_res.mem.rows);

    {
        var tight: core_memory.SharedBudget = .{ .limit = 2 << 20 };
        const sp_res = try run(gpa, t.io, &tight, .{
            .probe = .{ .mem = p_tbl },
            .steps = &steps,
            .outputs = &outs,
            .spill_path = spill_path,
            .threads = 2,
        });
        defer sp_res.deinit(gpa);
        try t.expect(sp_res == .spilled);

        var store = mem_stage.Store.init(gpa, 32 << 20);
        defer store.deinit();
        const ctx: engine_types.Context = .{ .gpa = gpa, .io = t.io, .env = .empty };
        const loaded = try mem_stage.tryLoadSimpleSelect(ctx, &store, "back", .{ .inputs = &.{sp_res.spilled} }, 2);
        try t.expect(loaded);
        try expectMemTablesEqual(ref_res.mem, store.get("back").?);
    }
}

test "join_stage streams Parquet inputs, custom Consumer seam (Step 2d), and budget refusals" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const p_path = try std.fmt.allocPrint(gpa, "{s}/probe.parquet", .{tmp.path});
    defer gpa.free(p_path);
    const b_path = try std.fmt.allocPrint(gpa, "{s}/build.parquet", .{tmp.path});
    defer gpa.free(b_path);

    {
        var arena_s = std.heap.ArenaAllocator.init(gpa);
        defer arena_s.deinit();
        const a = arena_s.allocator();
        const pk = [_]i32{ 1, 2, 3, 2 };
        const pv = [_]i64{ 10, 20, 30, 40 };
        var p_cols = [_]expr_agg.OutputCol{
            .{ .name = "pk", .col = .{ .i32 = .{ .values = &pk } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "pv", .col = .{ .i64 = .{ .values = &pv } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd1 = try engine_write.createFile(p_path);
        defer local_fs.close(fd1);
        var s1: engine_write.FdSink = .{ .fd = fd1 };
        var f1 = try consumer.AggregateFile.init(a, s1.sink());
        defer f1.deinit();
        try f1.append(&p_cols, 4, .SNAPPY, .{}, .{});
        try f1.append(&p_cols, 4, .SNAPPY, .{}, .{});
        _ = try f1.finish(&p_cols);

        const bk = [_]i32{ 2, 1 };
        const bw = [_]i64{ 5, 7 };
        var b_cols = [_]expr_agg.OutputCol{
            .{ .name = "bk", .col = .{ .i32 = .{ .values = &bk } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "bw", .col = .{ .i64 = .{ .values = &bw } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd2 = try engine_write.createFile(b_path);
        defer local_fs.close(fd2);
        var s2: engine_write.FdSink = .{ .fd = fd2 };
        var f2 = try consumer.AggregateFile.init(a, s2.sink());
        defer f2.deinit();
        try f2.append(&b_cols, 2, .SNAPPY, .{}, .{});
        _ = try f2.finish(&b_cols);
    }

    var probe_file = try ParquetSource.open(gpa, &.{p_path});
    defer probe_file.deinit();
    var build_file = try ParquetSource.open(gpa, &.{b_path});
    defer build_file.deinit();

    var budget: core_memory.SharedBudget = .{ .limit = 32 << 20 };
    const plan: Plan = .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .threads = 2,
    };

    const pq_res = try run(gpa, t.io, &budget, plan);
    defer pq_res.deinit(gpa);
    try t.expectEqual(@as(usize, 6), pq_res.mem.rows);
    var sum_prod: i64 = 0;
    for (pq_res.mem.cols[0].i64.values, pq_res.mem.cols[1].i64.values) |pv, bw| sum_prod += pv * bw;
    try t.expectEqual(@as(i64, 2 * (10 * 7 + 20 * 5 + 40 * 5)), sum_prod);

    const FoldState = struct {
        io: std.Io,
        lock: std.Io.Mutex = .init,
        sum: i64 = 0,
        cnt: u64 = 0,
        fn consume(ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var local: i64 = 0;
            const pvals = batch.probe_cols[1].i64.values;
            const bvals = batch.build_cols[0][1].i64.values;
            for (batch.side_rows[0][0..batch.len], batch.side_rows[1][0..batch.len]) |pr, br| {
                local += pvals[pr] * bvals[br];
            }
            self.lock.lockUncancelable(self.io);
            self.sum += local;
            self.cnt += batch.len;
            self.lock.unlock(self.io);
        }
        fn finish(_: *anyopaque, _: usize) anyerror!void {}
        fn countFn(ptr: *anyopaque, _: usize, c: u64) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.lock.lockUncancelable(self.io);
            self.cnt += c;
            self.lock.unlock(self.io);
        }
    };
    var fold: FoldState = .{ .io = t.io };
    try runWithConsumer(gpa, t.io, &budget, plan, .{
        .ptr = &fold,
        .consume = FoldState.consume,
        .finish_chunk = FoldState.finish,
    });
    try t.expectEqual(sum_prod, fold.sum);
    try t.expectEqual(@as(u64, 6), fold.cnt);

    var cfold: FoldState = .{ .io = t.io };
    try runWithConsumer(gpa, t.io, &budget, plan, .{
        .ptr = &cfold,
        .consume = FoldState.consume,
        .finish_chunk = FoldState.finish,
        .consume_count = FoldState.countFn,
    });
    try t.expectEqual(@as(u64, 6), cfold.cnt);

    var zero_b: core_memory.SharedBudget = .{ .limit = 16 };
    try t.expectError(error.JoinBuildExceedsBudget, run(gpa, t.io, &zero_b, plan));
    try t.expectEqual(@as(usize, 0), zero_b.used.load(.monotonic));
}

test "join_stage DecodeBudget throttles multi-RG Parquet decode across workers and refuses single oversized RG" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const p_path = try std.fmt.allocPrint(gpa, "{s}/probe8.parquet", .{tmp.path});
    defer gpa.free(p_path);
    const b_path = try std.fmt.allocPrint(gpa, "{s}/build.parquet", .{tmp.path});
    defer gpa.free(b_path);
    const sp_path = try std.fmt.allocPrint(gpa, "{s}/spill/out.parquet", .{tmp.path});
    defer gpa.free(sp_path);

    const rg_rows = 4096;
    {
        var arena_s = std.heap.ArenaAllocator.init(gpa);
        defer arena_s.deinit();
        const a = arena_s.allocator();
        const pk = try a.alloc(i32, rg_rows);
        const pv = try a.alloc(i64, rg_rows);
        const dl = try a.alloc(u32, rg_rows);
        for (0..rg_rows) |i| {
            pk[i] = @intCast(i % 64);
            pv[i] = @intCast(i * 11);
            dl[i] = if (i % 13 == 0) 0 else 1;
        }
        var p_cols = [_]expr_agg.OutputCol{
            .{
                .name = "pk",
                .col = .{ .i32 = .{ .values = pk, .def_levels = dl, .max_def = 1, .has_nulls = true } },
                .parquet_type = .INT32,
                .nullable = true,
            },
            .{ .name = "pv", .col = .{ .i64 = .{ .values = pv } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd1 = try engine_write.createFile(p_path);
        defer local_fs.close(fd1);
        var s1: engine_write.FdSink = .{ .fd = fd1 };
        var f1 = try consumer.AggregateFile.init(a, s1.sink());
        defer f1.deinit();
        for (0..8) |_| try f1.append(&p_cols, rg_rows, .SNAPPY, .{}, .{});
        _ = try f1.finish(&p_cols);

        const bk = [_]i32{ 0, 1, 2, 3, 4 };
        const bw = [_]i64{ 10, 20, 30, 40, 50 };
        var b_cols = [_]expr_agg.OutputCol{
            .{ .name = "bk", .col = .{ .i32 = .{ .values = &bk } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "bw", .col = .{ .i64 = .{ .values = &bw } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd2 = try engine_write.createFile(b_path);
        defer local_fs.close(fd2);
        var s2: engine_write.FdSink = .{ .fd = fd2 };
        var f2 = try consumer.AggregateFile.init(a, s2.sink());
        defer f2.deinit();
        try f2.append(&b_cols, 5, .SNAPPY, .{}, .{});
        _ = try f2.finish(&b_cols);
    }

    var probe_file = try ParquetSource.open(gpa, &.{p_path});
    defer probe_file.deinit();
    var build_file = try ParquetSource.open(gpa, &.{b_path});
    defer build_file.deinit();

    var big_b: core_memory.SharedBudget = .{ .limit = 32 << 20 };
    const r1 = try run(gpa, t.io, &big_b, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .threads = 1,
    });
    defer r1.deinit(gpa);

    // Tight budget (~512 KiB) fits ~2 RGs at once; 8 workers must throttle via DecodeBudget without refusing.
    var tight_b: core_memory.SharedBudget = .{ .limit = 512 << 10 };
    const r8 = try run(gpa, t.io, &tight_b, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .spill_path = sp_path,
        .threads = 8,
    });
    defer r8.deinit(gpa);
    switch (r8) {
        .mem => |m| try expectMemTablesEqual(r1.mem, m),
        .spilled => |p| {
            var store = mem_stage.Store.init(gpa, 32 << 20);
            defer store.deinit();
            const ctx: engine_types.Context = .{ .gpa = gpa, .io = t.io, .env = .empty };
            try t.expect(try mem_stage.tryLoadSimpleSelect(ctx, &store, "back", .{ .inputs = &.{p} }, 2));
            try expectMemTablesEqual(r1.mem, store.get("back").?);
        },
    }

    // Budget smaller than a single RG (~64 KiB) must refuse cleanly with zero leaked budget credit.
    var too_small: core_memory.SharedBudget = .{ .limit = 64 << 10 };
    try t.expectError(error.ExceededMemoryBudget, run(gpa, t.io, &too_small, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .spill_path = sp_path,
        .threads = 8,
    }));
    try t.expectEqual(@as(usize, 0), too_small.used.load(.monotonic));

    // With ext_cons != null and tight 4 MiB DecodeBudget, multiple workers run concurrently and throttle cleanly.
    const SumCons = struct {
        io: std.Io,
        lock: std.Io.Mutex = .init,
        sum: i64 = 0,
        cnt: u64 = 0,
        fn consume(ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var local: i64 = 0;
            const pvals = batch.probe_cols[1].i64.values;
            const bvals = batch.build_cols[0][1].i64.values;
            for (batch.side_rows[0][0..batch.len], batch.side_rows[1][0..batch.len]) |pr, br| {
                local += pvals[pr] * bvals[br];
            }
            self.lock.lockUncancelable(self.io);
            self.sum += local;
            self.cnt += batch.len;
            self.lock.unlock(self.io);
        }
        fn finish(_: *anyopaque, _: usize) anyerror!void {}
    };
    var sc1: SumCons = .{ .io = t.io };
    var b_c1: core_memory.SharedBudget = .{ .limit = 4 << 20 };
    try runWithConsumer(gpa, t.io, &b_c1, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .threads = 1,
    }, .{ .ptr = &sc1, .consume = SumCons.consume, .finish_chunk = SumCons.finish });

    var sc8: SumCons = .{ .io = t.io };
    var b_c8: core_memory.SharedBudget = .{ .limit = 4 << 20 };
    try runWithConsumer(gpa, t.io, &b_c8, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bw" } },
        .threads = 8,
    }, .{ .ptr = &sc8, .consume = SumCons.consume, .finish_chunk = SumCons.finish });
    try t.expectEqual(sc1.cnt, sc8.cnt);
    try t.expectEqual(sc1.sum, sc8.sum);
    try t.expectEqual(@as(usize, 0), b_c8.used.load(.monotonic));
}

test "join_stage spills at tight budget regardless of worker count for in-memory inputs" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const p_rows: usize = 200_000;
    const b_rows: usize = 20_000;
    const pk = try gpa.alloc(i32, p_rows);
    defer gpa.free(pk);
    const pv = try gpa.alloc(i64, p_rows);
    defer gpa.free(pv);
    for (0..p_rows) |i| {
        pk[i] = @intCast(i % 10_000);
        pv[i] = @intCast(i * 3 + 1);
    }
    const bk = try gpa.alloc(i32, b_rows);
    defer gpa.free(bk);
    const bv = try gpa.alloc(i64, b_rows);
    defer gpa.free(bv);
    for (0..b_rows) |i| {
        bk[i] = @intCast(i);
        bv[i] = @intCast(i * 7 + 5);
    }

    // Separate budget for preloaded in-memory input tables, then tight 4 MiB join stage budget.
    var input_b: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const i32_elem = testElem("k", .INT32, false, null);
    const i64_elem = testElem("v", .INT64, false, null);
    const p_tbl = try buildTestMemTable(gpa, &input_b, &.{
        .{ .name = "pk", .elem = i32_elem, .col = .{ .i32 = .{ .values = pk } } },
        .{ .name = "pv", .elem = i64_elem, .col = .{ .i64 = .{ .values = pv } } },
    }, p_rows);
    defer p_tbl.deinit();
    const b_tbl = try buildTestMemTable(gpa, &input_b, &.{
        .{ .name = "bk", .elem = i32_elem, .col = .{ .i32 = .{ .values = bk } } },
        .{ .name = "bv", .elem = i64_elem, .col = .{ .i64 = .{ .values = bv } } },
    }, b_rows);
    defer b_tbl.deinit();

    const sp1 = try std.fmt.allocPrint(gpa, "{s}/spill1/sp1.parquet", .{tmp.path});
    defer gpa.free(sp1);
    const sp16 = try std.fmt.allocPrint(gpa, "{s}/spill16/sp16.parquet", .{tmp.path});
    defer gpa.free(sp16);

    const plan_base: Plan = .{
        .probe = .{ .mem = p_tbl },
        .steps = &.{.{ .build = .{ .mem = b_tbl }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bv" } },
    };
    var p1 = plan_base;
    p1.spill_path = sp1;
    p1.threads = 1;
    var p16 = plan_base;
    p16.spill_path = sp16;
    p16.threads = 16;

    var b1: core_memory.SharedBudget = .{ .limit = 4 << 20 };
    const r1 = try run(gpa, t.io, &b1, p1);
    defer r1.deinit(gpa);
    try t.expect(r1 == .spilled);
    try t.expectEqual(@as(usize, 0), b1.used.load(.monotonic));

    var b16: core_memory.SharedBudget = .{ .limit = 4 << 20 };
    const r16 = try run(gpa, t.io, &b16, p16);
    defer r16.deinit(gpa);
    try t.expect(r16 == .spilled);
    try t.expectEqual(@as(usize, 0), b16.used.load(.monotonic));

    var store = mem_stage.Store.init(gpa, 64 << 20);
    defer store.deinit();
    const ctx: engine_types.Context = .{ .gpa = gpa, .io = t.io, .env = .empty };
    try t.expect(try mem_stage.tryLoadSimpleSelect(ctx, &store, "m1", .{ .inputs = &.{r1.spilled} }, 2));
    try t.expect(try mem_stage.tryLoadSimpleSelect(ctx, &store, "m16", .{ .inputs = &.{r16.spilled} }, 2));
    try expectMemTablesEqual(store.get("m1").?, store.get("m16").?);
}

test "join_stage reads a FIXED_LEN_BYTE_ARRAY column by its length and refuses INT96 and FLOAT16" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    var flba_elem = testElem("flba", .FIXED_LEN_BYTE_ARRAY, false, null);
    flba_elem.type_length = 8;
    try t.expectError(
        error.UnsupportedColumnType,
        join_input.validateReadableColumn(testElem("i96", .INT96, false, null), null),
    );
    try join_input.validateReadableColumn(flba_elem, null);
    flba_elem.type_length = 2;
    flba_elem.logical_type = .{ .FLOAT16 = .{} };
    try t.expectError(error.UnsupportedColumnType, join_input.validateReadableColumn(flba_elem, null));
    try join_input.validateReadableColumn(
        testDecElem("dec", 38, 2),
        .{ .precision = 38, .scale = 2 },
    );

    const p_path = try std.fmt.allocPrint(gpa, "{s}/flba_probe.parquet", .{tmp.path});
    defer gpa.free(p_path);
    const b_path = try std.fmt.allocPrint(gpa, "{s}/flba_build.parquet", .{tmp.path});
    defer gpa.free(b_path);

    {
        var arena_s = std.heap.ArenaAllocator.init(gpa);
        defer arena_s.deinit();
        const a = arena_s.allocator();
        const pk = [_]i32{ 1, 2 };
        const fb = [_][]const u8{ "\x04\x00\x00\x00" ++ "0000", "\x04\x00\x00\x00" ++ "1111" };
        var p_cols = [_]expr_agg.OutputCol{
            .{ .name = "pk", .col = .{ .i32 = .{ .values = &pk } }, .parquet_type = .INT32, .nullable = false },
            .{
                .name = "fb",
                .col = .{ .string = .{ .values = &fb } },
                .parquet_type = .FIXED_LEN_BYTE_ARRAY,
                .type_length = 8,
                .nullable = false,
            },
        };
        const fd1 = try engine_write.createFile(p_path);
        defer local_fs.close(fd1);
        var s1: engine_write.FdSink = .{ .fd = fd1 };
        var f1 = try consumer.AggregateFile.init(a, s1.sink());
        defer f1.deinit();
        try f1.append(&p_cols, 2, .UNCOMPRESSED, .{}, .{});
        _ = try f1.finish(&p_cols);

        const bk = [_]i32{1};
        const bv = [_]i64{42};
        var b_cols = [_]expr_agg.OutputCol{
            .{ .name = "bk", .col = .{ .i32 = .{ .values = &bk } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "bv", .col = .{ .i64 = .{ .values = &bv } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd2 = try engine_write.createFile(b_path);
        defer local_fs.close(fd2);
        var s2: engine_write.FdSink = .{ .fd = fd2 };
        var f2 = try consumer.AggregateFile.init(a, s2.sink());
        defer f2.deinit();
        try f2.append(&b_cols, 1, .UNCOMPRESSED, .{}, .{});
        _ = try f2.finish(&b_cols);
    }

    var probe_file = try ParquetSource.open(gpa, &.{p_path});
    defer probe_file.deinit();
    var build_file = try ParquetSource.open(gpa, &.{b_path});
    defer build_file.deinit();

    var budget: core_memory.SharedBudget = .{ .limit = 16 << 20 };
    // Each value starts like a BYTE_ARRAY's length, and is eight bytes all the same.
    const read = try run(gpa, t.io, &budget, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "fb" }, .{ .side = 1, .col = 1, .name = "bv" } },
    });
    defer read.deinit(gpa);
    try t.expectEqualStrings("\x04\x00\x00\x000000", read.mem.cols[0].string.values[0]);
    try t.expectEqual(8, read.mem.elems[0].type_length);

    const ok = try run(gpa, t.io, &budget, .{
        .probe = .{ .parquet = &probe_file },
        .steps = &.{.{ .build = .{ .parquet = &build_file }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
        .outputs = &.{ .{ .side = 0, .col = 0, .name = "pk" }, .{ .side = 1, .col = 1, .name = "bv" } },
    });
    defer ok.deinit(gpa);
    try t.expectEqual(@as(usize, 1), ok.mem.rows);
    try t.expectEqual(@as(i64, 42), ok.mem.cols[1].i64.values[0]);
}

test "join_stage reports the lowest failed job's error, never the abort it caused" {
    const Cons = struct {
        fn consume(_: *anyopaque, _: *const MatchedBatch) anyerror!void {}
        fn finish(_: *anyopaque, _: usize) anyerror!void {}
    };
    var none: u8 = 0;
    var ctx: RunnerCtx = undefined;
    ctx.io = std.testing.io;
    ctx.err_lock = .init;
    ctx.first_err = null;
    ctx.decode_order_mu = .init;
    ctx.decode_order_cond = .init;
    ctx.cons = .{ .ptr = &none, .consume = Cons.consume, .finish_chunk = Cons.finish };
    ctx.fail_job = .init(std.math.maxInt(usize));
    ctx.setError(4, error.JoinAborted);
    try std.testing.expect(ctx.stopped(4) and !ctx.stopped(3));
    ctx.setError(6, error.WriteFailed);
    ctx.setError(3, error.JoinAborted);
    ctx.setError(7, error.ExceededMemoryBudget);
    try std.testing.expectEqual(error.WriteFailed, ctx.first_err.?);
    // A lower job's error is the one a single worker would have met.
    ctx.setError(5, error.ExceededMemoryBudget);
    try std.testing.expectEqual(error.ExceededMemoryBudget, ctx.first_err.?);
    try std.testing.expect(ctx.stopped(3) and !ctx.stopped(2));
}

test "join_stage LEFT refill across PAIR_BUF_CAP with forced orientation and residual" {
    const t = std.testing;
    const gpa = t.allocator;
    const syntax = @import("../core/expr/syntax.zig");

    var input_b: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const i32_elem = testElem("k", .INT32, false, null);
    const i64_elem = testElem("v", .INT64, false, null);

    const p_k = [_]i32{1};
    const p_v = [_]i64{100};
    const p_tbl = try buildTestMemTable(gpa, &input_b, &.{
        .{ .name = "pk", .elem = i32_elem, .col = .{ .i32 = .{ .values = &p_k } } },
        .{ .name = "pv", .elem = i64_elem, .col = .{ .i64 = .{ .values = &p_v } } },
    }, 1);
    defer p_tbl.deinit();

    const b_rows = PAIR_BUF_CAP + 1; // 32,769 equal build keys -> forces >= 2 probe() calls
    const b_k = try gpa.alloc(i32, b_rows);
    defer gpa.free(b_k);
    const b_v = try gpa.alloc(i64, b_rows);
    defer gpa.free(b_v);
    for (0..b_rows) |i| {
        b_k[i] = 1;
        b_v[i] = @intCast(i);
    }
    const b_tbl = try buildTestMemTable(gpa, &input_b, &.{
        .{ .name = "bk", .elem = i32_elem, .col = .{ .i32 = .{ .values = b_k } } },
        .{ .name = "bv", .elem = i64_elem, .col = .{ .i64 = .{ .values = b_v } } },
    }, b_rows);
    defer b_tbl.deinit();

    const res_cols = [_]ResidualCol{.{ .side = 1, .col = 1, .name = "bv" }};
    const Case = struct { val_txt: []const u8, expect_val: ?i64, where_drop_val: ?i64 };
    const cases = [_]Case{
        .{ .val_txt = "32768", .expect_val = 32768, .where_drop_val = null }, // only last passes ON
        .{ .val_txt = "0", .expect_val = 0, .where_drop_val = null }, // only first passes ON
        .{ .val_txt = "99999", .expect_val = null, .where_drop_val = null }, // none passes ON -> NULL row
        .{ .val_txt = "0", .expect_val = 0, .where_drop_val = 0 }, // passes ON, dropped by consumer/WHERE -> 0 rows
    };

    for ([_]usize{ 1, 16 }) |threads| {
        for (cases) |c| {
            const pred: syntax.Predicate = .{ .comparison = .{
                .operand = .{ .column = "bv" },
                .op = .Eq,
                .value = .{ .sql_int = c.val_txt },
            } };
            var probe_calls: usize = 0;
            var budget: core_memory.SharedBudget = .{ .limit = 32 << 20 };
            const res = try run(gpa, t.io, &budget, .{
                .probe = .{ .mem = p_tbl },
                .steps = &.{.{
                    .build = .{ .mem = b_tbl },
                    .kind = .left,
                    .keys = &.{.{ .left_col = 0, .right_col = 0 }},
                    .residual = .{ .cols = &res_cols, .predicate = pred },
                }},
                .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bv" } },
                .probe_calls_out = &probe_calls,
                .threads = threads,
            });
            defer res.deinit(gpa);
            try t.expectEqual(@as(usize, 2), probe_calls);
            try t.expectEqual(@as(usize, 1), res.mem.rows);
            try t.expectEqual(@as(i64, 100), res.mem.cols[0].i64.values[0]);
            const bv_col = res.mem.cols[1].i64;
            if (c.expect_val) |ev| {
                if (bv_col.def_levels) |dl| try t.expect(dl[0] >= bv_col.max_def);
                try t.expectEqual(ev, bv_col.values[0]);
            } else {
                try t.expect(bv_col.has_nulls);
                try t.expect(bv_col.def_levels.?[0] < bv_col.max_def);
            }

            // Also verify streaming Consumer COUNT(*) (and WHERE filter drop for case d) across 2 probe() calls.
            var cnt_calls: usize = 0;
            const CntCons = struct {
                io: std.Io,
                mu: std.Io.Mutex = .init,
                kept: usize = 0,
                drop_val: ?i64,
                fn consume(ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const bv = batch.build_cols[0][1].i64;
                    var local: usize = 0;
                    for (batch.side_rows[1]) |b_row| {
                        if (self.drop_val) |dv| {
                            if (b_row != hash_join.EMPTY and bv.values[b_row] == dv) continue;
                        }
                        local += 1;
                    }
                    self.mu.lockUncancelable(self.io);
                    self.kept += local;
                    self.mu.unlock(self.io);
                }
                fn finish(_: *anyopaque, _: usize) anyerror!void {}
            };
            var cons_state: CntCons = .{ .io = t.io, .drop_val = c.where_drop_val };
            var cbudget: core_memory.SharedBudget = .{ .limit = 32 << 20 };
            try runWithConsumer(gpa, t.io, &cbudget, .{
                .probe = .{ .mem = p_tbl },
                .steps = &.{.{
                    .build = .{ .mem = b_tbl },
                    .kind = .left,
                    .keys = &.{.{ .left_col = 0, .right_col = 0 }},
                    .residual = .{ .cols = &res_cols, .predicate = pred },
                }},
                .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bv" } },
                .probe_calls_out = &cnt_calls,
                .threads = threads,
            }, .{ .ptr = &cons_state, .consume = CntCons.consume, .finish_chunk = CntCons.finish });
            try t.expectEqual(@as(usize, 2), cnt_calls);
            try t.expectEqual(@as(usize, if (c.where_drop_val != null) 0 else 1), cons_state.kept);
        }
    }
}

test "join_stage PassMode atomic probe bits survive 63/65 row-group boundary across slices" {
    const t = std.testing;
    const gpa = t.allocator;
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const p_path = try std.fmt.allocPrint(gpa, "{s}/probe_63_65.parquet", .{tmp.path});
    defer gpa.free(p_path);
    const b1_path = try std.fmt.allocPrint(gpa, "{s}/build_s1.parquet", .{tmp.path});
    defer gpa.free(b1_path);
    const b2_path = try std.fmt.allocPrint(gpa, "{s}/build_s2.parquet", .{tmp.path});
    defer gpa.free(b2_path);

    {
        var arena_s = std.heap.ArenaAllocator.init(gpa);
        defer arena_s.deinit();
        const a = arena_s.allocator();
        const pk0 = try a.alloc(i32, 63);
        const pv0 = try a.alloc(i64, 63);
        for (0..63) |i| {
            pk0[i] = @intCast(i);
            pv0[i] = @intCast(i);
        }
        const pk1 = try a.alloc(i32, 65);
        const pv1 = try a.alloc(i64, 65);
        for (0..65) |i| {
            pk1[i] = @intCast(63 + i);
            pv1[i] = @intCast(63 + i);
        }
        var p0_cols = [_]expr_agg.OutputCol{
            .{ .name = "pk", .col = .{ .i32 = .{ .values = pk0 } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "pv", .col = .{ .i64 = .{ .values = pv0 } }, .parquet_type = .INT64, .nullable = false },
        };
        var p1_cols = [_]expr_agg.OutputCol{
            .{ .name = "pk", .col = .{ .i32 = .{ .values = pk1 } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "pv", .col = .{ .i64 = .{ .values = pv1 } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd_p = try engine_write.createFile(p_path);
        defer local_fs.close(fd_p);
        var sp: engine_write.FdSink = .{ .fd = fd_p };
        var fp = try consumer.AggregateFile.init(a, sp.sink());
        defer fp.deinit();
        try fp.append(&p0_cols, 63, .UNCOMPRESSED, .{}, .{});
        try fp.append(&p1_cols, 65, .UNCOMPRESSED, .{}, .{});
        _ = try fp.finish(&p1_cols);

        const b1k = [_]i32{ 62, 63 };
        const b1v = [_]i64{ 620, 630 };
        var b1_cols = [_]expr_agg.OutputCol{
            .{ .name = "bk", .col = .{ .i32 = .{ .values = &b1k } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "bv", .col = .{ .i64 = .{ .values = &b1v } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd_b1 = try engine_write.createFile(b1_path);
        defer local_fs.close(fd_b1);
        var sb1: engine_write.FdSink = .{ .fd = fd_b1 };
        var fb1 = try consumer.AggregateFile.init(a, sb1.sink());
        defer fb1.deinit();
        try fb1.append(&b1_cols, 2, .UNCOMPRESSED, .{}, .{});
        _ = try fb1.finish(&b1_cols);

        const b2k = [_]i32{ 0, 127 };
        const b2v = [_]i64{ 10, 1270 };
        var b2_cols = [_]expr_agg.OutputCol{
            .{ .name = "bk", .col = .{ .i32 = .{ .values = &b2k } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "bv", .col = .{ .i64 = .{ .values = &b2v } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd_b2 = try engine_write.createFile(b2_path);
        defer local_fs.close(fd_b2);
        var sb2: engine_write.FdSink = .{ .fd = fd_b2 };
        var fb2 = try consumer.AggregateFile.init(a, sb2.sink());
        defer fb2.deinit();
        try fb2.append(&b2_cols, 2, .UNCOMPRESSED, .{}, .{});
        _ = try fb2.finish(&b2_cols);
    }

    var probe_file = try ParquetSource.open(gpa, &.{p_path});
    defer probe_file.deinit();
    var build1 = try ParquetSource.open(gpa, &.{b1_path});
    defer build1.deinit();
    var build2 = try ParquetSource.open(gpa, &.{b2_path});
    defer build2.deinit();

    for ([_]usize{ 1, 16 }) |threads| {
        var bits = [_]std.atomic.Value(u64){ .init(0), .init(0) };

        var b1: core_memory.SharedBudget = .{ .limit = 16 << 20 };
        const r1 = try run(gpa, t.io, &b1, .{
            .probe = .{ .parquet = &probe_file },
            .steps = &.{.{ .build = .{ .parquet = &build1 }, .kind = .left, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
            .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bv" } },
            .pass = .{ .probe_matched = &bits, .final_slice = false },
            .threads = threads,
        });
        defer r1.deinit(gpa);
        try t.expectEqual(@as(usize, 2), r1.mem.rows);
        try t.expectEqual(@as(i64, 62), r1.mem.cols[0].i64.values[0]);
        try t.expectEqual(@as(i64, 63), r1.mem.cols[0].i64.values[1]);
        try t.expectEqual(@as(u64, (@as(u64, 1) << 62) | (@as(u64, 1) << 63)), bits[0].load(.monotonic));
        try t.expectEqual(@as(u64, 0), bits[1].load(.monotonic));

        var b2: core_memory.SharedBudget = .{ .limit = 16 << 20 };
        const r2 = try run(gpa, t.io, &b2, .{
            .probe = .{ .parquet = &probe_file },
            .steps = &.{.{ .build = .{ .parquet = &build2 }, .kind = .left, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }},
            .outputs = &.{ .{ .side = 0, .col = 1, .name = "pv" }, .{ .side = 1, .col = 1, .name = "bv" } },
            .pass = .{ .probe_matched = &bits, .final_slice = true },
            .threads = threads,
        });
        defer r2.deinit(gpa);
        // 128 probe rows minus {62, 63} matched in slice 1 = 126 rows; {0, 127} matched, rest NULL.
        try t.expectEqual(@as(usize, 126), r2.mem.rows);
        for (r2.mem.cols[0].i64.values) |pv| {
            try t.expect(pv != 62 and pv != 63);
        }
        const bv2 = r2.mem.cols[1].i64;
        for (r2.mem.cols[0].i64.values, 0..) |pv, idx| {
            if (pv == 0) {
                try t.expect(bv2.def_levels.?[idx] >= bv2.max_def);
                try t.expectEqual(@as(i64, 10), bv2.values[idx]);
            } else if (pv == 127) {
                try t.expect(bv2.def_levels.?[idx] >= bv2.max_def);
                try t.expectEqual(@as(i64, 1270), bv2.values[idx]);
            } else {
                try t.expect(bv2.def_levels.?[idx] < bv2.max_def);
            }
        }
    }
}

test {
    _ = join_sink;
    _ = join_input;
}
