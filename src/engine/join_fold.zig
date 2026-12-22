//! Aggregates over a join, with a GROUP BY or without, folded straight from the probe: the runner's other consumer
//! beside `join_sink.zig`. No joined row is stored. Each worker gathers the columns the keys and aggregates read into
//! one reused buffer and folds it whenever it fills, into a group table or, without keys, into a state per aggregate.
//! Rows that are only counted are not gathered either.
//!
//! The answer, and the error when there is one, is the same at every `threads`. What a job (`Consumer.begin`) folds,
//! and where its buffers are cut, depends on its rows alone. Where the order partial states meet in can show in the
//! answer (`orderSensitive`), each job has a table or states of its own and they merge in job order.

const std = @import("std");
const schema = @import("../core/schema.zig");
const consumer = @import("../core/consumer.zig");
const core_memory = @import("../core/memory.zig");
const agg_plan = @import("../core/agg_plan.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_agg = @import("../core/expr/agg.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_eval = @import("../core/filter/eval.zig");
const filter_selection = @import("../core/filter/selection.zig");
const hash_join = @import("../core/join/hash_join.zig");
const scan = @import("../core/scan.zig");
const owned_merge = @import("../core/scan/owned_merge.zig");
const orderSensitive = @import("../core/scan/plan.zig").orderSensitive;
const BlockMerge = @import("../core/scan/block_merge.zig").BlockMerge;
const execute = @import("../core/scan/execute.zig");
const local_fs = @import("../local_fs.zig");
const test_scratch = @import("../test_scratch.zig");
const engine_write = @import("write.zig");
const folded_answer = @import("folded_answer.zig");
const join_input = @import("join_input.zig");
const join_stage = @import("join_stage.zig");
const lane_load = @import("lane_load.zig");

const Diag = @import("../core/diag.zig").Diag;
const Answer = folded_answer.Answer;
const BoundQuery = execute.BoundQueryPhase;
const Aggregate = @import("bound_plan.zig").Aggregate;
const Batch = @import("../core/filter/eval.zig").Batch;
const Column = join_input.Column;
const MatchedBatch = join_input.MatchedBatch;

/// Rows a worker gathers before it folds them, full or not only at a job's end: a multiple of 64, where float sums cut.
/// Twice as many group by a key of 20,000 values a tenth slower, as what a batch touches outgrows a core's cache.
const BATCH_ROWS = 16_384;

/// Whether a block over a join folds here rather than reading stored rows. The query's shape alone decides: never
/// `threads`, the memory limit or a row count, and a refusal here is the query's.
pub fn takes(q: *const Aggregate) bool {
    const keys = q.keys orelse {
        // Nothing charges a set of distinct values here.
        for (q.calls) |call| if (call.func == .count_distinct) return false;
        return true;
    };
    if (keys.len == 0) return false;
    for (q.outputs orelse return false) |out| if (out.derived != null) return false;
    return true;
}

/// Runs `plan` and aggregates its rows by `q`, bound to `meta` (`join_input.joinedSchema`): column `i` is
/// `plan.outputs[i]`. `arena` outlives the answer.
pub fn run(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    io: std.Io,
    budget: *core_memory.SharedBudget,
    plan: join_input.Plan,
    meta: *const schema.FileMetaData,
    q: *const BoundQuery,
) !Answer {
    return attempt(gpa, arena, io, budget, plan, meta, q) catch |e| {
        // Several workers hold a table each. One needs the least, as a scan's last attempt does, and meets the query's
        // own error where a refusal came first.
        if (e != error.ExceededMemoryBudget or plan.threads <= 1) return e;
        var one = plan;
        one.threads = 1;
        return attempt(gpa, arena, io, budget, one, meta, q);
    };
}

fn attempt(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    io: std.Io,
    budget: *core_memory.SharedBudget,
    plan: join_input.Plan,
    meta: *const schema.FileMetaData,
    q: *const BoundQuery,
) !Answer {
    const block = budget.block;
    defer budget.block = block;
    var charged: core_memory.Charged = .{ .child = gpa, .budget = budget };
    var own: std.heap.ArenaAllocator = .init(charged.allocator());
    defer own.deinit();
    var f: Fold = .{
        .gpa = gpa,
        .arena = own.allocator(),
        .budget = budget,
        .plan = plan,
        .q = q,
        .keys = q.keys orelse &.{},
        .ordered = orderSensitive(q.calls),
        .winners = .{ .ledger = budget },
        .meta = meta,
    };
    defer f.deinit();
    const reads = agg_plan.consumedColumns(f.arena, q.calls, f.keys, plan.outputs.len) catch |e| return charged.refusal(e);
    if (q.filter) |flt| agg_plan.markFilterColumns(f.arena, flt, reads) catch |e| return charged.refusal(e);
    f.reads = reads;
    const can_null = f.arena.alloc(bool, plan.outputs.len) catch |e| return charged.refusal(e);
    for (plan.outputs, can_null) |oc, *cn| cn.* = join_input.sideCanNull(plan.steps, oc.side);
    f.can_null = can_null;
    const last_st = plan.steps[plan.steps.len - 1];
    join_stage.runWithConsumer(gpa, io, budget, plan, .{
        .ptr = &f,
        .consume = Fold.consume,
        .finish_chunk = Fold.finishChunk,
        .begin = Fold.begin,
        .start_job = Fold.startJob,
        .finish_job = Fold.finishJob,
        .on_abort = Fold.abort,
        .consume_count = if (countsRows(q) and last_st.kind == .inner and last_st.residual == null) Fold.count else null,
        // The buffer, up to 20 bytes a value, and about as much again for the keys, ids and arguments worked out from it.
        .worker_bytes = @max(2 << 20, 3 * 20 * BATCH_ROWS * std.mem.countScalar(bool, f.reads, true)),
    }) catch |e| return charged.refusal(e);
    return f.answer(arena, charged.allocator()) catch |e| return charged.refusal(e);
}

/// Whether the answer is the number of joined rows and nothing else.
fn countsRows(q: *const BoundQuery) bool {
    if (q.keys != null or q.filter != null) return false;
    for (q.calls) |call| if (call.func != .count or call.arg != null or call.where != null) return false;
    return true;
}

/// The lane a column is folded in: its own, but a narrow unsigned integer is widened, as a scan decodes it.
fn laneOf(elem: schema.SchemaElement) lane_load.LaneTag {
    if (decimal_mod.kindFromSchema(&elem) != null) return .i128;
    if (elem.type == .INT32 and schema.isUnsignedIntTo32(elem)) return .i64;
    return lane_load.laneOf(elem.type.?);
}

const Worker = struct {
    charged: core_memory.Charged,
    /// Holds `cols` and `defs`, until the worker's last job.
    buffers: std.heap.ArenaAllocator,
    scratch: std.heap.ArenaAllocator,
    /// By output: `BATCH_ROWS` values and their levels, 0 for NULL. Set for the columns `reads` names.
    cols: []Column = &.{},
    defs: [][]u32 = &.{},
    /// Whether the rows gathered so far hold a NULL, and so whether `defs` is filled.
    nulls: []bool = &.{},
    rows: usize = 0,
    /// Rows of the job folded so far.
    folded: u64 = 0,
    matched: u64 = 0,
    job: usize = 0,
    /// The job's own when `Fold.ordered`, set by `startJob`.
    table: *expr_agg.GroupTable,
    /// Without keys, instead of `table`.
    states: []expr_agg.Accumulator = &.{},
    winners: *expr_agg.WinnerCharge,
};

const Fold = struct {
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    plan: join_input.Plan,
    q: *const BoundQuery,
    keys: []const expr_ast.Expr,
    meta: *const schema.FileMetaData,
    ordered: bool,
    reads: []const bool = &.{},
    can_null: []const bool = &.{},
    lookup: []?usize = &.{},
    /// A table a worker, or a job when `ordered`; those merge into `parts` as the jobs finish.
    tables: []expr_agg.GroupTable = &.{},
    parts: []expr_agg.GroupTable = &.{},
    merge: ?BlockMerge = null,
    /// Without keys, instead of `tables`: the states of all calls for one worker, or one job when `ordered`, then the next.
    states: []expr_agg.Accumulator = &.{},
    /// Joined rows no worker gathered (`countsRows`).
    counted: std.atomic.Value(u64) = .init(0),
    winners: expr_agg.WinnerCharge,
    workers: []Worker = &.{},

    fn statesOf(f: *const Fold, i: usize) []expr_agg.Accumulator {
        return f.states[i * f.q.calls.len ..][0..f.q.calls.len];
    }

    fn deinit(f: *Fold) void {
        for (f.workers) |*w| {
            w.scratch.deinit();
            w.buffers.deinit();
        }
        if (f.merge) |*m| m.deinit();
        for (f.tables) |*t| t.deinit();
        for (f.parts) |*t| t.deinit();
        owned_merge.freeOwnedAccumulatorStrings(f.gpa, f.states);
        f.winners.settle(0);
    }

    fn begin(ptr: *anyopaque, workers: usize, jobs: usize) anyerror!void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        const a = f.arena;
        f.lookup = try a.alloc(?usize, f.reads.len);
        for (f.lookup, 0..) |*l, i| l.* = i;
        const grouped = f.q.keys != null;
        const folds = if (f.ordered) jobs else workers;
        if (!grouped) {
            f.states = try a.alloc(expr_agg.Accumulator, folds * f.q.calls.len);
            for (f.states, 0..) |*state, i| state.* = .init(f.q.calls[i % f.q.calls.len]);
        }
        const tables = try a.alloc(expr_agg.GroupTable, if (grouped) folds else 0);
        const parts = try a.alloc(expr_agg.GroupTable, if (grouped and f.ordered) BlockMerge.partsFor(workers, f.budget.limit) else 0);
        f.budget.block = core_memory.SharedBudget.blockFor(f.budget.limit, @min(tables.len, 2 * workers) + parts.len);
        const stride = expr_agg.fixedGroupStride(f.keys) orelse 0;
        for ([_][]expr_agg.GroupTable{ tables, parts }) |set| for (set) |*t| {
            t.* = .init(f.gpa, 0);
            t.shared = f.budget;
            t.fixed_stride = stride;
            if (!f.ordered) t.compact.configure(f.q.calls);
        };
        f.tables = tables;
        f.parts = parts;
        if (grouped and f.ordered) f.merge = try .init(a, f.gpa, tables, parts, f.q.calls, 2 * workers, f.budget);
        const winners = try f.winners.initWorkers(a, workers);
        const ws = try a.alloc(Worker, workers);
        for (ws, winners, 0..) |*w, *charge, i| {
            w.* = .{
                .charged = .{ .child = f.gpa, .budget = f.budget },
                .buffers = undefined,
                .scratch = undefined,
                .table = if (grouped and !f.ordered) &tables[i] else undefined,
                .states = if (grouped or f.ordered) &.{} else f.statesOf(i),
                .winners = charge,
            };
            w.buffers = .init(w.charged.allocator());
            w.scratch = .init(w.charged.allocator());
        }
        f.workers = ws;
    }

    fn startJob(ptr: *anyopaque, worker: usize, job: usize) anyerror!void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        const w = &f.workers[worker];
        w.job = job;
        w.folded = 0;
        if (f.merge) |*m| {
            if (!m.awaitTurn(job)) return error.JoinAborted;
            w.table = &f.tables[job];
        } else if (f.ordered) w.states = f.statesOf(job);
    }

    fn count(ptr: *anyopaque, _: usize, rows: u64) anyerror!void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        _ = f.counted.fetchAdd(rows, .monotonic);
    }

    fn consume(ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        if (countsRows(f.q)) {
            _ = f.counted.fetchAdd(batch.len, .monotonic);
            return;
        }
        const w = &f.workers[batch.worker];
        f.take(w, batch) catch |e| return w.charged.refusal(e);
    }

    fn take(f: *Fold, w: *Worker, batch: *const MatchedBatch) !void {
        if (w.cols.len == 0) {
            const a = w.buffers.allocator();
            w.nulls = try a.alloc(bool, f.reads.len);
            @memset(w.nulls, false);
            w.defs = try a.alloc([]u32, f.reads.len);
            const cols = try a.alloc(Column, f.reads.len);
            for (f.reads, f.meta.schema.items[1..], w.defs, cols) |read, elem, *d, *c| {
                // A column nothing reads is never looked at.
                c.* = .{ .i32 = .{ .values = &.{} } };
                if (!read) continue;
                d.* = try a.alloc(u32, BATCH_ROWS);
                c.* = try lane_load.allocColumn(a, laneOf(elem), BATCH_ROWS, null, 0);
            }
            w.cols = cols;
        }
        var lo: usize = 0;
        while (lo < batch.len) {
            const n = @min(batch.len - lo, BATCH_ROWS - w.rows);
            for (f.plan.outputs, f.reads, f.can_null, w.cols, w.defs, w.nulls) |out, read, can_null, *dst, defs, *nulls| if (read) {
                const src = if (out.side == 0) batch.probe_cols[out.col] else batch.build_cols[out.side - 1][out.col];
                if (can_null) {
                    try gather(true, dst, defs, nulls, w.rows, src, batch.side_rows[out.side][lo..][0..n]);
                } else {
                    try gather(false, dst, defs, nulls, w.rows, src, batch.side_rows[out.side][lo..][0..n]);
                }
            };
            w.rows += n;
            lo += n;
            if (w.rows == BATCH_ROWS) try f.fold(w);
        }
    }

    /// Folds the rows `w` has gathered.
    fn fold(f: *Fold, w: *Worker) !void {
        _ = w.scratch.reset(.retain_capacity);
        const a = w.scratch.allocator();
        const n = w.rows;
        const cols = try a.alloc(Column, w.cols.len);
        for (cols, w.cols, w.defs, w.nulls, f.reads) |*view, c, defs, nulls, read| {
            view.* = c;
            if (read) switch (view.*) {
                inline else => |*v| {
                    v.values = v.values[0..n];
                    v.def_levels = if (nulls) defs[0..n] else null;
                    v.max_def = @intFromBool(nulls);
                    v.has_nulls = nulls;
                },
            };
        }
        var sel = try filter_selection.SelectionVector.init(a, n);
        var kept: usize = n;
        defer {
            w.folded += n;
            w.matched += kept;
            w.rows = 0;
            @memset(w.nulls, false);
        }
        if (f.q.filter) |flt| {
            const flt_batch: Batch = .{ .cols = cols, .num_rows = n };
            try filter_eval.evaluate(flt, &flt_batch, &sel, f.lookup, a);
            kept = sel.count();
            if (kept == 0) return;
        }
        if (f.q.keys == null) {
            const batch: Batch = .{ .cols = cols, .num_rows = n };
            const handled = try a.alloc(bool, w.states.len);
            @memset(handled, false);
            if (try expr_agg.updateSharedInteger(a, f.q.calls, w.states, handled, &batch, f.lookup, &sel)) return;
            for (f.q.calls, w.states) |call, *state|
                try expr_agg.updateOneWithCharge(a, f.gpa, state, call, &batch, f.lookup, &sel, w.winners);
            return;
        }
        const chunk: consumer.ChunkFold = .{
            .gpa = f.gpa,
            .table = w.table,
            .calls = f.q.calls,
            .keys = f.keys,
            .lookup = f.lookup,
            .consumed = f.reads,
            // No wide code products: whether one is funded would follow from what other workers hold.
            .budget = null,
            .context = .{ .winner_charge = w.winners },
            // Whether a batch codes follows from its values alone, so the first error in it is the same on any run.
            .try_coded = true,
        };
        // A row group may join to more rows than `firstPosition` has room for.
        _ = try chunk.fold(a, cols, n, &sel, (@as(u64, w.job) << 40) + w.folded);
    }

    fn finishChunk(_: *anyopaque, _: usize) anyerror!void {}

    /// The text gathered points into the job's row group, so the last rows fold before it goes.
    fn finishJob(ptr: *anyopaque, worker: usize, job: usize) anyerror!void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        const w = &f.workers[worker];
        if (w.rows != 0) f.fold(w) catch |e| return w.charged.refusal(e);
        if (f.merge) |*m| m.finish(job) catch |e| {
            // Nothing merges past this, so no job may wait for it.
            m.fail();
            return e;
        };
    }

    fn abort(ptr: *anyopaque, job: usize) void {
        const f: *Fold = @ptrCast(@alignCast(ptr));
        if (f.merge) |*m| m.failFrom(job);
    }

    fn answer(f: *Fold, arena: std.mem.Allocator, lists: std.mem.Allocator) !Answer {
        // No build row or no probe row: no job ran.
        if (f.workers.len == 0) try begin(f, 1, 0);
        const threads = @max(1, f.plan.threads);
        var matched = f.counted.load(.monotonic);
        if (countsRows(f.q)) for (f.statesOf(0)) |*state| {
            state.* = .{ .count = @intCast(matched) };
        };
        for (f.workers) |*w| {
            w.scratch.deinit();
            w.buffers.deinit();
            w.winners.releaseSlack();
            matched += w.matched;
        }
        f.workers = &.{};
        if (f.q.keys == null) {
            f.winners.settle(0);
            return folded_answer.ofAccumulators(f.gpa, arena, f.budget, f.states, f.q, matched);
        }
        const tables = if (f.ordered) f.parts else f.tables;
        return folded_answer.ofTables(f.gpa, arena, f.arena, lists, f.budget, tables, f.q, f.meta, threads, matched, .{}, false);
    }
};

/// Appends rows `idx` of `src` at `at` to the buffer `dst`, its levels in `defs` from the first NULL of a batch on.
fn gather(comptime may_empty: bool, dst: *Column, defs: []u32, nulls: *bool, at: usize, src: Column, idx: []const u32) !void {
    const info = src.nullInfo();
    if (info.def_levels) |levels| {
        var valid: u32 = 1;
        for (idx, defs[at..][0..idx.len]) |r, *d| {
            d.* = if (may_empty and r == hash_join.EMPTY) 0 else @intFromBool(levels[r] >= info.max_def);
            valid &= d.*;
        }
        if (valid == 0 and !nulls.*) {
            @memset(defs[0..at], 1);
            nulls.* = true;
        }
    } else if (may_empty) {
        var valid: u32 = 1;
        for (idx, defs[at..][0..idx.len]) |r, *d| {
            d.* = @intFromBool(r != hash_join.EMPTY);
            valid &= d.*;
        }
        if (valid == 0 and !nulls.*) {
            @memset(defs[0..at], 1);
            nulls.* = true;
        }
    } else if (nulls.*) @memset(defs[at..][0..idx.len], 1);
    switch (dst.*) {
        inline else => |d, to| {
            const T = std.meta.Elem(@TypeOf(d.values));
            const out = @constCast(d.values)[at..][0..idx.len];
            switch (src) {
                inline else => |s, from| if (comptime from == to or (from == .i32 and to == .i64)) {
                    if (may_empty) {
                        if (s.codesOnly()) {
                            for (idx, out) |r, *v| v.* = if (r == hash_join.EMPTY) emptyValue(T) else widen(T, s.dict[s.codes.?[r]]);
                        } else for (idx, out) |r, *v| v.* = if (r == hash_join.EMPTY) emptyValue(T) else widen(T, s.values[r]);
                    } else {
                        if (s.codesOnly()) {
                            for (idx, out) |r, *v| v.* = widen(T, s.dict[s.codes.?[r]]);
                        } else for (idx, out) |r, *v| v.* = widen(T, s.values[r]);
                    }
                } else return error.BadColumn,
            }
        },
    }
}

inline fn emptyValue(comptime T: type) T {
    return switch (T) {
        bool => false,
        []const u8 => &.{},
        else => 0,
    };
}

/// A stored value as the buffer holds it: an unsigned integer stored as INT32 is the only one wider there.
inline fn widen(comptime T: type, v: anytype) T {
    return if (T == @TypeOf(v)) v else @as(u32, @bitCast(v));
}

const testing = std.testing;

test "gather reads an unsigned column by its values or by its codes alone" {
    const big: i32 = @bitCast(@as(u32, 4_000_000_000));
    for ([_]Column{
        .{ .i32 = .{ .values = &.{ 7, big, 7 } } },
        .{ .i32 = .{ .values = &.{}, .dict = &.{ 7, big }, .codes = &.{ 0, 1, 0 } } },
    }) |src| {
        var out: [2]i64 = undefined;
        var defs: [2]u32 = undefined;
        var nulls = false;
        var dst: Column = .{ .i64 = .{ .values = &out } };
        try gather(false, &dst, &defs, &nulls, 0, src, &.{ 2, 1 });
        try testing.expectEqual([_]i64{ 7, 4_000_000_000 }, out);
    }
}

pub fn writeTestFile(a: std.mem.Allocator, path: []const u8, cols: anytype) !void {
    const fd = try engine_write.createFile(path);
    defer local_fs.close(fd);
    var sink: engine_write.FdSink = .{ .fd = fd };
    var out: [cols.len]expr_agg.OutputCol = undefined;
    inline for (cols, &out, 0..) |values, *o, i| {
        const tag, const stored: schema.Type = switch (std.meta.Elem(@TypeOf(values))) {
            i32 => .{ "i32", .INT32 },
            i64 => .{ "i64", .INT64 },
            f64 => .{ "f64", .DOUBLE },
            else => .{ "string", .BYTE_ARRAY },
        };
        o.* = .{ .name = "kgfv"[i..][0..1], .col = @unionInit(Column, tag, .{ .values = values }), .parquet_type = stored, .nullable = false };
    }
    _ = try consumer.writeAggregateRows(a, sink.sink(), &out, @intCast(cols[0].len), .SNAPPY, .{}, .{});
}

fn groupTestJoin(a: std.mem.Allocator, budget: *core_memory.SharedBudget, plan: join_input.Plan, aggs: []const u8) ![]const []const scan.AggValue {
    const meta = try join_input.joinedSchema(testing.allocator, a, plan);
    const bound = try @import("../core/scan/test_support.zig").bindFlags(a, &meta, .{ .aggregate = aggs, .group_by = "g" });
    const q = try execute.bindAggregateQuery(a, .{ .inputs = &.{}, .bound_aggregate = bound, .dependent_keys = false }, &meta);
    var answer = try run(testing.allocator, a, testing.io, budget, plan, &meta, &q);
    defer answer.deinit(testing.allocator, budget);
    const rows = try a.dupe([]const scan.AggValue, answer.result.output.group_rows.?);
    for (rows) |*row| row.* = try a.dupe(scan.AggValue, row.*);
    return rows;
}

/// The one row of `aggs`, strings aside.
fn aggregateTestJoin(a: std.mem.Allocator, budget: *core_memory.SharedBudget, plan: join_input.Plan, aggs: []const u8) ![]const scan.AggValue {
    const meta = try join_input.joinedSchema(testing.allocator, a, plan);
    const bound = try @import("../core/scan/test_support.zig").bindFlags(a, &meta, .{ .aggregate = aggs });
    const q = try execute.bindAggregateQuery(a, .{ .inputs = &.{}, .bound_aggregate = bound, .dependent_keys = false }, &meta);
    var answer = try run(testing.allocator, a, testing.io, budget, plan, &meta, &q);
    defer answer.deinit(testing.allocator, budget);
    const row = try a.alloc(scan.AggValue, q.calls.len);
    for (row, answer.result.output.aggs) |*v, item| v.* = item.value;
    return row;
}

test "a join folds into the groups of its stored rows, the same at every thread count and limit, or raises its first error" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    // Five values of `g` in the first file and one a row in the others, so some batches group by code and some don't.
    // The second file stores `k` as BIGINT, the fourth `v` as bytes. A fifth is the build side, a sixth has no row.
    const n = 20_000;
    var paths: [6][]const u8 = undefined;
    for (&paths, 0..) |*path, i| path.* = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ tmp.path, i });
    var k32: [n]i32, var k64: [n]i64, var g: [n]i64, var f: [n]f64, var v: [n]i64 = @as(struct { [n]i32, [n]i64, [n]i64, [n]f64, [n]i64 }, undefined);
    for (0..3) |file| {
        for (&k32, &k64, &g, &f, &v, file * n..) |*a32, *a64, *gv, *fv, *vv, i| {
            a32.* = @intCast(i % 900);
            a64.* = a32.*;
            gv.* = @intCast(if (file == 0) i % 5 else i);
            fv.* = 1.0 / @as(f64, @floatFromInt(i + 1));
            // Overflows `v * 4` in the second file, `v + 4` in the third.
            vv.* = if (i == n + 4700) std.math.maxInt(i64) / 2 else if (i == 2 * n + 5000) std.math.maxInt(i64) else 1;
        }
        if (file == 1) try writeTestFile(a, paths[1], .{ &k64, &g, &f, &v }) else try writeTestFile(a, paths[file], .{ &k32, &g, &f, &v });
    }
    try writeTestFile(a, paths[3], .{ &k32, &g, &f, &@as([n][]const u8, @splat("x")) });
    for (k64[0..1200], g[0..1200], 0..) |*kv, *gv, i| {
        kv.* = @intCast(i % 600);
        gv.* = 4;
    }
    try writeTestFile(a, paths[4], .{ k64[0..1200], g[0..1200] });
    try writeTestFile(a, paths[5], .{ k64[0..0], g[0..0] });
    var diag: Diag = .{};
    var files: [5]join_input.ParquetSource = undefined;
    const sets = [5][]const []const u8{ paths[0..3], paths[4..5], paths[5..6], paths[2..4], &.{ paths[3], paths[2] } };
    for (&files, sets) |*file, set| file.* = try .open(testing.allocator, set);
    defer for (&files) |*file| file.deinit();
    var steps = [_]join_input.StepSpec{.{ .build = .{ .parquet = &files[1] }, .keys = &.{.{ .left_col = 0, .right_col = 0 }} }};
    var plan: join_input.Plan = .{
        .probe = .{ .parquet = &files[0] },
        .steps = &steps,
        .outputs = &.{ .{ .side = 0, .col = 1, .name = "g" }, .{ .side = 0, .col = 2, .name = "f" }, .{ .side = 0, .col = 3, .name = "v" }, .{ .side = 1, .col = 1, .name = "w" } },
        .diag = &diag,
    };
    var budget: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    const stored = try join_stage.run(testing.allocator, testing.io, &budget, plan);
    var want: std.AutoArrayHashMapUnmanaged(i64, f64) = .empty;
    for (stored.mem.cols[0].i64.values, stored.mem.cols[1].f64.values) |gv, fv| (try want.getOrPutValue(a, gv, 0)).value_ptr.* += fv;
    const stored_rows: i64 = @intCast(stored.mem.cols[0].i64.values.len);
    stored.deinit(testing.allocator);
    const one = try groupTestJoin(a, &budget, plan, "sum(f) as s");
    for (want.keys(), want.values(), one) |gv, sum, row| {
        try testing.expectEqual(gv, row[0].i);
        try testing.expectApproxEqRel(sum, row[1].f, 1e-12);
    }
    const totals = "sum(f) as s, count(f) as n, count(*) as m, min(g) as lo, max(g) as hi, avg(w) as w";
    const row = try aggregateTestJoin(a, &budget, plan, totals);
    var total: f64 = 0;
    for (want.values()) |sum| total += sum;
    try testing.expectApproxEqRel(total, row[0].f, 1e-12);
    const joined: scan.AggValue = .{ .i = stored_rows };
    try testing.expectEqualDeep(&[_]scan.AggValue{ joined, joined, .{ .i = 0 }, .{ .i = 3 * n - 1 }, .{ .f = 4 } }, row[1..]);
    for ([_]usize{ 1, 2, 8 }) |threads| {
        plan.threads = threads;
        try testing.expectError(error.IntegerOverflowMul, aggregateTestJoin(a, &budget, plan, "sum(v + w) as x, sum(v * w) as y"));
        try testing.expectEqualDeep(&[_]scan.AggValue{ joined, joined }, try aggregateTestJoin(a, &budget, plan, "count(*) as x, count(*) as y"));
        try testing.expectError(error.IntegerOverflowMul, groupTestJoin(a, &budget, plan, "sum(v + w) as x, sum(v * w) as y"));
        try testing.expectError(error.IntegerOverflowAdd, groupTestJoin(a, &budget, plan, "sum(v + w) as x"));
        for ([_]usize{ 1024, 24, 12, 6, 3 }) |mib| {
            budget.limit = mib << 20;
            defer budget.limit = 1 << 30;
            if (groupTestJoin(a, &budget, plan, "sum(f) as s")) |rows| {
                try testing.expect(mib > 3);
                try testing.expectEqualDeep(one, rows);
            } else |e| try testing.expect(e == error.ExceededMemoryBudget and mib < 1024);
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            if (aggregateTestJoin(a, &budget, plan, totals)) |got| {
                try testing.expectEqualDeep(row, got);
            } else |e| try testing.expect(e == error.ExceededMemoryBudget and mib < 24);
            try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
    steps[0].build = .{ .parquet = &files[2] };
    try testing.expectEqual(@as(usize, 0), (try groupTestJoin(a, &budget, plan, "sum(f) as s")).len);
    for ([_][]const u8{ "count(*) as n", "count(f) as n, sum(f) as s, min(g) as lo" }) |aggs| {
        const none = try aggregateTestJoin(a, &budget, plan, aggs);
        try testing.expectEqual(@as(i128, 0), none[0].i);
        for (none[1..]) |value| try testing.expect(value == .null_val);
    }
    // Whichever file comes first, unlike types are refused by name: `sum` never binds to bytes.
    for (files[3..], sets[3..]) |*file, pair| {
        plan.probe = .{ .parquet = file };
        diag = .{};
        try testing.expectError(error.SchemaMismatch, groupTestJoin(a, &budget, plan, "sum(v) as s"));
        try testing.expectEqualStrings(pair[1], diag.input.?);
        try testing.expectEqualStrings(pair[0], diag.detail.column_types.first_input);
    }
}
