//! A stage's groups folded straight into the query that reads them: `SELECT count(*), max(c) FROM (SELECT k, count(*)
//! AS c FROM t GROUP BY k)`. The direct fold hands each partition's groups over as it finishes them
//! (`scan_types.GroupSink`), so no answer of the stage is copied, sorted, written or read back.
//!
//! The stage runs as any other, and then the query that reads it does too, finding its answer made. Where the pipe does
//! not take the groups, or anything goes wrong in it, the stage's answer is written as it always was and the query that
//! reads it reports its own errors.
const std = @import("std");
const build_options = @import("build_options");
const schema = @import("../core/schema.zig");
const agg_plan = @import("../core/agg_plan.zig");
const consumer = @import("../core/consumer.zig");
const core_memory = @import("../core/memory.zig");
const expr_agg = @import("../core/expr/agg.zig");
const expr_ast = @import("../core/expr/ast.zig");
const filter_eval = @import("../core/filter/eval.zig");
const filter_selection = @import("../core/filter/selection.zig");
const sql_parser = @import("../core/expr/sql_parser.zig");
const scan = @import("../core/scan.zig");
const execute = @import("../core/scan/execute.zig");
const orderSensitive = @import("../core/scan/plan.zig").orderSensitive;
const aggregate = @import("aggregate.zig");
const bound_plan = @import("bound_plan.zig");
const folded_answer = @import("folded_answer.zig");
const mem_stage = @import("mem_stage.zig");
const meaning_plan = @import("meaning_plan.zig");
const types = @import("types.zig");
const write = @import("write.zig");

const GroupColType = scan.GroupColType;

pub const Pipe = struct {
    gpa: std.mem.Allocator,
    /// Holds the stage the answer stands in for, under `stage`.
    store: *mem_stage.Store,
    /// The table the query reads, and the query.
    stage: []const u8,
    sql: []const u8,
    admit: if (build_options.enable_sql) sql_parser.Admit else void,
    /// What lasts until the answer is read: the bound query, and the answer's state.
    arena: std.heap.ArenaAllocator,
    limit: ?usize = null,
    inner_ordered: bool = false,
    visible_cols: ?usize = null,
    reader: ?Reader = null,
    answer: ?folded_answer.Answer = null,

    pub fn init(store: *mem_stage.Store, stage: []const u8, sql: []const u8, admit: sql_parser.Admit, limit: ?usize) Pipe {
        return .{
            .gpa = store.gpa,
            .store = store,
            .stage = stage,
            .sql = sql,
            .admit = admit,
            .limit = limit,
            .arena = .init(store.gpa),
        };
    }

    pub fn deinit(p: *Pipe) void {
        // The store may outlive this, so the table that points here goes first.
        if (p.store.get(p.stage)) |tbl| if (tbl.piped == p) p.store.remove(p.stage);
        reset(p);
        p.arena.deinit();
    }

    /// Where the groups of a stage go, or null when `order` leaves its answer not all of its groups.
    pub fn sink(p: *Pipe, order: expr_ast.ResultOrder) ?scan.scan_types.GroupSink {
        if (order.limit != null or order.offset != 0 or order.post or order.repeat != null or order.hidden.len > 0)
            return null;
        p.inner_ordered = order.keys.len > 0;
        return .{ .ctx = p, .takes = takes, .begin = begin, .consume = consume, .finish = finish, .reset = reset };
    }

    fn takes(
        ctx: *anyopaque,
        outputs: []const scan.scan_types.BoundOutputColumn,
        cols: []const GroupColType,
        n_keys: usize,
    ) ?[]const usize {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        reset(p);
        _ = p.arena.reset(.retain_capacity);
        p.reader = Reader.init(p.arena.allocator(), p.*, outputs, cols, n_keys) catch return null;
        const r = p.reader orelse return null;
        p.visible_cols = r.visible_cols;
        return r.reads;
    }

    fn begin(ctx: *anyopaque, ledger: *core_memory.SharedBudget, workers: usize) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        reset(p);
        try p.reader.?.begin(p.gpa, p.arena.allocator(), ledger, workers);
    }

    fn consume(ctx: *anyopaque, worker: usize, groups: scan.TypedAnswer, first: []const u32) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        try p.reader.?.fold(p.gpa, &p.reader.?.workers[worker], groups, first);
    }

    fn finish(ctx: *anyopaque) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        const r = &p.reader.?;
        const a = p.arena.allocator();
        const threads = @max(1, r.workers.len);
        var matched: u64 = 0;
        for (r.workers) |w| matched += w.matched;
        r.stop();
        const ledger = r.ledger.?;
        var made = if (r.q.keys != null) blk: {
            var lists_charged: core_memory.Charged = .{ .child = p.gpa, .budget = ledger };
            var scratch = std.heap.ArenaAllocator.init(lists_charged.allocator());
            defer scratch.deinit();
            const ans = folded_answer.ofTables(
                p.gpa,
                a,
                scratch.allocator(),
                lists_charged.allocator(),
                ledger,
                r.tables,
                &r.q,
                &r.meta,
                threads,
                matched,
                r.order,
                false,
            ) catch |e| return lists_charged.refusal(e);
            r.dropTables();
            break :blk ans;
        } else try folded_answer.ofAccumulators(p.gpa, a, ledger, r.accs, &r.q, matched);
        // The stage's ledger ends with it: the store holds the answer until the query has read it.
        const charge = made.charge;
        made.charge = 0;
        ledger.release(charge);
        errdefer made.deinit(p.gpa, &p.store.budget);
        if (charge != 0) made.charge = p.store.budget.drawExact(charge) orelse return error.ExceededMemoryBudget;
        try p.store.putPiped(p.stage, r.meta.schema.items[1..], p);
        p.answer = made;
        r.accs = &.{};
        r.ledger = null;
    }

    fn reset(ctx: *anyopaque) void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        if (p.reader) |*r| r.drop(p.gpa);
        if (p.answer) |*a| a.deinit(p.gpa, &p.store.budget);
        p.answer = null;
    }

    /// The query's answer, its groups already folded.
    pub fn finishQuery(p: *Pipe, ctx: types.Context, arena: std.mem.Allocator, args: types.QueryArgs) !types.AggResult {
        var made = p.answer.?;
        p.answer = null;
        defer p.store.budget.release(made.charge);
        if (args.diag) |d| d.execution_started = true;
        var t: types.Timings = .{};
        t.core.paths.mark(.piped_groups);
        if (p.visible_cols) |vc| made.result.visible_cols = vc;
        const intact: aggregate.Intact = .{ .ctx = p, .check = struct {
            fn check(_: *const anyopaque) anyerror!void {}
        }.check };
        return aggregate.answerAggregate(ctx, arena, args, &made.result, &p.store.budget, &t, .{}, intact, null, null);
    }
};

/// True when `outer_keys` covers every inner group key directly, keeping group cardinality near the inner scan.
fn outerCoversInnerKeys(
    outer_keys: []const expr_ast.Expr,
    inner_outputs: []const scan.scan_types.BoundOutputColumn,
    n_inner_keys: usize,
) bool {
    if (n_inner_keys == 0 or outer_keys.len < n_inner_keys) return false;
    for (0..n_inner_keys) |ki| {
        const covered = for (outer_keys) |ok| {
            if (ok == .col_ref) {
                const out = inner_outputs[ok.col_ref.col_idx];
                if (out.derived == null and out.source == .key and out.source.key == ki) break true;
            }
        } else false;
        if (!covered) return false;
    }
    return true;
}

/// Outer GROUP BY keys supported by the pipe: integer, date, or DECIMAL inner group keys / aggregate results.
fn isSupportedGroupKey(k: expr_ast.Expr, elem: schema.SchemaElement, col: GroupColType) bool {
    if (k != .col_ref) return false;
    return switch (col.lane) {
        .dec => true,
        .i64 => switch (elem.type orelse return false) {
            .INT32, .INT64 => if (elem.effectiveLogicalType()) |lt| lt == .INTEGER or lt == .DATE else true,
            else => false,
        },
        else => false,
    };
}

/// The query that reads the groups, bound to the columns they have.
const Reader = struct {
    meta: schema.FileMetaData,
    q: execute.BoundQueryPhase,
    order: expr_ast.ResultOrder,
    visible_cols: ?usize = null,
    /// The stage's columns the query reads, their names and types, and where each column of the stage is among them.
    reads: []const usize,
    consumed: []const bool,
    names: []const []const u8,
    types: []const GroupColType,
    lookup: []const ?usize,

    ledger: ?*core_memory.SharedBudget = null,
    saved_block: usize = 0,
    workers: []Worker = &.{},
    winners: expr_agg.WinnerCharge = undefined,
    /// One per call for each worker (scalar), or one GroupTable per worker (grouped).
    accs: []expr_agg.Accumulator = &.{},
    tables: []expr_agg.GroupTable = &.{},

    const Worker = struct {
        charged: core_memory.Charged,
        scratch: std.heap.ArenaAllocator,
        accs: []expr_agg.Accumulator,
        table: ?*expr_agg.GroupTable = null,
        winners: *expr_agg.WinnerCharge,
        matched: u64 = 0,
    };

    /// Null where the order groups come in could show in the answer, or the query does more than aggregate them. An
    /// error is the query's own, which it reports when it runs.
    fn init(
        a: std.mem.Allocator,
        p: Pipe,
        outputs: []const scan.scan_types.BoundOutputColumn,
        cols: []const GroupColType,
        n_inner_keys: usize,
    ) !?Reader {
        // Without the SQL parser there is no such query, and nobody makes a pipe.
        if (comptime !build_options.enable_sql) return null;
        var pq = try sql_parser.parseSqlPlanWith(a, p.sql, p.admit);
        const query = pq.syntax orelse return null;
        if (query.join != null or !query.aggregate) return null;
        if (!std.mem.eql(u8, pq.table_name, p.stage)) return null;
        // Let the outer query handle `--limit` conflicts with SQL `LIMIT`.
        if (p.limit != null and pq.result_order.limit != null) return null;
        if (query.keys != null and p.limit != null) pq.result_order.limit = @intCast(p.limit.?);
        if (pq.result_order.post or pq.result_order.repeat != null) return null;
        if (query.keys == null) {
            if (pq.result_order.hidden.len > 0) return null;
        } else if (p.inner_ordered or (pq.result_order.keys.len == 0 and
            (pq.result_order.offset > 0 or (pq.result_order.limit orelse 0) > 0)))
        {
            return null;
        }
        for (cols) |c| if (c.lane == .avg or c.lane == .avg_dec) return null;

        // The columns as the stage's file would have them.
        const none = try a.alloc(scan.TypedAnswer.TypedColumn, cols.len);
        for (cols, none) |c, *col| col.* = switch (c.lane) {
            inline .i64, .f64, .string, .dec => |lane| @unionInit(
                scan.TypedAnswer.TypedColumn,
                @tagName(lane),
                .{ .values = &.{}, .defs = &.{} },
            ),
            .avg, .avg_dec => unreachable,
        };
        const own = try a.alloc([]const u8, outputs.len);
        for (outputs, own) |from, *to| to.* = try a.dupe(u8, from.name);
        const outs = try write.typedColumns(a, own, cols, .{ .rows = 0, .columns = none });
        const elems = try a.alloc(schema.SchemaElement, cols.len);
        for (outs.items, elems) |out, *e| e.* = consumer.aggLeafElem(out);
        const meta = try mem_stage.metaOf(a, elems, 0);

        var cache: bound_plan.Cache = .{};
        const args: types.QueryArgs = .{
            .inputs = &.{},
            .plan_source = try meaning_plan.sqlSource(a, query, pq.result_order),
            .plan_cache = &cache,
            .select_cols = pq.select_cols,
        };
        const bound = (try args.boundAggregate(a, &meta)) orelse return null;
        const q = try execute.bindAggregateQuery(a, .{
            .inputs = &.{},
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .dependent_keys = false,
            .bound_aggregate = bound,
        }, &meta);
        if (q.keys) |keys| {
            if (keys.len == 0) return null;
            for (keys) |k| if (k != .col_ref or
                !isSupportedGroupKey(k, elems[k.col_ref.col_idx], cols[k.col_ref.col_idx]))
                return null;
            if (outerCoversInnerKeys(keys, outputs, n_inner_keys)) return null;
            const group_outs = q.outputs orelse return null;
            for (group_outs) |out| if (out.derived != null) return null;
        }
        if (orderSensitive(q.calls)) return null;
        for (q.calls) |call| if (!mem_stage.isSupportedScalarAggCall(call)) return null;

        const consumed = try agg_plan.consumedColumns(a, q.calls, q.keys, cols.len);
        const read = try a.dupe(bool, consumed);
        if (q.filter) |f| try agg_plan.markFilterColumns(a, f, read);
        const n = std.mem.countScalar(bool, read, true);
        const reads = try a.alloc(usize, n);
        const read_names = try a.alloc([]const u8, n);
        const read_types = try a.alloc(GroupColType, n);
        const lookup = try a.alloc(?usize, cols.len);
        var at: usize = 0;
        for (read, lookup, 0..) |yes, *l, ci| {
            l.* = if (yes) at else null;
            if (!yes) continue;
            reads[at] = ci;
            read_names[at] = own[ci];
            read_types[at] = cols[ci];
            // A scan decodes a narrow unsigned integer wide, which the fold's lane is already.
            if (elems[ci].type == .INT32 and schema.isUnsignedIntTo32(elems[ci])) read_types[at].source = null;
            at += 1;
        }
        return .{
            .meta = meta,
            .q = q,
            .order = pq.result_order,
            .reads = reads,
            .consumed = consumed,
            .names = read_names,
            .types = read_types,
            .lookup = lookup,
            .visible_cols = if (bound.layout) |l| l.visible_count else null,
        };
    }

    fn begin(
        r: *Reader,
        gpa: std.mem.Allocator,
        a: std.mem.Allocator,
        ledger: *core_memory.SharedBudget,
        n: usize,
    ) !void {
        const calls = r.q.calls;
        r.ledger = ledger;
        r.saved_block = ledger.block;
        r.winners = .{ .ledger = ledger };
        errdefer r.drop(gpa);

        var accs: []expr_agg.Accumulator = &.{};
        var tables: []expr_agg.GroupTable = &.{};
        if (r.q.keys) |keys| {
            tables = try a.alloc(expr_agg.GroupTable, n);
            const stride = expr_agg.fixedGroupStride(keys) orelse 0;
            for (tables) |*t| {
                t.* = .init(gpa, 0);
                t.shared = ledger;
                t.fixed_stride = stride;
                t.compact.configure(calls);
            }
            r.tables = tables;
            ledger.block = core_memory.SharedBudget.blockFor(ledger.limit, n);
        } else {
            accs = try a.alloc(expr_agg.Accumulator, n * calls.len);
            for (accs, 0..) |*acc, i| acc.* = .init(calls[i % calls.len]);
            r.accs = accs;
        }
        const workers = try a.alloc(Worker, n);
        const winners = try r.winners.initWorkers(a, n);
        for (workers, winners, 0..) |*w, *charge, i| {
            w.* = .{
                .charged = .{ .child = gpa, .budget = ledger },
                .scratch = undefined,
                .accs = if (tables.len == 0) accs[i * calls.len ..][0..calls.len] else &.{},
                .table = if (tables.len > 0) &tables[i] else null,
                .winners = charge,
            };
            w.scratch = .init(w.charged.allocator());
        }
        r.workers = workers;
    }

    fn fold(
        r: *const Reader,
        gpa: std.mem.Allocator,
        w: *Worker,
        groups: scan.TypedAnswer,
        first: []const u32,
    ) !void {
        _ = w.scratch.reset(.retain_capacity);
        const a = w.scratch.allocator();
        const outs = try write.typedColumns(a, r.names, r.types, groups);
        const cols = try a.alloc(filter_eval.Batch.Column, outs.items.len);
        for (outs.items, cols) |out, *col| col.* = out.col;
        const batch: filter_eval.Batch = .{ .cols = cols, .num_rows = groups.rows };
        var sel = try filter_selection.SelectionVector.init(a, groups.rows);
        if (r.q.filter) |f| try filter_eval.evaluate(f, &batch, &sel, r.lookup, a);
        const kept = sel.count();
        if (kept == 0) return;
        w.matched += kept;
        if (w.table) |tbl| {
            const chunk: consumer.ChunkFold = .{
                .gpa = gpa,
                .table = tbl,
                .calls = r.q.calls,
                .keys = r.q.keys.?,
                .lookup = r.lookup,
                .consumed = r.consumed,
                .budget = null,
                .context = .{ .winner_charge = w.winners, .ordinals = first },
                .try_coded = true,
            };
            _ = chunk.fold(a, cols, groups.rows, &sel, 0) catch |e| return w.charged.refusal(e);
            return;
        }
        for (r.q.calls, w.accs) |call, *acc|
            expr_agg.updateOneWithCharge(a, gpa, acc, call, &batch, r.lookup, &sel, w.winners) catch |e|
                return w.charged.refusal(e);
    }

    /// The workers give back everything but their accumulators (and grouped tables until `dropTables`).
    fn stop(r: *Reader) void {
        for (r.workers) |*w| {
            w.scratch.deinit();
            w.winners.releaseSlack();
        }
        r.workers = &.{};
        if (r.tables.len == 0) r.winners.settle(0);
        if (r.ledger) |l| l.block = r.saved_block;
    }

    fn dropTables(r: *Reader) void {
        for (r.tables) |*t| t.deinit();
        r.tables = &.{};
        r.winners.settle(0);
    }

    fn drop(r: *Reader, gpa: std.mem.Allocator) void {
        if (r.ledger == null) return;
        r.stop();
        r.dropTables();
        scan.owned_merge.freeOwnedAccumulatorStrings(gpa, r.accs);
        r.accs = &.{};
        r.ledger = null;
    }
};

const testing = std.testing;

/// Fails the `at`-th allocation and no other.
const FailOnce = struct {
    child: std.mem.Allocator,
    at: usize,
    count: usize = 0,

    fn allocator(f: *FailOnce) std.mem.Allocator {
        const A = std.mem.Allocator;
        return .{ .ptr = f, .vtable = &.{ .alloc = alloc, .resize = A.noResize, .remap = A.noRemap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const f: *FailOnce = @ptrCast(@alignCast(ctx));
        defer f.count += 1;
        return if (f.count == f.at) null else f.child.rawAlloc(n, a, ra);
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const f: *FailOnce = @ptrCast(@alignCast(ctx));
        f.child.rawFree(m, a, ra);
    }
};

const totals = "sum(v) AS s, count(*) AS c";

/// A stage over one file, and a query that reads it.
const TestQuery = struct {
    a: std.mem.Allocator,
    input: []const u8,
    stage: []const u8,
    aggregate: []const u8 = totals,
    group_by: []const u8 = "k",
    having: ?[]const u8 = null,
    inner_order_by: []const u8 = "",
    sql: []const u8,
    threads: usize = 1,
    max_memory: usize = 1 << 30,
    /// The pipe's and its store's.
    gpa: std.mem.Allocator = testing.allocator,

    fn exec(t: TestQuery, piped: ?*bool) !types.AggResult {
        const env = [_:null]?[*:0]const u8{"ZPQ_DIRECT_HASH_FOLD=1"};
        const ctx: types.Context = .{
            .gpa = testing.allocator,
            .env = .{ .block = .{ .slice = &env } },
            .io = testing.io,
        };
        var store: mem_stage.Store = .init(t.gpa, t.max_memory);
        defer store.deinit();
        var pipe: Pipe = .init(&store, t.stage, t.sql, .{}, null);
        defer pipe.deinit();
        const pq = try sql_parser.parseSqlPlanWith(t.a, t.sql, .{});
        const outer: types.QueryArgs = .{
            .inputs = &.{t.stage},
            .plan_source = try meaning_plan.sqlSource(t.a, pq.syntax.?, pq.result_order),
            .filter = pq.filter_str,
            .select_cols = pq.select_cols,
            .parallelism = t.threads,
            .max_memory = t.max_memory,
        };
        const inner_order = if (t.having != null or t.inner_order_by.len > 0) blk: {
            const h_clause = if (t.having) |h|
                try std.fmt.allocPrint(t.a, " HAVING {s}", .{h})
            else
                "";
            break :blk (try sql_parser.parseSqlPlanWith(t.a, try std.fmt.allocPrint(
                t.a,
                "SELECT {s}, {s} FROM '{s}' GROUP BY {s}{s}{s}",
                .{ t.group_by, t.aggregate, t.input, t.group_by, h_clause, t.inner_order_by },
            ), .{})).result_order;
        } else expr_ast.ResultOrder{};
        var inner = try @import("test_query.zig").runQuery(ctx, .{
            .inputs = &.{t.input},
            .aggregate = t.aggregate,
            .group_by = t.group_by,
            .result_order = inner_order,
            .output = t.stage,
            .typed_answer = true,
            .parallelism = t.threads,
            .max_memory = t.max_memory,
            .group_sink = if (piped != null) pipe.sink(inner_order) else null,
        });
        inner.deinit(testing.allocator);
        const took = pipe.answer != null;
        if (piped) |p| p.* = took;
        const got = if (took)
            (try mem_stage.tryExecuteScalarAgg(ctx, &store, store.get(t.stage).?, outer)).?
        else
            (try aggregate.runQuery(ctx, outer)).aggregate;
        errdefer {
            var tmp = got;
            tmp.deinit(testing.allocator);
        }
        try testing.expectEqual(took, got.timings.core.paths.has(.piped_groups));
        if (took) try testing.expectEqual(0, store.budget.used.load(.monotonic));
        return got;
    }

    /// The one row of a scalar answer, and whether the pipe gave it.
    fn run(t: TestQuery, piped: ?*bool) ![]const scan.AggValue {
        var got = try t.exec(piped);
        defer got.deinit(testing.allocator);
        const row = try t.a.alloc(scan.AggValue, got.output.aggs.len);
        for (row, got.output.aggs) |*v, item| v.* = item.value;
        return row;
    }

    /// The rows of a grouped answer, and whether the pipe gave them.
    fn runRows(t: TestQuery, piped: ?*bool) ![]const []const scan.AggValue {
        var got = try t.exec(piped);
        defer got.deinit(testing.allocator);
        const src = got.output.group_rows.?;
        const rows = try t.a.alloc([]const scan.AggValue, src.len);
        for (src, rows) |r, *dst| dst.* = try t.a.dupe(scan.AggValue, r);
        return rows;
    }
};

test "a query reads the groups of its stage as they finish, and answers or fails as it does from the stored stage" {
    const join_fold = @import("join_fold.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const n = 60_000;
    const k = try a.alloc(i64, n);
    const g = try a.alloc(i32, n);
    const f = try a.alloc(f64, n);
    const v = try a.alloc(i64, n);
    for (k, g, f, v, 0..) |*kv, *gv, *fv, *vv, i| {
        kv.* = @as(i64, @intCast(i % 20_000)) * 1_000_003;
        gv.* = @intCast(i % 11);
        // Sums whose last digits show the order their rows are added in.
        fv.* = 1.0 / @as(f64, @floatFromInt(i + 1));
        vv.* = if (i == 777) std.math.maxInt(i64) / 2 else @intCast(i % 1000);
    }
    const input = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, input, .{ k, g, f, v });
    const base: TestQuery = .{
        .a = a,
        .input = input,
        .stage = try std.fmt.allocPrint(a, "{s}/stage.parquet", .{tmp.path}),
        .sql = undefined,
    };

    const Case = struct {
        select: []const u8,
        aggregate: []const u8 = totals,
        piped: bool = true,
        fails: bool = false,
    };
    for ([_]Case{
        .{ .select = "count(*) AS n" },
        .{ .select = "count(*) AS n, max(c) AS m, min(s) AS lo, sum(c) AS t, avg(c) AS a" },
        .{ .select = "sum(c) AS t, count(s) AS n", .aggregate = "min(g) AS s, count(*) AS c" },
        .{ .select = "sum(k) AS t", .aggregate = "max(f) AS s, min(v) AS c" },
        .{ .select = "count(s) AS m, min(k) AS lo", .aggregate = "sum(f) AS s" },
        .{ .select = "count(*) AS n, sum(c + 1) AS t /* filtered */" },
        // Its own error, from the stored stage.
        .{ .select = "sum(s * 4) AS t", .piped = false, .fails = true },
        // The order groups come in would show.
        .{ .select = "sum(s) AS t", .aggregate = "sum(f) AS s", .piped = false },
        .{ .select = "max(s) AS t", .aggregate = "sum(f) AS s", .piped = false },
        .{ .select = "count(distinct c) AS t", .piped = false },
        // A mean is two values, which the stage rounds when it stores them.
        .{ .select = "max(s) AS t", .aggregate = "avg(v) AS s", .piped = false },
    }) |c| for ([_][]const u8{ "", " WHERE k >= 5000", " WHERE k < 0", " WHERE k > 1000 AND c <> 7" }) |where| {
        // `WHERE` reads `c` only where the stage has one.
        if (std.mem.find(u8, where, "c <>") != null and std.mem.find(u8, c.aggregate, " AS c") == null) continue;
        errdefer std.debug.print("{s}{s} over {s}\n", .{ c.select, where, c.aggregate });
        var q = base;
        q.aggregate = c.aggregate;
        q.sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'{s}", .{ c.select, q.stage, where });
        const want = q.run(null);
        for ([_]usize{ 1, 4, 16 }) |threads| {
            q.threads = threads;
            var piped = false;
            const got = q.run(&piped);
            if (want) |row| try testing.expectEqualDeep(row, try got) else |e| try testing.expectError(e, got);
            // With no row kept there is no error to raise.
            const no_error = c.fails and !std.meta.isError(want);
            try testing.expectEqual(c.piped or no_error, piped);
        }
    };

    var q = base;
    const outer = "SELECT count(*) AS n, max(s) AS m, sum(c) AS t FROM '{s}' WHERE k >= 5000";
    q.sql = try std.fmt.allocPrint(a, outer, .{q.stage});
    const want = try q.run(null);
    // Whatever allocation fails, the answer is the same: the pipe's, or the stored stage's.
    var fail: FailOnce = .{ .child = testing.allocator, .at = 0 };
    var declined: usize = 0;
    while (true) : (fail.at += 1) {
        errdefer std.debug.print("allocation {d} failed\n", .{fail.at});
        fail.count = 0;
        q.gpa = fail.allocator();
        var piped = false;
        try testing.expectEqualDeep(want, try q.run(&piped));
        declined += @intFromBool(!piped);
        if (fail.count <= fail.at) break;
    }
    try testing.expect(declined > 10 and fail.at > declined / 2);
    q.gpa = testing.allocator;
    // No limit refuses a query that answers without the pipe, or changes its answer.
    var answered: usize = 0;
    for ([_]usize{ 1, 4 }) |threads| for ([_]usize{ 64, 16, 8, 6, 5, 4, 3, 2, 1 }) |mib| {
        errdefer std.debug.print("-j{d}, {d} MiB\n", .{ threads, mib });
        q.threads = threads;
        q.max_memory = mib << 20;
        var piped = false;
        if (q.run(&piped)) |row| {
            try testing.expectEqualDeep(want, row);
            answered += 1;
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
            try testing.expectError(error.ExceededMemoryBudget, q.run(null));
        }
    };
    try testing.expect(answered > 4);
}

test "outer GROUP BY reads the groups of its stage as they finish" {
    const join_fold = @import("join_fold.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const n = 60_000;
    const k = try a.alloc(i64, n);
    const g = try a.alloc(i32, n);
    const f = try a.alloc(f64, n);
    const v = try a.alloc(i64, n);
    for (k, g, f, v, 0..) |*kv, *gv, *fv, *vv, i| {
        kv.* = @as(i64, @intCast(i % 20_000)) * 1_000_003;
        gv.* = @intCast(9 - (i % 10));
        fv.* = 1.0 / @as(f64, @floatFromInt(i + 1));
        vv.* = if (i == 777) std.math.maxInt(i64) / 2 else @intCast(i % 1000);
    }
    const input = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, input, .{ k, g, f, v });
    const base: TestQuery = .{
        .a = a,
        .input = input,
        .stage = try std.fmt.allocPrint(a, "{s}/stage.parquet", .{tmp.path}),
        .sql = undefined,
    };

    const Case = struct {
        select: []const u8,
        group_by: []const u8,
        order_by: []const u8 = "",
        aggregate: []const u8 = totals,
        having: ?[]const u8 = null,
        inner_order_by: []const u8 = "",
        where: []const u8 = "",
        outer_having: []const u8 = "",
        piped: bool = true,
        fails: bool = false,
    };
    const cn = "c, count(*) AS n";
    const mn = "m, count(*) AS n";
    const ma = "min(g) AS m, count(*) AS c";
    for ([_]Case{
        .{ .select = "c, count(*) AS n, max(s) AS hi", .group_by = "c", .order_by = " ORDER BY c" },
        .{ .select = "c, sum(s) AS t, count(*) AS n", .group_by = "c", .order_by = " ORDER BY t DESC, c LIMIT 3" },
        .{ .select = "c, m, count(*) AS n", .group_by = "c, m", .aggregate = ma, .order_by = " ORDER BY c, m" },
        // NULL outer key from filtered inner aggregate (k = 9 always has g = 0).
        .{
            .select = "sg, count(*) AS n",
            .group_by = "sg",
            .aggregate = "sum(g) FILTER (WHERE g > 0) AS sg",
            .order_by = " ORDER BY sg NULLS FIRST LIMIT 5",
        },
        // Hidden aggregate in outer HAVING and ORDER BY, plus outer WHERE and inner HAVING.
        .{
            .select = cn,
            .group_by = "c",
            .having = "count(*) > 1",
            .where = " WHERE k >= 0",
            .outer_having = " HAVING sum(s) > 100",
            .order_by = " ORDER BY max(s) DESC, c LIMIT 5",
        },
        // Zero groups (inner HAVING, outer WHERE, outer HAVING).
        .{ .select = cn, .group_by = "c", .having = "count(*) > 99", .order_by = " ORDER BY c" },
        .{ .select = cn, .group_by = "c", .where = " WHERE c < 0", .order_by = " ORDER BY c" },
        .{ .select = cn, .group_by = "c", .outer_having = " HAVING count(*) > 999999", .order_by = " ORDER BY c" },
        // Hidden group key in outer HAVING and ORDER BY must not change the group count or skip the pipe.
        .{ .select = "count(*) AS n", .group_by = "c", .outer_having = " HAVING c > 1", .order_by = " ORDER BY c" },
        // Outer keys covering every inner key keep today's route before the scan starts.
        .{ .select = "k, count(*) AS n", .group_by = "k", .order_by = " ORDER BY k LIMIT 5", .piped = false },
        // First appearance differs from key order (m arrives 9..0): keeps today's order without ORDER BY and on ties.
        .{ .select = mn, .group_by = "m", .aggregate = ma },
        .{ .select = mn, .group_by = "m", .aggregate = ma, .order_by = " ORDER BY n LIMIT 3" },
        // Inner ORDER BY sets the stored stage's first appearance, so outer GROUP BY keeps today's route.
        .{ .select = mn, .group_by = "m", .aggregate = ma, .inner_order_by = " ORDER BY m", .piped = false },
        // Bare LIMIT without ORDER BY keeps today's route; LIMIT 0 stays piped.
        .{ .select = cn, .group_by = "c", .order_by = " LIMIT 2", .piped = false },
        .{ .select = cn, .group_by = "c", .order_by = " LIMIT 0", .piped = true },
        // Overflow error from stored stage; unsupported keys/aggs keep today's route.
        .{ .select = "c, sum(s * 4) AS t", .group_by = "c", .order_by = " ORDER BY c", .piped = false, .fails = true },
        .{
            .select = "mx, count(*) AS n",
            .group_by = "mx",
            .aggregate = "max(f) AS mx",
            .order_by = " ORDER BY mx",
            .piped = false,
        },
        .{ .select = "c + 1 AS k1, count(*) AS n", .group_by = "c + 1", .order_by = " ORDER BY k1", .piped = false },
        .{ .select = "c, count(distinct k) AS n", .group_by = "c", .order_by = " ORDER BY c", .piped = false },
    }) |tc| {
        errdefer std.debug.print("GROUP BY {s} ({s})\n", .{ tc.group_by, tc.select });
        var q = base;
        q.aggregate = tc.aggregate;
        q.having = tc.having;
        q.inner_order_by = tc.inner_order_by;
        q.sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'{s} GROUP BY {s}{s}{s}", .{
            tc.select, q.stage, tc.where, tc.group_by, tc.outer_having, tc.order_by,
        });
        const want = q.runRows(null);
        for ([_]usize{ 1, 4, 16 }) |threads| {
            q.threads = threads;
            var piped = false;
            const got = q.runRows(&piped);
            if (want) |rows| try testing.expectEqualDeep(rows, try got) else |e| try testing.expectError(e, got);
            const no_error = tc.fails and !std.meta.isError(want);
            try testing.expectEqual(tc.piped or no_error, piped);
        }
    }

    for ([_][]const u8{ " ORDER BY c", " ORDER BY t DESC, c LIMIT 3" }) |tail| {
        var q = base;
        const tmpl = "SELECT c, count(*) AS n, sum(s) AS t FROM '{s}' WHERE k >= 5000 GROUP BY c{s}";
        q.sql = try std.fmt.allocPrint(a, tmpl, .{ q.stage, tail });
        const want = try q.runRows(null);
        var fail: FailOnce = .{ .child = testing.allocator, .at = 0 };
        var declined: usize = 0;
        while (true) : (fail.at += 1) {
            errdefer std.debug.print("grouped allocation {d} failed\n", .{fail.at});
            fail.count = 0;
            q.gpa = fail.allocator();
            var piped = false;
            try testing.expectEqualDeep(want, try q.runRows(&piped));
            declined += @intFromBool(!piped);
            if (fail.count <= fail.at) break;
        }
        try testing.expect(declined > 10 and fail.at > declined / 2);
        q.gpa = testing.allocator;

        var answered: usize = 0;
        for ([_]usize{ 1, 4 }) |threads| for ([_]usize{ 64, 16, 8, 6, 5, 4, 3, 2, 1 }) |mib| {
            errdefer std.debug.print("grouped -j{d}, {d} MiB\n", .{ threads, mib });
            q.threads = threads;
            q.max_memory = mib << 20;
            var piped = false;
            if (q.runRows(&piped)) |rows| {
                try testing.expectEqualDeep(want, rows);
                answered += 1;
            } else |e| {
                try testing.expectEqual(error.ExceededMemoryBudget, e);
                try testing.expectError(error.ExceededMemoryBudget, q.runRows(null));
            }
        };
        try testing.expect(answered > 4);
    }
}
