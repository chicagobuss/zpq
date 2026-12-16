//! A stage's groups folded straight into the query that reads them: `SELECT count(*), max(c) FROM (SELECT k, count(*)
//! AS c FROM t GROUP BY k)`. The direct fold hands each partition's groups over as it finishes them
//! (`scan_types.GroupSink`), so no answer of the stage is copied, sorted, written or read back.
//!
//! The stage runs as any other, and then the query that reads it does too, finding its answer made. Where the pipe does
//! not take the groups, or anything goes wrong in it, the stage's answer is written as it always was and the query that
//! reads it reports its own errors.
const std = @import("std");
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
const syntax_plan = @import("syntax_plan.zig");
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
    admit: sql_parser.Admit,
    /// What lasts until the answer is read: the bound query, and the answer's state.
    arena: std.heap.ArenaAllocator,
    reader: ?Reader = null,
    answer: ?folded_answer.Answer = null,

    pub fn init(store: *mem_stage.Store, stage: []const u8, sql: []const u8, admit: sql_parser.Admit) Pipe {
        return .{
            .gpa = store.gpa,
            .store = store,
            .stage = stage,
            .sql = sql,
            .admit = admit,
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
        return .{ .ctx = p, .takes = takes, .begin = begin, .consume = consume, .finish = finish, .reset = reset };
    }

    fn takes(ctx: *anyopaque, names: []const []const u8, cols: []const GroupColType) ?[]const usize {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        reset(p);
        _ = p.arena.reset(.retain_capacity);
        p.reader = Reader.init(p.arena.allocator(), p.*, names, cols) catch return null;
        return (p.reader orelse return null).reads;
    }

    fn begin(ctx: *anyopaque, ledger: *core_memory.SharedBudget, workers: usize) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        reset(p);
        try p.reader.?.begin(p.gpa, p.arena.allocator(), ledger, workers);
    }

    fn consume(ctx: *anyopaque, worker: usize, groups: scan.TypedAnswer) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        try p.reader.?.fold(p.gpa, &p.reader.?.workers[worker], groups);
    }

    fn finish(ctx: *anyopaque) anyerror!void {
        const p: *Pipe = @ptrCast(@alignCast(ctx));
        const r = &p.reader.?;
        const a = p.arena.allocator();
        var matched: u64 = 0;
        for (r.workers) |w| matched += w.matched;
        r.stop();
        const ledger = r.ledger.?;
        var made = try folded_answer.ofAccumulators(p.gpa, a, ledger, r.accs, &r.q, matched);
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
        const intact: aggregate.Intact = .{ .ctx = p, .check = struct {
            fn check(_: *const anyopaque) anyerror!void {}
        }.check };
        return aggregate.answerAggregate(ctx, arena, args, &made.result, &p.store.budget, &t, .{}, intact, null);
    }
};

/// The query that reads the groups, bound to the columns they have.
const Reader = struct {
    meta: schema.FileMetaData,
    q: execute.BoundQueryPhase,
    /// The stage's columns the query reads, their names and types, and where each column of the stage is among them.
    reads: []const usize,
    names: []const []const u8,
    types: []const GroupColType,
    lookup: []const ?usize,

    ledger: ?*core_memory.SharedBudget = null,
    workers: []Worker = &.{},
    winners: expr_agg.WinnerCharge = undefined,
    /// One per call for each worker.
    accs: []expr_agg.Accumulator = &.{},

    const Worker = struct {
        charged: core_memory.Charged,
        scratch: std.heap.ArenaAllocator,
        accs: []expr_agg.Accumulator,
        winners: *expr_agg.WinnerCharge,
        matched: u64 = 0,
    };

    /// Null where the order groups come in could show in the answer, or the query does more than aggregate them. An
    /// error is the query's own, which it reports when it runs.
    fn init(a: std.mem.Allocator, p: Pipe, names: []const []const u8, cols: []const GroupColType) !?Reader {
        const pq = try sql_parser.parseSqlPlanWith(a, p.sql, p.admit);
        const query = pq.syntax orelse return null;
        if (query.join != null or !query.aggregate or query.keys != null) return null;
        if (!std.mem.eql(u8, pq.table_name, p.stage) or pq.result_order.hidden.len > 0) return null;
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
        const own = try a.alloc([]const u8, names.len);
        for (names, own) |from, *to| to.* = try a.dupe(u8, from);
        const outs = try write.typedColumns(a, own, cols, .{ .rows = 0, .columns = none });
        const elems = try a.alloc(schema.SchemaElement, cols.len);
        for (outs.items, elems) |out, *e| e.* = consumer.aggLeafElem(out);
        const meta = try mem_stage.metaOf(a, elems, 0);

        var cache: bound_plan.Cache = .{};
        const args: types.QueryArgs = .{
            .inputs = &.{},
            .plan_source = syntax_plan.source(query),
            .plan_cache = &cache,
            .aggregate = pq.aggregate_str,
            .result_order = pq.result_order,
        };
        const bound = (try args.boundAggregate(a, &meta)) orelse return null;
        const q = try execute.bindAggregateQuery(a, .{
            .inputs = &.{},
            .aggregate = pq.aggregate_str orelse "",
            .bound_aggregate = bound,
        }, &meta);
        if (orderSensitive(q.calls)) return null;
        for (q.calls) |call| if (!mem_stage.isSupportedScalarAggCall(call)) return null;

        const read = try agg_plan.consumedColumns(a, q.calls, null, cols.len);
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
            .reads = reads,
            .names = read_names,
            .types = read_types,
            .lookup = lookup,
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
        const accs = try a.alloc(expr_agg.Accumulator, n * calls.len);
        for (accs, 0..) |*acc, i| acc.* = .init(calls[i % calls.len]);
        const workers = try a.alloc(Worker, n);
        r.winners = .{ .ledger = ledger };
        const winners = try r.winners.initWorkers(a, n);
        for (workers, winners, 0..) |*w, *charge, i| {
            w.* = .{
                .charged = .{ .child = gpa, .budget = ledger },
                .scratch = undefined,
                .accs = accs[i * calls.len ..][0..calls.len],
                .winners = charge,
            };
            w.scratch = .init(w.charged.allocator());
        }
        r.ledger = ledger;
        r.accs = accs;
        r.workers = workers;
    }

    fn fold(r: *const Reader, gpa: std.mem.Allocator, w: *Worker, groups: scan.TypedAnswer) !void {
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
        for (r.q.calls, w.accs) |call, *acc|
            try expr_agg.updateOneWithCharge(a, gpa, acc, call, &batch, r.lookup, &sel, w.winners);
    }

    /// The workers give back everything but their accumulators.
    fn stop(r: *Reader) void {
        for (r.workers) |*w| w.scratch.deinit();
        r.workers = &.{};
        r.winners.settle(0);
    }

    fn drop(r: *Reader, gpa: std.mem.Allocator) void {
        if (r.ledger == null) return;
        r.stop();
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
    sql: []const u8,
    threads: usize = 1,
    max_memory: usize = 1 << 30,
    /// The pipe's and its store's.
    gpa: std.mem.Allocator = testing.allocator,

    /// The one row of the answer, and whether the pipe gave it. The stage is written where it did not, as the CLI does.
    fn run(t: TestQuery, piped: ?*bool) ![]const scan.AggValue {
        const env = [_:null]?[*:0]const u8{"ZPQ_DIRECT_HASH_FOLD=1"};
        const ctx: types.Context = .{
            .gpa = testing.allocator,
            .env = .{ .block = .{ .slice = &env } },
            .io = testing.io,
        };
        var store: mem_stage.Store = .init(t.gpa, t.max_memory);
        defer store.deinit();
        var pipe: Pipe = .init(&store, t.stage, t.sql, .{});
        defer pipe.deinit();
        const pq = try sql_parser.parseSqlPlanWith(t.a, t.sql, .{});
        const outer: types.QueryArgs = .{
            .inputs = &.{t.stage},
            .plan_source = syntax_plan.source(pq.syntax.?),
            .aggregate = pq.aggregate_str,
            .filter = pq.filter_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = t.threads,
            .max_memory = t.max_memory,
        };
        var inner = try aggregate.runQuery(ctx, .{
            .inputs = &.{t.input},
            .aggregate = t.aggregate,
            .group_by = "k",
            .output = t.stage,
            .typed_answer = true,
            .parallelism = t.threads,
            .max_memory = t.max_memory,
            .group_sink = if (piped != null) pipe.sink(.{}) else null,
        });
        inner.deinit(testing.allocator);
        const took = pipe.answer != null;
        if (piped) |p| p.* = took;
        var got = if (took)
            (try mem_stage.tryExecuteScalarAgg(ctx, &store, store.get(t.stage).?, outer)).?
        else
            (try aggregate.runQuery(ctx, outer)).aggregate;
        defer got.deinit(testing.allocator);
        try testing.expectEqual(took, got.timings.core.paths.has(.piped_groups));
        const row = try t.a.alloc(scan.AggValue, got.output.aggs.len);
        for (row, got.output.aggs) |*v, item| v.* = item.value;
        if (took) try testing.expectEqual(0, store.budget.used.load(.monotonic));
        return row;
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
