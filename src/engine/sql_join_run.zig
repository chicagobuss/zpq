//! A join the lookup refuses, run on the hash join: each table's own query into memory, then either the GROUP BY folded
//! over the joined rows as they come (`join_fold.zig`) or the rows stored and read as any file.

const std = @import("std");
const zpq = @import("../zpq.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const core_memory = @import("../core/memory.zig");
const local_fs = @import("../local_fs.zig");
const execute = @import("../core/scan/execute.zig");
const sql_open = @import("sql_open.zig");
const bound_plan = @import("bound_plan.zig");
const syntax_plan = @import("syntax_plan.zig");
const types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const setops = @import("setops.zig");
const print = @import("print.zig");
const write = @import("write.zig");
const join_input = @import("join_input.zig");
const join_stage = @import("join_stage.zig");
const join_fold = @import("join_fold.zig");
const join_sql = zpq.core.expr.sql_join_stage;
const sql_parser = zpq.core.expr.sql_parser;
const frontend = zpq.frontend;

/// What a GROUP BY over the joined rows runs from (`bound_plan.Source.hash_join`).
pub const HashJoin = struct {
    plan: join_input.Plan,
    /// The ledger that holds the plan's tables, and the whole query.
    budget: *core_memory.SharedBudget,
    /// The joined rows' schema (`join_input.joinedSchema`).
    meta: schema.FileMetaData,
    /// Those the join reads itself; a table read by its own query was checked at its end.
    files: []const *join_input.ParquetSource,

    pub fn intact(raw: *const anyopaque) anyerror!void {
        const self: *const HashJoin = @ptrCast(@alignCast(raw));
        for (self.files) |file| try file.intact();
    }

    /// What `err` of a run says: a file that changed under it, whatever its bytes led to. A build that doesn't fit is
    /// no table of the query's to name, as it may be one's filtered rows.
    pub fn failure(self: *const HashJoin, err: anyerror) anyerror {
        intact(self) catch return error.InputChanged;
        return if (err == error.JoinBuildExceedsBudget) error.ExceededMemoryBudget else err;
    }
};

pub const Opened = struct {
    open: sql_open.Open,
    own: ?*mem_stage.Store = null,
    store: *mem_stage.Store = undefined,
    /// Names of the tables this join put in `store`.
    names: []const []const u8 = &.{},
    files: std.ArrayList(*join_input.ParquetSource) = .empty,
    scratch: ?[]const u8 = null,
    bound: sql_open.Bound = undefined,

    pub fn deinit(o: *Opened) void {
        for (o.names) |name| o.store.remove(name);
        for (o.files.items) |file| file.deinit();
        if (o.own) |s| s.deinit();
        if (o.scratch) |dir| std.Io.Dir.cwd().deleteTree(o.open.ctx.io, dir) catch {};
    }

    fn openFile(o: *Opened, paths: []const []const u8) !*join_input.ParquetSource {
        const file = try o.open.arena.create(join_input.ParquetSource);
        try o.files.ensureUnusedCapacity(o.open.arena, 1);
        file.* = try .open(o.open.ctx.gpa, paths);
        o.files.appendAssumeCapacity(file);
        return file;
    }

    fn scratchFile(o: *Opened, name: []const u8) ![]const u8 {
        if (o.scratch == null) {
            const dir = try setops.scratchDirPath(o.open.arena, &.{}, null, ".zpq-prefix-");
            try setops.ensureScratchDir(o.open.ctx.io, dir);
            o.scratch = dir;
        }
        return std.fmt.allocPrint(o.open.arena, "{s}/{s}.parquet", .{ o.scratch.?, name });
    }
};

/// Plans and loads the join, and runs it where no fold takes its rows. Null when this planner refuses it too.
pub fn open(q: sql_open.Open, memo: *frontend.JoinMemo) !?*Opened {
    if (q.prebuilt != null or q.explain) return null;
    const a = q.arena;
    var schemas = q.schemas();
    schemas.restore(memo);
    defer schemas.save(memo);
    defer schemas.deinit();

    const plan = planQuietly(q, &schemas) catch |err| switch (err) {
        error.OutOfMemory, error.ExceededMemoryBudget => return err,
        else => return null,
    };
    if (q.limit != null and plan.reader.result_order.limit != null) {
        frontend.diagnosticPrint("zpq query: --limit conflicts with SQL LIMIT\n", .{});
        return error.BadArgs;
    }

    const o = try a.create(Opened);
    o.* = .{ .open = q };
    if (q.staged) |st| o.store = st.store else {
        const own = try a.create(mem_stage.Store);
        own.* = .init(q.ctx.gpa, q.max_memory orelse zpq.core.system.discoverAvailableMemory(q.ctx.env));
        o.own = own;
        o.store = own;
    }
    errdefer o.deinit();
    const threads = if (q.threads > 0) q.threads else zpq.core.system.discoverAvailableParallelism(q.ctx.env);

    const sides = try a.alloc(Side, plan.inputs.len);
    const names = try a.alloc([]const u8, plan.inputs.len);
    for (names, 0..) |*name, i| name.* = try std.fmt.allocPrint(a, "join input {d}", .{i});
    o.names = names;
    var paths: std.ArrayList([]const u8) = .empty;
    for (sides, names, 0..) |*side, name, i| {
        const listed = try schemas.listing(plan.inputs[i].path);
        try paths.appendSlice(a, listed);
        side.* = try load(o, &plan, i, name, listed, threads);
    }

    const joined = try a.create(HashJoin);
    joined.* = .{ .budget = &o.store.budget, .plan = try order(a, &plan, sides), .meta = undefined, .files = o.files.items };
    joined.plan.threads = threads;
    joined.plan.diag = q.ctx.diag;
    joined.meta = try join_input.joinedSchema(q.ctx.gpa, a, joined.plan);
    const pq = plan.reader;
    var source = syntax_plan.source(pq.syntax.?);
    const folds = try takes(a, pq, source, &joined.meta, q.ctx.diag);
    if (folds) source.hash_join = joined;
    o.bound = .{
        .pq = pq,
        .plan_source = source,
        .inputs = if (folds) paths.items else try a.dupe([]const u8, &.{storeRows(o, joined.plan) catch |err| return joined.failure(err)}),
        .mem_table = null,
        .remote_join = false,
        .remote_footers = null,
        .remote_read_policies = null,
    };
    if (!folds) try HashJoin.intact(joined);
    o.bound.scratch = o.scratch;
    return o;
}

/// The lookup's refusal stands where this planner refuses too, so nothing here prints.
fn planQuietly(q: sql_open.Open, schemas: *frontend.JoinSchemas) !join_sql.Plan {
    const a = q.arena;
    const said = frontend.diagnostic_fn;
    frontend.diagnostic_fn = sql_parser.muteDiagnostics;
    defer frontend.diagnostic_fn = said;
    var report: zpq.core.expr.sql_literals.Report = .{};
    const folded = try a.dupeSentinel(u8, try sql_parser.fold(a, q.sql, &report), 0);
    const paths = (try zpq.core.expr.sql_join.tablesAdmit(a, folded, q.admit)) orelse return error.UnsupportedJoin;
    const metas = try a.alloc(*const schema.FileMetaData, paths.len);
    for (paths, metas) |path, *meta| {
        if (std.mem.startsWith(u8, path, "s3://")) return error.UnsupportedJoin;
        meta.* = try frontend.JoinSchemas.footer(schemas, path);
    }
    const owners: sql_parser.Owners = .{ .metas = metas };
    const tables: zpq.core.expr.sql_join.Tables = .{ .paths = paths, .has = sql_parser.Owners.has, .same_key = join_sql.sameKey, .rows = &.{}, .ctx = &owners };
    return join_sql.plan(a, folded, report.markers, tables, "joined rows");
}

/// One table as the join reads it.
const Side = struct {
    input: join_input.Input,
    /// By place in `Input.columns`: the column's place in `input`.
    columns: []const usize,
    rows: usize,
};

/// A table without conditions is the join's to read. One with them goes through its own query: into memory, or to a
/// scratch file when its rows don't fit there, which the join reads as it needs.
fn load(o: *Opened, plan: *const join_sql.Plan, t: usize, name: []const u8, paths: []const []const u8, threads: usize) !Side {
    const a = o.open.arena;
    const in = plan.inputs[t];
    const columns = try a.alloc(usize, in.columns.len);
    // A file with a nested column, read or not, is none the join opens.
    if (in.where == null) if (o.openFile(paths)) |file| {
        for (in.columns, columns) |col, *at| at.* = try metadata.resolveColumn(&file.metas[0], col);
        return .{ .input = .{ .parquet = file }, .columns = columns, .rows = file.total_rows };
    } else |err| if (err != error.BadColumn) return err;
    for (columns, 0..) |*at, i| at.* = i;
    const pq = try plan.query(a, t);
    const budget = &o.store.budget;
    const reading = budget.available() / 4;
    var capture: mem_stage.Capture = .{ .store = o.store, .key = name };
    defer capture.deinit();
    var args: types.QueryArgs = .{
        .inputs = paths,
        .plan_source = syntax_plan.source(pq.syntax.?),
        .stage_timestamps = true,
        .filter = pq.filter_str,
        .select = pq.select_str,
        .select_cols = pq.select_cols,
        .parallelism = threads,
        .max_memory = reading,
        .max_memory_explicit = o.open.max_memory,
        .mem_capture = &capture,
        .diag = o.open.ctx.diag,
    };
    const none: local_fs.fd_t = if (@import("builtin").os.tag == .windows) std.Io.File.stdout().handle else 1;
    budget.force(reading);
    const printed = print.runPrintTo(o.open.ctx, args, .parquet, null, none, 0);
    budget.release(reading);
    if (printed) |_| {
        const table = o.store.get(name).?;
        return .{ .input = .{ .mem = table }, .columns = columns, .rows = table.rows };
    } else |err| if (err != error.MemCaptureDeclined and err != error.ExceededMemoryBudget) return err;
    capture.deinit();
    if (args.diag) |d| d.* = .{};
    args.mem_capture = null;
    args.max_memory = budget.available();
    args.output = try o.scratchFile(name);
    _ = try write.runWrite(o.open.ctx, args, args.output.?);
    const file = try o.openFile(try a.dupe([]const u8, &.{args.output.?}));
    return .{ .input = .{ .parquet = file }, .columns = columns, .rows = file.total_rows };
}

/// The largest table probes; the others build, smallest first among those a key joins to what is there.
fn order(a: std.mem.Allocator, plan: *const join_sql.Plan, sides: []const Side) !join_input.Plan {
    const step = try a.alloc(?usize, sides.len);
    @memset(step, null);
    var probe: usize = 0;
    for (sides, 0..) |s, i| if (s.rows > sides[probe].rows) {
        probe = i;
    };
    step[probe] = 0;
    const steps = try a.alloc(join_input.StepSpec, sides.len - 1);
    for (steps, 1..) |*spec, at| {
        var next: ?usize = null;
        for (plan.edges) |e| for ([_]usize{ e.left.table, e.right.table }, [_]usize{ e.right.table, e.left.table }) |there, new| {
            if (step[there] == null or step[new] != null) continue;
            if (next == null or sides[new].rows < sides[next.?].rows) next = new;
        };
        const build = next.?;
        var keys: std.ArrayList(join_input.KeyPair) = .empty;
        for (plan.edges) |e| {
            const left, const right = if (e.right.table == build) .{ e.left, e.right } else if (e.left.table == build) .{ e.right, e.left } else continue;
            const left_step = step[left.table] orelse continue;
            try keys.append(a, .{ .left_step = left_step, .left_col = sides[left.table].columns[left.at], .right_col = sides[build].columns[right.at] });
        }
        step[build] = at;
        spec.* = .{ .build = sides[build].input, .keys = keys.items };
    }
    const outputs = try a.alloc(join_input.OutCol, plan.outputs.len);
    for (plan.outputs, outputs) |out, *col| col.* = .{ .side = step[out.ref.table].?, .col = sides[out.ref.table].columns[out.ref.at], .name = out.name };
    return .{ .probe = sides[probe].input, .steps = steps, .outputs = outputs };
}

/// Whether the reader's GROUP BY folds the rows as they come. A query that doesn't bind fails here, before the join.
fn takes(a: std.mem.Allocator, pq: sql_parser.ParsedQuery, source: bound_plan.Source, meta: *const schema.FileMetaData, diag: ?*zpq.core.diag.Diag) !bool {
    const query = try source.bind_fn(source.context, a, meta, diag, .{ .trust_stats = false, .nested_output = false });
    if (source.kind != .grouped) return false;
    const q = try execute.bindAggregateQuery(a, .{
        .inputs = &.{},
        .aggregate = "",
        .select_cols = pq.select_cols,
        .result_order = pq.result_order,
        .bound_aggregate = &query.aggregate,
        .dependent_keys = false,
        .diag = diag,
    }, meta);
    return join_fold.takes(&q);
}

/// Runs the join into a scratch file, which the reader then opens as any other.
fn storeRows(o: *Opened, plan: join_input.Plan) ![]const u8 {
    const ctx = o.open.ctx;
    const path = try o.scratchFile("joined");
    var spilling = plan;
    spilling.spill_path = path;
    ctx.gpa.free((try join_stage.run(ctx.gpa, ctx.io, &o.store.budget, spilling)).spilled);
    for (o.names) |name| o.store.remove(name);
    return path;
}

const testing = std.testing;

/// Runs a join for a number its answer alone gives, after `change`, if any, is written over as the hash join
/// starts.
const TestRun = struct {
    max_memory: usize,
    threads: usize,
    change: ?[]const u8 = null,
    /// Where the join kept rows, when it did.
    scratch: ?[]const u8 = null,

    fn exec(t: *TestRun, b: sql_open.Bound) anyerror!i128 {
        if (b.scratch) |dir| t.scratch = try testing.allocator.dupe(u8, dir);
        if (t.change) |path| if (b.plan_source.hash_join != null) {
            const fd = try local_fs.createFile(path);
            defer local_fs.close(fd);
            try local_fs.writeAll(fd, "PAR1 another file PAR1");
        };
        var res = try @import("aggregate.zig").runQuery(.{ .gpa = testing.allocator, .io = testing.io, .env = .empty }, .{
            .inputs = b.inputs,
            .plan_source = b.plan_source,
            .aggregate = b.pq.aggregate_str,
            .group_by = b.pq.group_by_str,
            .select_cols = b.pq.select_cols,
            .result_order = b.pq.result_order,
            .parallelism = t.threads,
            .max_memory = t.max_memory,
        });
        defer res.deinit(testing.allocator);
        const out = res.aggregate.output;
        const rows = out.group_rows orelse return out.aggs[0].value.i;
        var sum: i128 = 0;
        for (rows) |row| sum += (row[0].i + 1) * (row[1].i * 1000 + row[2].i);
        return sum;
    }

    fn run(t: *TestRun, sql: []const u8) !i128 {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var diag: zpq.core.diag.Diag = .{};
        defer if (t.scratch) |dir| {
            testing.allocator.free(dir);
            t.scratch = null;
        };
        const got = sql_open.run(i128, .{
            .ctx = .{ .gpa = testing.allocator, .io = testing.io, .env = .empty, .diag = &diag },
            .arena = arena.allocator(),
            .sql = sql,
            .admit = .{},
            .max_memory = t.max_memory,
            .output = .shared,
            .threads = t.threads,
        }, t, exec);
        if (t.scratch) |dir| try testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(testing.io, dir, .{}));
        return got;
    }
};

test "a join of repeated keys answers the same at every thread count and budget, or refuses, and leaves no file" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const n = 60_000;
    const k = try a.alloc(i64, n);
    const g = try a.alloc(i64, n);
    for (k, g, 0..) |*kv, *gv, i| {
        kv.* = @intCast(i % 500);
        gv.* = @intCast(i);
    }
    const many = try std.fmt.allocPrint(a, "{s}/many.parquet", .{tmp.path});
    const few = try std.fmt.allocPrint(a, "{s}/few.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, many, .{ k, g });
    for (g[0..1000], 0..) |*gv, i| gv.* = @intCast(i % 3);
    try join_fold.writeTestFile(a, few, .{ k[0..1000], g[0..1000] });

    const from = try std.fmt.allocPrint(a, "FROM '{s}' m JOIN '{s}' f ON m.k = f.k WHERE m.g >= 5000", .{ many, few });
    const grouped = try std.fmt.allocPrint(a, "SELECT f.g AS g, count(*) AS n, sum(m.g) AS s {s} GROUP BY f.g", .{from});
    const counted = try std.fmt.allocPrint(a, "SELECT count(*) AS n {s}", .{from});
    var want: i128 = 0;
    for (0..1000) |i| for (0..n / 500) |j| {
        const v = i % 500 + 500 * j;
        if (v >= 5000) want += @intCast((i % 3 + 1) * (1000 + v));
    };
    var budget: usize = 64 << 20;
    while (budget > 64 << 10) : (budget -= budget / 6) {
        for ([_][]const u8{ grouped, counted }, [_]i128{ want, 110_000 }) |sql, answer| {
            var serial: TestRun = .{ .max_memory = budget, .threads = 1 };
            const alone = serial.run(sql);
            if (alone) |got| {
                try testing.expectEqual(answer, got);
            } else |err| try testing.expect(budget < 2 << 20 and err == error.ExceededMemoryBudget);
            for ([_]usize{ 2, 16 }) |threads| {
                var t: TestRun = .{ .max_memory = budget, .threads = threads };
                try testing.expectEqual(alone, t.run(sql));
            }
        }
    }
    // A table rewritten once the join holds it.
    if (comptime @import("../test_skip.zig").lacks(.posix)) return;
    var t: TestRun = .{ .max_memory = 64 << 20, .threads = 2, .change = few };
    try testing.expectError(error.InputChanged, t.run(grouped));
}
