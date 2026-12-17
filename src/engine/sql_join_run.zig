//! A join the lookup refuses, run on the hash join: each table's own query into memory, then either the aggregates folded
//! over the joined rows as they come (`join_fold.zig`) or the rows stored and read as any file.

const std = @import("std");
const zpq = @import("../zpq.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const core_memory = @import("../core/memory.zig");
const monoNs = @import("../clock.zig").monoNs;
const local_fs = @import("../local_fs.zig");
const sql_open = @import("sql_open.zig");
const bound_plan = @import("bound_plan.zig");
const syntax_plan = @import("syntax_plan.zig");
const types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const setops = @import("setops.zig");
const print = @import("print.zig");
const write = @import("write.zig");
const env_mod = @import("env.zig");
const join_input = @import("join_input.zig");
const join_stage = @import("join_stage.zig");
const join_fold = @import("join_fold.zig");
const join_keys = @import("join_keys.zig");
const hash_join = zpq.core.hash_join;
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
        error.OutOfMemory, error.ExceededMemoryBudget, error.JoinIntervalUse, error.JoinBytesUse => return err,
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
    const first = try a.alloc(usize, plan.inputs.len);
    const names = try a.alloc([]const u8, plan.inputs.len);
    for (names, 0..) |*name, i| name.* = try std.fmt.allocPrint(a, "join input {d}", .{i});
    o.names = names;
    var paths: std.ArrayList([]const u8) = .empty;
    for (sides, plan.inputs, names, first, 0..) |*side, in, name, *at, i| {
        const listed = try schemas.listing(in.path);
        try paths.appendSlice(a, listed);
        const metas = try a.alloc(*const schema.FileMetaData, listed.len);
        var rows: usize = 0;
        for (listed, metas) |path, *meta| {
            meta.* = try @import("join.zig").LocalSchemas.footer(&schemas.local, path);
            rows += @intCast(@max(0, meta.*.num_rows));
        }
        side.* = .{ .name = name, .paths = listed, .table = .{ .rows = rows, .files = metas } };
        at.* = i;
        // The plan read the first file's footer.
        for (in.columns) |col| {
            const kind = carried(metas[0], col) orelse continue;
            for (metas[1..]) |meta| if (@backingInt(carried(meta, col) orelse continue) > @backingInt(kind)) {
                o.deinit();
                return null;
            };
        }
    }
    // Empty sides first, then plain inputs before computed expression keys, then smallest first so
    // an empty filtered side avoids evaluating fallible expression keys (like CAST) on non-matching inputs.
    const OrderCtx = struct { plan: *const join_sql.Plan, sides: []const Side };
    std.mem.sort(usize, first, OrderCtx{ .plan = &plan, .sides = sides }, struct {
        fn less(ctx: OrderCtx, x: usize, y: usize) bool {
            const x_empty = ctx.sides[x].table.rows == 0;
            const y_empty = ctx.sides[y].table.rows == 0;
            if (x_empty != y_empty) return x_empty;
            const x_extra = ctx.plan.inputs[x].extra.len != 0;
            const y_extra = ctx.plan.inputs[y].extra.len != 0;
            if (x_extra != y_extra) return !x_extra;
            return ctx.sides[x].table.rows < ctx.sides[y].table.rows or
                (ctx.sides[x].table.rows == ctx.sides[y].table.rows and x < y);
        }
    }.less);
    const trace = env_mod.tuningFromEnv(q.ctx.env).join_trace;
    var any_empty = false;
    for (first, 0..) |i, loaded| {
        const start = if (trace) monoNs() else 0;
        if (any_empty and plan.inputs[i].extra.len != 0) {
            try loadRows(o, &plan, &sides[i], i, null, true, threads, true);
        } else {
            try load(o, &plan, sides, first[0..loaded], i, threads);
        }
        if (sides[i].rows == 0) any_empty = true;
        if (trace) std.debug.print("join load: {s}, {d} of {d} rows, {d:.1} ms\n", .{
            std.fs.path.basename(sides[i].paths[0]),
            sides[i].rows,
            sides[i].table.rows,
            @as(f64, @floatFromInt(monoNs() - start)) / 1e6,
        });
    }
    for (plan.edges) |e| {
        const l_elem = join_input.SideMeta.of(sides[e.left.table].input).elems[sideCol(sides[e.left.table], e.left)];
        const r_elem = join_input.SideMeta.of(sides[e.right.table].input).elems[sideCol(sides[e.right.table], e.right)];
        _ = hash_join.KeySpec.resolvePair(l_elem, r_elem) catch {
            if (!hash_join.KeySpec.isKeyable(l_elem)) {
                zpq.core.diag.Diag.setColumn(q.ctx.diag, refDisplayName(&plan, e.left));
                return error.JoinKeyType;
            }
            if (!hash_join.KeySpec.isKeyable(r_elem)) {
                zpq.core.diag.Diag.setColumn(q.ctx.diag, refDisplayName(&plan, e.right));
                return error.JoinKeyType;
            }
            zpq.core.diag.Diag.setColumn(q.ctx.diag, refDisplayName(&plan, e.left));
            return error.JoinKeyTypeMismatch;
        };
    }

    const joined = try a.create(HashJoin);
    joined.* = .{ .budget = &o.store.budget, .plan = try order(a, &plan, sides), .meta = undefined, .files = o.files.items };
    joined.plan.threads = threads;
    joined.plan.diag = q.ctx.diag;
    joined.meta = try join_input.joinedSchema(q.ctx.gpa, a, joined.plan);
    const pq = plan.reader;
    var source = syntax_plan.source(pq.syntax.?);
    const fold_mode = try foldMode(a, source, &joined.meta, q.ctx.diag);
    const folds = fold_mode != .none;
    if (crossBudgetLimit(joined.plan, fold_mode == .count_only)) joined.plan.max_output_bytes = o.store.budget.limit;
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
    var misused: []const u8 = "";
    const tables: zpq.core.expr.sql_join.Tables = .{ .paths = paths, .has = sql_parser.Owners.has, .same_key = join_sql.sameKey, .columns = join_sql.columnsOf, .carried = join_sql.carriedOf, .misused = &misused, .stage = q.stage, .rows = &.{}, .ctx = &owners };
    return join_sql.plan(a, folded, report.markers, tables, "joined rows") catch |err| {
        if (err == error.JoinIntervalUse or err == error.JoinBytesUse) zpq.core.diag.Diag.setColumn(q.ctx.diag, misused);
        return err;
    };
}

/// One table as the join reads it.
const Side = struct {
    name: []const u8,
    paths: []const []const u8,
    table: join_keys.Table,
    input: join_input.Input = undefined,
    /// By place in `Input.columns`: the column's place in `input`.
    columns: []const usize = undefined,
    /// By place in `Input.extra`: the computed key column's place in `input`.
    extra_cols: []const usize = &.{},
    rows: usize = undefined,
    /// Whether `input` is the table's own query's rows, not the table.
    cut: bool = false,
};

fn sideCol(side: Side, ref: join_sql.Ref) usize {
    return if (ref.extra) side.extra_cols[ref.at] else side.columns[ref.at];
}

fn refDisplayName(plan: *const join_sql.Plan, ref: join_sql.Ref) []const u8 {
    const in = plan.inputs[ref.table];
    return if (ref.extra) in.extra[ref.at].display else in.columns[ref.at];
}

/// A table without conditions or computed keys is the join's to read, unless the keys of those `loaded` leave little of it. Any other
/// goes through its own query.
fn load(o: *Opened, plan: *const join_sql.Plan, sides: []Side, loaded: []const usize, t: usize, threads: usize) !void {
    const a = o.open.arena;
    const in = plan.inputs[t];
    const side = &sides[t];
    var keys: join_keys.Keys = .{ .charged = .{ .child = o.open.ctx.gpa, .budget = &o.store.budget }, .use = .fromEnv(o.open.ctx.env) };
    defer keys.deinit();
    // A file with a nested column, read or not, is none the join opens.
    const file = if (in.where != null or in.extra.len != 0 or try converts(side.table.files, in.columns)) null else o.openFile(side.paths) catch |err| if (err == error.BadColumn) null else return err;
    const keyed = try keys.choose(a, side.table, file, try keySources(a, plan, sides, loaded, t), threads);
    const direct = file orelse return loadRows(o, plan, side, t, if (keyed) &keys else null, true, threads, false);
    if (keyed) if (loadRows(o, plan, side, t, &keys, false, threads, false)) return else |err| {
        // The join reads the table itself where its own query can't give the rows, so nothing is refused for the keys.
        if (err == error.OutOfMemory) return err;
        keys.deinit();
        if (o.open.ctx.diag) |d| d.* = .{};
    };
    const columns = try a.alloc(usize, in.columns.len);
    for (in.columns, columns) |col, *at| at.* = try metadata.resolveColumn(&direct.metas[0], col);
    side.input = .{ .parquet = direct };
    side.columns = columns;
    side.extra_cols = &.{};
    side.rows = direct.total_rows;
}

fn carried(file: *const schema.FileMetaData, name: []const u8) ?zpq.core.expr.sql_join.Carried {
    const leaf = metadata.resolveColumn(file, name) catch return null;
    return join_sql.carriedAs(metadata.leafSchemaElement(file, leaf) orelse return null);
}

/// Whether a file stores one of `columns` as a type that zpq reads as another: the table's own query converts it.
fn converts(files: []const *const schema.FileMetaData, columns: []const []const u8) !bool {
    for (files) |f| for (columns) |name| {
        const elem = metadata.leafSchemaElement(f, try metadata.resolveColumn(f, name)) orelse continue;
        if (elem.type == .INT96 or schema.isFloat16(elem)) return true;
    };
    return false;
}

/// The tables among `loaded` whose keys may cut `t` down: those joined to it that were cut down themselves.
fn keySources(a: std.mem.Allocator, plan: *const join_sql.Plan, sides: []const Side, loaded: []const usize, t: usize) ![]const join_keys.Source {
    var out: std.ArrayList(join_keys.Source) = .empty;
    for (loaded) |u| if (sides[u].cut) {
        var columns: std.ArrayList(usize) = .empty;
        var names: std.ArrayList([]const u8) = .empty;
        var fks: std.ArrayList([]const u8) = .empty;
        for (plan.edges) |e| {
            const own, const other = if (e.left.table == t) .{ e.left, e.right } else .{ e.right, e.left };
            if (own.table != t or other.table != u) continue;
            if (own.extra or other.extra) continue;
            try columns.append(a, sides[u].columns[other.at]);
            try names.append(a, plan.inputs[u].columns[other.at]);
            try fks.append(a, plan.inputs[t].columns[own.at]);
        }
        if (fks.items.len != 0) try out.append(a, .{
            .table = sides[u].table,
            .input = sides[u].input,
            .rows = sides[u].rows,
            .columns = columns.items,
            .names = names.items,
            .fks = fks.items,
        });
    };
    return out.items;
}

/// A table's own query, with `keys` for further conditions: into memory, or, with `spills`, to a scratch file when its
/// rows don't fit there, which the join reads as it needs.
fn loadRows(o: *Opened, plan: *const join_sql.Plan, side: *Side, t: usize, keys: ?*join_keys.Keys, spills: bool, threads: usize, empty_only: bool) !void {
    const a = o.open.arena;
    const in = plan.inputs[t];
    const columns = try a.alloc(usize, in.columns.len);
    for (columns, 0..) |*at, i| at.* = i;
    const extra_cols = try a.alloc(usize, in.extra.len);
    for (extra_cols, 0..) |*at, i| at.* = in.columns.len + i;
    const pq = if (empty_only) try plan.queryEmpty(a, t) else try plan.query(a, t);
    const own = syntax_plan.source(pq.syntax.?);
    const budget = &o.store.budget;
    const reading = budget.available() / 4;
    var capture: mem_stage.Capture = .{ .store = o.store, .key = side.name };
    defer capture.deinit();
    var args: types.QueryArgs = .{
        .inputs = side.paths,
        .plan_source = if (keys) |k| k.source(own) else own,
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
    side.columns = columns;
    side.extra_cols = extra_cols;
    side.cut = true;
    if (printed) |_| {
        const table = o.store.get(side.name).?;
        side.input = .{ .mem = table };
        side.rows = table.rows;
        return;
    } else |err| if (!spills or (err != error.MemCaptureDeclined and err != error.ExceededMemoryBudget)) {
        side.cut = false;
        return err;
    }
    capture.deinit();
    if (args.diag) |d| d.* = .{};
    args.mem_capture = null;
    args.max_memory = budget.available();
    args.output = try o.scratchFile(side.name);
    _ = try write.runWrite(o.open.ctx, args, args.output.?);
    const file = try o.openFile(try a.dupe([]const u8, &.{args.output.?}));
    side.input = .{ .parquet = file };
    side.rows = file.total_rows;
}

/// The largest table probes; the others build, smallest first among those a key joins to what is there, then any
/// disconnected table (keyless CROSS JOIN) smallest first.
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
        if (next == null) {
            for (sides, 0..) |s, i| {
                if (step[i] != null) continue;
                if (next == null or s.rows < sides[next.?].rows) next = i;
            }
        }
        const build = next.?;
        var keys: std.ArrayList(join_input.KeyPair) = .empty;
        for (plan.edges) |e| {
            const left, const right = if (e.right.table == build) .{ e.left, e.right } else if (e.left.table == build) .{ e.right, e.left } else continue;
            const left_step = step[left.table] orelse continue;
            try keys.append(a, .{
                .left_step = left_step,
                .left_col = sideCol(sides[left.table], left),
                .right_col = sideCol(sides[build], right),
            });
        }
        step[build] = at;
        spec.* = .{ .build = sides[build].input, .keys = keys.items };
    }
    const outputs = try a.alloc(join_input.OutCol, plan.outputs.len);
    for (plan.outputs, outputs) |out, *col| col.* = .{ .side = step[out.ref.table].?, .col = sideCol(sides[out.ref.table], out.ref), .name = out.name };
    return .{ .probe = sides[probe].input, .steps = steps, .outputs = outputs };
}

const FoldMode = enum { none, fold, count_only };

/// Whether the reader's aggregates fold the rows as they come. A query that doesn't bind fails here, before the join.
fn foldMode(a: std.mem.Allocator, source: bound_plan.Source, meta: *const schema.FileMetaData, diag: ?*zpq.core.diag.Diag) !FoldMode {
    const query = try source.bind_fn(source.context, a, meta, diag, .{ .trust_stats = false, .nested_output = false });
    if (query != .aggregate or !join_fold.takes(&query.aggregate)) return .none;
    if (query.aggregate.keys == null) {
        for (query.aggregate.calls) |call| if (call.func != .count or call.arg != null or call.where != null) return .fold;
        return .count_only;
    }
    return .fold;
}

/// Whether a keyless cross step can multiply rows and needs a running emitted-byte bound (excluding O(1) `COUNT(*)`).
fn crossBudgetLimit(plan: join_input.Plan, count_only: bool) bool {
    if (count_only and plan.steps.len == 1 and plan.steps[0].keys.len == 0) return false;
    var has_cross = false;
    for (plan.steps) |st| {
        const b_rows = join_input.SideMeta.of(st.build).rows;
        if (b_rows == 0) return false;
        if (st.keys.len == 0 and b_rows > 1) has_cross = true;
    }
    return has_cross;
}

/// Runs the join into a scratch file, which the reader then opens as any other. Beside tables that nearly fill the
/// memory, every worker's batches may not fit; nobody has read the file yet, so fewer workers then write it again.
fn storeRows(o: *Opened, plan: join_input.Plan) ![]const u8 {
    const ctx = o.open.ctx;
    const path = try o.scratchFile("joined");
    var spilling = plan;
    spilling.spill_path = path;
    const stored = while (true) : (spilling.threads = @max(1, spilling.threads / 4)) {
        break join_stage.run(ctx.gpa, ctx.io, &o.store.budget, spilling) catch |err| switch (err) {
            error.ExceededMemoryBudget, error.OutOfMemory => if (spilling.threads > 1) continue else return err,
            else => return err,
        };
    };
    ctx.gpa.free(stored.spilled);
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
    /// A setting of the environment.
    setting: ?[*:0]const u8 = null,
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
        const lines = [_:null]?[*:0]const u8{t.setting};
        const got = sql_open.run(i128, .{
            .ctx = .{ .gpa = testing.allocator, .io = testing.io, .env = if (t.setting == null) .empty else .{ .block = .{ .slice = &lines } }, .diag = &diag },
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
    const summed = try std.fmt.allocPrint(a, "SELECT sum(m.g) AS s {s}", .{from});
    // Reads stored rows.
    const distinct = try std.fmt.allocPrint(a, "SELECT count(DISTINCT m.g) AS n {s}", .{from});
    var want: i128 = 0;
    var sum: i128 = 0;
    for (0..1000) |i| for (0..n / 500) |j| {
        const v = i % 500 + 500 * j;
        if (v >= 5000) want += @intCast((i % 3 + 1) * (1000 + v));
        if (v >= 5000) sum += @intCast(v);
    };
    var budget: usize = 64 << 20;
    while (budget > 64 << 10) : (budget -= budget / 6) {
        for ([_][]const u8{ grouped, counted, summed, distinct }, [_]i128{ want, 110_000, sum, 55_000 }) |sql, answer| {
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

test "keys of one table on the scan of the next change no answer" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    if (comptime @import("../test_skip.zig").lacks(.posix)) return;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // `large` holds the keys of 0 to 999 and as INT32, `small` of 900 to 1899, each key twice and a third of them in group 1.
    const n = 200_000;
    const k32 = try a.alloc(i32, n);
    const k64 = try a.alloc(i64, 2000);
    const g = try a.alloc(i64, n);
    for (k32, g, 0..) |*kv, *gv, i| {
        kv.* = @intCast(i % 1000);
        gv.* = @intCast(i / 1000);
    }
    const large = try std.fmt.allocPrint(a, "{s}/large.parquet", .{tmp.path});
    const small = try std.fmt.allocPrint(a, "{s}/small.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, large, .{ k32, g });
    for (k64, g[0..2000], 0..) |*kv, *gv, i| {
        kv.* = @intCast(900 + i % 1000);
        gv.* = @intCast(i % 1000 % 3);
    }
    try join_fold.writeTestFile(a, small, .{ k64, g[0..2000] });
    const from = try std.fmt.allocPrint(a, "FROM '{s}' l JOIN '{s}' s ON l.k = s.k WHERE s.g", .{ large, small });
    // 33 of the 100 shared keys are in group 1, each in 200 rows on one side and 2 on the other.
    const cases = [_]struct { []const u8, i128 }{
        .{ try std.fmt.allocPrint(a, "SELECT count(*) AS n {s} = 1", .{from}), 33 * 400 },
        .{ try std.fmt.allocPrint(a, "SELECT count(*) AS n {s} = 1 AND l.g < 50", .{from}), 33 * 100 },
        .{ try std.fmt.allocPrint(a, "SELECT count(DISTINCT l.g) AS n {s} = 1", .{from}), 200 },
        .{ try std.fmt.allocPrint(a, "SELECT count(*) AS n {s} = 7", .{from}), 0 },
    };
    for ([_]?[*:0]const u8{ null, "ZPQ_JOIN_KEYS=0", "ZPQ_JOIN_KEYS=1" }) |setting| for (cases) |case| {
        var budget: usize = 64 << 20;
        while (budget > 256 << 10) : (budget /= 2) {
            var serial: TestRun = .{ .max_memory = budget, .threads = 1, .setting = setting };
            const alone = serial.run(case[0]);
            if (alone) |got| {
                try testing.expectEqual(case[1], got);
            } else |err| try testing.expect(budget < 8 << 20 and err == error.ExceededMemoryBudget);
            for ([_]usize{ 2, 16 }) |threads| {
                var t: TestRun = .{ .max_memory = budget, .threads = threads, .setting = setting };
                try testing.expectEqual(alone, t.run(case[0]));
            }
        }
    };
}

test "expression join keys and keyless cross join guard" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const n = 5_000;
    const k32 = try a.alloc(i32, n);
    const v64 = try a.alloc(i64, n);
    for (k32, v64, 0..) |*kv, *vv, i| {
        kv.* = @intCast(i % 200);
        vv.* = @intCast(i);
    }
    const f1 = try std.fmt.allocPrint(a, "{s}/f1.parquet", .{tmp.path});
    const f2 = try std.fmt.allocPrint(a, "{s}/f2.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, f1, .{ k32, v64 });
    try join_fold.writeTestFile(a, f2, .{ k32, v64 });

    // Expression join key: f1.k = f2.k + 1 (INT32 against INT64 expression)
    const expr_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' a JOIN '{s}' b ON a.k = b.k + 1", .{ f1, f2 });
    // b.k in 0..199 => b.k+1 in 1..200; overlaps 1..199 (199 keys), each with 25 rows on each side = 199 * 625 = 124,375
    for ([_]usize{ 1, 8 }) |threads| {
        var r: TestRun = .{ .max_memory = 32 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 124_375), try r.run(expr_sql));
    }

    // Keyless CROSS JOIN: COUNT(*) answers on 5000 x 5000 = 25,000,000 even at 16 MiB, while sum(a.g) stops at ExceededMemoryBudget
    const cross_cnt = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' a CROSS JOIN '{s}' b", .{ f1, f2 });
    const cross_sum = try std.fmt.allocPrint(a, "SELECT sum(a.g) AS s FROM '{s}' a CROSS JOIN '{s}' b", .{ f1, f2 });
    for ([_]usize{ 1, 8 }) |threads| {
        var rc: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 25_000_000), try rc.run(cross_cnt));
        var rs: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectError(error.ExceededMemoryBudget, rs.run(cross_sum));
    }
}

test "folded join with derived HAVING (ds23 part2_cross shape)" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fa = try std.fmt.allocPrint(a, "{s}/a.parquet", .{tmp.path});
    const fb = try std.fmt.allocPrint(a, "{s}/b.parquet", .{tmp.path});
    const fc = try std.fmt.allocPrint(a, "{s}/c.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, fa, .{
        @as([]const i32, &.{ 0, 0, 1, 1, 2, 2 }),
        @as([]const i64, &.{ 10, 10, 30, 30, 50, 50 }),
    });
    try join_fold.writeTestFile(a, fb, .{
        @as([]const i32, &.{ 0, 0, 1, 2 }),
        @as([]const i64, &.{ 0, 0, 0, 0 }),
    });
    try join_fold.writeTestFile(a, fc, .{
        @as([]const i32, &.{0}),
        @as([]const i64, &.{100}),
    });
    const sql = try std.fmt.allocPrint(
        a,
        "SELECT b.k, sum(a.g) s, count(*) c FROM '{s}' a, '{s}' b, '{s}' c WHERE a.k = b.k GROUP BY b.k HAVING sum(a.g) > (50/100.0) * max(c.g)",
        .{ fa, fb, fc },
    );
    for ([_]usize{ 1, 8 }) |threads| {
        var r: TestRun = .{ .max_memory = 32 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 420_010), try r.run(sql));
    }
}

test "HB0 review regressions: residual equality kept, empty-side bad cast skipped, float key named, fanout cross guarded" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    // 1. Plain key connects first: DOUBLE residual (a.k/2 = b.k/2) alongside plain key runs as residual, not JoinKeyType.
    const fk1 = try std.fmt.allocPrint(a, "{s}/k1.parquet", .{tmp.path});
    const fk2 = try std.fmt.allocPrint(a, "{s}/k2.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, fk1, .{
        @as([]const i32, &.{ 0, 1, 2, 0, 2 }),
        @as([]const i64, &.{ 1, 1, 1, 1, 1 }),
    });
    try join_fold.writeTestFile(a, fk2, .{
        @as([]const i32, &.{ 0, 1, 2, 0 }),
        @as([]const i64, &.{ 1, 1, 1, 1 }),
    });
    const dbl_res = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON a.k = b.k AND a.k / 2 = b.k / 2", .{ fk1, fk2 });
    var r_dbl: TestRun = .{ .max_memory = 16 << 20, .threads = 4 };
    try testing.expectEqual(@as(i128, 7), try r_dbl.run(dbl_res));

    // 2. Needed unkeyable float expression key refuses with JoinKeyType and non-empty expression name (never silent cross).
    const need_dbl = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON a.k / 2 = b.k / 2", .{ fk1, fk2 });
    var diag_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer diag_arena.deinit();
    var diag: zpq.core.diag.Diag = .{};
    var r_need: TestRun = .{ .max_memory = 16 << 20, .threads = 2 };
    const err_res = sql_open.run(i128, .{
        .ctx = .{ .gpa = testing.allocator, .io = testing.io, .env = .empty, .diag = &diag },
        .arena = diag_arena.allocator(),
        .sql = need_dbl,
        .admit = .{},
        .max_memory = 16 << 20,
        .output = .shared,
        .threads = 2,
    }, &r_need, TestRun.exec);
    try testing.expectError(error.JoinKeyType, err_res);
    try testing.expect(diag.column.get().len > 0);

    // 3. Unmatched bad string row does not trigger CAST error when plain key connects first; cast alone vs empty side gives 0 rows.
    const fcast = try std.fmt.allocPrint(a, "{s}/cast.parquet", .{tmp.path});
    const fok = try std.fmt.allocPrint(a, "{s}/ok.parquet", .{tmp.path});
    const fempty = try std.fmt.allocPrint(a, "{s}/empty.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, fcast, .{
        @as([]const i32, &.{ 1, 1, 2 }),
        @as([]const i64, &.{ 1, 1, 2 }),
        @as([]const []const u8, &.{ "1", "1", "bad" }),
    });
    try join_fold.writeTestFile(a, fok, .{
        @as([]const i32, &.{ 1, 1 }),
        @as([]const i64, &.{ 1, 1 }),
    });
    try join_fold.writeTestFile(a, fempty, .{
        @as([]const i32, &.{}),
        @as([]const i64, &.{}),
    });
    const sql_cast_joined_ab = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON a.k = b.k AND CAST(a.f AS INT) = b.k", .{ fcast, fok });
    const sql_cast_joined_ba = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' b JOIN '{s}' a ON a.k = b.k AND CAST(a.f AS INT) = b.k", .{ fok, fcast });
    const sql_cast_empty_ab = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON CAST(a.f AS INT) = b.k", .{ fcast, fempty });
    const sql_cast_empty_ba = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' b JOIN '{s}' a ON CAST(a.f AS INT) = b.k", .{ fempty, fcast });
    const sql_cast_where_empty = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON CAST(a.f AS INT) = b.k WHERE b.k > 999", .{ fcast, fok });
    var rc1: TestRun = .{ .max_memory = 16 << 20, .threads = 2 };
    try testing.expectEqual(@as(i128, 4), try rc1.run(sql_cast_joined_ab));
    try testing.expectEqual(@as(i128, 4), try rc1.run(sql_cast_joined_ba));
    try testing.expectEqual(@as(i128, 0), try rc1.run(sql_cast_empty_ab));
    try testing.expectEqual(@as(i128, 0), try rc1.run(sql_cast_empty_ba));
    try testing.expectEqual(@as(i128, 0), try rc1.run(sql_cast_where_empty));

    // 4. Fan-out from duplicate key before keyless CROSS JOIN stops cleanly at ExceededMemoryBudget on tight budget.
    const fp = try std.fmt.allocPrint(a, "{s}/p.parquet", .{tmp.path});
    const fq = try std.fmt.allocPrint(a, "{s}/q.parquet", .{tmp.path});
    const ft = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    const p_k = try a.alloc(i32, 2000);
    const p_v = try a.alloc(i64, 2000);
    for (p_k, p_v, 0..) |*k, *v, i| {
        k.* = @intCast(i % 2);
        v.* = @intCast(i);
    }
    try join_fold.writeTestFile(a, fp, .{ p_k, p_v });
    try join_fold.writeTestFile(a, fq, .{ p_k[0..1024], p_v[0..1024] });
    try join_fold.writeTestFile(a, ft, .{
        @as([]const i32, &.{ 0, 1, 2, 3 }),
        @as([]const i64, &.{ 0, 1, 2, 3 }),
    });
    // 2000 * 512 * 4 = 4,096,000 rows * 8 bytes = ~32.8 MB > 12 MB
    const sql_fanout = try std.fmt.allocPrint(a, "SELECT sum(a.g) AS s FROM '{s}' a JOIN '{s}' b ON a.k = b.k CROSS JOIN '{s}' t", .{ fp, fq, ft });
    var r_tight: TestRun = .{ .max_memory = 12 << 20, .threads = 4 };
    try testing.expectError(error.ExceededMemoryBudget, r_tight.run(sql_fanout));
    var r_wide: TestRun = .{ .max_memory = 64 << 20, .threads = 4 };
    try testing.expectEqual(@as(i128, 4_093_952_000), try r_wide.run(sql_fanout));
}
