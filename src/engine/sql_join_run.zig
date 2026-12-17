//! A join the lookup refuses, run on the hash join: each table's own query into memory, then either the aggregates folded
//! over the joined rows as they come (`join_fold.zig`) or the rows stored and read as any file.

const std = @import("std");
const zpq = @import("../zpq.zig");
const schema = @import("../core/schema.zig");
const column_types = @import("../core/parquet/column_types.zig");
const metadata = @import("../core/parquet/metadata.zig");
const core_memory = @import("../core/memory.zig");
const monoNs = @import("../clock.zig").monoNs;
const local_fs = @import("../local_fs.zig");
const sql_open = @import("sql_open.zig");
const bound_plan = @import("bound_plan.zig");
const syntax_plan = @import("syntax_plan.zig");
const types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const join = @import("join.zig");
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
    stage_results: std.ArrayList(join_stage.Result) = .empty,
    scratch: ?[]const u8 = null,
    bound: sql_open.Bound = undefined,

    pub fn deinit(o: *Opened) void {
        for (o.stage_results.items) |r| r.deinit(o.open.ctx.gpa);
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
        if (!plan.inputs[i].null_supplied and sides[i].rows == 0) any_empty = true;
        if (trace) std.debug.print("join load: {s}, {d} of {d} rows, {d:.1} ms\n", .{
            std.fs.path.basename(sides[i].paths[0]),
            sides[i].rows,
            sides[i].table.rows,
            @as(f64, @floatFromInt(monoNs() - start)) / 1e6,
        });
    }
    const stage_inputs = try a.alloc(join_input.Input, plan.stages.len);
    for (0..plan.stages.len - 1) |si| {
        const st = &plan.stages[si];
        const views = try buildViews(a, &plan, sides, stage_inputs, st);
        try validateEdges(q.ctx.diag, &plan, st, views);
        const out_names = try a.alloc([]const u8, st.outputs.len);
        for (out_names, 0..) |*nm, ci| nm.* = try std.fmt.allocPrint(a, "c{d}", .{ci});
        var child_plan = try orderStage(a, &plan, st, views, st.outputs, out_names);
        child_plan.diag = q.ctx.diag;
        child_plan.spill_path = try o.scratchFile(try std.fmt.allocPrint(a, "stage_{d}", .{si}));
        if (crossBudgetLimit(child_plan)) child_plan.max_output_bytes = o.store.budget.limit;

        try o.stage_results.ensureUnusedCapacity(a, 1);
        var stage_threads = threads;
        const res = while (true) : (stage_threads = @max(1, stage_threads / 4)) {
            child_plan.threads = stage_threads;
            break join_stage.run(q.ctx.gpa, q.ctx.io, &o.store.budget, child_plan) catch |err| switch (err) {
                error.ExceededMemoryBudget, error.OutOfMemory => if (stage_threads > 1) continue else {
                    for (o.files.items) |file| file.intact() catch return error.InputChanged;
                    return if (err == error.JoinBuildExceedsBudget) error.ExceededMemoryBudget else err;
                },
                else => {
                    for (o.files.items) |file| file.intact() catch return error.InputChanged;
                    return err;
                },
            };
        };
        o.stage_results.appendAssumeCapacity(res);
        stage_inputs[si] = switch (res) {
            .mem => |mt| .{ .mem = mt },
            .spilled => |spath| blk: {
                const pf = try o.openFile(try a.dupe([]const u8, &.{spath}));
                break :blk .{ .parquet = pf };
            },
        };
        for (st.members) |m| switch (m.kind) {
            .table => |t_idx| o.store.remove(names[t_idx]),
            .stage => {},
        };
    }

    const root_stage = &plan.stages[plan.stages.len - 1];
    const root_views = try buildViews(a, &plan, sides, stage_inputs, root_stage);
    try validateEdges(q.ctx.diag, &plan, root_stage, root_views);

    const out_refs = try a.alloc(join_sql.Ref, plan.outputs.len);
    const out_names = try a.alloc([]const u8, plan.outputs.len);
    for (plan.outputs, out_refs, out_names) |out, *r, *nm| {
        r.* = out.ref;
        nm.* = out.name;
    }

    const joined = try a.create(HashJoin);
    joined.* = .{ .budget = &o.store.budget, .plan = try orderStage(a, &plan, root_stage, root_views, out_refs, out_names), .meta = undefined, .files = o.files.items };
    joined.plan.threads = threads;
    joined.plan.diag = q.ctx.diag;
    joined.meta = try join_input.joinedSchema(q.ctx.gpa, a, joined.plan);
    const pq = plan.reader;
    var source = syntax_plan.source(pq.syntax.?);
    const folds = try foldsInPlace(a, source, &joined.meta, q.ctx.diag);
    if (!folds and crossBudgetLimit(joined.plan)) joined.plan.max_output_bytes = o.store.budget.limit;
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

/// Multi-file globs may widen column types or decimal scales across files; settle them before
/// binding expression keys and their all-NULL fill values so `empty_fill` matches the loaded lane.
fn settledFooter(a: std.mem.Allocator, schemas: *frontend.JoinSchemas, path: []const u8) !*const schema.FileMetaData {
    const first = try frontend.JoinSchemas.footer(schemas, path);
    const files = try schemas.listing(path);
    if (files.len <= 1) return first;
    const raw = try a.alloc(schema.FileMetaData, files.len);
    for (files, raw) |file, *dst| dst.* = (try join.LocalSchemas.footer(&schemas.local, file)).*;
    const settled = try column_types.settle(a, raw);
    const combined = try a.create(schema.FileMetaData);
    combined.* = settled[0];
    combined.num_rows = first.num_rows;
    // `column_types.settleTypes` clones `schema` without rebuilding `leaf_index`.
    if (combined.leaf_index != null) try combined.indexLeaves(a);
    return combined;
}

/// The lookup's refusal stands where this planner refuses too, so nothing here prints.
fn planQuietly(q: sql_open.Open, schemas: *frontend.JoinSchemas) !join_sql.Plan {
    const a = q.arena;
    const said = frontend.diagnostic_fn;
    frontend.diagnostic_fn = sql_parser.muteDiagnostics;
    defer frontend.diagnostic_fn = said;
    var report: zpq.core.expr.sql_literals.Report = .{};
    const folded = try a.dupeSentinel(u8, try sql_parser.fold(a, q.sql, &report), 0);
    const paths = (try join_sql.tablesAdmit(a, folded, q.admit)) orelse return error.UnsupportedJoin;
    const metas = try a.alloc(*const schema.FileMetaData, paths.len);
    for (paths, metas) |path, *meta| {
        if (std.mem.startsWith(u8, path, "s3://")) return error.UnsupportedJoin;
        meta.* = try settledFooter(a, schemas, path);
    }
    const owners: sql_parser.Owners = .{ .metas = metas };
    var misused: []const u8 = "";
    const tables: zpq.core.expr.sql_join.Tables = .{ .paths = paths, .has = sql_parser.Owners.has, .same_key = join_sql.sameKey, .columns = join_sql.columnsOf, .carried = join_sql.carriedOf, .misused = &misused, .stage = q.stage, .rows = &.{}, .ctx = &owners };
    return join_sql.planWithMetas(a, folded, report.markers, tables, metas, "joined rows") catch |err| {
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
    const in_t = plan.inputs[t];
    for (loaded) |u| if (sides[u].cut) {
        if (plan.inputs[u].null_supplied) continue;
        var columns: std.ArrayList(usize) = .empty;
        var names: std.ArrayList([]const u8) = .empty;
        var fks: std.ArrayList([]const u8) = .empty;
        for (plan.stages) |stage| for (stage.edges) |e| {
            const lm = stage.members[e.left_member];
            const rm = stage.members[e.right_member];
            if (lm.kind != .table or rm.kind != .table) continue;
            const left_is_t = e.left.table == t and e.right.table == u;
            const right_is_t = e.right.table == t and e.left.table == u;
            if (!left_is_t and !right_is_t) continue;
            const own, const other = if (left_is_t) .{ e.left, e.right } else .{ e.right, e.left };
            const own_m = if (left_is_t) lm else rm;
            if (own.extra or other.extra) continue;
            // join_keys may narrow the immediate null-supplying side of LEFT, never the preserved side
            // nor a null_supplied table through a later INNER edge (e.g. A LEFT JOIN B JOIN C).
            if (e.is_left) {
                if (!own_m.left_join or other.table >= t) continue;
            } else if (in_t.null_supplied) continue;
            try columns.append(a, sides[u].columns[other.at]);
            try names.append(a, plan.inputs[u].columns[other.at]);
            try fks.append(a, plan.inputs[t].columns[own.at]);
        };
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

const SideView = struct {
    input: join_input.Input,
    rows: usize,
    stage_plan: ?*const join_sql.StagePlan = null,
    base_sides: []const Side = &.{},

    fn colOf(self: SideView, ref: join_sql.Ref) usize {
        if (self.stage_plan) |sp| {
            for (sp.outputs, 0..) |out_ref, idx| {
                if (std.meta.eql(out_ref, ref)) return idx;
            }
            unreachable;
        }
        return sideCol(self.base_sides[ref.table], ref);
    }
};

fn buildViews(
    a: std.mem.Allocator,
    plan: *const join_sql.Plan,
    sides: []const Side,
    stage_inputs: []const join_input.Input,
    stage: *const join_sql.StagePlan,
) ![]const SideView {
    const views = try a.alloc(SideView, stage.members.len);
    for (stage.members, views) |m, *v| switch (m.kind) {
        .table => |ti| v.* = .{ .input = sides[ti].input, .rows = sides[ti].rows, .base_sides = sides },
        .stage => |cs| {
            const inp = stage_inputs[cs];
            v.* = .{
                .input = inp,
                .rows = join_input.SideMeta.of(inp).rows,
                .stage_plan = &plan.stages[cs],
            };
        },
    };
    return views;
}

fn validateEdges(
    diag: ?*zpq.core.diag.Diag,
    plan: *const join_sql.Plan,
    stage: *const join_sql.StagePlan,
    views: []const SideView,
) !void {
    for (stage.edges) |e| {
        const l_elem = join_input.SideMeta.of(views[e.left_member].input).elems[views[e.left_member].colOf(e.left)];
        const r_elem = join_input.SideMeta.of(views[e.right_member].input).elems[views[e.right_member].colOf(e.right)];
        _ = hash_join.KeySpec.resolvePair(l_elem, r_elem) catch {
            if (!hash_join.KeySpec.isKeyable(l_elem)) {
                zpq.core.diag.Diag.setColumn(diag, refDisplayName(plan, e.left));
                return error.JoinKeyType;
            }
            if (!hash_join.KeySpec.isKeyable(r_elem)) {
                zpq.core.diag.Diag.setColumn(diag, refDisplayName(plan, e.right));
                return error.JoinKeyType;
            }
            zpq.core.diag.Diag.setColumn(diag, refDisplayName(plan, e.left));
            return error.JoinKeyTypeMismatch;
        };
    }
}

/// Picks the probe from member 0's `INNER`-only eligible component (never a `LEFT` or dependent member),
/// then schedules ready members (respecting outer-join dependencies) smallest first among connected ones, then disconnected.
fn orderStage(
    a: std.mem.Allocator,
    plan: *const join_sql.Plan,
    stage: *const join_sql.StagePlan,
    views: []const SideView,
    out_refs: []const join_sql.Ref,
    out_names: []const []const u8,
) !join_input.Plan {
    const m = stage.members.len;
    const step = try a.alloc(?usize, m);
    @memset(step, null);
    const eligible = try a.alloc(bool, m);
    @memset(eligible, false);
    var has_left = false;
    for (stage.members) |sm| if (sm.left_join or sm.deps != 0 or sm.residual != null) {
        has_left = true;
        break;
    };
    if (!has_left) {
        @memset(eligible, true);
    } else if (!stage.members[0].left_join and stage.members[0].deps == 0 and stage.members[0].residual == null) {
        eligible[0] = true;
        var changed = true;
        while (changed) {
            changed = false;
            for (stage.edges) |e| if (!e.is_left) {
                const l = e.left_member;
                const r = e.right_member;
                if (!stage.members[l].left_join and !stage.members[r].left_join and
                    stage.members[l].deps == 0 and stage.members[r].deps == 0 and
                    stage.members[l].residual == null and stage.members[r].residual == null)
                {
                    if (eligible[l] and !eligible[r]) {
                        eligible[r] = true;
                        changed = true;
                    } else if (eligible[r] and !eligible[l]) {
                        eligible[l] = true;
                        changed = true;
                    }
                }
            };
        }
    }
    var probe: usize = 0;
    for (views, 0..) |v, i| if (eligible[i] and v.rows > views[probe].rows) {
        probe = i;
    };
    step[probe] = 0;
    var placed_mask: u64 = @as(u64, 1) << @intCast(probe);

    const member_of = try a.alloc(usize, plan.inputs.len);
    @memset(member_of, std.math.maxInt(usize));
    for (stage.members, 0..) |sm, mi| switch (sm.kind) {
        .table => |ti| member_of[ti] = mi,
        .stage => |cs| {
            const cmask = plan.stages[cs].table_mask;
            for (0..plan.inputs.len) |ti| if ((cmask & (@as(u64, 1) << @intCast(ti))) != 0) {
                member_of[ti] = mi;
            };
        },
    };

    const steps = try a.alloc(join_input.StepSpec, m - 1);
    for (steps, 1..) |*spec, at| {
        var next: ?usize = null;
        for (stage.edges) |e| for ([_]usize{ e.left_member, e.right_member }, [_]usize{ e.right_member, e.left_member }) |there, new| {
            if (step[there] == null or step[new] != null) continue;
            if ((stage.members[new].deps & placed_mask) != stage.members[new].deps) continue;
            if (next == null or views[new].rows < views[next.?].rows) next = new;
        };
        if (next == null) {
            for (views, 0..) |v, i| {
                if (step[i] != null) continue;
                if ((stage.members[i].deps & placed_mask) != stage.members[i].deps) continue;
                if (next == null or v.rows < views[next.?].rows) next = i;
            }
        }
        const build = next.?;
        step[build] = at;
        placed_mask |= @as(u64, 1) << @intCast(build);
        var keys: std.ArrayList(join_input.KeyPair) = .empty;
        for (stage.edges) |e| {
            const left_m, const left_ref, const right_m, const right_ref =
                if (e.right_member == build) .{ e.left_member, e.left, e.right_member, e.right } else if (e.left_member == build) .{ e.right_member, e.right, e.left_member, e.left } else continue;
            _ = right_m;
            const left_step = step[left_m] orelse continue;
            if (left_step == at) continue;
            try keys.append(a, .{
                .left_step = left_step,
                .left_col = views[left_m].colOf(left_ref),
                .right_col = views[build].colOf(right_ref),
                .empty_fill = if (left_ref.extra) plan.inputs[left_ref.table].extra[left_ref.at].empty_fill else null,
            });
        }
        const residual: ?join_input.ResidualSpec = if (stage.members[build].residual) |res| blk: {
            const rcols = try a.alloc(join_input.ResidualCol, res.refs.len);
            for (res.refs, res.names, rcols) |ref, rname, *dst| {
                const rm = member_of[ref.table];
                dst.* = .{
                    .side = step[rm].?,
                    .col = views[rm].colOf(ref),
                    .name = rname,
                };
            }
            break :blk .{ .cols = rcols, .predicate = res.predicate };
        } else null;
        spec.* = .{
            .build = views[build].input,
            .kind = if (stage.members[build].left_join) .left else .inner,
            .keys = keys.items,
            .residual = residual,
        };
    }
    const outputs = try a.alloc(join_input.OutCol, out_refs.len);
    for (out_refs, out_names, outputs) |ref, nm, *col| {
        const om = member_of[ref.table];
        col.* = .{ .side = step[om].?, .col = views[om].colOf(ref), .name = nm };
    }
    return .{ .probe = views[probe].input, .steps = steps, .outputs = outputs };
}

/// Whether the reader's aggregates fold the rows as they come. A query that doesn't bind fails here, before the join.
fn foldsInPlace(a: std.mem.Allocator, source: bound_plan.Source, meta: *const schema.FileMetaData, diag: ?*zpq.core.diag.Diag) !bool {
    const query = try source.bind_fn(source.context, a, meta, diag, .{ .trust_stats = false, .nested_output = false });
    return query == .aggregate and join_fold.takes(&query.aggregate);
}

/// Whether a keyless cross step can multiply rows and needs a running emitted-byte bound when rows are stored.
fn crossBudgetLimit(plan: join_input.Plan) bool {
    var has_cross = false;
    for (plan.steps) |st| {
        const b_rows = join_input.SideMeta.of(st.build).rows;
        if (b_rows == 0) {
            if (st.kind == .inner) return false;
            continue;
        }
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

    // Keyless CROSS JOIN: folded aggregates answer on 5000 x 5000 = 25,000,000 even at 16 MiB, while stored rows stop at ExceededMemoryBudget
    const cross_cnt = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' a CROSS JOIN '{s}' b", .{ f1, f2 });
    const cross_sum = try std.fmt.allocPrint(a, "SELECT sum(a.g) AS s FROM '{s}' a CROSS JOIN '{s}' b", .{ f1, f2 });
    const cross_store = try std.fmt.allocPrint(a, "SELECT count(DISTINCT a.g) AS n FROM '{s}' a CROSS JOIN '{s}' b", .{ f1, f2 });
    for ([_]usize{ 1, 8 }) |threads| {
        var rc: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 25_000_000), try rc.run(cross_cnt));
        var rs: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 62_487_500_000), try rs.run(cross_sum));
        var rst: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectError(error.ExceededMemoryBudget, rst.run(cross_store));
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

    // 4. Fan-out from duplicate key before keyless CROSS JOIN folds in constant memory, while stored rows stop at ExceededMemoryBudget on tight budget.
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
    const sql_fanout_store = try std.fmt.allocPrint(a, "SELECT count(DISTINCT a.g) AS n FROM '{s}' a JOIN '{s}' b ON a.k = b.k CROSS JOIN '{s}' t", .{ fp, fq, ft });
    var r_tight: TestRun = .{ .max_memory = 12 << 20, .threads = 4 };
    try testing.expectEqual(@as(i128, 4_093_952_000), try r_tight.run(sql_fanout));
    try testing.expectError(error.ExceededMemoryBudget, r_tight.run(sql_fanout_store));
    var r_wide: TestRun = .{ .max_memory = 64 << 20, .threads = 4 };
    try testing.expectEqual(@as(i128, 4_093_952_000), try r_wide.run(sql_fanout));
}

test "HB1a LEFT JOIN semantics: early outer boundary, join_keys preserved side, fold filter, ON residuals, USING, empty sides" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    // 1. Early-outer-join boundary: A={1}, B={(1,9)}, C={1} -> A LEFT JOIN B ON A.k=B.k JOIN C ON A.k=C.k AND B.g IS NULL => 0 rows.
    const fa = try std.fmt.allocPrint(a, "{s}/a.parquet", .{tmp.path});
    const fb = try std.fmt.allocPrint(a, "{s}/b.parquet", .{tmp.path});
    const fc = try std.fmt.allocPrint(a, "{s}/c.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, fa, .{ @as([]const i32, &.{1}), @as([]const i64, &.{10}) });
    try join_fold.writeTestFile(a, fb, .{ @as([]const i32, &.{1}), @as([]const i64, &.{9}) });
    try join_fold.writeTestFile(a, fc, .{ @as([]const i32, &.{1}), @as([]const i64, &.{100}) });

    const q_abc_on = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON a.k = c.k AND b.g IS NULL", .{ fa, fb, fc });
    const q_abc_where = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON a.k = c.k WHERE b.g IS NULL", .{ fa, fb, fc });
    const q_abc_grouped = try std.fmt.allocPrint(a, "SELECT a.k, count(*), sum(a.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON a.k = c.k WHERE b.g IS NULL GROUP BY a.k", .{ fa, fb, fc });
    for ([_]?[*:0]const u8{ "ZPQ_JOIN_KEYS=0", "ZPQ_JOIN_KEYS=1" }) |setting| {
        for ([_]usize{ 1, 8 }) |threads| {
            var r1: TestRun = .{ .max_memory = 16 << 20, .threads = threads, .setting = setting };
            try testing.expectEqual(@as(i128, 0), try r1.run(q_abc_on));
            try testing.expectEqual(@as(i128, 0), try r1.run(q_abc_where));
            try testing.expectEqual(@as(i128, 0), try r1.run(q_abc_grouped));
        }
    }

    // 2. join_keys never filters preserved side: A={1,2}, B={1} with both size orientations (|A| < |B| and |A| > |B|).
    const f_a2 = try std.fmt.allocPrint(a, "{s}/a2.parquet", .{tmp.path});
    const f_b1 = try std.fmt.allocPrint(a, "{s}/b1.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, f_a2, .{ @as([]const i32, &.{ 1, 2 }), @as([]const i64, &.{ 10, 20 }) });
    try join_fold.writeTestFile(a, f_b1, .{ @as([]const i32, &.{ 1, 1, 1, 1, 1 }), @as([]const i64, &.{ 5, 5, 5, 5, 5 }) });
    const q_jk_ab_sum = try std.fmt.allocPrint(a, "SELECT sum(a.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k", .{ f_a2, f_b1 });
    const q_jk_ab_cnt = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k", .{ f_a2, f_b1 });
    const q_jk_ab_rows = try std.fmt.allocPrint(a, "SELECT count(DISTINCT a.k) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k", .{ f_a2, f_b1 });
    // Reverse sizes: 10 rows in A vs 1 row in B (still key=1 matched, key=2 unmatched)
    const f_a10 = try std.fmt.allocPrint(a, "{s}/a10.parquet", .{tmp.path});
    const f_b_one = try std.fmt.allocPrint(a, "{s}/b_one.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, f_a10, .{
        @as([]const i32, &.{ 1, 2, 2, 2, 2, 2, 2, 2, 2, 2 }),
        @as([]const i64, &.{ 10, 20, 20, 20, 20, 20, 20, 20, 20, 20 }),
    });
    try join_fold.writeTestFile(a, f_b_one, .{ @as([]const i32, &.{1}), @as([]const i64, &.{5}) });
    const q_jk_big_a = try std.fmt.allocPrint(a, "SELECT sum(a.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k", .{ f_a10, f_b_one });
    for ([_]?[*:0]const u8{ "ZPQ_JOIN_KEYS=0", "ZPQ_JOIN_KEYS=1" }) |setting| {
        for ([_]usize{ 1, 8 }) |threads| {
            var r: TestRun = .{ .max_memory = 16 << 20, .threads = threads, .setting = setting };
            try testing.expectEqual(@as(i128, 70), try r.run(q_jk_ab_sum)); // 5*10 + 1*20 = 70
            try testing.expectEqual(@as(i128, 6), try r.run(q_jk_ab_cnt));
            try testing.expectEqual(@as(i128, 2), try r.run(q_jk_ab_rows));
            try testing.expectEqual(@as(i128, 190), try r.run(q_jk_big_a)); // 10 + 9*20 = 190
        }
    }

    // 3. 3-table chain A JOIN C ON a.k=c.k LEFT JOIN B ON c.k=b.k (checks non-circular deps and probe selection).
    // AND q.filter on null-supplying side under GROUP BY, ON 1=0, preserved-side ON, empty sides, USING, DS 93 shape.
    const f_x = try std.fmt.allocPrint(a, "{s}/x.parquet", .{tmp.path});
    const f_y = try std.fmt.allocPrint(a, "{s}/y.parquet", .{tmp.path});
    const f_z = try std.fmt.allocPrint(a, "{s}/z.parquet", .{tmp.path});
    const f_emp = try std.fmt.allocPrint(a, "{s}/emp.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, f_x, .{ @as([]const i32, &.{ 1, 2, 3 }), @as([]const i64, &.{ 10, 20, 30 }) });
    try join_fold.writeTestFile(a, f_y, .{ @as([]const i32, &.{ 1, 2, 2 }), @as([]const i64, &.{ 100, 1, 200 }) });
    try join_fold.writeTestFile(a, f_z, .{ @as([]const i32, &.{ 1, 2 }), @as([]const i64, &.{ 7, 8 }) });
    try join_fold.writeTestFile(a, f_emp, .{ @as([]const i32, &.{}), @as([]const i64, &.{}) });

    const q_ac_b = try std.fmt.allocPrint(a, "SELECT sum(x.g), count(*) FROM '{s}' x JOIN '{s}' z ON x.k = z.k LEFT JOIN '{s}' y ON z.k = y.k AND y.g > 50", .{ f_x, f_z, f_y });
    // x JOIN z -> k in {1(10), 2(20)}. LEFT y(y.g > 50) -> k=1 matches (100), k=2 matches (200) -> 2 rows, sum(x.g)=30.
    // Wait with GROUP BY + q.filter:
    const q_fold_flt = try std.fmt.allocPrint(a, "SELECT x.k, sum(x.g), count(*) FROM '{s}' x LEFT JOIN '{s}' y ON x.k = y.k AND y.g > 50 WHERE y.g IS NULL GROUP BY x.k", .{ f_x, f_y });
    // Only x.k=3 has y.g IS NULL (since x.k=1->100, x.k=2->200) -> row (3, 30, 1) -> (3+1)*(30*1000+1) = 120004.
    const q_fold_cnt = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' x LEFT JOIN '{s}' y ON x.k = y.k WHERE y.g IS NULL", .{ f_x, f_y });
    // Without y.g > 50, x.k in {1,2} match y -> only x.k=3 has y.g IS NULL -> count=1.
    const q_on_false_key = try std.fmt.allocPrint(a, "SELECT sum(x.g) FROM '{s}' x LEFT JOIN '{s}' y ON x.k = y.k AND 1 = 0", .{ f_x, f_y });
    const q_on_false_cross = try std.fmt.allocPrint(a, "SELECT sum(x.g) FROM '{s}' x LEFT JOIN '{s}' y ON 1 = 0", .{ f_x, f_y });
    const q_pres_on = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' x LEFT JOIN '{s}' y ON x.k = y.k AND x.g > 15", .{ f_x, f_y });
    // x.k=1 has g=10 <= 15 so emits 1 NULL row; x.k=2 has g=20 > 15 so matches 2 y-rows; x.k=3 has no match -> 1 NULL row => 4 rows!
    const q_emp_build = try std.fmt.allocPrint(a, "SELECT sum(x.g) FROM '{s}' x LEFT JOIN '{s}' e ON x.k = e.k", .{ f_x, f_emp });
    const q_emp_probe = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' e LEFT JOIN '{s}' y ON e.k = y.k", .{ f_emp, f_y });
    const q_using = try std.fmt.allocPrint(a, "SELECT sum(g) FROM '{s}' x LEFT JOIN '{s}' z USING (k) WHERE z.g IS NULL", .{ f_x, f_z });
    // Using picks x.k=3 (x.g=30? Wait: ambiguous g! Use DISTINCT sum(x.g)) -> check below with unambiguous x.k:
    _ = q_using;
    const q_using_ok = try std.fmt.allocPrint(a, "SELECT sum(k) FROM '{s}' x LEFT JOIN '{s}' z USING (k) WHERE z.g IS NULL", .{ f_x, f_z });
    // x.k={1,2,3}, z.k={1,2} -> unmatched x.k=3 -> sum(k)=3.
    const q_ds93 = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' x LEFT JOIN '{s}' y ON x.k = y.k JOIN '{s}' z ON y.k = z.k", .{ f_x, f_y, f_z });
    // x LEFT JOIN y keeps k=1 (1 row), k=2 (2 rows), k=3 (1 NULL row); INNER JOIN z ON y.k=z.k drops k=3 and keeps 1 + 2 = 3 rows.

    for ([_]usize{ 1, 8 }) |threads| {
        var r: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 30), try r.run(q_ac_b));
        try testing.expectEqual(@as(i128, 120_004), try r.run(q_fold_flt));
        try testing.expectEqual(@as(i128, 1), try r.run(q_fold_cnt));
        try testing.expectEqual(@as(i128, 60), try r.run(q_on_false_key));
        try testing.expectEqual(@as(i128, 60), try r.run(q_on_false_cross));
        try testing.expectEqual(@as(i128, 4), try r.run(q_pres_on));
        try testing.expectEqual(@as(i128, 60), try r.run(q_emp_build));
        try testing.expectEqual(@as(i128, 0), try r.run(q_emp_probe));
        try testing.expectEqual(@as(i128, 3), try r.run(q_using_ok));
        try testing.expectEqual(@as(i128, 3), try r.run(q_ds93));
    }
}

test "join HB1a review fixes: null-row expr keys, pure-INNER probe order, and cross product guards" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fa = try std.fmt.allocPrint(a, "{s}/ra.parquet", .{tmp.path});
    const fb = try std.fmt.allocPrint(a, "{s}/rb.parquet", .{tmp.path});
    const fc = try std.fmt.allocPrint(a, "{s}/rc.parquet", .{tmp.path});
    const fe = try std.fmt.allocPrint(a, "{s}/re.parquet", .{tmp.path});
    const writeNullKG = struct {
        fn w(
            alloc: std.mem.Allocator,
            path: []const u8,
            k_vals: []const i32,
            k_defs: []const u32,
            g_vals: []const i64,
            g_defs: []const u32,
        ) !void {
            const consumer_mod = @import("../core/consumer.zig");
            const agg_mod = @import("../core/expr/agg.zig");
            const fd = try write.createFile(path);
            defer local_fs.close(fd);
            var sink: write.FdSink = .{ .fd = fd };
            var cols = [_]agg_mod.OutputCol{
                .{
                    .name = "k",
                    .col = .{ .i32 = .{ .values = k_vals, .def_levels = k_defs, .max_def = 1, .has_nulls = true } },
                    .parquet_type = .INT32,
                    .nullable = true,
                },
                .{
                    .name = "g",
                    .col = .{ .i64 = .{ .values = g_vals, .def_levels = g_defs, .max_def = 1, .has_nulls = true } },
                    .parquet_type = .INT64,
                    .nullable = true,
                },
            };
            _ = try consumer_mod.writeAggregateRows(alloc, sink.sink(), &cols, @intCast(k_vals.len), .SNAPPY, .{}, .{});
        }
    }.w;
    // a: k={1, 2, 3, NULL, 1, 4}, g={1, 2, 3, 4, 5, 6}
    try writeNullKG(a, fa, &.{ 1, 2, 3, 0, 1, 4 }, &.{ 1, 1, 1, 0, 1, 1 }, &.{ 1, 2, 3, 4, 5, 6 }, &.{ 1, 1, 1, 1, 1, 1 });
    // b: k={1, 1, 2, NULL, 5, 4, 4}, g={1, NULL, 0, 1, 10, 2, 1}
    // unmatched a-rows (k=3 and k=NULL) extend b to NULL; coalesce(b.k, 0) and coalesce(b.g, 0) yield 0 -> matches c(k=0, g=21).
    try writeNullKG(a, fb, &.{ 1, 1, 2, 0, 5, 4, 4 }, &.{ 1, 1, 1, 0, 1, 1, 1 }, &.{ 1, 0, 0, 1, 10, 2, 1 }, &.{ 1, 0, 1, 1, 1, 1, 1 });
    // c: k={0, 1, 2, 3, NULL, 4}, g={21, 22, 23, 24, 25, 26}
    try writeNullKG(a, fc, &.{ 0, 1, 2, 3, 0, 4 }, &.{ 1, 1, 1, 1, 0, 1 }, &.{ 21, 22, 23, 24, 25, 26 }, &.{ 1, 1, 1, 1, 1, 1 });
    try writeNullKG(a, fe, &.{}, &.{}, &.{}, &.{});

    const q_coalesce_left = try std.fmt.allocPrint(a, "SELECT count(c.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k LEFT JOIN '{s}' c ON coalesce(b.k, 0) = c.k", .{ fa, fb, fc });
    const q_coalesce_inner = try std.fmt.allocPrint(a, "SELECT count(c.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON coalesce(b.k, 0) = c.k", .{ fa, fb, fc });
    const q_case_left = try std.fmt.allocPrint(a, "SELECT count(c.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k LEFT JOIN '{s}' c ON CASE WHEN b.k IS NULL THEN 0 ELSE b.k END = c.k", .{ fa, fb, fc });
    const q_x_inner = try std.fmt.allocPrint(a, "SELECT count(c.g) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON coalesce(b.g, 0) = c.k", .{ fa, fb, fc });
    // Expression whose null-row probe errors (integer division by zero) stays out of keys.
    const q_divzero_err = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' a LEFT JOIN '{s}' b ON a.k = b.k JOIN '{s}' c ON 1 // coalesce(b.k, 0) = c.k", .{ fa, fb, fc });

    for ([_]?[*:0]const u8{ "ZPQ_JOIN_KEYS=0", "ZPQ_JOIN_KEYS=1" }) |setting| {
        for ([_]usize{ 1, 8 }) |threads| {
            var r: TestRun = .{ .max_memory = 16 << 20, .threads = threads, .setting = setting };
            const runChecked = struct {
                fn go(tr: *TestRun, sql: []const u8, label: []const u8) !i128 {
                    return tr.run(sql) catch |e| {
                        std.debug.print("{s} failed unexpectedly: {}\n", .{ label, e });
                        return e;
                    };
                }
            }.go;
            try testing.expectEqual(@as(i128, 9), try runChecked(&r, q_coalesce_left, "q_coalesce_left"));
            try testing.expectEqual(@as(i128, 9), try runChecked(&r, q_coalesce_inner, "q_coalesce_inner"));
            try testing.expectEqual(@as(i128, 9), try runChecked(&r, q_case_left, "q_case_left"));
            try testing.expectEqual(@as(i128, 9), try runChecked(&r, q_x_inner, "q_x_inner"));
            try testing.expectError(error.DivisionByZero, r.run(q_divzero_err));
        }
    }

    // 2. Pure-INNER largest-table probe (even CROSS / non-equality): one CROSS JOIN many fits at 1MB.
    const f_one = try std.fmt.allocPrint(a, "{s}/one.parquet", .{tmp.path});
    const f_many = try std.fmt.allocPrint(a, "{s}/many.parquet", .{tmp.path});
    const f_p65 = try std.fmt.allocPrint(a, "{s}/p65.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, f_one, .{ @as([]const i32, &.{1}), @as([]const i64, &.{10}) });
    const many_n = 65_539;
    const mk = try a.alloc(i32, many_n);
    const mg = try a.alloc(i64, many_n);
    for (mk, mg, 0..) |*k, *g, i| {
        k.* = 1;
        g.* = @intCast(i);
    }
    {
        const consumer_mod = @import("../core/consumer.zig");
        const agg_mod = @import("../core/expr/agg.zig");
        const fd_m = try write.createFile(f_many);
        defer local_fs.close(fd_m);
        var sm: write.FdSink = .{ .fd = fd_m };
        var fm = try consumer_mod.AggregateFile.init(a, sm.sink());
        defer fm.deinit();
        var off: usize = 0;
        var last_cols: [2]agg_mod.OutputCol = undefined;
        while (off < many_n) {
            const take = @min(@as(usize, 2048), many_n - off);
            last_cols = .{
                .{ .name = "k", .col = .{ .i32 = .{ .values = mk[off .. off + take] } }, .parquet_type = .INT32, .nullable = false },
                .{ .name = "g", .col = .{ .i64 = .{ .values = mg[off .. off + take] } }, .parquet_type = .INT64, .nullable = false },
            };
            try fm.append(&last_cols, take, .SNAPPY, .{}, .{});
            off += take;
        }
        _ = try fm.finish(&last_cols);
    }
    const p65_n = 65;
    const pk = try a.alloc(i32, p65_n);
    const pg = try a.alloc(i64, p65_n);
    for (pk, pg, 0..) |*k, *g, i| {
        k.* = @intCast(i % 7);
        g.* = @intCast(i);
    }
    try join_fold.writeTestFile(a, f_p65, .{ @as([]const i32, pk), @as([]const i64, pg) });

    var r_1mb: TestRun = .{ .max_memory = 1 << 20, .threads = 4 };
    const q_one_many = try std.fmt.allocPrint(a, "SELECT sum(m.g) FROM '{s}' o CROSS JOIN '{s}' m", .{ f_one, f_many });
    const got_1mb = r_1mb.run(q_one_many) catch |e| {
        std.debug.print("q_one_many 1MB failed unexpectedly: {}\n", .{e});
        return e;
    };
    try testing.expectEqual(@as(i128, @as(i128, many_n - 1) * many_n / 2), got_1mb);

    // 3. Folded joins answer without a product byte limit; stored-row plans keep the product limit.
    var r_8mb: TestRun = .{ .max_memory = 8 << 20, .threads = 4 };
    const q_empty_left = try std.fmt.allocPrint(a, "SELECT sum(p.g) FROM '{s}' p CROSS JOIN '{s}' m LEFT JOIN '{s}' e ON p.k = e.k", .{ f_p65, f_many, fe });
    const q_left_ineq_cnt = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' p LEFT JOIN '{s}' m ON p.g < m.g", .{ f_p65, f_many });
    const q_where_flt_cnt = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' p CROSS JOIN '{s}' m WHERE p.g < m.g", .{ f_p65, f_many });
    const q_empty_left_store = try std.fmt.allocPrint(a, "SELECT count(DISTINCT p.g) FROM '{s}' p CROSS JOIN '{s}' m LEFT JOIN '{s}' e ON p.k = e.k", .{ f_p65, f_many, fe });
    const q_left_ineq_store = try std.fmt.allocPrint(a, "SELECT count(DISTINCT p.g) FROM '{s}' p LEFT JOIN '{s}' m ON p.g < m.g", .{ f_p65, f_many });
    try testing.expectEqual(@as(i128, 136_321_120), try r_8mb.run(q_empty_left));
    try testing.expectEqual(@as(i128, 4_257_890), try r_8mb.run(q_left_ineq_cnt));
    try testing.expectEqual(@as(i128, 4_257_890), try r_8mb.run(q_where_flt_cnt));
    try testing.expectError(error.ExceededMemoryBudget, r_8mb.run(q_empty_left_store));
    try testing.expectError(error.ExceededMemoryBudget, r_8mb.run(q_left_ineq_store));
}

test "HB1b bushy LEFT JOIN: o LEFT JOIN (s JOIN n), 3-level nested LEFT, inner LEFT child, empty child, and tight spill" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fo = try std.fmt.allocPrint(a, "{s}/o.parquet", .{tmp.path});
    const fs = try std.fmt.allocPrint(a, "{s}/s.parquet", .{tmp.path});
    const fn_p = try std.fmt.allocPrint(a, "{s}/n.parquet", .{tmp.path});
    const fd = try std.fmt.allocPrint(a, "{s}/d.parquet", .{tmp.path});
    const f_emp = try std.fmt.allocPrint(a, "{s}/emp.parquet", .{tmp.path});
    try join_fold.writeTestFile(a, fo, .{ @as([]const i32, &.{ 1, 2, 3, 4 }), @as([]const i64, &.{ 10, 20, 30, 40 }) });
    try join_fold.writeTestFile(a, fs, .{ @as([]const i32, &.{ 1, 2, 2 }), @as([]const i64, &.{ 5, 6, 7 }) });
    try join_fold.writeTestFile(a, fn_p, .{ @as([]const i32, &.{ 5, 7 }), @as([]const i64, &.{ 100, 200 }) });
    try join_fold.writeTestFile(a, fd, .{ @as([]const i32, &.{ 0, 1, 2 }), @as([]const i64, &.{ 500, 1000, 2000 }) });
    try join_fold.writeTestFile(a, f_emp, .{ @as([]const i32, &.{}), @as([]const i64, &.{}) });

    // 1. o LEFT JOIN (s JOIN n ON s.g = n.k) ON o.k = s.k:
    // s JOIN n keeps (k=1,g=5,n=100) and (k=2,g=7,n=200); o.k=1->100, o.k=2->200, o.k=3->NULL, o.k=4->NULL => 4 rows, count(n.g)=2, sum(o.g)=100
    const q_bushy = try std.fmt.allocPrint(a, "SELECT sum(o.g) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k) ON o.k = s.k", .{ fo, fs, fn_p });
    const q_bushy_null = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k) ON o.k = s.k WHERE n.g IS NULL", .{ fo, fs, fn_p });
    const q_bushy_grp = try std.fmt.allocPrint(a, "SELECT o.k, sum(o.g), count(*) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k AND n.g > 150) ON o.k = s.k WHERE n.g IS NOT NULL GROUP BY o.k", .{ fo, fs, fn_p });
    // Only o.k=2 has n.g=200 > 150 -> (2, 20, 1) -> (2+1)*(20*1000+1) = 60003.
    const q_bushy_outer_res = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k) ON o.k = s.k AND o.g < n.g WHERE n.g IS NULL", .{ fo, fs, fn_p });
    // k=1 (o.g=10 < n.g=100 passes), k=2 (20 < 200 passes), k=3,4 unmatched -> 2 rows have n.g IS NULL.
    const q_bushy_emp = try std.fmt.allocPrint(a, "SELECT sum(o.g) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' e ON s.g = e.k) ON o.k = s.k", .{ fo, fs, f_emp });
    const q_bushy_on_false = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k) ON 1 = 0", .{ fo, fs, fn_p });

    // 2. a JOIN (b LEFT JOIN c ON b.k = c.k) ON a.k = b.k: b=(1,5),(2,6),(2,7); c=(1,99) => b=1 has c=99; b=2 has c=NULL
    const q_inner_left = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o JOIN ('{s}' s LEFT JOIN '{s}' c ON s.k = c.k) ON o.k = s.k AND c.g IS NULL", .{ fo, fs, fo });
    // c.k in {1,2,3,4} matches ALL s.k={1,2}, so c.g IS NULL matches 0 rows!
    const q_inner_left_some = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o JOIN ('{s}' s LEFT JOIN '{s}' c ON s.g = c.k) ON o.k = s.k WHERE c.g IS NULL", .{ fo, fs, fn_p });
    // s=(1,5)->5 matches n.k=5; s=(2,6)->6 NO match n.k -> 1 row (o.k=2, s=(2,6), c=NULL)!

    // 3. 3-level nested bushy LEFT: o LEFT JOIN (s LEFT JOIN (n JOIN o2))
    const q_3lvl = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o LEFT JOIN ('{s}' s LEFT JOIN ('{s}' n JOIN '{s}' o2 ON n.k = o2.g) ON s.g = n.k) ON o.k = s.k", .{ fo, fs, fn_p, fo });
    // n JOIN o2: n.k={5,7}, o2.g={10,20,30,40} -> 0 matches -> inner LEFT keeps all 3 s rows -> o.k=1(1)+o.k=2(2)+o.k=3(1)+o.k=4(1) = 5 rows.

    // 4. Null-row expression keys over bushy children (both INNER child and LEFT child):
    const q_bushy_expr_inner = try std.fmt.allocPrint(a, "SELECT count(d.g) FROM '{s}' o LEFT JOIN ('{s}' s JOIN '{s}' n ON s.g = n.k) ON o.k = s.k LEFT JOIN '{s}' d ON coalesce(s.k, 0) = d.k", .{ fo, fs, fn_p, fd });
    const q_bushy_expr_left = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' o LEFT JOIN ('{s}' s LEFT JOIN '{s}' n ON s.g = n.k) ON o.k = s.k JOIN '{s}' d ON coalesce(n.k, 0) = d.k", .{ fo, fs, fn_p, fd });

    for ([_]usize{ 1, 8 }) |threads| {
        var r: TestRun = .{ .max_memory = 16 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 100), try r.run(q_bushy));
        try testing.expectEqual(@as(i128, 2), try r.run(q_bushy_null));
        try testing.expectEqual(@as(i128, 60_003), try r.run(q_bushy_grp));
        try testing.expectEqual(@as(i128, 2), try r.run(q_bushy_outer_res));
        try testing.expectEqual(@as(i128, 100), try r.run(q_bushy_emp));
        try testing.expectEqual(@as(i128, 4), try r.run(q_bushy_on_false));
        try testing.expectEqual(@as(i128, 0), try r.run(q_inner_left));
        try testing.expectEqual(@as(i128, 1), try r.run(q_inner_left_some));
        try testing.expectEqual(@as(i128, 5), try r.run(q_3lvl));
        try testing.expectEqual(@as(i128, 4), try r.run(q_bushy_expr_inner));
        try testing.expectEqual(@as(i128, 3), try r.run(q_bushy_expr_left));
    }

    // 5. Child stage spills cleanly under tight --max-memory with repeated keys.
    const fb1 = try std.fmt.allocPrint(a, "{s}/b1.parquet", .{tmp.path});
    const fb2 = try std.fmt.allocPrint(a, "{s}/b2.parquet", .{tmp.path});
    const fbig = try std.fmt.allocPrint(a, "{s}/big.parquet", .{tmp.path});
    const k_b = try a.alloc(i32, 800);
    const v_b = try a.alloc(i64, 800);
    for (k_b, v_b, 0..) |*kp, *vp, idx| {
        kp.* = @intCast(idx % 4);
        vp.* = @intCast(idx);
    }
    try join_fold.writeTestFile(a, fb1, .{ k_b, v_b });
    try join_fold.writeTestFile(a, fb2, .{ k_b, v_b }); // 4 keys * 200 * 200 = 160,000 rows in child
    try join_fold.writeTestFile(a, fbig, .{ @as([]const i32, &.{ 0, 99 }), @as([]const i64, &.{ 1, 2 }) });
    const q_spill = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' a LEFT JOIN ('{s}' b1 JOIN '{s}' b2 ON b1.k = b2.k) ON a.k = b1.k", .{ fbig, fb1, fb2 });
    // a.k=0 matches 200*200 = 40,000 rows; a.k=99 matches 0 -> 1 NULL row => 40,001 rows.
    for ([_]usize{ 1, 4 }) |threads| {
        var r_spill: TestRun = .{ .max_memory = 12 << 20, .threads = threads };
        try testing.expectEqual(@as(i128, 40_001), try r_spill.run(q_spill));
    }
}
