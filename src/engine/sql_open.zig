//! Opening a SQL query's tables, for the CLI, the service and libzpq alike: bind the query to its tables' footers, list
//! its inputs, and run it; bind and run it again when a join's build repeats a key or an S3 table changes under it.
const std = @import("std");
const zpq = @import("../zpq.zig");
const bound_plan = @import("bound_plan.zig");
const meaning_plan = @import("meaning_plan.zig");
const types = @import("types.zig");
const mem_stage = @import("mem_stage.zig");
const sql_join_run = @import("sql_join_run.zig");
const engine_env = @import("env.zig");
const frontend = zpq.frontend;
const JoinSchemas = frontend.JoinSchemas;
const sql_parser = zpq.core.expr.sql_parser;
const sql_join = zpq.core.expr.sql_join;
const parseJoin = sql_parser.parseSqlJoinPlanRoot;
const Diag = zpq.core.diag.Diag;

/// Where an attempt at a query writes its answer. Every caller must say: a query that failed is run again only when
/// nothing the failed attempt wrote can have reached anyone.
pub const Output = enum {
    /// A file or buffer of the attempt's own, which its failure discards.
    own,
    /// Bytes leave as they are written: stdout, a pipe, an embedder's sink.
    shared,
};

/// Join setup errors raised during build preparation or binding, strictly before any row or header byte can reach
/// stdout: safe to retry (flip root) or hand off to `sql_join_run` even when `output == .shared` and `kind == .rows`.
fn isPrePublishJoinRefusal(err: anyerror) bool {
    return switch (err) {
        error.DuplicateBuildKey,
        error.UnsupportedJoin,
        error.JoinKeyNotFound,
        error.JoinResidualNotSupported,
        error.JoinMultiFileBuild,
        error.JoinKeyType,
        error.JoinKeyTypeMismatch,
        error.JoinRowsFloat,
        error.JoinRowsShape,
        error.JoinPayloadType,
        error.JoinBuildExceedsBudget,
        error.JoinRowsExceedBudget,
        => true,
        else => false,
    };
}

/// Whether an attempt that failed while it ran may run again. A row query publishes as it scans, so a later read that
/// finds a table changed would publish its first rows twice. An aggregate, a join's rows included, publishes only once
/// its reads are done.
pub fn mayRetry(output: Output, kind: bound_plan.Kind) bool {
    return output == .own or kind != .rows;
}

/// What only the CLI has: tables staged in memory by earlier stages of the same query.
pub const Staged = struct {
    store: *mem_stage.Store,
    threads: usize,
};

pub const Open = struct {
    /// With the query's `diag`, which a retry clears.
    ctx: types.Context,
    /// The query's arena: its parse, its listings and its read policies, which outlive a retry.
    arena: std.mem.Allocator,
    sql: []const u8,
    /// A plan a stage rule built: nothing to parse.
    prebuilt: ?*const sql_parser.ParsedQuery = null,
    admit: sql_parser.Admit,
    /// What the binder may hold of the footer reads it keeps for the scan; null: `QueryArgs`'s default.
    max_memory: ?usize,
    /// The caller's own row limit (the CLI's `--limit`), which a SQL LIMIT may not repeat.
    limit: ?usize = null,
    output: Output,
    staged: ?Staged = null,
    /// 0: as many as the machine has.
    threads: usize = 0,
    /// Another query of the same text reads what this one writes.
    stage: bool = false,
    /// The plan is wanted, not the answer. It reads every table from a file.
    explain: bool = false,

    pub fn schemas(open: Open) JoinSchemas {
        return .{
            .arena = open.arena,
            .io = open.ctx.io,
            .env = open.ctx.env,
            .diag = open.ctx.diag,
            .local = .{ .arena = open.arena, .pin_remote = true, .ctx = open.ctx, .max_memory = open.max_memory },
            .staged = open.staged,
        };
    }
};

/// A query bound to its tables, for one attempt.
pub const Bound = struct {
    pq: sql_parser.ParsedQuery,
    plan_source: bound_plan.Source,
    /// The files the query reads, or the name of the staged table it reads in memory (`mem_table`).
    inputs: []const []const u8,
    mem_table: ?*mem_stage.MemTable,
    /// The binder read an S3 footer: a join's build may be replicated (`QueryArgs.replicated_join_limit`).
    remote_join: bool,
    /// The binder's footers and read policies, for `QueryArgs`, when the query joins and read S3.
    remote_footers: ?*const types.RemoteFooters,
    remote_read_policies: ?*const types.RemoteReadPolicies,
    /// Where a join keeps the rows it didn't hold in memory (`sql_join_run`).
    scratch: ?[]const u8 = null,
};

/// Binds the query and hands it to `exec`, as often as it takes: a join whose build repeats its key is bound once more
/// with the other table as its probe, an object that refuses `If-Match` once more without it (once per object), and a
/// join whose S3 table changed once more from fresh footers. A second change is `InputChanged`.
pub fn run(comptime R: type, open: Open, caller: anytype, comptime exec: anytype) anyerror!R {
    const diag = open.ctx.diag.?;
    var memo: frontend.JoinMemo = .{ .remote_arena = .init(open.ctx.gpa) };
    defer memo.remote_arena.deinit();
    var req = open;
    if (req.prebuilt == null and !engine_env.envDisables(req.ctx.env, "ZPQ_OUTER_TO_INNER")) {
        if (try simplifyOuter(req, &memo)) |rewritten| req.sql = rewritten;
    }
    var root: ?[]const u8 = null;
    var direct_rows = false;
    var prior: Diag = .{};
    var rebound = false;
    while (true) {
        const refused = while (true) : (diag.* = .{}) {
            var join: ?zpq.core.expr.syntax.Join = null;
            const err = attempt: {
                const bound = bind(req, &memo, root, direct_rows) catch |err| break :attempt err;
                join = bound.pq.syntax.?.join;
                if (exec(caller, bound)) |r| return r else |err| {
                    if (mayRetry(req.output, bound.plan_source.kind) or isPrePublishJoinRefusal(err)) break :attempt err;
                    return if (err == error.AlignedJoinSnapshotChanged) error.InputChanged else err;
                }
            };
            switch (err) {
                error.DuplicateBuildKey => {
                    if (root != null) break error.JoinNonUnique;
                    root = frontend.retryJoinRoot(join orelse return err, diag.input) orelse break err;
                    prior = diag.*;
                },
                error.UnsupportedJoin => {
                    if (root == null) break err;
                    diag.* = prior;
                    break error.DuplicateBuildKey;
                },
                error.JoinKeyNotFound, error.JoinResidualNotSupported, error.JoinMultiFileBuild => break err,
                error.LeftJoinOn, error.LeftJoinWhere, error.UsingJoinNotSupported => break err,
                // The hash join compares more pairs of key types. Which of the two errors a pair gets depends on the table
                // the lookup builds, so both go on.
                error.JoinKeyType, error.JoinKeyTypeMismatch => break err,
                // `SELECT *`, unaliased computed expressions, and types no build carries. FLOAT or DOUBLE among ordered rows:
                // the hash join runs them on every core, and only what it refuses is ranked as the probe prints it, on one.
                error.JoinRowsFloat, error.JoinRowsShape, error.JoinPayloadType => break err,
                // The hash join keeps in files what doesn't fit. How much the lookup needs, and so which of its refusals
                // comes first, depends on the thread count; left to stand, these would hide a repeated key at some.
                error.JoinBuildExceedsBudget, error.JoinRowsExceedBudget => break err,
                // An object now bypasses its memoized footer; the parse stands until a fresh open shows it changed.
                error.S3IfMatchRejected => root = null,
                error.AlignedJoinSnapshotChanged => {
                    if (rebound) return error.InputChanged;
                    rebound = true;
                    memo.resetRemote();
                    root = null;
                },
                else => return err,
            }
        };
        // The lookup refuses the join, so the hash join runs it. What that refuses too keeps the lookup's own words.
        const said = diag.*;
        diag.* = .{};
        const own_words = refused == error.JoinKeyType or refused == error.JoinKeyTypeMismatch;
        const opened = sql_join_run.open(req, &memo) catch |err| switch (err) {
            // A table whose files share no type for the key: the lookup named the column.
            error.SchemaMismatch, error.JoinKeyType, error.JoinKeyTypeMismatch, error.JoinIntervalUse, error.JoinBytesUse => if (own_words) null else return err,
            else => return err,
        };
        const joined = opened orelse {
            if (refused == error.JoinRowsFloat and !direct_rows) {
                direct_rows = true;
                diag.* = .{};
                continue;
            }
            diag.* = said;
            return refused;
        };
        defer joined.deinit();
        return exec(caller, joined.bound) catch |err| {
            // Files that widen the key to a type that is none: aggregates find out as they start the join.
            if (err != error.JoinKeyType or !own_words) return err;
            diag.* = said;
            return refused;
        };
    }
}

fn simplifyOuter(open: Open, memo: *frontend.JoinMemo) !?[]const u8 {
    if (std.ascii.findIgnoreCase(open.sql, "left") == null or
        std.ascii.findIgnoreCase(open.sql, "where") == null) return null;
    var report: zpq.core.expr.sql_literals.Report = .{};
    const folded = sql_parser.fold(open.arena, open.sql, &report) catch return null;
    const folded_z = try open.arena.dupeSentinel(u8, folded, 0);
    const parsed = (sql_join.parseRaw(folded_z, open.admit) catch return null) orelse return null;
    defer parsed.deinit();
    const nodes = (sql_join.leftJoinNodes(open.arena, parsed.root, null) catch return null) orelse return null;
    const paths = try open.arena.alloc([]const u8, nodes.len);
    for (nodes, paths) |nd, *p| p.* = sql_join.fromTable(nd).?.path;
    var schemas = open.schemas();
    schemas.restore(memo);
    defer schemas.save(memo);
    defer schemas.deinit();
    const metas = try open.arena.alloc(*const zpq.core.schema.FileMetaData, paths.len);
    if (schemas.local.ctx != null) JoinSchemas.prefetch(&schemas, paths) catch return null;
    for (paths, metas) |path, *m| m.* = JoinSchemas.footer(&schemas, path) catch return null;
    const owners: sql_parser.Owners = .{ .metas = metas };
    if (!(sql_join.simplifyLeftJoins(open.arena, parsed.root, nodes, .{ .paths = paths, .has = sql_parser.Owners.has, .rows = &.{}, .ctx = &owners }, null) catch return null))
        return null;
    const unparsed = try sql_join.toSql(open.arena, parsed, parsed.root);
    return try zpq.core.expr.sql_unnest.restoreMarkers(open.arena, unparsed, report.markers);
}

/// Settle `--limit` against a parsed SQL query's `LIMIT` once, before any plan source or layout is built.
pub fn applyLimit(pq: *sql_parser.ParsedQuery, limit: ?usize) error{BadArgs}!void {
    if (limit != null and pq.result_order.limit != null) {
        frontend.diagnosticPrint("zpq query: --limit conflicts with SQL LIMIT\n", .{});
        return error.BadArgs;
    }
    if (pq.syntax.?.keys != null and limit != null and pq.result_order.limit == null) {
        pq.result_order.limit = @intCast(limit.?);
    }
}

fn bind(open: Open, memo: *frontend.JoinMemo, root: ?[]const u8, direct_rows: bool) !Bound {
    const ctx = open.ctx;
    var schemas = open.schemas();
    schemas.restore(memo);
    defer schemas.save(memo);
    defer schemas.deinit();
    const js: sql_parser.Schemas = .{
        .ctx = &schemas,
        .footer = JoinSchemas.footer,
        .prefetch = JoinSchemas.prefetch,
        .left_anti = !engine_env.envDisables(ctx.env, "ZPQ_LEFT_ANTI"),
        .direct_join_rows = direct_rows,
    };
    var pq = if (open.prebuilt) |plan| plan.* else (try parseJoin(open.arena, open.sql, js, root, open.admit)) orelse
        try sql_parser.parseSqlPlanWith(open.arena, open.sql, open.admit);
    const name = pq.table_name;
    try applyLimit(&pq, open.limit);
    const joins = pq.syntax.?.join != null;
    var mem_table: ?*mem_stage.MemTable = null;
    if (open.staged) |st| if (st.store.get(name)) |tbl| {
        if (joins or open.explain) _ = try st.store.materializeToDisk(ctx.io, name, st.threads) else mem_table = tbl;
    };
    const inputs = if (mem_table != null) try open.arena.dupe([]const u8, &.{name}) else try schemas.listing(name);
    if (inputs.len == 0) {
        frontend.noSqlMatches(name);
        return error.NoMatches;
    }
    const remote = joins and schemas.local.remote_seen;
    return .{
        .pq = pq,
        .plan_source = try meaning_plan.sqlSource(open.arena, pq.syntax.?, pq.result_order),
        .inputs = inputs,
        .mem_table = mem_table,
        .remote_join = schemas.local.remote_seen,
        .remote_footers = if (remote) &memo.remote else null,
        .remote_read_policies = if (remote) &memo.read_policies else null,
    };
}

test "retry_refused_after_publish" {
    // Rows that went to stdout or an embedder's sink are out: the attempt that wrote them is not repeated.
    try std.testing.expect(!mayRetry(.shared, .rows));
    // The same rows into the attempt's own file or buffer are thrown away with it.
    try std.testing.expect(mayRetry(.own, .rows));
    // An aggregate has published nothing when a read fails.
    try std.testing.expect(mayRetry(.shared, .grouped));
    try std.testing.expect(mayRetry(.shared, .scalar));
}
