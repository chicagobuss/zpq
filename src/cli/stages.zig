//! In-engine stage boundary dispatcher and typed rule execution (slice R).
//!
//! Sits immediately above `cte`, `setops`, and `windows` stage runners:
//!   1. Skips ordinary single-stage queries in O(N) with zero allocations (`stage_plan.hasStageSyntax`).
//!   2. Runs bounded AST + footer recognition (`stage_plan.analyze`) on candidate queries.
//!   3. Executes admitted rewrites (including checked NTILE cardinality materialization) directly through `Stager`.
//!   4. Dispatches declined queries and rewritten multi-stage SQL cleanly through `cte`, `setops`, or `windows`.

const std = @import("std");
const build_options = @import("build_options");
const zpq = @import("zpq");
const nowMonoNs = zpq.clock.monoNs;

const local_fs = zpq.local_fs;
const schema = zpq.core.schema;
const metadata = zpq.core.parquet.metadata;
const schema_tree = zpq.core.parquet.schema_tree;
const column_mod = zpq.core.parquet.column;
const decimal_mod = zpq.core.parquet.decimal;
const statistics = zpq.core.parquet.statistics;
const consumer = zpq.core.consumer;
const streaming = zpq.core.writer.streaming;
const filter_eval = zpq.core.filter.eval;
const expr_agg = zpq.core.expr.agg;
const Diag = zpq.core.diag.Diag;

const setops = @import("setops.zig");
const windows = @import("windows.zig");
const cte = @import("cte.zig");

const stage_plan = zpq.core.expr.stage_plan;
const sql_cte = zpq.core.expr.sql_cte;
const sql_columns = zpq.core.expr.sql_columns;
const sql_grouping = zpq.core.expr.sql_grouping;
const sql_parser = zpq.core.expr.sql_parser;
const sql_setops = zpq.core.expr.sql_setops;
const sql_windows = zpq.core.expr.sql_windows;

pub const Host = struct {
    ctx: *anyopaque,
    run_rewritten: *const fn (ctx: *anyopaque, sql: []const u8, preserve_required_i64: bool) anyerror!void,
    table_columns: *const fn (ctx: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8,
    set_cte_dir: *const fn (ctx: *anyopaque, dir: ?[]const u8) void,
};

pub const Request = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    diag: ?*Diag,
    arena: std.mem.Allocator,
    raw_query: []const u8,
    output: ?[]const u8,
    explain: bool,
    max_memory: usize,
    internal_text: bool,
    preserve_required_i64: bool,
    in_stage_rewrite: bool,
    admit: if (build_options.enable_sql) sql_parser.Admit else void,
    stager: setops.Stager,
    host: Host,
};

pub const DispatchOutcome = struct {
    handled: bool,
    query: []const u8,
};

const FooterProvider = struct {
    arena: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,

    fn tableMeta(raw: *anyopaque, a: std.mem.Allocator, table_path: []const u8) anyerror!?stage_plan.TableMeta {
        const self: *FooterProvider = @ptrCast(@alignCast(raw));
        if (std.mem.startsWith(u8, table_path, "s3://")) return null;
        const matches = zpq.frontend.expandGlob(a, self.io, table_path, self.env, null) catch return null;
        if (matches.len != 1) return null;

        const m = local_fs.mapFile(matches[0]) catch return null;
        defer m.unmap();
        const meta = metadata.open(a, m.bytes) catch return null;
        const tree = schema_tree.SchemaTree.build(a, meta.schema.items) catch return null;

        var cols: std.ArrayList(stage_plan.ColMeta) = .empty;
        for (tree.leaves, 0..) |leaf, ci| {
            if (leaf.path.len != 1 or leaf.max_rep > 0) continue;
            const elem = meta.getColumnSchema(leaf.path) orelse continue;
            const kind = classifyLeaf(leaf, elem);
            const non_null = leaf.repetition == .REQUIRED or meta.num_rows == 0 or allGroupsZeroNull(ci, &meta);

            var has_mm = false;
            var min_v: i64 = std.math.maxInt(i64);
            var max_v: i64 = std.math.minInt(i64);
            if (kind == .int) {
                if (meta.num_rows == 0 or meta.row_groups.items.len == 0) {
                    has_mm = true;
                    min_v = 0;
                    max_v = 0;
                } else {
                    has_mm = true;
                    for (meta.row_groups.items) |*rg| {
                        const cs = statistics.chunkStats(rg, ci, &meta, .corroborated);
                        if (!statistics.boundsReadable(rg, ci, &meta) or cs.bounds == null) {
                            has_mm = false;
                            break;
                        }
                        const b = cs.bounds.?;
                        const rg_lo = decodeSignedIntStat(elem.type.?, b.min) orelse {
                            has_mm = false;
                            break;
                        };
                        const rg_hi = decodeSignedIntStat(elem.type.?, b.max) orelse {
                            has_mm = false;
                            break;
                        };
                        min_v = @min(min_v, rg_lo);
                        max_v = @max(max_v, rg_hi);
                    }
                }
            }
            try cols.append(a, .{
                .name = try a.dupe(u8, leaf.path[0]),
                .kind = kind,
                .non_null = non_null,
                .has_minmax = has_mm,
                .min_i64 = min_v,
                .max_i64 = max_v,
            });
        }
        return .{ .num_rows = meta.num_rows, .cols = cols.items };
    }
};

fn allGroupsZeroNull(ci: usize, meta: *const schema.FileMetaData) bool {
    if (meta.num_rows == 0 or meta.row_groups.items.len == 0) return true;
    for (meta.row_groups.items) |*rg| {
        if (rg.num_rows == 0) continue;
        const cs = statistics.chunkStats(rg, ci, meta, .corroborated);
        if ((cs.null_count orelse return false) != 0) return false;
    }
    return true;
}

fn decodeSignedIntStat(phys: schema.Type, bytes: []const u8) ?i64 {
    return switch (phys) {
        .INT32 => if (bytes.len == 4) @as(i64, std.mem.readInt(i32, bytes[0..4], .little)) else null,
        .INT64 => if (bytes.len == 8) std.mem.readInt(i64, bytes[0..8], .little) else null,
        else => null,
    };
}

fn classifyLeaf(leaf: schema_tree.PrimitiveNode, elem: schema.SchemaElement) stage_plan.ColKind {
    if (decimal_mod.kindFromSchema(&elem) != null) return .decimal;
    if (schema.isFloat16(elem) or leaf.type == .FLOAT or leaf.type == .DOUBLE) return .float;
    if (leaf.type == .BOOLEAN) return .bool;
    if (leaf.logical_type) |lt| switch (lt) {
        .STRING => return .string,
        .INTEGER => |it| return if (it.isSigned and (leaf.type == .INT32 or leaf.type == .INT64)) .int else .other,
        else => return .other,
    };
    if (leaf.converted_type) |ct| switch (ct) {
        .UTF8 => return .string,
        .INT_8, .INT_16, .INT_32, .INT_64 => return .int,
        else => return .other,
    };
    return switch (leaf.type) {
        .INT32, .INT64 => .int,
        .BYTE_ARRAY => .string,
        else => .other,
    };
}

const FdSink = struct {
    fd: local_fs.fd_t,

    fn sink(self: *FdSink) streaming.Sink {
        return .{ .ctx = self, .write_fn = writeBytes };
    }

    fn writeBytes(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *FdSink = @ptrCast(@alignCast(ctx));
        try local_fs.writeAll(self.fd, bytes);
    }
};

fn scratchDirHint(output: ?[]const u8) ?[]const u8 {
    const o = output orelse return null;
    if (std.mem.eql(u8, o, "-") or std.mem.startsWith(u8, o, "s3://")) return null;
    return std.fs.path.dirname(o) orelse ".";
}

fn emitTrace(dec: stage_plan.Decision, elapsed_ns: i64) void {
    if (std.c.getenv("ZPQ_STAGE_TRACE") == null) return;
    const rule_name: []const u8 = if (dec.rule) |r| @tagName(r) else "none";
    const kind: []const u8 = if (dec.rule != null) "admit" else "decline";
    const rec_us = @divTrunc(elapsed_ns, std.time.ns_per_us);
    std.debug.print(
        "stage_plan: decision={s} rule={s} reason={s} recognize_us={d}\n",
        .{ kind, rule_name, dec.reason, rec_us },
    );
}

fn readScalarI64(arena: std.mem.Allocator, path: []const u8) !i64 {
    const m = try local_fs.mapFile(path);
    defer m.unmap();
    const meta = try metadata.open(arena, m.bytes);
    if (meta.num_rows != 1 or meta.row_groups.items.len != 1 or meta.row_groups.items[0].columns.items.len != 1) {
        return error.UnexpectedResult;
    }
    const rg = &meta.row_groups.items[0];
    const cm = rg.columns.items[0].meta_data orelse return error.ColumnMetaMissing;
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    if (start > m.bytes.len or len > m.bytes.len - start) return error.MissingChunkBytes;
    const chunk = m.bytes[start..][0..len];
    const levels = meta.getColumnLevels(cm.path_in_schema.items);
    const opts = column_mod.chunkOptions(.{}, &meta, cm);
    var reader = column_mod.ColumnChunkReader(i64).initWithOptions(chunk, cm.codec, levels, arena, opts, null);
    const got = try reader.readAll(1);
    if (got.values.len != 1) return error.ShortDecode;
    return got.values[0];
}

fn executeNtileAction(
    req: Request,
    act: @FieldType(stage_plan.Action, "ntile_cardinality"),
) !void {
    const dir = try setops.makeScratchDir(
        req.arena,
        req.io,
        &.{act.count_sql},
        scratchDirHint(req.output),
        ".zpq-ntile-",
        "sql: stage rewrites keep scratch files beside the output; directory name may not contain a quote or *\n",
        req.stager,
    );
    defer std.Io.Dir.cwd().deleteTree(req.io, dir) catch {};

    const n_path = try std.fs.path.join(req.arena, &.{ dir, "n.parquet" });
    try req.stager.stage(req.stager.ptr, act.count_sql, n_path, true);
    const total_rows = try readScalarI64(req.arena, n_path);

    const k_usize: usize = if (total_rows <= 0) 0 else @intCast(@min(total_rows, @as(i64, act.buckets)));
    const bkts = try req.arena.alloc(i64, k_usize);
    const cnts = try req.arena.alloc(i64, k_usize);
    for (0..k_usize) |i| {
        const bkt_1: u32 = @intCast(i + 1);
        bkts[i] = @intCast(bkt_1);
        cnts[i] = try stage_plan.ntileBucketCount(total_rows, act.buckets, bkt_1);
    }

    const counts_path = try std.fs.path.join(req.arena, &.{ dir, "counts.parquet" });
    const fd = try local_fs.createNewFile(counts_path);
    var fd_open = true;
    defer if (fd_open) local_fs.close(fd);
    var fd_sink: FdSink = .{ .fd = fd };

    // Preserve untouched NTILE schema: bucket key is OPTIONAL (GROUP BY key), COUNT(*) is REQUIRED (INT64 non-null).
    const cols = [_]expr_agg.OutputCol{
        .{
            .name = "__zpq_bkt",
            .col = .{ .i64 = .{ .values = bkts, .def_levels = null, .max_def = 1, .has_nulls = false } },
            .parquet_type = .INT64,
            .nullable = true,
        },
        .{
            .name = "__zpq_cnt",
            .col = .{ .i64 = .{ .values = cnts, .max_def = 0 } },
            .parquet_type = .INT64,
            .nullable = false,
        },
    };
    _ = try consumer.writeAggregateRows(
        req.arena,
        fd_sink.sink(),
        &cols,
        @intCast(k_usize),
        .SNAPPY,
        .{},
        .{ .workers = 1 },
    );
    fd_open = false;
    try local_fs.closeChecked(fd);

    const outer_sql = try std.fmt.allocPrint(
        req.arena,
        "{s}'{s}'{s}",
        .{ act.outer_sql_prefix, counts_path, act.outer_sql_suffix },
    );
    try req.stager.finish(req.stager.ptr, outer_sql, .user);
}

fn planCte(arena: std.mem.Allocator, sql: []const u8, dir: []const u8, stager: setops.Stager) !?sql_cte.Plan {
    return sql_cte.plan(arena, sql, dir) catch |err| {
        switch (err) {
            error.CteRecursive => stager.say("sql: WITH RECURSIVE is not supported\n"),
            error.CteDuplicate => stager.say("sql: two CTEs of one WITH have the same name\n"),
            error.CteCircular => stager.say(
                "sql: a CTE reads itself; only WITH RECURSIVE may, which is not supported\n",
            ),
            error.LateralNotSupported => stager.say(
                "sql: LATERAL (a subquery in FROM that reads the tables beside it) is not supported\n",
            ),
            error.SqlParseError => stager.say("sql: a WITH list or a subquery's alias in FROM does not parse\n"),
            error.QueryTooDeep => {
                var buf: [256]u8 = undefined;
                const msg = std.fmt.bufPrint(
                    &buf,
                    "sql: CTEs, subqueries in FROM and parentheses nest deeper than zpq reads: " ++
                        "{d} levels, or what this thread's stack holds\n",
                    .{sql_setops.max_nesting},
                ) catch "";
                stager.say(msg);
            },
            error.OutOfMemory => {},
        }
        return err;
    };
}

fn preflight(arena: std.mem.Allocator, admit: sql_parser.Admit, texts: []const []const u8) !void {
    for (texts) |text| try sql_parser.admitText(arena, text, admit);
}

/// Entry point for stage recognition and multi-stage SQL dispatch.
/// Returns `{ .handled = true }` if execution completed through stage runners; otherwise returns
/// `{ .handled = false, .query = clean_or_expanded_sql }` with zero heap work for single-stage queries.
pub fn dispatch(req: Request) !DispatchOutcome {
    if (comptime !build_options.enable_sql) {
        return .{ .handled = false, .query = req.raw_query };
    }
    const hints = stage_plan.scanSyntaxHints(req.raw_query);
    if (!hints.stage and !hints.grouping) {
        const clean_fast = try sql_parser.stripComments(req.arena, req.raw_query);
        const expanded = try expandColumns(req, clean_fast);
        return .{ .handled = false, .query = expanded };
    }
    const clean = try sql_parser.stripComments(req.arena, req.raw_query);

    // Attempt guarded algebraic/prefix stage rewrites before staging intermediates, unless disabled or already lowered.
    const rewrite_off = std.c.getenv("ZPQ_STAGE_REWRITE");
    const enabled = rewrite_off == null or !std.mem.eql(u8, std.mem.span(rewrite_off.?), "0");
    if (hints.stage and enabled and !req.explain and !req.in_stage_rewrite and !req.internal_text) {
        var fp: FooterProvider = .{ .arena = req.arena, .io = req.io, .env = req.env };
        const prov: stage_plan.SchemaProvider = .{ .ctx = &fp, .table_meta = FooterProvider.tableMeta };
        const t0 = nowMonoNs();
        const dec = stage_plan.analyze(req.arena, clean, prov, req.admit);
        emitTrace(dec, nowMonoNs() - t0);
        if (dec.action) |act| switch (act) {
            .rewritten_sql => |rw| {
                try req.host.run_rewritten(req.host.ctx, rw.sql, rw.preserve_required_i64);
                return .{ .handled = true, .query = rw.sql };
            },
            .ntile_cardinality => |nc| {
                if (req.diag) |d| d.execution_started = true;
                try executeNtileAction(req, nc);
                return .{ .handled = true, .query = clean };
            },
        };
    }

    // CTEs and derived tables stage first if present.
    if (try planCte(req.arena, clean, "", req.stager) != null) {
        if (req.explain) {
            req.stager.say("zpq query: --explain is not supported for a query with CTEs or subqueries in FROM\n");
            return error.BadArgs;
        }
        const dir = try cte.scratchDir(req.arena, clean, scratchDirHint(req.output));
        const plan = (try planCte(req.arena, clean, dir, req.stager)).?;
        var texts: std.ArrayList([]const u8) = .empty;
        for (plan.stages) |st| try texts.append(req.arena, st.sql);
        try texts.append(req.arena, plan.sql);
        try preflight(req.arena, req.admit, texts.items);
        req.host.set_cte_dir(req.host.ctx, dir);
        defer req.host.set_cte_dir(req.host.ctx, null);
        try cte.run(req.gpa, req.io, plan, dir, req.stager);
        return .{ .handled = true, .query = clean };
    }

    const expanded = try expandColumns(req, clean);
    const stripped = try sql_parser.stripComments(req.arena, expanded);

    const combination = sql_setops.split(req.arena, stripped) catch |err| {
        switch (err) {
            error.SetOperationAll => req.stager.say("sql: INTERSECT ALL and EXCEPT ALL are not supported yet\n"),
            error.SetOperationByName => req.stager.say("sql: UNION BY NAME is not supported yet\n"),
            error.SetOperationOrder => req.stager.say(
                "sql: an ORDER BY, LIMIT or OFFSET before a set operator needs the SELECT in parentheses\n",
            ),
            error.SetOperationNesting => req.stager.say(
                "sql: a parenthesized set operation with its own ORDER BY, LIMIT or OFFSET is not supported yet\n",
            ),
            error.QueryTooDeep => {
                var buf: [200]u8 = undefined;
                const msg = std.fmt.bufPrint(
                    &buf,
                    "sql: parenthesized set operations nest deeper than zpq reads: more than {d} levels\n",
                    .{sql_setops.max_nesting},
                ) catch "";
                req.stager.say(msg);
            },
            else => {},
        }
        return err;
    };

    const sets = if (combination != null) null else sql_grouping.expand(req.arena, stripped) catch |err| {
        switch (err) {
            error.GroupingSetsKey => req.stager.say(
                "sql: a grouping key that a grouping set leaves out must be a column\n",
            ),
            error.GroupingSetsDistinct => req.stager.say(
                "sql: SELECT DISTINCT with ROLLUP, CUBE or GROUPING SETS is not supported yet\n",
            ),
            error.GroupingSetsNesting => req.stager.say(
                "sql: ROLLUP or CUBE inside GROUPING SETS is not supported yet\n",
            ),
            error.GroupingSetsGrouping => req.stager.say(
                "sql: GROUPING is supported as a select item of its own, " ++
                    "of grouping keys written as they are in the GROUP BY\n",
            ),
            error.GroupingSetsTooMany => {
                var buf: [200]u8 = undefined;
                const msg = std.fmt.bufPrint(
                    &buf,
                    "sql: ROLLUP, CUBE and GROUPING SETS make at most {d} grouping sets\n",
                    .{sql_grouping.max_sets},
                ) catch "";
                req.stager.say(msg);
            },
            error.GroupingSetsQualify => req.stager.say(
                "sql: QUALIFY with ROLLUP, CUBE or GROUPING SETS is not supported\n",
            ),
            else => {},
        }
        return err;
    };

    if (combination == null and sets == null and sql_windows.mentions(stripped)) {
        if (req.explain) {
            req.stager.say("zpq query: --explain is not supported for a query with window functions\n");
            return error.BadArgs;
        }
        const starred = sql_columns.expandStars(
            req.arena,
            stripped,
            .{ .ctx = req.host.ctx, .names = req.host.table_columns },
        ) catch |err| {
            switch (err) {
                error.ColumnsNotSupported => req.stager.say(
                    "sql: SELECT * with a window function needs one local table\n",
                ),
                error.ColumnsExcludeMissing => req.stager.say("sql: a column in the EXCLUDE list of * is not found\n"),
                else => {},
            }
            return err;
        };
        const text = (try sql_parser.parserText(req.arena, starred)) orelse {
            req.stager.say("sql: window functions are not supported with typed literals, ILIKE or GROUP BY ALL yet\n");
            return error.WindowNotSupported;
        };
        var why: sql_windows.Refusal = .{};
        const plan = sql_windows.buildWith(
            req.arena,
            text,
            &why,
            sql_columns.tableColumns(req.arena, starred, .{ .ctx = req.host.ctx, .names = req.host.table_columns }),
            req.admit,
        ) catch |err| {
            switch (err) {
                error.WindowNotSupported => {
                    var buf: [440]u8 = undefined;
                    const msg = std.fmt.bufPrint(&buf, "sql: {s}\n", .{why.text()}) catch "";
                    req.stager.say(msg);
                },
                error.SelectAliasRequired => req.stager.say(
                    "sql: a select item of a window query needs an alias (AS name)\n",
                ),
                else => {},
            }
            return err;
        };
        try windows.run(req.gpa, req.io, plan, scratchDirHint(req.output), req.stager, req.max_memory);
        return .{ .handled = true, .query = expanded };
    }

    if (combination orelse sets) |compound| {
        if (req.explain) {
            req.stager.say("zpq query: --explain is not supported for a set operation\n");
            return error.BadArgs;
        }
        var texts: std.ArrayList([]const u8) = .empty;
        try texts.appendSlice(req.arena, compound.leaves);
        if (compound.tail.len > 0) try texts.append(
            req.arena,
            try std.fmt.allocPrint(req.arena, "SELECT 1 FROM 't' {s}", .{compound.tail}),
        );
        try preflight(req.arena, req.admit, texts.items);
        try setops.runWith(
            req.gpa,
            req.io,
            compound,
            scratchDirHint(req.output),
            req.stager,
            .{ .preserve_required_i64 = req.preserve_required_i64 },
        );
        return .{ .handled = true, .query = expanded };
    }

    return .{ .handled = false, .query = expanded };
}

fn expandColumns(req: Request, clean: []const u8) ![]const u8 {
    return sql_columns.expand(req.arena, clean, .{ .ctx = req.host.ctx, .names = req.host.table_columns }) catch |err| {
        switch (err) {
            error.ColumnsNotSupported => req.stager.say(
                "sql: COLUMNS(...) is supported as select items over one local table, " ++
                    "a regular expression or * [EXCLUDE (...)] (not REPLACE or RENAME), once in an item\n",
            ),
            error.ColumnsNoMatch => req.stager.say("sql: no column matches COLUMNS(...)\n"),
            error.ColumnsExcludeMissing => req.stager.say(
                "sql: a column in the EXCLUDE list of COLUMNS(...) is not found\n",
            ),
            else => {},
        }
        return err;
    };
}
