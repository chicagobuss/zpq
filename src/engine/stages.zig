//! In-engine stage boundary dispatcher and typed rule execution (slice R).
//!
//! Sits immediately above `cte`, `setops`, and `windows` stage runners:
//!   1. Skips ordinary single-stage queries in O(N) with zero allocations (`stage_plan.hasStageSyntax`).
//!   2. Runs bounded AST + footer recognition (`stage_plan.analyze`) on candidate queries.
//!   3. Executes admitted rewrites (including checked NTILE cardinality materialization) directly through `Stager`.
//!   4. Dispatches declined queries and rewritten multi-stage SQL cleanly through `cte`, `setops`, or `windows`.

const std = @import("std");
const build_options = @import("build_options");
const zpq = @import("../zpq.zig");
const nowMonoNs = zpq.clock.monoNs;

const local_fs = zpq.local_fs;
const schema = zpq.core.schema;
const metadata = zpq.core.parquet.metadata;
const schema_tree = zpq.core.parquet.schema_tree;
const column_mod = zpq.core.parquet.column;
const core_memory = zpq.core.memory;
const statistics = zpq.core.parquet.statistics;
const consumer = zpq.core.consumer;
const streaming = zpq.core.writer.streaming;
const filter_eval = zpq.core.filter.eval;
const expr_agg = zpq.core.expr.agg;
const Diag = zpq.core.diag.Diag;

const setops = @import("setops.zig");
const windows = @import("windows.zig");
const cte = @import("cte.zig");
const engine_env = @import("env.zig");
const winEnvValue = zpq.core.system.winEnvValue;

const stage_plan = zpq.core.expr.stage_plan;
const sql_cte = zpq.core.expr.sql_cte;
const sql_columns = zpq.core.expr.sql_columns;
const sql_grouping = zpq.core.expr.sql_grouping;
const sql_items = zpq.core.expr.sql_items;
const sql_parser = zpq.core.expr.sql_parser;
const sql_setops = zpq.core.expr.sql_setops;
const sql_unnest = zpq.core.expr.sql_unnest;
const sql_values = zpq.core.expr.sql_values;
const sql_windows = zpq.core.expr.sql_windows;

pub const Host = struct {
    ctx: *anyopaque,
    run_rewritten: *const fn (ctx: *anyopaque, sql: []const u8, preserve_required_i64: bool) anyerror!void,
    /// Run a single-stage plan a rule built from the parse tree (`stage_plan.Action.bound`).
    run_bound: *const fn (ctx: *anyopaque, plan: *const sql_parser.ParsedQuery) anyerror!void,
    table_columns: *const fn (ctx: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8,
    set_cte_dir: *const fn (ctx: *anyopaque, dir: ?[]const u8) void,
    set_mem_store: *const fn (ctx: *anyopaque, store: ?*zpq.engine.mem_stage.Store) void,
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
    limit: ?usize = null,
    internal_text: bool,
    preserve_required_i64: bool,
    in_stage_rewrite: bool,
    admit: if (build_options.enable_sql) sql_parser.Admit else void,
    stager: setops.Stager,
    host: Host,
    mem_store: ?*zpq.engine.mem_stage.Store = null,
    threads: usize = 1,
};

pub const DispatchOutcome = struct {
    handled: bool,
    query: []const u8,
};

const FooterProvider = struct {
    arena: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    mem_store: ?*zpq.engine.mem_stage.Store = null,

    fn tableMeta(raw: *anyopaque, a: std.mem.Allocator, table_path: []const u8) anyerror!?stage_plan.TableMeta {
        const self: *FooterProvider = @ptrCast(@alignCast(raw));
        if (@import("../core/remote_url.zig").isRemoteUrl(table_path)) return null;
        if (self.mem_store) |st| if (st.get(table_path) != null) return null;
        const matches = zpq.frontend.expandGlob(a, self.io, table_path, self.env, null) catch return null;
        if (matches.len != 1) return null;

        const m = local_fs.mapFile(matches[0]) catch return null;
        defer m.unmap();
        const meta = metadata.open(a, m.bytes) catch return null;
        const tree = schema_tree.SchemaTree.build(a, meta.schema.items) catch return null;

        var cols: std.ArrayList(stage_plan.ColMeta) = .empty;
        for (tree.leaves, 0..) |leaf, ci| {
            if (leaf.path.len != 1 or leaf.max_rep > 0) continue;
            const elem = meta.settledSchema(leaf.path) orelse continue;
            const col_type = try stage_plan.ColType.fromElement(a, elem);
            const non_null = leaf.repetition == .REQUIRED or meta.num_rows == 0 or allGroupsZeroNull(ci, &meta);
            const req_plain_i64 = leaf.type == .INT64 and leaf.repetition == .REQUIRED and
                leaf.logical_type == null and leaf.converted_type == null;

            var has_mm = false;
            var min_v: i64 = std.math.maxInt(i64);
            var max_v: i64 = std.math.minInt(i64);
            if (col_type.isSignedInt()) {
                if (meta.num_rows == 0 or meta.row_groups.items.len == 0) {
                    has_mm = true;
                    min_v = 0;
                    max_v = 0;
                } else {
                    has_mm = true;
                    var any_non_null = false;
                    for (meta.row_groups.items) |*rg| {
                        if (rg.num_rows == 0) continue;
                        const cs = statistics.chunkStats(rg, ci, &meta, .corroborated);
                        if (cs.null_count != null and cs.null_count.? == rg.num_rows) continue;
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
                        any_non_null = true;
                        min_v = @min(min_v, rg_lo);
                        max_v = @max(max_v, rg_hi);
                    }
                    if (has_mm and !any_non_null) {
                        min_v = 0;
                        max_v = 0;
                    }
                }
            }
            try cols.append(a, .{
                .name = try a.dupe(u8, leaf.path[0]),
                .col_type = col_type,
                .non_null = non_null,
                .required = leaf.repetition == .REQUIRED,
                .has_minmax = has_mm,
                .min_i64 = min_v,
                .max_i64 = max_v,
                .required_plain_i64 = req_plain_i64,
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
    if (std.mem.eql(u8, o, "-") or @import("../core/remote_url.zig").isRemoteUrl(o)) return null;
    return std.fs.path.dirname(o) orelse ".";
}

fn emitTrace(env: std.process.Environ, dec: stage_plan.Decision, elapsed_ns: i64) void {
    if (winEnvValue(env, "ZPQ_STAGE_TRACE") == null) return;
    const rule_name: []const u8 = if (dec.rule) |r| @tagName(r) else "none";
    const kind: []const u8 = if (dec.rule != null) "admit" else "decline";
    const rec_us = @divTrunc(elapsed_ns, std.time.ns_per_us);
    zpq.core.remote_url.tracePrint(
        "stage_plan: decision={s} rule={s} reason={s} recognize_us={d}\n",
        .{ kind, rule_name, dec.reason, rec_us },
    );
}

/// The value of a column chunk of one row, or null for NULL.
fn oneValue(comptime T: type, arena: std.mem.Allocator, file: []const u8, meta: *const schema.FileMetaData) !?T {
    const cm = meta.row_groups.items[0].columns.items[0].meta_data orelse return error.ColumnMetaMissing;
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    if (start > file.len or len > file.len - start) return error.MissingChunkBytes;
    const levels = meta.storedLevels(cm.path_in_schema.items);
    const opts = column_mod.chunkOptions(.{}, meta, cm);
    const chunk = file[start..][0..len];
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, cm.codec, levels, arena, opts, null);
    if (cm.type == .FIXED_LEN_BYTE_ARRAY) if (meta.settledSchema(cm.path_in_schema.items)) |e| {
        reader.type_length = @intCast(e.type_length orelse 0);
    };
    const got = try reader.readAll(1);
    if (got.def_levels) |dl| if (dl.len > 0 and dl[0] < levels.max_def) return null;
    if (got.values.len != 1) return error.ShortDecode;
    return got.values[0];
}

fn readScalarI64(arena: std.mem.Allocator, path: []const u8) !i64 {
    const m = try local_fs.mapFile(path);
    defer m.unmap();
    const meta = try metadata.open(arena, m.bytes);
    if (meta.num_rows != 1 or meta.row_groups.items.len != 1 or meta.row_groups.items[0].columns.items.len != 1) {
        return error.UnexpectedResult;
    }
    return (try oneValue(i64, arena, m.bytes, &meta)) orelse error.ShortDecode;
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
    var ledger: core_memory.SharedBudget = .{ .limit = req.max_memory };
    const pair_bytes = std.math.mul(usize, k_usize, 2 * @sizeOf(i64)) catch return error.ExceededMemoryBudget;
    if (pair_bytes > 0) {
        _ = ledger.drawExact(pair_bytes) orelse return error.ExceededMemoryBudget;
    }

    var table_arena = std.heap.ArenaAllocator.init(req.gpa);
    var table_arena_alive = true;
    defer if (table_arena_alive) table_arena.deinit();
    const ta = table_arena.allocator();

    const bkts = try ta.alloc(i64, k_usize);
    const cnts = try ta.alloc(i64, k_usize);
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
        ta,
        fd_sink.sink(),
        &cols,
        @intCast(k_usize),
        .SNAPPY,
        .{},
        .{ .workers = 1 },
    );
    fd_open = false;
    try local_fs.closeChecked(fd);
    table_arena.deinit();
    table_arena_alive = false;

    const outer_sql = try std.fmt.allocPrint(
        req.arena,
        "{s}'{s}'{s}",
        .{ act.outer_sql_prefix, counts_path, act.outer_sql_suffix },
    );
    try req.stager.finish(req.stager.ptr, outer_sql, .user);
}

fn readScalarCutoffLiteral(arena: std.mem.Allocator, path: []const u8) !?[]const u8 {
    const m = try local_fs.mapFile(path);
    defer m.unmap();
    const meta = try metadata.open(arena, m.bytes);
    if (meta.num_rows == 0) return null;
    if (meta.num_rows != 1 or meta.row_groups.items.len != 1 or meta.row_groups.items[0].columns.items.len != 1) {
        return error.UnexpectedResult;
    }
    const cm = meta.row_groups.items[0].columns.items[0].meta_data orelse return error.ColumnMetaMissing;
    switch (cm.type) {
        inline .INT32, .INT64 => |t| {
            const v = try oneValue(if (t == .INT32) i32 else i64, arena, m.bytes, &meta);
            return try std.fmt.allocPrint(arena, "{d}", .{v orelse return error.UnexpectedNullCutoff});
        },
        .BYTE_ARRAY => {
            const text = (try oneValue([]const u8, arena, m.bytes, &meta)) orelse return error.UnexpectedNullCutoff;
            if (std.mem.indexOfScalar(u8, text, 0) != null) return error.UnsupportedCutoffValue;
            return try std.fmt.allocPrint(arena, "'{s}'", .{try std.mem.replaceOwned(u8, arena, text, "'", "''")});
        },
        else => return error.UnsupportedCutoffType,
    }
}

/// False when there is no cutoff, or it cannot be written back as a literal: the query then runs unrewritten, and
/// nothing has reached the output (P2-1).
fn executePrefixCutoffAction(
    req: Request,
    act: @FieldType(stage_plan.Action, "prefix_cutoff"),
) !bool {
    if (req.max_memory == 0) return error.ExceededMemoryBudget;
    const dir = try setops.makeScratchDir(
        req.arena,
        req.io,
        &.{act.cutoff_sql},
        scratchDirHint(req.output),
        ".zpq-prefix-",
        "sql: stage rewrites keep scratch files beside the output; directory name may not contain a quote or *\n",
        req.stager,
    );
    defer std.Io.Dir.cwd().deleteTree(req.io, dir) catch {};

    const cutoff_path = try std.fs.path.join(req.arena, &.{ dir, "cutoff.parquet" });
    try req.stager.stage(req.stager.ptr, act.cutoff_sql, cutoff_path, true);
    // No row before the cutoff leaves nothing to bound: the query runs as written.
    const cutoff_lit = (readScalarCutoffLiteral(req.arena, cutoff_path) catch |err| switch (err) {
        error.UnsupportedCutoffValue => return false,
        else => return err,
    }) orelse return false;

    const sql = try std.mem.concat(req.arena, u8, &.{ act.sql_before, cutoff_lit, act.sql_after });
    try req.host.run_rewritten(req.host.ctx, sql, false);
    return true;
}

/// The value a subquery left in the file at `path`, as a constant of its type.
fn readValue(req: Request, path: []const u8) ![]const u8 {
    const arena = req.arena;
    const m = try local_fs.mapFile(path);
    defer m.unmap();
    const meta = try metadata.open(arena, m.bytes);
    const tree = try schema_tree.SchemaTree.build(arena, meta.schema.items);
    if (tree.leaves.len != 1 or tree.leaves[0].path.len != 1) {
        req.stager.say("sql: a subquery used as a value must give one column\n");
        return error.SubqueryNotSupported;
    }
    if (meta.num_rows > 1) {
        req.stager.say("sql: a subquery used as a value gives more than one row\n");
        return error.SubqueryRows;
    }
    const elem = meta.settledSchema(tree.leaves[0].path) orelse return error.ColumnMetaMissing;
    const ty = try stage_plan.ColType.fromElement(arena, elem);
    const Cell = sql_values.Cell;
    const cell: Cell = if (meta.num_rows == 0) .null else switch (elem.type.?) {
        .BOOLEAN => if (try oneValue(bool, arena, m.bytes, &meta)) |v| .{ .boolean = v } else .null,
        .DOUBLE => if (try oneValue(f64, arena, m.bytes, &meta)) |v| .{ .double = v } else .null,
        // An unsigned column stores its bits in a signed one.
        inline .INT32, .INT64 => |t| int: {
            const v = try oneValue(if (t == .INT32) i32 else i64, arena, m.bytes, &meta) orelse break :int .null;
            break :int .{ .int = if (ty.isUnsignedInt()) @as(if (t == .INT32) u32 else u64, @bitCast(v)) else v };
        },
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => if (try oneValue([]const u8, arena, m.bytes, &meta)) |v|
            if (ty == .decimal) .{ .int = zpq.core.parquet.decimal.flbaToI128(v) } else .{ .text = v }
        else
            .null,
        else => .null,
    };
    return try sql_values.spell(arena, ty, cell) orelse {
        req.stager.say("sql: a subquery gives a value that zpq cannot compare yet: FLOAT, TIME, TIMESTAMP with a\n" ++
            "  time zone or nanoseconds, BLOB or a nested type, NaN, an infinity, text with NUL or a year before 1\n");
        return error.SubqueryNotSupported;
    };
}

/// `err`, or the refusal of a subquery (`text`) that reads the query around it (`outer`): a table only `outer` names,
/// or an unknown column that one of `outer`'s tables has.
fn correlated(req: Request, outer: []const u8, text: []const u8, err: anyerror) anyerror {
    if (err != error.UnknownColumn and err != error.UnsupportedJoin) return err;
    const unknown = if (err == error.UnsupportedJoin or req.diag == null) "" else req.diag.?.unknown.get();
    const own = try sql_values.tables(req.arena, text);
    const name = next: for (try sql_values.tables(req.arena, outer)) |t| {
        const mine = for (own) |o| {
            if (std.ascii.eqlIgnoreCase(o.name, t.name)) break true;
        } else false;
        if (!mine) if (sql_values.qualified(text, t.name) orelse sql_values.qualified(unknown, t.name)) |read|
            break read;
        if (unknown.len == 0) continue;
        const columns = req.host.table_columns(req.host.ctx, req.arena, t.path) catch continue;
        for (columns) |c| if (std.ascii.eqlIgnoreCase(c, metadata.unquoteIdent(unknown))) break :next unknown;
    } else return err;
    req.stager.say(try std.fmt.allocPrint(req.arena, "sql: a subquery that reads a column of the query around it " ++
        "(`{s}`) is not supported yet\n", .{name}));
    return error.SubqueryNotSupported;
}

fn colSchemaElem(
    req: Request,
    arena: std.mem.Allocator,
    table_path: []const u8,
    col_name: []const u8,
    single_file_only: bool,
) ?schema.SchemaElement {
    if (req.mem_store) |st| if (st.get(table_path)) |tbl| {
        for (tbl.names, tbl.elems) |n, elem| {
            if (std.ascii.eqlIgnoreCase(n, col_name)) return elem;
        }
        return null;
    };
    if (@import("../core/remote_url.zig").isRemoteUrl(table_path)) return null;
    const matches = zpq.frontend.expandGlob(arena, req.io, table_path, req.env, null) catch return null;
    if (matches.len == 0 or (single_file_only and matches.len != 1)) return null;
    const m = local_fs.mapFile(matches[0]) catch return null;
    defer m.unmap();
    const meta = metadata.open(arena, m.bytes) catch return null;
    const leaf = metadata.resolveColumn(&meta, col_name) catch return null;
    return metadata.leafSchemaElement(&meta, leaf);
}

fn runUnnest(req: Request, sql: []const u8) !?[]const u8 {
    var scratch_state = std.heap.ArenaAllocator.init(req.gpa);
    defer scratch_state.deinit();
    const KeyCtx = struct {
        req: Request,
        fn keyCompat(
            raw: *anyopaque,
            arena: std.mem.Allocator,
            inner_table: []const u8,
            inner_col: []const u8,
            outer_table: []const u8,
            outer_col: []const u8,
        ) sql_unnest.KeyCompat {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const inner_elem = colSchemaElem(self.req, arena, inner_table, inner_col, false) orelse return .{};
            const outer_elem = colSchemaElem(self.req, arena, outer_table, outer_col, true) orelse return .{};
            const inner_dom = zpq.core.join_lookup.KeyDomain.of(inner_elem) orelse return .{};
            const outer_dom = zpq.core.join_lookup.KeyDomain.of(outer_elem) orelse return .{};
            const in_ok = inner_dom.reads(outer_dom) != null;
            const copy_ok = in_ok and std.meta.eql(inner_dom, outer_dom) and inner_elem.type == outer_elem.type;
            return .{ .in_filter = in_ok, .direct_copy = copy_ok };
        }
        fn columns(raw: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.req.host.table_columns(self.req.host.ctx, arena, table);
        }
    };
    var kctx: KeyCtx = .{ .req = req };
    const tc: sql_unnest.TableColumns = .{
        .ctx = &kctx,
        .columns = KeyCtx.columns,
        .key_compat = KeyCtx.keyCompat,
    };
    return sql_unnest.step(scratch_state.allocator(), req.arena, sql, req.admit, tc) catch |err| switch (err) {
        error.CorrelatedSubqueryNotSupported => {
            req.stager.say("sql: a correlated scalar subquery is supported only in a top-level WHERE comparison with sum, avg, min or max\n");
            return error.SubqueryNotSupported;
        },
        error.CorrelatedNotIn => {
            req.stager.say("sql: a correlated NOT IN subquery is not supported\n");
            return error.SubqueryNotSupported;
        },
        error.SubqueryNotSupported => {
            req.stager.say("sql: this IN (SELECT ...) subquery shape is not supported\n");
            return error.SubqueryNotSupported;
        },
        else => return err,
    };
}

/// Runs each scalar subquery of `sql`, and then `sql` with their values in their places. False where it has none.
fn runValues(req: Request, sql: []const u8) !bool {
    const sites = try sql_values.find(req.arena, sql);
    if (sites.len == 0) return false;
    if (req.explain) {
        req.stager.say("zpq query: --explain is not supported for a query with a subquery used as a value\n");
        return error.BadArgs;
    }
    // The query around them is read before they run, blanked in place so that a message names the place the user wrote.
    const blank = try req.arena.dupe(u8, sql);
    for (sites) |s| {
        if (s.unnamed) {
            req.stager.say("sql: a select item that holds a subquery needs an alias (AS name)\n");
            return error.SelectAliasRequired;
        }
        for (blank[s.start..s.end]) |*ch| if (ch.* != '\n') {
            ch.* = ' ';
        };
        @memcpy(blank[s.start..][0..4], "NULL");
    }
    if (!sql_windows.mentions(blank)) try sql_parser.checkSyntax(req.arena, blank, req.admit);

    const constants = try req.arena.alloc([]const u8, sites.len);
    {
        const dir = try setops.scratchDirPath(req.arena, &.{sql}, scratchDirHint(req.output), ".zpq-value-");
        defer std.Io.Dir.cwd().deleteTree(req.io, dir) catch {};
        // Neither a subquery nor the query around it reads this directory: both keep the user's input options.
        req.host.set_cte_dir(req.host.ctx, dir);
        for (sites, constants, 0..) |s, *constant, i| {
            const text = std.mem.trim(u8, sql[s.start..s.end], " \t\r\n");
            constant.* = for (sites[0..i], constants[0..i]) |before, ran| {
                if (std.mem.eql(u8, text, std.mem.trim(u8, sql[before.start..before.end], " \t\r\n"))) break ran;
            } else ran: {
                const path = try std.fmt.allocPrint(req.arena, "{s}/value{d}.parquet", .{ dir, i });
                req.stager.stage(req.stager.ptr, text, path, true) catch |err| return correlated(req, blank, text, err);
                if (req.mem_store) |store| _ = try store.materializeToDisk(req.io, path, req.threads);
                break :ran try readValue(req, path);
            };
        }
    }
    var out: std.ArrayList(u8) = .empty;
    var at: usize = 0;
    for (sites, constants) |s, constant| {
        try out.print(req.arena, "{s}{s}", .{ sql[at..s.start], constant });
        at = s.end;
    }
    try out.appendSlice(req.arena, sql[at..]);
    const before = sql_values.written;
    sql_values.written = constants;
    defer sql_values.written = before;
    defer req.host.set_cte_dir(req.host.ctx, null);
    try req.stager.finish(req.stager.ptr, out.items, .user);
    return true;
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

/// `text`, a query `sql_items` made of the user's, dispatched in its place: its derived table stages.
fn rewritten(req: Request, text: []const u8) anyerror!DispatchOutcome {
    var next = req;
    next.raw_query = text;
    return dispatch(next);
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
        if (try sql_items.rewrite(req.arena, expanded, req.admit)) |text| return rewritten(req, text);
        return .{ .handled = false, .query = expanded };
    }
    const clean = try sql_parser.stripComments(req.arena, req.raw_query);

    // Attempt guarded algebraic/prefix stage rewrites before staging intermediates, unless disabled or already lowered.
    // `ZPQ_STAGE_REWRITE=0` stages the query as written: the differential oracle the rewrites are fuzzed against.
    const enabled = !engine_env.envDisables(req.env, "ZPQ_STAGE_REWRITE");
    if (hints.stage and enabled and !req.explain and !req.in_stage_rewrite and !req.internal_text) {
        var fp: FooterProvider = .{ .arena = req.arena, .io = req.io, .env = req.env, .mem_store = req.mem_store };
        const prov: stage_plan.SchemaProvider = .{ .ctx = &fp, .table_meta = FooterProvider.tableMeta };
        const t0 = nowMonoNs();
        const dec = stage_plan.analyze(req.arena, clean, prov, req.admit);
        emitTrace(req.env, dec, nowMonoNs() - t0);
        if (dec.action) |act| switch (act) {
            .bound => |plan| {
                try req.host.run_bound(req.host.ctx, plan);
                return .{ .handled = true, .query = clean };
            },
            .rewritten_sql => |rw| {
                try req.host.run_rewritten(req.host.ctx, rw.sql, rw.preserve_required_i64);
                return .{ .handled = true, .query = rw.sql };
            },
            .ntile_cardinality => |nc| {
                var disk_req = req;
                disk_req.stager.mem_store = null;
                disk_req.mem_store = null;
                req.host.set_mem_store(req.host.ctx, null);
                defer req.host.set_mem_store(req.host.ctx, req.mem_store);
                try executeNtileAction(disk_req, nc);
                return .{ .handled = true, .query = clean };
            },
            .prefix_cutoff => |pc| {
                var disk_req = req;
                disk_req.stager.mem_store = null;
                disk_req.mem_store = null;
                req.host.set_mem_store(req.host.ctx, null);
                defer req.host.set_mem_store(req.host.ctx, req.mem_store);
                if (try executePrefixCutoffAction(disk_req, pc)) return .{ .handled = true, .query = clean };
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
        var local_store: ?zpq.engine.mem_stage.Store = if (req.mem_store == null)
            zpq.engine.mem_stage.Store.init(req.gpa, req.max_memory)
        else
            null;
        defer if (local_store) |*s| s.deinit();
        const store_ptr: *zpq.engine.mem_stage.Store = req.mem_store orelse &local_store.?;
        var mem_stager = req.stager;
        mem_stager.mem_store = store_ptr;
        mem_stager.threads = req.threads;
        req.host.set_cte_dir(req.host.ctx, dir);
        defer req.host.set_cte_dir(req.host.ctx, null);
        req.host.set_mem_store(req.host.ctx, store_ptr);
        defer req.host.set_mem_store(req.host.ctx, req.mem_store);
        const pipe = if (engine_env.envDisables(req.env, "ZPQ_GROUP_PIPE")) null else req.admit;
        try cte.run(req.gpa, req.io, plan, dir, mem_stager, pipe, req.limit);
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

    // A set operation's branches come back here one by one.
    if (combination == null) if (try sql_items.rewrite(req.arena, stripped, req.admit)) |text| return rewritten(req, text);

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

    if (combination == null and sets == null) {
        if (try runUnnest(req, stripped)) |text| {
            if (req.explain) {
                req.stager.say("zpq query: --explain is not supported for a query with a correlated or staged subquery\n");
                return error.BadArgs;
            }
            return rewritten(req, text);
        }
    }

    if (combination == null and sets == null and try runValues(req, stripped))
        return .{ .handled = true, .query = expanded };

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
                    var shown: [buf.len]u8 = undefined;
                    req.stager.say(sql_values.asWritten(&shown, msg));
                },
                error.SelectAliasRequired => req.stager.say(
                    "sql: a select item of a window query needs an alias (AS name)\n",
                ),
                else => {},
            }
            return err;
        };
        var local_store: ?zpq.engine.mem_stage.Store = if (req.mem_store == null)
            zpq.engine.mem_stage.Store.init(req.gpa, req.max_memory)
        else
            null;
        defer if (local_store) |*s| s.deinit();
        const store_ptr: *zpq.engine.mem_stage.Store = req.mem_store orelse &local_store.?;
        var mem_stager = req.stager;
        mem_stager.mem_store = store_ptr;
        mem_stager.threads = req.threads;
        req.host.set_mem_store(req.host.ctx, store_ptr);
        defer req.host.set_mem_store(req.host.ctx, req.mem_store);
        try windows.run(req.gpa, req.io, req.env, plan, scratchDirHint(req.output), mem_stager, req.max_memory);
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
        if (req.mem_store) |store| {
            for (compound.leaves) |leaf| try store.materializeAllInSql(req.io, leaf, req.threads);
            if (compound.tail.len > 0) try store.materializeAllInSql(req.io, compound.tail, req.threads);
        }
        // Set operations read staged branch footers and rename/combine scratch Parquet files directly on disk.
        var disk_stager = req.stager;
        disk_stager.mem_store = null;
        req.host.set_mem_store(req.host.ctx, null);
        defer req.host.set_mem_store(req.host.ctx, req.mem_store);
        try setops.runWith(
            req.gpa,
            req.io,
            compound,
            scratchDirHint(req.output),
            disk_stager,
            .{ .preserve_required_i64 = req.preserve_required_i64 },
        );
        return .{ .handled = true, .query = expanded };
    }

    return .{ .handled = false, .query = expanded };
}

fn expandColumns(req: Request, clean: []const u8) ![]const u8 {
    const cols_schema: sql_columns.Schema = .{ .ctx = req.host.ctx, .names = req.host.table_columns };
    const expanded = sql_columns.expand(req.arena, clean, cols_schema) catch |err| {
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
    return sql_columns.expandStarOrder(req.arena, expanded, cols_schema);
}
