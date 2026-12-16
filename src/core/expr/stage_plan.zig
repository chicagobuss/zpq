//! Bound, typed stage-boundary planner for multi-stage SQL queries (slice R: rules 1-7).
//!
//! Operates directly above the `cte`, `setops`, and `windows` runners in `src/engine/stages.zig`:
//!   1. `scanSyntaxHints` runs in O(N) with zero heap allocations so ordinary single-stage
//!      queries bypass stage parsing and planning completely.
//!   2. Candidate stage queries are parsed with `liteparser_c` (diagnostics muted) and bound
//!      against Parquet footer metadata into resolved relations, ordinals, `ColType`s,
//!      canonical `TypedLit` values, logical (unquoted) identifiers, and `BoundExpr` nodes.
//!   3. Bounded ordered rule passes inspect bound nodes, then rewrite a clone of the user's parse tree: a
//!      single-stage result is planned from it (`Action.bound`), any other is printed by `lp_ast_to_sql`.
//!   4. Unbound columns, bad qualifiers, mixed tag types, wide/unbounded SUM overflow risks,
//!      unsupported clauses, or float SUM/AVG windows decline stage rewrites cleanly before
//!      executing through the normal native path.

const std = @import("std");
const c = @import("liteparser_c");
const sql_parser = @import("sql_parser.zig");
const sql_setops = @import("sql_setops.zig");
const sql_windows = @import("sql_windows.zig");
const sql_names = @import("sql_names.zig");
const sql_join = @import("sql_join.zig");
const expr_parser = @import("parser.zig");
const pq_schema = @import("../schema.zig");
const decimal = @import("../parquet/decimal.zig");
const stack_guard = @import("../stack_guard.zig");

pub const RelationId = u16;
pub const ColOrdinal = u16;

pub const IntWidth = enum { i8, i16, i32, i64, u8, u16, u32, u64 };

pub const ColType = union(enum) {
    int: IntWidth,
    decimal: struct { precision: i32, scale: i32 },
    float16,
    float32,
    float64,
    string,
    bool_,
    date,
    timestamp: struct { unit: u8, utc: bool },
    time: struct { unit: u8, utc: bool },
    other: []const u8,
    unknown,

    pub fn isFloat(self: ColType) bool {
        return self == .float16 or self == .float32 or self == .float64;
    }

    pub fn isSignedInt(self: ColType) bool {
        return switch (self) {
            .int => |w| w == .i8 or w == .i16 or w == .i32 or w == .i64,
            else => false,
        };
    }

    pub fn isUnsignedInt(self: ColType) bool {
        return switch (self) {
            .int => |w| w == .u8 or w == .u16 or w == .u32 or w == .u64,
            else => false,
        };
    }

    pub fn eql(a: ColType, b: ColType) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .int => |w| w == b.int,
            .decimal => |d| d.precision == b.decimal.precision and d.scale == b.decimal.scale,
            .timestamp => |t| t.unit == b.timestamp.unit and t.utc == b.timestamp.utc,
            .time => |t| t.unit == b.time.unit and t.utc == b.time.utc,
            .other => |s| std.mem.eql(u8, s, b.other),
            else => true,
        };
    }

    /// Canonical leaf type for a Parquet schema element under Parquet 2.14.0 compatibility rules.
    /// Legacy `ConvertedType` annotations map through `SchemaElement.effectiveLogicalType` so
    /// v1 (`ConvertedType`-only) and v2 (`LogicalType`) writers classify equivalent columns alike,
    /// while keeping UTC-adjusted legacy TIME/TIMESTAMP distinct from local (`isAdjustedToUTC=false`).
    pub fn fromElement(a: std.mem.Allocator, elem: pq_schema.SchemaElement) !ColType {
        const phys = elem.type orelse return .unknown;
        if (decimal.kindFromSchema(&elem)) |dk| {
            return .{ .decimal = .{ .precision = dk.precision, .scale = dk.scale } };
        }
        if (pq_schema.isFloat16(elem)) return .float16;
        if (elem.effectiveLogicalType()) |lt| return switch (lt) {
            .STRING => if (phys == .BYTE_ARRAY) .string else .{ .other = try opaqueSignature(a, elem) },
            .DATE => if (phys == .INT32) .date else .{ .other = try opaqueSignature(a, elem) },
            .TIMESTAMP => |ts| if (phys == .INT64) .{
                .timestamp = .{ .unit = timeUnitCode(ts.unit), .utc = ts.isAdjustedToUTC },
            } else .{ .other = try opaqueSignature(a, elem) },
            .TIME => |tm| if ((tm.unit == .MILLIS and phys == .INT32) or (tm.unit != .MILLIS and phys == .INT64)) .{
                .time = .{ .unit = timeUnitCode(tm.unit), .utc = tm.isAdjustedToUTC },
            } else .{ .other = try opaqueSignature(a, elem) },
            .INTEGER => |it| if (intWidthForElement(phys, it)) |w| .{ .int = w } else .{ .other = try opaqueSignature(a, elem) },
            .UNKNOWN => .{ .other = try opaqueSignature(a, elem) },
            else => .{ .other = try canonicalOther(a, elem, @tagName(lt)) },
        };
        if (elem.converted_type) |ct| return .{ .other = try canonicalOther(a, elem, @tagName(ct)) };
        return switch (phys) {
            .INT32 => .{ .int = .i32 },
            .INT64 => .{ .int = .i64 },
            .FLOAT => .float32,
            .DOUBLE => .float64,
            .BOOLEAN => .bool_,
            .BYTE_ARRAY => .{ .other = "BYTE_ARRAY" },
            else => .{ .other = try canonicalOther(a, elem, "") },
        };
    }
};

pub fn timeUnitName(unit: u8) []const u8 {
    return switch (unit) {
        0 => "MILLIS",
        1 => "MICROS",
        2 => "NANOS",
        else => "UNKNOWN",
    };
}

fn timeUnitCode(unit: pq_schema.TimeUnit) u8 {
    return switch (unit) {
        .MILLIS => 0,
        .MICROS => 1,
        .NANOS => 2,
    };
}

fn intWidthForElement(phys: pq_schema.Type, it: pq_schema.IntType) ?IntWidth {
    return switch (it.bitWidth) {
        8 => if (phys == .INT32) (if (it.isSigned) .i8 else .u8) else null,
        16 => if (phys == .INT32) (if (it.isSigned) .i16 else .u16) else null,
        32 => if (phys == .INT32) (if (it.isSigned) .i32 else .u32) else null,
        64 => if (phys == .INT64) (if (it.isSigned) .i64 else .u64) else null,
        else => null,
    };
}

fn canonicalOther(a: std.mem.Allocator, elem: pq_schema.SchemaElement, tag: []const u8) ![]const u8 {
    const phys = @tagName(elem.type.?);
    if (elem.type.? == .FIXED_LEN_BYTE_ARRAY) {
        return std.fmt.allocPrint(a, "{s}({d})/{s}", .{ phys, elem.type_length orelse 0, tag });
    }
    return std.fmt.allocPrint(a, "{s}/{s}", .{ phys, tag });
}

fn opaqueSignature(a: std.mem.Allocator, elem: pq_schema.SchemaElement) ![]const u8 {
    const phys = @tagName(elem.type.?);
    const lt = if (elem.logical_type) |l| @tagName(l) else "";
    const ct = if (elem.converted_type) |c_| @tagName(c_) else "";
    if (elem.logical_type_raw.len > 0) {
        return std.fmt.allocPrint(a, "{s}({?d})/{s}/{s}/raw:{x}", .{ phys, elem.type_length, lt, ct, elem.logical_type_raw });
    }
    return std.fmt.allocPrint(a, "{s}({?d})/{s}/{s}", .{ phys, elem.type_length, lt, ct });
}

pub const ColMeta = struct {
    name: []const u8,
    col_type: ColType,
    non_null: bool,
    /// The column is REQUIRED in the file (`non_null` may also be proved from statistics).
    required: bool = false,
    has_minmax: bool = false,
    min_i64: i64 = 0,
    max_i64: i64 = 0,
    /// True only when underlying Parquet schema is plain INT64 REQUIRED (no logical type).
    required_plain_i64: bool = false,
};

pub const TableMeta = struct {
    num_rows: i64,
    cols: []const ColMeta,

    pub fn findCol(self: TableMeta, name: []const u8) ?usize {
        for (self.cols, 0..) |col, idx| {
            if (std.mem.eql(u8, col.name, name)) return idx;
        }
        return null;
    }

    pub fn hasColIgnoreCase(self: TableMeta, name: []const u8) bool {
        for (self.cols) |col| {
            if (std.ascii.eqlIgnoreCase(col.name, name)) return true;
        }
        return false;
    }
};

pub const SchemaProvider = struct {
    ctx: *anyopaque,
    table_meta: *const fn (ctx: *anyopaque, arena: std.mem.Allocator, path: []const u8) anyerror!?TableMeta,

    pub fn get(self: SchemaProvider, arena: std.mem.Allocator, path: []const u8) ?TableMeta {
        return self.table_meta(self.ctx, arena, path) catch null;
    }
};

pub const RuleKind = enum {
    window_partition_constant_predicate_pushdown,
    disjoint_tagged_union_partial_agg,
    window_order_prefix_bound,
    count_only_single_partition_ntile,
    count_distinct_fold,
    inline_projection_derived_table,
    grouped_projection,
    group_key_predicate_pushdown,
};

pub const Action = union(enum) {
    /// A single-stage query planned from the user's own parse nodes (`sql_parser.planBoundSelect`): it runs as parsed,
    /// with no SQL text printed and read back.
    bound: *const sql_parser.ParsedQuery,
    rewritten_sql: struct {
        sql: []const u8,
        /// Rule 2 lowers GROUP BY COUNT(*) into a row UNION ALL; keep INT64 REQUIRED through setops.
        preserve_required_i64: bool = false,
    },
    ntile_cardinality: struct {
        count_sql: []const u8,
        buckets: u32,
        /// The outer query over the counts table, whose quoted path goes between these.
        outer_sql_prefix: []const u8,
        outer_sql_suffix: []const u8,
    },
    prefix_cutoff: struct {
        cutoff_sql: []const u8,
        /// The query, filtered to its prefix: the cutoff's literal goes between these.
        sql_before: []const u8,
        sql_after: []const u8,
    },
};

pub const Decision = struct {
    rule: ?RuleKind = null,
    reason: []const u8,
    action: ?Action = null,
};

pub const SyntaxHints = struct {
    stage: bool = false,
    grouping: bool = false,
};

/// Fast zero-allocation prefilter. Scans outside quotes and comments for tokens that can form CTEs,
/// derived tables, set operations, window calls (`stage`), or ROLLUP/CUBE/GROUPING SETS (`grouping`).
pub fn scanSyntaxHints(sql: []const u8) SyntaxHints {
    var hints: SyntaxHints = .{};
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (ch == '\'' or ch == '"') {
            i = sql_setops.quotedEnd(sql, i);
            continue;
        }
        if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            const nl = std.mem.indexOfScalarPos(u8, sql, i + 2, '\n') orelse return hints;
            i = nl + 1;
            continue;
        }
        if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            const end = std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse return hints;
            i = end + 2;
            continue;
        }
        if (ch == '(') {
            var j = i + 1;
            while (j < sql.len and (std.ascii.isWhitespace(sql[j]) or sql[j] == '(')) j += 1;
            if (j < sql.len and sql_setops.startsWord(sql, j)) {
                const w = sql_setops.wordAt(sql, j);
                if (sql_setops.eql(w, "select") or sql_setops.eql(w, "with")) {
                    hints.stage = true;
                    if (hints.grouping) return hints;
                }
            }
            i += 1;
            continue;
        }
        if (sql_setops.startsWord(sql, i)) {
            const w = sql_setops.wordAt(sql, i);
            if (sql_setops.eql(w, "with") or sql_setops.eql(w, "over") or sql_setops.eql(w, "union") or
                sql_setops.eql(w, "intersect") or sql_setops.eql(w, "except"))
            {
                hints.stage = true;
                if (hints.grouping) return hints;
            } else if (sql_setops.eql(w, "rollup") or sql_setops.eql(w, "cube") or
                sql_setops.eql(w, "grouping"))
            {
                hints.grouping = true;
                if (hints.stage) return hints;
            }
            i += w.len;
            continue;
        }
        i += 1;
    }
    return hints;
}

/// Fast zero-allocation check for stage-boundary syntax tokens (`WITH`, `OVER`, setops, subqueries).
pub fn hasStageSyntax(sql: []const u8) bool {
    return scanSyntaxHints(sql).stage;
}

/// Checked bucket row count for `bucket` (1-based) in single-partition `NTILE(buckets)` over `total_rows`.
pub fn ntileBucketCount(total_rows: i64, buckets: u32, bucket_1based: u32) error{Overflow}!i64 {
    if (total_rows <= 0 or buckets == 0) return 0;
    const b: i64 = @intCast(buckets);
    const bkt: i64 = @intCast(bucket_1based);
    const active = @min(total_rows, b);
    if (bkt < 1 or bkt > active) return 0;
    const q = @divTrunc(total_rows, b);
    const r = @rem(total_rows, b);
    return std.math.add(i64, q, @intFromBool(bkt - 1 < r));
}

fn mutedDiag(_: []const u8) void {}

fn decline(reason: []const u8) Decision {
    return .{ .rule = null, .reason = reason, .action = null };
}

/// Analyze `clean_sql` (comments already stripped) for Rules 1-4. Never errors; unsafe/unrecognized shapes decline.
pub fn analyze(
    arena: std.mem.Allocator,
    clean_sql: []const u8,
    provider: SchemaProvider,
    admit: sql_parser.Admit,
) Decision {
    if (!hasStageSyntax(clean_sql)) return decline("no_stage_syntax");
    if (hasExcludedTopKeyword(clean_sql)) return decline("unsupported_top_level_clause");

    // Suppress speculative parser diagnostics so declined queries emit their untouched original messages.
    const saved_diag = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = mutedDiag;
    defer sql_parser.diagnostic_fn = saved_diag;

    const parser_text = (sql_parser.parserText(arena, clean_sql) catch return decline("unsupported_syntax")) orelse
        return decline("unsupported_syntax");
    const lp = c.arena_create(64 * 1024) orelse return decline("out_of_memory");
    defer c.arena_destroy(lp);
    // A text rewrite (POSITION, EXTRACT, `//`) leaves no exact name to pin on an unparsed item (`prepareForUnparse`).
    const text_rewritten = !std.mem.eql(u8, parser_text, clean_sql);

    var error_msg: [*c]const u8 = null;
    const whole = sql_windows.clauses(parser_text);
    if (whole.qualify) |q_at| {
        if ((whole.order orelse q_at) < q_at or (whole.tail orelse q_at) < q_at) {
            return decline("unsupported_top_level_clause");
        }
        const q_end = whole.order orelse whole.tail orelse parser_text.len;
        const qualify_text = std.mem.trim(u8, parser_text[q_at + "qualify".len .. q_end], " \t\r\n;");
        if (qualify_text.len == 0) return decline("unsupported_syntax");
        const stripped_sql = std.fmt.allocPrintSentinel(
            arena,
            "{s} {s}",
            .{ parser_text[0..q_at], parser_text[q_end..] },
            0,
        ) catch return decline("out_of_memory");
        const stmts = sql_parser.parseAll(stripped_sql.ptr, lp, &error_msg, admit) catch
            return decline("parse_refused");
        if (stmts == null or stmts.*.count != 1) return decline("not_single_select");
        const root: *c.LpNode = stmts.*.items[0] orelse return decline("not_single_select");
        if (root.kind != c.LP_STMT_SELECT) return decline("not_select_stmt");

        const wrapped = std.fmt.allocPrintSentinel(arena, "SELECT {s} FROM t", .{qualify_text}, 0) catch
            return decline("out_of_memory");
        const pstmts = sql_parser.parseAll(wrapped.ptr, lp, &error_msg, admit) catch
            return decline("parse_refused");
        if (pstmts == null or pstmts.*.count != 1) return decline("unsupported_syntax");
        const proot: *c.LpNode = pstmts.*.items[0] orelse return decline("unsupported_syntax");
        if (proot.kind != c.LP_STMT_SELECT or proot.u.select.result_columns.count != 1) {
            return decline("unsupported_syntax");
        }
        const prc: *c.LpNode = proot.u.select.result_columns.items[0] orelse return decline("unsupported_syntax");
        const qualify_node: *c.LpNode = if (prc.kind == c.LP_RESULT_COLUMN)
            prc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            prc;
        return tryRule1Qualify(arena, root, qualify_node, provider, lp, text_rewritten) orelse
            decline("no_applicable_stage_boundary_pattern");
    }

    const stmts = sql_parser.parseAll(parser_text.ptr, lp, &error_msg, admit) catch
        return decline("parse_refused");
    if (stmts == null or stmts.*.count != 1) return decline("not_single_select");
    const root: *c.LpNode = stmts.*.items[0] orelse return decline("not_single_select");
    if (root.kind != c.LP_STMT_SELECT) return decline("not_select_stmt");

    const first: ?Decision = tryRule2(arena, root, parser_text, provider, lp, text_rewritten) orelse
        tryRule7CountDistinct(arena, root, parser_text, provider, lp) orelse
        tryRule4(arena, root, parser_text, provider, lp, text_rewritten) orelse
        tryRule1(arena, root, parser_text, provider, lp, text_rewritten) orelse
        tryRule3(arena, root, parser_text, provider, lp, text_rewritten);
    if (first) |d| if (d.rule != null) return d;
    if (tryGroupKeyPredicatePushdown(arena, root, parser_text, clean_sql, provider, lp, text_rewritten)) |d| return d;
    if (!text_rewritten) if (tryGroupedProjection(arena, root, parser_text, provider, lp)) |d| return d;
    // Rules 5 and 6 come last: they admit what an earlier rule declined, but never replace its reason with theirs.
    if (tryRule56(arena, root, parser_text, provider, lp)) |d| if (d.rule != null or first == null) return d;
    return first orelse decline("no_applicable_stage_boundary_pattern");
}

fn hasExcludedTopKeyword(sql: []const u8) bool {
    var depth: usize = 0;
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (ch == '\'' or ch == '"') {
            i = sql_setops.quotedEnd(sql, i);
            continue;
        }
        if (sql[i] == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            const nl = std.mem.indexOfScalarPos(u8, sql, i + 2, '\n') orelse return false;
            i = nl + 1;
            continue;
        }
        if (sql[i] == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            const end = std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse return false;
            i = end + 2;
            continue;
        }
        if (ch == '(') {
            depth += 1;
            i += 1;
            continue;
        }
        if (ch == ')') {
            depth -|= 1;
            i += 1;
            continue;
        }
        if (sql_setops.startsWord(sql, i)) {
            const w = sql_setops.wordAt(sql, i);
            if (depth == 0 and (sql_setops.eql(w, "rollup") or
                sql_setops.eql(w, "cube") or sql_setops.eql(w, "grouping") or sql_setops.eql(w, "returning")))
            {
                return true;
            }
            if (sql_setops.eql(w, "columns")) {
                var j = i + w.len;
                while (j < sql.len and std.ascii.isWhitespace(sql[j])) j += 1;
                if (j < sql.len and sql[j] == '(') return true;
            }
            i += w.len;
            continue;
        }
        i += 1;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Identifier and Typed Literal Helpers
// ---------------------------------------------------------------------------

fn spanOrEmpty(s: [*c]const u8) []const u8 {
    return if (s == null) "" else std.mem.span(s);
}

/// Mirror `liteparser.c`'s `lp_token_dequote` for parser fields stored with `lp_token_str`
/// (`result_column.alias`, `from_subquery.alias`, `cte.name`), turning `"Order"`, `"x""q"`, `[a]`, `` `a` ``
/// into the logical identifier name so emitter quoting never double-quotes or drops escapes.
pub fn logicalIdent(arena: std.mem.Allocator, raw: []const u8) error{OutOfMemory}![]const u8 {
    if (raw.len < 2) return raw;
    const q = raw[0];
    if (q == '[' and raw[raw.len - 1] == ']') {
        return raw[1 .. raw.len - 1];
    }
    if ((q == '"' or q == '\'' or q == '`') and raw[raw.len - 1] == q) {
        const inner = raw[1 .. raw.len - 1];
        var out: std.ArrayList(u8) = .empty;
        var i: usize = 0;
        while (i < inner.len) {
            try out.append(arena, inner[i]);
            if (inner[i] == q and i + 1 < inner.len and inner[i + 1] == q) {
                i += 2;
            } else {
                i += 1;
            }
        }
        return out.toOwnedSlice(arena);
    }
    return raw;
}

/// Parse the name of a CTE, a CTE column or a derived table: bare identifiers and double-quoted ones (`"Order"`,
/// `"x""q"`), declining bracket/backtick/single-quote names, which the baseline reads differently from a SELECT
/// item's alias (see `parseResultAlias`).
fn parseSqlAlias(arena: std.mem.Allocator, raw: []const u8) BindError![]const u8 {
    if (raw.len >= 2 and (raw[0] == '[' or raw[0] == '`' or raw[0] == '\'')) {
        return error.UnsupportedSyntax;
    }
    return try logicalIdent(arena, raw);
}

/// A SELECT item's alias as the name it spells, whatever its delimiters, as `sql_parser.aliasText` reads it.
fn parseResultAlias(arena: std.mem.Allocator, raw: []const u8) BindError![]const u8 {
    return logicalIdent(arena, raw);
}

pub const PrepareError = error{ OutOfMemory, UnsupportedSyntax, SelectAliasRequired, QueryTooDeep };

/// Make `root`, a clone a rule may rewrite, safe for `lp_ast_to_sql`: the text it prints must answer as the query does
/// with rewrites off, with the same output names, or the call declines.
///   - The grammar keeps a name it does not resolve in its source quotes (an alias, a CTE and its columns, a star's
///     qualifier, a window's name): `AS "foo"` is held as `"foo"`, which the unparser would quote again, naming a
///     column `"foo"`. A SELECT item's alias in any delimiters (`"n"`, `` `n` ``, `'n'`, `[n]`) becomes the name it
///     spells; any other name in `[n]`, `` `n` `` or `'n'` declines, as `parseSqlAlias` does.
///   - An unaliased outer item in a row query is named from its text, which unparsing reformats: it is pinned to the
///     name DuckDB gives it (`sql_names.of`), as the planner names it. Where that name is not exact, or a text rewrite
///     (`text_rewritten`: POSITION, EXTRACT, `//`, ...) changed the query, the planner refuses the item unnamed, so
///     this declines rather than make a name up. An aggregate, grouped or DISTINCT query names an item by its call or
///     its printed text, which the round trip keeps as they are, so nothing there is pinned.
pub fn prepareForUnparse(
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    root: *c.LpNode,
    text_rewritten: bool,
) PrepareError!void {
    const Visit = struct {
        lp: *c.arena_t,
        arena: std.mem.Allocator,
        err: ?PrepareError = null,

        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const n = &node.*.u;
            const ok = switch (node.*.kind) {
                c.LP_RESULT_COLUMN => self.dequote(&n.result_column.alias),
                c.LP_FROM_SUBQUERY => self.unquote(&n.from_subquery.alias),
                c.LP_WINDOW_DEF => self.unquote(&n.window_def.name) and self.unquote(&n.window_def.base_name),
                c.LP_CTE => cte: {
                    if (!self.unquote(&n.cte.name)) break :cte false;
                    // Its column names are bare name nodes, held as written.
                    for (0..@intCast(n.cte.columns.count)) |i| {
                        const col: *c.LpNode = n.cte.columns.items[i] orelse continue;
                        if (col.kind != c.LP_EXPR_COLUMN_REF) continue;
                        if (!self.unquote(&col.u.column_ref.column)) break :cte false;
                    }
                    break :cte true;
                },
                else => true,
            };
            return if (ok) 0 else 2;
        }

        /// A SELECT item's alias in any delimiters (`"n"`, `` `n` ``, `'n'`, `[n]`) as the name it spells.
        fn dequote(self: *@This(), name: *[*c]u8) bool {
            if (name.* == null) return true;
            const raw = std.mem.span(name.*);
            if (raw.len < 2 or raw[0] == '"') return self.unquote(name);
            const logical = logicalIdent(self.arena, raw) catch {
                self.err = error.OutOfMemory;
                return false;
            };
            if (logical.ptr == raw.ptr) return true;
            const z = self.arena.dupeSentinel(u8, logical, 0) catch {
                self.err = error.OutOfMemory;
                return false;
            };
            name.* = c.lp_strdup(self.lp, z.ptr) orelse {
                self.err = error.OutOfMemory;
                return false;
            };
            return true;
        }

        fn unquote(self: *@This(), name: *[*c]u8) bool {
            if (name.* == null) return true;
            const raw = std.mem.span(name.*);
            if (raw.len < 2) return true;
            if (raw[0] == '[' or raw[0] == '`' or raw[0] == '\'') {
                self.err = error.UnsupportedSyntax;
                return false;
            }
            if (raw[0] != '"' or raw[raw.len - 1] != '"') return true;
            name.* = unquoteZ(self.lp, raw) orelse {
                self.err = error.OutOfMemory;
                return false;
            };
            return true;
        }
    };
    var state: Visit = .{ .lp = lp, .arena = arena };
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
    // The walk stops at an `enter` that answers 2, and still returns 0: the visit's own error says why.
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    if (state.err) |err| return err;

    // A compound's output names are its first branch's.
    var outer: *c.LpNode = root;
    while (outer.kind == c.LP_COMPOUND_SELECT) outer = outer.u.compound.left orelse return error.UnsupportedSyntax;
    if (outer.kind != c.LP_STMT_SELECT) return error.UnsupportedSyntax;
    const sel = outer.u.select;
    // DISTINCT plans as a GROUP BY (`distinctAsGroupBy`), which names items as an aggregate query does.
    if (sel.group_by.count > 0 or sel.having != null or sel.distinct != 0) return;
    for (0..@intCast(sel.result_columns.count)) |i| {
        const rc: *c.LpNode = sel.result_columns.items[i] orelse continue;
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse continue else rc;
        if ((try sql_parser.analyzeExpr(expr)).has_agg) return;
    }
    for (0..@intCast(sel.result_columns.count)) |i| {
        const rc: *c.LpNode = sel.result_columns.items[i] orelse continue;
        if (rc.kind != c.LP_RESULT_COLUMN or rc.u.result_column.alias != null) continue;
        const expr: *c.LpNode = rc.u.result_column.expr orelse continue;
        // A star names its columns, and a column reference is named by the column it reads, however it is printed.
        if (expr.kind == c.LP_EXPR_STAR or expr.kind == c.LP_EXPR_COLUMN_REF) continue;
        if (text_rewritten or (try sql_parser.analyzeExpr(expr)).has_window) return error.SelectAliasRequired;
        const name = sql_names.of(arena, expr) catch |err| switch (err) {
            error.Unnameable => return error.SelectAliasRequired,
            error.OutOfMemory => return error.OutOfMemory,
        };
        const name_z = try arena.dupeSentinel(u8, name, 0);
        rc.u.result_column.alias = c.lp_strdup(lp, name_z.ptr) orelse return error.OutOfMemory;
    }
}

/// `"a""b"` as the name it spells, `a"b`, in `lp`.
fn unquoteZ(lp: *c.arena_t, raw: []const u8) ?[*c]u8 {
    const out: [*]u8 = @ptrCast(c.arena_alloc(lp, raw.len - 1) orelse return null);
    var n: usize = 0;
    var i: usize = 1;
    while (i < raw.len - 1) : (i += 1) {
        if (raw[i] == '"' and i + 2 < raw.len and raw[i + 1] == '"') i += 1;
        out[n] = raw[i];
        n += 1;
    }
    out[n] = 0;
    return out;
}

fn tableQualifierFromPath(path: []const u8, alias_opt: ?[]const u8) []const u8 {
    if (alias_opt) |a| return a;
    const base = std.fs.path.basename(path);
    return if (std.mem.lastIndexOfScalar(u8, base, '.')) |dot| base[0..dot] else base;
}

pub const TypedLit = union(enum) {
    int_val: i128,
    float_val: f64,
    str_val: []const u8,
    bool_val: bool,
    null_val: void,

    pub fn sameTagType(a: TypedLit, b: TypedLit) bool {
        return std.meta.activeTag(a) == std.meta.activeTag(b);
    }

    pub fn sqlEqual(a: TypedLit, b: TypedLit) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .int_val => |x| x == b.int_val,
            .float_val => |x| x == b.float_val,
            .str_val => |s| std.mem.eql(u8, s, b.str_val),
            .bool_val => |v| v == b.bool_val,
            .null_val => true,
        };
    }

    pub fn eqlExact(a: TypedLit, b: TypedLit) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .int_val => |x| x == b.int_val,
            .float_val => |x| std.math.isNan(x) and std.math.isNan(b.float_val) or
                (@as(u64, @bitCast(x)) == @as(u64, @bitCast(b.float_val))),
            .str_val => |s| std.mem.eql(u8, s, b.str_val),
            .bool_val => |v| v == b.bool_val,
            .null_val => true,
        };
    }
};

fn parseLitNode(node: *const c.LpNode) ?TypedLit {
    switch (node.kind) {
        c.LP_EXPR_LITERAL_INT => {
            const v = std.fmt.parseInt(i128, spanOrEmpty(node.u.literal.value), 10) catch return null;
            return .{ .int_val = v };
        },
        c.LP_EXPR_LITERAL_FLOAT => {
            const f = std.fmt.parseFloat(f64, spanOrEmpty(node.u.literal.value)) catch return null;
            return .{ .float_val = f };
        },
        c.LP_EXPR_LITERAL_STRING => return .{ .str_val = spanOrEmpty(node.u.literal.value) },
        c.LP_EXPR_LITERAL_BOOL => {
            const raw = spanOrEmpty(node.u.literal.value);
            return .{ .bool_val = std.ascii.eqlIgnoreCase(raw, "true") };
        },
        c.LP_EXPR_LITERAL_NULL => return .{ .null_val = {} },
        c.LP_EXPR_UNARY_OP => {
            const uo = node.u.unary;
            const opd: *const c.LpNode = uo.operand orelse return null;
            if (uo.op != c.LP_UOP_MINUS) return null;
            const inner = parseLitNode(opd) orelse return null;
            return switch (inner) {
                .int_val => |v| .{ .int_val = std.math.negate(v) catch return null },
                .float_val => |f| .{ .float_val = -f },
                else => null,
            };
        },
        else => return null,
    }
}

// ---------------------------------------------------------------------------
// Bound Schemas, Expressions & Binding
// ---------------------------------------------------------------------------

pub const BoundCol = struct {
    name: []const u8,
    col_type: ColType,
    non_null: bool,
    has_minmax: bool = false,
    min_i64: i64 = 0,
    max_i64: i64 = 0,
    required_plain_i64: bool = false,
    src_col_name: ?[]const u8 = null,
    qualifier: ?[]const u8 = null,
};

pub const BoundSchema = struct {
    rel_id: RelationId,
    qualifier: ?[]const u8,
    cols: []const BoundCol,

    pub fn findCol(self: BoundSchema, tbl_opt: ?[]const u8, col_name: []const u8) ?ColOrdinal {
        return findColStrict(self, tbl_opt, col_name) catch null;
    }
};

pub const BoundRef = struct {
    rel: RelationId,
    ordinal: ColOrdinal,
    col_type: ColType,
    non_null: bool,
    name: []const u8,
};

pub const BoundOrderTerm = struct {
    expr: *const BoundExpr,
    direction: c_int,
    nulls: c_int,
};

pub const BoundWinSpec = struct {
    partition_by: []const *const BoundExpr,
    order_by: []const BoundOrderTerm,
    frame_type: ?c_uint,
    frame_start: ?c_uint,
    frame_end: ?c_uint,
    frame_explicit: bool,
    has_named_spec: bool,
};

pub const BoundExpr = union(enum) {
    col_ref: BoundRef,
    lit: TypedLit,
    star: void,
    unary: struct {
        op: c_uint,
        operand: *const BoundExpr,
    },
    binary: struct {
        op: c_uint,
        left: *const BoundExpr,
        right: *const BoundExpr,
        escape: ?*const BoundExpr,
    },
    between: struct {
        is_not: bool,
        expr: *const BoundExpr,
        low: *const BoundExpr,
        high: *const BoundExpr,
    },
    in_list: struct {
        is_not: bool,
        expr: *const BoundExpr,
        values: []const *const BoundExpr,
    },
    cast: struct {
        expr: *const BoundExpr,
        type_name: []const u8,
        /// `TRY_CAST`: NULL where `CAST` would refuse.
        is_try: bool = false,
    },
    case_: struct {
        operand: ?*const BoundExpr,
        when_exprs: []const *const BoundExpr,
        else_expr: ?*const BoundExpr,
    },
    func: struct {
        name: []const u8,
        args: []const *const BoundExpr,
        distinct: bool,
        has_filter: bool,
        win: ?BoundWinSpec,
    },
};

pub const BindError = error{
    OutOfMemory,
    UnboundColumn,
    AmbiguousColumn,
    UnsupportedSyntax,
    QueryTooDeep,
};

pub const OutputAlias = struct {
    alias: []const u8,
    expr: *const BoundExpr,
};

const OrderAliasMode = enum {
    /// Plain-row SELECT (`sql_parser.rowOrder`) and aggregate SELECT (`sql_parser.orderColumn`):
    /// bare top-level ORDER BY checks explicit AS aliases first.
    explicit_only,
    /// Bare window query (`sql_windows.zig`): bare top-level ORDER BY checks all SELECT output names first.
    bare_window_all,
};

fn findColStrict(schema: BoundSchema, tbl_opt: ?[]const u8, col_name: []const u8) BindError!ColOrdinal {
    var matched: ?ColOrdinal = null;
    var ci_matches: usize = 0;
    for (schema.cols, 0..) |col, idx| {
        const cq = col.qualifier orelse schema.qualifier;
        if (tbl_opt) |tq| {
            if (cq == null or !std.ascii.eqlIgnoreCase(tq, cq.?)) continue;
        } else if (col.qualifier != null and std.ascii.eqlIgnoreCase(col.name, col_name)) {
            ci_matches += 1;
        }
        if (std.mem.eql(u8, col.name, col_name)) {
            if (matched != null) return error.AmbiguousColumn;
            matched = @intCast(idx);
        }
    }
    if (matched != null and tbl_opt == null and ci_matches > 1) return error.AmbiguousColumn;
    return matched orelse error.UnboundColumn;
}

fn findOrderAlias(
    aliases: []const OutputAlias,
    name: []const u8,
    mode: OrderAliasMode,
) BindError!?*const BoundExpr {
    var matched: ?OutputAlias = null;
    var count: usize = 0;
    for (aliases) |al| {
        if (std.ascii.eqlIgnoreCase(al.alias, name)) {
            matched = al;
            count += 1;
        }
    }
    if (count > 1) return error.AmbiguousColumn;
    if (matched) |al| {
        // Baseline `sql_windows.zig` strips outer quotes without unescaping `""` in ORDER BY.
        if (mode == .bare_window_all and std.mem.indexOfScalar(u8, al.alias, '"') != null) {
            return error.UnsupportedSyntax;
        }
        // Decline when ORDER BY alias case differs from the SELECT spelling so baseline resolves it
        // identically without ever misbinding against a case-distinct base column.
        if (!std.mem.eql(u8, al.alias, name)) return error.UnboundColumn;
        return al.expr;
    }
    return null;
}

const QualifyAliasScope = struct {
    meta: TableMeta,
    items: []const BoundSelectItem,
};

/// The SELECT item a bare QUALIFY name reads when no base column takes it: the last explicit alias of that name.
fn qualifyAlias(qs: QualifyAliasScope, name: []const u8) ?usize {
    if (qs.meta.hasColIgnoreCase(name)) return null;
    var at = qs.items.len;
    while (at > 0) {
        at -= 1;
        if (qs.items[at].explicit_alias and std.ascii.eqlIgnoreCase(qs.items[at].out_name, name)) return at;
    }
    return null;
}

fn bindExpr(
    arena: std.mem.Allocator,
    node: *const c.LpNode,
    schema: BoundSchema,
    guard: stack_guard.Guard,
) BindError!*const BoundExpr {
    return bindExprWith(arena, node, schema, null, guard);
}

fn bindExprWith(
    arena: std.mem.Allocator,
    node: *const c.LpNode,
    schema: BoundSchema,
    qualify_scope: ?QualifyAliasScope,
    guard: stack_guard.Guard,
) BindError!*const BoundExpr {
    if (!guard.ok()) return error.QueryTooDeep;
    const out = try arena.create(BoundExpr);

    if (parseLitNode(node)) |lit| {
        out.* = .{ .lit = lit };
        return out;
    }

    switch (node.kind) {
        c.LP_EXPR_COLUMN_REF => {
            const cr = node.u.column_ref;
            if (cr.schema != null) return error.UnboundColumn;
            const col_name = spanOrEmpty(cr.column);
            if (col_name.len == 0) return error.UnboundColumn;
            const tbl_opt: ?[]const u8 = if (cr.table != null) spanOrEmpty(cr.table) else null;

            // In QUALIFY, a base table column wins over a SELECT alias (matching sql_windows.substituteAliases);
            // otherwise bind the last matching SELECT explicit alias by exact case.
            if (qualify_scope) |qs| {
                if (tbl_opt == null and !qs.meta.hasColIgnoreCase(col_name)) {
                    const it = qs.items[qualifyAlias(qs, col_name) orelse return error.UnboundColumn];
                    if (std.mem.indexOfScalar(u8, it.out_name, '"') != null) return error.UnsupportedSyntax;
                    if (!std.mem.eql(u8, it.out_name, col_name)) return error.UnboundColumn;
                    return it.expr;
                }
            }

            const ord = try findColStrict(schema, tbl_opt, col_name);
            const cmeta = schema.cols[ord];
            out.* = .{ .col_ref = .{
                .rel = schema.rel_id,
                .ordinal = ord,
                .col_type = cmeta.col_type,
                .non_null = cmeta.non_null,
                .name = cmeta.name,
            } };
            return out;
        },
        c.LP_EXPR_STAR => {
            if (node.u.star.table != null) return error.UnsupportedSyntax;
            out.* = .{ .star = {} };
            return out;
        },
        c.LP_EXPR_UNARY_OP => {
            const uo = node.u.unary;
            const opd: *const c.LpNode = uo.operand orelse return error.UnsupportedSyntax;
            out.* = .{ .unary = .{
                .op = uo.op,
                .operand = try bindExprWith(arena, opd, schema, qualify_scope, guard),
            } };
            return out;
        },
        c.LP_EXPR_BINARY_OP => {
            const b = node.u.binary;
            const ln: *const c.LpNode = b.left orelse return error.UnsupportedSyntax;
            const rn: *const c.LpNode = b.right orelse return error.UnsupportedSyntax;
            const esc: ?*const BoundExpr = if (b.escape != null)
                try bindExprWith(arena, b.escape, schema, qualify_scope, guard)
            else
                null;
            out.* = .{ .binary = .{
                .op = b.op,
                .left = try bindExprWith(arena, ln, schema, qualify_scope, guard),
                .right = try bindExprWith(arena, rn, schema, qualify_scope, guard),
                .escape = esc,
            } };
            return out;
        },
        c.LP_EXPR_BETWEEN => {
            const bt = node.u.between;
            const en: *const c.LpNode = bt.expr orelse return error.UnsupportedSyntax;
            const lo: *const c.LpNode = bt.low orelse return error.UnsupportedSyntax;
            const hi: *const c.LpNode = bt.high orelse return error.UnsupportedSyntax;
            out.* = .{ .between = .{
                .is_not = bt.is_not != 0,
                .expr = try bindExprWith(arena, en, schema, qualify_scope, guard),
                .low = try bindExprWith(arena, lo, schema, qualify_scope, guard),
                .high = try bindExprWith(arena, hi, schema, qualify_scope, guard),
            } };
            return out;
        },
        c.LP_EXPR_IN => {
            const iv = node.u.in;
            if (iv.select != null) return error.UnsupportedSyntax;
            const en: *const c.LpNode = iv.expr orelse return error.UnsupportedSyntax;
            const cnt: usize = @intCast(iv.values.count);
            const vals = try arena.alloc(*const BoundExpr, cnt);
            for (0..cnt) |i| {
                const vn: *const c.LpNode = iv.values.items[i] orelse return error.UnsupportedSyntax;
                vals[i] = try bindExprWith(arena, vn, schema, qualify_scope, guard);
            }
            out.* = .{ .in_list = .{
                .is_not = iv.is_not != 0,
                .expr = try bindExprWith(arena, en, schema, qualify_scope, guard),
                .values = vals,
            } };
            return out;
        },
        c.LP_EXPR_CAST => {
            const en: *const c.LpNode = node.u.cast.expr orelse return error.UnsupportedSyntax;
            out.* = .{ .cast = .{
                .expr = try bindExprWith(arena, en, schema, qualify_scope, guard),
                .type_name = spanOrEmpty(node.u.cast.type_name),
                .is_try = node.u.cast.is_try != 0,
            } };
            return out;
        },
        c.LP_EXPR_CASE => {
            const cs = node.u.case_;
            const opd: ?*const BoundExpr = if (cs.operand != null)
                try bindExprWith(arena, cs.operand, schema, qualify_scope, guard)
            else
                null;
            const wcnt: usize = @intCast(cs.when_exprs.count);
            const whens = try arena.alloc(*const BoundExpr, wcnt);
            for (0..wcnt) |i| {
                const wn: *const c.LpNode = cs.when_exprs.items[i] orelse return error.UnsupportedSyntax;
                whens[i] = try bindExprWith(arena, wn, schema, qualify_scope, guard);
            }
            const els: ?*const BoundExpr = if (cs.else_expr != null)
                try bindExprWith(arena, cs.else_expr, schema, qualify_scope, guard)
            else
                null;
            out.* = .{ .case_ = .{ .operand = opd, .when_exprs = whens, .else_expr = els } };
            return out;
        },
        c.LP_EXPR_FUNCTION => {
            const f = node.u.function;
            if (f.order_by.count != 0) return error.UnsupportedSyntax;
            const acnt: usize = @intCast(f.args.count);
            const args = try arena.alloc(*const BoundExpr, acnt);
            for (0..acnt) |i| {
                const an: *const c.LpNode = f.args.items[i] orelse return error.UnsupportedSyntax;
                args[i] = try bindExprWith(arena, an, schema, qualify_scope, guard);
            }
            var win_opt: ?BoundWinSpec = null;
            if (f.over != null) {
                const wd_node: *const c.LpNode = f.over;
                if (wd_node.kind != c.LP_WINDOW_DEF) return error.UnsupportedSyntax;
                const wd = wd_node.u.window_def;
                const pcnt: usize = @intCast(wd.partition_by.count);
                const pby = try arena.alloc(*const BoundExpr, pcnt);
                for (0..pcnt) |pi| {
                    const pn: *const c.LpNode = wd.partition_by.items[pi] orelse return error.UnsupportedSyntax;
                    pby[pi] = try bindExprWith(arena, pn, schema, qualify_scope, guard);
                }
                const ocnt: usize = @intCast(wd.order_by.count);
                const oby = try arena.alloc(BoundOrderTerm, ocnt);
                for (0..ocnt) |oi| {
                    const ot_n: *const c.LpNode = wd.order_by.items[oi] orelse return error.UnsupportedSyntax;
                    if (ot_n.kind != c.LP_ORDER_TERM) return error.UnsupportedSyntax;
                    const ot = ot_n.u.order_term;
                    const oe: *const c.LpNode = ot.expr orelse return error.UnsupportedSyntax;
                    oby[oi] = .{
                        .expr = try bindExprWith(arena, oe, schema, qualify_scope, guard),
                        .direction = ot.direction,
                        .nulls = ot.nulls,
                    };
                }
                var ft: ?c_uint = null;
                var fs: ?c_uint = null;
                var fe: ?c_uint = null;
                var explicit_frame = false;
                if (wd.frame != null) {
                    const fr = wd.frame.*.u.window_frame;
                    if (fr.exclude != c.LP_EXCLUDE_NONE and fr.exclude != c.LP_EXCLUDE_NO_OTHERS) {
                        return error.UnsupportedSyntax;
                    }
                    if (fr.type != c.LP_FRAME_ROWS and fr.type != c.LP_FRAME_RANGE) return error.UnsupportedSyntax;
                    ft = fr.type;
                    if (fr.start != null) fs = fr.start.*.u.frame_bound.type;
                    if (fr.end != null) fe = fr.end.*.u.frame_bound.type;
                    if (fr.start != null and fr.start.*.u.frame_bound.expr != null) return error.UnsupportedSyntax;
                    if (fr.end != null and fr.end.*.u.frame_bound.expr != null) return error.UnsupportedSyntax;
                    const is_default = fr.type == c.LP_FRAME_RANGE and
                        fs == c.LP_BOUND_UNBOUNDED_PRECEDING and
                        fe == c.LP_BOUND_CURRENT_ROW;
                    explicit_frame = !is_default;
                }
                win_opt = .{
                    .partition_by = pby,
                    .order_by = oby,
                    .frame_type = ft,
                    .frame_start = fs,
                    .frame_end = fe,
                    .frame_explicit = explicit_frame,
                    .has_named_spec = wd.name != null or wd.base_name != null,
                };
            }
            out.* = .{ .func = .{
                .name = spanOrEmpty(f.name),
                .args = args,
                .distinct = f.distinct != 0,
                .has_filter = f.filter != null,
                .win = win_opt,
            } };
            return out;
        },
        else => return error.UnsupportedSyntax,
    }
}

pub fn boundExprEqual(a: *const BoundExpr, b: *const BoundExpr) bool {
    if (std.meta.activeTag(a.*) != std.meta.activeTag(b.*)) return false;
    return switch (a.*) {
        .col_ref => |x| x.rel == b.col_ref.rel and x.ordinal == b.col_ref.ordinal,
        .lit => |x| x.eqlExact(b.lit),
        .star => true,
        .unary => |x| x.op == b.unary.op and boundExprEqual(x.operand, b.unary.operand),
        .binary => |x| blk: {
            if (x.op != b.binary.op) break :blk false;
            if ((x.escape == null) != (b.binary.escape == null)) break :blk false;
            if (x.escape != null and !boundExprEqual(x.escape.?, b.binary.escape.?)) break :blk false;
            break :blk boundExprEqual(x.left, b.binary.left) and boundExprEqual(x.right, b.binary.right);
        },
        .between => |x| x.is_not == b.between.is_not and boundExprEqual(x.expr, b.between.expr) and
            boundExprEqual(x.low, b.between.low) and boundExprEqual(x.high, b.between.high),
        .in_list => |x| blk: {
            if (x.is_not != b.in_list.is_not or x.values.len != b.in_list.values.len) break :blk false;
            if (!boundExprEqual(x.expr, b.in_list.expr)) break :blk false;
            for (x.values, b.in_list.values) |va, vb| {
                if (!boundExprEqual(va, vb)) break :blk false;
            }
            break :blk true;
        },
        .cast => |x| x.is_try == b.cast.is_try and std.ascii.eqlIgnoreCase(x.type_name, b.cast.type_name) and
            boundExprEqual(x.expr, b.cast.expr),
        .case_ => |x| blk: {
            if ((x.operand == null) != (b.case_.operand == null)) break :blk false;
            if (x.operand != null and !boundExprEqual(x.operand.?, b.case_.operand.?)) break :blk false;
            if (x.when_exprs.len != b.case_.when_exprs.len) break :blk false;
            for (x.when_exprs, b.case_.when_exprs) |wa, wb| {
                if (!boundExprEqual(wa, wb)) break :blk false;
            }
            if ((x.else_expr == null) != (b.case_.else_expr == null)) break :blk false;
            if (x.else_expr != null and !boundExprEqual(x.else_expr.?, b.case_.else_expr.?)) break :blk false;
            break :blk true;
        },
        .func => |x| blk: {
            const y = b.func;
            if (!std.ascii.eqlIgnoreCase(x.name, y.name) or x.distinct != y.distinct or
                x.has_filter != y.has_filter or x.args.len != y.args.len)
            {
                break :blk false;
            }
            for (x.args, y.args) |aa, ab| {
                if (!boundExprEqual(aa, ab)) break :blk false;
            }
            if ((x.win == null) != (y.win == null)) break :blk false;
            if (x.win) |wa| {
                const wb = y.win.?;
                if (wa.partition_by.len != wb.partition_by.len or wa.order_by.len != wb.order_by.len or
                    wa.frame_start != wb.frame_start or wa.frame_end != wb.frame_end or
                    wa.has_named_spec != wb.has_named_spec)
                {
                    break :blk false;
                }
                for (wa.partition_by, wb.partition_by) |pa, pb| {
                    if (!boundExprEqual(pa, pb)) break :blk false;
                }
                for (wa.order_by, wb.order_by) |oa, ob| {
                    if (oa.direction != ob.direction or oa.nulls != ob.nulls or
                        !boundExprEqual(oa.expr, ob.expr))
                    {
                        break :blk false;
                    }
                }
            }
            break :blk true;
        },
    };
}

/// Infer conservative static type of a bound expression for cross-branch compatibility checks.
fn inferBoundType(expr: *const BoundExpr, branch_schema: BoundSchema) ColType {
    return switch (expr.*) {
        .col_ref => |r| branch_schema.cols[r.ordinal].col_type,
        .lit => |l| switch (l) {
            .int_val => .{ .int = .i64 },
            .float_val => .float64,
            .str_val => .string,
            .bool_val => .bool_,
            .null_val => .unknown,
        },
        .unary => |u| switch (u.op) {
            c.LP_UOP_NOT => .bool_,
            else => inferBoundType(u.operand, branch_schema),
        },
        .binary => |b| switch (b.op) {
            c.LP_OP_AND,
            c.LP_OP_OR,
            c.LP_OP_EQ,
            c.LP_OP_NE,
            c.LP_OP_LT,
            c.LP_OP_LE,
            c.LP_OP_GT,
            c.LP_OP_GE,
            c.LP_OP_IS,
            c.LP_OP_ISNOT,
            c.LP_OP_LIKE,
            => .bool_,
            else => blk: {
                const lt = inferBoundType(b.left, branch_schema);
                const rt = inferBoundType(b.right, branch_schema);
                if (lt.eql(rt)) break :blk lt;
                if (lt == .unknown) break :blk rt;
                if (rt == .unknown) break :blk lt;
                if (lt.isSignedInt() and rt.isSignedInt()) break :blk .{ .int = .i64 };
                if ((lt.isSignedInt() and rt == .float64) or (lt == .float64 and rt.isSignedInt())) {
                    break :blk .float64;
                }
                break :blk .unknown;
            },
        },
        .between, .in_list => .bool_,
        .cast => |ct| blk: {
            // A TRY_CAST is NULL where a CAST refuses: no type this infers.
            if (ct.is_try) break :blk .unknown;
            if (std.ascii.eqlIgnoreCase(ct.type_name, "bigint") or std.ascii.eqlIgnoreCase(ct.type_name, "int64") or
                std.ascii.eqlIgnoreCase(ct.type_name, "integer") or std.ascii.eqlIgnoreCase(ct.type_name, "int"))
            {
                break :blk .{ .int = .i64 };
            }
            if (std.ascii.eqlIgnoreCase(ct.type_name, "double") or
                std.ascii.eqlIgnoreCase(ct.type_name, "float64"))
            {
                break :blk .float64;
            }
            if (std.ascii.eqlIgnoreCase(ct.type_name, "varchar") or
                std.ascii.eqlIgnoreCase(ct.type_name, "text"))
            {
                break :blk .string;
            }
            if (std.ascii.eqlIgnoreCase(ct.type_name, "boolean") or
                std.ascii.eqlIgnoreCase(ct.type_name, "bool"))
            {
                break :blk .bool_;
            }
            if (std.ascii.eqlIgnoreCase(ct.type_name, "date")) break :blk .date;
            break :blk .unknown;
        },
        .func => |f| blk: {
            if (std.ascii.eqlIgnoreCase(f.name, "coalesce") or std.ascii.eqlIgnoreCase(f.name, "ifnull")) {
                var acc: ColType = .unknown;
                for (f.args) |a| {
                    const at = inferBoundType(a, branch_schema);
                    if (at == .unknown) continue;
                    if (acc == .unknown) {
                        acc = at;
                    } else if (acc.eql(at)) {
                        continue;
                    } else if (acc.isSignedInt() and at.isSignedInt()) {
                        acc = .{ .int = .i64 };
                    } else if ((acc.isSignedInt() and at == .float64) or
                        (acc == .float64 and at.isSignedInt()))
                    {
                        acc = .float64;
                    } else {
                        break :blk .unknown;
                    }
                }
                break :blk acc;
            }
            break :blk .unknown;
        },
        else => .unknown,
    };
}

fn winExprMayFault(expr: *const BoundExpr, src: TableSource) bool {
    switch (expr.*) {
        .unary => |u| {
            if (u.op == c.LP_UOP_MINUS and u.operand.* != .lit) return true;
            if (u.op != c.LP_UOP_NOT and u.op != c.LP_UOP_PLUS and u.op != c.LP_UOP_MINUS) return true;
            return winExprMayFault(u.operand, src);
        },
        .binary => |b| {
            switch (b.op) {
                c.LP_OP_AND,
                c.LP_OP_OR,
                c.LP_OP_EQ,
                c.LP_OP_NE,
                c.LP_OP_LT,
                c.LP_OP_LE,
                c.LP_OP_GT,
                c.LP_OP_GE,
                c.LP_OP_IS,
                c.LP_OP_ISNOT,
                => return winExprMayFault(b.left, src) or winExprMayFault(b.right, src),
                else => {},
            }
        },
        .between => |bt| return winExprMayFault(bt.expr, src) or
            winExprMayFault(bt.low, src) or
            winExprMayFault(bt.high, src),
        .in_list => |iv| {
            if (winExprMayFault(iv.expr, src)) return true;
            for (iv.values) |v| if (winExprMayFault(v, src)) return true;
            return false;
        },
        .func => |f| {
            if (f.win != null and std.ascii.eqlIgnoreCase(f.name, "sum")) {
                if (f.has_filter or f.distinct or f.args.len != 1 or f.args[0].* != .col_ref) return true;
                const cm = src.meta.cols[f.args[0].col_ref.ordinal];
                if (!winSumSafe(cm, src.meta.num_rows)) return true;
                for (f.win.?.partition_by) |p| if (boundExprMayFault(p, false)) return true;
                for (f.win.?.order_by) |o| if (boundExprMayFault(o.expr, false)) return true;
                return false;
            }
            if (f.win != null and std.ascii.eqlIgnoreCase(f.name, "avg")) {
                if (f.has_filter or f.distinct or f.args.len != 1 or f.args[0].* != .col_ref) return true;
                const cm = src.meta.cols[f.args[0].col_ref.ordinal];
                const ok_type = (cm.col_type.isSignedInt() and src.meta.num_rows <= std.math.maxInt(u32) - 1) or
                    cm.col_type == .float32 or cm.col_type == .float64;
                if (!ok_type) return true;
                for (f.win.?.partition_by) |p| if (boundExprMayFault(p, false)) return true;
                for (f.win.?.order_by) |o| if (boundExprMayFault(o.expr, false)) return true;
                return false;
            }
        },
        else => {},
    }
    return boundExprMayFault(expr, false);
}

const AggFaultCtx = struct {
    schema: BoundSchema,
    max_rows: ?i64,
};

fn aggCallMayFault(f: anytype, ctx: AggFaultCtx) bool {
    const af = expr_parser.resolveAggFunc(f.name) orelse return true;
    if (f.args.len != 1) return true;
    const arg = f.args[0];
    if (af == .count and arg.* == .star) return false;
    if (arg.* == .star or boundContainsAgg(arg) or boundExprMayFault(arg, false)) return true;
    const t = inferBoundType(arg, ctx.schema);
    if (t == .unknown or t == .other) return true;
    return switch (af) {
        .count => false,
        .min, .max => t == .int and t.int == .u64,
        .avg, .stddev_samp, .stddev_pop, .var_samp, .var_pop => switch (t) {
            .decimal => |d| af == .avg and d.precision > 34,
            .int => t.int == .u64,
            .float16 => true,
            else => false,
        },
        .sum => switch (t) {
            .float32, .float64 => false,
            else => blk: {
                if (arg.* != .col_ref or ctx.max_rows == null) break :blk true;
                const bc = ctx.schema.cols[arg.col_ref.ordinal];
                const cm: ColMeta = .{
                    .name = bc.name,
                    .col_type = bc.col_type,
                    .non_null = bc.non_null,
                    .has_minmax = bc.has_minmax,
                    .min_i64 = bc.min_i64,
                    .max_i64 = bc.max_i64,
                    .required_plain_i64 = bc.required_plain_i64,
                };
                break :blk !branchSumSafe(cm, ctx.max_rows.?);
            },
        },
        else => true,
    };
}

fn boundExprMayFault(expr: *const BoundExpr, allow_count_star: bool) bool {
    return boundExprMayFaultWith(expr, allow_count_star, null);
}

fn boundExprMayFaultWith(expr: *const BoundExpr, allow_count_star: bool, agg_ctx: ?AggFaultCtx) bool {
    return switch (expr.*) {
        .col_ref, .lit, .star => false,
        .unary => |u| blk: {
            if (u.op == c.LP_UOP_MINUS and u.operand.* != .lit) break :blk true;
            if (u.op != c.LP_UOP_NOT and u.op != c.LP_UOP_PLUS and u.op != c.LP_UOP_MINUS) break :blk true;
            break :blk boundExprMayFaultWith(u.operand, allow_count_star, agg_ctx);
        },
        .binary => |b| blk: {
            switch (b.op) {
                c.LP_OP_AND,
                c.LP_OP_OR,
                c.LP_OP_EQ,
                c.LP_OP_NE,
                c.LP_OP_LT,
                c.LP_OP_LE,
                c.LP_OP_GT,
                c.LP_OP_GE,
                c.LP_OP_IS,
                c.LP_OP_ISNOT,
                => {},
                c.LP_OP_MOD => {
                    if (b.left.* != .col_ref or !b.left.col_ref.col_type.isSignedInt()) break :blk true;
                    if (b.right.* != .lit or b.right.lit != .int_val) break :blk true;
                    if (b.right.lit.int_val == 0 or b.right.lit.int_val == -1) break :blk true;
                },
                c.LP_OP_LIKE => {
                    if (b.right.* != .lit or b.right.lit != .str_val) break :blk true;
                    if (b.escape != null) break :blk true;
                },
                else => break :blk true,
            }
            break :blk boundExprMayFaultWith(b.left, allow_count_star, agg_ctx) or
                boundExprMayFaultWith(b.right, allow_count_star, agg_ctx);
        },
        .between => |bt| boundExprMayFaultWith(bt.expr, allow_count_star, agg_ctx) or
            boundExprMayFaultWith(bt.low, allow_count_star, agg_ctx) or
            boundExprMayFaultWith(bt.high, allow_count_star, agg_ctx),
        .in_list => |iv| blk: {
            if (boundExprMayFaultWith(iv.expr, allow_count_star, agg_ctx)) break :blk true;
            for (iv.values) |v| {
                if (boundExprMayFaultWith(v, allow_count_star, agg_ctx)) break :blk true;
            }
            break :blk false;
        },
        .case_ => |cs| blk: {
            if (cs.operand != null and boundExprMayFaultWith(cs.operand.?, allow_count_star, agg_ctx)) break :blk true;
            for (cs.when_exprs) |w| {
                if (boundExprMayFaultWith(w, allow_count_star, agg_ctx)) break :blk true;
            }
            if (cs.else_expr != null and
                boundExprMayFaultWith(cs.else_expr.?, allow_count_star, agg_ctx)) break :blk true;
            break :blk false;
        },
        .func => |f| blk: {
            if (allow_count_star and isBoundCountStar(expr)) break :blk false;
            if (f.has_filter or f.distinct) break :blk true;
            if (agg_ctx) |ctx| if (f.win == null and expr_parser.isSqlAggName(f.name)) {
                break :blk aggCallMayFault(f, ctx);
            };
            const safe_scalar = std.ascii.eqlIgnoreCase(f.name, "coalesce") or
                std.ascii.eqlIgnoreCase(f.name, "ifnull");
            const safe_win = agg_ctx == null and f.win != null and (std.ascii.eqlIgnoreCase(f.name, "row_number") or
                std.ascii.eqlIgnoreCase(f.name, "rank") or
                std.ascii.eqlIgnoreCase(f.name, "dense_rank") or
                std.ascii.eqlIgnoreCase(f.name, "percent_rank") or
                std.ascii.eqlIgnoreCase(f.name, "cume_dist") or
                std.ascii.eqlIgnoreCase(f.name, "ntile") or
                std.ascii.eqlIgnoreCase(f.name, "lag") or
                std.ascii.eqlIgnoreCase(f.name, "lead") or
                std.ascii.eqlIgnoreCase(f.name, "first_value") or
                std.ascii.eqlIgnoreCase(f.name, "last_value") or
                std.ascii.eqlIgnoreCase(f.name, "nth_value") or
                std.ascii.eqlIgnoreCase(f.name, "count") or
                std.ascii.eqlIgnoreCase(f.name, "min") or
                std.ascii.eqlIgnoreCase(f.name, "max"));
            if (!safe_scalar and !safe_win) break :blk true;
            // The engine refuses a lag or lead default that does not fit its column: a filter that empties the input
            // must not hide that (P2-6).
            if (f.win != null and f.args.len > 2 and (std.ascii.eqlIgnoreCase(f.name, "lag") or
                std.ascii.eqlIgnoreCase(f.name, "lead")) and !lagDefaultFits(f.args[0], f.args[2])) break :blk true;
            for (f.args) |a| {
                if (boundExprMayFaultWith(a, allow_count_star, agg_ctx)) break :blk true;
            }
            if (f.win) |w| {
                for (w.partition_by) |p| {
                    if (boundExprMayFaultWith(p, allow_count_star, agg_ctx)) break :blk true;
                }
                for (w.order_by) |o| {
                    if (boundExprMayFaultWith(o.expr, allow_count_star, agg_ctx)) break :blk true;
                }
            }
            break :blk false;
        },
        else => true,
    };
}

/// Whether the engine takes this lag or lead default for the column (`engine/window.zig`): NULL; an integer within an
/// integer column's range (never negative for an unsigned one), or for a float column; a float for a float column; a
/// string for a string column.
fn lagDefaultFits(arg: *const BoundExpr, default: *const BoundExpr) bool {
    // `-1` binds as a literal.
    if (default.* != .lit or arg.* != .col_ref) return false;
    const t = arg.col_ref.col_type;
    const wide = t == .float32 or t == .float64;
    return switch (default.lit) {
        .null_val => true,
        .int_val => |v| wide or (t == .int and intFits(t.int, v)),
        .float_val => wide,
        .str_val => t == .string,
        .bool_val => false,
    };
}

fn intFits(w: IntWidth, v: i128) bool {
    const lo: i128, const hi: i128 = switch (w) {
        .i8 => .{ std.math.minInt(i8), std.math.maxInt(i8) },
        .i16 => .{ std.math.minInt(i16), std.math.maxInt(i16) },
        .i32 => .{ std.math.minInt(i32), std.math.maxInt(i32) },
        .i64 => .{ std.math.minInt(i64), std.math.maxInt(i64) },
        .u8 => .{ 0, std.math.maxInt(u8) },
        .u16 => .{ 0, std.math.maxInt(u16) },
        // UINT_32 rides the INT32 lane.
        .u32 => .{ 0, std.math.maxInt(i32) },
        // The default rides the INT64 lane.
        .u64 => .{ 0, std.math.maxInt(i64) },
    };
    return v >= lo and v <= hi;
}

fn boundContainsWindow(expr: *const BoundExpr) bool {
    return containsWindowOrFilter(false, expr);
}

fn containsWindowOrFilter(comptime include_filter: bool, expr: *const BoundExpr) bool {
    return switch (expr.*) {
        .unary => |u| containsWindowOrFilter(include_filter, u.operand),
        .binary => |b| containsWindowOrFilter(include_filter, b.left) or
            containsWindowOrFilter(include_filter, b.right) or
            (b.escape != null and containsWindowOrFilter(include_filter, b.escape.?)),
        .between => |bt| containsWindowOrFilter(include_filter, bt.expr) or
            containsWindowOrFilter(include_filter, bt.low) or containsWindowOrFilter(include_filter, bt.high),
        .in_list => |iv| blk: {
            if (containsWindowOrFilter(include_filter, iv.expr)) break :blk true;
            for (iv.values) |v| if (containsWindowOrFilter(include_filter, v)) break :blk true;
            break :blk false;
        },
        .cast => |ct| containsWindowOrFilter(include_filter, ct.expr),
        .case_ => |cs| blk: {
            if (cs.operand != null and containsWindowOrFilter(include_filter, cs.operand.?)) break :blk true;
            for (cs.when_exprs) |w| if (containsWindowOrFilter(include_filter, w)) break :blk true;
            if (cs.else_expr != null and containsWindowOrFilter(include_filter, cs.else_expr.?)) break :blk true;
            break :blk false;
        },
        .func => |f| blk: {
            if (f.win != null or (include_filter and f.has_filter)) break :blk true;
            for (f.args) |a| if (containsWindowOrFilter(include_filter, a)) break :blk true;
            break :blk false;
        },
        else => false,
    };
}

fn collectBoundRefs(
    arena: std.mem.Allocator,
    expr: *const BoundExpr,
    out: *std.ArrayList(BoundRef),
) error{OutOfMemory}!void {
    switch (expr.*) {
        .col_ref => |r| {
            for (out.items) |prev| if (prev.rel == r.rel and prev.ordinal == r.ordinal) return;
            try out.append(arena, r);
        },
        .unary => |u| try collectBoundRefs(arena, u.operand, out),
        .binary => |b| {
            try collectBoundRefs(arena, b.left, out);
            try collectBoundRefs(arena, b.right, out);
            if (b.escape) |esc| try collectBoundRefs(arena, esc, out);
        },
        .between => |bt| {
            try collectBoundRefs(arena, bt.expr, out);
            try collectBoundRefs(arena, bt.low, out);
            try collectBoundRefs(arena, bt.high, out);
        },
        .in_list => |iv| {
            try collectBoundRefs(arena, iv.expr, out);
            for (iv.values) |v| try collectBoundRefs(arena, v, out);
        },
        .cast => |ct| try collectBoundRefs(arena, ct.expr, out),
        .case_ => |cs| {
            if (cs.operand) |opd| try collectBoundRefs(arena, opd, out);
            for (cs.when_exprs) |w| try collectBoundRefs(arena, w, out);
            if (cs.else_expr) |el| try collectBoundRefs(arena, el, out);
        },
        .func => |f| {
            for (f.args) |a| try collectBoundRefs(arena, a, out);
            if (f.win) |w| {
                for (w.partition_by) |p| try collectBoundRefs(arena, p, out);
                for (w.order_by) |o| try collectBoundRefs(arena, o.expr, out);
            }
        },
        else => {},
    }
}

fn collectBoundWindows(
    arena: std.mem.Allocator,
    expr: *const BoundExpr,
    out: *std.ArrayList(*const BoundExpr),
) error{OutOfMemory}!void {
    switch (expr.*) {
        .func => |f| {
            if (f.win != null) {
                try out.append(arena, expr);
                return;
            }
            for (f.args) |a| try collectBoundWindows(arena, a, out);
        },
        .unary => |u| try collectBoundWindows(arena, u.operand, out),
        .binary => |b| {
            try collectBoundWindows(arena, b.left, out);
            try collectBoundWindows(arena, b.right, out);
        },
        .between => |bt| {
            try collectBoundWindows(arena, bt.expr, out);
            try collectBoundWindows(arena, bt.low, out);
            try collectBoundWindows(arena, bt.high, out);
        },
        .in_list => |iv| {
            try collectBoundWindows(arena, iv.expr, out);
            for (iv.values) |v| try collectBoundWindows(arena, v, out);
        },
        .cast => |ct| try collectBoundWindows(arena, ct.expr, out),
        .case_ => |cs| {
            if (cs.operand) |opd| try collectBoundWindows(arena, opd, out);
            for (cs.when_exprs) |w| try collectBoundWindows(arena, w, out);
            if (cs.else_expr) |el| try collectBoundWindows(arena, el, out);
        },
        else => {},
    }
}

/// An aggregate of the user's outer query and the synthetic column that holds it.
const AggSubst = struct {
    bound_node: *const BoundExpr,
    synth_col: []const u8,
};

// ---------------------------------------------------------------------------
// Envelope, Schema Binding & Result Column Helpers
// ---------------------------------------------------------------------------

const Envelope = struct {
    outer: *c.LpNode,
    inner: *c.LpNode,
    cte_name: ?[]const u8 = null,
    sub_alias: ?[]const u8 = null,
    /// Qualifier as baseline `sql_parser.zig` sees it (keeps raw quotes when quoted so qualified refs decline).
    outer_qualifier: ?[]const u8 = null,
};

fn unwrapEnvelope(arena: std.mem.Allocator, root: *c.LpNode, parser_text: []const u8) ?Envelope {
    if (root.kind != c.LP_STMT_SELECT) return null;
    const sel = root.u.select;
    const from: *c.LpNode = sel.from orelse return null;
    if (sel.with != null) {
        const w = sel.with.*.u.with;
        if (w.recursive != 0 or w.ctes.count != 1) return null;
        const cte: *c.LpNode = w.ctes.items[0] orelse return null;
        if (cte.u.cte.columns.count != 0) return null;
        if (from.kind != c.LP_FROM_TABLE or from.u.from_table.schema != null) return null;
        if (from.u.from_table.single_quoted != 0) return null;
        const cte_name = parseSqlAlias(arena, spanOrEmpty(cte.u.cte.name)) catch return null;
        const tbl_name = spanOrEmpty(from.u.from_table.name);
        if (!std.ascii.eqlIgnoreCase(cte_name, tbl_name)) return null;
        const sub_al: ?[]const u8 = if (from.u.from_table.alias != null)
            spanOrEmpty(from.u.from_table.alias)
        else
            null;
        const from_is_quoted = from.pos.offset < parser_text.len and
            (parser_text[from.pos.offset] == '"' or parser_text[from.pos.offset] == '[' or
                parser_text[from.pos.offset] == '`');
        const outer_qual: ?[]const u8 = if (sub_al) |al|
            al
        else if (from_is_quoted)
            null
        else
            tbl_name;
        return .{
            .outer = root,
            .inner = cte.u.cte.select orelse return null,
            .cte_name = cte_name,
            .sub_alias = sub_al,
            .outer_qualifier = outer_qual,
        };
    }
    if (from.kind == c.LP_FROM_SUBQUERY) {
        const raw_sub_al: ?[]const u8 = if (from.u.from_subquery.alias != null)
            spanOrEmpty(from.u.from_subquery.alias)
        else
            null;
        const sub_al: ?[]const u8 = if (raw_sub_al) |ra|
            parseSqlAlias(arena, ra) catch return null
        else
            null;
        return .{
            .outer = root,
            .inner = from.u.from_subquery.select orelse return null,
            .cte_name = null,
            .sub_alias = sub_al,
            .outer_qualifier = sub_al,
        };
    }
    return null;
}

const TableSource = struct {
    path: []const u8,
    meta: TableMeta,
    schema: BoundSchema,
};

fn bindBaseSource(
    arena: std.mem.Allocator,
    sel_node: *const c.LpNode,
    forbidden_cte: ?[]const u8,
    rel_id: RelationId,
    provider: SchemaProvider,
) ?TableSource {
    if (sel_node.kind != c.LP_STMT_SELECT) return null;
    if (sel_node.u.select.with != null) return null;
    const from: *c.LpNode = sel_node.u.select.from orelse return null;
    if (from.kind != c.LP_FROM_TABLE or from.u.from_table.schema != null or
        from.u.from_table.func_args.count != 0)
    {
        return null;
    }
    const raw_path = spanOrEmpty(from.u.from_table.name);
    if (raw_path.len == 0) return null;
    if (forbidden_cte) |cname| {
        if (std.ascii.eqlIgnoreCase(raw_path, cname)) return null;
    }
    const meta = provider.get(arena, raw_path) orelse return null;
    const tbl_al: ?[]const u8 = if (from.u.from_table.alias != null)
        spanOrEmpty(from.u.from_table.alias)
    else
        null;
    const qual = tableQualifierFromPath(raw_path, tbl_al);
    var bcols: std.ArrayList(BoundCol) = .empty;
    addMetaCols(arena, &bcols, meta, null) catch return null;
    return .{
        .path = raw_path,
        .meta = meta,
        .schema = .{ .rel_id = rel_id, .qualifier = qual, .cols = bcols.items },
    };
}

const BoundSelectItem = struct {
    expr: *const BoundExpr,
    out_name: []const u8,
    explicit_alias: bool,
};

fn hasDuplicateOutputNames(items: []const BoundSelectItem) bool {
    for (items, 0..) |it, idx| {
        for (items[0..idx]) |prev| {
            if (std.ascii.eqlIgnoreCase(prev.out_name, it.out_name)) return true;
        }
    }
    return false;
}

fn bindSelectList(
    arena: std.mem.Allocator,
    items: c.LpNodeList,
    schema: BoundSchema,
    guard: stack_guard.Guard,
    allow_star: bool,
    reject_unaliased_qualified: bool,
) ![]BoundSelectItem {
    const n: usize = @intCast(items.count);
    if (n == 0) return error.UnsupportedSyntax;
    var out = try arena.alloc(BoundSelectItem, n);
    for (0..n) |i| {
        const rc: *c.LpNode = items.items[i] orelse return error.UnsupportedSyntax;
        const expr_node: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return error.UnsupportedSyntax
        else
            rc;
        if (expr_node.kind == c.LP_EXPR_STAR) {
            if (!allow_star) return error.UnsupportedSyntax;
            return error.UnsupportedSyntax;
        }
        const has_al = rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null;
        // Baseline `sql_windows.zig` requires an alias on qualified column refs (`t.k`) in window SELECT lists.
        if (reject_unaliased_qualified and !has_al and expr_node.kind == c.LP_EXPR_COLUMN_REF and
            expr_node.u.column_ref.table != null)
        {
            return error.UnaliasedExpr;
        }
        const be = try bindExpr(arena, expr_node, schema, guard);
        const out_name = if (has_al)
            try parseResultAlias(arena, spanOrEmpty(rc.u.result_column.alias))
        else switch (be.*) {
            .col_ref => |r| r.name,
            else => return error.UnaliasedExpr,
        };
        out[i] = .{ .expr = be, .out_name = out_name, .explicit_alias = has_al };
    }
    return out;
}

fn bindOrderByList(
    arena: std.mem.Allocator,
    order_list: c.LpNodeList,
    schema: BoundSchema,
    aliases: []const OutputAlias,
    mode: OrderAliasMode,
    guard: stack_guard.Guard,
) BindError![]BoundOrderTerm {
    const n: usize = @intCast(order_list.count);
    var out = try arena.alloc(BoundOrderTerm, n);
    for (0..n) |i| {
        const ot_node: *c.LpNode = order_list.items[i] orelse return error.UnsupportedSyntax;
        if (ot_node.kind != c.LP_ORDER_TERM) return error.UnsupportedSyntax;
        const ot = ot_node.u.order_term;
        const oe: *c.LpNode = ot.expr orelse return error.UnsupportedSyntax;
        if (oe.kind == c.LP_EXPR_LITERAL_INT) return error.UnsupportedSyntax;
        // Baseline resolves SELECT aliases ONLY for a top-level bare unqualified column ref in ORDER BY.
        var be_opt: ?*const BoundExpr = null;
        if (oe.kind == c.LP_EXPR_COLUMN_REF and oe.u.column_ref.schema == null and oe.u.column_ref.table == null) {
            const col_name = spanOrEmpty(oe.u.column_ref.column);
            if (col_name.len == 0) return error.UnboundColumn;
            be_opt = try findOrderAlias(aliases, col_name, mode);
        }
        const be = be_opt orelse try bindExpr(arena, oe, schema, guard);
        out[i] = .{ .expr = be, .direction = ot.direction, .nulls = ot.nulls };
    }
    return out;
}

const BoundLimit = struct {
    limit: i64,
    offset: i64,
};

fn parseLimitClause(limit_node: [*c]c.LpNode) !?BoundLimit {
    if (limit_node == null) return null;
    const lm = limit_node.*.u.limit;
    const cnt_n: *c.LpNode = lm.count orelse return error.UnsupportedSyntax;
    const cnt_lit = parseLitNode(cnt_n) orelse return error.UnsupportedSyntax;
    if (cnt_lit != .int_val) return error.UnsupportedSyntax;
    const limit_k = std.math.cast(i64, cnt_lit.int_val) orelse return error.UnsupportedSyntax;
    if (limit_k < 0) return error.UnsupportedSyntax;

    var offset_m: i64 = 0;
    if (lm.offset != null) {
        const off_n: *c.LpNode = lm.offset;
        const off_lit = parseLitNode(off_n) orelse return error.UnsupportedSyntax;
        if (off_lit != .int_val) return error.UnsupportedSyntax;
        offset_m = std.math.cast(i64, off_lit.int_val) orelse return error.UnsupportedSyntax;
        if (offset_m < 0) return error.UnsupportedSyntax;
    }
    return .{ .limit = limit_k, .offset = offset_m };
}

fn buildOutputSchemaAndAliases(
    arena: std.mem.Allocator,
    items: []const BoundSelectItem,
    in_schema: BoundSchema,
    rel_id: RelationId,
    qualifier: ?[]const u8,
) error{OutOfMemory}!struct { schema: BoundSchema, aliases: []OutputAlias } {
    var bcols = try arena.alloc(BoundCol, items.len);
    var als = try arena.alloc(OutputAlias, items.len);
    for (items, 0..) |it, idx| {
        const bt = inferBoundType(it.expr, in_schema);
        const nn = if (it.expr.* == .col_ref) in_schema.cols[it.expr.col_ref.ordinal].non_null else false;
        bcols[idx] = .{
            .name = it.out_name,
            .col_type = bt,
            .non_null = nn,
            .src_col_name = if (it.expr.* == .col_ref) in_schema.cols[it.expr.col_ref.ordinal].name else null,
        };
        als[idx] = .{ .alias = it.out_name, .expr = it.expr };
    }
    return .{
        .schema = .{ .rel_id = rel_id, .qualifier = qualifier, .cols = bcols },
        .aliases = als,
    };
}

fn buildBoundAliasesFromOuter(
    arena: std.mem.Allocator,
    items: []const BoundSelectItem,
    mode: OrderAliasMode,
) error{OutOfMemory}![]OutputAlias {
    var als: std.ArrayList(OutputAlias) = .empty;
    for (items) |it| {
        if (mode == .explicit_only and !it.explicit_alias) continue;
        try als.append(arena, .{ .alias = it.out_name, .expr = it.expr });
    }
    return als.toOwnedSlice(arena);
}

fn bindErrorReason(err: anyerror) []const u8 {
    return switch (err) {
        error.UnboundColumn => "unbound_column",
        error.AmbiguousColumn => "ambiguous_column",
        error.OutOfMemory => "out_of_memory",
        error.QueryTooDeep => "query_too_deep",
        error.UnaliasedExpr => "unaliased_inner_expr",
        else => "unsupported_syntax",
    };
}

// ---------------------------------------------------------------------------
// Rule 1: Partition-constant predicate pushdown (D19)
// ---------------------------------------------------------------------------

fn intersectWindowPartitions(
    arena: std.mem.Allocator,
    win_nodes: []const *const BoundExpr,
    out: *std.ArrayList(*const BoundExpr),
) ?[]const u8 {
    for (win_nodes, 0..) |wn, wi| {
        const win = wn.func.win orelse return "unsupported_syntax";
        if (win.has_named_spec) return "unsupported_syntax";
        if (win.partition_by.len == 0) return "unpartitioned_live_window";
        if (wi == 0) {
            for (win.partition_by) |pe| out.append(arena, pe) catch return "out_of_memory";
        } else {
            var k: usize = out.items.len;
            while (k > 0) {
                k -= 1;
                var found = false;
                for (win.partition_by) |pe| {
                    if (boundExprEqual(out.items[k], pe)) {
                        found = true;
                        break;
                    }
                }
                if (!found) _ = out.orderedRemove(k);
            }
        }
    }
    if (out.items.len == 0) return "incompatible_live_window_partitions";
    return null;
}

fn isExactKeyType(ct: ColType) bool {
    return switch (ct) {
        .int, .decimal, .string, .bool_, .date, .timestamp, .time => true,
        .float16, .float32, .float64, .other, .unknown => false,
    };
}

/// Whether a conjunct keeps or drops whole partitions of every window, so it may run below them: each column it reads
/// is a partition key they all share (through the derived table's `items`, when there is one). It must read the column
/// itself: the scan refuses a filter over an inner item computed from it (P2-3a) or over a FLOAT16 column (P2-2).
fn pushable(
    arena: std.mem.Allocator,
    conj: *const BoundExpr,
    common: []const *const BoundExpr,
    items: ?[]const BoundSelectItem,
    reject_floats: bool,
) error{OutOfMemory}!bool {
    var refs: std.ArrayList(BoundRef) = .empty;
    try collectBoundRefs(arena, conj, &refs);
    if (refs.items.len == 0) return false;
    for (refs.items) |r| {
        var direct: BoundExpr = .{ .col_ref = r };
        const e: *const BoundExpr = if (items) |its| its[r.ordinal].expr else &direct;
        if (e.* != .col_ref) return false;
        if (reject_floats) {
            if (!isExactKeyType(e.col_ref.col_type)) return false;
        } else if (e.col_ref.col_type == .float16) {
            return false;
        }
        for (common) |cp| {
            if (boundExprEqual(e, cp)) break;
        } else return false;
    }
    return true;
}

/// The conjuncts of `node`, in order, as the user's own nodes.
fn splitNodeAnd(arena: std.mem.Allocator, node: *c.LpNode, out: *std.ArrayList(*c.LpNode)) error{OutOfMemory}!void {
    if (node.kind == c.LP_EXPR_BINARY_OP and node.u.binary.op == c.LP_OP_AND) {
        try splitNodeAnd(arena, node.u.binary.left, out);
        try splitNodeAnd(arena, node.u.binary.right, out);
        return;
    }
    try out.append(arena, node);
}

/// Append `prefix` and `node` unparsed.
fn unparseInto(
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    out: *std.ArrayList(u8),
    prefix: []const u8,
    node: [*c]c.LpNode,
) error{OutOfMemory}!void {
    try out.appendSlice(arena, prefix);
    try out.appendSlice(arena, std.mem.span(c.lp_ast_to_sql(node, lp) orelse return error.OutOfMemory));
}

fn prepareErrorReason(err: PrepareError) []const u8 {
    return switch (err) {
        error.OutOfMemory => "out_of_memory",
        error.SelectAliasRequired => "unaliased_outer_expression",
        error.QueryTooDeep => "query_too_deep",
        error.UnsupportedSyntax => "unsupported_syntax",
    };
}

fn tryRule1Qualify(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    qualify_node: *c.LpNode,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    if (root.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const sel = root.u.select;

    if (sel.with != null or sel.group_by.count > 0 or sel.having != null or
        sel.distinct != 0 or sel.window_defs.count > 0)
    {
        return decline("outer_has_grouping_or_distinct");
    }

    const src = bindBaseSource(arena, root, null, 0, provider) orelse
        return decline("inner_source_not_base_table");

    const in_where: ?*const BoundExpr = if (sel.where != null)
        bindExpr(arena, sel.where, src.schema, guard) catch |e| return decline(bindErrorReason(e))
    else
        null;
    if (in_where != null) {
        if (boundContainsWindow(in_where.?)) return decline("unsupported_syntax");
        if (boundExprMayFault(in_where.?, false)) return decline("inner_expr_may_fault");
    }

    const sel_items = bindSelectList(arena, sel.result_columns, src.schema, guard, false, true) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(sel_items)) return decline("duplicate_output_column");

    var win_nodes: std.ArrayList(*const BoundExpr) = .empty;
    for (sel_items) |it| {
        if (winExprMayFault(it.expr, src)) return decline("inner_expr_may_fault");
        collectBoundWindows(arena, it.expr, &win_nodes) catch return decline("out_of_memory");
    }

    const q_scope: QualifyAliasScope = .{ .meta = src.meta, .items = sel_items };
    var conj_nodes: std.ArrayList(*c.LpNode) = .empty;
    splitNodeAnd(arena, qualify_node, &conj_nodes) catch return decline("out_of_memory");
    const conjuncts = arena.alloc(*const BoundExpr, conj_nodes.items.len) catch return decline("out_of_memory");
    for (conj_nodes.items, conjuncts) |n, *b| {
        b.* = bindExprWith(arena, n, src.schema, q_scope, guard) catch |e| return decline(bindErrorReason(e));
        collectBoundWindows(arena, b.*, &win_nodes) catch return decline("out_of_memory");
    }

    const os_als = buildBoundAliasesFromOuter(arena, sel_items, .bare_window_all) catch return decline("out_of_memory");
    const os_order = bindOrderByList(arena, sel.order_by, src.schema, os_als, .bare_window_all, guard) catch |e|
        return decline(bindErrorReason(e));
    for (os_order) |ot| {
        if (winExprMayFault(ot.expr, src)) return decline("inner_expr_may_fault");
        collectBoundWindows(arena, ot.expr, &win_nodes) catch return decline("out_of_memory");
    }
    _ = parseLimitClause(sel.limit) catch return decline("unsupported_syntax");

    if (win_nodes.items.len == 0) return null;
    for (win_nodes.items) |wn| {
        if (winExprMayFault(wn, src)) return decline("inner_expr_may_fault");
    }

    var common_part: std.ArrayList(*const BoundExpr) = .empty;
    if (intersectWindowPartitions(arena, win_nodes.items, &common_part)) |reason| return decline(reason);

    var pushed: ?*c.LpNode = null;
    var residual: ?*c.LpNode = null;
    var residual_faults = false;
    // SELECT aliases a pushed conjunct reads become the items they name: WHERE cannot see an alias.
    var sub: Substitute = .{ .lp = lp, .schema = src.schema, .items = sel.result_columns };
    sub.qualify = q_scope;
    for (conj_nodes.items, conjuncts) |node, conj| {
        const copy: *c.LpNode = c.lp_node_clone(lp, node) orelse return decline("out_of_memory");
        sub.computed = false;
        if (!boundContainsWindow(conj) and !boundExprMayFault(conj, false) and
            pushable(arena, conj, common_part.items, null, false) catch return decline("out_of_memory"))
        {
            if (!sub.run(copy)) return decline("out_of_memory");
            // The scan filters a column, not an expression an alias names (P2-3a): that conjunct stays.
            if (!sub.computed) {
                pushed = andNodes(lp, pushed, copy) catch return decline("out_of_memory");
                continue;
            }
        }
        residual_faults = residual_faults or winExprMayFault(conj, src);
        const kept: *c.LpNode = c.lp_node_clone(lp, node) orelse return decline("out_of_memory");
        residual = andNodes(lp, residual, kept) catch return decline("out_of_memory");
    }
    if (pushed == null) return decline("no_partition_constant_conjunct");
    if (residual_faults) return decline("outer_where_may_fault_reorder");

    // The user's query with the pushed conjuncts in its WHERE. The unparser has no QUALIFY, so the rest of the
    // QUALIFY goes between the WHERE and the user's own ORDER BY and LIMIT.
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return decline("out_of_memory");
    prepareForUnparse(arena, lp, q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const qs = &q.u.select;
    qs.where = andNodes(lp, qs.where, pushed) catch return decline("out_of_memory");
    const order = qs.order_by;
    const limit = qs.limit;
    qs.order_by.count = 0;
    qs.limit = null;
    var out: std.ArrayList(u8) = .empty;
    unparseInto(arena, lp, &out, "", q) catch return decline("out_of_memory");
    if (residual) |r| unparseInto(arena, lp, &out, " QUALIFY ", r) catch return decline("out_of_memory");
    for (0..@intCast(order.count)) |i| {
        unparseInto(arena, lp, &out, if (i == 0) " ORDER BY " else ", ", order.items[i]) catch
            return decline("out_of_memory");
    }
    if (limit != null) unparseInto(arena, lp, &out, "", limit) catch return decline("out_of_memory");

    return .{
        .rule = .window_partition_constant_predicate_pushdown,
        .reason = "pushed_partition_constant_qualify_predicate_below_windows",
        .action = .{ .rewritten_sql = .{ .sql = out.items, .preserve_required_i64 = false } },
    };
}

fn tryRule1(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    const env = unwrapEnvelope(arena, root, parser_text) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = env.outer.u.select;
    const ins = env.inner.u.select;

    if (os.where == null) return null;
    if (os.group_by.count > 0 or os.having != null or os.distinct != 0) {
        return decline("outer_has_grouping_or_distinct");
    }
    if (ins.group_by.count > 0 or ins.having != null or ins.distinct != 0) {
        return decline("inner_has_grouping_or_distinct");
    }
    if (ins.limit != null or ins.order_by.count > 0) return decline("inner_has_limit_or_offset");

    const src = bindBaseSource(arena, env.inner, env.cte_name, 0, provider) orelse
        return decline("inner_source_not_base_table");

    // Bind ALL inner expressions (even unused ones) against `src.schema` so bad column refs preserve errors.
    const in_where: ?*const BoundExpr = if (ins.where != null)
        bindExpr(arena, ins.where, src.schema, guard) catch |e| return decline(bindErrorReason(e))
    else
        null;
    if (in_where != null and boundExprMayFault(in_where.?, false)) {
        return decline("inner_expr_may_fault");
    }

    const in_items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, true) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(in_items)) return decline("duplicate_output_column");

    var win_nodes: std.ArrayList(*const BoundExpr) = .empty;
    for (in_items) |it| {
        if (winExprMayFault(it.expr, src)) return decline("inner_expr_may_fault");
        var local_wins: std.ArrayList(*const BoundExpr) = .empty;
        collectBoundWindows(arena, it.expr, &local_wins) catch return decline("out_of_memory");
        const has_w = local_wins.items.len > 0;
        if (has_w) {
            if (local_wins.items.len != 1 or it.expr != local_wins.items[0]) {
                return decline("complex_window_expr");
            }
            win_nodes.append(arena, it.expr) catch return decline("out_of_memory");
        }
    }
    if (win_nodes.items.len == 0) return null;

    // Bind outer schema, projections, WHERE, and ORDER BY against the inner output schema.
    const derived = buildOutputSchemaAndAliases(arena, in_items, src.schema, 1, env.outer_qualifier) catch
        return decline("out_of_memory");

    const os_items = bindSelectList(arena, os.result_columns, derived.schema, guard, false, false) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(os_items)) return decline("duplicate_output_column");
    for (os_items) |it| {
        if (boundContainsWindow(it.expr)) return decline("outer_contains_window");
    }
    var conj_nodes: std.ArrayList(*c.LpNode) = .empty;
    splitNodeAnd(arena, os.where, &conj_nodes) catch return decline("out_of_memory");
    const conjuncts = arena.alloc(*const BoundExpr, conj_nodes.items.len) catch return decline("out_of_memory");
    for (conj_nodes.items, conjuncts) |n, *b| {
        b.* = bindExpr(arena, n, derived.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundContainsWindow(b.*)) return decline("outer_contains_window");
    }

    const os_als = buildBoundAliasesFromOuter(arena, os_items, .explicit_only) catch return decline("out_of_memory");
    _ = bindOrderByList(arena, os.order_by, derived.schema, os_als, .explicit_only, guard) catch |e|
        return decline(bindErrorReason(e));
    _ = parseLimitClause(os.limit) catch return decline("unsupported_syntax");

    // Compute intersection of all live window PARTITION BY bound expression sets.
    var common_part: std.ArrayList(*const BoundExpr) = .empty;
    if (intersectWindowPartitions(arena, win_nodes.items, &common_part)) |reason| return decline(reason);

    // The user's query, unparsed, with each pushed conjunct in the inner WHERE reading the inner items it names.
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return decline("out_of_memory");
    prepareForUnparse(arena, lp, q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const q_inner: *c.LpNode = if (env.cte_name != null)
        q.u.select.with.*.u.with.ctes.items[0].*.u.cte.select
    else
        q.u.select.from.*.u.from_subquery.select;
    var sub: Substitute = .{ .lp = lp, .schema = derived.schema, .items = ins.result_columns };
    var residual: ?*c.LpNode = null;
    var residual_faults = false;
    var any_pushed = false;
    for (conj_nodes.items, conjuncts) |node, conj| {
        const copy: *c.LpNode = c.lp_node_clone(lp, node) orelse return decline("out_of_memory");
        if (!boundExprMayFault(conj, false) and
            pushable(arena, conj, common_part.items, in_items, false) catch return decline("out_of_memory"))
        {
            if (!sub.run(copy)) return decline("out_of_memory");
            q_inner.u.select.where = andNodes(lp, q_inner.u.select.where, copy) catch return decline("out_of_memory");
            any_pushed = true;
        } else {
            residual_faults = residual_faults or boundExprMayFault(conj, false);
            residual = andNodes(lp, residual, copy) catch return decline("out_of_memory");
        }
    }
    if (!any_pushed) return decline("no_partition_constant_conjunct");
    if (residual_faults) return decline("outer_where_may_fault_reorder");
    q.u.select.where = residual;
    const rewritten = unparsed(arena, lp, q) orelse return decline("out_of_memory");

    return .{
        .rule = .window_partition_constant_predicate_pushdown,
        .reason = "pushed_partition_constant_predicate_below_windows",
        .action = .{ .rewritten_sql = .{ .sql = rewritten, .preserve_required_i64 = false } },
    };
}

// ---------------------------------------------------------------------------
// Rule 2: Partial aggregation through disjoint tagged UNION ALL branches (D39)
// ---------------------------------------------------------------------------

fn collectUnionAllLeaves(
    arena: std.mem.Allocator,
    node: *c.LpNode,
    out: *std.ArrayList(*c.LpNode),
    guard: stack_guard.Guard,
) error{ OutOfMemory, NotUnionAll }!void {
    if (!guard.ok()) return error.NotUnionAll;
    if (node.kind == c.LP_COMPOUND_SELECT) {
        const cs = node.u.compound;
        if (cs.op != c.LP_COMPOUND_UNION_ALL) return error.NotUnionAll;
        try collectUnionAllLeaves(arena, cs.left orelse return error.NotUnionAll, out, guard);
        try collectUnionAllLeaves(arena, cs.right orelse return error.NotUnionAll, out, guard);
        return;
    }
    if (node.kind != c.LP_STMT_SELECT) return error.NotUnionAll;
    try out.append(arena, node);
}

fn aggFuncNameSupported(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "count") or
        std.ascii.eqlIgnoreCase(name, "sum") or
        std.ascii.eqlIgnoreCase(name, "min") or
        std.ascii.eqlIgnoreCase(name, "max");
}

fn collectBoundAggCalls(
    arena: std.mem.Allocator,
    expr: *const BoundExpr,
    out: *std.ArrayList(*const BoundExpr),
    guard: stack_guard.Guard,
) error{ OutOfMemory, BadAgg, FaultRisk }!void {
    if (!guard.ok()) return error.BadAgg;
    switch (expr.*) {
        .col_ref, .lit, .star => {},
        .unary => |u| {
            if (u.op == c.LP_UOP_MINUS and u.operand.* != .lit) return error.FaultRisk;
            if (u.op != c.LP_UOP_NOT and u.op != c.LP_UOP_PLUS and u.op != c.LP_UOP_MINUS) return error.FaultRisk;
            try collectBoundAggCalls(arena, u.operand, out, guard);
        },
        .binary => |b| {
            switch (b.op) {
                c.LP_OP_AND,
                c.LP_OP_OR,
                c.LP_OP_EQ,
                c.LP_OP_NE,
                c.LP_OP_LT,
                c.LP_OP_LE,
                c.LP_OP_GT,
                c.LP_OP_GE,
                c.LP_OP_IS,
                c.LP_OP_ISNOT,
                => {},
                else => return error.FaultRisk,
            }
            try collectBoundAggCalls(arena, b.left, out, guard);
            try collectBoundAggCalls(arena, b.right, out, guard);
        },
        .func => |f| {
            if (f.win != null) return error.BadAgg;
            if (aggFuncNameSupported(f.name)) {
                if (f.distinct or f.has_filter or f.args.len != 1) return error.BadAgg;
                const arg = f.args[0];
                if (boundContainsAgg(arg)) return error.BadAgg;
                if (arg.* != .star) {
                    if (boundExprMayFault(arg, false)) return error.FaultRisk;
                } else if (!std.ascii.eqlIgnoreCase(f.name, "count")) {
                    return error.BadAgg;
                }
                for (out.items) |existing| {
                    if (boundExprEqual(existing, expr)) return;
                }
                try out.append(arena, expr);
                return;
            }
            return error.BadAgg;
        },
        .cast => return error.FaultRisk,
        else => return error.BadAgg,
    }
}

fn boundContainsAgg(expr: *const BoundExpr) bool {
    return switch (expr.*) {
        .func => true,
        .unary => |u| boundContainsAgg(u.operand),
        .binary => |b| boundContainsAgg(b.left) or boundContainsAgg(b.right),
        .cast => |ct| boundContainsAgg(ct.expr),
        .between => |bt| boundContainsAgg(bt.expr) or boundContainsAgg(bt.low) or boundContainsAgg(bt.high),
        .in_list => |iv| blk: {
            if (boundContainsAgg(iv.expr)) break :blk true;
            for (iv.values) |v| if (boundContainsAgg(v)) break :blk true;
            break :blk false;
        },
        else => false,
    };
}

fn unifyBranchColTypes(a: ColType, b: ColType) ?ColType {
    // The scan cannot filter FLOAT16, which staging widens (P2-2).
    if (a == .unknown or b == .unknown or a == .float16 or b == .float16) return null;
    if (a.isUnsignedInt() or b.isUnsignedInt()) {
        return if (a.eql(b)) a else null;
    }
    // Signed integers widen exactly. An integer and a float do not: each branch would group and filter values the
    // union then rounds together (P0-2).
    if (a.isSignedInt() and b.isSignedInt()) return .{ .int = .i64 };
    return if (a.eql(b)) a else null;
}

/// How a branch fills a union column, for a set operation that requires the same repetition in every branch: a
/// literal, a REQUIRED column or an OPTIONAL one. Anything else is not compared.
fn branchRepetition(br: BoundUnionBranch, ci: usize) ?u2 {
    return switch (br.items[ci].expr.*) {
        .lit => 2,
        .col_ref => |r| @intFromBool(br.src.meta.cols[r.ordinal].required),
        else => null,
    };
}

/// Whether a conjunct of `e` reads no column: the coded GROUP BY fold skips a column-free filter (P0-1).
fn constantConjunct(arena: std.mem.Allocator, e: *const BoundExpr) error{OutOfMemory}!bool {
    if (e.* == .binary and e.binary.op == c.LP_OP_AND)
        return try constantConjunct(arena, e.binary.left) or try constantConjunct(arena, e.binary.right);
    var refs: std.ArrayList(BoundRef) = .empty;
    try collectBoundRefs(arena, e, &refs);
    return refs.items.len == 0;
}

fn branchSumSafe(cm: ColMeta, num_rows: i64) bool {
    if (cm.col_type.isFloat()) return false;
    if (cm.col_type.isSignedInt()) {
        if (!cm.has_minmax) return false;
        if (num_rows <= 0) return true;
        const abs_lo: i128 = if (cm.min_i64 < 0) -@as(i128, cm.min_i64) else @as(i128, cm.min_i64);
        const abs_hi: i128 = if (cm.max_i64 < 0) -@as(i128, cm.max_i64) else @as(i128, cm.max_i64);
        const max_abs: i128 = @max(abs_lo, abs_hi);
        const total = std.math.mul(i128, max_abs, @as(i128, num_rows)) catch return false;
        return total <= std.math.maxInt(i64);
    }
    if (cm.col_type == .decimal) {
        if (num_rows <= 0) return true;
        const p: i32 = cm.col_type.decimal.precision;
        if (p <= 0 or p > 38) return false;
        var max_mag: i128 = 1;
        for (0..@intCast(p)) |_| {
            max_mag = std.math.mul(i128, max_mag, 10) catch return false;
        }
        max_mag -= 1;
        const total = std.math.mul(i128, max_mag, @as(i128, num_rows)) catch return false;
        var limit_38: i128 = 1;
        for (0..38) |_| limit_38 *= 10;
        return total <= limit_38 - 1;
    }
    return false;
}

const BoundUnionBranch = struct {
    src: TableSource,
    where: ?*const BoundExpr,
    items: []BoundSelectItem,
};

fn synthColName(
    arena: std.mem.Allocator,
    prefix: []const u8,
    idx: usize,
    branches: []const BoundUnionBranch,
    extra_forbidden: []const []const u8,
) error{OutOfMemory}![]const u8 {
    var bump: usize = 0;
    while (true) : (bump += 1) {
        const cand = if (bump == 0)
            try std.fmt.allocPrint(arena, "{s}{d}", .{ prefix, idx })
        else
            try std.fmt.allocPrint(arena, "{s}_{d}_{d}", .{ prefix, bump, idx });
        var clash = false;
        for (branches) |br| {
            if (br.src.meta.hasColIgnoreCase(cand)) {
                clash = true;
                break;
            }
        }
        if (!clash) {
            for (extra_forbidden) |ex| {
                if (std.ascii.eqlIgnoreCase(ex, cand)) {
                    clash = true;
                    break;
                }
            }
        }
        if (!clash) return cand;
    }
}

fn havingPushableToBranch(
    expr: *const BoundExpr,
    non_tag_gb: []const ColOrdinal,
    agg_subst: []const AggSubst,
) bool {
    for (agg_subst) |am| if (boundExprEqual(am.bound_node, expr)) return true;
    return switch (expr.*) {
        .lit => true,
        .col_ref => |r| blk: {
            for (non_tag_gb) |gk| if (gk == r.ordinal) break :blk true;
            break :blk false;
        },
        .unary => |u| havingPushableToBranch(u.operand, non_tag_gb, agg_subst),
        .binary => |b| havingPushableToBranch(b.left, non_tag_gb, agg_subst) and
            havingPushableToBranch(b.right, non_tag_gb, agg_subst),
        else => false,
    };
}

fn canPushRule2BranchLimit(
    non_tag_gb: []const ColOrdinal,
    tag_ord: ColOrdinal,
    having_unpushed: bool,
    os_order: []const BoundOrderTerm,
    os_limit: ?BoundLimit,
    agg_subst: []const AggSubst,
    covered_buf: []bool,
) ?i64 {
    if (non_tag_gb.len == 0 or having_unpushed or os_order.len == 0) return null;
    const lm = os_limit orelse return null;
    const keep: i64 = if (lm.limit == 0) 0 else (std.math.add(i64, lm.limit, lm.offset) catch return null);
    @memset(covered_buf, false);
    for (os_order) |ot| {
        if (ot.expr.* == .col_ref) {
            const ord = ot.expr.col_ref.ordinal;
            if (ord == tag_ord) continue;
            var found = false;
            for (non_tag_gb, 0..) |gk, gi| {
                if (gk == ord) {
                    covered_buf[gi] = true;
                    found = true;
                    break;
                }
            }
            if (!found) return null;
        } else {
            var found = false;
            for (agg_subst) |am| {
                if (boundExprEqual(am.bound_node, ot.expr)) {
                    found = true;
                    break;
                }
            }
            if (!found) return null;
        }
    }
    // Require every non-tag group key in ORDER BY so branch top-K is strictly unique with zero tie ambiguity.
    for (covered_buf) |c_ok| if (!c_ok) return null;
    return keep;
}

fn tryRule2(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    const env = unwrapEnvelope(arena, root, parser_text) orelse return null;
    if (env.inner.kind != c.LP_COMPOUND_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = env.outer.u.select;

    var raw_branches: std.ArrayList(*c.LpNode) = .empty;
    collectUnionAllLeaves(arena, env.inner, &raw_branches, guard) catch
        return decline("union_distinct_or_non_union_all");
    if (raw_branches.items.len < 2) return decline("fewer_than_two_branches");
    if (os.group_by.count == 0 or os.distinct != 0) return decline("outer_missing_group_by_or_distinct");

    // Bind every branch against its base Parquet relation, checking ALL projections and WHERE expressions.
    var branches = arena.alloc(BoundUnionBranch, raw_branches.items.len) catch return decline("out_of_memory");
    var arity: usize = 0;
    for (raw_branches.items, 0..) |br, bi| {
        const bs = br.u.select;
        if (bs.group_by.count > 0 or bs.having != null or bs.distinct != 0) {
            return decline("branch_has_grouping_or_distinct");
        }
        if (bs.order_by.count > 0 or bs.limit != null) return decline("branch_has_order_or_limit");
        const src = bindBaseSource(arena, br, env.cte_name, @intCast(bi), provider) orelse
            return decline("branch_source_not_parquet_file");
        const bwhere: ?*const BoundExpr = if (bs.where != null)
            bindExpr(arena, bs.where, src.schema, guard) catch |e| return decline(bindErrorReason(e))
        else
            null;
        if (bwhere != null and boundExprMayFault(bwhere.?, false)) {
            return decline("fault_order_or_suppression_risk");
        }
        if (bwhere != null and (constantConjunct(arena, bwhere.?) catch return decline("out_of_memory")))
            return decline("constant_branch_filter");
        const items = bindSelectList(arena, bs.result_columns, src.schema, guard, false, false) catch |e|
            return decline(bindErrorReason(e));
        for (items) |it| {
            if (boundContainsWindow(it.expr)) return decline("branch_contains_window");
            if (boundExprMayFault(it.expr, false)) return decline("fault_order_or_suppression_risk");
            // The engine's UNION ALL of a NULL literal is being fixed apart; until then the baseline runs it.
            if (it.expr.* == .lit and it.expr.lit == .null_val) return decline("null_literal_branch_item");
        }
        // Baseline `checkDistinctOutputNames` rejects case-insensitive duplicate output names in EVERY branch.
        if (hasDuplicateOutputNames(items)) return decline("duplicate_union_col_name");
        if (bi == 0) {
            arity = items.len;
        } else if (items.len != arity) {
            return decline("branch_arity_mismatch");
        }
        branches[bi] = .{ .src = src, .where = bwhere, .items = items };
    }

    // Check cross-branch type compatibility on ALL union columns (including unprojected ones!).
    var union_cols = arena.alloc(BoundCol, arity) catch return decline("out_of_memory");
    for (0..arity) |ci| {
        const name0 = branches[0].items[ci].out_name;
        var unified = inferBoundType(branches[0].items[ci].expr, branches[0].src.schema);
        for (branches[1..]) |br| {
            const bt = inferBoundType(br.items[ci].expr, br.src.schema);
            unified = unifyBranchColTypes(unified, bt) orelse return decline("branch_type_mismatch");
        }
        // The baseline refuses a union whose string or other column is REQUIRED in one branch and OPTIONAL in
        // another (P2-7); integers and floats widen either way.
        if (!unified.isSignedInt() and !unified.isUnsignedInt() and unified != .float32 and unified != .float64) {
            const rep0 = branchRepetition(branches[0], ci) orelse return decline("branch_type_mismatch");
            for (branches[1..]) |br| {
                if (branchRepetition(br, ci) != rep0) return decline("branch_type_mismatch");
            }
        }
        union_cols[ci] = .{
            .name = name0,
            .col_type = unified,
            .non_null = false,
        };
    }

    const union_schema: BoundSchema = .{ .rel_id = 1000, .qualifier = env.outer_qualifier, .cols = union_cols };

    // Bind outer GROUP BY strictly against union_schema (must be bare columns).
    var gb_ordinals: std.ArrayList(ColOrdinal) = .empty;
    for (0..@intCast(os.group_by.count)) |gi| {
        const g: *c.LpNode = os.group_by.items[gi] orelse return decline("non_column_group_by");
        const bg = bindExpr(arena, g, union_schema, guard) catch |e| return decline(bindErrorReason(e));
        if (bg.* != .col_ref) return decline("non_column_group_by");
        const ord = bg.col_ref.ordinal;
        var dup = false;
        for (gb_ordinals.items) |prev| if (prev == ord) {
            dup = true;
        };
        if (!dup) gb_ordinals.append(arena, ord) catch return decline("out_of_memory");
    }

    // Prove disjoint branch tag ordinal using canonical typed literals.
    var tag_ord_opt: ?ColOrdinal = null;
    var best_tag_reason: []const u8 = "non_constant_tag";
    for (0..arity) |ci| {
        var tags: std.ArrayList(TypedLit) = .empty;
        var has_non_const = false;
        var has_mixed_kind = false;
        var has_dup = false;
        for (branches) |br| {
            const expr = br.items[ci].expr;
            if (expr.* != .lit) {
                has_non_const = true;
                break;
            }
            const tv = expr.lit;
            if (tags.items.len > 0 and !tags.items[0].sameTagType(tv)) {
                has_mixed_kind = true;
                break;
            }
            for (tags.items) |prev| {
                if (prev.sqlEqual(tv)) {
                    has_dup = true;
                    break;
                }
            }
            if (has_dup) break;
            tags.append(arena, tv) catch return decline("out_of_memory");
        }
        if (has_mixed_kind) {
            best_tag_reason = "mixed_branch_tag_types";
            continue;
        }
        if (has_non_const) continue;
        if (has_dup) {
            best_tag_reason = "duplicate_branch_tags";
            continue;
        }
        var in_gb = false;
        for (gb_ordinals.items) |gi| if (gi == ci) {
            in_gb = true;
        };
        if (!in_gb) {
            best_tag_reason = "tag_not_in_group_by";
            continue;
        }
        tag_ord_opt = @intCast(ci);
        break;
    }
    const tag_ord = tag_ord_opt orelse return decline(best_tag_reason);

    // Bind outer WHERE, SELECT, HAVING, ORDER BY against `union_schema`. A WHERE conjunct runs in each branch, reading
    // the columns it names there; one that reads only the tag, or nothing, keeps or drops whole branches and runs over
    // the union's rows instead, since as `'a' = 'b'` in a branch the scan may refuse or skip it (P0-1, P2-3b).
    var pushed: std.ArrayList(*c.LpNode) = .empty;
    var over_union: std.ArrayList(*c.LpNode) = .empty;
    if (os.where != null) {
        var conj_nodes: std.ArrayList(*c.LpNode) = .empty;
        splitNodeAnd(arena, os.where, &conj_nodes) catch return decline("out_of_memory");
        for (conj_nodes.items) |n| {
            const w = bindExpr(arena, n, union_schema, guard) catch |e| return decline(bindErrorReason(e));
            if (boundExprMayFault(w, false)) return decline("fault_order_or_suppression_risk");
            if (boundContainsWindow(w)) return decline("outer_contains_window");
            var refs: std.ArrayList(BoundRef) = .empty;
            collectBoundRefs(arena, w, &refs) catch return decline("out_of_memory");
            var tag_only = true;
            var reads_tag = false;
            for (refs.items) |r| {
                if (r.ordinal == tag_ord) {
                    reads_tag = true;
                    continue;
                }
                tag_only = false;
                // The scan filters a column, never an expression (P2-3b).
                for (branches) |br| {
                    if (br.items[r.ordinal].expr.* != .col_ref) return decline("outer_where_not_pushable");
                }
            }
            if (tag_only) {
                over_union.append(arena, n) catch return decline("out_of_memory");
            } else if (reads_tag) {
                return decline("outer_where_not_pushable");
            } else pushed.append(arena, n) catch return decline("out_of_memory");
        }
    }

    const os_n: usize = @intCast(os.result_columns.count);
    var os_items = arena.alloc(BoundSelectItem, os_n) catch return decline("out_of_memory");
    var aggs: std.ArrayList(*const BoundExpr) = .empty;
    for (0..os_n) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const en: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (en.kind == c.LP_EXPR_STAR) return decline("outer_select_star_unsupported");
        const be = bindExpr(arena, en, union_schema, guard) catch |e| return decline(bindErrorReason(e));
        collectBoundAggCalls(arena, be, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
        const has_al = rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null;
        if (boundContainsAgg(be)) {
            if (!has_al) return decline("outer_agg_alias_required");
        } else {
            if (be.* != .col_ref) return decline("non_column_group_by");
            var in_gb = false;
            for (gb_ordinals.items) |gi| if (gi == be.col_ref.ordinal) {
                in_gb = true;
            };
            if (!in_gb) return decline("non_grouped_outer_column");
        }
        const out_name = if (has_al)
            parseResultAlias(arena, spanOrEmpty(rc.u.result_column.alias)) catch |e| return decline(bindErrorReason(e))
        else
            be.col_ref.name;
        os_items[i] = .{ .expr = be, .out_name = out_name, .explicit_alias = has_al };
    }
    if (hasDuplicateOutputNames(os_items)) return decline("duplicate_output_column");

    const os_having: ?*const BoundExpr = if (os.having != null) blk: {
        const hv = bindExpr(arena, os.having, union_schema, guard) catch |e| return decline(bindErrorReason(e));
        collectBoundAggCalls(arena, hv, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
        break :blk hv;
    } else null;

    const os_als = buildBoundAliasesFromOuter(arena, os_items, .explicit_only) catch return decline("out_of_memory");
    const os_order = bindOrderByList(arena, os.order_by, union_schema, os_als, .explicit_only, guard) catch |e|
        return decline(bindErrorReason(e));
    for (os_order) |ot| {
        collectBoundAggCalls(arena, ot.expr, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
    }
    if (aggs.items.len == 0) return decline("no_aggregate_calls");
    const os_limit = parseLimitClause(os.limit) catch return decline("unsupported_syntax");

    // Verify float-SUM guard AND checked integer/decimal SUM overflow bounds on EVERY branch.
    for (aggs.items) |ac| {
        if (!std.ascii.eqlIgnoreCase(ac.func.name, "sum")) continue;
        const arg = ac.func.args[0];
        if (arg.* != .col_ref) return decline("sum_overflow_or_type_risk");
        const u_ord = arg.col_ref.ordinal;
        for (branches) |br| {
            const b_item = br.items[u_ord].expr;
            if (b_item.* != .col_ref) {
                const bt = inferBoundType(b_item, br.src.schema);
                if (bt.isFloat()) return decline("non_canonical_float_sum_risk");
                return decline("sum_overflow_or_type_risk");
            }
            const cm = br.src.meta.cols[b_item.col_ref.ordinal];
            if (cm.col_type.isFloat()) return decline("non_canonical_float_sum_risk");
            if (!branchSumSafe(cm, br.src.meta.num_rows)) return decline("sum_overflow_or_type_risk");
        }
    }

    // Allocate collision-free synthetic group & partial aggregate column names.
    var used_names: std.ArrayList([]const u8) = .empty;
    for (os_items) |it| {
        used_names.append(arena, it.out_name) catch return decline("out_of_memory");
    }
    const gb_synth = arena.alloc([]const u8, arity) catch return decline("out_of_memory");
    // A column that is not a group key has no synthetic name; the outer mapping declines on reading one.
    @memset(gb_synth, "");
    for (gb_ordinals.items, 0..) |ord, gi| {
        const sn = synthColName(arena, "__zpq_g", gi, branches, used_names.items) catch
            return decline("out_of_memory");
        gb_synth[ord] = sn;
        used_names.append(arena, sn) catch return decline("out_of_memory");
    }

    var agg_subst = arena.alloc(AggSubst, aggs.items.len) catch return decline("out_of_memory");
    for (aggs.items, 0..) |ac, k| {
        const sn = synthColName(arena, "__zpq_p", k, branches, used_names.items) catch
            return decline("out_of_memory");
        used_names.append(arena, sn) catch return decline("out_of_memory");
        agg_subst[k] = .{ .bound_node = ac, .synth_col = sn };
    }

    if (branches[0].items[tag_ord].expr.lit == .bool_val) return decline("bool_branch_tag");

    var non_tag_gb: std.ArrayList(ColOrdinal) = .empty;
    for (gb_ordinals.items) |ord| {
        if (ord != tag_ord) non_tag_gb.append(arena, ord) catch return decline("out_of_memory");
    }

    const push_having = non_tag_gb.items.len > 0 and os_having != null and
        havingPushableToBranch(os_having.?, non_tag_gb.items, agg_subst);
    const covered_buf = arena.alloc(bool, non_tag_gb.items.len) catch return decline("out_of_memory");
    const branch_keep = canPushRule2BranchLimit(
        non_tag_gb.items,
        tag_ord,
        os_having != null and !push_having,
        os_order,
        os_limit,
        agg_subst,
        covered_buf,
    );

    // Decline multi-key Rule 2 when an outer LIMIT cannot be pushed into each branch, avoiding staging large groups.
    if (non_tag_gb.items.len > 0 and os_limit != null and branch_keep == null) {
        return decline("multi_key_limit_not_pushable");
    }

    // Without HAVING, an outer `ORDER BY COUNT(...) DESC ... LIMIT k` lets the scan engine run global `sketch_topk`
    // over the combined union; splitting per branch can collapse a skewed branch's cutoff into its tail and abort the
    // sketch into a full sort. Decline so global `sketch_topk` runs directly.
    if (non_tag_gb.items.len > 0 and os_having == null and os_limit != null and os_limit.?.limit > 0 and
        os_order.len > 0 and os_order[0].direction == c.LP_SORT_DESC)
    {
        for (aggs.items, agg_subst) |ac, asub| {
            if (std.ascii.eqlIgnoreCase(ac.func.name, "count") and boundExprEqual(asub.bound_node, os_order[0].expr)) {
                return decline("multi_key_count_topk_sketch_preferred");
            }
        }
    }

    // For tag-only grouping over non-empty files, ungrouped branch aggregates always emit 1 row even when filtered
    // to empty; guard filtered branches with `WHERE <count_col> > 0`. Physically 0-row files use `GROUP BY 1` directly.
    var count_col_opt: ?[]const u8 = null;
    var need_extra_count = false;
    if (non_tag_gb.items.len == 0) {
        var any_filtered = false;
        for (branches) |br| {
            if (br.src.meta.num_rows > 0 and (br.where != null or pushed.items.len > 0)) {
                any_filtered = true;
                break;
            }
        }
        for (aggs.items, agg_subst) |ac, asub| {
            if (isBoundCountStar(ac)) {
                count_col_opt = asub.synth_col;
                break;
            }
        }
        if (any_filtered and count_col_opt == null) {
            const cn = synthColName(arena, "__zpq_c", 0, branches, used_names.items) catch
                return decline("out_of_memory");
            used_names.append(arena, cn) catch return decline("out_of_memory");
            count_col_opt = cn;
            need_extra_count = true;
        }
    }

    // Pick a column from each branch CTE to keep the CASE tag projection OPTIONAL (matching GROUP BY key nullability).
    var ref_col: []const u8 = agg_subst[0].synth_col;
    for (aggs.items, agg_subst) |ac, asub| {
        if (std.ascii.eqlIgnoreCase(ac.func.name, "count")) {
            ref_col = asub.synth_col;
            break;
        }
    }

    var cte_forbidden: std.ArrayList([]const u8) = .empty;
    if (env.cte_name) |cname| cte_forbidden.append(arena, cname) catch return decline("out_of_memory");
    if (env.sub_alias) |al| cte_forbidden.append(arena, al) catch return decline("out_of_memory");
    const branch_ctes = arena.alloc(?[]const u8, branches.len) catch return decline("out_of_memory");
    for (branches, 0..) |br, bi| {
        if (non_tag_gb.items.len == 0 and br.src.meta.num_rows == 0) {
            branch_ctes[bi] = null;
            continue;
        }
        const bn = synthColName(arena, "__zpq_b", bi, &.{}, cte_forbidden.items) catch return decline("out_of_memory");
        branch_ctes[bi] = bn;
        cte_forbidden.append(arena, bn) catch return decline("out_of_memory");
    }
    const union_cte = synthColName(arena, "__zpq_u", 0, &.{}, cte_forbidden.items) catch
        return decline("out_of_memory");

    const oom = decline("out_of_memory");
    // The outer query, from the user's nodes, reads the union of the branches' partial aggregates. Each union row is a
    // whole group, so an aggregate reads the column holding it, a group key its synthetic column, and nothing regroups.
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return oom;
    prepareForUnparse(arena, lp, q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const qs = &q.u.select;
    const agg_nodes = arena.alloc(?*c.LpNode, aggs.items.len) catch return oom;
    @memset(agg_nodes, null);
    var outer: Rule2Outer = .{ .arena = arena, .lp = lp, .schema = union_schema, .gb_synth = gb_synth };
    outer.aggs = agg_subst;
    outer.agg_nodes = agg_nodes;
    if (!mapOuter(arena, lp, &outer, qs, os_items)) return decline("unsupported_syntax");
    var outer_where: ?*c.LpNode = if (push_having) null else qs.having;
    for (over_union.items) |n| {
        const copy: *c.LpNode = c.lp_node_clone(lp, n) orelse return oom;
        if (!outer.run(copy)) return decline("unsupported_syntax");
        outer_where = andNodes(lp, outer_where, copy) catch return oom;
    }
    for (agg_nodes) |n| if (n == null) return decline("unsupported_syntax");
    qs.where = outer_where;
    qs.having = null;
    qs.group_by.count = 0;
    qs.with = null;
    qs.from = fromNode(arena, lp, qs.from, union_cte) orelse return oom;

    // A pushed ORDER BY reads each branch's own synthetic columns.
    var branch_order: std.ArrayList(*c.LpNode) = .empty;
    if (branch_keep != null) for (os_order) |t| {
        const name = if (t.expr.* == .col_ref) blk: {
            if (t.expr.col_ref.ordinal == tag_ord) continue;
            break :blk gb_synth[t.expr.col_ref.ordinal];
        } else for (agg_subst) |as| {
            if (boundExprEqual(as.bound_node, t.expr)) break as.synth_col;
        } else return decline("unsupported_syntax");
        const term: *c.LpNode = c.lp_node_alloc(lp, c.LP_ORDER_TERM) orelse return oom;
        const ref = nameNode(arena, lp, c.LP_EXPR_COLUMN_REF, name) orelse return oom;
        term.u.order_term = .{ .expr = ref, .direction = t.direction, .nulls = t.nulls };
        branch_order.append(arena, term) catch return oom;
    };

    // Each branch's partial aggregate, from its own nodes: its group keys but the tag, each aggregate over the items
    // the union columns name, and the pushed WHERE conjuncts. An empty file in a tag-only query groups by its tag
    // instead, so that it emits no row.
    var out: std.ArrayList(u8) = .empty;
    var union_sql: std.ArrayList(u8) = .empty;
    const tag_key = [_]ColOrdinal{tag_ord};
    for (raw_branches.items, 0..) |raw, bi| {
        const items = raw.u.select.result_columns;
        const keys: []const ColOrdinal = if (branch_ctes[bi] == null) &tag_key else non_tag_gb.items;
        const b: *c.LpNode = c.lp_node_clone(lp, raw) orelse return oom;
        const bs = &b.u.select;
        var sub: Substitute = .{ .lp = lp, .schema = union_schema, .items = items };
        var cols: std.ArrayList(*c.LpNode) = .empty;
        var group: std.ArrayList(*c.LpNode) = .empty;
        for (keys) |ord| {
            const key = c.lp_node_clone(lp, items.items[ord].*.u.result_column.expr) orelse return oom;
            const pos = std.fmt.allocPrint(arena, "{d}", .{group.items.len + 1}) catch return oom;
            cols.append(arena, resultNode(arena, lp, key, gb_synth[ord]) orelse return oom) catch return oom;
            group.append(arena, nameNode(arena, lp, c.LP_EXPR_LITERAL_INT, pos) orelse return oom) catch return oom;
        }
        for (agg_nodes, agg_subst) |n, as| {
            const copy: *c.LpNode = c.lp_node_clone(lp, n.?) orelse return oom;
            if (!sub.run(copy)) return oom;
            cols.append(arena, resultNode(arena, lp, copy, as.synth_col) orelse return oom) catch return oom;
        }
        const guard_empty = non_tag_gb.items.len == 0 and (bs.where != null or pushed.items.len > 0);
        if (branch_ctes[bi] != null and guard_empty and need_extra_count) {
            const count = countStar(arena, lp) orelse return oom;
            cols.append(arena, resultNode(arena, lp, count, count_col_opt.?) orelse return oom) catch return oom;
        }
        bs.result_columns = nodeList(lp, cols.items) orelse return oom;
        bs.group_by = nodeList(lp, group.items) orelse return oom;
        for (pushed.items) |n| {
            const copy: *c.LpNode = c.lp_node_clone(lp, n) orelse return oom;
            if (!sub.run(copy)) return oom;
            bs.where = andNodes(lp, bs.where, copy) catch return oom;
        }
        if (branch_ctes[bi] != null and keys.len > 0) {
            if (push_having) {
                bs.having = c.lp_node_clone(lp, os.having) orelse return oom;
                if (!sub.run(bs.having)) return oom;
            }
            if (branch_keep) |bk| {
                bs.order_by = nodeList(lp, branch_order.items) orelse return oom;
                bs.limit = c.lp_node_alloc(lp, c.LP_LIMIT) orelse return oom;
                const n = std.fmt.allocPrint(arena, "{d}", .{bk}) catch return oom;
                bs.limit.*.u.limit.count = nameNode(arena, lp, c.LP_EXPR_LITERAL_INT, n) orelse return oom;
            }
        }
        prepareForUnparse(arena, lp, b, text_rewritten) catch |e| return decline(prepareErrorReason(e));
        if (bi > 0) union_sql.appendSlice(arena, " UNION ALL ") catch return oom;
        const bname = branch_ctes[bi] orelse {
            unparseInto(arena, lp, &union_sql, "", b) catch return oom;
            continue;
        };
        out.print(arena, "{s}{s} AS (", .{ if (out.items.len == 0) "WITH " else "", bname }) catch return oom;
        unparseInto(arena, lp, &out, "", b) catch return oom;
        out.appendSlice(arena, "), ") catch return oom;
        // The tag reads a branch column so that it is OPTIONAL, as a GROUP BY key is.
        union_sql.print(arena, "SELECT CASE WHEN {0s} IS NOT NULL OR {0s} IS NULL THEN ", .{ref_col}) catch return oom;
        unparseInto(arena, lp, &union_sql, "", items.items[tag_ord].*.u.result_column.expr) catch return oom;
        union_sql.print(arena, " ELSE NULL END AS {s}", .{gb_synth[tag_ord]}) catch return oom;
        for (non_tag_gb.items) |ord| union_sql.print(arena, ", {s}", .{gb_synth[ord]}) catch return oom;
        for (agg_subst) |as| union_sql.print(arena, ", {s}", .{as.synth_col}) catch return oom;
        union_sql.print(arena, " FROM {s}", .{bname}) catch return oom;
        if (guard_empty) union_sql.print(arena, " WHERE {s} > 0", .{count_col_opt.?}) catch return oom;
    }
    out.print(arena, "{s}{s} AS ({s}) ", .{ if (out.items.len == 0) "WITH " else "", union_cte, union_sql.items }) catch
        return oom;
    unparseInto(arena, lp, &out, "", q) catch return oom;

    return .{
        .rule = .disjoint_tagged_union_partial_agg,
        .reason = "pushed_partial_agg_to_disjoint_tagged_branches",
        .action = .{ .rewritten_sql = .{ .sql = out.items, .preserve_required_i64 = true } },
    };
}

// ---------------------------------------------------------------------------
// Rule 4: Count-only single-partition NTILE(B) from cardinality (D22)
// ---------------------------------------------------------------------------

fn isBoundCountStar(expr: *const BoundExpr) bool {
    if (expr.* != .func) return false;
    const f = expr.func;
    if (f.win != null or f.distinct or f.has_filter or f.args.len != 1) return false;
    if (!std.ascii.eqlIgnoreCase(f.name, "count")) return false;
    return f.args[0].* == .star;
}

fn checkBoundCountOnly(
    expr: *const BoundExpr,
    bkt_ord: ColOrdinal,
    count_star_seen: *bool,
) error{ BadAgg, BadCol, BadWindow }!void {
    switch (expr.*) {
        .lit => {},
        .col_ref => |r| if (r.ordinal != bkt_ord) return error.BadCol,
        .func => |f| {
            if (f.win != null) return error.BadWindow;
            if (isBoundCountStar(expr)) {
                count_star_seen.* = true;
                return;
            }
            if (aggFuncNameSupported(f.name) or std.ascii.eqlIgnoreCase(f.name, "avg")) {
                return error.BadAgg;
            }
            for (f.args) |a| try checkBoundCountOnly(a, bkt_ord, count_star_seen);
        },
        .unary => |u| try checkBoundCountOnly(u.operand, bkt_ord, count_star_seen),
        .binary => |b| {
            try checkBoundCountOnly(b.left, bkt_ord, count_star_seen);
            try checkBoundCountOnly(b.right, bkt_ord, count_star_seen);
        },
        .between => |bt| {
            try checkBoundCountOnly(bt.expr, bkt_ord, count_star_seen);
            try checkBoundCountOnly(bt.low, bkt_ord, count_star_seen);
            try checkBoundCountOnly(bt.high, bkt_ord, count_star_seen);
        },
        .in_list => |iv| {
            try checkBoundCountOnly(iv.expr, bkt_ord, count_star_seen);
            for (iv.values) |v| try checkBoundCountOnly(v, bkt_ord, count_star_seen);
        },
        .cast => |ct| try checkBoundCountOnly(ct.expr, bkt_ord, count_star_seen),
        .case_ => |cs| {
            if (cs.operand) |opd| try checkBoundCountOnly(opd, bkt_ord, count_star_seen);
            for (cs.when_exprs) |w| try checkBoundCountOnly(w, bkt_ord, count_star_seen);
            if (cs.else_expr) |el| try checkBoundCountOnly(el, bkt_ord, count_star_seen);
        },
        else => return error.BadCol,
    }
}

fn checkBoundFilterOnlyBucket(expr: *const BoundExpr, bkt_ord: ColOrdinal) bool {
    return switch (expr.*) {
        .lit => true,
        .col_ref => |r| r.ordinal == bkt_ord,
        .unary => |u| checkBoundFilterOnlyBucket(u.operand, bkt_ord),
        .binary => |b| checkBoundFilterOnlyBucket(b.left, bkt_ord) and
            checkBoundFilterOnlyBucket(b.right, bkt_ord),
        .between => |bt| checkBoundFilterOnlyBucket(bt.expr, bkt_ord) and
            checkBoundFilterOnlyBucket(bt.low, bkt_ord) and
            checkBoundFilterOnlyBucket(bt.high, bkt_ord),
        .in_list => |iv| blk: {
            if (!checkBoundFilterOnlyBucket(iv.expr, bkt_ord)) break :blk false;
            for (iv.values) |v| if (!checkBoundFilterOnlyBucket(v, bkt_ord)) break :blk false;
            break :blk true;
        },
        else => false,
    };
}

fn tryRule4(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    const env = unwrapEnvelope(arena, root, parser_text) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = env.outer.u.select;
    const ins = env.inner.u.select;

    if (os.group_by.count == 0) return null;
    if (os.distinct != 0) return decline("outer_distinct_unsupported");
    if (os.group_by.count != 1) return decline("extra_group_by_key");
    if (ins.group_by.count > 0 or ins.having != null or ins.distinct != 0) {
        return decline("inner_has_grouping_or_distinct");
    }
    if (ins.order_by.count > 0 or ins.limit != null) return decline("inner_has_order_or_limit");

    const src = bindBaseSource(arena, env.inner, env.cte_name, 0, provider) orelse
        return decline("inner_source_not_parquet_file");

    // Bind inner WHERE and ALL inner select items (even unreferenced ones!) so missing columns error accurately.
    _ = if (ins.where != null) blk: {
        const w = bindExpr(arena, ins.where, src.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(w, false)) return decline("fault_suppression_risk");
        break :blk w;
    } else null;

    const in_items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, true) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(in_items)) return decline("duplicate_output_column");

    const derived = buildOutputSchemaAndAliases(arena, in_items, src.schema, 1, env.outer_qualifier) catch
        return decline("out_of_memory");

    // Bind outer GROUP BY key.
    const gb0: *c.LpNode = os.group_by.items[0] orelse return decline("non_column_group_by");
    const bgb = bindExpr(arena, gb0, derived.schema, guard) catch |e| return decline(bindErrorReason(e));
    if (bgb.* != .col_ref) return decline("non_column_group_by");
    const bkt_ord = bgb.col_ref.ordinal;

    // Inspect bound inner items: check fault-freedom and locate single NTILE matching `bkt_ord`.
    var n_inner_wins: usize = 0;
    for (in_items) |it| {
        if (boundExprMayFault(it.expr, false)) return decline("fault_suppression_risk");
        var local_wins: std.ArrayList(*const BoundExpr) = .empty;
        collectBoundWindows(arena, it.expr, &local_wins) catch return decline("out_of_memory");
        n_inner_wins += local_wins.items.len;
    }

    const nt = in_items[bkt_ord].expr;
    if (nt.* != .func or nt.func.win == null or !std.ascii.eqlIgnoreCase(nt.func.name, "ntile")) return null;
    if (n_inner_wins != 1) return decline("post_ntile_non_bucket_filter");
    if (nt.func.distinct or nt.func.has_filter) return decline("unsupported_ntile_modifier");
    const win = nt.func.win.?;
    // The baseline refuses a frame on NTILE (P2-5).
    if (win.has_named_spec or win.frame_explicit) return decline("unsupported_ntile_modifier");
    if (win.partition_by.len > 0) return decline("partitioned_ntile_unsupported");
    // Baseline sql_windows rejects NTILE(B) OVER () (unordered window) with exit 2.
    if (win.order_by.len == 0) return decline("unordered_ntile_unsupported");
    if (nt.func.args.len != 1 or nt.func.args[0].* != .lit or nt.func.args[0].lit != .int_val) {
        return decline("invalid_ntile_bucket_arg");
    }
    const b_val = std.math.cast(u32, nt.func.args[0].lit.int_val) orelse
        return decline("invalid_ntile_bucket_arg");
    if (b_val == 0) return decline("invalid_ntile_bucket_arg");

    // Bind outer WHERE, HAVING, SELECT, ORDER BY against `derived.schema`.
    _ = if (os.where != null) blk: {
        const w = bindExpr(arena, os.where, derived.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(w, false)) return decline("fault_suppression_risk");
        if (!checkBoundFilterOnlyBucket(w, bkt_ord)) return decline("post_ntile_non_bucket_filter");
        break :blk w;
    } else null;

    _ = if (os.having != null) blk: {
        const hv = bindExpr(arena, os.having, derived.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(hv, true)) return decline("fault_suppression_risk");
        var dummy_cnt = false;
        checkBoundCountOnly(hv, bkt_ord, &dummy_cnt) catch |err| switch (err) {
            error.BadWindow => return decline("post_ntile_non_bucket_filter"),
            else => return decline("row_observing_aggregate"),
        };
        break :blk hv;
    } else null;

    const os_n: usize = @intCast(os.result_columns.count);
    var os_items = arena.alloc(BoundSelectItem, os_n) catch return decline("out_of_memory");
    var seen_cnt = false;
    for (0..os_n) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const en: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (en.kind == c.LP_EXPR_STAR) return decline("row_observing_aggregate");
        const be = bindExpr(arena, en, derived.schema, guard) catch |e| return decline(bindErrorReason(e));
        checkBoundCountOnly(be, bkt_ord, &seen_cnt) catch |err| switch (err) {
            error.BadWindow => return decline("post_ntile_non_bucket_filter"),
            else => return decline("row_observing_aggregate"),
        };
        const has_al = rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null;
        if (isBoundCountStar(be) and !has_al) return decline("outer_agg_alias_required");
        const out_name = if (has_al)
            parseResultAlias(arena, spanOrEmpty(rc.u.result_column.alias)) catch |e| return decline(bindErrorReason(e))
        else switch (be.*) {
            .col_ref => |r| r.name,
            else => return decline("outer_agg_alias_required"),
        };
        os_items[i] = .{ .expr = be, .out_name = out_name, .explicit_alias = has_al };
    }
    if (!seen_cnt) return decline("no_count_star");
    if (hasDuplicateOutputNames(os_items)) return decline("duplicate_output_column");

    const os_als = buildBoundAliasesFromOuter(arena, os_items, .explicit_only) catch return decline("out_of_memory");
    const os_order = bindOrderByList(arena, os.order_by, derived.schema, os_als, .explicit_only, guard) catch |e|
        return decline(bindErrorReason(e));
    for (os_order) |ot| {
        var dummy_o = false;
        checkBoundCountOnly(ot.expr, bkt_ord, &dummy_o) catch |err| switch (err) {
            error.BadWindow => return decline("post_ntile_non_bucket_filter"),
            else => return decline("row_observing_aggregate"),
        };
    }
    _ = parseLimitClause(os.limit) catch return decline("unsupported_syntax");
    // Unordered, the baseline lists buckets as they first appear, which the counts table does not (P0-4).
    if (os.order_by.count == 0) return decline("unordered_ntile_groups");

    // The count, over the user's own FROM and WHERE.
    const oom = decline("out_of_memory");
    const count_q: *c.LpNode = c.lp_node_alloc(lp, c.LP_STMT_SELECT) orelse return oom;
    const count = resultNode(arena, lp, countStar(arena, lp) orelse return oom, "__zpq_n") orelse return oom;
    count_q.u.select.result_columns = oneNode(lp, count) orelse return oom;
    count_q.u.select.from = c.lp_node_clone(lp, ins.from) orelse return oom;
    if (ins.where != null) count_q.u.select.where = c.lp_node_clone(lp, ins.where) orelse return oom;
    prepareForUnparse(arena, lp, count_q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const count_sql = unparsed(arena, lp, count_q) orelse return oom;

    // The user's outer query over the counts table, one row a bucket: the bucket reads `__zpq_bkt`, COUNT(*) reads
    // `__zpq_cnt`, and the outer WHERE and HAVING filter those rows.
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return oom;
    prepareForUnparse(arena, lp, q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const qs = &q.u.select;
    const names = arena.alloc([]const u8, derived.schema.cols.len) catch return oom;
    @memset(names, "");
    names[bkt_ord] = "__zpq_bkt";
    var count_slot: [1]?*c.LpNode = .{null};
    // Every COUNT(*) the outer query writes, bare or in arithmetic, reads the one count column.
    const count_node = bindExpr(arena, countStar(arena, lp) orelse return oom, derived.schema, guard) catch return oom;
    const count_agg = [1]AggSubst{.{ .bound_node = count_node, .synth_col = "__zpq_cnt" }};
    var outer: Rule2Outer = .{ .arena = arena, .lp = lp, .schema = derived.schema, .gb_synth = names };
    outer.aggs = &count_agg;
    outer.agg_nodes = &count_slot;
    if (!mapOuter(arena, lp, &outer, qs, os_items) or !outer.run(qs.where)) return decline("unsupported_syntax");
    qs.where = andNodes(lp, qs.where, qs.having) catch return oom;
    qs.having = null;
    qs.group_by.count = 0;
    qs.with = null;
    qs.from = fromNode(arena, lp, qs.from, "__zpq_counts") orelse return oom;
    const outer_sql = splitAt(arena, lp, q, "__zpq_counts") orelse return decline("synthetic_name_in_query");

    return .{
        .rule = .count_only_single_partition_ntile,
        .reason = "folded_single_partition_ntile_from_cardinality",
        .action = .{ .ntile_cardinality = .{
            .count_sql = count_sql,
            .buckets = b_val,
            .outer_sql_prefix = outer_sql[0],
            .outer_sql_suffix = outer_sql[1],
        } },
    };
}

// ---------------------------------------------------------------------------
// Rule 3: Order-prefix bound through windows (D20/D21)
// ---------------------------------------------------------------------------

fn winSumSafe(cm: ColMeta, num_rows: i64) bool {
    if (!cm.col_type.isSignedInt() or !cm.has_minmax) return false;
    if (num_rows <= 0) return true;
    const abs_lo: i128 = if (cm.min_i64 < 0) -@as(i128, cm.min_i64) else @as(i128, cm.min_i64);
    const abs_hi: i128 = if (cm.max_i64 < 0) -@as(i128, cm.max_i64) else @as(i128, cm.max_i64);
    const max_abs: i128 = @max(abs_lo, abs_hi);
    const total = std.math.mul(i128, max_abs, @as(i128, num_rows)) catch return false;
    return total <= std.math.maxInt(i64);
}

fn unpartitionedWinPrefixSafe(fname: []const u8, win: BoundWinSpec) bool {
    if (std.ascii.eqlIgnoreCase(fname, "row_number") or
        std.ascii.eqlIgnoreCase(fname, "rank") or
        std.ascii.eqlIgnoreCase(fname, "dense_rank") or
        std.ascii.eqlIgnoreCase(fname, "first_value") or
        std.ascii.eqlIgnoreCase(fname, "lag"))
    {
        return !win.frame_explicit;
    }
    if (std.ascii.eqlIgnoreCase(fname, "sum") or
        std.ascii.eqlIgnoreCase(fname, "count") or
        std.ascii.eqlIgnoreCase(fname, "min") or
        std.ascii.eqlIgnoreCase(fname, "max"))
    {
        if (!win.frame_explicit) return true;
        const fs = win.frame_start orelse return false;
        const fe = win.frame_end orelse return false;
        const ok_s = switch (fs) {
            c.LP_BOUND_UNBOUNDED_PRECEDING, c.LP_BOUND_PRECEDING, c.LP_BOUND_CURRENT_ROW => true,
            else => false,
        };
        const ok_e = switch (fe) {
            c.LP_BOUND_CURRENT_ROW, c.LP_BOUND_UNBOUNDED_PRECEDING, c.LP_BOUND_PRECEDING => true,
            else => false,
        };
        return ok_s and ok_e;
    }
    return false;
}

fn tryRule3(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    if (root.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = root.u.select;

    const env_opt = unwrapEnvelope(arena, root, parser_text);
    const has_env = env_opt != null;
    const inner_sel_node: *c.LpNode = if (env_opt) |e| blk: {
        if (e.inner.kind != c.LP_STMT_SELECT) return null;
        break :blk e.inner;
    } else root;
    const ins = inner_sel_node.u.select;

    if (has_env and os.where != null) return decline("outer_where_present_in_prefix_rule");
    if (os.group_by.count > 0 or os.having != null or os.distinct != 0) {
        return decline("outer_has_grouping_or_distinct");
    }
    if (has_env) {
        if (ins.group_by.count > 0 or ins.having != null or ins.distinct != 0) {
            return decline("inner_has_grouping_or_distinct");
        }
        if (ins.order_by.count > 0 or ins.limit != null) return decline("inner_has_order_or_limit");
    }

    const src = bindBaseSource(
        arena,
        inner_sel_node,
        if (env_opt) |e| e.cte_name else null,
        0,
        provider,
    ) orelse return decline("inner_source_not_parquet_file");

    const os_limit = (parseLimitClause(os.limit) catch return decline("missing_or_nonpositive_limit")) orelse
        return decline("missing_or_nonpositive_limit");
    if (os_limit.limit <= 0) return decline("missing_or_nonpositive_limit");
    const prefix_bound = std.math.add(i64, os_limit.limit, os_limit.offset) catch
        return decline("limit_offset_overflow");
    // A prefix of half the rows or more saves less than its cutoff probe costs.
    if (src.meta.num_rows > 0 and prefix_bound >= @divTrunc(src.meta.num_rows + 1, 2))
        return decline("prefix_bound_not_selective");
    if (os.order_by.count == 0) return decline("missing_outer_order_by");

    // Bind ALL inner projections & WHERE (rejecting any bad columns).
    const in_where: ?*const BoundExpr = if (ins.where != null) blk: {
        const w = bindExpr(arena, ins.where, src.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(w, false)) return decline("fault_suppression_risk");
        break :blk w;
    } else null;

    const in_items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, true) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(in_items)) return decline("duplicate_output_column");

    var win_nodes: std.ArrayList(*const BoundExpr) = .empty;
    var needed_refs: std.ArrayList(BoundRef) = .empty;
    for (in_items) |it| {
        collectBoundRefs(arena, it.expr, &needed_refs) catch return decline("out_of_memory");
        var local_w: std.ArrayList(*const BoundExpr) = .empty;
        collectBoundWindows(arena, it.expr, &local_w) catch return decline("out_of_memory");
        if (local_w.items.len > 0) {
            if (local_w.items.len != 1 or it.expr != local_w.items[0]) {
                return decline("complex_window_expr");
            }
            if (winExprMayFault(it.expr, src)) return decline("fault_suppression_risk");
            win_nodes.append(arena, it.expr) catch return decline("out_of_memory");
        } else if (boundExprMayFault(it.expr, false)) {
            return decline("fault_suppression_risk");
        }
    }
    if (win_nodes.items.len == 0) return null;

    // Bind outer projections and ORDER BY against derived or base schema.
    var lead_base_ref: BoundRef = undefined;
    var lead_desc = false;

    if (env_opt) |env| {
        const derived = buildOutputSchemaAndAliases(arena, in_items, src.schema, 1, env.outer_qualifier) catch
            return decline("out_of_memory");
        const os_items = bindSelectList(arena, os.result_columns, derived.schema, guard, false, false) catch |e|
            return decline(bindErrorReason(e));
        if (hasDuplicateOutputNames(os_items)) return decline("duplicate_output_column");
        for (os_items) |it| {
            if (boundContainsWindow(it.expr)) return decline("outer_contains_window");
            if (winExprMayFault(it.expr, src)) return decline("fault_suppression_risk");
        }
        const os_als = buildBoundAliasesFromOuter(arena, os_items, .explicit_only) catch return decline("out_of_memory");
        const os_order = bindOrderByList(arena, os.order_by, derived.schema, os_als, .explicit_only, guard) catch |e|
            return decline(bindErrorReason(e));
        if (os_order[0].expr.* != .col_ref) return decline("non_column_leading_order_key");
        const inner_mapped = in_items[os_order[0].expr.col_ref.ordinal].expr;
        if (inner_mapped.* != .col_ref) return decline("non_column_leading_order_key");
        lead_base_ref = inner_mapped.col_ref;
        lead_desc = os_order[0].direction == c.LP_SORT_DESC;
    } else {
        const os_als = buildBoundAliasesFromOuter(arena, in_items, .bare_window_all) catch return decline("out_of_memory");
        const os_order = bindOrderByList(arena, os.order_by, src.schema, os_als, .bare_window_all, guard) catch |e|
            return decline(bindErrorReason(e));
        if (os_order[0].expr.* != .col_ref) return decline("non_column_leading_order_key");
        lead_base_ref = os_order[0].expr.col_ref;
        lead_desc = os_order[0].direction == c.LP_SORT_DESC;
    }

    if (in_where) |iw_e| {
        collectBoundRefs(arena, iw_e, &needed_refs) catch return decline("out_of_memory");
    }
    const lead_cm = src.meta.cols[lead_base_ref.ordinal];
    if (!lead_cm.non_null) return decline("nullable_leading_order_key");
    if (!lead_cm.col_type.isSignedInt() and lead_cm.col_type != .string) {
        return decline("unsupported_leading_order_key_type");
    }

    for (needed_refs.items) |r| {
        if (src.meta.cols[r.ordinal].col_type.isFloat()) return decline("float_payload_join_unsupported");
    }

    // Check every live window pass against resolved base ordinal `lead_base_ref`.
    for (win_nodes.items) |wn| {
        const f = wn.func;
        const win = f.win orelse return decline("unsupported_syntax");
        if (f.distinct or f.has_filter or win.has_named_spec) return decline("unsupported_window_modifier");
        if (std.ascii.eqlIgnoreCase(f.name, "avg")) return decline("window_avg_unsupported");
        if (std.ascii.eqlIgnoreCase(f.name, "sum")) {
            if (f.args.len != 1 or f.args[0].* != .col_ref) return decline("window_sum_overflow_or_type_risk");
            const arg_cm = src.meta.cols[f.args[0].col_ref.ordinal];
            if (!winSumSafe(arg_cm, src.meta.num_rows)) return decline("window_sum_overflow_or_type_risk");
        }
        if (win.partition_by.len > 0) {
            var has_lead = false;
            for (win.partition_by) |pe| {
                if (pe.* == .col_ref and pe.col_ref.rel == lead_base_ref.rel and
                    pe.col_ref.ordinal == lead_base_ref.ordinal)
                {
                    has_lead = true;
                }
            }
            if (!has_lead) return decline("incompatible_window_partition");
        } else {
            if (win.order_by.len == 0) return decline("unpartitioned_unordered_window");
            const wo0 = win.order_by[0];
            if (wo0.expr.* != .col_ref or wo0.expr.col_ref.rel != lead_base_ref.rel or
                wo0.expr.col_ref.ordinal != lead_base_ref.ordinal)
            {
                return decline("incompatible_unpartitioned_window_order");
            }
            if ((wo0.direction == c.LP_SORT_DESC) != lead_desc) {
                return decline("incompatible_unpartitioned_window_order");
            }
            if (!unpartitionedWinPrefixSafe(f.name, win)) return decline("suffix_dependent_unpartitioned_window");
        }
    }

    // The cutoff probe: the leading key of the prefix's last row, over the user's own FROM and WHERE.
    const oom = decline("out_of_memory");
    const probe: *c.LpNode = c.lp_node_alloc(lp, c.LP_STMT_SELECT) orelse return oom;
    const key: *c.LpNode = c.lp_node_alloc(lp, c.LP_RESULT_COLUMN) orelse return oom;
    key.u.result_column.expr = columnNode(arena, lp, lead_cm.name) orelse return oom;
    probe.u.select.result_columns = oneNode(lp, key) orelse return oom;
    probe.u.select.from = c.lp_node_clone(lp, ins.from) orelse return oom;
    if (ins.where != null) probe.u.select.where = c.lp_node_clone(lp, ins.where) orelse return oom;
    const term: *c.LpNode = c.lp_node_alloc(lp, c.LP_ORDER_TERM) orelse return oom;
    term.u.order_term = .{
        .expr = columnNode(arena, lp, lead_cm.name) orelse return oom,
        .direction = if (lead_desc) c.LP_SORT_DESC else c.LP_SORT_UNDEFINED,
        .nulls = c.LP_SORT_UNDEFINED,
    };
    probe.u.select.order_by = oneNode(lp, term) orelse return oom;
    const limit: *c.LpNode = c.lp_node_alloc(lp, c.LP_LIMIT) orelse return oom;
    limit.u.limit.count = nameNode(arena, lp, c.LP_EXPR_LITERAL_INT, "1") orelse return oom;
    const skip = std.fmt.allocPrint(arena, "{d}", .{prefix_bound - 1}) catch return oom;
    limit.u.limit.offset = nameNode(arena, lp, c.LP_EXPR_LITERAL_INT, skip) orelse return oom;
    probe.u.select.limit = limit;
    prepareForUnparse(arena, lp, probe, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const cutoff_sql = unparsed(arena, lp, probe) orelse return oom;

    // The user's query, its window input filtered to the prefix by `<key> <= <cutoff>` (`>=` descending), with no
    // semi-join so REQUIRED columns stay NOT NULL.
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return oom;
    prepareForUnparse(arena, lp, q, text_rewritten) catch |e| return decline(prepareErrorReason(e));
    const target: *c.LpNode = if (env_opt) |env| (if (env.cte_name != null)
        q.u.select.with.*.u.with.ctes.items[0].*.u.cte.select
    else
        q.u.select.from.*.u.from_subquery.select) else q;
    const bound: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_BINARY_OP) orelse return oom;
    bound.u.binary.op = if (lead_desc) c.LP_OP_GE else c.LP_OP_LE;
    bound.u.binary.left = columnNode(arena, lp, lead_cm.name) orelse return oom;
    bound.u.binary.right = nameNode(arena, lp, c.LP_EXPR_COLUMN_REF, "__zpq_cutoff") orelse return oom;
    target.u.select.where = andNodes(lp, target.u.select.where, bound) catch return oom;
    const filtered = splitAt(arena, lp, q, "__zpq_cutoff") orelse return decline("synthetic_name_in_query");

    return .{
        .rule = .window_order_prefix_bound,
        .reason = "bounded_window_input_by_leading_order_prefix",
        .action = .{ .prefix_cutoff = .{
            .cutoff_sql = cutoff_sql,
            .sql_before = filtered[0],
            .sql_after = filtered[1],
        } },
    };
}

fn plainGroupKey(expr: *const BoundExpr, items: []const BoundSelectItem) ?ColOrdinal {
    if (expr.* != .col_ref or std.ascii.eqlIgnoreCase(expr.col_ref.name, "all")) return null;
    for (items) |it| if (it.explicit_alias and std.ascii.eqlIgnoreCase(it.out_name, expr.col_ref.name)) return null;
    return expr.col_ref.ordinal;
}

// ---------------------------------------------------------------------------
// Rule 7: COUNT(*) over one DISTINCT or GROUP BY key -> COUNT(DISTINCT k)
// ---------------------------------------------------------------------------

fn tryRule7CountDistinct(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
) ?Decision {
    const env = unwrapEnvelope(arena, root, parser_text) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const os = env.outer.u.select;
    const ins = env.inner.u.select;
    const grouped = ins.distinct == 0;
    if (grouped and (ins.group_by.count != 1 or ins.result_columns.count != 1 or
        ins.window_defs.count != 0 or os.window_defs.count != 0)) return null;
    const guard = stack_guard.Guard.start();

    if (os.distinct != 0) return decline("outer_distinct_unsupported");
    if (os.where != null) return decline("outer_where_unsupported");
    if (os.group_by.count != 0) return decline("outer_group_by_unsupported");
    if (os.having != null) return decline("outer_having_unsupported");
    if (os.order_by.count != 0) return decline("outer_order_by_unsupported");
    if (os.limit != null) return decline("outer_limit_unsupported");
    if (os.result_columns.count != 1) return decline("outer_select_not_count_star");

    if ((!grouped and ins.group_by.count != 0) or ins.having != null) return decline("inner_has_grouping");
    if (ins.order_by.count != 0 or ins.limit != null) return decline("inner_has_order_or_limit");
    if (ins.result_columns.count != 1) return decline("multi_col_distinct");
    const in_rc0: *c.LpNode = ins.result_columns.items[0] orelse return decline("multi_col_distinct");
    if (in_rc0.kind != c.LP_RESULT_COLUMN) return decline("multi_col_distinct");

    const src = bindBaseSource(arena, env.inner, env.cte_name, 0, provider) orelse
        return decline("inner_source_not_parquet_file");
    // Bound only to prove it cannot fault: the plan reads the user's own WHERE node.
    if (ins.where != null) {
        const w = bindExpr(arena, ins.where, src.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(w, false)) return decline("fault_suppression_risk");
    }

    const in_items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, false) catch |e|
        return decline(bindErrorReason(e));
    if (in_items.len != 1 or in_items[0].expr.* != .col_ref) return decline("non_column_distinct_expr");
    if (grouped) {
        const key = bindExpr(arena, ins.group_by.items[0], src.schema, guard) catch return null;
        if (plainGroupKey(key, in_items) != in_items[0].expr.col_ref.ordinal) return null;
    }
    const col_meta = src.meta.cols[in_items[0].expr.col_ref.ordinal];
    // COUNT(*) over SELECT DISTINCT counts the NULL group, while COUNT(DISTINCT k) omits it; require proven non-null.
    if (!col_meta.non_null) return decline("nullable_distinct_key");

    const derived = buildOutputSchemaAndAliases(arena, in_items, src.schema, 1, env.outer_qualifier) catch
        return decline("out_of_memory");
    const os_rc0: *c.LpNode = os.result_columns.items[0] orelse return decline("outer_select_not_count_star");
    if (os_rc0.kind != c.LP_RESULT_COLUMN) return decline("outer_select_not_count_star");
    const os_expr_node: *c.LpNode = os_rc0.u.result_column.expr orelse return decline("outer_select_not_count_star");
    const os_bound = bindExpr(arena, os_expr_node, derived.schema, guard) catch |e|
        return decline(bindErrorReason(e));
    if (!isBoundCountStar(os_bound)) return decline("outer_select_not_count_star");
    // `SELECT COUNT(DISTINCT <inner item>) [AS <outer alias>] FROM <inner FROM> [WHERE <inner WHERE>]`, of the user's
    // own nodes: literals keep their tokens (`1e309`) and the alias its delimiters (`[n]`), naming the column as the
    // unrewritten query does. `planBoundSelect` plans a clone, so the user's tree and its parents stay as they are.
    const call: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_FUNCTION) orelse return decline("out_of_memory");
    call.u.function.name = c.lp_strdup(lp, "count") orelse return decline("out_of_memory");
    call.u.function.args = oneNode(lp, in_rc0.u.result_column.expr orelse return decline("multi_col_distinct")) orelse
        return decline("out_of_memory");
    call.u.function.distinct = 1;
    const item: *c.LpNode = c.lp_node_alloc(lp, c.LP_RESULT_COLUMN) orelse return decline("out_of_memory");
    item.u.result_column.expr = call;
    // An unaliased COUNT(*) is named for the call the user wrote, not for COUNT(DISTINCT k).
    item.u.result_column.alias = os_rc0.u.result_column.alias orelse
        c.lp_strdup(lp, (std.fmt.allocPrintSentinel(arena, "\"{s}\"", .{os_bound.func.name}, 0) catch
            return decline("out_of_memory")).ptr) orelse return decline("out_of_memory");
    const sel: *c.LpNode = c.lp_node_alloc(lp, c.LP_STMT_SELECT) orelse return decline("out_of_memory");
    sel.u.select.result_columns = oneNode(lp, item) orelse return decline("out_of_memory");
    sel.u.select.from = ins.from;
    sel.u.select.where = ins.where;
    // The single-table planner refuses what it cannot run before anything executes: the query then runs unrewritten.
    const plan = arena.create(sql_parser.ParsedQuery) catch return decline("out_of_memory");
    plan.* = sql_parser.planBoundSelect(arena, sel, lp) catch return decline("bound_plan_refused");

    return .{
        .rule = .count_distinct_fold,
        .reason = "count_distinct_fold",
        .action = .{ .bound = plan },
    };
}

/// A node list holding `node` alone, in `lp`.
fn oneNode(lp: *c.arena_t, node: *c.LpNode) ?c.LpNodeList {
    const items: [*c][*c]c.LpNode = @ptrCast(@alignCast(c.arena_alloc(lp, @sizeOf([*c]c.LpNode)) orelse return null));
    items[0] = node;
    return .{ .items = items, .count = 1, .capacity = 1 };
}

const InnerSource = struct {
    schema: BoundSchema,
    is_join: bool,
    max_rows: ?i64,
};

fn addMetaCols(arena: std.mem.Allocator, cols: *std.ArrayList(BoundCol), meta: TableMeta, qual: ?[]const u8) !void {
    for (meta.cols) |cm| {
        try cols.append(arena, .{
            .name = cm.name,
            .col_type = cm.col_type,
            .non_null = cm.non_null,
            .has_minmax = cm.has_minmax,
            .min_i64 = cm.min_i64,
            .max_i64 = cm.max_i64,
            .required_plain_i64 = cm.required_plain_i64,
            .qualifier = qual,
        });
    }
}

fn bindInnerSource(
    arena: std.mem.Allocator,
    sel_node: *const c.LpNode,
    forbidden_cte: ?[]const u8,
    rel_id: RelationId,
    provider: SchemaProvider,
    guard: stack_guard.Guard,
) ?InnerSource {
    if (sel_node.kind != c.LP_STMT_SELECT or sel_node.u.select.with != null) return null;
    const from: *c.LpNode = sel_node.u.select.from orelse return null;
    if (from.kind == c.LP_FROM_TABLE) {
        const src = bindBaseSource(arena, sel_node, forbidden_cte, rel_id, provider) orelse return null;
        return .{ .schema = src.schema, .is_join = false, .max_rows = src.meta.num_rows };
    }
    if (from.kind != c.LP_JOIN_CLAUSE) return null;
    var nodes: std.ArrayList(*c.LpNode) = .empty;
    var ons: std.ArrayList(*c.LpNode) = .empty;
    var nulls: std.ArrayList(sql_join.NullSide) = .empty;
    sql_join.flattenFrom(from, &nodes, &ons, &nulls, arena) catch return null;
    if (nulls.items.len != 0 or nodes.items.len < 2) return null;
    var cols: std.ArrayList(BoundCol) = .empty;
    var quals: std.ArrayList([]const u8) = .empty;
    var max_rows: ?i64 = 1;
    for (nodes.items) |node| {
        if (node.kind != c.LP_FROM_TABLE or node.u.from_table.schema != null or
            node.u.from_table.func_args.count != 0) return null;
        const raw_path = spanOrEmpty(node.u.from_table.name);
        if (raw_path.len == 0) return null;
        if (forbidden_cte) |cname| if (std.ascii.eqlIgnoreCase(raw_path, cname)) return null;
        const meta = provider.get(arena, raw_path) orelse return null;
        const al: ?[]const u8 = if (node.u.from_table.alias != null) spanOrEmpty(node.u.from_table.alias) else null;
        const qual = tableQualifierFromPath(raw_path, al);
        for (quals.items) |prev| if (std.ascii.eqlIgnoreCase(prev, qual)) return null;
        quals.append(arena, qual) catch return null;
        addMetaCols(arena, &cols, meta, qual) catch return null;
        max_rows = if (max_rows) |m|
            (if (meta.num_rows >= 0) std.math.mul(i64, m, meta.num_rows) catch null else null)
        else
            null;
    }
    const schema: BoundSchema = .{ .rel_id = rel_id, .qualifier = null, .cols = cols.items };
    for (ons.items) |on_n| {
        const ob = bindExpr(arena, on_n, schema, guard) catch return null;
        if (boundContainsWindow(ob) or boundExprMayFault(ob, false)) return null;
    }
    return .{ .schema = schema, .is_join = true, .max_rows = max_rows };
}

fn countCteRefsInTree(arena: std.mem.Allocator, root: *c.LpNode, cte_name: []const u8) ?usize {
    const Counter = struct {
        arena: std.mem.Allocator,
        name: []const u8,
        count: usize = 0,
        failed: bool = false,

        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            if (node.*.kind != c.LP_FROM_TABLE) return 0;
            const ft = node.*.u.from_table;
            if (ft.single_quoted != 0 or ft.schema != null or ft.func_args.count != 0) return 0;
            const raw = spanOrEmpty(ft.name);
            const nm = if (raw.len >= 2 and (raw[0] == '"' or raw[0] == '[' or raw[0] == '`'))
                parseSqlAlias(self.arena, raw) catch {
                    self.failed = true;
                    return 2;
                }
            else
                raw;
            if (std.ascii.eqlIgnoreCase(nm, self.name)) self.count += 1;
            return 0;
        }
    };
    var st: Counter = .{ .arena = arena, .name = cte_name };
    var vis: c.LpVisitor = .{ .user_data = &st, .enter = Counter.enter, .leave = null };
    if (c.lp_ast_walk(root, &vis) != 0 or st.failed) return null;
    return st.count;
}

/// String columns compared with numbers invoke `CAST(col AS BIGINT)`, which can fault inside the scan.
fn pairNeedsStrCast(a: *const BoundExpr, b: *const BoundExpr, schema: BoundSchema) bool {
    const ta = inferBoundType(a, schema);
    const tb = inferBoundType(b, schema);
    if (ta == .unknown or tb == .unknown) return false;
    return (a.* != .lit and ta == .string and tb != .string) or
        (b.* != .lit and tb == .string and ta != .string);
}

fn predHasImplicitCast(e: *const BoundExpr, schema: BoundSchema) bool {
    return switch (e.*) {
        .col_ref, .lit, .star => false,
        .unary => |u| predHasImplicitCast(u.operand, schema),
        .binary => |b| blk: {
            const cmp = switch (b.op) {
                c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => true,
                else => false,
            };
            if (cmp and pairNeedsStrCast(b.left, b.right, schema)) break :blk true;
            break :blk predHasImplicitCast(b.left, schema) or predHasImplicitCast(b.right, schema);
        },
        .between => |bt| pairNeedsStrCast(bt.expr, bt.low, schema) or
            pairNeedsStrCast(bt.expr, bt.high, schema) or predHasImplicitCast(bt.expr, schema),
        .in_list => |iv| predHasImplicitCast(iv.expr, schema) or for (iv.values) |v| {
            if (pairNeedsStrCast(iv.expr, v, schema) or predHasImplicitCast(v, schema)) break true;
        } else false,
        .case_ => |cs| (cs.operand != null and predHasImplicitCast(cs.operand.?, schema)) or
            (cs.else_expr != null and predHasImplicitCast(cs.else_expr.?, schema)) or for (cs.when_exprs) |w|
        {
            if (predHasImplicitCast(w, schema)) break true;
        } else false,
        .func => |f| for (f.args) |a| {
            if (predHasImplicitCast(a, schema)) break true;
        } else false,
        else => true,
    };
}

/// Push outer WHERE conjuncts over plain exact GROUP BY keys inside a grouped subquery or CTE.
fn tryGroupKeyPredicatePushdown(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    clean_sql: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?Decision {
    if (root.kind != c.LP_STMT_SELECT or scanSyntaxHints(clean_sql).grouping) return null;
    const os = root.u.select;
    const env_opt = unwrapEnvelope(arena, root, parser_text);
    const join_cte = env_opt == null and os.with != null and os.from != null and os.from.*.kind == c.LP_JOIN_CLAUSE;
    if ((os.where == null and !join_cte) or (env_opt == null and !join_cte)) return null;

    var cte_name: ?[]const u8 = null;
    const inner_node: *c.LpNode = if (env_opt) |env| blk: {
        cte_name = env.cte_name;
        break :blk env.inner;
    } else blk: {
        const w = os.with.*.u.with;
        if (w.recursive != 0 or w.ctes.count != 1) return null;
        const cte: *c.LpNode = w.ctes.items[0] orelse return null;
        if (cte.u.cte.columns.count != 0) return null;
        cte_name = parseSqlAlias(arena, spanOrEmpty(cte.u.cte.name)) catch return null;
        break :blk cte.u.cte.select orelse return null;
    };
    if (inner_node.kind != c.LP_STMT_SELECT) return null;
    const ins = inner_node.u.select;
    if (ins.group_by.count == 0 or ins.distinct != 0 or ins.limit != null or
        ins.order_by.count != 0 or ins.window_defs.count != 0) return null;

    const guard = stack_guard.Guard.start();
    const inner_src = bindInnerSource(arena, inner_node, cte_name, 0, provider, guard) orelse return null;
    if (bindOpt(arena, ins.where, inner_src.schema, guard) catch return null) |iw| {
        if (boundContainsWindow(iw) or boundExprMayFault(iw, false)) return null;
    }
    const in_items = bindSelectList(arena, ins.result_columns, inner_src.schema, guard, false, false) catch
        return null;
    if (hasDuplicateOutputNames(in_items)) return null;
    const agg_ctx: AggFaultCtx = .{ .schema = inner_src.schema, .max_rows = inner_src.max_rows };
    for (in_items) |it| {
        if (boundContainsWindow(it.expr) or boundExprMayFaultWith(it.expr, false, agg_ctx)) return null;
    }
    if (bindOpt(arena, ins.having, inner_src.schema, guard) catch return null) |hv| {
        if (boundContainsWindow(hv) or boundExprMayFaultWith(hv, false, agg_ctx)) return null;
    }

    var group_keys: std.ArrayList(*const BoundExpr) = .empty;
    for (0..@intCast(ins.group_by.count)) |i| {
        const gn: *c.LpNode = ins.group_by.items[i] orelse return null;
        if (gn.kind == c.LP_EXPR_LITERAL_INT) return null;
        const gb = bindExpr(arena, gn, inner_src.schema, guard) catch return null;
        if (boundContainsWindow(gb) or boundExprMayFault(gb, false)) return null;
        if (gb.* == .col_ref) {
            if (std.ascii.eqlIgnoreCase(gb.col_ref.name, "all")) return null;
            if (gn.kind == c.LP_EXPR_COLUMN_REF and gn.u.column_ref.table == null) {
                for (in_items) |it| if (it.explicit_alias and
                    std.ascii.eqlIgnoreCase(it.out_name, gb.col_ref.name) and !boundExprEqual(it.expr, gb)) return null;
            }
            group_keys.append(arena, gb) catch return null;
        }
    }
    if (group_keys.items.len == 0) return null;

    if (env_opt) |env| {
        if (env.cte_name) |cname| if ((countCteRefsInTree(arena, root, cname) orelse return null) != 1) return null;
        const derived = buildOutputSchemaAndAliases(arena, in_items, inner_src.schema, 1, env.outer_qualifier) catch
            return null;
        var conj_nodes: std.ArrayList(*c.LpNode) = .empty;
        splitNodeAnd(arena, os.where, &conj_nodes) catch return null;
        const conjuncts = arena.alloc(*const BoundExpr, conj_nodes.items.len) catch return null;
        for (conj_nodes.items, conjuncts) |n, *b| {
            b.* = bindExpr(arena, n, derived.schema, guard) catch return null;
            if (boundContainsWindow(b.*)) return null;
        }
        const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return null;
        prepareForUnparse(arena, lp, q, text_rewritten) catch return null;
        const q_inner: *c.LpNode = if (env.cte_name != null)
            q.u.select.with.*.u.with.ctes.items[0].*.u.cte.select
        else
            q.u.select.from.*.u.from_subquery.select;
        var sub: Substitute = .{ .lp = lp, .schema = derived.schema, .items = ins.result_columns };
        var residual: ?*c.LpNode = null;
        var any_pushed = false;
        for (conj_nodes.items, conjuncts) |node, conj| {
            const copy: *c.LpNode = c.lp_node_clone(lp, node) orelse return null;
            if (!boundExprMayFault(conj, false) and !predHasImplicitCast(conj, derived.schema) and
                (pushable(arena, conj, group_keys.items, in_items, true) catch return null))
            {
                if (!sub.run(copy)) return null;
                q_inner.u.select.where = andNodes(lp, q_inner.u.select.where, copy) catch return null;
                any_pushed = true;
            } else {
                if (boundExprMayFault(conj, false)) return null;
                residual = andNodes(lp, residual, copy) catch return null;
            }
        }
        if (!any_pushed) return null;
        q.u.select.where = residual;
        return .{
            .rule = .group_key_predicate_pushdown,
            .reason = "pushed_group_key_predicate_into_grouped_subquery",
            .action = .{ .rewritten_sql = .{ .sql = unparsed(arena, lp, q) orelse return null } },
        };
    }

    // Mode 2: single CTE referenced in an outer INNER/comma join (keep outer filters intact).
    var outer_nodes: std.ArrayList(*c.LpNode) = .empty;
    var outer_ons: std.ArrayList(*c.LpNode) = .empty;
    var outer_nulls: std.ArrayList(sql_join.NullSide) = .empty;
    sql_join.flattenFrom(os.from, &outer_nodes, &outer_ons, &outer_nulls, arena) catch return null;
    if (outer_nulls.items.len != 0 or outer_nodes.items.len < 2) return null;

    const derived_base = buildOutputSchemaAndAliases(arena, in_items, inner_src.schema, 1, null) catch return null;
    var outer_cols: std.ArrayList(BoundCol) = .empty;
    var outer_quals: std.ArrayList([]const u8) = .empty;
    var cte_quals: std.ArrayList([]const u8) = .empty;
    for (outer_nodes.items) |node| {
        if (node.kind != c.LP_FROM_TABLE or node.u.from_table.schema != null or
            node.u.from_table.func_args.count != 0) return null;
        const ft = node.u.from_table;
        const raw_name = spanOrEmpty(ft.name);
        if (raw_name.len == 0) return null;
        const is_cte = ft.single_quoted == 0 and std.ascii.eqlIgnoreCase(
            parseSqlAlias(arena, raw_name) catch return null,
            cte_name.?,
        );
        const al_raw: ?[]const u8 = if (ft.alias != null) spanOrEmpty(ft.alias) else null;
        const qual = if (is_cte)
            (parseSqlAlias(arena, al_raw orelse raw_name) catch return null)
        else
            tableQualifierFromPath(raw_name, al_raw);
        for (outer_quals.items) |pq| if (std.ascii.eqlIgnoreCase(pq, qual)) return null;
        outer_quals.append(arena, qual) catch return null;
        if (is_cte) {
            cte_quals.append(arena, qual) catch return null;
            for (derived_base.schema.cols) |dc| {
                var col = dc;
                col.qualifier = qual;
                outer_cols.append(arena, col) catch return null;
            }
        } else {
            addMetaCols(arena, &outer_cols, provider.get(arena, raw_name) orelse return null, qual) catch
                return null;
        }
    }
    const n_refs = countCteRefsInTree(arena, root, cte_name.?) orelse return null;
    if (cte_quals.items.len == 0 or n_refs != cte_quals.items.len) return null;
    const outer_schema: BoundSchema = .{ .rel_id = 1, .qualifier = null, .cols = outer_cols.items };

    var all_conjs: std.ArrayList(*c.LpNode) = .empty;
    for (outer_ons.items) |on_n| all_conjs.append(arena, on_n) catch return null;
    if (os.where != null) splitNodeAnd(arena, os.where, &all_conjs) catch return null;

    const PushCand = struct { node: *c.LpNode, ref_idx: usize, inner_qual: ?[]const u8 };
    var cands: std.ArrayList(PushCand) = .empty;
    for (all_conjs.items) |cn| {
        const cb = bindExpr(arena, cn, outer_schema, guard) catch return null;
        if (boundContainsWindow(cb)) return null;
        var refs: std.ArrayList(BoundRef) = .empty;
        collectBoundRefs(arena, cb, &refs) catch return null;
        var target_ref: ?usize = null;
        for (refs.items) |r| {
            const rq = outer_cols.items[r.ordinal].qualifier.?;
            const idx: ?usize = for (cte_quals.items, 0..) |cq, ci| {
                if (std.ascii.eqlIgnoreCase(rq, cq)) break ci;
            } else null;
            if (idx == null or (target_ref != null and target_ref.? != idx.?)) {
                target_ref = null;
                break;
            }
            target_ref = idx;
        }
        var pushed = false;
        if (target_ref) |ridx| {
            const d_j: BoundSchema = .{
                .rel_id = 1,
                .qualifier = cte_quals.items[ridx],
                .cols = derived_base.schema.cols,
            };
            if (bindExpr(arena, cn, d_j, guard) catch null) |cj| {
                if (!boundExprMayFault(cj, false) and !predHasImplicitCast(cj, d_j) and
                    (pushable(arena, cj, group_keys.items, in_items, true) catch return null))
                {
                    var irefs: std.ArrayList(BoundRef) = .empty;
                    collectBoundRefs(arena, cj, &irefs) catch return null;
                    var iq: ?[]const u8 = null;
                    var multi_iq = false;
                    for (irefs.items) |ir| {
                        const ir_ord = in_items[ir.ordinal].expr.col_ref.ordinal;
                        const col_q = inner_src.schema.cols[ir_ord].qualifier orelse "";
                        if (iq == null) iq = col_q else if (!std.ascii.eqlIgnoreCase(iq.?, col_q)) multi_iq = true;
                    }
                    cands.append(arena, .{
                        .node = cn,
                        .ref_idx = ridx,
                        .inner_qual = if (multi_iq) null else iq,
                    }) catch return null;
                    pushed = true;
                }
            }
        }
        if (!pushed and boundExprMayFault(cb, false)) return null;
    }

    var shared_iq: ?[]const u8 = null;
    if (cte_quals.items.len >= 2 and inner_src.is_join) {
        shared_iq = for (cands.items) |cand| {
            const iq = cand.inner_qual orelse continue;
            const ok = for (0..cte_quals.items.len) |rj| {
                if (!for (cands.items) |c2| {
                    if (c2.ref_idx == rj and c2.inner_qual != null and
                        std.ascii.eqlIgnoreCase(c2.inner_qual.?, iq)) break true;
                } else false) break false;
            } else true;
            if (ok) break iq;
        } else return null;
    } else for (0..cte_quals.items.len) |rj| {
        if (!for (cands.items) |c2| {
            if (c2.ref_idx == rj) break true;
        } else false) return null;
    }

    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return null;
    prepareForUnparse(arena, lp, q, text_rewritten) catch return null;
    const q_inner: *c.LpNode = q.u.select.with.*.u.with.ctes.items[0].*.u.cte.select;
    var combined: ?*c.LpNode = null;
    for (0..cte_quals.items.len) |rj| {
        const d_j: BoundSchema = .{ .rel_id = 1, .qualifier = cte_quals.items[rj], .cols = derived_base.schema.cols };
        var sub: Substitute = .{ .lp = lp, .schema = d_j, .items = ins.result_columns };
        var p_j: ?*c.LpNode = null;
        for (cands.items) |cand| {
            if (cand.ref_idx != rj) continue;
            if (shared_iq) |siq| if (cand.inner_qual == null or
                !std.ascii.eqlIgnoreCase(cand.inner_qual.?, siq)) continue;
            const copy: *c.LpNode = c.lp_node_clone(lp, cand.node) orelse return null;
            if (!sub.run(copy)) return null;
            p_j = andNodes(lp, p_j, copy) catch return null;
        }
        if (combined == null) combined = p_j else {
            const or_n: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_BINARY_OP) orelse return null;
            or_n.u.binary.op = c.LP_OP_OR;
            or_n.u.binary.left = combined;
            or_n.u.binary.right = p_j orelse return null;
            combined = or_n;
        }
    }
    q_inner.u.select.where = andNodes(lp, q_inner.u.select.where, combined orelse return null) catch return null;
    return .{
        .rule = .group_key_predicate_pushdown,
        .reason = "pushed_group_key_predicate_into_grouped_subquery",
        .action = .{ .rewritten_sql = .{ .sql = unparsed(arena, lp, q) orelse return null } },
    };
}

/// Keep the grouping intact. Only the result list of a single-reader stage shrinks.
fn tryGroupedProjection(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
) ?Decision {
    const env = unwrapEnvelope(arena, root, text) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const ins = env.inner.u.select;
    const os = root.u.select;
    if (ins.group_by.count == 0 or ins.distinct != 0 or ins.window_defs.count != 0 or
        ins.having != null or ins.order_by.count != 0 or ins.limit != null or os.window_defs.count != 0) return null;
    const src = bindBaseSource(arena, env.inner, env.cte_name, 0, provider) orelse return null;
    const guard = stack_guard.Guard.start();
    const items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, true) catch return null;
    if (hasDuplicateOutputNames(items)) return null;
    if (bindOpt(arena, ins.where, src.schema, guard) catch return null) |w| if (boundContainsWindow(w)) return null;
    const keys = arena.alloc(bool, src.schema.cols.len) catch return null;
    @memset(keys, false);
    for (0..@intCast(ins.group_by.count)) |i| {
        const g = bindExpr(arena, ins.group_by.items[i], src.schema, guard) catch return null;
        keys[plainGroupKey(g, items) orelse return null] = true;
    }
    for (items) |it| {
        if (boundContainsWindow(it.expr)) return null;
        if (it.expr.* != .col_ref and !boundContainsAgg(it.expr)) return null;
        if (it.expr.* == .col_ref and !keys[it.expr.col_ref.ordinal]) return null;
    }

    const derived = buildOutputSchemaAndAliases(arena, items, src.schema, 1, env.outer_qualifier) catch return null;
    var refs: std.ArrayList(BoundRef) = .empty;
    const reader = struct {
        fn read(a: std.mem.Allocator, node: [*c]c.LpNode, schema: BoundSchema, out: *std.ArrayList(BoundRef)) !void {
            const e = try bindExpr(a, node, schema, .start());
            // The bound function records FILTER but omits its predicate's reads.
            if (e.* == .star or containsWindowOrFilter(true, e)) return error.UnsupportedSyntax;
            try collectBoundRefs(a, e, out);
        }
    };
    for (0..@intCast(os.result_columns.count)) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return null;
        if (rc.kind != c.LP_RESULT_COLUMN) return null;
        reader.read(arena, rc.u.result_column.expr, derived.schema, &refs) catch return null;
    }
    for ([_][*c]c.LpNode{ os.where, os.having }) |n| {
        if (n != null) reader.read(arena, n, derived.schema, &refs) catch return null;
    }
    for (0..@intCast(os.group_by.count)) |i|
        reader.read(arena, os.group_by.items[i], derived.schema, &refs) catch return null;
    for (0..@intCast(os.order_by.count)) |i|
        reader.read(arena, os.order_by.items[i].*.u.order_term.expr, derived.schema, &refs) catch return null;
    _ = parseLimitClause(os.limit) catch return null;

    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return null;
    const copy = unwrapEnvelope(arena, q, text) orelse return null;
    const list = &copy.inner.u.select.result_columns;
    var kept: usize = 0;
    for (items, 0..) |it, i| {
        // Integer grouping routes can require the key in the output. Only prune variable-width text.
        if (it.expr.* == .col_ref and it.expr.col_ref.col_type == .string) {
            for (refs.items) |ref| {
                if (ref.ordinal == i) break;
            } else continue;
        }
        list.items[kept] = list.items[i];
        kept += 1;
    }
    if (kept == items.len) return null;
    if (kept == 0) {
        // Counting saves text I/O but the extra state per group can slow queries near the memory limit.
        if (items.len == 1) {
            if (ins.group_by.count != 1) return null;
            const rc: *c.LpNode = list.items[0] orelse return null;
            if (rc.kind != c.LP_RESULT_COLUMN) return null;
            rc.u.result_column.alias = null;
            rc.u.result_column.expr = countStar(arena, lp) orelse return null;
        }
        // With multiple text keys, keep the first instead of adding aggregate state.
        kept = 1;
    }
    list.count = @intCast(kept);
    prepareForUnparse(arena, lp, q, false) catch return null;
    return .{
        .rule = .grouped_projection,
        .reason = "omitted_unread_group_keys",
        .action = .{ .rewritten_sql = .{ .sql = unparsed(arena, lp, q) orelse return null } },
    };
}

// ---------------------------------------------------------------------------
// Rules 5 and 6: a projection-only derived table or CTE inlined into its outer query, and its ORDER BY dropped when
// the outer query cannot see order
// ---------------------------------------------------------------------------

/// `SELECT <outer> FROM (SELECT <items> FROM 'f' [WHERE w] [ORDER BY o])` planned as one single-table query: each
/// derived column the outer query reads becomes a clone of the inner item it names. The staged answer must stay the
/// answer, its names and its errors included:
///   - An outer name (an alias, or the column an unaliased item reads) must not be another source column: a bare
///     ORDER BY or GROUP BY name resolves to an alias first, so an inlined `b` would read the alias `b` (capture).
///   - The stage computes every item for every row, so an item that may fault must stay computed for every row: it
///     is read by an outer select item directly or as an aggregate's argument, and no outer WHERE, LIMIT or HAVING
///     skips rows. An unread item that may fault declines; at most one item may fault, so errors keep their order.
///   - Rule 5: an inner ORDER BY is dropped only under an ungrouped aggregate whose result no input order can change.
fn tryRule56(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    parser_text: []const u8,
    provider: SchemaProvider,
    lp: *c.arena_t,
) ?Decision {
    const env = unwrapEnvelope(arena, root, parser_text) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const os = env.outer.u.select;
    const ins = env.inner.u.select;
    if (ins.group_by.count > 0 or ins.having != null or ins.distinct != 0 or ins.window_defs.count > 0) return null;
    if (ins.limit != null) return decline("inner_has_limit_or_offset");
    if (os.distinct != 0 or os.window_defs.count > 0) return decline("outer_distinct_or_window_def");
    const guard = stack_guard.Guard.start();
    const src = bindBaseSource(arena, env.inner, env.cte_name, 0, provider) orelse
        return decline("inner_source_not_parquet_file");
    const in_items = bindSelectList(arena, ins.result_columns, src.schema, guard, false, false) catch |e|
        return decline(bindErrorReason(e));
    if (hasDuplicateOutputNames(in_items)) return decline("duplicate_output_column");
    for (in_items) |it| {
        if (boundContainsWindow(it.expr) or boundContainsAgg(it.expr)) return null;
        // An aggregate's argument and a projection disagree on x / 0 (NaN against Infinity): keep the stage's answer.
        if (boundContainsDiv(it.expr)) return decline("division_in_inner_item");
    }
    const in_where = bindOpt(arena, ins.where, src.schema, guard) catch |e| return decline(bindErrorReason(e));
    for (0..@intCast(ins.order_by.count)) |i| {
        const oe = (ins.order_by.items[i] orelse return decline("unsupported_syntax")).*.u.order_term.expr;
        const o = bindExpr(arena, oe, src.schema, guard) catch |e| return decline(bindErrorReason(e));
        if (boundExprMayFault(o, false)) return decline("inner_order_may_fault");
    }
    const derived = buildOutputSchemaAndAliases(arena, in_items, src.schema, 1, env.outer_qualifier) catch
        return decline("out_of_memory");
    const ds = derived.schema;
    const os_where = bindOpt(arena, os.where, ds, guard) catch |e| return decline(bindErrorReason(e));
    const os_having = bindOpt(arena, os.having, ds, guard) catch |e| return decline(bindErrorReason(e));
    const grouped = os.group_by.count > 0;
    const may_skip_rows = os_where != null or os_having != null or os.limit != null;
    // The inner and outer WHERE become one, which the planner may evaluate in either order.
    if (os_where) |w| if (boundExprMayFault(w, false) or boundContainsWindow(w) or
        (in_where != null and boundExprMayFault(in_where.?, false))) return decline("fault_suppression_risk");

    // The outer items: their names, how each derived column is read, and whether the result can see input order.
    const n_out: usize = @intCast(os.result_columns.count);
    const names = arena.alloc(?[]const u8, n_out) catch return decline("out_of_memory");
    const by_function = arena.alloc(bool, n_out) catch return decline("out_of_memory");
    const direct = arena.alloc(bool, in_items.len) catch return decline("out_of_memory");
    @memset(direct, false);
    var any_agg = false;
    var order_free = true;
    for (0..n_out) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        if (rc.kind != c.LP_RESULT_COLUMN) return decline("unsupported_syntax");
        const e = bindExpr(arena, rc.u.result_column.expr, ds, guard) catch |err| return decline(bindErrorReason(err));
        if (boundContainsWindow(e)) return null;
        any_agg = any_agg or boundContainsAgg(e);
        order_free = order_free and orderFree(e, ds);
        if (aggOfComputed(e, in_items, true)) return decline("aggregate_of_computed_item");
        const agg_arg = e.* == .func and e.func.win == null and !e.func.has_filter and e.func.args.len > 0;
        const top = if (agg_arg) e.func.args[0] else e;
        if (top.* == .col_ref) direct[top.col_ref.ordinal] = true;
        names[i] = if (rc.u.result_column.alias != null)
            parseResultAlias(arena, spanOrEmpty(rc.u.result_column.alias)) catch |err| return decline(bindErrorReason(err))
        else if (e.* == .col_ref) e.col_ref.name else null;
        // An ungrouped unaliased SUM, MIN, MAX or AVG is named for its function; COUNT and the rest by their text.
        by_function[i] = !grouped and e.* == .func and expr_parser.isSqlAggName(e.func.name) and !e.func.distinct and
            !e.func.has_filter and !std.ascii.eqlIgnoreCase(e.func.name, "count");
        const name = names[i] orelse continue;
        for (src.schema.cols, 0..) |col, s| if (std.ascii.eqlIgnoreCase(name, col.name)) {
            const same = e.* == .col_ref and in_items[e.col_ref.ordinal].expr.* == .col_ref and
                in_items[e.col_ref.ordinal].expr.col_ref.ordinal == s;
            if (!same) return decline("outer_alias_shadows_source_column");
        };
    }
    if (os_having) |h| {
        order_free = order_free and orderFree(h, ds);
        if (aggOfComputed(h, in_items, false)) return decline("aggregate_of_computed_item");
    }
    if (ins.order_by.count > 0 and (grouped or !any_agg or !order_free))
        return decline("outer_consumer_requires_order");

    // Inline into a clone of the outer query.
    const q: *c.LpNode = c.lp_node_clone(lp, env.outer) orelse return decline("out_of_memory");
    const uses = arena.alloc(u32, in_items.len) catch return decline("out_of_memory");
    @memset(uses, 0);
    var sub: Substitute = .{ .lp = lp, .schema = ds, .items = ins.result_columns, .uses = uses };
    const qs = &q.u.select;
    for (0..n_out) |i| {
        const rc: *c.LpNode = qs.result_columns.items[i] orelse return decline("unsupported_syntax");
        if (rc.u.result_column.alias == null and names[i] != null)
            rc.u.result_column.alias = quotedIdentZ(arena, lp, names[i].?) orelse return decline("out_of_memory");
        const before = if (names[i] == null) std.mem.span(c.lp_ast_to_sql(rc.u.result_column.expr, lp) orelse
            return decline("out_of_memory")) else "";
        if (!sub.run(rc.u.result_column.expr)) return decline("out_of_memory");
        // An item named by its text keeps its name only if inlining leaves the text as it was.
        if (names[i] == null and !by_function[i] and !std.mem.eql(u8, before, std.mem.span(
            c.lp_ast_to_sql(rc.u.result_column.expr, lp) orelse return decline("out_of_memory"),
        ))) return decline("unaliased_outer_expression");
    }
    for (0..@intCast(qs.group_by.count)) |i| {
        const g: *c.LpNode = qs.group_by.items[i] orelse return decline("unsupported_syntax");
        const b = bindExpr(arena, g, ds, guard) catch |e| return decline(bindErrorReason(e));
        if (b.* != .col_ref or in_items[b.col_ref.ordinal].expr.* != .col_ref) return decline("computed_group_by");
        if (!sub.run(g)) return decline("out_of_memory");
    }
    for (0..@intCast(qs.order_by.count)) |i| {
        const term: *c.LpNode = qs.order_by.items[i] orelse return decline("unsupported_syntax");
        const oe: *c.LpNode = term.u.order_term.expr orelse return decline("unsupported_syntax");
        // A bare name that is an outer name reads that item, as the planner resolves it, and stays.
        if (oe.kind == c.LP_EXPR_COLUMN_REF and oe.u.column_ref.table == null and outerName(names, oe)) continue;
        const b = bindExpr(arena, oe, ds, guard) catch |e| return decline(bindErrorReason(e));
        if (aggOfComputed(b, in_items, false)) return decline("aggregate_of_computed_item");
        // `ORDER BY 2` is a position, not the constant.
        if (b.* == .col_ref and in_items[b.col_ref.ordinal].expr.* == .lit)
            return decline("inline_literal_in_order_by");
        if (!sub.run(oe)) return decline("out_of_memory");
    }
    if (!sub.run(qs.having) or !sub.run(qs.where)) return decline("out_of_memory");
    var faulting: usize = 0;
    for (in_items, uses, direct) |it, n, read_whole| {
        // An unread item is not computed: an error it would raise would vanish.
        if (n == 0) return decline("unreferenced_inner_item");
        if (!boundExprMayFault(it.expr, false)) {
            // A copy of a computed item is computed again: only a column or a constant may be read twice.
            if (n > 1 and it.expr.* != .col_ref and it.expr.* != .lit) return decline("inline_expansion_duplicates");
            continue;
        }
        faulting += 1;
        if (n > 1 or !read_whole or may_skip_rows or faulting > 1) return decline("fault_suppression_risk");
    }
    qs.with = null;
    qs.from = c.lp_node_clone(lp, ins.from) orelse return decline("out_of_memory");
    const in_w: ?*c.LpNode = if (ins.where == null) null else c.lp_node_clone(lp, ins.where) orelse
        return decline("out_of_memory");
    qs.where = andNodes(lp, in_w, qs.where) catch return decline("out_of_memory");
    const plan = arena.create(sql_parser.ParsedQuery) catch return decline("out_of_memory");
    plan.* = sql_parser.planBoundSelect(arena, q, lp) catch return decline("bound_plan_refused");
    return .{
        .rule = .inline_projection_derived_table,
        .reason = if (ins.order_by.count > 0)
            "dropped_derived_order_by_and_inlined_projection"
        else
            "inlined_projection_derived_table",
        .action = .{ .bound = plan },
    };
}

fn bindOpt(
    arena: std.mem.Allocator,
    node: [*c]c.LpNode,
    schema: BoundSchema,
    guard: stack_guard.Guard,
) BindError!?*const BoundExpr {
    return if (node != null) try bindExpr(arena, node, schema, guard) else null;
}

/// Whether `e` contains a division or modulo operator (`/` or `%`, or an `intdiv`/`mod` call) in the bound AST,
/// ignoring string literals and identifiers whose spelling contains `/` or `%`.
fn boundContainsDiv(e: *const BoundExpr) bool {
    return switch (e.*) {
        .col_ref, .lit, .star => false,
        .unary => |u| boundContainsDiv(u.operand),
        .binary => |b| b.op == c.LP_OP_DIV or b.op == c.LP_OP_MOD or
            boundContainsDiv(b.left) or boundContainsDiv(b.right),
        .cast => |ct| boundContainsDiv(ct.expr),
        .between => |bt| boundContainsDiv(bt.expr) or boundContainsDiv(bt.low) or boundContainsDiv(bt.high),
        .in_list => |iv| boundContainsDiv(iv.expr) or for (iv.values) |v| {
            if (boundContainsDiv(v)) break true;
        } else false,
        .case_ => |cs| (cs.operand != null and boundContainsDiv(cs.operand.?)) or
            (cs.else_expr != null and boundContainsDiv(cs.else_expr.?)) or for (cs.when_exprs) |w|
        {
            if (boundContainsDiv(w)) break true;
        } else false,
        .func => |f| std.mem.eql(u8, f.name, "//") or std.mem.eql(u8, f.name, "\"//\"") or
            std.ascii.eqlIgnoreCase(f.name, "intdiv") or std.ascii.eqlIgnoreCase(f.name, "mod") or
            for (f.args) |a| {
                if (boundContainsDiv(a)) break true;
            } else false,
    };
}

/// Whether an aggregate in `e` that the engine cannot fold over an expression would read a computed inner item: the
/// engine types `approx_count_distinct` and the min or max under post-aggregate arithmetic (`min(x) + 1`, HAVING,
/// ORDER BY) only over a column, which the stage gives it and inlining would not. `top`: `e` is a whole select item.
fn aggOfComputed(e: *const BoundExpr, items: []const BoundSelectItem, top: bool) bool {
    return switch (e.*) {
        .col_ref, .lit, .star => false,
        .unary => |u| aggOfComputed(u.operand, items, false),
        .binary => |b| aggOfComputed(b.left, items, false) or aggOfComputed(b.right, items, false),
        .cast => |ct| aggOfComputed(ct.expr, items, false),
        .func => |f| blk: {
            if (f.win == null and expr_parser.isSqlAggName(f.name) and
                (!top or std.ascii.eqlIgnoreCase(f.name, "approx_count_distinct")))
            {
                for (f.args) |a| if (readsComputed(a, items)) break :blk true;
            }
            for (f.args) |a| if (aggOfComputed(a, items, false)) break :blk true;
            break :blk false;
        },
        .between => |bt| aggOfComputed(bt.expr, items, false) or aggOfComputed(bt.low, items, false) or
            aggOfComputed(bt.high, items, false),
        .in_list => |iv| aggOfComputed(iv.expr, items, false) or for (iv.values) |v| {
            if (aggOfComputed(v, items, false)) break true;
        } else false,
        .case_ => |cs| (cs.operand != null and aggOfComputed(cs.operand.?, items, false)) or
            (cs.else_expr != null and aggOfComputed(cs.else_expr.?, items, false)) or for (cs.when_exprs) |w|
        {
            if (aggOfComputed(w, items, false)) break true;
        } else false,
    };
}

fn readsComputed(e: *const BoundExpr, items: []const BoundSelectItem) bool {
    return switch (e.*) {
        .col_ref => |r| items[r.ordinal].expr.* != .col_ref,
        .lit, .star => false,
        .unary => |u| readsComputed(u.operand, items),
        .binary => |b| readsComputed(b.left, items) or readsComputed(b.right, items),
        .cast => |ct| readsComputed(ct.expr, items),
        .func => |f| for (f.args) |a| {
            if (readsComputed(a, items)) break true;
        } else false,
        // Conservative: anything else that may hold a column counts as reading a computed item.
        else => true,
    };
}

/// Whether `e` reads derived columns only through aggregates no input order can change: COUNT, MIN, MAX, a quantile,
/// and SUM or AVG of an exact number (a float sum rounds in the order it adds).
fn orderFree(e: *const BoundExpr, schema: BoundSchema) bool {
    return switch (e.*) {
        .col_ref => false,
        .lit, .star => true,
        .unary => |u| orderFree(u.operand, schema),
        .binary => |b| orderFree(b.left, schema) and orderFree(b.right, schema),
        .cast => |ct| orderFree(ct.expr, schema),
        .func => |f| blk: {
            if (f.win != null or f.has_filter) break :blk false;
            const func = expr_parser.resolveAggFunc(f.name) orelse {
                for (f.args) |a| if (!orderFree(a, schema)) break :blk false;
                break :blk true;
            };
            break :blk switch (func) {
                .count, .count_distinct, .min, .max, .quantile_cont => true,
                .sum, .avg => f.args.len == 1 and switch (inferBoundType(f.args[0], schema)) {
                    .int, .decimal => true,
                    else => false,
                },
                else => false,
            };
        },
        else => false,
    };
}

/// Replaces each column reference to a derived column with a clone of the inner item it names, counting its uses.
const Substitute = struct {
    lp: *c.arena_t,
    schema: BoundSchema,
    items: c.LpNodeList,
    /// Uses of each item, counted for a caller that passes zeroed counters.
    uses: ?[]u32 = null,
    /// In QUALIFY, a bare name a base column does not take reads the SELECT item it aliases; base columns stay.
    qualify: ?QualifyAliasScope = null,
    /// An item it inlined is not a bare column.
    computed: bool = false,
    failed: bool = false,

    fn run(self: *Substitute, node: [*c]c.LpNode) bool {
        if (node == null) return true;
        var visitor: c.LpVisitor = .{ .user_data = self, .enter = enter, .leave = null };
        return c.lp_ast_walk(node, &visitor) == 0 and !self.failed;
    }

    fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
        const self: *Substitute = @ptrCast(@alignCast(v.*.user_data));
        if (node.*.kind != c.LP_EXPR_COLUMN_REF or node.*.u.column_ref.schema != null) return 0;
        const ref = node.*.u.column_ref;
        const tbl: ?[]const u8 = if (ref.table != null) std.mem.span(ref.table) else null;
        const ord = if (self.qualify) |qs|
            (if (tbl == null) qualifyAlias(qs, spanOrEmpty(ref.column)) else null) orelse return 0
        else
            self.schema.findCol(tbl, spanOrEmpty(ref.column)) orelse return 0;
        const item: *c.LpNode = self.items.items[ord];
        const copy: *c.LpNode = c.lp_node_clone(self.lp, item.u.result_column.expr) orelse {
            self.failed = true;
            return 2;
        };
        self.computed = self.computed or copy.kind != c.LP_EXPR_COLUMN_REF;
        node.* = copy.*;
        if (self.uses) |u| u[ord] += 1;
        return 1;
    }
};

fn outerName(names: []const ?[]const u8, ref: *const c.LpNode) bool {
    for (names) |n| if (n != null and std.ascii.eqlIgnoreCase(n.?, spanOrEmpty(ref.u.column_ref.column))) return true;
    return false;
}

fn andNodes(lp: *c.arena_t, left: ?*c.LpNode, right: [*c]c.LpNode) error{OutOfMemory}![*c]c.LpNode {
    const l = left orelse return right;
    if (right == null) return l;
    const r: *c.LpNode = right;
    const n: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
    n.u.binary.op = c.LP_OP_AND;
    n.u.binary.left = l;
    n.u.binary.right = r;
    return n;
}

/// `name`, in `lp`.
fn lpStr(arena: std.mem.Allocator, lp: *c.arena_t, name: []const u8) ?[*c]u8 {
    return c.lp_strdup(lp, (arena.dupeSentinel(u8, name, 0) catch return null).ptr);
}

/// A column reference, an integer literal or a table named `name`, which never needs quoting.
fn nameNode(arena: std.mem.Allocator, lp: *c.arena_t, kind: c.LpNodeKind, name: []const u8) ?*c.LpNode {
    const n: *c.LpNode = c.lp_node_alloc(lp, kind) orelse return null;
    const z = lpStr(arena, lp, name) orelse return null;
    switch (kind) {
        c.LP_EXPR_COLUMN_REF => n.u.column_ref.column = z,
        c.LP_EXPR_LITERAL_INT => n.u.literal.value = z,
        else => n.u.from_table.name = z,
    }
    return n;
}

fn resultNode(arena: std.mem.Allocator, lp: *c.arena_t, expr: *c.LpNode, alias: []const u8) ?*c.LpNode {
    const n: *c.LpNode = c.lp_node_alloc(lp, c.LP_RESULT_COLUMN) orelse return null;
    n.u.result_column.expr = expr;
    n.u.result_column.alias = lpStr(arena, lp, alias) orelse return null;
    return n;
}

fn countStar(arena: std.mem.Allocator, lp: *c.arena_t) ?*c.LpNode {
    const n: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_FUNCTION) orelse return null;
    n.u.function.name = lpStr(arena, lp, "COUNT") orelse return null;
    n.u.function.args = oneNode(lp, c.lp_node_alloc(lp, c.LP_EXPR_STAR) orelse return null) orelse return null;
    return n;
}

/// Rule 2's outer query over the union of partial aggregates: an aggregate becomes the column holding it, recorded
/// in `agg_nodes` for the branches to compute, and a group key its synthetic column.
const Rule2Outer = struct {
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    schema: BoundSchema,
    gb_synth: []const []const u8,
    aggs: []const AggSubst = &.{},
    agg_nodes: []?*c.LpNode = &.{},
    failed: bool = false,

    fn run(self: *Rule2Outer, node: [*c]c.LpNode) bool {
        if (node == null) return true;
        var visitor: c.LpVisitor = .{ .user_data = self, .enter = enter, .leave = null };
        return c.lp_ast_walk(node, &visitor) == 0 and !self.failed;
    }

    fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
        const self: *Rule2Outer = @ptrCast(@alignCast(v.*.user_data));
        const n: *c.LpNode = node;
        const name: []const u8 = switch (n.kind) {
            c.LP_EXPR_FUNCTION => blk: {
                if (n.u.function.over != null or !expr_parser.isSqlAggName(spanOrEmpty(n.u.function.name))) return 0;
                const b = bindExpr(self.arena, n, self.schema, stack_guard.Guard.start()) catch break :blk "";
                for (self.aggs, self.agg_nodes) |as, *slot| if (boundExprEqual(as.bound_node, b)) {
                    slot.* = slot.* orelse c.lp_node_clone(self.lp, n) orelse break :blk "";
                    break :blk as.synth_col;
                };
                break :blk "";
            },
            c.LP_EXPR_COLUMN_REF => blk: {
                const ref = n.u.column_ref;
                if (ref.schema != null) return 0;
                const tbl: ?[]const u8 = if (ref.table != null) std.mem.span(ref.table) else null;
                // Every name the caller maps binds to the union; one that does not would read a column it lacks.
                const ord = self.schema.findCol(tbl, spanOrEmpty(ref.column)) orelse break :blk "";
                break :blk self.gb_synth[ord];
            },
            else => return 0,
        };
        const repl = if (name.len == 0) null else nameNode(self.arena, self.lp, c.LP_EXPR_COLUMN_REF, name);
        n.* = (repl orelse {
            self.failed = true;
            return 2;
        }).*;
        return 1;
    }
};

/// Map an outer query's select items, ORDER BY and HAVING with `outer`, naming each unaliased item as rewrites-off
/// names it. A bare ORDER BY name that is an explicit outer alias reads that item, as the planner resolves it.
fn mapOuter(
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    outer: *Rule2Outer,
    qs: anytype,
    items: []const BoundSelectItem,
) bool {
    for (items, 0..) |it, i| {
        const rc: *c.LpNode = qs.result_columns.items[i];
        if (rc.u.result_column.alias == null)
            rc.u.result_column.alias = lpStr(arena, lp, it.out_name) orelse return false;
        if (!outer.run(rc.u.result_column.expr)) return false;
    }
    for (0..@intCast(qs.order_by.count)) |i| {
        const oe: *c.LpNode = qs.order_by.items[i].*.u.order_term.expr;
        if (oe.kind == c.LP_EXPR_COLUMN_REF and oe.u.column_ref.table == null) {
            const name = spanOrEmpty(oe.u.column_ref.column);
            if (for (items) |it| {
                if (it.explicit_alias and std.ascii.eqlIgnoreCase(it.out_name, name)) break true;
            } else false) continue;
        }
        if (!outer.run(oe)) return false;
    }
    return outer.run(qs.having);
}

/// A FROM of the synthetic table `name`, under the alias the user's FROM gives its rows.
fn fromNode(arena: std.mem.Allocator, lp: *c.arena_t, old: [*c]c.LpNode, name: []const u8) ?*c.LpNode {
    const from = nameNode(arena, lp, c.LP_FROM_TABLE, name) orelse return null;
    from.u.from_table.alias = if (old.*.kind == c.LP_FROM_SUBQUERY)
        old.*.u.from_subquery.alias
    else if (old.*.u.from_table.alias != null) old.*.u.from_table.alias else old.*.u.from_table.name;
    return from;
}

/// `node` unparsed, in `arena`: `analyze` frees `lp`, and with it the unparser's own copy, before a rule's text runs.
fn unparsed(arena: std.mem.Allocator, lp: *c.arena_t, node: *c.LpNode) ?[]const u8 {
    return arena.dupe(u8, std.mem.span(c.lp_ast_to_sql(node, lp) orelse return null)) catch null;
}

/// `q` unparsed, cut around its one `sentinel`, where the executor puts what Stage 1 found. Null if the user's query
/// spells the sentinel too.
fn splitAt(arena: std.mem.Allocator, lp: *c.arena_t, q: *c.LpNode, sentinel: []const u8) ?[2][]const u8 {
    const text = unparsed(arena, lp, q) orelse return null;
    const at = std.mem.indexOf(u8, text, sentinel) orelse return null;
    if (std.mem.indexOfPos(u8, text, at + 1, sentinel) != null) return null;
    return .{ text[0..at], text[at + sentinel.len ..] };
}

/// A column reference by its exact name, quoted so the unparse keeps its case.
fn columnNode(arena: std.mem.Allocator, lp: *c.arena_t, name: []const u8) ?*c.LpNode {
    const n = nameNode(arena, lp, c.LP_EXPR_COLUMN_REF, name) orelse return null;
    n.u.column_ref.quoted = c.LP_QUOTED_COLUMN;
    return n;
}

/// A node list holding `nodes`, in `lp`.
fn nodeList(lp: *c.arena_t, nodes: []const *c.LpNode) ?c.LpNodeList {
    if (nodes.len == 0) return .{ .items = null, .count = 0, .capacity = 0 };
    const items: [*c][*c]c.LpNode = @ptrCast(@alignCast(c.arena_alloc(lp, nodes.len * @sizeOf([*c]c.LpNode)) orelse
        return null));
    for (nodes, 0..) |n, i| items[i] = n;
    return .{ .items = items, .count = @intCast(nodes.len), .capacity = @intCast(nodes.len) };
}

/// `name` as a double-quoted identifier (`"` doubled), in `lp`: the planner reads a delimited alias as the name it spells.
fn quotedIdentZ(arena: std.mem.Allocator, lp: *c.arena_t, name: []const u8) ?[*c]u8 {
    const inner = std.mem.replaceOwned(u8, arena, name, "\"", "\"\"") catch return null;
    return lpStr(arena, lp, std.fmt.allocPrint(arena, "\"{s}\"", .{inner}) catch return null);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn testTableMeta(_: *anyopaque, _: std.mem.Allocator, path: []const u8) !?TableMeta {
    if (std.mem.indexOf(u8, path, "case_cols") != null) {
        return .{
            .num_rows = 1000,
            .cols = &.{
                .{
                    .name = "id",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 0,
                    .max_i64 = 999,
                },
                .{
                    .name = "ID",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 0,
                    .max_i64 = 999,
                },
                .{
                    .name = "k",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 0,
                    .max_i64 = 9,
                },
                .{
                    .name = "K",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 100,
                    .max_i64 = 109,
                },
                .{
                    .name = "v",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 1,
                    .max_i64 = 100,
                },
                .{
                    .name = "V",
                    .col_type = .{ .int = .i64 },
                    .non_null = true,
                    .has_minmax = true,
                    .min_i64 = 1000,
                    .max_i64 = 1999,
                },
            },
        };
    }
    if (std.mem.indexOf(u8, path, "big") != null) {
        return .{
            .num_rows = 49,
            .cols = &.{
                .{
                    .name = "kind",
                    .col_type = .string,
                    .non_null = false,
                },
                .{
                    .name = "v",
                    .col_type = .{ .int = .i64 },
                    .non_null = false,
                    .has_minmax = true,
                    .min_i64 = 9_223_372_036_854_775_000,
                    .max_i64 = 9_223_372_036_854_775_000,
                },
                .{
                    .name = "x",
                    .col_type = .{ .int = .i64 },
                    .non_null = false,
                    .has_minmax = true,
                    .min_i64 = 0,
                    .max_i64 = 48,
                },
            },
        };
    }
    return .{
        .num_rows = 100_000,
        .cols = &.{
            .{
                .name = "k_nn",
                .col_type = .{ .int = .i64 },
                .non_null = true,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 999,
            },
            .{
                .name = "k_null",
                .col_type = .{ .int = .i64 },
                .non_null = false,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 999,
            },
            .{
                .name = "x_col",
                .col_type = .{ .int = .i64 },
                .non_null = true,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 100,
            },
            .{
                .name = "v_small",
                .col_type = .{ .int = .i64 },
                .non_null = true,
                .has_minmax = true,
                .min_i64 = -100,
                .max_i64 = 100,
            },
            .{ .name = "kind", .col_type = .string, .non_null = false },
            .{ .name = "label", .col_type = .string, .non_null = false },
            .{
                .name = "v_huge",
                .col_type = .{ .int = .i64 },
                .non_null = true,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 1_000_000_000_000_000_000,
            },
            .{ .name = "v_flt", .col_type = .float64, .non_null = false },
            .{
                .name = "zero_denom",
                .col_type = .{ .int = .i64 },
                .non_null = true,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 1,
            },
            .{ .name = "v_f16", .col_type = .float16, .non_null = false },
            .{ .name = "v_iv", .col_type = .{ .other = "FIXED_LEN_BYTE_ARRAY(12)/INTERVAL" }, .non_null = false },
        },
    };
}

test "scanSyntaxHints skips single-stage queries and quoted keywords without allocation" {
    const T = std.testing;
    try T.expect(!hasStageSyntax("SELECT count(*), sum(v) FROM 'f.parquet' WHERE k IN (1, 2) ORDER BY k LIMIT 10"));
    try T.expect(!hasStageSyntax("SELECT 'over union with' AS \"over\" FROM 't.parquet' -- with over union"));
    try T.expect(!scanSyntaxHints("SELECT 'rollup cube grouping' AS \"rollup\" FROM 't.parquet'").grouping);
    try T.expect(hasStageSyntax("WITH cte AS (SELECT 1 FROM 'a.parquet') SELECT * FROM cte"));
    try T.expect(hasStageSyntax("SELECT a, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM 't.parquet'"));
    try T.expect(hasStageSyntax("SELECT * FROM (SELECT a FROM 't.parquet') s WHERE a = 1"));
    try T.expect(hasStageSyntax("SELECT 1 FROM 'a.parquet' UNION ALL SELECT 2 FROM 'b.parquet'"));
    const rollup_h = scanSyntaxHints("SELECT g, COUNT(*) FROM 't.parquet' GROUP BY ROLLUP(g)");
    try T.expect(!rollup_h.stage and rollup_h.grouping);
    const cube_h = scanSyntaxHints("SELECT g, COUNT(*) FROM 't.parquet' GROUP BY CUBE(g)");
    try T.expect(!cube_h.stage and cube_h.grouping);
    const gs_h = scanSyntaxHints("SELECT g, COUNT(*) FROM 't.parquet' GROUP BY GROUPING SETS((g), ())");
    try T.expect(!gs_h.stage and gs_h.grouping);
    const cte_rollup = scanSyntaxHints("WITH w AS (SELECT g FROM 't.parquet' GROUP BY ROLLUP(g)) SELECT * FROM w");
    try T.expect(cte_rollup.stage and cte_rollup.grouping);
}

test "logicalIdent unquotes double-quoted, bracketed, and escaped aliases accurately" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    try T.expectEqualStrings("N", try logicalIdent(a, "\"N\""));
    try T.expectEqualStrings("order", try logicalIdent(a, "\"order\""));
    try T.expectEqualStrings("x\"q", try logicalIdent(a, "\"x\"\"q\""));
    try T.expectEqualStrings("rn", try logicalIdent(a, "rn"));
    try T.expectEqualStrings("col", try logicalIdent(a, "[col]"));
}

test "stage_plan bound planner admits, declines, and enforces B1-B5 invariants" {
    // The parser gives every window the default frame, which unparses; the window runner reads it as no frame.
    const frame = " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };

    // B1: quoted outer/inner aliases across all 4 rules must not double-quote (`"""N"""`).
    const r1_q = analyze(
        a,
        "SELECT \"rn\", k_nn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS \"rn\" " ++
            "FROM 't.parquet') s WHERE k_nn = 7",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, r1_q.rule.?);
    try T.expectEqualStrings(
        "SELECT \"rn\", k_nn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col" ++ frame ++
            ") AS rn FROM 't.parquet' WHERE k_nn = 7) AS s",
        r1_q.action.?.rewritten_sql.sql,
    );

    // Top-level QUALIFY Rule 1: pushes partition-constant conjuncts (incl. avg(), IN, %, IS NULL OR, inline window).
    const q_avg = analyze(
        a,
        "SELECT k_nn, v_small, avg(v_small) OVER (PARTITION BY k_nn) AS m, " ++
            "row_number() OVER (PARTITION BY k_nn ORDER BY x_col DESC) AS rn " ++
            "FROM 't.parquet' QUALIFY rn = 1 AND k_nn < 100 ORDER BY k_nn",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, q_avg.rule.?);
    try T.expectEqualStrings(
        "SELECT k_nn, v_small, avg(v_small) OVER (PARTITION BY k_nn" ++ frame ++ ") AS m, " ++
            "row_number() OVER (PARTITION BY k_nn ORDER BY x_col DESC" ++ frame ++ ") AS rn " ++
            "FROM 't.parquet' WHERE k_nn < 100 QUALIFY rn = 1 ORDER BY k_nn",
        q_avg.action.?.rewritten_sql.sql,
    );

    const q_mod = analyze(
        a,
        "SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' QUALIFY rn = 1 AND k_nn % 100 = 7 ORDER BY k_nn",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, q_mod.rule.?);
    try T.expectEqualStrings(
        "SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col" ++ frame ++ ") AS rn " ++
            "FROM 't.parquet' WHERE k_nn % 100 = 7 QUALIFY rn = 1 ORDER BY k_nn",
        q_mod.action.?.rewritten_sql.sql,
    );

    const q_inline = analyze(
        a,
        "SELECT k_nn, x_col FROM 't.parquet' " ++
            "QUALIFY row_number() OVER (PARTITION BY k_nn ORDER BY x_col DESC) = 1 AND (k_nn IS NULL OR k_nn = 1)",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, q_inline.rule.?);
    try T.expectEqualStrings(
        "SELECT k_nn, x_col FROM 't.parquet' WHERE k_nn IS NULL OR k_nn = 1 " ++
            "QUALIFY row_number() OVER (PARTITION BY k_nn ORDER BY x_col DESC" ++ frame ++ ") = 1",
        q_inline.action.?.rewritten_sql.sql,
    );
    // A pushed conjunct joins the user's WHERE as one AND operand, whatever its own operators.
    const q_or = analyze(
        a,
        "SELECT k_nn, x_col FROM 't.parquet' WHERE x_col > 0 OR x_col < -5 " ++
            "QUALIFY row_number() OVER (PARTITION BY k_nn ORDER BY x_col) = 1 AND (k_nn IS NULL OR k_nn = 1)",
        prov,
        .{},
    );
    try T.expectEqualStrings(
        "SELECT k_nn, x_col FROM 't.parquet' WHERE (x_col > 0 OR x_col < -5) AND (k_nn IS NULL OR k_nn = 1) " ++
            "QUALIFY row_number() OVER (PARTITION BY k_nn ORDER BY x_col" ++ frame ++ ") = 1",
        q_or.action.?.rewritten_sql.sql,
    );

    // Top-level QUALIFY declines: unpartitioned window, mod by zero, column-over-alias shadowing, fault reorder.
    try T.expectEqualStrings("unpartitioned_live_window", analyze(
        a,
        "SELECT k_nn, row_number() OVER (ORDER BY x_col) AS rn FROM 't.parquet' QUALIFY rn = 1 AND k_nn = 1",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("no_partition_constant_conjunct", analyze(
        a,
        "SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' QUALIFY rn = 1 AND k_nn % 0 = 0",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("no_partition_constant_conjunct", analyze(
        a,
        "SELECT k_nn AS x_col, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' QUALIFY rn = 1 AND x_col = 1",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("outer_where_may_fault_reorder", analyze(
        a,
        "SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' QUALIFY k_nn = 1 AND 100 // zero_denom > 0",
        prov,
        .{},
    ).reason);

    // B2: tag alias matching base column (`kind`) omits GROUP BY for tag-only and emits collision-free alias.
    const r2_shadow = analyze(
        a,
        "SELECT kind, COUNT(*) AS \"order\", SUM(x_col) AS si FROM " ++
            "(SELECT 'A' AS kind, x_col FROM 'a.parquet' UNION ALL " ++
            "SELECT 'B' AS kind, x_col FROM 'b.parquet') u GROUP BY kind",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, r2_shadow.rule.?);
    try T.expectEqualStrings(
        "WITH __zpq_b0 AS (SELECT COUNT(*) AS __zpq_p0, SUM(x_col) AS __zpq_p1 FROM 'a.parquet'), " ++
            "__zpq_b1 AS (SELECT COUNT(*) AS __zpq_p0, SUM(x_col) AS __zpq_p1 FROM 'b.parquet'), __zpq_u0 " ++
            "AS (SELECT CASE WHEN __zpq_p0 IS NOT NULL OR __zpq_p0 IS NULL THEN 'A' ELSE NULL END AS " ++
            "__zpq_g0, __zpq_p0, __zpq_p1 FROM __zpq_b0 UNION ALL SELECT CASE WHEN __zpq_p0 IS NOT NULL " ++
            "OR __zpq_p0 IS NULL THEN 'B' ELSE NULL END AS __zpq_g0, __zpq_p0, __zpq_p1 FROM __zpq_b1) " ++
            "SELECT __zpq_g0 AS kind, __zpq_p0 AS \"order\", __zpq_p1 AS si FROM __zpq_u0 AS u",
        r2_shadow.action.?.rewritten_sql.sql,
    );

    // Multi-key Rule 2 omits constant tag from GROUP BY (`GROUP BY 1`, not `1, 2`) and pushes ORDER BY ... LIMIT.
    const r2_lim = analyze(
        a,
        "WITH u AS (SELECT 'a' AS src, k_nn, v_small FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS src, k_nn, v_small FROM 'b.parquet') " ++
            "SELECT src, k_nn, COUNT(*) AS n, SUM(v_small) AS s FROM u " ++
            "GROUP BY src, k_nn ORDER BY s DESC, src, k_nn LIMIT 10 OFFSET 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, r2_lim.rule.?);
    try T.expectEqualStrings(
        "WITH __zpq_b0 AS (SELECT k_nn AS __zpq_g1, COUNT(*) AS __zpq_p0, SUM(v_small) AS __zpq_p1 " ++
            "FROM 'a.parquet' GROUP BY 1 ORDER BY __zpq_p1 DESC, __zpq_g1 LIMIT 15), __zpq_b1 AS (SELECT " ++
            "k_nn AS __zpq_g1, COUNT(*) AS __zpq_p0, SUM(v_small) AS __zpq_p1 FROM 'b.parquet' GROUP BY 1 " ++
            "ORDER BY __zpq_p1 DESC, __zpq_g1 LIMIT 15), __zpq_u0 AS (SELECT CASE WHEN __zpq_p0 IS NOT " ++
            "NULL OR __zpq_p0 IS NULL THEN 'a' ELSE NULL END AS __zpq_g0, __zpq_g1, __zpq_p0, __zpq_p1 " ++
            "FROM __zpq_b0 UNION ALL SELECT CASE WHEN __zpq_p0 IS NOT NULL OR __zpq_p0 IS NULL THEN 'b' " ++
            "ELSE NULL END AS __zpq_g0, __zpq_g1, __zpq_p0, __zpq_p1 FROM __zpq_b1) SELECT __zpq_g0 AS " ++
            "src, __zpq_g1 AS k_nn, __zpq_p0 AS n, __zpq_p1 AS s FROM __zpq_u0 AS u ORDER BY s DESC, " ++
            "__zpq_g0, __zpq_g1 LIMIT 10 OFFSET 5",
        r2_lim.action.?.rewritten_sql.sql,
    );

    // Multi-key Rule 2 with `ORDER BY COUNT(...) DESC ... LIMIT k` and no HAVING declines for global sketch_topk.
    try T.expectEqualStrings("multi_key_count_topk_sketch_preferred", analyze(
        a,
        "WITH u AS (SELECT 'a' AS src, k_nn, v_small FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS src, k_nn, v_small FROM 'b.parquet') " ++
            "SELECT src, k_nn, COUNT(*) AS n, MAX(v_small) AS hi FROM u " ++
            "GROUP BY src, k_nn ORDER BY n DESC, src, k_nn LIMIT 10",
        prov,
        .{},
    ).reason);

    // Multi-key Rule 2 with non-tag HAVING + deterministic ORDER BY ... LIMIT pushes both HAVING and LIMIT.
    const r2_hav_lim = analyze(
        a,
        "WITH u AS (SELECT 'a' AS src, k_nn, v_small FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS src, k_nn, v_small FROM 'b.parquet') " ++
            "SELECT src, k_nn, COUNT(*) AS n FROM u GROUP BY src, k_nn HAVING COUNT(*) > 1 " ++
            "ORDER BY n DESC, src, k_nn LIMIT 10",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, r2_hav_lim.rule.?);
    try T.expectEqualStrings(
        "WITH __zpq_b0 AS (SELECT k_nn AS __zpq_g1, COUNT(*) AS __zpq_p0 FROM 'a.parquet' GROUP BY 1 " ++
            "HAVING COUNT(*) > 1 ORDER BY __zpq_p0 DESC, __zpq_g1 LIMIT 10), __zpq_b1 AS (SELECT k_nn AS " ++
            "__zpq_g1, COUNT(*) AS __zpq_p0 FROM 'b.parquet' GROUP BY 1 HAVING COUNT(*) > 1 ORDER BY " ++
            "__zpq_p0 DESC, __zpq_g1 LIMIT 10), __zpq_u0 AS (SELECT CASE WHEN __zpq_p0 IS NOT NULL OR " ++
            "__zpq_p0 IS NULL THEN 'a' ELSE NULL END AS __zpq_g0, __zpq_g1, __zpq_p0 FROM __zpq_b0 UNION " ++
            "ALL SELECT CASE WHEN __zpq_p0 IS NOT NULL OR __zpq_p0 IS NULL THEN 'b' ELSE NULL END AS " ++
            "__zpq_g0, __zpq_g1, __zpq_p0 FROM __zpq_b1) SELECT __zpq_g0 AS src, __zpq_g1 AS k_nn, " ++
            "__zpq_p0 AS n FROM __zpq_u0 AS u ORDER BY n DESC, __zpq_g0, __zpq_g1 LIMIT 10",
        r2_hav_lim.action.?.rewritten_sql.sql,
    );

    // Multi-key Rule 2 with an outer LIMIT that cannot be pushed (missing tie-breaker or tag in HAVING) declines.
    try T.expectEqualStrings("multi_key_limit_not_pushable", analyze(
        a,
        "WITH u AS (SELECT 'a' AS src, k_nn, v_small FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS src, k_nn, v_small FROM 'b.parquet') " ++
            "SELECT src, k_nn, COUNT(*) AS n FROM u GROUP BY src, k_nn ORDER BY n DESC LIMIT 10",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("multi_key_limit_not_pushable", analyze(
        a,
        "WITH u AS (SELECT 'a' AS src, k_nn, v_small FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS src, k_nn, v_small FROM 'b.parquet') " ++
            "SELECT src, k_nn, COUNT(*) AS n FROM u GROUP BY src, k_nn HAVING src = 'a' " ++
            "ORDER BY n DESC, src, k_nn LIMIT 10",
        prov,
        .{},
    ).reason);

    // B3: equivalent typed tag literals (`1` vs `01`, `-1` vs `-01`) decline, mixed kind declines, `-1` vs `1` admits.
    try T.expectEqualStrings("duplicate_branch_tags", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT 1 AS tag FROM 'a.parquet' UNION ALL SELECT 01 AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("duplicate_branch_tags", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT -1 AS tag FROM 'a.parquet' UNION ALL SELECT -01 AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("branch_type_mismatch", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT 1 AS tag FROM 'a.parquet' UNION ALL SELECT '1' AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT -1 AS tag FROM 'a.parquet' UNION ALL SELECT 1 AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).rule.?);

    // B4: unbound unused projections and unbound NTILE ORDER BY keys must decline.
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, nosuch FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS tag, x_col FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("branch_type_mismatch", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM (SELECT 'a' AS tag, kind AS mix FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS tag, x_col AS mix FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM " ++
            "(SELECT nosuch, NTILE(7) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM " ++
            "(SELECT NTILE(7) OVER (ORDER BY nosuch) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);

    // B5: wide integer SUM that can exceed i64 across a branch must decline.
    try T.expectEqualStrings("sum_overflow_or_type_risk", analyze(
        a,
        "SELECT tag, SUM(v) AS s FROM (SELECT 'a' AS tag, x_col AS v FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS tag, v FROM 'big.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);

    // Non-blocking: NTILE(9) OVER () (unordered) must decline.
    try T.expectEqualStrings("unordered_ntile_unsupported", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(9) OVER () AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);

    // Float SUM guard + Rule 3 prefix_cutoff + Rule 4 HAVING COUNT(*)
    try T.expectEqualStrings("non_canonical_float_sum_risk", analyze(
        a,
        "SELECT tag, SUM(f) AS sf FROM (SELECT 'a' AS tag, v_flt AS f FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS tag, v_flt AS f FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    const r3_ok = analyze(
        a,
        "SELECT k_nn, x_col, SUM(v_small) OVER (PARTITION BY k_nn ORDER BY x_col) AS rs " ++
            "FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_order_prefix_bound, r3_ok.rule.?);
    try T.expectEqualStrings(
        "SELECT \"k_nn\" FROM 't.parquet' ORDER BY \"k_nn\" LIMIT 1 OFFSET 9",
        r3_ok.action.?.prefix_cutoff.cutoff_sql,
    );
    try T.expectEqualStrings(
        "SELECT k_nn, x_col, SUM(v_small) OVER (PARTITION BY k_nn ORDER BY x_col RANGE BETWEEN " ++
            "UNBOUNDED PRECEDING AND CURRENT ROW) AS rs FROM 't.parquet' WHERE \"k_nn\" <= ",
        r3_ok.action.?.prefix_cutoff.sql_before,
    );
    try T.expectEqualStrings(
        " ORDER BY k_nn LIMIT 10",
        r3_ok.action.?.prefix_cutoff.sql_after,
    );
    try T.expect(analyze(
        a,
        "SELECT k_nn, SUM(v_flt) OVER (PARTITION BY k_nn ORDER BY x_col) AS sf FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).rule == null);
    const r4_having = analyze(
        a,
        "WITH w AS (SELECT NTILE(64) OVER (ORDER BY k_nn) AS tile_b FROM 't.parquet' WHERE x_col < 35) " ++
            "SELECT tile_b AS bkt_out, COUNT(*) AS \"cnt\" FROM w WHERE tile_b <= 40 " ++
            "GROUP BY tile_b HAVING COUNT(*) > 43 ORDER BY \"cnt\" DESC LIMIT 15 OFFSET 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.count_only_single_partition_ntile, r4_having.rule.?);
    const r4_act = r4_having.action.?.ntile_cardinality;
    try T.expectEqualStrings("SELECT __zpq_bkt AS bkt_out, __zpq_cnt AS cnt FROM ", r4_act.outer_sql_prefix);
    try T.expectEqualStrings(
        " AS w WHERE __zpq_bkt <= 40 AND __zpq_cnt > 43 ORDER BY \"cnt\" DESC LIMIT 15 OFFSET 5",
        r4_act.outer_sql_suffix,
    );
    try T.expectEqualStrings("SELECT COUNT(*) AS __zpq_n FROM 't.parquet' WHERE x_col < 35", r4_act.count_sql);
    try T.expect(std.mem.indexOf(
        u8,
        r4_having.action.?.ntile_cardinality.outer_sql_suffix,
        "LIMIT 15 OFFSET 5",
    ) != null);
}

test "stage_plan B7 exact-case binding, case-distinct collisions, and keyword case insensitivity" {
    // The parser gives every window the default frame, which unparses; the window runner reads it as no frame.
    const frame = " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };

    // Rule 1: inner/outer/ORDER BY case mismatches decline before rewrite.
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY K_NN ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s WHERE k_nn = 3",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s WHERE K_NN = 3",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s WHERE k_nn = 3 ORDER BY K_NN LIMIT 5",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, rn AS \"Rank\" FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s WHERE k_nn = 3 ORDER BY \"Rank\" + 1 LIMIT 5",
        prov,
        .{},
    ).reason);

    // Rule 2: branch column, branch WHERE, outer tag/GROUP BY case mismatch, and branch-1 duplicate output case decline.
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT TAG, COUNT(*) AS n FROM (SELECT 'A' AS Tag, x_col FROM 'a.parquet' UNION ALL " ++
            "SELECT 'B' AS tAG, x_col FROM 'b.parquet') u GROUP BY TAG",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, X_COL FROM 'a.parquet' UNION ALL " ++
            "SELECT 'B' AS tag, x_col FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, x_col FROM 'a.parquet' WHERE K_NN < 3 UNION ALL " ++
            "SELECT 'B' AS tag, x_col FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("duplicate_union_col_name", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM (SELECT 'A' AS tag, x_col FROM 'a.parquet' UNION ALL " ++
            "SELECT 'B' AS tAG, x_col AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);

    // Rule 3: quoted/unquoted case mismatch declines (bare and wrapped).
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT \"K_NN\", row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' ORDER BY \"K_NN\" LIMIT 5",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet' ORDER BY k_nn, X_COL LIMIT 5",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT k_nn, rn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s ORDER BY K_NN, rn LIMIT 5",
        prov,
        .{},
    ).reason);

    // Rule 4: inner ORDER BY and outer GROUP BY/WHERE case mismatch decline.
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(3) OVER (ORDER BY K_NN) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("unbound_column", analyze(
        a,
        "SELECT BKT, COUNT(*) AS n FROM (SELECT NTILE(3) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s GROUP BY BKT",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("duplicate_output_column", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM (SELECT k, K, NTILE(3) OVER (ORDER BY id) AS bkt FROM 'case_cols.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);

    // Case-distinct columns in `case_cols.parquet` resolve cleanly by exact case across all four rules.
    const cc_r1 = analyze(
        a,
        "SeLeCt \"K\", rn FrOm (sElEcT \"K\", RoW_NuMbEr() oVeR (PaRtItIoN bY \"K\" OrDeR bY \"ID\") aS rn " ++
            "FrOm 'case_cols.parquet') s WhErE \"K\" = 101 OrDeR bY rn LiMiT 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, cc_r1.rule.?);
    try T.expectEqualStrings(
        "SELECT \"K\", rn FROM (SELECT \"K\", RoW_NuMbEr() OVER (PARTITION BY \"K\" ORDER BY \"ID\"" ++ frame ++
            ") AS rn FROM 'case_cols.parquet' WHERE \"K\" = 101) AS s ORDER BY rn LIMIT 5",
        cc_r1.action.?.rewritten_sql.sql,
    );

    const cc_r2 = analyze(
        a,
        "SeLeCt Tag, SuM(V) aS s, CoUnT(*) aS n FrOm (sElEcT 'A' aS Tag, V FrOm 'case_cols.parquet' " ++
            "UnIoN aLl sElEcT 'B' aS tAG, V FrOm 'case_cols.parquet') u GrOuP bY Tag OrDeR bY Tag",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, cc_r2.rule.?);
    try T.expectEqualStrings(
        "WITH __zpq_b0 AS (SELECT SuM(V) AS __zpq_p0, CoUnT(*) AS __zpq_p1 FROM 'case_cols.parquet'), " ++
            "__zpq_b1 AS (SELECT SuM(V) AS __zpq_p0, CoUnT(*) AS __zpq_p1 FROM 'case_cols.parquet'), " ++
            "__zpq_u0 AS (SELECT CASE WHEN __zpq_p1 IS NOT NULL OR __zpq_p1 IS NULL THEN 'A' ELSE NULL " ++
            "END AS __zpq_g0, __zpq_p0, __zpq_p1 FROM __zpq_b0 UNION ALL SELECT CASE WHEN __zpq_p1 IS NOT " ++
            "NULL OR __zpq_p1 IS NULL THEN 'B' ELSE NULL END AS __zpq_g0, __zpq_p0, __zpq_p1 FROM " ++
            "__zpq_b1) SELECT __zpq_g0 AS Tag, __zpq_p0 AS s, __zpq_p1 AS n FROM __zpq_u0 AS u ORDER BY " ++
            "__zpq_g0",
        cc_r2.action.?.rewritten_sql.sql,
    );

    const cc_r3 = analyze(
        a,
        "SeLeCt \"K\", RoW_NuMbEr() oVeR (PaRtItIoN bY \"K\" OrDeR bY \"ID\") aS rn " ++
            "FrOm 'case_cols.parquet' OrDeR bY \"K\", \"ID\" LiMiT 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_order_prefix_bound, cc_r3.rule.?);
    try T.expectEqualStrings(
        "SELECT \"K\" FROM 'case_cols.parquet' ORDER BY \"K\" LIMIT 1 OFFSET 4",
        cc_r3.action.?.prefix_cutoff.cutoff_sql,
    );
    try T.expectEqualStrings(
        "SELECT \"K\", RoW_NuMbEr() OVER (PARTITION BY \"K\" ORDER BY \"ID\" RANGE BETWEEN UNBOUNDED " ++
            "PRECEDING AND CURRENT ROW) AS rn FROM 'case_cols.parquet' WHERE \"K\" <= ",
        cc_r3.action.?.prefix_cutoff.sql_before,
    );
    try T.expectEqualStrings(
        " ORDER BY \"K\", \"ID\" LIMIT 5",
        cc_r3.action.?.prefix_cutoff.sql_after,
    );

    const cc_r4 = analyze(
        a,
        "SeLeCt bkt, CoUnT(*) aS n FrOm (sElEcT NtIlE(4) oVeR (OrDeR bY \"ID\") aS bkt " ++
            "FrOm 'case_cols.parquet') s GrOuP bY bkt OrDeR bY bkt",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.count_only_single_partition_ntile, cc_r4.rule.?);
}

test "ntileBucketCount exact arithmetic across empty, exact, remainder, and B>N" {
    const T = std.testing;
    try T.expectEqual(@as(i64, 0), try ntileBucketCount(0, 10, 1));
    try T.expectEqual(@as(i64, 3), try ntileBucketCount(12, 4, 1));
    try T.expectEqual(@as(i64, 3), try ntileBucketCount(12, 4, 4));
    try T.expectEqual(@as(i64, 1), try ntileBucketCount(7, 25, 1));
    try T.expectEqual(@as(i64, 1), try ntileBucketCount(7, 25, 7));
    try T.expectEqual(@as(i64, 0), try ntileBucketCount(7, 25, 8));
    try T.expectEqual(@as(i64, 20001), try ntileBucketCount(2_000_037, 100, 37));
    try T.expectEqual(@as(i64, 20000), try ntileBucketCount(2_000_037, 100, 38));
}

/// What Rules 5/6 alone decide for `sql`, parsed as `analyze` parses it (an earlier rule's decline would mask it).
fn rule56Reason(a: std.mem.Allocator, sql: []const u8, prov: SchemaProvider) ![]const u8 {
    const text = (try sql_parser.parserText(a, sql)).?;
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    var msg: [*c]const u8 = null;
    const stmts = try sql_parser.parseAll(text.ptr, lp, &msg, null);
    const d = tryRule56(a, stmts.*.items[0], text, prov, lp) orelse return "none";
    return d.reason;
}

test "Rules 5/6 inline projection-only derived tables and drop an order-free inner ORDER BY, and guard LE1's traps" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };
    const Case = struct { sql: []const u8, reason: []const u8 };
    for ([_]Case{
        // The three measured shapes.
        .{
            .sql = "SELECT count(*), sum(x) FROM (SELECT k_nn * 1 AS x FROM 't.parquet' ORDER BY x_col)",
            .reason = "dropped_derived_order_by_and_inlined_projection",
        },
        .{
            .sql = "SELECT count(*), sum(a) FROM (SELECT v_flt * 2 + v_flt AS a FROM 't.parquet' WHERE x_col < 50)",
            .reason = "inlined_projection_derived_table",
        },
        .{
            .sql = "WITH p AS (SELECT k_nn AS g, v_flt * 2 AS val FROM 't.parquet') " ++
                "SELECT g, count(*) AS n, sum(val) AS s FROM p GROUP BY g ORDER BY g",
            .reason = "inlined_projection_derived_table",
        },
        // A grouped unaliased aggregate is named by its text, which inlining changes.
        .{
            .sql = "WITH p AS (SELECT k_nn AS g, v_flt * 2 AS val FROM 't.parquet') " ++
                "SELECT g, count(*), sum(val) FROM p GROUP BY g ORDER BY g",
            .reason = "unaliased_outer_expression",
        },
        // Name capture: an outer name that is another source column would capture a bare ORDER BY or GROUP BY.
        .{
            .sql = "SELECT x AS x_col, y FROM (SELECT k_nn AS x, x_col AS y FROM 't.parquet') ORDER BY y LIMIT 6",
            .reason = "outer_alias_shadows_source_column",
        },
        .{
            .sql = "SELECT x AS X_COL, y FROM (SELECT k_nn AS x, x_col AS y FROM 't.parquet') GROUP BY x, y ORDER BY y",
            .reason = "outer_alias_shadows_source_column",
        },
        .{
            .sql = "SELECT y AS k_nn, x AS x_col FROM (SELECT k_nn AS x, x_col AS y FROM 't.parquet') ORDER BY x, y",
            .reason = "outer_alias_shadows_source_column",
        },
        .{
            .sql = "SELECT k_nn, x_col FROM (SELECT k_nn, x_col FROM 't.parquet') ORDER BY x_col LIMIT 6",
            .reason = "inlined_projection_derived_table",
        },
        // Decimal literals are the user's tokens, never reprinted.
        .{
            .sql = "SELECT c FROM (SELECT 1.50 AS c FROM 't.parquet') LIMIT 2",
            .reason = "inlined_projection_derived_table",
        },
        .{
            .sql = "SELECT c FROM (SELECT 12345678901234567890.123 AS c FROM 't.parquet') LIMIT 2",
            .reason = "inlined_projection_derived_table",
        },
        // Errors: an unread item that may fault would not be computed; a read one must be read for every row.
        .{
            .sql = "SELECT count(*) AS n FROM (SELECT k_nn, v_huge * 99999999999999999999.9 AS q FROM 't.parquet')",
            .reason = "unreferenced_inner_item",
        },
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT v_huge * 2 AS q FROM 't.parquet') HAVING count(*) > 0",
            .reason = "fault_suppression_risk",
        },
        .{
            .sql = "SELECT CASE WHEN k_nn > 1 THEN q ELSE 0 END AS c FROM (SELECT k_nn, v_huge * 2 AS q FROM " ++
                "'t.parquet')",
            .reason = "fault_suppression_risk",
        },
        // Rule 5 only drops an order nothing can see.
        .{
            .sql = "SELECT sum(v_flt) AS s FROM (SELECT v_flt FROM 't.parquet' ORDER BY x_col)",
            .reason = "outer_consumer_requires_order",
        },
        .{
            .sql = "SELECT string_agg(kind, ',') AS s FROM (SELECT kind FROM 't.parquet' ORDER BY x_col)",
            .reason = "outer_consumer_requires_order",
        },
        .{
            .sql = "SELECT g, count(*) AS n FROM (SELECT k_nn AS g FROM 't.parquet' ORDER BY x_col) GROUP BY g " ++
                "ORDER BY g",
            .reason = "outer_consumer_requires_order",
        },
        .{
            .sql = "SELECT x FROM (SELECT k_nn AS x FROM 't.parquet' ORDER BY x_col)",
            .reason = "outer_consumer_requires_order",
        },
        .{
            .sql = "SELECT count(*), sum(x) FROM (SELECT k_nn AS x FROM 't.parquet' ORDER BY x_col LIMIT 5)",
            .reason = "inner_has_limit_or_offset",
        },
        .{ .sql = "SELECT * FROM (SELECT k_nn FROM 't.parquet')", .reason = "unsupported_syntax" },
        .{
            .sql = "SELECT DISTINCT k_nn FROM (SELECT k_nn FROM 't.parquet')",
            .reason = "outer_distinct_or_window_def",
        },
        .{
            .sql = "SELECT k_nn FROM (SELECT 2 AS c, k_nn FROM 't.parquet') ORDER BY c, k_nn",
            .reason = "inline_literal_in_order_by",
        },
        // The engine folds approx_count_distinct, and a min or max under arithmetic, only over a column.
        .{
            .sql = "SELECT approx_count_distinct(g) AS n FROM (SELECT k_nn * 2 AS g FROM 't.parquet')",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT approx_count_distinct(g) AS n " ++
                "FROM (SELECT CASE WHEN k_nn > 2 THEN 1 ELSE 0 END AS g FROM 't.parquet')",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT min(x) + 1 AS s FROM (SELECT CASE WHEN k_nn > 2 THEN 1 ELSE 0 END AS x FROM 't.parquet')",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT max(x) + 1 AS s FROM (SELECT CASE WHEN k_nn > 2 THEN 1 ELSE 0 END AS x FROM 't.parquet')",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT k_nn, min(x) + 1 AS s " ++
                "FROM (SELECT k_nn, CASE WHEN k_nn > 2 THEN 1 ELSE 0 END AS x FROM 't.parquet') " ++
                "GROUP BY k_nn ORDER BY k_nn",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT max(x) AS s FROM (SELECT k_nn * 2 AS x FROM 't.parquet') HAVING max(x) > 1",
            .reason = "aggregate_of_computed_item",
        },
        .{
            .sql = "SELECT min(x) AS s FROM (SELECT CASE WHEN k_nn > 2 THEN 1 ELSE 0 END AS x FROM 't.parquet')",
            .reason = "inlined_projection_derived_table",
        },
        // A divide stays staged, while literals containing `/`, `%`, or `intdiv` inline freely.
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT k_nn / zero_denom AS q FROM 't.parquet')",
            .reason = "division_in_inner_item",
        },
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT CASE WHEN k_nn > 0 THEN k_nn / 2 ELSE 0 END AS q FROM 't.parquet')",
            .reason = "division_in_inner_item",
        },
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT CAST(k_nn % 3 AS BIGINT) AS q FROM 't.parquet')",
            .reason = "division_in_inner_item",
        },
        // `//` reads as an intdiv call, and an inner item that calls a function is left staged before any guard.
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT k_nn // zero_denom AS q FROM 't.parquet')",
            .reason = "none",
        },
        .{
            .sql = "SELECT sum(q) AS s FROM (SELECT k_nn % 3 AS q FROM 't.parquet')",
            .reason = "division_in_inner_item",
        },
        .{
            .sql = "SELECT k_nn, tag, pct, kw FROM (SELECT k_nn, 'a/b' AS tag, '100%' AS pct, 'intdiv' AS kw " ++
                "FROM 't.parquet') ORDER BY k_nn",
            .reason = "inlined_projection_derived_table",
        },
        // Outer aliases accept every result-column delimiter and still detect source-column shadowing.
        .{
            .sql = "SELECT k_nn AS [grp], sum(x) AS `tot` FROM (SELECT k_nn, v_flt AS x FROM 't.parquet') " ++
                "GROUP BY k_nn ORDER BY k_nn",
            .reason = "inlined_projection_derived_table",
        },
        .{
            .sql = "SELECT k_nn AS 'grp' FROM (SELECT k_nn FROM 't.parquet') ORDER BY k_nn",
            .reason = "inlined_projection_derived_table",
        },
        .{
            .sql = "SELECT x AS [x_col], y FROM (SELECT k_nn AS x, x_col AS y FROM 't.parquet') ORDER BY y LIMIT 6",
            .reason = "outer_alias_shadows_source_column",
        },
        // Constant under an aggregate with HAVING inlines now that DECIMAL roots stay out of the shared plan.
        .{
            .sql = "SELECT sum(c) AS s FROM (SELECT 1.50 AS c, k_nn FROM 't.parquet') HAVING count(k_nn) > 0",
            .reason = "inlined_projection_derived_table",
        },
    }) |case| T.expectEqualStrings(case.reason, try rule56Reason(a, case.sql, prov)) catch |err| {
        std.debug.print("case: {s}\n", .{case.sql});
        return err;
    };

    // The admitted plan reads the file, inner WHERE and outer WHERE together, and keeps each output name.
    const d = analyze(
        a,
        "SELECT x AS \"Total\", y FROM (SELECT k_nn AS x, x_col AS y FROM 't.parquet' WHERE x_col > 1) s WHERE s.x < 5",
        prov,
        .{},
    );
    const q = d.action.?.bound.syntax.?;
    try T.expectEqualStrings("t.parquet", d.action.?.bound.table_name);
    try T.expect(q.filter != null);
    try T.expectEqualStrings("Total", q.columns[0].alias.?);
    try T.expectEqualStrings("y", q.columns[1].alias.?);

    // An earlier rule's decline keeps its reason when Rules 5/6 cannot admit either.
    try T.expectEqualStrings("nullable_distinct_key", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT v_flt FROM 't.parquet')",
        prov,
        .{},
    ).reason);
}

/// Rule 7's plan: one COUNT(DISTINCT) over `t.parquet`, named `header`, read through the inner WHERE if `filtered`.
fn expectCountDistinctPlan(d: Decision, header: []const u8, filtered: bool) !void {
    const T = std.testing;
    try T.expectEqual(RuleKind.count_distinct_fold, d.rule.?);
    const plan = d.action.?.bound;
    try T.expectEqualStrings("t.parquet", plan.table_name);
    const q = plan.syntax.?;
    try T.expectEqual(@as(usize, 1), q.calls.len);
    try T.expect(q.calls[0].func == .count_distinct);
    try T.expectEqualStrings(header, q.calls[0].alias);
    try T.expectEqual(filtered, q.filter != null);
}

test "stage_plan Rule 7 plans from the user's nodes: alias delimiters, literal tokens and constant WHERE kept" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };
    // P1-1: an alias names the column by its text, whatever its delimiters, as the unrewritten query names it.
    for ([_][]const u8{ "[n]", "`n`", "'n'", "\"n\"" }) |alias| {
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS {s} FROM (SELECT DISTINCT k_nn FROM 't.parquet')", .{
            alias,
        });
        try expectCountDistinctPlan(analyze(a, sql, prov, .{}), "n", false);
    }
    // P0-5: `1e309` is the user's token, never printed back as `inf`.
    try expectCountDistinctPlan(analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet' WHERE x_col < 50 AND v_flt > -1e309)",
        prov,
        .{},
    ), "n", true);
    // P0-6: a column-free WHERE that is always false still filters every row.
    try expectCountDistinctPlan(analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet' WHERE 1 = 2)",
        prov,
        .{},
    ), "n", true);
}

test "stage_plan Rule 7 folds COUNT(*) over non-null single-col SELECT DISTINCT and guards NULLs" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };

    const r7_alias = analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet')",
        prov,
        .{},
    );
    try expectCountDistinctPlan(r7_alias, "n", false);

    const r7_unaliased_lo = analyze(
        a,
        "SELECT count(*) FROM (SELECT DISTINCT k_nn FROM 't.parquet')",
        prov,
        .{},
    );
    try expectCountDistinctPlan(r7_unaliased_lo, "count", false);

    const r7_unaliased_up = analyze(
        a,
        "SELECT COUNT(*) FROM (SELECT DISTINCT k_nn FROM 't.parquet')",
        prov,
        .{},
    );
    try expectCountDistinctPlan(r7_unaliased_up, "COUNT", false);

    const r7_unaliased_mix = analyze(
        a,
        "SELECT Count( * ) FROM (SELECT DISTINCT k_nn FROM 't.parquet')",
        prov,
        .{},
    );
    try expectCountDistinctPlan(r7_unaliased_mix, "Count", false);

    const r7_cte = analyze(
        a,
        "WITH d AS (SELECT DISTINCT k_nn FROM 't.parquet' WHERE x_col > 0) SELECT count(*) AS \"Cnt\" FROM d",
        prov,
        .{},
    );
    try expectCountDistinctPlan(r7_cte, "Cnt", true);

    // Nullable key declines so NULL group counting matches SELECT count(*) FROM (SELECT DISTINCT ...).
    try T.expectEqualStrings("nullable_distinct_key", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT v_flt FROM 't.parquet')",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("multi_col_distinct", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn, x_col FROM 't.parquet')",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("outer_where_unsupported", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet') s WHERE k_nn > 0",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("outer_having_unsupported", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet') HAVING count(*) > 0",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("outer_group_by_unsupported", analyze(
        a,
        "SELECT k_nn, count(*) AS n FROM (SELECT DISTINCT k_nn FROM 't.parquet') GROUP BY k_nn",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("non_column_distinct_expr", analyze(
        a,
        "SELECT count(*) AS n FROM (SELECT DISTINCT k_nn + 1 AS k1 FROM 't.parquet')",
        prov,
        .{},
    ).reason);
}

test "ColType.fromElement matches Parquet 2.14.0 v1/v2 annotations and distinguishes UTC from local" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const E = struct {
        fn make(
            name: []const u8,
            phys: pq_schema.Type,
            ct: ?pq_schema.ConvertedType,
            lt: ?pq_schema.LogicalType,
            raw: []const u8,
        ) pq_schema.SchemaElement {
            return .{
                .type = phys,
                .type_length = null,
                .repetition_type = .OPTIONAL,
                .name = name,
                .num_children = null,
                .converted_type = ct,
                .logical_type = lt,
                .logical_type_raw = raw,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
        }
    };
    const Pair = struct { v1: pq_schema.SchemaElement, v2: pq_schema.SchemaElement, want: ColType };
    const equivalent = [_]Pair{
        .{
            .v1 = E.make("ts_us", .INT64, .TIMESTAMP_MICROS, null, ""),
            .v2 = E.make("ts_us", .INT64, null, .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, ""),
            .want = .{ .timestamp = .{ .unit = 1, .utc = true } },
        },
        .{
            .v1 = E.make("ts_ms", .INT64, .TIMESTAMP_MILLIS, null, ""),
            .v2 = E.make("ts_ms", .INT64, null, .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } }, ""),
            .want = .{ .timestamp = .{ .unit = 0, .utc = true } },
        },
        .{
            .v1 = E.make("tm_us", .INT64, .TIME_MICROS, null, ""),
            .v2 = E.make("tm_us", .INT64, null, .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, ""),
            .want = .{ .time = .{ .unit = 1, .utc = true } },
        },
        .{
            .v1 = E.make("tm_ms", .INT32, .TIME_MILLIS, null, ""),
            .v2 = E.make("tm_ms", .INT32, null, .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } }, ""),
            .want = .{ .time = .{ .unit = 0, .utc = true } },
        },
        .{
            .v1 = E.make("u32", .INT32, .UINT_32, null, ""),
            .v2 = E.make("u32", .INT32, null, .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } }, ""),
            .want = .{ .int = .u32 },
        },
        .{
            .v1 = E.make("u8", .INT32, .UINT_8, null, ""),
            .v2 = E.make("u8", .INT32, null, .{ .INTEGER = .{ .bitWidth = 8, .isSigned = false } }, ""),
            .want = .{ .int = .u8 },
        },
        .{
            .v1 = E.make("u64", .INT64, .UINT_64, null, ""),
            .v2 = E.make("u64", .INT64, null, .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } }, ""),
            .want = .{ .int = .u64 },
        },
        .{
            .v1 = E.make("js", .BYTE_ARRAY, .JSON, null, ""),
            .v2 = E.make("js", .BYTE_ARRAY, null, .{ .JSON = .{} }, ""),
            .want = .{ .other = "BYTE_ARRAY/JSON" },
        },
        .{
            .v1 = E.make("bs", .BYTE_ARRAY, .BSON, null, ""),
            .v2 = E.make("bs", .BYTE_ARRAY, null, .{ .BSON = .{} }, ""),
            .want = .{ .other = "BYTE_ARRAY/BSON" },
        },
        .{
            .v1 = E.make("en", .BYTE_ARRAY, .ENUM, null, ""),
            .v2 = E.make("en", .BYTE_ARRAY, null, .{ .ENUM = .{} }, ""),
            .want = .{ .other = "BYTE_ARRAY/ENUM" },
        },
        .{
            .v1 = E.make("dt", .INT32, .DATE, null, ""),
            .v2 = E.make("dt", .INT32, null, .{ .DATE = .{} }, ""),
            .want = .date,
        },
        .{
            .v1 = E.make("s", .BYTE_ARRAY, .UTF8, null, ""),
            .v2 = E.make("s", .BYTE_ARRAY, null, .{ .STRING = .{} }, ""),
            .want = .string,
        },
    };
    for (equivalent) |p| {
        const c1 = try ColType.fromElement(a, p.v1);
        const c2 = try ColType.fromElement(a, p.v2);
        try T.expect(c1.eql(p.want));
        try T.expect(c2.eql(p.want));
        try T.expect(c1.eql(c2));
    }

    // Legacy TIMESTAMP/TIME are UTC-adjusted; local logical types must NOT match them.
    const ts_v1_utc = try ColType.fromElement(a, E.make("t", .INT64, .TIMESTAMP_MICROS, null, ""));
    const ts_v2_loc = try ColType.fromElement(a, E.make("t", .INT64, null, .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, ""));
    try T.expect(!ts_v1_utc.eql(ts_v2_loc));

    const tm_v1_utc = try ColType.fromElement(a, E.make("t", .INT64, .TIME_MICROS, null, ""));
    const tm_v2_loc = try ColType.fromElement(a, E.make("t", .INT64, null, .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, ""));
    try T.expect(!tm_v1_utc.eql(tm_v2_loc));

    // LogicalType takes precedence over legacy ConvertedType (as DuckDB writes local TIMESTAMP with ConvertedType.TIMESTAMP_MICROS).
    const duckdb_local_ts = try ColType.fromElement(a, E.make("t", .INT64, .TIMESTAMP_MICROS, .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, ""));
    try T.expect(duckdb_local_ts.eql(ts_v2_loc));
    try T.expect(!duckdb_local_ts.eql(ts_v1_utc));

    // UNKNOWN preserves raw bytes and fallback ConvertedType.
    const unk1 = try ColType.fromElement(a, E.make("x", .BYTE_ARRAY, null, .{ .UNKNOWN = .{} }, "\x01\x02"));
    const unk2 = try ColType.fromElement(a, E.make("x", .BYTE_ARRAY, null, .{ .UNKNOWN = .{} }, "\x01\x03"));
    try T.expect(!unk1.eql(unk2));
}

test "grouped projection keeps grouping, readers and aggregates" {
    const T = std.testing;
    var arena = std.heap.ArenaAllocator.init(T.allocator);
    defer arena.deinit();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };
    for ([_][]const u8{
        "WITH g AS (SELECT k_nn FROM 't.parquet' GROUP BY k_nn) SELECT count(*) FROM 'g'",
        "WITH g AS (SELECT DISTINCT k_nn FROM 't.parquet') SELECT count(*) FROM 'g'",
        "SELECT max(c ORDER BY kind) FROM (SELECT kind, count(*) AS c FROM 't.parquet' GROUP BY kind)",
    }) |sql| try T.expect(analyze(arena.allocator(), sql, prov, .{}).rule == null);

    const number = "SELECT count(*), sum(c), sum(s) FROM " ++
        "(SELECT k_nn, count(*) c, sum(v_small) s FROM 't.parquet' GROUP BY k_nn)";
    try T.expect(analyze(arena.allocator(), number, prov, .{}).rule == null);
    const body = "SELECT kind, label, count(*) AS c FROM 't.parquet' GROUP BY kind, label";
    for ([_][]const u8{
        "SELECT label FROM (" ++ body ++ ") t",
        "WITH t AS (" ++ body ++ ") SELECT count(*) FROM t WHERE label || '' = 'x'",
        "SELECT c FROM (" ++ body ++ ") t ORDER BY label",
    }) |sql| {
        const d = analyze(arena.allocator(), sql, prov, .{});
        try T.expectEqual(RuleKind.grouped_projection, d.rule.?);
        const rewritten = d.action.?.rewritten_sql.sql;
        try T.expectEqual(1, std.mem.count(u8, rewritten, "kind"));
        try T.expectEqual(3, std.mem.count(u8, rewritten, "label"));
        try T.expect(std.mem.indexOf(u8, rewritten, "count(*)") != null);
    }
    const only = analyze(arena.allocator(), "SELECT count(*) FROM (SELECT k_nn FROM 't.parquet' GROUP BY k_nn)", prov, .{});
    try T.expectEqual(RuleKind.count_distinct_fold, only.rule.?);
    const nullable_sql = "SELECT count(*) FROM (SELECT k_null FROM 't' GROUP BY k_null)";
    const nullable = analyze(arena.allocator(), nullable_sql, prov, .{});
    try T.expect(nullable.rule == null);
    const text_sql = "SELECT count(*) FROM (SELECT kind FROM 't' GROUP BY kind)";
    const text = analyze(arena.allocator(), text_sql, prov, .{});
    try T.expectEqual(RuleKind.grouped_projection, text.rule.?);
    const sql_text = text.action.?.rewritten_sql.sql;
    try T.expectEqual(1, std.mem.count(u8, sql_text, "kind"));
    try T.expectEqual(2, std.mem.count(u8, sql_text, "(*)"));
    const pair_sql = "SELECT count(*) FROM (SELECT kind, label FROM 't' GROUP BY kind, label)";
    const pair = analyze(arena.allocator(), pair_sql, prov, .{});
    try T.expectEqual(RuleKind.grouped_projection, pair.rule.?);
    const pair_text = pair.action.?.rewritten_sql.sql;
    try T.expectEqual(2, std.mem.count(u8, pair_text, "kind"));
    try T.expectEqual(1, std.mem.count(u8, pair_text, "label"));
    try T.expectEqual(1, std.mem.count(u8, pair_text, "(*)"));
    for ([_][]const u8{
        "SELECT max(c) FROM (SELECT kind, count(*) AS c FROM 'my filter/t.parquet' GROUP BY kind)",
        "SELECT max(c) FROM (SELECT kind, count(*) FILTER (WHERE k_null > 0) AS c FROM 't' GROUP BY kind)",
        "SELECT count(*) FROM (SELECT kind, k_null FROM 't' GROUP BY kind, k_null)",
    }) |sql| try T.expectEqual(RuleKind.grouped_projection, analyze(arena.allocator(), sql, prov, .{}).rule.?);
    for ([_][]const u8{
        "SELECT * FROM (" ++ body ++ ")",
        "SELECT 1 + count(*) FILTER (WHERE kind = 'x') FROM (" ++ body ++ ")",
        "SELECT count(*) FROM (SELECT kind, count(*) AS c FROM 't' GROUP BY kind) WHERE 'a' LIKE 'a' ESCAPE kind",
        "SELECT missing FROM (" ++ body ++ ")",
        "SELECT count(*) FILTER (WHERE kind = 'x') FROM (" ++ body ++ ")",
        "WITH t AS (" ++ body ++ ") SELECT a.c FROM t a JOIN t b ON a.c=b.c",
        "SELECT count(*) FROM (" ++ body ++ " ORDER BY 1)",
        "SELECT count(*) FROM (" ++ body ++ " LIMIT 1)",
        "SELECT count(*) FROM (" ++ body ++ " UNION ALL " ++ body ++ ")",
        "SELECT count(*) FROM (SELECT kind FROM 't.parquet' GROUP BY ALL)",
        "SELECT count(*) FROM (SELECT kind FROM 't.parquet' GROUP BY 1)",
        "SELECT count(*) FROM (SELECT kind AS k FROM 't.parquet' GROUP BY k)",
        "SELECT count(*) FROM (SELECT DISTINCT kind FROM 't.parquet' GROUP BY kind)",
    }) |sql| try T.expect(analyze(arena.allocator(), sql, prov, .{}).rule != .grouped_projection);
}

test "stage_plan group_key_predicate_pushdown admits safe shapes and declines unsafe ones" {
    const T = std.testing;
    var arena = std.heap.ArenaAllocator.init(T.allocator);
    defer arena.deinit();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };
    const a = arena.allocator();

    for ([_][]const u8{
        "SELECT count(*), max(m) FROM (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "WITH q AS (SELECT kind, label, count(*) AS c FROM 't.parquet' GROUP BY kind, label) " ++
            "SELECT count(*) FROM q WHERE label = 'x'",
        "SELECT * FROM (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn HAVING count(*) > 1) q " ++
            "WHERE k_nn = 1 AND m > 0",
        "SELECT count(*), max(m) FROM (SELECT a.k_nn AS k, b.x_col AS x, avg(a.v_small) AS m " ++
            "FROM 'a.parquet' a, 'b.parquet' b WHERE a.k_nn = b.k_nn GROUP BY a.k_nn, b.x_col) q WHERE k = 1",
        "WITH q AS (SELECT a.k_nn AS k, b.x_col AS x, avg(a.v_small) AS m FROM 'a.parquet' a " ++
            "JOIN 'b.parquet' b ON a.k_nn = b.k_nn GROUP BY a.k_nn, b.x_col) SELECT count(*) FROM q WHERE x = 1",
        "WITH q AS (SELECT a.k_nn AS k, b.x_col AS x, avg(a.v_small) AS m FROM 'a.parquet' a " ++
            "JOIN 'b.parquet' b ON a.k_nn = b.k_nn GROUP BY a.k_nn, b.x_col) " ++
            "SELECT count(*) AS n, max(q1.m) AS m1, max(q2.m) AS m2 FROM q q1, q q2 " ++
            "WHERE q1.k = q2.k AND q1.x = 1 AND q2.x = 2",
    }) |sql| {
        const d = analyze(a, sql, prov, .{});
        try T.expectEqual(RuleKind.group_key_predicate_pushdown, d.rule.?);
        try T.expect(d.action.?.rewritten_sql.sql.len > 0);
    }

    for ([_][]const u8{
        "SELECT * FROM (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) q WHERE m > 1",
        "SELECT * FROM (SELECT v_flt, count(*) AS c FROM 't.parquet' GROUP BY v_flt) q WHERE v_flt = 0.0",
        "SELECT * FROM (SELECT v_f16, count(*) AS c FROM 't.parquet' GROUP BY v_f16) q WHERE v_f16 > 0",
        "SELECT * FROM (SELECT v_iv, count(*) AS c FROM 't.parquet' GROUP BY v_iv) q WHERE v_iv IS NOT NULL",
        "SELECT * FROM (SELECT label, count(*) AS c FROM 't.parquet' GROUP BY label HAVING count(*) > 2) q " ++
            "WHERE label = 1",
        "SELECT * FROM (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1 AND 1/k_nn > 0",
        "SELECT * FROM (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1 AND 1/m > 0",
        "SELECT * FROM (SELECT k_nn, avg(1 / zero_denom) AS m FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, sum(v_huge) AS s FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY ROLLUP(k_nn)) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY CUBE(k_nn)) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY GROUPING SETS((k_nn), ())) q " ++
            "WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn LIMIT 5) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT DISTINCT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT k_nn, v_small FROM 't.parquet') q WHERE k_nn = 1",
        "SELECT * FROM (SELECT count(*) AS n FROM 't.parquet') q WHERE n = 0",
        "SELECT * FROM (SELECT k_nn, sum(count(*)) OVER () AS w FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "SELECT * FROM (SELECT a.k_nn AS k, count(*) AS c FROM 'a.parquet' a LEFT JOIN 'b.parquet' b " ++
            "ON a.k_nn = b.k_nn GROUP BY a.k_nn) q WHERE k = 1",
        "SELECT * FROM (SELECT k_nn, count(*) FILTER (WHERE 1 / zero_denom > 0) AS c " ++
            "FROM 't.parquet' GROUP BY k_nn) q WHERE k_nn = 1",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT (SELECT count(*) FROM q) AS n FROM q WHERE k_nn = 1",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) AS n FROM q WHERE k_nn = 1 AND c >= (SELECT min(c) FROM q)",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) AS n FROM q WHERE k_nn = 1 AND k_nn IN (SELECT k_nn FROM q)",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) AS n FROM q a WHERE a.k_nn = 1 AND EXISTS (SELECT 1 FROM q b WHERE b.k_nn = a.k_nn)",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT k_nn FROM q WHERE k_nn = 1 GROUP BY k_nn HAVING count(*) < (SELECT count(*) FROM q)",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT k_nn FROM q WHERE k_nn = 1 ORDER BY CASE WHEN k_nn = 1 THEN (SELECT count(*) FROM q) ELSE 0 END",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) FROM q q1 JOIN 'b.parquet' b ON q1.k_nn = b.k_nn AND " ++
            "b.x_col <= (SELECT count(*) FROM q) WHERE q1.k_nn = 1",
        "WITH q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn), " ++
            "r AS (SELECT count(*) AS n FROM q) SELECT (SELECT n FROM r), count(*) FROM q WHERE k_nn = 1",
        "WITH \"q\"\"1\" AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT (SELECT count(*) FROM \"q\"\"1\") FROM \"q\"\"1\" WHERE k_nn = 1",
        "WITH Q AS (SELECT k_nn, count(*) AS c FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT (SELECT count(*) FROM q) FROM Q WHERE k_nn = 1",
        "WITH q AS (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) AS n FROM q q1, q q2 WHERE q1.k_nn = q2.k_nn AND q1.k_nn = 1",
        "WITH q AS (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT count(*) AS n FROM q q1 LEFT JOIN q q2 ON q1.k_nn = q2.k_nn WHERE q1.k_nn = 1 AND q2.k_nn = 2",
        "WITH q AS (SELECT k_nn, avg(v_small) AS m FROM 't.parquet' GROUP BY k_nn) " ++
            "SELECT (SELECT count(*) FROM q), count(*) FROM q q1, q q2 " ++
            "WHERE q1.k_nn = q2.k_nn AND q1.k_nn = 1 AND q2.k_nn = 2",
        "WITH q AS (SELECT label, count(*) AS c FROM 't.parquet' GROUP BY label) " ++
            "SELECT count(*) FROM q q1, q q2 WHERE q1.label = q2.label AND q1.label = 1 AND q2.label = 2",
    }) |sql| try T.expect(analyze(a, sql, prov, .{}).rule != .group_key_predicate_pushdown);
}
