//! Typed stage-boundary planner for multi-stage SQL queries (slice R: rules 1–4).
//!
//! Recognizes four guarded algebraic/prefix rewrites at the boundary before `cte` / `setops` / `windows` stage
//! execution:
//!   1. Partition-constant predicate pushdown into a windowed subquery
//!      (`window_partition_constant_predicate_pushdown`).
//!   2. Partial aggregation through provably disjoint tagged UNION ALL branches (`disjoint_tagged_union_partial_agg`).
//!   3. Count-only single-partition NTILE(B) derived from cardinality (`count_only_single_partition_ntile`).
//!   4. Order-prefix bound through prefix-independent window computations (`window_order_prefix_bound`).
//!
//! Safety contracts enforced here:
//!   - Ordinary single-stage queries return `false` from `hasStageSyntax` in O(N) with zero heap allocations.
//!   - Declined queries trigger no diagnostic prints and leave exact error class/exit status untouched (D23 = 1).
//!   - Rule 2 preserves the `non_canonical_float_sum_risk` guard and keeps non-nullable INT64 for COUNT.
//!   - Rule 3 preserves whole boundary peer groups/partitions and declines nullable/suffix/overflow/float-join risks.
//!   - Rule 4 declines partitioned NTILE, row-observing expressions, post-NTILE filters, and invalid bucket args.

const std = @import("std");
const c = @import("liteparser_c");
const sql_parser = @import("sql_parser.zig");
const sql_setops = @import("sql_setops.zig");
const stack_guard = @import("../stack_guard.zig");

pub const ColKind = enum { int, decimal, float, string, bool, other };

pub const ColMeta = struct {
    name: []const u8,
    kind: ColKind,
    non_null: bool,
    has_minmax: bool = false,
    min_i64: i64 = 0,
    max_i64: i64 = 0,
};

pub const TableMeta = struct {
    num_rows: i64,
    cols: []const ColMeta,

    pub fn findCol(self: TableMeta, name: []const u8) ?ColMeta {
        for (self.cols) |col| {
            if (std.ascii.eqlIgnoreCase(col.name, name)) return col;
        }
        return null;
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
};

pub const Action = union(enum) {
    rewritten_sql: struct {
        sql: []const u8,
        /// Rule 2 lowers GROUP BY COUNT(*) into a row UNION ALL; keep INT64 REQUIRED through setop preparation.
        preserve_required_i64: bool = false,
    },
    ntile_cardinality: struct {
        count_sql: []const u8,
        buckets: u32,
        outer_sql_prefix: []const u8,
        outer_sql_suffix: []const u8,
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

/// Fast zero-allocation prefilter. Returns true only when `sql` contains tokens that can form CTEs,
/// derived tables, set operations, or window calls (`WITH`, `OVER`, `UNION`, `INTERSECT`, `EXCEPT`, `(` SELECT/WITH).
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

/// Analyze `clean_sql` (comments already stripped) for Rules 1–4. Never errors; unsafe/unrecognized shapes decline.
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

    var error_msg: [*c]const u8 = null;
    const stmts = sql_parser.parseAll(parser_text.ptr, lp, &error_msg, admit) catch
        return decline("parse_refused");
    if (stmts == null or stmts.*.count != 1) return decline("not_single_select");
    const root: *c.LpNode = stmts.*.items[0] orelse return decline("not_single_select");
    if (root.kind != c.LP_STMT_SELECT) return decline("not_select_stmt");

    if (tryRule2(arena, root, provider)) |d| return d;
    if (tryRule4(arena, root)) |d| return d;
    if (tryRule1(arena, root)) |d| return d;
    if (tryRule3(arena, root, provider)) |d| return d;
    return decline("no_applicable_stage_boundary_pattern");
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
            if (depth == 0 and (sql_setops.eql(w, "qualify") or sql_setops.eql(w, "rollup") or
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
// Shared AST inspection & formatting helpers
// ---------------------------------------------------------------------------

const ArenaWriter = struct {
    arena: std.mem.Allocator,
    buf: *std.ArrayList(u8),

    pub fn writeAll(self: ArenaWriter, bytes: []const u8) error{OutOfMemory}!void {
        try self.buf.appendSlice(self.arena, bytes);
    }

    pub fn writeByte(self: ArenaWriter, b: u8) error{OutOfMemory}!void {
        try self.buf.append(self.arena, b);
    }

    pub fn print(self: ArenaWriter, comptime fmt: []const u8, args: anytype) error{OutOfMemory}!void {
        try self.buf.print(self.arena, fmt, args);
    }
};

fn aw(arena: std.mem.Allocator, buf: *std.ArrayList(u8)) ArenaWriter {
    return .{ .arena = arena, .buf = buf };
}

fn spanOrEmpty(s: [*c]const u8) []const u8 {
    return if (s == null) "" else std.mem.span(s);
}

fn stripTableQuotes(name: []const u8) []const u8 {
    if (name.len >= 2 and ((name[0] == '\'' and name[name.len - 1] == '\'') or
        (name[0] == '"' and name[name.len - 1] == '"')))
    {
        return name[1 .. name.len - 1];
    }
    return name;
}

fn isSimpleIdent(name: []const u8) bool {
    if (name.len == 0) return false;
    if (!(std.ascii.isAlphabetic(name[0]) or name[0] == '_')) return false;
    for (name[1..]) |ch| {
        if (!(std.ascii.isAlphanumeric(ch) or ch == '_')) return false;
    }
    return true;
}

fn writeIdent(w: anytype, name: []const u8, force_quote: bool) !void {
    if (!force_quote and isSimpleIdent(name)) {
        try w.writeAll(name);
        return;
    }
    try w.writeByte('"');
    for (name) |ch| {
        if (ch == '"') try w.writeAll("\"\"") else try w.writeByte(ch);
    }
    try w.writeByte('"');
}

fn writeSingleQuoted(w: anytype, text: []const u8) !void {
    try w.writeByte('\'');
    for (text) |ch| {
        if (ch == '\'') try w.writeAll("''") else try w.writeByte(ch);
    }
    try w.writeByte('\'');
}

fn bareColName(node: *const c.LpNode) ?[]const u8 {
    if (node.kind != c.LP_EXPR_COLUMN_REF) return null;
    if (node.u.column_ref.schema != null) return null;
    return spanOrEmpty(node.u.column_ref.column);
}

const ColSubst = struct {
    name: []const u8,
    expr: *c.LpNode,
};

const AggSubst = struct {
    node: *const c.LpNode,
    alias: []const u8,
};

const RewriteCtx = struct {
    col_map: []const ColSubst = &.{},
    agg_map: []const AggSubst = &.{},
    strip_table: bool = false,
};

fn findColSubst(col_map: []const ColSubst, name: []const u8) ?*c.LpNode {
    for (col_map) |item| {
        if (std.ascii.eqlIgnoreCase(item.name, name)) return item.expr;
    }
    return null;
}

fn findAggSubst(agg_map: []const AggSubst, node: *const c.LpNode) ?[]const u8 {
    for (agg_map) |item| {
        if (c.lp_node_equal(item.node, node) == 1) return item.alias;
    }
    return null;
}

fn writeExpr(w: anytype, node: *const c.LpNode, ctx: RewriteCtx, guard: stack_guard.Guard) anyerror!void {
    if (!guard.ok()) return error.QueryTooDeep;
    if (ctx.agg_map.len > 0 and node.kind == c.LP_EXPR_FUNCTION and node.u.function.over == null) {
        if (findAggSubst(ctx.agg_map, node)) |alias| {
            try writeIdent(w, alias, false);
            return;
        }
    }
    switch (node.kind) {
        c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_BOOL => {
            try w.writeAll(spanOrEmpty(node.u.literal.value));
        },
        c.LP_EXPR_LITERAL_STRING => try writeSingleQuoted(w, spanOrEmpty(node.u.literal.value)),
        c.LP_EXPR_LITERAL_NULL => try w.writeAll("NULL"),
        c.LP_EXPR_COLUMN_REF => {
            const col = spanOrEmpty(node.u.column_ref.column);
            if (node.u.column_ref.schema == null) {
                if (findColSubst(ctx.col_map, col)) |rep| {
                    try w.writeByte('(');
                    try writeExpr(w, rep, .{ .strip_table = true }, guard);
                    try w.writeByte(')');
                    return;
                }
            }
            if (!ctx.strip_table) {
                if (node.u.column_ref.schema != null) {
                    const q = (node.u.column_ref.quoted & c.LP_QUOTED_SCHEMA) != 0;
                    try writeIdent(w, spanOrEmpty(node.u.column_ref.schema), q);
                    try w.writeByte('.');
                }
                if (node.u.column_ref.table != null) {
                    const q = (node.u.column_ref.quoted & c.LP_QUOTED_TABLE) != 0;
                    try writeIdent(w, spanOrEmpty(node.u.column_ref.table), q);
                    try w.writeByte('.');
                }
            }
            try writeIdent(w, col, (node.u.column_ref.quoted & c.LP_QUOTED_COLUMN) != 0);
        },
        c.LP_EXPR_STAR => {
            if (node.u.star.table != null and !ctx.strip_table) {
                try writeIdent(w, spanOrEmpty(node.u.star.table), false);
                try w.writeAll(".*");
            } else {
                try w.writeByte('*');
            }
        },
        c.LP_EXPR_UNARY_OP => {
            const uo = node.u.unary;
            const op: []const u8 = switch (uo.op) {
                c.LP_UOP_MINUS => "-",
                c.LP_UOP_PLUS => "+",
                c.LP_UOP_NOT => "NOT ",
                c.LP_UOP_BITNOT => "~",
                else => return error.UnsupportedSyntax,
            };
            try w.writeByte('(');
            try w.writeAll(op);
            try writeExpr(w, uo.operand orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeByte(')');
        },
        c.LP_EXPR_BINARY_OP => {
            const b = node.u.binary;
            const op: []const u8 = switch (b.op) {
                c.LP_OP_ADD => " + ",
                c.LP_OP_SUB => " - ",
                c.LP_OP_MUL => " * ",
                c.LP_OP_DIV => " / ",
                c.LP_OP_MOD => " % ",
                c.LP_OP_AND => " AND ",
                c.LP_OP_OR => " OR ",
                c.LP_OP_EQ => " = ",
                c.LP_OP_NE => " <> ",
                c.LP_OP_LT => " < ",
                c.LP_OP_LE => " <= ",
                c.LP_OP_GT => " > ",
                c.LP_OP_GE => " >= ",
                c.LP_OP_BITAND => " & ",
                c.LP_OP_BITOR => " | ",
                c.LP_OP_LSHIFT => " << ",
                c.LP_OP_RSHIFT => " >> ",
                c.LP_OP_CONCAT => " || ",
                c.LP_OP_IS => " IS ",
                c.LP_OP_ISNOT => " IS NOT ",
                c.LP_OP_LIKE => " LIKE ",
                c.LP_OP_GLOB => " GLOB ",
                c.LP_OP_MATCH => " MATCH ",
                c.LP_OP_REGEXP => " REGEXP ",
                else => return error.UnsupportedSyntax,
            };
            try w.writeByte('(');
            try writeExpr(w, b.left orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeAll(op);
            try writeExpr(w, b.right orelse return error.UnsupportedSyntax, ctx, guard);
            if (b.escape != null) {
                try w.writeAll(" ESCAPE ");
                try writeExpr(w, b.escape, ctx, guard);
            }
            try w.writeByte(')');
        },
        c.LP_EXPR_BETWEEN => {
            const bt = node.u.between;
            try w.writeByte('(');
            try writeExpr(w, bt.expr orelse return error.UnsupportedSyntax, ctx, guard);
            if (bt.is_not != 0) try w.writeAll(" NOT");
            try w.writeAll(" BETWEEN ");
            try writeExpr(w, bt.low orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeAll(" AND ");
            try writeExpr(w, bt.high orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeByte(')');
        },
        c.LP_EXPR_IN => {
            const iv = node.u.in;
            if (iv.select != null) return error.UnsupportedSyntax;
            try w.writeByte('(');
            try writeExpr(w, iv.expr orelse return error.UnsupportedSyntax, ctx, guard);
            if (iv.is_not != 0) try w.writeAll(" NOT");
            try w.writeAll(" IN (");
            for (0..@intCast(iv.values.count)) |i| {
                if (i > 0) try w.writeAll(", ");
                try writeExpr(w, iv.values.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
            }
            try w.writeAll("))");
        },
        c.LP_EXPR_CAST => {
            const ca = node.u.cast;
            try w.writeAll("CAST(");
            try writeExpr(w, ca.expr orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeAll(" AS ");
            try w.writeAll(spanOrEmpty(ca.type_name));
            try w.writeByte(')');
        },
        c.LP_EXPR_CASE => {
            const cs = node.u.case_;
            try w.writeAll("CASE");
            if (cs.operand != null) {
                try w.writeByte(' ');
                try writeExpr(w, cs.operand, ctx, guard);
            }
            const n: usize = @intCast(cs.when_exprs.count);
            var i: usize = 0;
            while (i + 1 < n) : (i += 2) {
                try w.writeAll(" WHEN ");
                try writeExpr(w, cs.when_exprs.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
                try w.writeAll(" THEN ");
                try writeExpr(w, cs.when_exprs.items[i + 1] orelse return error.UnsupportedSyntax, ctx, guard);
            }
            if (cs.else_expr != null) {
                try w.writeAll(" ELSE ");
                try writeExpr(w, cs.else_expr, ctx, guard);
            }
            try w.writeAll(" END");
        },
        c.LP_EXPR_FUNCTION => {
            const f = node.u.function;
            const fname = spanOrEmpty(f.name);
            if (std.mem.eql(u8, fname, "//") and f.args.count == 2 and f.over == null) {
                try w.writeByte('(');
                try writeExpr(w, f.args.items[0] orelse return error.UnsupportedSyntax, ctx, guard);
                try w.writeAll(" // ");
                try writeExpr(w, f.args.items[1] orelse return error.UnsupportedSyntax, ctx, guard);
                try w.writeByte(')');
                return;
            }
            try w.writeAll(fname);
            try w.writeByte('(');
            if (f.distinct != 0) try w.writeAll("DISTINCT ");
            for (0..@intCast(f.args.count)) |i| {
                if (i > 0) try w.writeAll(", ");
                try writeExpr(w, f.args.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
            }
            try w.writeByte(')');
            if (f.over != null) {
                const wd_node = f.over;
                if (wd_node.*.kind != c.LP_WINDOW_DEF) return error.UnsupportedSyntax;
                const wd = wd_node.*.u.window_def;
                if (wd.name != null or wd.base_name != null) return error.UnsupportedSyntax;
                try w.writeAll(" OVER (");
                var need_space = false;
                if (wd.partition_by.count > 0) {
                    try w.writeAll("PARTITION BY ");
                    for (0..@intCast(wd.partition_by.count)) |i| {
                        if (i > 0) try w.writeAll(", ");
                        try writeExpr(w, wd.partition_by.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
                    }
                    need_space = true;
                }
                if (wd.order_by.count > 0) {
                    if (need_space) try w.writeByte(' ');
                    try w.writeAll("ORDER BY ");
                    for (0..@intCast(wd.order_by.count)) |i| {
                        if (i > 0) try w.writeAll(", ");
                        try writeOrderTerm(w, wd.order_by.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
                    }
                    need_space = true;
                }
                if (wd.frame != null) {
                    const fr = wd.frame.*.u.window_frame;
                    if (need_space) try w.writeByte(' ');
                    try writeWindowFrame(w, fr, ctx, guard);
                }
                try w.writeByte(')');
            }
        },
        else => return error.UnsupportedSyntax,
    }
}

fn writeWindowFrame(w: anytype, fr: anytype, ctx: RewriteCtx, guard: stack_guard.Guard) !void {
    const kw: []const u8 = switch (fr.type) {
        c.LP_FRAME_ROWS => "ROWS",
        c.LP_FRAME_RANGE => "RANGE",
        c.LP_FRAME_GROUPS => "GROUPS",
        else => return error.UnsupportedSyntax,
    };
    try w.writeAll(kw);
    if (fr.end != null) {
        try w.writeAll(" BETWEEN ");
        try writeFrameBound(w, fr.start orelse return error.UnsupportedSyntax, ctx, guard);
        try w.writeAll(" AND ");
        try writeFrameBound(w, fr.end orelse return error.UnsupportedSyntax, ctx, guard);
    } else if (fr.start != null) {
        try w.writeByte(' ');
        try writeFrameBound(w, fr.start orelse return error.UnsupportedSyntax, ctx, guard);
    }
}

fn writeFrameBound(w: anytype, b: *const c.LpNode, ctx: RewriteCtx, guard: stack_guard.Guard) !void {
    const fb = b.u.frame_bound;
    switch (fb.type) {
        c.LP_BOUND_CURRENT_ROW => try w.writeAll("CURRENT ROW"),
        c.LP_BOUND_UNBOUNDED_PRECEDING => try w.writeAll("UNBOUNDED PRECEDING"),
        c.LP_BOUND_UNBOUNDED_FOLLOWING => try w.writeAll("UNBOUNDED FOLLOWING"),
        c.LP_BOUND_PRECEDING => {
            try writeExpr(w, fb.expr orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeAll(" PRECEDING");
        },
        c.LP_BOUND_FOLLOWING => {
            try writeExpr(w, fb.expr orelse return error.UnsupportedSyntax, ctx, guard);
            try w.writeAll(" FOLLOWING");
        },
        else => return error.UnsupportedSyntax,
    }
}

fn writeOrderTerm(w: anytype, node: *const c.LpNode, ctx: RewriteCtx, guard: stack_guard.Guard) !void {
    if (node.kind != c.LP_ORDER_TERM) return error.UnsupportedSyntax;
    const t = node.u.order_term;
    try writeExpr(w, t.expr orelse return error.UnsupportedSyntax, ctx, guard);
    if (t.direction == c.LP_SORT_DESC) {
        try w.writeAll(" DESC");
    } else if (t.direction == c.LP_SORT_ASC) {
        try w.writeAll(" ASC");
    }
    if (t.nulls == c.LP_SORT_ASC) {
        try w.writeAll(" NULLS FIRST");
    } else if (t.nulls == c.LP_SORT_DESC) {
        try w.writeAll(" NULLS LAST");
    }
}

fn writeResultColumns(w: anytype, items: c.LpNodeList, ctx: RewriteCtx, guard: stack_guard.Guard) !void {
    for (0..@intCast(items.count)) |i| {
        if (i > 0) try w.writeAll(", ");
        const rc: *c.LpNode = items.items[i] orelse return error.UnsupportedSyntax;
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return error.UnsupportedSyntax
        else
            rc;
        try writeExpr(w, expr, ctx, guard);
        if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null) {
            try w.writeAll(" AS ");
            try writeIdent(w, spanOrEmpty(rc.u.result_column.alias), false);
        }
    }
}

fn writeTail(
    w: anytype,
    sel: anytype,
    ctx: RewriteCtx,
    guard: stack_guard.Guard,
) !void {
    if (sel.order_by.count > 0) {
        try w.writeAll(" ORDER BY ");
        for (0..@intCast(sel.order_by.count)) |i| {
            if (i > 0) try w.writeAll(", ");
            try writeOrderTerm(w, sel.order_by.items[i] orelse return error.UnsupportedSyntax, ctx, guard);
        }
    }
    if (sel.limit != null) {
        const lm = sel.limit.*.u.limit;
        if (lm.count != null) {
            try w.writeAll(" LIMIT ");
            try writeExpr(w, lm.count, ctx, guard);
        }
        if (lm.offset != null) {
            try w.writeAll(" OFFSET ");
            try writeExpr(w, lm.offset, ctx, guard);
        }
    }
}

/// Conservative fault classifier: true if evaluating `node` on any input row can error (div/mod by zero, checked
/// integer overflow, CAST, arbitrary UDFs, or subqueries). Window function specs themselves are NOT faults here;
/// callers inspect window function specs separately.
fn exprMayFault(node: *const c.LpNode, guard: stack_guard.Guard) bool {
    return exprMayFaultMode(node, guard, false);
}

fn exprMayFaultMode(node: *const c.LpNode, guard: stack_guard.Guard, allow_count_star: bool) bool {
    if (!guard.ok()) return true;
    return switch (node.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_NULL,
        c.LP_EXPR_LITERAL_BOOL,
        c.LP_EXPR_COLUMN_REF,
        c.LP_EXPR_STAR,
        => false,
        c.LP_EXPR_UNARY_OP => blk: {
            const uo = node.u.unary;
            const op = uo.op;
            const operand: *c.LpNode = uo.operand orelse break :blk true;
            if (op == c.LP_UOP_MINUS and operand.kind != c.LP_EXPR_LITERAL_INT and
                operand.kind != c.LP_EXPR_LITERAL_FLOAT)
            {
                break :blk true;
            }
            if (op != c.LP_UOP_NOT and op != c.LP_UOP_PLUS and op != c.LP_UOP_MINUS) break :blk true;
            break :blk exprMayFaultMode(operand, guard, allow_count_star);
        },
        c.LP_EXPR_BINARY_OP => blk: {
            const b = node.u.binary;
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
                c.LP_OP_LIKE => {
                    const pat: *c.LpNode = b.right orelse break :blk true;
                    if (pat.kind != c.LP_EXPR_LITERAL_STRING) break :blk true;
                    if (b.escape != null) break :blk true;
                },
                else => break :blk true,
            }
            break :blk exprMayFaultMode(b.left orelse break :blk true, guard, allow_count_star) or
                exprMayFaultMode(b.right orelse break :blk true, guard, allow_count_star);
        },
        c.LP_EXPR_BETWEEN => blk: {
            const bt = node.u.between;
            break :blk exprMayFaultMode(bt.expr orelse break :blk true, guard, allow_count_star) or
                exprMayFaultMode(bt.low orelse break :blk true, guard, allow_count_star) or
                exprMayFaultMode(bt.high orelse break :blk true, guard, allow_count_star);
        },
        c.LP_EXPR_IN => blk: {
            const iv = node.u.in;
            if (iv.select != null) break :blk true;
            if (exprMayFaultMode(iv.expr orelse break :blk true, guard, allow_count_star)) break :blk true;
            for (0..@intCast(iv.values.count)) |i| {
                const v = iv.values.items[i] orelse break :blk true;
                if (exprMayFaultMode(v, guard, allow_count_star)) break :blk true;
            }
            break :blk false;
        },
        c.LP_EXPR_CASE => blk: {
            const cs = node.u.case_;
            if (cs.operand != null and exprMayFaultMode(cs.operand, guard, allow_count_star)) break :blk true;
            for (0..@intCast(cs.when_exprs.count)) |i| {
                const w = cs.when_exprs.items[i] orelse break :blk true;
                if (exprMayFaultMode(w, guard, allow_count_star)) break :blk true;
            }
            if (cs.else_expr != null and exprMayFaultMode(cs.else_expr, guard, allow_count_star)) break :blk true;
            break :blk false;
        },
        c.LP_EXPR_FUNCTION => blk: {
            if (allow_count_star and isCountStar(node)) break :blk false;
            const f = node.u.function;
            if (f.filter != null or f.distinct != 0) break :blk true;
            const fname = spanOrEmpty(f.name);
            const safe_scalar = std.ascii.eqlIgnoreCase(fname, "coalesce") or
                std.ascii.eqlIgnoreCase(fname, "ifnull");
            const safe_win = f.over != null and (std.ascii.eqlIgnoreCase(fname, "row_number") or
                std.ascii.eqlIgnoreCase(fname, "rank") or
                std.ascii.eqlIgnoreCase(fname, "dense_rank") or
                std.ascii.eqlIgnoreCase(fname, "percent_rank") or
                std.ascii.eqlIgnoreCase(fname, "cume_dist") or
                std.ascii.eqlIgnoreCase(fname, "ntile") or
                std.ascii.eqlIgnoreCase(fname, "lag") or
                std.ascii.eqlIgnoreCase(fname, "lead") or
                std.ascii.eqlIgnoreCase(fname, "first_value") or
                std.ascii.eqlIgnoreCase(fname, "last_value") or
                std.ascii.eqlIgnoreCase(fname, "nth_value") or
                std.ascii.eqlIgnoreCase(fname, "count") or
                std.ascii.eqlIgnoreCase(fname, "min") or
                std.ascii.eqlIgnoreCase(fname, "max"));
            if (!safe_scalar and !safe_win) break :blk true;
            for (0..@intCast(f.args.count)) |i| {
                const a = f.args.items[i] orelse break :blk true;
                if (exprMayFaultMode(a, guard, allow_count_star)) break :blk true;
            }
            if (f.over != null) {
                const wd = f.over.*.u.window_def;
                for (0..@intCast(wd.partition_by.count)) |i| {
                    const p = wd.partition_by.items[i] orelse break :blk true;
                    if (exprMayFaultMode(p, guard, allow_count_star)) break :blk true;
                }
                for (0..@intCast(wd.order_by.count)) |i| {
                    const o: *c.LpNode = wd.order_by.items[i] orelse break :blk true;
                    if (exprMayFaultMode(o.u.order_term.expr orelse break :blk true, guard, allow_count_star)) {
                        break :blk true;
                    }
                }
            }
            break :blk false;
        },
        else => true,
    };
}

fn containsWindow(node: ?*const c.LpNode, guard: stack_guard.Guard) bool {
    const n = node orelse return false;
    if (!guard.ok()) return true;
    return switch (n.kind) {
        c.LP_EXPR_FUNCTION => blk: {
            const f = n.u.function;
            if (f.over != null) break :blk true;
            for (0..@intCast(f.args.count)) |i| {
                if (containsWindow(f.args.items[i], guard)) break :blk true;
            }
            break :blk false;
        },
        c.LP_EXPR_UNARY_OP => containsWindow(n.u.unary.operand, guard),
        c.LP_EXPR_BINARY_OP => containsWindow(n.u.binary.left, guard) or
            containsWindow(n.u.binary.right, guard) or
            containsWindow(n.u.binary.escape, guard),
        c.LP_EXPR_CAST => containsWindow(n.u.cast.expr, guard),
        c.LP_EXPR_BETWEEN => containsWindow(n.u.between.expr, guard) or
            containsWindow(n.u.between.low, guard) or
            containsWindow(n.u.between.high, guard),
        c.LP_EXPR_IN => blk: {
            if (containsWindow(n.u.in.expr, guard)) break :blk true;
            for (0..@intCast(n.u.in.values.count)) |i| {
                if (containsWindow(n.u.in.values.items[i], guard)) break :blk true;
            }
            break :blk n.u.in.select != null;
        },
        c.LP_EXPR_CASE => blk: {
            if (containsWindow(n.u.case_.operand, guard)) break :blk true;
            for (0..@intCast(n.u.case_.when_exprs.count)) |i| {
                if (containsWindow(n.u.case_.when_exprs.items[i], guard)) break :blk true;
            }
            break :blk containsWindow(n.u.case_.else_expr, guard);
        },
        else => false,
    };
}

fn collectColRefs(
    arena: std.mem.Allocator,
    node: ?*const c.LpNode,
    out: *std.ArrayList([]const u8),
    guard: stack_guard.Guard,
) error{ OutOfMemory, UnsupportedSyntax }!void {
    const n = node orelse return;
    if (!guard.ok()) return error.UnsupportedSyntax;
    switch (n.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_NULL,
        c.LP_EXPR_LITERAL_BOOL,
        c.LP_EXPR_STAR,
        => {},
        c.LP_EXPR_COLUMN_REF => {
            if (n.u.column_ref.schema != null) return error.UnsupportedSyntax;
            try out.append(arena, spanOrEmpty(n.u.column_ref.column));
        },
        c.LP_EXPR_UNARY_OP => try collectColRefs(arena, n.u.unary.operand, out, guard),
        c.LP_EXPR_BINARY_OP => {
            try collectColRefs(arena, n.u.binary.left, out, guard);
            try collectColRefs(arena, n.u.binary.right, out, guard);
            try collectColRefs(arena, n.u.binary.escape, out, guard);
        },
        c.LP_EXPR_CAST => try collectColRefs(arena, n.u.cast.expr, out, guard),
        c.LP_EXPR_BETWEEN => {
            try collectColRefs(arena, n.u.between.expr, out, guard);
            try collectColRefs(arena, n.u.between.low, out, guard);
            try collectColRefs(arena, n.u.between.high, out, guard);
        },
        c.LP_EXPR_IN => {
            if (n.u.in.select != null) return error.UnsupportedSyntax;
            try collectColRefs(arena, n.u.in.expr, out, guard);
            for (0..@intCast(n.u.in.values.count)) |i| try collectColRefs(arena, n.u.in.values.items[i], out, guard);
        },
        c.LP_EXPR_CASE => {
            try collectColRefs(arena, n.u.case_.operand, out, guard);
            for (0..@intCast(n.u.case_.when_exprs.count)) |i| {
                try collectColRefs(arena, n.u.case_.when_exprs.items[i], out, guard);
            }
            try collectColRefs(arena, n.u.case_.else_expr, out, guard);
        },
        c.LP_EXPR_FUNCTION => {
            for (0..@intCast(n.u.function.args.count)) |i| {
                try collectColRefs(arena, n.u.function.args.items[i], out, guard);
            }
            if (n.u.function.over != null) {
                const wd = n.u.function.over.*.u.window_def;
                for (0..@intCast(wd.partition_by.count)) |i| {
                    try collectColRefs(arena, wd.partition_by.items[i], out, guard);
                }
                for (0..@intCast(wd.order_by.count)) |i| {
                    const ot: *c.LpNode = wd.order_by.items[i] orelse return error.UnsupportedSyntax;
                    try collectColRefs(arena, ot.u.order_term.expr, out, guard);
                }
            }
        },
        else => return error.UnsupportedSyntax,
    }
}

fn collectWindowNodes(
    arena: std.mem.Allocator,
    node: ?*const c.LpNode,
    out: *std.ArrayList(*c.LpNode),
    guard: stack_guard.Guard,
) error{OutOfMemory}!void {
    const n = node orelse return;
    if (!guard.ok()) return;
    switch (n.kind) {
        c.LP_EXPR_FUNCTION => {
            if (n.u.function.over != null) {
                try out.append(arena, @constCast(n));
                return;
            }
            for (0..@intCast(n.u.function.args.count)) |i| {
                try collectWindowNodes(arena, n.u.function.args.items[i], out, guard);
            }
        },
        c.LP_EXPR_UNARY_OP => try collectWindowNodes(arena, n.u.unary.operand, out, guard),
        c.LP_EXPR_BINARY_OP => {
            try collectWindowNodes(arena, n.u.binary.left, out, guard);
            try collectWindowNodes(arena, n.u.binary.right, out, guard);
        },
        c.LP_EXPR_CAST => try collectWindowNodes(arena, n.u.cast.expr, out, guard),
        c.LP_EXPR_BETWEEN => {
            try collectWindowNodes(arena, n.u.between.expr, out, guard);
            try collectWindowNodes(arena, n.u.between.low, out, guard);
            try collectWindowNodes(arena, n.u.between.high, out, guard);
        },
        c.LP_EXPR_CASE => {
            try collectWindowNodes(arena, n.u.case_.operand, out, guard);
            for (0..@intCast(n.u.case_.when_exprs.count)) |i| {
                try collectWindowNodes(arena, n.u.case_.when_exprs.items[i], out, guard);
            }
            try collectWindowNodes(arena, n.u.case_.else_expr, out, guard);
        },
        else => {},
    }
}

fn splitAnd(
    arena: std.mem.Allocator,
    node: *c.LpNode,
    out: *std.ArrayList(*c.LpNode),
    guard: stack_guard.Guard,
) error{OutOfMemory}!void {
    if (guard.ok() and node.kind == c.LP_EXPR_BINARY_OP and node.u.binary.op == c.LP_OP_AND) {
        if (node.u.binary.left) |l| try splitAnd(arena, l, out, guard);
        if (node.u.binary.right) |r| try splitAnd(arena, r, out, guard);
        return;
    }
    try out.append(arena, node);
}

const Envelope = struct {
    outer: *c.LpNode,
    inner: *c.LpNode,
    cte_name: ?[]const u8 = null,
    sub_alias: ?[]const u8 = null,
};

fn unwrapEnvelope(root: *c.LpNode) ?Envelope {
    if (root.kind != c.LP_STMT_SELECT) return null;
    const sel = root.u.select;
    const from: *c.LpNode = sel.from orelse return null;
    if (sel.with != null) {
        const w = sel.with.*.u.with;
        if (w.recursive != 0 or w.ctes.count != 1) return null;
        const cte: *c.LpNode = w.ctes.items[0] orelse return null;
        if (cte.u.cte.columns.count != 0) return null;
        if (from.kind != c.LP_FROM_TABLE or from.u.from_table.schema != null) return null;
        const cte_name = spanOrEmpty(cte.u.cte.name);
        const tbl_name = stripTableQuotes(spanOrEmpty(from.u.from_table.name));
        if (!std.ascii.eqlIgnoreCase(cte_name, tbl_name)) return null;
        return .{
            .outer = root,
            .inner = cte.u.cte.select orelse return null,
            .cte_name = cte_name,
            .sub_alias = if (from.u.from_table.alias != null) spanOrEmpty(from.u.from_table.alias) else null,
        };
    }
    if (from.kind == c.LP_FROM_SUBQUERY) {
        return .{
            .outer = root,
            .inner = from.u.from_subquery.select orelse return null,
            .cte_name = null,
            .sub_alias = if (from.u.from_subquery.alias != null) spanOrEmpty(from.u.from_subquery.alias) else null,
        };
    }
    return null;
}

fn baseTablePath(sel_node: *const c.LpNode, forbidden_cte: ?[]const u8) ?[]const u8 {
    if (sel_node.kind != c.LP_STMT_SELECT) return null;
    if (sel_node.u.select.with != null) return null;
    const from: *c.LpNode = sel_node.u.select.from orelse return null;
    if (from.kind != c.LP_FROM_TABLE or from.u.from_table.schema != null or from.u.from_table.func_args.count != 0) {
        return null;
    }
    const raw = stripTableQuotes(spanOrEmpty(from.u.from_table.name));
    if (raw.len == 0) return null;
    if (forbidden_cte) |cname| {
        if (std.ascii.eqlIgnoreCase(raw, cname)) return null;
    }
    return raw;
}

fn emitEnvelope(
    arena: std.mem.Allocator,
    env: Envelope,
    inner_sql: []const u8,
    outer_select_sql: []const u8,
    outer_where_sql: ?[]const u8,
    outer_tail_sql: []const u8,
) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    const ow = aw(arena, &out);
    if (env.cte_name) |cname| {
        try out.appendSlice(arena, "WITH ");
        try writeIdent(ow, cname, false);
        try out.print(arena, " AS ({s}) SELECT {s} FROM ", .{ inner_sql, outer_select_sql });
        try writeIdent(ow, cname, false);
        if (env.sub_alias) |al| {
            try out.appendSlice(arena, " AS ");
            try writeIdent(ow, al, false);
        }
    } else {
        try out.print(arena, "SELECT {s} FROM ({s})", .{ outer_select_sql, inner_sql });
        if (env.sub_alias) |al| {
            try out.appendSlice(arena, " AS ");
            try writeIdent(ow, al, false);
        }
    }
    if (outer_where_sql) |wh| {
        if (wh.len > 0) try out.print(arena, " WHERE {s}", .{wh});
    }
    try out.appendSlice(arena, outer_tail_sql);
    return out.toOwnedSlice(arena);
}

// ---------------------------------------------------------------------------
// Rule 1: Partition-constant predicate pushdown (D19)
// ---------------------------------------------------------------------------

fn tryRule1(arena: std.mem.Allocator, root: *c.LpNode) ?Decision {
    const env = unwrapEnvelope(root) orelse return null;
    if (env.inner.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = env.outer.u.select;
    const ins = env.inner.u.select;

    if (os.where == null) return null;
    if (os.group_by.count > 0 or os.having != null or os.distinct != 0) {
        return decline("outer_has_grouping_or_distinct");
    }
    for (0..@intCast(os.result_columns.count)) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return null;
        if (containsWindow(if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr else rc, guard)) {
            return decline("outer_contains_window");
        }
    }
    if (containsWindow(os.where, guard)) return decline("outer_contains_window");
    if (ins.group_by.count > 0 or ins.having != null or ins.distinct != 0) {
        return decline("inner_has_grouping_or_distinct");
    }
    if (ins.limit != null or ins.order_by.count > 0) return decline("inner_has_limit_or_offset");
    const src_path = baseTablePath(env.inner, env.cte_name) orelse return decline("inner_source_not_base_table");
    if (ins.where != null and exprMayFault(ins.where, guard)) return decline("inner_expr_may_fault");

    const n_items: usize = @intCast(ins.result_columns.count);
    var out_names: std.ArrayList([]const u8) = .empty;
    var out_exprs: std.ArrayList(*c.LpNode) = .empty;
    var out_is_win: std.ArrayList(bool) = .empty;
    var win_nodes: std.ArrayList(*c.LpNode) = .empty;

    for (0..n_items) |i| {
        const rc: *c.LpNode = ins.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (expr.kind == c.LP_EXPR_STAR) return decline("inner_star_unsupported");
        if (exprMayFault(expr, guard)) return decline("inner_expr_may_fault");

        var local_wins: std.ArrayList(*c.LpNode) = .empty;
        collectWindowNodes(arena, expr, &local_wins, guard) catch return decline("out_of_memory");
        const has_w = local_wins.items.len > 0;
        if (has_w) {
            if (local_wins.items.len != 1 or expr != local_wins.items[0]) return decline("complex_window_expr");
            win_nodes.append(arena, expr) catch return decline("out_of_memory");
        }
        const out_name = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
            spanOrEmpty(rc.u.result_column.alias)
        else
            bareColName(expr) orelse return decline("unaliased_inner_expr");
        out_names.append(arena, out_name) catch return decline("out_of_memory");
        out_exprs.append(arena, expr) catch return decline("out_of_memory");
        out_is_win.append(arena, has_w) catch return decline("out_of_memory");
    }
    if (win_nodes.items.len == 0) return null;

    var common_part: std.ArrayList(*c.LpNode) = .empty;
    for (win_nodes.items, 0..) |wn, wi| {
        const wd_node: *c.LpNode = wn.u.function.over orelse return decline("unsupported_syntax");
        if (wd_node.kind != c.LP_WINDOW_DEF) return decline("unsupported_syntax");
        const wd = wd_node.u.window_def;
        if (wd.partition_by.count == 0) return decline("unpartitioned_live_window");
        for (0..@intCast(wd.partition_by.count)) |pi| {
            const pe: *c.LpNode = wd.partition_by.items[pi] orelse return decline("unsupported_syntax");
            if (exprMayFault(pe, guard)) return decline("inner_expr_may_fault");
        }
        if (wi == 0) {
            for (0..@intCast(wd.partition_by.count)) |pi| {
                const pe: *c.LpNode = wd.partition_by.items[pi] orelse return decline("unsupported_syntax");
                common_part.append(arena, pe) catch return decline("out_of_memory");
            }
        } else {
            var k: usize = common_part.items.len;
            while (k > 0) {
                k -= 1;
                var found = false;
                for (0..@intCast(wd.partition_by.count)) |pi| {
                    if (c.lp_node_equal(common_part.items[k], wd.partition_by.items[pi]) == 1) {
                        found = true;
                        break;
                    }
                }
                if (!found) _ = common_part.orderedRemove(k);
            }
        }
    }
    if (common_part.items.len == 0) return decline("incompatible_live_window_partitions");

    var conjuncts: std.ArrayList(*c.LpNode) = .empty;
    splitAnd(arena, os.where, &conjuncts, guard) catch return decline("out_of_memory");
    var pushed: std.ArrayList(*c.LpNode) = .empty;
    var residual: std.ArrayList(*c.LpNode) = .empty;
    var col_subst: std.ArrayList(ColSubst) = .empty;

    for (out_names.items, out_exprs.items, out_is_win.items) |name, expr, is_w| {
        if (!is_w) col_subst.append(arena, .{ .name = name, .expr = expr }) catch return decline("out_of_memory");
    }

    for (conjuncts.items) |conj| {
        if (exprMayFault(conj, guard)) {
            residual.append(arena, conj) catch return decline("out_of_memory");
            continue;
        }
        var refs: std.ArrayList([]const u8) = .empty;
        collectColRefs(arena, conj, &refs, guard) catch {
            residual.append(arena, conj) catch return decline("out_of_memory");
            continue;
        };
        if (refs.items.len == 0) {
            residual.append(arena, conj) catch return decline("out_of_memory");
            continue;
        }
        var ok_part = true;
        for (refs.items) |rname| {
            var matched_idx: ?usize = null;
            for (out_names.items, 0..) |oname, idx| {
                if (std.ascii.eqlIgnoreCase(oname, rname)) {
                    matched_idx = idx;
                    break;
                }
            }
            const idx = matched_idx orelse return decline("unresolved_outer_col");
            if (out_is_win.items[idx]) {
                ok_part = false;
                break;
            }
            const mapped = out_exprs.items[idx];
            var in_common = false;
            for (common_part.items) |cp| {
                if (c.lp_node_equal(mapped, cp) == 1) {
                    in_common = true;
                    break;
                }
            }
            if (!in_common) {
                ok_part = false;
                break;
            }
        }
        if (ok_part) {
            pushed.append(arena, conj) catch return decline("out_of_memory");
        } else {
            residual.append(arena, conj) catch return decline("out_of_memory");
        }
    }
    if (pushed.items.len == 0) return decline("no_partition_constant_conjunct");
    for (residual.items) |rcj| {
        if (exprMayFault(rcj, guard)) return decline("outer_where_may_fault_reorder");
    }

    const rctx: RewriteCtx = .{ .col_map = col_subst.items, .strip_table = true };
    var inner_buf: std.ArrayList(u8) = .empty;
    const iw = aw(arena, &inner_buf);
    iw.writeAll("SELECT ") catch return decline("out_of_memory");
    writeResultColumns(iw, ins.result_columns, .{ .strip_table = false }, guard) catch
        return decline("unsupported_syntax");
    iw.writeAll(" FROM ") catch return decline("out_of_memory");
    writeSingleQuoted(iw, src_path) catch return decline("out_of_memory");
    iw.writeAll(" WHERE ") catch return decline("out_of_memory");
    if (ins.where != null) {
        iw.writeByte('(') catch return decline("out_of_memory");
        writeExpr(iw, ins.where, .{ .strip_table = false }, guard) catch return decline("unsupported_syntax");
        iw.writeAll(") AND ") catch return decline("out_of_memory");
    }
    for (pushed.items, 0..) |pc, i| {
        if (i > 0) iw.writeAll(" AND ") catch return decline("out_of_memory");
        writeExpr(iw, pc, rctx, guard) catch return decline("unsupported_syntax");
    }

    var osel_buf: std.ArrayList(u8) = .empty;
    writeResultColumns(aw(arena, &osel_buf), os.result_columns, .{}, guard) catch return decline("unsupported_syntax");

    var owh_buf: std.ArrayList(u8) = .empty;
    for (residual.items, 0..) |rcj, i| {
        if (i > 0) owh_buf.appendSlice(arena, " AND ") catch return decline("out_of_memory");
        writeExpr(aw(arena, &owh_buf), rcj, .{}, guard) catch return decline("unsupported_syntax");
    }

    var otail_buf: std.ArrayList(u8) = .empty;
    writeTail(aw(arena, &otail_buf), os, .{}, guard) catch return decline("unsupported_syntax");

    const rewritten = emitEnvelope(
        arena,
        env,
        inner_buf.items,
        osel_buf.items,
        if (owh_buf.items.len > 0) owh_buf.items else null,
        otail_buf.items,
    ) catch return decline("out_of_memory");

    return .{
        .rule = .window_partition_constant_predicate_pushdown,
        .reason = "pushed_partition_constant_predicate_below_windows",
        .action = .{ .rewritten_sql = .{ .sql = rewritten, .preserve_required_i64 = false } },
    };
}

// ---------------------------------------------------------------------------
// Rule 2: Partial aggregation through disjoint tagged UNION ALL branches (D39)
// ---------------------------------------------------------------------------

const TagKind = enum { int_lit, str_lit };
const TagVal = struct {
    kind: TagKind,
    raw: []const u8,

    fn eql(a: TagVal, b: TagVal) bool {
        return a.kind == b.kind and std.mem.eql(u8, a.raw, b.raw);
    }
};

fn branchTagLiteral(expr: *const c.LpNode) union(enum) { tag: TagVal, null_tag: void, non_const: void } {
    if (expr.kind == c.LP_EXPR_LITERAL_NULL) return .null_tag;
    if (expr.kind == c.LP_EXPR_LITERAL_STRING) {
        return .{ .tag = .{ .kind = .str_lit, .raw = spanOrEmpty(expr.u.literal.value) } };
    }
    if (expr.kind == c.LP_EXPR_LITERAL_INT) {
        const val = std.fmt.parseInt(i128, spanOrEmpty(expr.u.literal.value), 10) catch return .non_const;
        _ = val;
        return .{ .tag = .{ .kind = .int_lit, .raw = spanOrEmpty(expr.u.literal.value) } };
    }
    if (expr.kind == c.LP_EXPR_UNARY_OP and expr.u.unary.op == c.LP_UOP_MINUS) {
        const opd: *c.LpNode = expr.u.unary.operand orelse return .non_const;
        if (opd.kind == c.LP_EXPR_LITERAL_INT) {
            return .non_const; // keep positive canonical literals or parse below if needed
        }
    }
    return .non_const;
}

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

fn collectAggCalls(
    arena: std.mem.Allocator,
    node: ?*const c.LpNode,
    out: *std.ArrayList(*c.LpNode),
    guard: stack_guard.Guard,
) error{ OutOfMemory, BadAgg, FaultRisk }!void {
    const n = node orelse return;
    if (!guard.ok()) return error.BadAgg;
    switch (n.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_NULL,
        c.LP_EXPR_LITERAL_BOOL,
        c.LP_EXPR_COLUMN_REF,
        c.LP_EXPR_STAR,
        => {},
        c.LP_EXPR_UNARY_OP => {
            if (exprMayFault(n, guard)) return error.FaultRisk;
            try collectAggCalls(arena, n.u.unary.operand, out, guard);
        },
        c.LP_EXPR_BINARY_OP => {
            switch (n.u.binary.op) {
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
            try collectAggCalls(arena, n.u.binary.left, out, guard);
            try collectAggCalls(arena, n.u.binary.right, out, guard);
        },
        c.LP_EXPR_FUNCTION => {
            const f = n.u.function;
            if (f.over != null) return error.BadAgg;
            const fname = spanOrEmpty(f.name);
            if (aggFuncNameSupported(fname)) {
                if (f.distinct != 0 or f.filter != null or f.args.count != 1) return error.BadAgg;
                const arg: *c.LpNode = f.args.items[0] orelse return error.BadAgg;
                if (containsAgg(arg, guard)) return error.BadAgg;
                if (arg.kind != c.LP_EXPR_STAR) {
                    if (exprMayFault(arg, guard)) return error.FaultRisk;
                } else if (!std.ascii.eqlIgnoreCase(fname, "count")) {
                    return error.BadAgg;
                }
                for (out.items) |existing| {
                    if (c.lp_node_equal(existing, n) == 1) return;
                }
                try out.append(arena, @constCast(n));
                return;
            }
            return error.BadAgg;
        },
        c.LP_EXPR_CAST => return error.FaultRisk,
        else => return error.BadAgg,
    }
}

fn containsAgg(node: ?*const c.LpNode, guard: stack_guard.Guard) bool {
    const n = node orelse return false;
    if (!guard.ok()) return true;
    return switch (n.kind) {
        c.LP_EXPR_FUNCTION => true,
        c.LP_EXPR_UNARY_OP => containsAgg(n.u.unary.operand, guard),
        c.LP_EXPR_BINARY_OP => containsAgg(n.u.binary.left, guard) or containsAgg(n.u.binary.right, guard),
        c.LP_EXPR_CAST => containsAgg(n.u.cast.expr, guard),
        else => false,
    };
}

fn tryRule2(arena: std.mem.Allocator, root: *c.LpNode, provider: SchemaProvider) ?Decision {
    const env = unwrapEnvelope(root) orelse return null;
    if (env.inner.kind != c.LP_COMPOUND_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = env.outer.u.select;

    var branches: std.ArrayList(*c.LpNode) = .empty;
    collectUnionAllLeaves(arena, env.inner, &branches, guard) catch return decline("union_distinct_or_non_union_all");
    if (branches.items.len < 2) return decline("fewer_than_two_branches");
    if (os.group_by.count == 0 or os.distinct != 0) return decline("outer_missing_group_by_or_distinct");

    const b0s = branches.items[0].u.select;
    const arity: usize = @intCast(b0s.result_columns.count);
    if (arity == 0) return decline("empty_branch_projection");

    var branch_paths: std.ArrayList([]const u8) = .empty;
    var branch_maps: std.ArrayList([]ColSubst) = .empty;
    var union_names: std.ArrayList([]const u8) = .empty;

    for (branches.items, 0..) |br, bi| {
        const bs = br.u.select;
        if (bs.group_by.count > 0 or bs.having != null or bs.distinct != 0) {
            return decline("branch_has_grouping_or_distinct");
        }
        if (bs.order_by.count > 0 or bs.limit != null) return decline("branch_has_order_or_limit");
        const path = baseTablePath(br, env.cte_name) orelse return decline("branch_source_not_parquet_file");
        if (@as(usize, @intCast(bs.result_columns.count)) != arity) return decline("branch_arity_mismatch");
        if (bs.where != null and exprMayFault(bs.where, guard)) return decline("fault_order_or_suppression_risk");

        var bmap: std.ArrayList(ColSubst) = .empty;
        for (0..arity) |ci| {
            const rc: *c.LpNode = bs.result_columns.items[ci] orelse return decline("unsupported_syntax");
            const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
                rc.u.result_column.expr orelse return decline("unsupported_syntax")
            else
                rc;
            if (expr.kind == c.LP_EXPR_STAR) return decline("branch_select_star_unsupported");
            if (containsWindow(expr, guard)) return decline("branch_contains_window");
            if (exprMayFault(expr, guard)) return decline("fault_order_or_suppression_risk");

            if (bi == 0) {
                const uname = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
                    spanOrEmpty(rc.u.result_column.alias)
                else
                    bareColName(expr) orelse return decline("unaliased_branch0_expr");
                for (union_names.items) |prev| {
                    if (std.ascii.eqlIgnoreCase(prev, uname)) return decline("duplicate_union_col_name");
                }
                union_names.append(arena, uname) catch return decline("out_of_memory");
            }
            bmap.append(arena, .{ .name = union_names.items[ci], .expr = expr }) catch return decline("out_of_memory");
        }
        branch_paths.append(arena, path) catch return decline("out_of_memory");
        branch_maps.append(arena, bmap.items) catch return decline("out_of_memory");
    }

    var gb_indices: std.ArrayList(usize) = .empty;
    for (0..@intCast(os.group_by.count)) |gi| {
        const g = os.group_by.items[gi] orelse return decline("non_column_group_by");
        const gname = bareColName(g) orelse return decline("non_column_group_by");
        var idx_opt: ?usize = null;
        for (union_names.items, 0..) |un, idx| {
            if (std.ascii.eqlIgnoreCase(un, gname)) {
                idx_opt = idx;
                break;
            }
        }
        const idx = idx_opt orelse return decline("unresolved_group_by");
        var dup = false;
        for (gb_indices.items) |prev| if (prev == idx) {
            dup = true;
        };
        if (!dup) gb_indices.append(arena, idx) catch return decline("out_of_memory");
    }

    var tag_col_idx: ?usize = null;
    var best_tag_reason: []const u8 = "non_constant_tag";
    for (0..arity) |ci| {
        var tags: std.ArrayList(TagVal) = .empty;
        var has_null = false;
        var has_non_const = false;
        var has_dup = false;
        for (branches.items) |br| {
            const rc: *c.LpNode = br.u.select.result_columns.items[ci] orelse return decline("unsupported_syntax");
            const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
                rc.u.result_column.expr orelse return decline("unsupported_syntax")
            else
                rc;
            switch (branchTagLiteral(expr)) {
                .null_tag => {
                    has_null = true;
                    break;
                },
                .non_const => {
                    has_non_const = true;
                    break;
                },
                .tag => |tv| {
                    for (tags.items) |prev| if (prev.eql(tv)) {
                        has_dup = true;
                    };
                    tags.append(arena, tv) catch return decline("out_of_memory");
                },
            }
        }
        if (has_null) {
            best_tag_reason = "null_branch_tag";
            continue;
        }
        if (has_non_const) continue;
        if (has_dup) {
            best_tag_reason = "duplicate_branch_tags";
            continue;
        }
        var in_gb = false;
        for (gb_indices.items) |gi| if (gi == ci) {
            in_gb = true;
        };
        if (!in_gb) {
            best_tag_reason = "tag_not_in_group_by";
            continue;
        }
        tag_col_idx = ci;
        break;
    }
    const tag_idx = tag_col_idx orelse return decline(best_tag_reason);

    if (os.where != null) {
        if (exprMayFault(os.where, guard)) return decline("fault_order_or_suppression_risk");
        var wrefs: std.ArrayList([]const u8) = .empty;
        collectColRefs(arena, os.where, &wrefs, guard) catch return decline("fault_order_or_suppression_risk");
        for (wrefs.items) |wr| {
            var ok = false;
            for (union_names.items) |un| if (std.ascii.eqlIgnoreCase(un, wr)) {
                ok = true;
            };
            if (!ok) return decline("unresolved_outer_where");
        }
    }

    var aggs: std.ArrayList(*c.LpNode) = .empty;
    for (0..@intCast(os.result_columns.count)) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (expr.kind == c.LP_EXPR_STAR) return decline("outer_select_star_unsupported");
        collectAggCalls(arena, expr, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
    }
    if (os.having != null) {
        collectAggCalls(arena, os.having, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
    }
    for (0..@intCast(os.order_by.count)) |i| {
        const ot: *c.LpNode = os.order_by.items[i] orelse return decline("unsupported_syntax");
        collectAggCalls(arena, ot.u.order_term.expr, &aggs, guard) catch |err| switch (err) {
            error.FaultRisk => return decline("fault_order_or_suppression_risk"),
            error.BadAgg => return decline("non_decomposable_or_non_canonical_aggregate"),
            error.OutOfMemory => return decline("out_of_memory"),
        };
    }
    if (aggs.items.len == 0) return decline("no_aggregate_calls");

    // Retain round-1/round-2 float SUM guard until multi-chunk DOUBLE reduction is separately qualified.
    for (aggs.items) |ac| {
        if (!std.ascii.eqlIgnoreCase(spanOrEmpty(ac.u.function.name), "sum")) continue;
        const arg = ac.u.function.args.items[0] orelse return decline("non_canonical_float_sum_risk");
        for (branch_paths.items, branch_maps.items) |path, bmap| {
            const tm = provider.get(arena, path) orelse return decline("non_canonical_float_sum_risk");
            var arefs: std.ArrayList([]const u8) = .empty;
            collectColRefs(arena, arg, &arefs, guard) catch return decline("non_canonical_float_sum_risk");
            for (arefs.items) |ar| {
                const mapped = findColSubst(bmap, ar) orelse return decline("non_canonical_float_sum_risk");
                var brefs: std.ArrayList([]const u8) = .empty;
                collectColRefs(arena, mapped, &brefs, guard) catch return decline("non_canonical_float_sum_risk");
                for (brefs.items) |br_col| {
                    const cm = tm.findCol(br_col) orelse return decline("non_canonical_float_sum_risk");
                    if (cm.kind == .float) return decline("non_canonical_float_sum_risk");
                }
            }
        }
    }

    // Map each aggregate node to `__zpq_p{k}` and check outer select item aliases.
    var agg_subst: std.ArrayList(AggSubst) = .empty;
    for (aggs.items, 0..) |ac, k| {
        const al = std.fmt.allocPrint(arena, "__zpq_p{d}", .{k}) catch return decline("out_of_memory");
        agg_subst.append(arena, .{ .node = ac, .alias = al }) catch return decline("out_of_memory");
    }

    const rctx_outer: RewriteCtx = .{ .agg_map = agg_subst.items };
    var outer_sel_buf: std.ArrayList(u8) = .empty;
    const osw = aw(arena, &outer_sel_buf);
    for (0..@intCast(os.result_columns.count)) |i| {
        if (i > 0) osw.writeAll(", ") catch return decline("out_of_memory");
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        const alias: ?[]const u8 = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
            spanOrEmpty(rc.u.result_column.alias)
        else
            null;
        if (containsAgg(expr, guard)) {
            if (alias == null) return decline("outer_agg_alias_required");
        } else {
            const gname = bareColName(expr) orelse return decline("non_column_group_by");
            var in_gb = false;
            for (gb_indices.items) |gi| {
                if (std.ascii.eqlIgnoreCase(union_names.items[gi], gname)) in_gb = true;
            }
            if (!in_gb) return decline("non_grouped_outer_column");
        }
        writeExpr(osw, expr, rctx_outer, guard) catch return decline("unsupported_syntax");
        if (alias) |al| {
            osw.writeAll(" AS ") catch return decline("out_of_memory");
            writeIdent(osw, al, false) catch return decline("out_of_memory");
        }
    }

    var outer_wh_buf: std.ArrayList(u8) = .empty;
    if (os.having != null) {
        writeExpr(aw(arena, &outer_wh_buf), os.having, rctx_outer, guard) catch return decline("unsupported_syntax");
    }
    var outer_tail_buf: std.ArrayList(u8) = .empty;
    writeTail(aw(arena, &outer_tail_buf), os, rctx_outer, guard) catch return decline("unsupported_syntax");

    // Emit rewritten partial-agg UNION ALL branches.
    var inner_buf: std.ArrayList(u8) = .empty;
    const iw = aw(arena, &inner_buf);
    const tag_name = union_names.items[tag_idx];

    for (branches.items, branch_paths.items, branch_maps.items, 0..) |br, path, bmap, bi| {
        if (bi > 0) iw.writeAll(" UNION ALL ") catch return decline("out_of_memory");
        const bctx: RewriteCtx = .{ .col_map = bmap, .strip_table = true };
        const bs = br.u.select;
        const tag_rc: *c.LpNode = bs.result_columns.items[tag_idx] orelse return decline("unsupported_syntax");
        const tag_expr: *c.LpNode = if (tag_rc.kind == c.LP_RESULT_COLUMN)
            tag_rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            tag_rc;

        iw.writeAll("SELECT ") catch return decline("out_of_memory");
        writeExpr(iw, tag_expr, .{ .strip_table = true }, guard) catch return decline("unsupported_syntax");
        iw.writeAll(" AS ") catch return decline("out_of_memory");
        writeIdent(iw, tag_name, false) catch return decline("out_of_memory");

        for (gb_indices.items) |gi| {
            if (gi == tag_idx) continue;
            iw.writeAll(", ") catch return decline("out_of_memory");
            writeExpr(iw, bmap[gi].expr, .{ .strip_table = true }, guard) catch return decline("unsupported_syntax");
            iw.writeAll(" AS ") catch return decline("out_of_memory");
            writeIdent(iw, union_names.items[gi], false) catch return decline("out_of_memory");
        }
        for (aggs.items, agg_subst.items) |ac, asub| {
            iw.writeAll(", ") catch return decline("out_of_memory");
            iw.writeAll(spanOrEmpty(ac.u.function.name)) catch return decline("out_of_memory");
            iw.writeByte('(') catch return decline("out_of_memory");
            const arg = ac.u.function.args.items[0].?;
            writeExpr(iw, arg, bctx, guard) catch return decline("unsupported_syntax");
            iw.writeAll(") AS ") catch return decline("out_of_memory");
            writeIdent(iw, asub.alias, false) catch return decline("out_of_memory");
        }

        iw.writeAll(" FROM ") catch return decline("out_of_memory");
        writeSingleQuoted(iw, path) catch return decline("out_of_memory");

        if (bs.where != null or os.where != null) {
            iw.writeAll(" WHERE ") catch return decline("out_of_memory");
            if (bs.where != null and os.where != null) {
                iw.writeByte('(') catch return decline("out_of_memory");
                writeExpr(iw, bs.where, .{ .strip_table = true }, guard) catch return decline("unsupported_syntax");
                iw.writeAll(") AND (") catch return decline("out_of_memory");
                writeExpr(iw, os.where, bctx, guard) catch return decline("unsupported_syntax");
                iw.writeByte(')') catch return decline("out_of_memory");
            } else if (bs.where != null) {
                writeExpr(iw, bs.where, .{ .strip_table = true }, guard) catch return decline("unsupported_syntax");
            } else {
                writeExpr(iw, os.where, bctx, guard) catch return decline("unsupported_syntax");
            }
        }

        iw.writeAll(" GROUP BY ") catch return decline("out_of_memory");
        writeIdent(iw, tag_name, false) catch return decline("out_of_memory");
        for (gb_indices.items) |gi| {
            if (gi == tag_idx) continue;
            iw.writeAll(", ") catch return decline("out_of_memory");
            if (bmap[gi].expr.kind == c.LP_EXPR_COLUMN_REF) {
                writeExpr(iw, bmap[gi].expr, .{ .strip_table = true }, guard) catch
                    return decline("unsupported_syntax");
            } else {
                writeIdent(iw, union_names.items[gi], false) catch return decline("out_of_memory");
            }
        }
    }

    const rewritten = emitEnvelope(
        arena,
        env,
        inner_buf.items,
        outer_sel_buf.items,
        if (outer_wh_buf.items.len > 0) outer_wh_buf.items else null,
        outer_tail_buf.items,
    ) catch return decline("out_of_memory");

    return .{
        .rule = .disjoint_tagged_union_partial_agg,
        .reason = "pushed_partial_agg_to_disjoint_tagged_branches",
        .action = .{ .rewritten_sql = .{ .sql = rewritten, .preserve_required_i64 = true } },
    };
}

// ---------------------------------------------------------------------------
// Rule 4: Count-only single-partition NTILE(B) from cardinality (D22)
// ---------------------------------------------------------------------------

fn isCountStar(node: *const c.LpNode) bool {
    if (node.kind != c.LP_EXPR_FUNCTION or node.u.function.over != null) return false;
    const f = node.u.function;
    if (!std.ascii.eqlIgnoreCase(spanOrEmpty(f.name), "count")) return false;
    if (f.distinct != 0 or f.filter != null or f.args.count != 1) return false;
    const a0: *c.LpNode = f.args.items[0] orelse return false;
    return a0.kind == c.LP_EXPR_STAR;
}

fn checkCountOnlyExpr(
    node: ?*const c.LpNode,
    bkt_name: []const u8,
    count_star_seen: *bool,
    guard: stack_guard.Guard,
) error{ BadAgg, BadCol, BadWindow }!void {
    const n = node orelse return;
    if (!guard.ok()) return error.BadCol;
    switch (n.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_NULL,
        c.LP_EXPR_LITERAL_BOOL,
        => {},
        c.LP_EXPR_COLUMN_REF => {
            const name = bareColName(n) orelse return error.BadCol;
            if (!std.ascii.eqlIgnoreCase(name, bkt_name)) return error.BadCol;
        },
        c.LP_EXPR_FUNCTION => {
            if (n.u.function.over != null) return error.BadWindow;
            if (isCountStar(n)) {
                count_star_seen.* = true;
                return;
            }
            if (aggFuncNameSupported(spanOrEmpty(n.u.function.name)) or
                std.ascii.eqlIgnoreCase(spanOrEmpty(n.u.function.name), "avg"))
            {
                return error.BadAgg;
            }
            for (0..@intCast(n.u.function.args.count)) |i| {
                try checkCountOnlyExpr(n.u.function.args.items[i], bkt_name, count_star_seen, guard);
            }
        },
        c.LP_EXPR_UNARY_OP => try checkCountOnlyExpr(n.u.unary.operand, bkt_name, count_star_seen, guard),
        c.LP_EXPR_BINARY_OP => {
            try checkCountOnlyExpr(n.u.binary.left, bkt_name, count_star_seen, guard);
            try checkCountOnlyExpr(n.u.binary.right, bkt_name, count_star_seen, guard);
        },
        c.LP_EXPR_BETWEEN => {
            try checkCountOnlyExpr(n.u.between.expr, bkt_name, count_star_seen, guard);
            try checkCountOnlyExpr(n.u.between.low, bkt_name, count_star_seen, guard);
            try checkCountOnlyExpr(n.u.between.high, bkt_name, count_star_seen, guard);
        },
        c.LP_EXPR_IN => {
            if (n.u.in.select != null) return error.BadCol;
            try checkCountOnlyExpr(n.u.in.expr, bkt_name, count_star_seen, guard);
            for (0..@intCast(n.u.in.values.count)) |i| {
                try checkCountOnlyExpr(n.u.in.values.items[i], bkt_name, count_star_seen, guard);
            }
        },
        c.LP_EXPR_CAST => try checkCountOnlyExpr(n.u.cast.expr, bkt_name, count_star_seen, guard),
        c.LP_EXPR_CASE => {
            try checkCountOnlyExpr(n.u.case_.operand, bkt_name, count_star_seen, guard);
            for (0..@intCast(n.u.case_.when_exprs.count)) |i| {
                try checkCountOnlyExpr(n.u.case_.when_exprs.items[i], bkt_name, count_star_seen, guard);
            }
            try checkCountOnlyExpr(n.u.case_.else_expr, bkt_name, count_star_seen, guard);
        },
        else => return error.BadCol,
    }
}

fn checkFilterOnlyBucket(node: ?*const c.LpNode, bkt_name: []const u8, guard: stack_guard.Guard) bool {
    const n = node orelse return true;
    if (!guard.ok()) return false;
    return switch (n.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_NULL,
        c.LP_EXPR_LITERAL_BOOL,
        => true,
        c.LP_EXPR_COLUMN_REF => if (bareColName(n)) |nm| std.ascii.eqlIgnoreCase(nm, bkt_name) else false,
        c.LP_EXPR_FUNCTION => false,
        c.LP_EXPR_UNARY_OP => checkFilterOnlyBucket(n.u.unary.operand, bkt_name, guard),
        c.LP_EXPR_BINARY_OP => checkFilterOnlyBucket(n.u.binary.left, bkt_name, guard) and
            checkFilterOnlyBucket(n.u.binary.right, bkt_name, guard),
        c.LP_EXPR_BETWEEN => checkFilterOnlyBucket(n.u.between.expr, bkt_name, guard) and
            checkFilterOnlyBucket(n.u.between.low, bkt_name, guard) and
            checkFilterOnlyBucket(n.u.between.high, bkt_name, guard),
        c.LP_EXPR_IN => blk: {
            if (n.u.in.select != null or !checkFilterOnlyBucket(n.u.in.expr, bkt_name, guard)) break :blk false;
            for (0..@intCast(n.u.in.values.count)) |i| {
                if (!checkFilterOnlyBucket(n.u.in.values.items[i], bkt_name, guard)) break :blk false;
            }
            break :blk true;
        },
        else => false,
    };
}

fn writeRule4Expr(
    w: anytype,
    node: *const c.LpNode,
    bkt_in: []const u8,
    guard: stack_guard.Guard,
) anyerror!void {
    if (!guard.ok()) return error.QueryTooDeep;
    if (isCountStar(node)) {
        try w.writeAll("__zpq_cnt");
        return;
    }
    switch (node.kind) {
        c.LP_EXPR_COLUMN_REF => {
            const nm = bareColName(node) orelse return error.UnsupportedSyntax;
            if (!std.ascii.eqlIgnoreCase(nm, bkt_in)) return error.UnsupportedSyntax;
            try w.writeAll("__zpq_bkt");
        },
        c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_BOOL => {
            try w.writeAll(spanOrEmpty(node.u.literal.value));
        },
        c.LP_EXPR_LITERAL_STRING => try writeSingleQuoted(w, spanOrEmpty(node.u.literal.value)),
        c.LP_EXPR_LITERAL_NULL => try w.writeAll("NULL"),
        c.LP_EXPR_UNARY_OP => {
            const uo = node.u.unary;
            const op: []const u8 = switch (uo.op) {
                c.LP_UOP_MINUS => "-",
                c.LP_UOP_PLUS => "+",
                c.LP_UOP_NOT => "NOT ",
                c.LP_UOP_BITNOT => "~",
                else => return error.UnsupportedSyntax,
            };
            try w.writeByte('(');
            try w.writeAll(op);
            try writeRule4Expr(w, uo.operand orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeByte(')');
        },
        c.LP_EXPR_BINARY_OP => {
            const b = node.u.binary;
            const op: []const u8 = switch (b.op) {
                c.LP_OP_ADD => " + ",
                c.LP_OP_SUB => " - ",
                c.LP_OP_MUL => " * ",
                c.LP_OP_DIV => " / ",
                c.LP_OP_MOD => " % ",
                c.LP_OP_AND => " AND ",
                c.LP_OP_OR => " OR ",
                c.LP_OP_EQ => " = ",
                c.LP_OP_NE => " <> ",
                c.LP_OP_LT => " < ",
                c.LP_OP_LE => " <= ",
                c.LP_OP_GT => " > ",
                c.LP_OP_GE => " >= ",
                c.LP_OP_IS => " IS ",
                c.LP_OP_ISNOT => " IS NOT ",
                else => return error.UnsupportedSyntax,
            };
            try w.writeByte('(');
            try writeRule4Expr(w, b.left orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeAll(op);
            try writeRule4Expr(w, b.right orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeByte(')');
        },
        c.LP_EXPR_BETWEEN => {
            const bt = node.u.between;
            try w.writeByte('(');
            try writeRule4Expr(w, bt.expr orelse return error.UnsupportedSyntax, bkt_in, guard);
            if (bt.is_not != 0) try w.writeAll(" NOT");
            try w.writeAll(" BETWEEN ");
            try writeRule4Expr(w, bt.low orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeAll(" AND ");
            try writeRule4Expr(w, bt.high orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeByte(')');
        },
        c.LP_EXPR_IN => {
            const iv = node.u.in;
            if (iv.select != null) return error.UnsupportedSyntax;
            try w.writeByte('(');
            try writeRule4Expr(w, iv.expr orelse return error.UnsupportedSyntax, bkt_in, guard);
            if (iv.is_not != 0) try w.writeAll(" NOT");
            try w.writeAll(" IN (");
            for (0..@intCast(iv.values.count)) |i| {
                if (i > 0) try w.writeAll(", ");
                try writeRule4Expr(w, iv.values.items[i] orelse return error.UnsupportedSyntax, bkt_in, guard);
            }
            try w.writeAll("))");
        },
        c.LP_EXPR_CAST => {
            try w.writeAll("CAST(");
            try writeRule4Expr(w, node.u.cast.expr orelse return error.UnsupportedSyntax, bkt_in, guard);
            try w.writeAll(" AS ");
            try w.writeAll(spanOrEmpty(node.u.cast.type_name));
            try w.writeByte(')');
        },
        else => return error.UnsupportedSyntax,
    }
}

fn tryRule4(arena: std.mem.Allocator, root: *c.LpNode) ?Decision {
    const env = unwrapEnvelope(root) orelse return null;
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
    const src_path = baseTablePath(env.inner, env.cte_name) orelse return decline("inner_source_not_parquet_file");

    const gb0 = os.group_by.items[0] orelse return decline("non_column_group_by");
    const bkt_col = bareColName(gb0) orelse return decline("non_column_group_by");

    // Find the single NTILE item matching bkt_col and verify all inner expressions are fault-free.
    if (ins.where != null and exprMayFault(ins.where, guard)) return decline("fault_suppression_risk");
    var ntile_expr: ?*c.LpNode = null;
    var n_inner_wins: usize = 0;
    for (0..@intCast(ins.result_columns.count)) |i| {
        const rc: *c.LpNode = ins.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (expr.kind == c.LP_EXPR_STAR) continue;
        if (exprMayFault(expr, guard)) return decline("fault_suppression_risk");
        var wins: std.ArrayList(*c.LpNode) = .empty;
        collectWindowNodes(arena, expr, &wins, guard) catch return decline("out_of_memory");
        n_inner_wins += wins.items.len;
        const out_name: ?[]const u8 = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
            spanOrEmpty(rc.u.result_column.alias)
        else
            bareColName(expr);
        if (out_name) |nm| {
            if (std.ascii.eqlIgnoreCase(nm, bkt_col) and wins.items.len == 1 and expr == wins.items[0]) {
                ntile_expr = expr;
            }
        }
    }
    const nt = ntile_expr orelse return null;
    const nf = nt.u.function;
    if (!std.ascii.eqlIgnoreCase(spanOrEmpty(nf.name), "ntile")) return null;
    if (n_inner_wins != 1) return decline("post_ntile_non_bucket_filter");
    if (nf.distinct != 0 or nf.filter != null) return decline("unsupported_ntile_modifier");
    const wd_node: *c.LpNode = nf.over orelse return decline("unsupported_syntax");
    if (wd_node.kind != c.LP_WINDOW_DEF) return decline("unsupported_syntax");
    const wd = wd_node.u.window_def;
    if (wd.partition_by.count > 0) return decline("partitioned_ntile_unsupported");
    if (nf.args.count != 1) return decline("invalid_ntile_bucket_arg");
    const b_node: *c.LpNode = nf.args.items[0] orelse return decline("invalid_ntile_bucket_arg");
    if (b_node.kind != c.LP_EXPR_LITERAL_INT) return decline("invalid_ntile_bucket_arg");
    const b_val = std.fmt.parseInt(u32, spanOrEmpty(b_node.u.literal.value), 10) catch
        return decline("invalid_ntile_bucket_arg");
    if (b_val == 0) return decline("invalid_ntile_bucket_arg");

    if (os.where != null) {
        if (exprMayFault(os.where, guard)) return decline("fault_suppression_risk");
        if (!checkFilterOnlyBucket(os.where, bkt_col, guard)) return decline("post_ntile_non_bucket_filter");
    }
    if (os.having != null and exprMayFaultMode(os.having, guard, true)) return decline("fault_suppression_risk");

    var seen_cnt = false;
    for (0..@intCast(os.result_columns.count)) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (expr.kind == c.LP_EXPR_STAR) return decline("row_observing_aggregate");
        checkCountOnlyExpr(expr, bkt_col, &seen_cnt, guard) catch |err| switch (err) {
            error.BadWindow => return decline("post_ntile_non_bucket_filter"),
            else => return decline("row_observing_aggregate"),
        };
    }
    if (os.having != null) {
        var dummy_cnt = false;
        checkCountOnlyExpr(os.having, bkt_col, &dummy_cnt, guard) catch |err| switch (err) {
            error.BadWindow => return decline("post_ntile_non_bucket_filter"),
            else => return decline("row_observing_aggregate"),
        };
    }
    var dummy_o = false;
    var ob_alias_map: std.ArrayList(struct { out_alias: []const u8, kind: enum { bkt, cnt } }) = .empty;
    for (0..@intCast(os.result_columns.count)) |i| {
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null) {
            const al = spanOrEmpty(rc.u.result_column.alias);
            const expr: *c.LpNode = rc.u.result_column.expr orelse return decline("unsupported_syntax");
            if (bareColName(expr)) |nm| {
                if (std.ascii.eqlIgnoreCase(nm, bkt_col)) {
                    ob_alias_map.append(arena, .{ .out_alias = al, .kind = .bkt }) catch
                        return decline("out_of_memory");
                }
            } else if (isCountStar(expr)) {
                ob_alias_map.append(arena, .{ .out_alias = al, .kind = .cnt }) catch return decline("out_of_memory");
            }
        }
    }
    for (0..@intCast(os.order_by.count)) |i| {
        const ot: *c.LpNode = os.order_by.items[i] orelse return decline("unsupported_syntax");
        const oe: *c.LpNode = ot.u.order_term.expr orelse return decline("unsupported_syntax");
        if (bareColName(oe)) |onm| {
            var is_bkt_or_alias = std.ascii.eqlIgnoreCase(onm, bkt_col);
            for (ob_alias_map.items) |am| {
                if (std.ascii.eqlIgnoreCase(am.out_alias, onm)) is_bkt_or_alias = true;
            }
            if (!is_bkt_or_alias) return decline("row_observing_aggregate");
        } else {
            checkCountOnlyExpr(oe, bkt_col, &dummy_o, guard) catch |err| switch (err) {
                error.BadWindow => return decline("post_ntile_non_bucket_filter"),
                else => return decline("row_observing_aggregate"),
            };
        }
    }
    if (!seen_cnt) return decline("no_count_star");

    var cnt_sql: std.ArrayList(u8) = .empty;
    cnt_sql.appendSlice(arena, "SELECT COUNT(*) AS __zpq_n FROM ") catch return decline("out_of_memory");
    writeSingleQuoted(aw(arena, &cnt_sql), src_path) catch return decline("out_of_memory");
    if (ins.where != null) {
        cnt_sql.appendSlice(arena, " WHERE ") catch return decline("out_of_memory");
        writeExpr(aw(arena, &cnt_sql), ins.where, .{ .strip_table = true }, guard) catch
            return decline("unsupported_syntax");
    }

    var prefix: std.ArrayList(u8) = .empty;
    const pw = aw(arena, &prefix);
    pw.writeAll("SELECT ") catch return decline("out_of_memory");
    for (0..@intCast(os.result_columns.count)) |i| {
        if (i > 0) pw.writeAll(", ") catch return decline("out_of_memory");
        const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        const alias: ?[]const u8 = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
            spanOrEmpty(rc.u.result_column.alias)
        else
            null;
        if (isCountStar(expr) and alias == null) return decline("outer_agg_alias_required");
        writeRule4Expr(pw, expr, bkt_col, guard) catch return decline("unsupported_syntax");
        pw.writeAll(" AS ") catch return decline("out_of_memory");
        if (alias) |al| {
            writeIdent(pw, al, false) catch return decline("out_of_memory");
        } else {
            const bnm = bareColName(expr) orelse return decline("outer_agg_alias_required");
            writeIdent(pw, bnm, false) catch return decline("out_of_memory");
        }
    }
    pw.writeAll(" FROM ") catch return decline("out_of_memory");

    var suffix: std.ArrayList(u8) = .empty;
    const sw = aw(arena, &suffix);
    if (os.where != null or os.having != null) {
        sw.writeAll(" WHERE ") catch return decline("out_of_memory");
        if (os.where != null and os.having != null) {
            sw.writeByte('(') catch return decline("out_of_memory");
            writeRule4Expr(sw, os.where, bkt_col, guard) catch return decline("unsupported_syntax");
            sw.writeAll(") AND (") catch return decline("out_of_memory");
            writeRule4Expr(sw, os.having, bkt_col, guard) catch return decline("unsupported_syntax");
            sw.writeByte(')') catch return decline("out_of_memory");
        } else if (os.where != null) {
            writeRule4Expr(sw, os.where, bkt_col, guard) catch return decline("unsupported_syntax");
        } else {
            writeRule4Expr(sw, os.having, bkt_col, guard) catch return decline("unsupported_syntax");
        }
    }
    if (os.order_by.count > 0) {
        sw.writeAll(" ORDER BY ") catch return decline("out_of_memory");
        for (0..@intCast(os.order_by.count)) |i| {
            if (i > 0) sw.writeAll(", ") catch return decline("out_of_memory");
            const ot_node: *c.LpNode = os.order_by.items[i] orelse return decline("unsupported_syntax");
            const ot = ot_node.u.order_term;
            const oe: *c.LpNode = ot.expr orelse return decline("unsupported_syntax");
            if (bareColName(oe)) |onm| {
                var matched_col: ?[]const u8 = null;
                for (ob_alias_map.items) |am| {
                    if (std.ascii.eqlIgnoreCase(am.out_alias, onm)) {
                        matched_col = if (am.kind == .bkt) "__zpq_bkt" else "__zpq_cnt";
                        break;
                    }
                }
                if (matched_col) |mc| {
                    writeIdent(sw, mc, false) catch return decline("out_of_memory");
                } else {
                    writeRule4Expr(sw, oe, bkt_col, guard) catch return decline("unsupported_syntax");
                }
            } else {
                writeRule4Expr(sw, oe, bkt_col, guard) catch return decline("unsupported_syntax");
            }
            if (ot.direction == c.LP_SORT_DESC) {
                sw.writeAll(" DESC") catch return decline("out_of_memory");
            } else if (ot.direction == c.LP_SORT_ASC) {
                sw.writeAll(" ASC") catch return decline("out_of_memory");
            }
            if (ot.nulls == c.LP_SORT_ASC) {
                sw.writeAll(" NULLS FIRST") catch return decline("out_of_memory");
            } else if (ot.nulls == c.LP_SORT_DESC) {
                sw.writeAll(" NULLS LAST") catch return decline("out_of_memory");
            }
        }
    }
    if (os.limit != null) {
        const lm = os.limit.*.u.limit;
        if (lm.count != null) {
            sw.writeAll(" LIMIT ") catch return decline("out_of_memory");
            writeRule4Expr(sw, lm.count, bkt_col, guard) catch return decline("unsupported_syntax");
        }
        if (lm.offset != null) {
            sw.writeAll(" OFFSET ") catch return decline("out_of_memory");
            writeRule4Expr(sw, lm.offset, bkt_col, guard) catch return decline("unsupported_syntax");
        }
    }

    return .{
        .rule = .count_only_single_partition_ntile,
        .reason = "folded_single_partition_ntile_from_cardinality",
        .action = .{ .ntile_cardinality = .{
            .count_sql = cnt_sql.items,
            .buckets = b_val,
            .outer_sql_prefix = prefix.items,
            .outer_sql_suffix = suffix.items,
        } },
    };
}

// ---------------------------------------------------------------------------
// Rule 3: Order-prefix bound through windows (D20 / D21)
// ---------------------------------------------------------------------------

fn winSumSafe(tm: TableMeta, wfn: *const c.LpNode, base_expr: *const c.LpNode) bool {
    _ = wfn;
    const col_name = bareColName(base_expr) orelse return false;
    const cm = tm.findCol(col_name) orelse return false;
    if (cm.kind != .int or !cm.has_minmax) return false;
    if (tm.num_rows <= 0) return true;
    const abs_lo: i128 = if (cm.min_i64 < 0) -@as(i128, cm.min_i64) else @as(i128, cm.min_i64);
    const abs_hi: i128 = if (cm.max_i64 < 0) -@as(i128, cm.max_i64) else @as(i128, cm.max_i64);
    const max_abs: i128 = @max(abs_lo, abs_hi);
    const total: i128 = max_abs * @as(i128, tm.num_rows);
    return total <= std.math.maxInt(i64);
}

fn unpartitionedWinPrefixSafe(wfn: *const c.LpNode, wd: anytype) bool {
    const fname = spanOrEmpty(wfn.u.function.name);
    if (std.ascii.eqlIgnoreCase(fname, "row_number") or
        std.ascii.eqlIgnoreCase(fname, "rank") or
        std.ascii.eqlIgnoreCase(fname, "dense_rank") or
        std.ascii.eqlIgnoreCase(fname, "first_value") or
        std.ascii.eqlIgnoreCase(fname, "lag"))
    {
        if (wd.frame == null) return true;
        const end: *c.LpNode = wd.frame.*.u.window_frame.end orelse return true;
        return switch (end.u.frame_bound.type) {
            c.LP_BOUND_CURRENT_ROW, c.LP_BOUND_UNBOUNDED_PRECEDING, c.LP_BOUND_PRECEDING => true,
            else => false,
        };
    }
    if (std.ascii.eqlIgnoreCase(fname, "sum") or
        std.ascii.eqlIgnoreCase(fname, "count") or
        std.ascii.eqlIgnoreCase(fname, "min") or
        std.ascii.eqlIgnoreCase(fname, "max"))
    {
        if (wd.frame == null) return true; // default RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        const end: *c.LpNode = wd.frame.*.u.window_frame.end orelse return false;
        const start: *c.LpNode = wd.frame.*.u.window_frame.start orelse return false;
        const ok_start = switch (start.u.frame_bound.type) {
            c.LP_BOUND_UNBOUNDED_PRECEDING, c.LP_BOUND_PRECEDING, c.LP_BOUND_CURRENT_ROW => true,
            else => false,
        };
        const ok_end = switch (end.u.frame_bound.type) {
            c.LP_BOUND_CURRENT_ROW, c.LP_BOUND_UNBOUNDED_PRECEDING, c.LP_BOUND_PRECEDING => true,
            else => false,
        };
        return ok_start and ok_end;
    }
    return false;
}

fn tryRule3(arena: std.mem.Allocator, root: *c.LpNode, provider: SchemaProvider) ?Decision {
    if (root.kind != c.LP_STMT_SELECT) return null;
    const guard = stack_guard.Guard.start();
    const os = root.u.select;

    const env_opt = unwrapEnvelope(root);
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
    const src_path = baseTablePath(
        inner_sel_node,
        if (env_opt) |e| e.cte_name else null,
    ) orelse return decline("inner_source_not_parquet_file");

    // Outer LIMIT must be positive literal; ORDER BY must exist.
    if (os.limit == null) return decline("missing_or_nonpositive_limit");
    const lm = os.limit.*.u.limit;
    const cnt_node: *c.LpNode = lm.count orelse return decline("missing_or_nonpositive_limit");
    if (cnt_node.kind != c.LP_EXPR_LITERAL_INT) return decline("missing_or_nonpositive_limit");
    const limit_k = std.fmt.parseInt(i64, spanOrEmpty(cnt_node.u.literal.value), 10) catch
        return decline("missing_or_nonpositive_limit");
    if (limit_k <= 0) return decline("missing_or_nonpositive_limit");
    var offset_m: i64 = 0;
    if (lm.offset != null) {
        if (lm.offset.*.kind != c.LP_EXPR_LITERAL_INT) return decline("missing_or_nonpositive_limit");
        offset_m = std.fmt.parseInt(i64, spanOrEmpty(lm.offset.*.u.literal.value), 10) catch
            return decline("missing_or_nonpositive_limit");
        if (offset_m < 0) return decline("missing_or_nonpositive_limit");
    }
    const prefix_bound = std.math.add(i64, limit_k, offset_m) catch return decline("limit_offset_overflow");
    if (os.order_by.count == 0) return decline("missing_outer_order_by");

    // Map inner items for derived-table alias resolution and detect live windows.
    var inner_aliases: std.ArrayList(ColSubst) = .empty;
    var win_nodes: std.ArrayList(*c.LpNode) = .empty;
    var needed_cols: std.ArrayList([]const u8) = .empty;

    for (0..@intCast(ins.result_columns.count)) |i| {
        const rc: *c.LpNode = ins.result_columns.items[i] orelse return decline("unsupported_syntax");
        const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
            rc.u.result_column.expr orelse return decline("unsupported_syntax")
        else
            rc;
        if (expr.kind == c.LP_EXPR_STAR) return decline("select_star_unsupported");
        collectColRefs(arena, expr, &needed_cols, guard) catch return decline("unsupported_syntax");
        var local_w: std.ArrayList(*c.LpNode) = .empty;
        collectWindowNodes(arena, expr, &local_w, guard) catch return decline("out_of_memory");
        if (local_w.items.len > 0) {
            if (local_w.items.len != 1 or expr != local_w.items[0]) return decline("complex_window_expr");
            const wf = expr.u.function;
            for (0..@intCast(wf.args.count)) |ai| {
                if (exprMayFault(wf.args.items[ai] orelse return decline("unsupported_syntax"), guard)) {
                    return decline("fault_suppression_risk");
                }
            }
            if (wf.over != null) {
                const ov: *c.LpNode = wf.over;
                const wd = ov.u.window_def;
                for (0..@intCast(wd.partition_by.count)) |pi| {
                    if (exprMayFault(wd.partition_by.items[pi] orelse return decline("unsupported_syntax"), guard)) {
                        return decline("fault_suppression_risk");
                    }
                }
                for (0..@intCast(wd.order_by.count)) |oi| {
                    const ot: *c.LpNode = wd.order_by.items[oi] orelse return decline("unsupported_syntax");
                    if (exprMayFault(ot.u.order_term.expr orelse return decline("unsupported_syntax"), guard)) {
                        return decline("fault_suppression_risk");
                    }
                }
            }
            win_nodes.append(arena, expr) catch return decline("out_of_memory");
        } else if (exprMayFault(expr, guard)) {
            return decline("fault_suppression_risk");
        }
        const out_nm: ?[]const u8 = if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null)
            spanOrEmpty(rc.u.result_column.alias)
        else
            bareColName(expr);
        if (out_nm) |nm| {
            inner_aliases.append(arena, .{ .name = nm, .expr = expr }) catch return decline("out_of_memory");
        }
    }
    if (win_nodes.items.len == 0) return null;

    if (has_env) {
        for (0..@intCast(os.result_columns.count)) |i| {
            const rc: *c.LpNode = os.result_columns.items[i] orelse return decline("unsupported_syntax");
            const expr: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN)
                rc.u.result_column.expr orelse return decline("unsupported_syntax")
            else
                rc;
            if (expr.kind == c.LP_EXPR_STAR) return decline("select_star_unsupported");
            if (containsWindow(expr, guard)) return decline("outer_contains_window");
            if (exprMayFault(expr, guard)) return decline("fault_suppression_risk");
        }
    }

    // Resolve outer leading ORDER BY key to a base column on the input table.
    const ot0: *c.LpNode = os.order_by.items[0] orelse return decline("unsupported_syntax");
    const ot0_t = ot0.u.order_term;
    const ot0_expr = ot0_t.expr orelse return decline("unsupported_syntax");
    const ob0_name = bareColName(ot0_expr) orelse return decline("non_column_leading_order_key");
    const lead_col: []const u8 = blk: {
        const mapped = findColSubst(inner_aliases.items, ob0_name) orelse {
            if (has_env) return decline("non_column_leading_order_key");
            break :blk ob0_name;
        };
        break :blk bareColName(mapped) orelse return decline("non_column_leading_order_key");
    };
    const lead_desc = ot0_t.direction == c.LP_SORT_DESC;

    // Inspect Parquet footer metadata for nullability, float payload rejection, and SUM overflow check.
    const tm = provider.get(arena, src_path) orelse return decline("missing_table_metadata");
    const lead_cm = tm.findCol(lead_col) orelse return decline("unresolved_leading_order_key");
    if (!lead_cm.non_null) return decline("nullable_leading_order_key");

    if (ins.where != null) {
        if (exprMayFault(ins.where, guard)) return decline("fault_suppression_risk");
        collectColRefs(arena, ins.where, &needed_cols, guard) catch return decline("unsupported_syntax");
    }
    for (needed_cols.items) |cn| {
        const cm = tm.findCol(cn) orelse return decline("unresolved_column");
        if (cm.kind == .float) return decline("float_payload_join_unsupported");
    }

    // Check every live window pass specification and safety invariants.
    for (win_nodes.items) |wn| {
        const f = wn.u.function;
        const fname = spanOrEmpty(f.name);
        if (f.distinct != 0 or f.filter != null) return decline("unsupported_window_modifier");
        if (std.ascii.eqlIgnoreCase(fname, "avg")) return decline("window_avg_unsupported");
        const wd_node: *c.LpNode = f.over orelse return decline("unsupported_syntax");
        if (wd_node.kind != c.LP_WINDOW_DEF) return decline("unsupported_syntax");
        const wd = wd_node.u.window_def;
        if (wd.name != null or wd.base_name != null) return decline("unsupported_window_modifier");
        if (std.ascii.eqlIgnoreCase(fname, "sum")) {
            if (f.args.count != 1) return decline("window_sum_overflow_or_type_risk");
            if (!winSumSafe(tm, wn, f.args.items[0].?)) return decline("window_sum_overflow_or_type_risk");
        }
        if (wd.partition_by.count > 0) {
            var has_lead = false;
            for (0..@intCast(wd.partition_by.count)) |pi| {
                const pe: *c.LpNode = wd.partition_by.items[pi] orelse return decline("unsupported_syntax");
                if (bareColName(pe)) |pn| {
                    if (std.ascii.eqlIgnoreCase(pn, lead_col)) has_lead = true;
                }
            }
            if (!has_lead) return decline("incompatible_window_partition");
        } else {
            if (wd.order_by.count == 0) return decline("unpartitioned_unordered_window");
            const wo0_node: *c.LpNode = wd.order_by.items[0] orelse return decline("unsupported_syntax");
            const wo0 = wo0_node.u.order_term;
            const wonm = bareColName(wo0.expr orelse return decline("unsupported_syntax")) orelse
                return decline("incompatible_unpartitioned_window_order");
            if (!std.ascii.eqlIgnoreCase(wonm, lead_col)) return decline("incompatible_unpartitioned_window_order");
            if ((wo0.direction == c.LP_SORT_DESC) != lead_desc) {
                return decline("incompatible_unpartitioned_window_order");
            }
            if (!unpartitionedWinPrefixSafe(wn, wd)) return decline("suffix_dependent_unpartitioned_window");
        }
    }

    // Build prefix-bounded query with `__zpq_lead` CTE and semi-join filter on inner base scan.
    var lead_cte: std.ArrayList(u8) = .empty;
    const lw = aw(arena, &lead_cte);
    lw.writeAll("__zpq_lead AS (SELECT ") catch return decline("out_of_memory");
    writeIdent(lw, lead_col, false) catch return decline("out_of_memory");
    lw.writeAll(" FROM ") catch return decline("out_of_memory");
    writeSingleQuoted(lw, src_path) catch return decline("out_of_memory");
    if (ins.where != null) {
        lw.writeAll(" WHERE ") catch return decline("out_of_memory");
        writeExpr(lw, ins.where, .{ .strip_table = true }, guard) catch return decline("unsupported_syntax");
    }
    lw.writeAll(" ORDER BY ") catch return decline("out_of_memory");
    writeIdent(lw, lead_col, false) catch return decline("out_of_memory");
    if (lead_desc) lw.writeAll(" DESC") catch return decline("out_of_memory");
    lw.print(" LIMIT {d})", .{prefix_bound}) catch return decline("out_of_memory");

    var inner_sel: std.ArrayList(u8) = .empty;
    const iw = aw(arena, &inner_sel);
    iw.writeAll("SELECT ") catch return decline("out_of_memory");
    writeResultColumns(iw, ins.result_columns, .{ .strip_table = false }, guard) catch
        return decline("unsupported_syntax");
    iw.writeAll(" FROM ") catch return decline("out_of_memory");
    writeSingleQuoted(iw, src_path) catch return decline("out_of_memory");
    iw.writeAll(" WHERE ") catch return decline("out_of_memory");
    if (ins.where != null) {
        iw.writeByte('(') catch return decline("out_of_memory");
        writeExpr(iw, ins.where, .{ .strip_table = false }, guard) catch return decline("unsupported_syntax");
        iw.writeAll(") AND ") catch return decline("out_of_memory");
    }
    writeIdent(iw, lead_col, false) catch return decline("out_of_memory");
    iw.writeAll(" IN (SELECT DISTINCT ") catch return decline("out_of_memory");
    writeIdent(iw, lead_col, false) catch return decline("out_of_memory");
    iw.writeAll(" FROM __zpq_lead)") catch return decline("out_of_memory");

    var final_sql: std.ArrayList(u8) = .empty;
    const fw = aw(arena, &final_sql);
    fw.print("WITH {s}", .{lead_cte.items}) catch return decline("out_of_memory");
    if (env_opt) |env| {
        if (env.cte_name) |cname| {
            fw.writeAll(", ") catch return decline("out_of_memory");
            writeIdent(fw, cname, false) catch return decline("out_of_memory");
            fw.print(" AS ({s}) SELECT ", .{inner_sel.items}) catch return decline("out_of_memory");
            writeResultColumns(fw, os.result_columns, .{}, guard) catch return decline("unsupported_syntax");
            fw.writeAll(" FROM ") catch return decline("out_of_memory");
            writeIdent(fw, cname, false) catch return decline("out_of_memory");
            if (env.sub_alias) |al| {
                fw.writeAll(" AS ") catch return decline("out_of_memory");
                writeIdent(fw, al, false) catch return decline("out_of_memory");
            }
        } else {
            fw.writeAll(" SELECT ") catch return decline("out_of_memory");
            writeResultColumns(fw, os.result_columns, .{}, guard) catch return decline("unsupported_syntax");
            fw.print(" FROM ({s})", .{inner_sel.items}) catch return decline("out_of_memory");
            if (env.sub_alias) |al| {
                fw.writeAll(" AS ") catch return decline("out_of_memory");
                writeIdent(fw, al, false) catch return decline("out_of_memory");
            }
        }
        writeTail(fw, os, .{}, guard) catch return decline("unsupported_syntax");
    } else {
        fw.print(" {s}", .{inner_sel.items}) catch return decline("out_of_memory");
        writeTail(fw, os, .{}, guard) catch return decline("unsupported_syntax");
    }

    return .{
        .rule = .window_order_prefix_bound,
        .reason = "bounded_window_input_by_leading_order_prefix",
        .action = .{ .rewritten_sql = .{ .sql = final_sql.items, .preserve_required_i64 = false } },
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn testTableMeta(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !?TableMeta {
    return .{
        .num_rows = 100_000,
        .cols = &.{
            .{ .name = "k_nn", .kind = .int, .non_null = true, .has_minmax = true, .min_i64 = 0, .max_i64 = 999 },
            .{ .name = "k_null", .kind = .int, .non_null = false, .has_minmax = true, .min_i64 = 0, .max_i64 = 999 },
            .{ .name = "x_col", .kind = .int, .non_null = true, .has_minmax = true, .min_i64 = 0, .max_i64 = 100 },
            .{ .name = "v_small", .kind = .int, .non_null = true, .has_minmax = true, .min_i64 = -100, .max_i64 = 100 },
            .{
                .name = "v_huge",
                .kind = .int,
                .non_null = true,
                .has_minmax = true,
                .min_i64 = 0,
                .max_i64 = 1_000_000_000_000_000_000,
            },
            .{ .name = "v_flt", .kind = .float, .non_null = false },
            .{ .name = "zero_denom", .kind = .int, .non_null = true, .has_minmax = true, .min_i64 = 0, .max_i64 = 1 },
        },
    };
}

test "hasStageSyntax skips single-stage queries and quoted keywords without allocation" {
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

test "stage_plan admits and declines all four R2 rules and preserves guards" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var ctx: u8 = 0;
    const prov: SchemaProvider = .{ .ctx = &ctx, .table_meta = testTableMeta };

    // Rule 1 positive & negative
    const r1_ok = analyze(
        a,
        "SELECT rn, k_nn FROM (SELECT k_nn, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') s WHERE k_nn = 7",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, r1_ok.rule.?);
    const r1_flt = analyze(
        a,
        "SELECT rn, k_nn FROM (SELECT k_nn, 100 // zero_denom AS q, " ++
            "row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn FROM 't.parquet') s WHERE k_nn = 7",
        prov,
        .{},
    );
    try T.expect(r1_flt.rule == null);
    try T.expectEqualStrings("inner_expr_may_fault", r1_flt.reason);

    // Rule 2 positive + float-SUM guard
    const r2_ok = analyze(
        a,
        "SELECT t_tag, COUNT(*) AS n, SUM(val_i) AS si FROM " ++
            "(SELECT 'a' AS t_tag, x_col AS val_i FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS t_tag, x_col AS val_i FROM 'b.parquet') u GROUP BY t_tag",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, r2_ok.rule.?);
    try T.expect(r2_ok.action.?.rewritten_sql.preserve_required_i64);
    const r2_flt = analyze(
        a,
        "SELECT t_tag, SUM(val_f) AS sf FROM " ++
            "(SELECT 'a' AS t_tag, v_flt AS val_f FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS t_tag, v_flt AS val_f FROM 'b.parquet') u GROUP BY t_tag",
        prov,
        .{},
    );
    try T.expect(r2_flt.rule == null);
    try T.expectEqualStrings("non_canonical_float_sum_risk", r2_flt.reason);

    // Rule 3 positives, float/overflow/D23/suffix/nullability controls
    const r3_part = analyze(
        a,
        "SELECT k_nn, x_col, SUM(v_small) OVER (PARTITION BY k_nn ORDER BY x_col) AS rs " ++
            "FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_order_prefix_bound, r3_part.rule.?);
    const r3_lag = analyze(
        a,
        "SELECT k_nn, x_col, LAG(v_small) OVER (ORDER BY k_nn DESC) AS p " ++
            "FROM 't.parquet' ORDER BY k_nn DESC LIMIT 10 OFFSET 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_order_prefix_bound, r3_lag.rule.?);
    try T.expect(std.mem.indexOf(u8, r3_lag.action.?.rewritten_sql.sql, "LIMIT 15") != null);
    try T.expectEqualStrings("nullable_leading_order_key", analyze(
        a,
        "SELECT k_null, LAG(x_col) OVER (ORDER BY k_null) AS p FROM 't.parquet' ORDER BY k_null LIMIT 10",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("incompatible_window_partition", analyze(
        a,
        "SELECT k_nn, ROW_NUMBER() OVER (PARTITION BY x_col ORDER BY k_nn) AS rn " ++
            "FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("suffix_dependent_unpartitioned_window", analyze(
        a,
        "SELECT k_nn, LEAD(x_col) OVER (ORDER BY k_nn) AS nx FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("window_sum_overflow_or_type_risk", analyze(
        a,
        "SELECT k_nn, SUM(v_huge) OVER (PARTITION BY k_nn) AS s FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("float_payload_join_unsupported", analyze(
        a,
        "SELECT k_nn, v_flt, LAG(x_col) OVER (ORDER BY k_nn) AS p FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).reason);
    // D23 float SUM must decline (reaches normal window engine -> WindowFloatAggregate exit 1).
    try T.expect(analyze(
        a,
        "SELECT k_nn, SUM(v_flt) OVER (PARTITION BY k_nn ORDER BY x_col) AS sf " ++
            "FROM 't.parquet' ORDER BY k_nn LIMIT 10",
        prov,
        .{},
    ).rule == null);

    // Rule 4 positive & adversarial controls (including HAVING COUNT(*) > N)
    const r4_ok = analyze(
        a,
        "SELECT COUNT(*) AS n, bkt AS bucket_out FROM " ++
            "(SELECT NTILE(100) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s GROUP BY bkt ORDER BY bucket_out",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.count_only_single_partition_ntile, r4_ok.rule.?);
    const r4_having = analyze(
        a,
        "WITH w AS (SELECT NTILE(64) OVER (ORDER BY k_nn) AS tile_b FROM 't.parquet' WHERE x_col < 35) " ++
            "SELECT tile_b AS bkt_out, COUNT(*) AS cnt_out FROM w WHERE tile_b <= 40 " ++
            "GROUP BY tile_b HAVING COUNT(*) > 5000 ORDER BY bkt_out DESC LIMIT 15 OFFSET 5",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.count_only_single_partition_ntile, r4_having.rule.?);
    const r4_suf = r4_having.action.?.ntile_cardinality.outer_sql_suffix;
    try T.expect(std.mem.indexOf(u8, r4_suf, "LIMIT 15 OFFSET 5") != null);
    try T.expectEqualStrings("fault_suppression_risk", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM (SELECT NTILE(10) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s " ++
            "GROUP BY bkt HAVING COUNT(*) / 0 > 1",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("partitioned_ntile_unsupported", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM " ++
            "(SELECT NTILE(10) OVER (PARTITION BY k_nn ORDER BY x_col) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("row_observing_aggregate", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n, SUM(x_col) AS sx FROM " ++
            "(SELECT x_col, NTILE(10) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("post_ntile_non_bucket_filter", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM " ++
            "(SELECT x_col, NTILE(10) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s WHERE x_col > 5 GROUP BY bkt",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("invalid_ntile_bucket_arg", analyze(
        a,
        "SELECT bkt, COUNT(*) AS n FROM " ++
            "(SELECT NTILE(0) OVER (ORDER BY k_nn) AS bkt FROM 't.parquet') s GROUP BY bkt",
        prov,
        .{},
    ).reason);

    // Additional Rule 1 & Rule 2 CTE / guard regressions
    const r1_cte = analyze(
        a,
        "WITH w AS (SELECT k_nn AS org, row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn " ++
            "FROM 't.parquet') SELECT rn, org FROM w WHERE org = 7",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.window_partition_constant_predicate_pushdown, r1_cte.rule.?);
    try T.expectEqualStrings("outer_has_grouping_or_distinct", analyze(
        a,
        "SELECT DISTINCT k_nn, rn FROM (SELECT k_nn, " ++
            "row_number() OVER (PARTITION BY k_nn ORDER BY x_col) AS rn FROM 't.parquet') s WHERE k_nn = 7",
        prov,
        .{},
    ).reason);
    const r2_cte = analyze(
        a,
        "WITH u AS (SELECT 1 AS tag, x_col AS v FROM 'a.parquet' UNION ALL " ++
            "SELECT 2 AS tag, x_col AS v FROM 'b.parquet' WHERE 1 = 0) " ++
            "SELECT tag, COUNT(*) AS n, SUM(v) AS sv FROM u GROUP BY tag",
        prov,
        .{},
    );
    try T.expectEqual(RuleKind.disjoint_tagged_union_partial_agg, r2_cte.rule.?);
    try T.expectEqualStrings("duplicate_branch_tags", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT 'a' AS tag FROM 'a.parquet' UNION ALL SELECT 'a' AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("null_branch_tag", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT NULL AS tag FROM 'a.parquet' UNION ALL SELECT 'b' AS tag FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
    try T.expectEqualStrings("fault_order_or_suppression_risk", analyze(
        a,
        "SELECT tag, COUNT(*) AS n FROM " ++
            "(SELECT 'a' AS tag, 100 // zero_denom AS v FROM 'a.parquet' UNION ALL " ++
            "SELECT 'b' AS tag, x_col AS v FROM 'b.parquet') u GROUP BY tag",
        prov,
        .{},
    ).reason);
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
