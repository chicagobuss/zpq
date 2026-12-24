const std = @import("std");
const c = @import("liteparser_c");
const ast = @import("ast.zig");
const syntax = @import("syntax.zig");
const Lower = @import("sql_lower.zig").Lower;
const parser = @import("parser.zig");
const parse_admit = @import("parse_admit.zig");
const stack_guard = @import("../stack_guard.zig");
const limits = @import("../limits.zig");
const literals = @import("sql_literals.zig");
const sql_join = @import("sql_join.zig");
const sql_setops = @import("sql_setops.zig");
const sql_names = @import("sql_names.zig");
const sql_values = @import("sql_values.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const remote_url = @import("../remote_url.zig");
const KeyDomain = @import("../join/lookup.zig").KeyDomain;

// CLI machine diagnostics use the same parser messages without mixing prose into JSON stderr.
pub threadlocal var diagnostic_fn: ?*const fn ([]const u8) void = null;
/// Never inlined: its buffers would be in the frame of every function that reports, and some of those nest.
pub noinline fn diagnosticPrint(comptime fmt: []const u8, args: anytype) void {
    if (sql_values.written.len == 0) {
        remote_url.redactPrintTo(diagnostic_fn, fmt, args);
        return;
    }
    var buffer: [8192]u8 = undefined;
    var shown: [8192]u8 = undefined;
    var fw: std.Io.Writer = .fixed(&buffer);
    fw.print(fmt, args) catch {
        remote_url.redactPrintTo(diagnostic_fn, fmt, args);
        return;
    };
    const step = sql_values.asWritten(&shown, fw.buffered());
    remote_url.redactEmit(diagnostic_fn, step);
}

pub const parse_stack = parse_admit.parse_stack;

comptime {
    // The text passes count nesting to the depth the parser's own stack reaches.
    std.debug.assert(sql_setops.max_nesting == c.LP_PARSER_STACK_LIMIT);
}

pub const Admit = parse_admit.Admit;

fn emitDiagnostic(text: []const u8) void {
    diagnosticPrint("{s}", .{text});
}

/// The one way into the C parser. Delegates admission checks to `parse_admit.parseAll` with `diagnosticPrint`.
pub fn parseAll(
    sql: [*:0]const u8,
    lp_arena: *c.arena_t,
    error_msg: *[*c]const u8,
    admit: ?Admit,
) error{ QueryTooDeep, ExceededMemoryBudget, OutOfMemory }![*c]c.LpNodeList {
    return parse_admit.parseAll(sql, lp_arena, error_msg, admit, emitDiagnostic, 0);
}

/// A walk the thread's stack cannot follow deeper (`stack_guard.Guard`), refused by name.
pub fn stackRefusal() error{QueryTooDeep} {
    diagnosticPrint("sql: the query nests deeper than this thread's stack can follow\n", .{});
    return error.QueryTooDeep;
}

/// A walk's depth counter ran out: the query nests as deep as the parser's own stack allows, and no deeper.
fn nestingRefusal() error{QueryTooDeep} {
    diagnosticPrint("sql: the query nests deeper than zpq reads ({d} levels of parentheses, calls and subqueries)\n", .{c.LP_PARSER_STACK_LIMIT});
    return error.QueryTooDeep;
}

pub const ParsedQuery = struct {
    syntax: ?*const syntax.Query = null,
    syntax_arena: ?*std.heap.ArenaAllocator = null,
    table_name: []const u8,
    is_aggregate: bool,
    select_str: ?[]const u8,
    aggregate_str: ?[]const u8,
    filter_str: ?[]const u8,
    group_by_str: ?[]const u8 = null,
    /// The result columns, expression and alias apart, for GROUP BY output binding.
    select_cols: []const ast.SelectColumn = &.{},
    /// ORDER BY / LIMIT / OFFSET of an aggregate query, applied to its result rows.
    result_order: ast.ResultOrder = .{},
    /// Holds `result_order.having`.
    having_arena: ?*std.heap.ArenaAllocator = null,

    pub fn deinit(self: ParsedQuery, allocator: std.mem.Allocator) void {
        if (self.syntax_arena) |owner| {
            owner.deinit();
            allocator.destroy(owner);
        }
        freeResultOrder(allocator, self.result_order);
        if (self.having_arena) |ha| {
            ha.deinit();
            allocator.destroy(ha);
        }
        allocator.free(self.table_name);
        if (self.select_str) |s| allocator.free(s);
        if (self.aggregate_str) |a| allocator.free(a);
        if (self.filter_str) |f| allocator.free(f);
        if (self.group_by_str) |g| allocator.free(g);
        freeSelectCols(allocator, self.select_cols);
    }
};

fn freeResultOrder(allocator: std.mem.Allocator, order: ast.ResultOrder) void {
    allocator.free(order.keys);
    for (order.rows) |k| allocator.free(k.expr);
    allocator.free(order.rows);
    freeSelectCols(allocator, order.hidden);
}

fn freeSelectItems(allocator: std.mem.Allocator, cols: []const ast.SelectColumn) void {
    for (cols) |col| {
        allocator.free(col.expr);
        if (col.alias) |a| allocator.free(a);
    }
}

fn freeSelectCols(allocator: std.mem.Allocator, cols: []const ast.SelectColumn) void {
    freeSelectItems(allocator, cols);
    allocator.free(cols);
}

pub fn stripQuotes(name: []const u8) []const u8 {
    if (name.len >= 2 and ((name[0] == '\'' and name[name.len - 1] == '\'') or (name[0] == '"' and name[name.len - 1] == '"'))) {
        return name[1 .. name.len - 1];
    }
    return name;
}

/// What an expression subtree contains. Drives both routing (aggregate →
/// `--aggregate`) and rejection (window → not supported). Collected in a
/// single walk so we never traverse twice.
pub const ExprInfo = struct {
    has_agg: bool = false,
    has_window: bool = false,
    /// A column reference that is NOT inside an aggregate call. Mixing one of
    /// these with an aggregate in the SELECT list is implicit GROUP BY.
    has_bare_col: bool = false,
    /// `count(DISTINCT x)` — distinct on the function node itself.
    has_func_distinct: bool = false,
    /// EXISTS / scalar subquery / IN (SELECT ...).
    has_subquery: bool = false,
    fn merge(self: *ExprInfo, o: ExprInfo) void {
        self.has_agg = self.has_agg or o.has_agg;
        self.has_window = self.has_window or o.has_window;
        self.has_bare_col = self.has_bare_col or o.has_bare_col;
        self.has_func_distinct = self.has_func_distinct or o.has_func_distinct;
        self.has_subquery = self.has_subquery or o.has_subquery;
    }
};

/// `QueryTooDeep` when the operands off the spine nest past what the thread's stack can follow.
pub fn analyzeExpr(root: *const c.LpNode) error{QueryTooDeep}!ExprInfo {
    return analyzeFrom(root, .start());
}

/// DISTINCT on an aggregate other than COUNT. `count(DISTINCT x)` stays. Shipping `classifyQuery` raises this.
pub fn refuseFuncDistinct(node: *const c.LpNode) error{ QueryTooDeep, DistinctNotSupported }!void {
    if ((try analyzeExpr(node)).has_func_distinct) {
        diagnosticPrint("sql: DISTINCT inside a function is not supported yet\n", .{});
        return error.DistinctNotSupported;
    }
}

fn analyzeFrom(root: *const c.LpNode, guard: stack_guard.Guard) error{QueryTooDeep}!ExprInfo {
    if (!guard.ok()) return stackRefusal();
    var info: ExprInfo = .{};
    // A chain is as long as the query writes it (`a OR b OR ...`, `1 + 1 + ...`, `x COLLATE c COLLATE c ...`), and the
    // parser builds it without growing its own stack: follow the operand a chain continues through in this loop, so the
    // recursion goes only as deep as the other operands nest, which the parser's stack does bound.
    var node = root;
    while (true) switch (node.kind) {
        c.LP_EXPR_FUNCTION => {
            var is_agg = false;
            var is_count = false;
            if (node.u.function.name) |nm| {
                const name = std.mem.span(nm);
                if (std.ascii.eqlIgnoreCase(name, "count")) {
                    is_agg = true;
                    is_count = true;
                } else if (parser.isSqlAggName(name)) is_agg = true;
            }
            if (is_agg) info.has_agg = true;
            if (node.u.function.over != null) info.has_window = true; // `f() OVER (...)`
            if (node.u.function.distinct != 0) {
                if (!is_count) info.has_func_distinct = true; // `sum(DISTINCT x)`
            }
            var child: ExprInfo = .{};
            var i: usize = 0;
            while (i < @as(usize, @intCast(node.u.function.args.count))) : (i += 1) {
                if (node.u.function.args.items[i]) |arg| child.merge(try analyzeFrom(arg, guard));
            }
            if (node.u.function.filter) |flt| child.merge(try analyzeFrom(flt, guard));
            // Column refs inside an aggregate are aggregated, not "bare" —
            // so `sum(a)` is pure-agg, while `sum(a) + b` keeps b's bare flag.
            if (is_agg) child.has_bare_col = false;
            info.merge(child);
            return info;
        },
        c.LP_EXPR_BINARY_OP => {
            if (node.u.binary.right) |r| info.merge(try analyzeFrom(r, guard));
            node = node.u.binary.left orelse return info;
        },
        c.LP_EXPR_UNARY_OP => node = node.u.unary.operand orelse return info,
        c.LP_EXPR_CAST => node = node.u.cast.expr orelse return info,
        c.LP_EXPR_COLLATE => node = node.u.collate.expr orelse return info,
        c.LP_EXPR_BETWEEN => {
            if (node.u.between.low) |lo| info.merge(try analyzeFrom(lo, guard));
            if (node.u.between.high) |hi| info.merge(try analyzeFrom(hi, guard));
            node = node.u.between.expr orelse return info;
        },
        c.LP_EXPR_IN => {
            if (node.u.in.select != null) info.has_subquery = true; // IN (SELECT ...)
            var i: usize = 0;
            while (i < @as(usize, @intCast(node.u.in.values.count))) : (i += 1) {
                if (node.u.in.values.items[i]) |v| info.merge(try analyzeFrom(v, guard));
            }
            node = node.u.in.expr orelse return info;
        },
        c.LP_EXPR_COLUMN_REF => {
            info.has_bare_col = true;
            return info;
        },
        c.LP_EXPR_EXISTS, c.LP_EXPR_SUBQUERY => {
            info.has_subquery = true;
            return info;
        },
        c.LP_EXPR_CASE => {
            if (node.u.case_.operand) |op| info.merge(try analyzeFrom(op, guard));
            var i: usize = 0;
            while (i < @as(usize, @intCast(node.u.case_.when_exprs.count))) : (i += 1) {
                if (node.u.case_.when_exprs.items[i]) |w| info.merge(try analyzeFrom(w, guard));
            }
            if (node.u.case_.else_expr) |e| info.merge(try analyzeFrom(e, guard));
            return info;
        },
        c.LP_RESULT_COLUMN => node = node.u.result_column.expr orelse return info,
        else => return info,
    };
}

/// Whether a `SELECT DISTINCT` statement may be rewritten as `GROUP BY` over its select items: refuses GROUP BY or
/// HAVING, `*`, and aggregates, windows or subqueries. Shipping `distinctAsGroupBy` and the rebuild both call this.
pub fn checkDistinct(sel: anytype) error{ SqlParseError, QueryTooDeep, DistinctNotSupported }!void {
    if (sel.distinct == 0) return;
    if (sel.group_by.count != 0 or sel.having != null) {
        diagnosticPrint("sql: DISTINCT with GROUP BY or HAVING is not supported yet\n", .{});
        return error.DistinctNotSupported;
    }
    for (0..@intCast(sel.result_columns.count)) |i| {
        const expr = selectExpr(sel, i) orelse return error.SqlParseError;
        if (expr.kind == c.LP_EXPR_STAR) {
            diagnosticPrint("sql: SELECT DISTINCT * is not supported yet (name the columns)\n", .{});
            return error.DistinctNotSupported;
        }
        const info = try analyzeExpr(expr);
        if (info.has_agg or info.has_window or info.has_subquery) {
            diagnosticPrint("sql: DISTINCT over an aggregate, window or subquery is not supported yet\n", .{});
            return error.DistinctNotSupported;
        }
    }
}

/// `SELECT DISTINCT a, b` is `SELECT a, b ... GROUP BY a, b` with no aggregate: the groups are the distinct rows, and
/// NULLs fall in one group as DISTINCT puts them. With an aggregate, a star, a GROUP BY or a HAVING the rewrite would
/// be another query, so those stay refused by name.
fn distinctAsGroupBy(root: *c.LpNode, lp_arena: *c.arena_t) !void {
    const sel = &root.*.u.select;
    if (sel.distinct == 0) return;
    try checkDistinct(sel.*);
    for (0..@intCast(sel.result_columns.count)) |i| {
        const expr = selectExpr(sel.*, i) orelse return error.SqlParseError;
        try pushGroupTerm(sel, lp_arena, expr);
    }
    sel.distinct = 0;
}

const JoinRows = enum { none, ordered_groups, direct };

/// A join's plain rows: unordered rows (and `.direct` retries for FLOAT/DOUBLE ordered rows) stream directly through
/// the projection path, while ordered rows keep `rowsAsGroups` so `join_topk` applies. `SELECT *` and unaliased
/// computed expressions keep `JoinRowsShape` (their DuckDB names need the pre-rewrite qualifiers).
fn rowsAsGroups(root: *c.LpNode, lp_arena: *c.arena_t, mode: JoinRows) !bool {
    if (mode == .none) return false;
    const sel = &root.*.u.select;
    if (sel.group_by.count != 0 or sel.having != null) return false;
    const n: usize = @intCast(sel.result_columns.count);
    for (0..n) |i| {
        const expr = selectExpr(sel.*, i) orelse return error.SqlParseError;
        if ((try analyzeExpr(expr)).has_agg) return false;
    }
    for (0..n) |i| {
        const rc = sel.result_columns.items[i] orelse return error.SqlParseError;
        const expr = selectExpr(sel.*, i) orelse return error.SqlParseError;
        const aliased = rc.*.kind == c.LP_RESULT_COLUMN and rc.*.u.result_column.alias != null;
        if (expr.kind == c.LP_EXPR_STAR or (expr.kind != c.LP_EXPR_COLUMN_REF and !aliased)) return error.JoinRowsShape;
    }
    if (sel.order_by.count == 0 or mode == .direct) return false;
    for (0..n) |i| {
        const expr = selectExpr(sel.*, i) orelse return error.SqlParseError;
        try pushGroupTerm(sel, lp_arena, expr);
    }
    for (0..@intCast(sel.order_by.count)) |t| {
        const term = sel.order_by.items[t] orelse continue;
        const expr: *c.LpNode = term.*.u.order_term.expr orelse continue;
        // A position or a SELECT alias is that item, already a key.
        if (expr.kind == c.LP_EXPR_LITERAL_INT) continue;
        if (mayBeAlias(expr)) {
            const name = std.mem.span(expr.u.column_ref.column);
            const is_alias = for (0..n) |i| {
                const rc = sel.result_columns.items[i] orelse continue;
                if (rc.*.kind != c.LP_RESULT_COLUMN) continue;
                const alias = rc.*.u.result_column.alias orelse continue;
                if (aliasIs(std.mem.span(alias), name)) break true;
            } else false;
            if (is_alias) continue;
        }
        try pushGroupTerm(sel, lp_arena, expr);
    }
    c.lp_list_push(lp_arena, &sel.order_by, try orderByCount(lp_arena));
    return true;
}

/// The grammar's own `ORDER BY count(*)` term, taken from a statement parsed for it.
fn orderByCount(lp_arena: *c.arena_t) !*c.LpNode {
    var msg: [*c]const u8 = null;
    const stmts = c.lp_parse_all("SELECT 1 FROM t ORDER BY count(*)", lp_arena, &msg);
    if (stmts == null or stmts.*.count != 1) return error.SqlParseError;
    const counted = stmts.*.items[0] orelse return error.SqlParseError;
    if (counted.*.u.select.order_by.count != 1) return error.SqlParseError;
    return counted.*.u.select.order_by.items[0] orelse error.SqlParseError;
}

/// Whether two unparsed expressions are written alike: names and keywords without regard to case, but the contents
/// of a string literal byte for byte (`'a'` and `'A'` are two values).
fn sameExprText(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    var in_string = false;
    for (a, b) |x, y| {
        if (x == '\'') in_string = !in_string;
        if (if (in_string) x != y else std.ascii.toLower(x) != std.ascii.toLower(y)) return false;
    }
    return true;
}

/// Add `expr` to GROUP BY once: a column or expression written alike is the same term.
fn pushGroupTerm(sel: anytype, lp_arena: *c.arena_t, expr: *c.LpNode) !void {
    const text_c = c.lp_ast_to_sql(expr, lp_arena);
    if (text_c == null) return error.UnparseError;
    const text = std.mem.span(text_c);
    for (0..@intCast(sel.group_by.count)) |g| {
        const term = sel.group_by.items[g] orelse continue;
        if (sameColumnRef(expr, term) orelse blk: {
            const other = c.lp_ast_to_sql(term, lp_arena);
            break :blk other != null and sameExprText(text, std.mem.span(other));
        }) return;
    }
    c.lp_list_push(lp_arena, &sel.group_by, expr);
}

/// An expression of literals alone (`1`, `-5`, `2 * 3`, `CAST('x' AS date)`): one value, whatever the rows. A chain
/// (`1 + 2 + ...`) is followed in the loop; only the right operand of an operator, which the parser's stack bounds, recurses.
fn constantOnly(root: *const c.LpNode) bool {
    var node = root;
    while (true) switch (node.kind) {
        c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_NULL, c.LP_EXPR_LITERAL_BOOL => return true,
        c.LP_EXPR_UNARY_OP => node = node.u.unary.operand orelse return false,
        c.LP_EXPR_CAST => node = node.u.cast.expr orelse return false,
        c.LP_EXPR_BINARY_OP => {
            if (!constantOnly(node.u.binary.right orelse return false)) return false;
            node = node.u.binary.left orelse return false;
        },
        else => return false,
    };
}

/// `GROUP BY ALL` groups by every SELECT item that is no aggregate (DuckDB). `sql_literals` spelled it as the one name
/// `marker`, chosen not to occur in the query, which this swaps for those items. A constant is no grouping key of its
/// own: with other keys it joins them (it cannot split a group), and with none the query has no grouping at all, so
/// the aggregates form one group and a query of constants alone keeps one row per input row, as in DuckDB.
fn groupByAll(root: *c.LpNode, lp_arena: *c.arena_t, marker: []const u8) !void {
    const sel = &root.*.u.select;
    if (sel.group_by_all != 0) {
        sel.group_by_all = 0;
    } else {
        if (sel.group_by.count != 1) return;
        const term = sel.group_by.items[0] orelse return;
        if (term.*.kind != c.LP_EXPR_COLUMN_REF or term.*.u.column_ref.table != null or term.*.u.column_ref.column == null) return;
        if (term.*.u.column_ref.quoted != 0 or !std.mem.eql(u8, std.mem.span(term.*.u.column_ref.column), marker)) return;
    }
    sel.group_by.count = 0;
    var any_key = false;
    var any_agg = false;
    var i: usize = 0;
    while (i < @as(usize, @intCast(sel.result_columns.count))) : (i += 1) {
        const expr = selectExpr(sel.*, i) orelse return error.SqlParseError;
        if (expr.kind == c.LP_EXPR_STAR) {
            diagnosticPrint("sql: GROUP BY ALL with SELECT * is not supported yet (name the columns)\n", .{});
            return error.ColumnMustBeGrouped;
        }
        const info = try analyzeExpr(expr);
        if (info.has_agg or info.has_window or info.has_subquery) {
            any_agg = any_agg or info.has_agg;
            continue;
        }
        any_key = any_key or !constantOnly(expr);
        try pushGroupTerm(sel, lp_arena, expr);
    }
    if (any_key or sel.group_by.count == 0) return;
    // Only constants: no grouping at all.
    sel.group_by.count = 0;
    if (any_agg) {
        diagnosticPrint("sql: GROUP BY ALL with a constant beside an aggregate is not supported yet\n", .{});
        return error.MixedSelectNotSupported;
    }
}

/// Reject SELECT clauses zpq doesn't implement with a clear, named error
/// instead of silently ignoring them and returning a confidently wrong
/// answer. These are outside the bounded streaming SQL surface, not
/// forbidden forever, so the messages say "not yet".
fn rejectUnsupportedClauses(sel: anytype) !void {
    if (sel.distinct != 0) {
        diagnosticPrint("sql: DISTINCT is not supported yet\n", .{});
        return error.DistinctNotSupported;
    }
    // GROUP BY and HAVING are supported.
    // ORDER BY / LIMIT / OFFSET are resolved against the result columns in `resultOrder`.
    if (sel.window_defs.count > 0) {
        diagnosticPrint("sql: window functions are not supported yet\n", .{});
        return error.WindowNotSupported;
    }
    if (sel.with != null) {
        diagnosticPrint("sql: WITH / CTE is not supported yet\n", .{});
        return error.CteNotSupported;
    }
}

/// Column references reach the flag parsers (and `metadata.resolveColumn`) spelled as the flag forms would spell
/// them: bare `a.b`, which binds a top-level column so named before the path, or the quoted path `"a"."b"`, which
/// binds the path only. A path with any quoted segment is quoted whole, as the flag forms have no mixed spelling and
/// SQL means the same path either way.
fn quoteWholePaths(root: *c.LpNode) !void {
    const Visit = struct {
        fn enter(_: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            if (node.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
            const ref = &node.*.u.column_ref;
            if (ref.quoted & ~was_qualified == 0) return 0;
            if (ref.schema != null) ref.quoted |= c.LP_QUOTED_SCHEMA;
            if (ref.table != null) ref.quoted |= c.LP_QUOTED_TABLE;
            ref.quoted |= c.LP_QUOTED_COLUMN;
            return 0;
        }
    };
    var visitor: c.LpVisitor = .{ .user_data = null, .enter = Visit.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
}

/// What a single-table query's columns may be qualified with: the table's alias, else the file's own name (`t.g` for
/// `FROM 'dir/t.parquet'`, as DuckDB names a file it reads).
fn tableQualifier(path: []const u8, alias: ?[]const u8) []const u8 {
    if (alias) |a| return a;
    const base = std.fs.path.basename(path);
    return if (std.mem.lastIndexOfScalar(u8, base, '.')) |dot| base[0..dot] else base;
}

/// Set on an ORDER BY term written `t.g`, `t` the query's one table, before `dropTableQualifier` makes it `g` (a bit
/// of `quoted` the grammar and the unparser leave alone). A bare ORDER BY name is a SELECT alias first, and `t.g` is
/// the column `g`, never an alias `g`: the mark keeps the two apart until the term is resolved (`orderName`).
const was_qualified: c_uint = 1 << 8;

fn markQualifiedOrder(root: *c.LpNode, qualifier: []const u8) void {
    const sel = &root.u.select;
    for (0..@intCast(sel.order_by.count)) |i| {
        const term = sel.order_by.items[i] orelse continue;
        const e: *c.LpNode = term.*.u.order_term.expr orelse continue;
        if (e.kind != c.LP_EXPR_COLUMN_REF or e.u.column_ref.schema != null) continue;
        const table = e.u.column_ref.table orelse continue;
        if (std.ascii.eqlIgnoreCase(std.mem.span(table), qualifier)) e.u.column_ref.quoted |= was_qualified;
    }
}

/// Whether `expr` is a bare name a SELECT alias may answer to: an unqualified column reference, as it was written.
pub fn mayBeAlias(expr: *const c.LpNode) bool {
    return expr.kind == c.LP_EXPR_COLUMN_REF and expr.u.column_ref.schema == null and expr.u.column_ref.table == null and
        expr.u.column_ref.quoted & was_qualified == 0;
}

/// `mayBeAlias`, for the place that resolves the term: the mark is spent, and the reference is as any other from here.
fn orderName(expr: *c.LpNode) bool {
    const bare = mayBeAlias(expr);
    if (expr.kind == c.LP_EXPR_COLUMN_REF) expr.u.column_ref.quoted &= ~was_qualified;
    return bare;
}

/// A column written `t.g` where `t` names the query's one table is the column `g`: drop the qualifier everywhere, so the
/// rest of the frontend sees what it always has. A qualifier that names nothing here stays (a nested column's path), as
/// does a schema-qualified name. Whether it dropped any.
fn dropTableQualifier(root: *c.LpNode, qualifier: []const u8) !bool {
    const State = struct { qualifier: []const u8, dropped: bool = false };
    const Visit = struct {
        fn enter(data: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const state: *State = @ptrCast(@alignCast(data.*.user_data));
            if (node.*.kind == c.LP_EXPR_COLUMN_REF) {
                const ref = &node.*.u.column_ref;
                const table = ref.table orelse return 0;
                if (ref.schema != null or ref.column == null) return 0;
                if (!std.ascii.eqlIgnoreCase(std.mem.span(table), state.qualifier)) return 0;
                ref.table = null;
                ref.quoted &= ~@as(@TypeOf(ref.quoted), c.LP_QUOTED_TABLE);
                state.dropped = true;
            } else if (node.*.kind == c.LP_EXPR_STAR) {
                const star = &node.*.u.star;
                const table = star.table orelse return 0;
                if (std.ascii.eqlIgnoreCase(std.mem.span(table), state.qualifier)) {
                    star.table = null;
                    state.dropped = true;
                }
            }
            return 0;
        }
    };
    var state: State = .{ .qualifier = qualifier };
    var visitor: c.LpVisitor = .{ .user_data = @ptrCast(&state), .enter = Visit.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    return state.dropped;
}

/// Refuse a predicate in a FILTER or a CASE condition whose value side reads a column (`s = t`, `s IN ('a', t)`,
/// `x BETWEEN 1 AND y`), and in WHERE such a LIKE, IN or BETWEEN: the filter grammar compares a column with literals
/// only, and before this a value-side identifier, a column or a misspelt one, could bind as literal text and match
/// incorrect rows. WHERE's own comparisons of two expressions lower as such (`syntax.Predicate.expr_compare`).
fn rejectColumnComparisons(root: *c.LpNode, where_expressions: bool) error{ BadValue, OutOfMemory }!void {
    const Visit = struct {
        found: ?*c.LpNode = null,
        /// Walking WHERE: a comparison (=, <>, <, <=, >, >=) may read columns on both sides.
        where: bool = false,

        failed: bool = false,

        fn readsColumn(outer: *@This(), node: ?*c.LpNode) bool {
            const n = node orelse return false;
            const Find = struct {
                hit: bool = false,
                fn enter(v: [*c]c.LpVisitor, x: [*c]c.LpNode) callconv(.c) c_int {
                    if (x.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
                    const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
                    self.hit = true;
                    return 2;
                }
            };
            var find: Find = .{};
            var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
            if (c.lp_ast_walk(n, &visitor) != 0) outer.failed = true;
            return find.hit;
        }

        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const bad = switch (node.*.kind) {
                c.LP_EXPR_BINARY_OP => switch (node.*.u.binary.op) {
                    c.LP_OP_EQ,
                    c.LP_OP_NE,
                    c.LP_OP_LT,
                    c.LP_OP_LE,
                    c.LP_OP_GT,
                    c.LP_OP_GE,
                    => !self.where and self.readsColumn(node.*.u.binary.right),
                    c.LP_OP_LIKE,
                    c.LP_OP_ILIKE,
                    c.LP_OP_GLOB,
                    c.LP_OP_IS,
                    c.LP_OP_ISNOT,
                    => self.readsColumn(node.*.u.binary.right) or self.readsColumn(node.*.u.binary.escape),
                    else => false,
                },
                c.LP_EXPR_BETWEEN => !self.where and (self.readsColumn(node.*.u.between.low) or self.readsColumn(node.*.u.between.high)),
                c.LP_EXPR_IN => !self.where and for (0..@intCast(node.*.u.in.values.count)) |i| {
                    if (self.readsColumn(node.*.u.in.values.items[i])) break true;
                } else false,
                else => false,
            };
            if (!bad) return 0;
            self.found = node;
            return 2;
        }
    };
    var state: Visit = .{ .where = where_expressions };
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
    if (root.u.select.where) |w| if (c.lp_ast_walk(w, &visitor) != 0) return error.OutOfMemory;
    state.where = false;
    var i: usize = 0;
    while (state.found == null and i < @as(usize, @intCast(root.*.u.select.result_columns.count))) : (i += 1) {
        if (root.u.select.result_columns.items[i]) |rc| if (c.lp_ast_walk(rc, &visitor) != 0) return error.OutOfMemory;
    }
    if (state.failed) return error.OutOfMemory;
    if (state.found == null) return;
    diagnosticPrint("sql: a comparison takes a literal on its right, not a column or an expression of one\n", .{});
    return error.BadValue;
}

/// Push every NOT down to the leaves (De Morgan; `NOT NOT p` is `p`), in place. liteparser prints a NOT's operand
/// without parentheses, so `NOT (a AND b)` unparsed as `NOT a AND b`, which the filter grammar (as SQL) reads as
/// `(NOT a) AND b`: a different predicate. With NOT only above leaves, every unparsed predicate (WHERE, aggregate
/// FILTER) means what it was written as. Rewriting at enter, before the walker reads the node's children, means the
/// NOTs it creates are visited and pushed further in turn.
pub fn pushNotsDown(root: *c.LpNode, lp_arena: *c.arena_t) error{OutOfMemory}!void {
    const Visit = struct {
        failed: bool = false,
        arena: *anyopaque,

        fn isNot(n: *const c.LpNode) bool {
            return n.kind == c.LP_EXPR_UNARY_OP and n.u.unary.op == c.LP_UOP_NOT and n.u.unary.operand != null;
        }
        fn enter(visitor: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(visitor.*.user_data));
            const arena: *c.arena_t = @ptrCast(@alignCast(self.arena));
            while (isNot(node)) {
                const operand: *c.LpNode = node.*.u.unary.operand;
                if (isNot(operand)) {
                    node.* = operand.u.unary.operand.*;
                    continue;
                }
                if (operand.kind != c.LP_EXPR_BINARY_OP) break;
                const op = operand.u.binary.op;
                if (op != c.LP_OP_AND and op != c.LP_OP_OR) break;
                const left = c.lp_node_alloc(arena, c.LP_EXPR_UNARY_OP) orelse {
                    self.failed = true;
                    return 2;
                };
                const right = c.lp_node_alloc(arena, c.LP_EXPR_UNARY_OP) orelse {
                    self.failed = true;
                    return 2;
                };
                left.*.u.unary = .{ .op = c.LP_UOP_NOT, .operand = operand.u.binary.left };
                right.*.u.unary = .{ .op = c.LP_UOP_NOT, .operand = operand.u.binary.right };
                node.* = operand.*;
                node.*.u.binary.op = if (op == c.LP_OP_AND) c.LP_OP_OR else c.LP_OP_AND;
                node.*.u.binary.left = left;
                node.*.u.binary.right = right;
            }
            return 0;
        }
    };
    var state: Visit = .{ .arena = lp_arena };
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    if (state.failed) return error.OutOfMemory;
}

fn unparseResultColumn(rc: *c.LpNode, lp_arena: *c.arena_t, allocator: std.mem.Allocator) ![]const u8 {
    // NOTE: lp_ast_to_sql aborts if handed a result-column wrapper — it must
    // get the inner expression. So unparse the expr, then append the alias.
    // (Residual minor limitation: an alias needing quotes — e.g. `AS "My Space"`
    // — isn't re-quoted; such an alias would fail downstream, not silently.)
    if (rc.kind == c.LP_RESULT_COLUMN) {
        const expr_c = c.lp_ast_to_sql(rc.u.result_column.expr, lp_arena);
        if (expr_c == null) return error.UnparseError;
        const expr_slice = std.mem.span(expr_c);
        if (rc.u.result_column.alias != null) {
            const alias_slice = std.mem.span(rc.u.result_column.alias);
            return std.fmt.allocPrint(allocator, "{s} AS {s}", .{ expr_slice, alias_slice });
        }
        return allocator.dupe(u8, expr_slice);
    }
    const expr_c = c.lp_ast_to_sql(rc, lp_arena);
    if (expr_c == null) return error.UnparseError;
    return allocator.dupe(u8, std.mem.span(expr_c));
}

/// `rc` as a `SelectColumn`: its expression unparsed, its alias as written. Fills `out` field by field, so a caller
/// freeing `out` on failure frees only what was allocated.
pub fn selectColumn(rc: *c.LpNode, lp_arena: *c.arena_t, allocator: std.mem.Allocator, out: *ast.SelectColumn) !void {
    const expr_node = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr else rc;
    const expr_c = c.lp_ast_to_sql(expr_node, lp_arena);
    if (expr_c == null) return error.UnparseError;
    out.expr = try allocator.dupe(u8, std.mem.span(expr_c));
    if (rc.kind == c.LP_RESULT_COLUMN and rc.u.result_column.alias != null) {
        out.alias = try aliasText(allocator, std.mem.span(rc.u.result_column.alias));
    }
}

/// The delimiter that closes the alias `raw` when it is written quoted: `"n"`, `` `n` `` and `'n'` (a doubled delimiter is
/// one) and `[n]`, which DuckDB reads the same way, or null for a bare name.
fn aliasClose(raw: []const u8) ?u8 {
    if (raw.len < 2) return null;
    const close: u8 = switch (raw[0]) {
        '"', '`', '\'' => raw[0],
        '[' => ']',
        else => return null,
    };
    return if (raw[raw.len - 1] == close) close else null;
}

/// Whether the alias the parser kept as `raw` (a quoted one still in its delimiters, `aliasText`) is the name `name`, as
/// SQL compares names: by their text, whatever the case. `AS "dup"` is the alias `dup`, and `"dup"` is not.
fn aliasIs(raw: []const u8, name: []const u8) bool {
    const close = aliasClose(raw) orelse return std.ascii.eqlIgnoreCase(raw, name);
    var at: usize = 0;
    var i: usize = 1;
    while (i < raw.len - 1) : (i += 1) {
        // A doubled delimiter is one (a `[n]` name has no escape).
        if (raw[0] != '[' and raw[i] == close and i + 2 < raw.len and raw[i + 1] == close) i += 1;
        if (at == name.len or std.ascii.toLower(raw[i]) != std.ascii.toLower(name[at])) return false;
        at += 1;
    }
    return at == name.len;
}

/// The output name an alias spells: the parser keeps a quoted one in its delimiters (`"n m"`, `"a""b"`, `` `n` ``, `'n'`,
/// `[n]`); the name is its text, a doubled delimiter one delimiter, as DuckDB names it.
pub fn aliasText(allocator: std.mem.Allocator, raw: []const u8) ![]const u8 {
    const close = aliasClose(raw) orelse return allocator.dupe(u8, raw);
    if (raw[0] == '[') return allocator.dupe(u8, raw[1 .. raw.len - 1]);
    return std.mem.replaceOwned(u8, allocator, raw[1 .. raw.len - 1], &.{ close, close }, &.{close});
}

/// The end of the quoted text that starts at `sql[at]`.
fn quotedForward(sql: []const u8, at: usize) ?usize {
    const q = sql[at];
    var k = at + 1;
    while (k < sql.len) : (k += 1) {
        if (sql[k] != q) continue;
        if (k + 1 < sql.len and sql[k + 1] == q) {
            k += 1;
            continue;
        }
        return k + 1;
    }
    return null;
}

const QueryShape = struct { is_aggregate: bool, has_group_by: bool };

fn classifyQuery(
    allocator: std.mem.Allocator,
    root: *c.LpNode,
    lp_arena: *c.arena_t,
) !QueryShape {
    // Classify the result columns. An aggregate query routes to
    // `--aggregate`; a plain one to `--select`. Mixing the two (e.g.
    // `SELECT flag, sum(id)`) is implicit GROUP BY — unsupported, and
    // rejected here instead of misrouting into the agg parser. Inline
    // window functions are rejected too.
    var has_agg = false;
    var has_bare = false;
    var has_star = false;
    var i: usize = 0;
    while (i < @as(usize, @intCast(root.*.u.select.result_columns.count))) : (i += 1) {
        const rc = root.*.u.select.result_columns.items[i] orelse continue;
        has_star = has_star or (selectExpr(root.*.u.select, i) orelse rc).*.kind == c.LP_EXPR_STAR;
        const info = try analyzeExpr(rc);
        if (info.has_window) {
            diagnosticPrint("sql: window functions (OVER) are not supported yet\n", .{});
            return error.WindowNotSupported;
        }
        if (info.has_subquery) {
            diagnosticPrint("sql: subqueries are not supported yet\n", .{});
            return error.SubqueryNotSupported;
        }
        try refuseFuncDistinct(rc);
        if (info.has_agg) has_agg = true;
        if (info.has_bare_col) has_bare = true;
    }
    const has_group_by = root.*.u.select.group_by.count > 0;
    const is_aggregate = has_agg or has_group_by;
    // The star would drop every other item (and `SELECT a, *` its own copy of `a`), under GROUP BY ... ORDER BY too.
    if (has_star and root.*.u.select.result_columns.count > 1) {
        diagnosticPrint("sql: SELECT * beside other select items is not supported yet (list the columns instead)\n", .{});
        return error.StarWithItemsNotSupported;
    }

    if (is_aggregate) {
        if (has_bare and !has_group_by) {
            diagnosticPrint("sql: mixing aggregates with plain columns requires GROUP BY\n", .{});
            return error.MixedSelectNotSupported;
        }
        if (has_group_by) {
            try substituteGroupRefs(root.*.u.select);
            try validateGroupBy(allocator, root.*.u.select, lp_arena);
        }
    }

    return .{ .is_aggregate = is_aggregate, .has_group_by = has_group_by };
}

pub fn parseSqlQuery(allocator: std.mem.Allocator, sql: []const u8) !ParsedQuery {
    return parseSql(false, allocator, sql, .{});
}

/// `parseSqlQuery` with the text admitted by `admit`: the browser build's entry, which knows its request's budget.
pub fn parseSqlQueryWith(allocator: std.mem.Allocator, sql: []const u8, admit: Admit) !ParsedQuery {
    return parseSql(false, allocator, sql, admit);
}

/// Production SQL carries owned syntax to the schema binder; legacy fragment strings remain a compatibility API.
/// What the frontend asks of the files a join names: their footers, read however the caller reads files.
pub const Schemas = struct {
    ctx: *const anyopaque,
    footer: *const fn (ctx: *const anyopaque, path: []const u8) anyerror!*const schema.FileMetaData,
    /// Best effort, called once with every table of a join before the first `footer`: a remote reader fetches their
    /// footers together (one round trip) instead of one after another. What it cannot fetch, `footer` reports.
    prefetch: ?*const fn (ctx: *const anyopaque, paths: []const []const u8) error{AlignedJoinSnapshotChanged}!void = null,
    /// The binder's own, set as it descends into subqueries (`resolveJoin`): how many it is inside, and the stack it may use.
    depth: u16 = 0,
    guard: ?stack_guard.Guard = null,
    /// Whether `LEFT JOIN ... WHERE key IS NULL` lowers to an anti-join (`ZPQ_LEFT_ANTI=0` disables it).
    left_anti: bool = true,
    /// When true, even ordered plain join rows stream directly through `.projection` instead of `rowsAsGroups`.
    direct_join_rows: bool = false,
};

/// A two-table N:1 join (`sql_join.zig`): the probe side's single-table query, with the resolved join on its syntax
/// (`syntax.Query.join`). Null when `sql` is no join. `allocator` must be an arena: the probe's and every build's
/// syntax outlive the call. The footers decide only which table owns a column and which side probes.
pub fn parseSqlJoinPlan(allocator: std.mem.Allocator, sql: []const u8, schemas: Schemas) !?ParsedQuery {
    return parseSqlJoinPlanRoot(allocator, sql, schemas, null, .{});
}

/// The text is the user's, so its one parse is admitted by `admit`; the pieces the binder unparses from it are not.
pub fn parseSqlJoinPlanRoot(
    allocator: std.mem.Allocator,
    sql: []const u8,
    schemas: Schemas,
    root_path: ?[]const u8,
    admit: Admit,
) !?ParsedQuery {
    // The binder reads the query as the single-table parser does, once folded; its pieces parse with the same markers.
    var report: literals.Report = .{};
    const folded = try fold(allocator, sql, &report);
    const markers = report.markers;
    const z = try allocator.dupeSentinel(u8, folded, 0);
    const paths = (try sql_join.tablesAdmit(allocator, z, admit)) orelse return null;
    var tracker: ReducedTracker = .{ .mark = try sql_join.reducedMark(allocator, z) };
    const first = try resolveJoin(allocator, z, paths, schemas, markers, &tracker, root_path, true);
    // A probe query that still holds `IN (SELECT ...)` semi-joins the probe itself, beside its NOT EXISTS joins.
    const peeled = try peelSemis(allocator, first.probe_sql, schemas, markers, &tracker);
    // An IN a reduction wrote that did not come back marked would join without its check for repeated keys.
    if (tracker.read != tracker.written) return error.UnsupportedJoin;
    var pq = try parseFolded(true, allocator, peeled.rest, markers, null, if (schemas.direct_join_rows) .direct else .ordered_groups);
    const q = try allocator.create(syntax.Query);
    q.* = pq.syntax.?.*;
    const semis = try std.mem.concat(allocator, syntax.Semi, &.{ first.semis, peeled.semis });
    q.join = .{ .kind = first.kind, .sql = z, .fk = first.fk, .fk_more = first.fk_more, .build = first.build, .not_exists = first.not_exists, .semis = semis, .dims = first.dims };
    pq.syntax = q;
    return pq;
}

/// The INs `sql_join.reduce` wrote for one query, by the alias that marks them, and those read back as SEMI joins.
const ReducedTracker = struct {
    mark: []const u8,
    written: usize = 0,
    read: usize = 0,
};

const Resolved = struct {
    kind: syntax.JoinKind,
    fk: []const u8,
    fk_more: []const []const u8,
    build: syntax.Build,
    dims: []const syntax.Dim,
    probe_sql: []const u8,
    /// The join is an IN a reduction wrote (`sql_join.Plan.reduced`): its build's keys must be unique.
    reduced: bool,
    not_exists: bool,
    /// The probe's NOT EXISTS joins (`sql_join.Plan.semis`).
    semis: []const syntax.Semi,
};

/// What the footers say of the tables, for `sql_join.Tables`.
pub const Owners = struct {
    metas: []const *const schema.FileMetaData,
    pub fn has(raw: *const anyopaque, table: usize, name: []const u8) bool {
        const self: *const Owners = @ptrCast(@alignCast(raw));
        _ = metadata.resolveColumn(self.metas[table], name) catch return false;
        return true;
    }

    /// `sql_join.Tables.same_key`: the lookup's own rule for which keys compare (`KeyDomain`).
    fn sameKey(raw: *const anyopaque, table: usize, name: []const u8, other: usize, other_name: []const u8) bool {
        const self: *const Owners = @ptrCast(@alignCast(raw));
        const a = self.domain(table, name) orelse return false;
        const b = self.domain(other, other_name) orelse return false;
        return a.reads(b) != null;
    }

    fn domain(self: *const Owners, table: usize, name: []const u8) ?KeyDomain {
        return KeyDomain.of(self.elem(table, name) orelse return null);
    }

    pub fn elem(self: *const Owners, table: usize, name: []const u8) ?schema.SchemaElement {
        const leaf = metadata.resolveColumn(self.metas[table], name) catch return null;
        return metadata.leafSchemaElement(self.metas[table], leaf);
    }

    fn required(raw: *const anyopaque, table: usize, name: []const u8) bool {
        const self: *const Owners = @ptrCast(@alignCast(raw));
        const e = self.elem(table, name) orelse return false;
        return e.repetition_type == .REQUIRED;
    }
};

/// `user_from`: `sql` is the query as written, not a piece the binder unparsed (`sql_join.Tables.user_from`).
fn resolveJoin(a: std.mem.Allocator, sql: [:0]const u8, paths: []const []const u8, outer: Schemas, markers: literals.Markers, tracker: *ReducedTracker, root_path: ?[]const u8, user_from: bool) anyerror!Resolved {
    // A subquery (`IN (SELECT ...)`, a snowflake hop) is one more turn of the cycle through `peelSemis` and `resolveBuild`.
    // The parser's stack bounds how many the query can nest; this counts them, and holds them to the thread's stack too.
    const guard = outer.guard orelse stack_guard.Guard.start();
    if (outer.depth >= c.LP_PARSER_STACK_LIMIT) return nestingRefusal();
    if (!guard.ok()) return stackRefusal();
    var schemas = outer;
    schemas.depth += 1;
    schemas.guard = guard;
    const metas = try a.alloc(*const schema.FileMetaData, paths.len);
    const rows = try a.alloc(u64, paths.len);
    if (schemas.prefetch) |prefetch| try prefetch(schemas.ctx, paths);
    for (paths, metas, rows) |path, *m, *r| {
        m.* = try schemas.footer(schemas.ctx, path);
        r.* = @intCast(m.*.num_rows);
    }
    const owners: Owners = .{ .metas = metas };
    var root: ?usize = null;
    if (root_path) |wanted| {
        for (paths, 0..) |path, i| if (std.mem.eql(u8, path, wanted)) {
            if (root != null) return error.UnsupportedJoin;
            root = i;
        };
        if (root == null) return error.UnsupportedJoin;
    }
    const p = try sql_join.plan(a, sql, .{ .paths = paths, .has = Owners.has, .same_key = Owners.sameKey, .required = Owners.required, .left_anti = schemas.left_anti, .rows = rows, .ctx = &owners, .root = root, .user_from = user_from, .reduced_mark = tracker.mark });
    tracker.written += p.reduced_written;
    const dims = try resolveDims(a, p.dims, schemas, markers, tracker);
    return .{
        .kind = switch (p.kind) {
            inline else => |k| @field(syntax.JoinKind, @tagName(k)),
        },
        .fk = p.fk,
        .fk_more = p.fk_more,
        .build = try resolveBuild(a, p.build_path, p.build_key, p.build_key_more, p.build_columns, p.build_columns_as, p.build_where, p.build_dims, p.build_semis, schemas, markers, tracker),
        .dims = dims,
        .probe_sql = p.probe_sql,
        .reduced = p.reduced,
        .not_exists = p.not_exists,
        .semis = try resolveExists(a, p.semis, schemas, markers, tracker),
    };
}

fn resolveDims(a: std.mem.Allocator, plan_dims: []const sql_join.Dim, schemas: Schemas, markers: literals.Markers, tracker: *ReducedTracker) anyerror![]const syntax.Dim {
    const dims = try a.alloc(syntax.Dim, plan_dims.len);
    for (plan_dims, dims) |d, *out| out.* = .{
        .fk = d.fk,
        .fk_more = d.fk_more,
        .build = try resolveBuild(a, d.path, d.key, d.key_more, d.columns, d.columns_as, d.where, d.dims, d.semis, schemas, markers, tracker),
        .left = d.left,
    };
    return dims;
}

/// One build: its own conjuncts, the SEMI joins the binder reduced onto it (tables of a chain) after its NOT EXISTS
/// joins, and a snowflake's tables under it.
fn resolveBuild(a: std.mem.Allocator, path: []const u8, key: []const u8, key_more: []const []const u8, columns: []const []const u8, columns_as: []const []const u8, where: ?[]const u8, plan_dims: []const sql_join.Dim, not_exists: []const sql_join.Exists, schemas: Schemas, markers: literals.Markers, tracker: *ReducedTracker) anyerror!syntax.Build {
    if (std.mem.indexOfScalar(u8, path, '*') != null) return error.JoinMultiFileBuild;
    var build: syntax.Build = .{ .path = path, .key = key, .key_more = key_more, .columns = columns, .columns_as = columns_as, .dims = try resolveDims(a, plan_dims, schemas, markers, tracker) };
    build.semis = try resolveExists(a, not_exists, schemas, markers, tracker);
    const w = where orelse return build;
    const text = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE {s}", .{ path, w });
    const peeled = try peelSemis(a, text, schemas, markers, tracker);
    build.semis = try std.mem.concat(a, syntax.Semi, &.{ build.semis, peeled.semis });
    build.filter = (try parseFolded(true, a, peeled.rest, markers, null, .none)).syntax.?.filter;
    return build;
}

/// The EXISTS joins of one table that the plan carries: a NOT EXISTS is an ANTI join whose NULLs match nothing, an
/// EXISTS by a composite key a SEMI join. Their conditions are the query's own, so an IN among them is no reduction's.
fn resolveExists(a: std.mem.Allocator, plan_semis: []const sql_join.Exists, schemas: Schemas, markers: literals.Markers, tracker: *ReducedTracker) anyerror![]const syntax.Semi {
    const semis = try a.alloc(syntax.Semi, plan_semis.len);
    for (plan_semis, semis) |x, *out| out.* = .{
        .fk = x.fk,
        .fk_more = x.fk_more,
        .build = try resolveBuild(a, x.path, x.key, x.key_more, &.{}, &.{}, x.where, &.{}, &.{}, schemas, markers, tracker),
        .anti = x.anti,
        .not_exists = x.anti,
    };
    return semis;
}

/// Every `IN (SELECT ...)` and `NOT IN (SELECT ...)` of `sql`, as SEMI and ANTI joins of its table, and the query left
/// once they are out.
fn peelSemis(a: std.mem.Allocator, sql: []const u8, schemas: Schemas, markers: literals.Markers, tracker: *ReducedTracker) !struct { semis: []const syntax.Semi, rest: []const u8 } {
    var rest = sql;
    var semis: std.ArrayList(syntax.Semi) = .empty;
    while (true) {
        const z = try a.dupeSentinel(u8, rest, 0);
        const inner = (try sql_join.tables(a, z)) orelse break;
        const r = try resolveJoin(a, z, inner, schemas, markers, tracker, null, false);
        const anti = r.kind == .anti;
        if (r.reduced) tracker.read += 1;
        try semis.append(a, .{ .fk = r.fk, .fk_more = r.fk_more, .build = r.build, .unique = r.reduced, .anti = anti, .not_exists = r.not_exists });
        try semis.appendSlice(a, r.semis);
        rest = r.probe_sql;
    }
    return .{ .semis = semis.items, .rest = rest };
}

/// `UPDATE 'file' SET col = literal [, ...] WHERE predicate`, read into what the engine's UPDATE binds: the WHERE
/// and each assignment as filter text, lowered the way a SELECT's WHERE is (`col = literal` binds the literal to the
/// column's type exactly as a comparison does).
pub const ParsedUpdate = struct {
    table: []const u8,
    where: syntax.Predicate,
    sets: []const SetClause,
};

pub const SetClause = struct {
    column: []const u8,
    /// `column = literal`; null for NULL.
    assignment: ?syntax.Predicate,
};

/// Null for what doesn't start with UPDATE, and for what does but is no single statement: an engine says what is wrong
/// with that. `allocator` must be an arena: everything returned lives on it.
pub fn parseSqlUpdate(allocator: std.mem.Allocator, sql: []const u8, admit: Admit) !?ParsedUpdate {
    if (!startsWith(sql, "update")) return null;
    var report: literals.Report = .{};
    const folded = try fold(allocator, sql, &report);
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var error_msg: [*c]const u8 = null;
    const z = try allocator.dupeSentinel(u8, folded, 0);
    const stmts = try parseAll(z, lp_arena, &error_msg, admit);
    if (stmts == null or stmts.*.count != 1) return null;
    const root = stmts.*.items[0] orelse return null;
    if (root.*.kind != c.LP_STMT_UPDATE) return null;
    const u = root.*.u.update;
    if (u.from != null or u.order_by.count > 0 or u.limit != null or u.returning.count > 0 or u.or_conflict != 0) {
        diagnosticPrint("sql: UPDATE takes SET and WHERE only (no FROM, ORDER BY, LIMIT, RETURNING or OR ...)\n", .{});
        return error.UnsupportedStatement;
    }
    if (u.table == null) return error.MissingTableName;
    const where = u.where orelse {
        diagnosticPrint("sql: UPDATE needs a WHERE clause; to rewrite a whole column, use a SELECT written with -o\n", .{});
        return error.UpdateWithoutWhere;
    };
    const where_c = c.lp_ast_to_sql(where, lp_arena);
    if (where_c == null) return error.UnparseError;
    const sets = try allocator.alloc(SetClause, @intCast(u.set_clauses.count));
    for (sets, 0..) |*set, i| {
        const node = u.set_clauses.items[i] orelse return error.SqlParseError;
        const sc = node.*.u.set_clause;
        if (sc.column == null) {
            diagnosticPrint("sql: UPDATE sets one column per assignment\n", .{});
            return error.UnsupportedStatement;
        }
        const expr = sc.expr orelse return error.SqlParseError;
        const column = try allocator.dupe(u8, std.mem.span(sc.column));
        if (expr.*.kind == c.LP_EXPR_LITERAL_NULL) {
            set.* = .{ .column = column, .assignment = null };
            continue;
        }
        const expr_c = c.lp_ast_to_sql(expr, lp_arena);
        if (expr_c == null) return error.UnparseError;
        const text = try std.fmt.allocPrint(allocator, "{s} = {s}", .{ column, std.mem.span(expr_c) });
        set.* = .{ .column = column, .assignment = try updatePredicate(allocator, text, report.markers) };
    }
    return .{
        .table = try allocator.dupe(u8, stripQuotes(std.mem.span(u.table))),
        .where = try updatePredicate(allocator, std.mem.span(where_c), report.markers),
        .sets = sets,
    };
}

test "an UPDATE is told from other statements by its first word, and what is wrong with those is left to others" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const saved = diagnostic_fn;
    diagnostic_fn = unexpectedDiagnostic;
    defer diagnostic_fn = saved;
    for ([_][]const u8{
        "UPDATE 'f' SET a = 1, b = NULL WHERE k = 2",
        "-- UPDATE\n/* /* a */ comment */ ; update/**/'f' SET a = 1, b = NULL WHERE k = 2; -- SELECT",
    }) |sql| {
        const update = (try parseSqlUpdate(arena.allocator(), sql, .{})).?;
        try std.testing.expectEqualStrings("f", update.table);
        try std.testing.expectEqual(2, update.sets.len);
        try std.testing.expect(update.sets[0].assignment != null and update.sets[1].assignment == null);
    }
    for ([_][]const u8{
        "",
        "/* never closed: UPDATE 'f' SET a = 1 WHERE k = 2",
        "SELECT update FROM 'f' /* never closed",
        "SELECT INTERVAL '1' nothing FROM 'update'",
        "update_id",
        "'UPDATE'",
        "UPDATE 'f' SET a = 1 WERE k = 2",
        "UPDATE 'f' SET a = 1 WHERE k = 2; SELECT k FROM 'f'",
    }) |sql| try std.testing.expectEqual(null, try parseSqlUpdate(arena.allocator(), sql, .{}));
}

fn unexpectedDiagnostic(text: []const u8) void {
    std.debug.panic("nobody asked for: {s}", .{text});
}

/// A predicate of an UPDATE as filter text: read as the WHERE of a SELECT, under that SELECT's rules.
fn updatePredicate(allocator: std.mem.Allocator, predicate: []const u8, markers: literals.Markers) !syntax.Predicate {
    const select = try std.fmt.allocPrint(allocator, "SELECT * FROM 'update_target' WHERE {s}", .{predicate});
    const pq = try parseFolded(true, allocator, select, markers, null, .none);
    return pq.syntax.?.filter orelse error.SqlParseError;
}

/// Reads `sql` as `parseSqlPlanWith` would, only to admit it: a query too deep or too big for `admit` is refused, and
/// anything else (a syntax error, a shape the planners refuse) is left for the real parse to report. A staged query
/// calls it on the text it will run before its first stage does, so a refusal costs no stage's work.
pub fn admitText(
    allocator: std.mem.Allocator,
    sql: []const u8,
    admit: Admit,
) error{ QueryTooDeep, ExceededMemoryBudget, OutOfMemory }!void {
    var report: literals.Report = .{};
    // The folds report their own failures when the query is read for real; here they only decide what the parser sees.
    const saved = diagnostic_fn;
    diagnostic_fn = muteDiagnostics;
    defer diagnostic_fn = saved;
    const folded = fold(
        allocator,
        sql,
        &report,
    ) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else {};
    defer allocator.free(folded);
    const text = allocator.dupeSentinel(u8, folded, 0) catch return error.OutOfMemory;
    defer allocator.free(text);
    // The admission's own refusal is what is to be heard.
    diagnostic_fn = saved;
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    _ = try parseAll(text, lp_arena, &message, admit);
}

pub fn muteDiagnostics(_: []const u8) void {}

/// Refuses `sql` where it does not parse, saying where, and a query too deep or too big for `admit`.
pub fn checkSyntax(arena: std.mem.Allocator, sql: []const u8, admit: Admit) !void {
    var report: literals.Report = .{};
    const text = try arena.dupeSentinel(u8, try fold(arena, sql, &report), 0);
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const stmts = try parseAll(text, lp_arena, &message, admit);
    if (stmts != null and stmts.*.count > 0) return;
    if (message) |m| diagnosticPrint("sql parse error: {s}\n", .{std.mem.span(m)});
    return error.SqlParseError;
}

/// `parseSqlPlanWith` under the default limits.
pub fn parseSqlPlan(allocator: std.mem.Allocator, sql: []const u8) !ParsedQuery {
    return parseSql(true, allocator, sql, .{});
}

/// A query the binder wrote from folded text, with the literals that text names (`markers`).
pub fn parsePiece(allocator: std.mem.Allocator, sql: []const u8, markers: literals.Markers) !ParsedQuery {
    return parseFolded(true, allocator, sql, markers, null, .none);
}

/// The plan of a single-table SELECT, the text admitted by `admit`.
pub fn parseSqlPlanWith(allocator: std.mem.Allocator, sql: []const u8, admit: Admit) !ParsedQuery {
    return parseSql(true, allocator, sql, admit);
}

fn parseSql(comptime structured: bool, allocator: std.mem.Allocator, sql: []const u8, admit: Admit) !ParsedQuery {
    var literal_report: literals.Report = .{};
    const folded_sql = try fold(allocator, sql, &literal_report);
    defer allocator.free(folded_sql);
    return parseFolded(structured, allocator, folded_sql, literal_report.markers, admit, .none);
}

/// `sql` with each comment written over by spaces (newlines kept, so every position stays where it was). DuckDB's block
/// comments nest (`/* a /* b */ c */` is one), which the grammar's own lexer and the rewrites before it do not read:
/// each would end the comment at the first `*/` and run what is left of it as SQL. Quoted text is untouched, and a block
/// comment that is never closed is an error, as DuckDB's.
pub fn stripComments(allocator: std.mem.Allocator, sql: []const u8) ![]u8 {
    var out = try allocator.dupe(u8, sql);
    errdefer allocator.free(out);
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (ch == '\'' or ch == '"') {
            i = quotedForward(sql, i) orelse sql.len;
        } else {
            const end = commentEnd(sql, i) orelse {
                diagnosticPrint("sql parse error: unterminated /* comment\n", .{});
                return error.SqlParseError;
            };
            for (out[i..end]) |*b| {
                if (b.* != '\n') b.* = ' ';
            }
            i = @max(end, i + 1);
        }
    }
    return out;
}

/// Past the comment that starts at `sql[at]`: `at` itself if none does, null if it is never closed.
fn commentEnd(sql: []const u8, at: usize) ?usize {
    const rest = sql[at..];
    if (std.mem.startsWith(u8, rest, "--")) return std.mem.indexOfScalarPos(u8, sql, at, '\n') orelse sql.len;
    if (!std.mem.startsWith(u8, rest, "/*")) return at;
    var depth: usize = 1;
    var i = at + 2;
    while (i + 1 < sql.len) {
        if (sql[i] == '/' and sql[i + 1] == '*') {
            depth += 1;
            i += 2;
        } else if (sql[i] == '*' and sql[i + 1] == '/') {
            depth -= 1;
            i += 2;
            if (depth == 0) return i;
        } else i += 1;
    }
    return null;
}

/// Whether `word` is the first word of `sql`. Comments and empty statements before it are passed over.
fn startsWith(sql: []const u8, comptime word: []const u8) bool {
    var i: usize = 0;
    while (i < sql.len) {
        const end = commentEnd(sql, i) orelse return false;
        if (end == i and !std.ascii.isWhitespace(sql[i]) and sql[i] != ';') break;
        i = @max(end, i + 1);
    }
    return sql_setops.eql(sql_setops.wordAt(sql, i), word);
}

test "comments are written over by spaces, nested block comments whole, and an open one is an error" {
    const T = std.testing;
    // Each comment is as many spaces as it was long: the query with `blank` spaces where the comment was.
    const spaces: [64]u8 = @splat(' ');
    const cases = [_]struct { sql: []const u8, head: []const u8, blank: usize, tail: []const u8 }{
        .{ .sql = "SELECT a /* x */ FROM t", .head = "SELECT a ", .blank = 7, .tail = " FROM t" },
        .{ .sql = "SELECT a /* o /* i */ + 999 -- */ AS r FROM t", .head = "SELECT a ", .blank = 24, .tail = " AS r FROM t" },
        .{ .sql = "SELECT a -- c /* d\nFROM t", .head = "SELECT a ", .blank = 9, .tail = "\nFROM t" },
        .{ .sql = "SELECT '/* x */', \"--y\" FROM t", .head = "SELECT '/* x */', \"--y\" FROM t", .blank = 0, .tail = "" },
        .{ .sql = "SELECT a /*/ b */ + 1 FROM t", .head = "SELECT a ", .blank = 8, .tail = " + 1 FROM t" },
    };
    for (cases) |case| {
        const got = try stripComments(T.allocator, case.sql);
        defer T.allocator.free(got);
        const want = try std.fmt.allocPrint(T.allocator, "{s}{s}{s}", .{ case.head, spaces[0..case.blank], case.tail });
        defer T.allocator.free(want);
        try T.expectEqualStrings(want, got);
    }
    for ([_][]const u8{ "SELECT a /* x FROM t", "SELECT a /* o /* i */ FROM t" }) |sql| {
        try T.expectError(error.SqlParseError, stripComments(T.allocator, sql));
    }
}

/// `sql` with its typed literals and sugar folded (`sql_literals.rewrite`); `report.markers` say how to read it back.
pub fn fold(allocator: std.mem.Allocator, raw: []const u8, report: *literals.Report) ![]u8 {
    const sql = try stripComments(allocator, raw);
    defer allocator.free(sql);
    return literals.rewrite(allocator, sql, report) catch |err| {
        if (report.len > 0) diagnosticPrint("sql: {s}\n", .{report.text()});
        return err;
    };
}

/// The SELECT list of the statement `sql` (after `SELECT` and a DISTINCT, up to its FROM), by byte range.
fn selectRegion(sql: []const u8) ?struct { start: usize, end: usize } {
    var i: usize = 0;
    while (i < sql.len and std.ascii.isWhitespace(sql[i])) i += 1;
    const first = sql_setops.nextWord(sql, i);
    if (!sql_setops.eql(first.word, "select")) return null;
    var start = first.end;
    const second = sql_setops.nextWord(sql, start);
    if (sql_setops.eql(second.word, "distinct") or sql_setops.eql(second.word, "all")) start = second.end;
    var depth: usize = 0;
    var k = start;
    while (k < sql.len) {
        const ch = sql[k];
        if (ch == '\'' or ch == '"') {
            k = sql_setops.quotedEnd(sql, k);
            continue;
        }
        if (ch == '(') depth += 1;
        if (ch == ')' and depth > 0) depth -= 1;
        if (depth == 0 and sql_setops.startsWord(sql, k)) {
            const word = sql_setops.wordAt(sql, k);
            if (sql_setops.eql(word, "from")) return .{ .start = start, .end = k };
            k += word.len;
            continue;
        }
        k += 1;
    }
    return .{ .start = start, .end = sql.len };
}

/// Whether the literal fold left the SELECT list of `sql`, its text, as the query wrote it.
pub fn selectAsWritten(sql: []const u8, markers: literals.Markers) bool {
    const list = selectRegion(sql) orelse return false;
    return !markers.touches(list.start, list.end);
}

/// Per select item of `root`: whether DuckDB's name for it can be made from its text. Not where a rewrite changed the
/// SELECT list (`folded_sql` to `sql_c`, or the literal fold's own, which `markers` placed), nor where the item reads a
/// column through a table qualifier, which is dropped from the tree.
fn namableItems(allocator: std.mem.Allocator, root: *c.LpNode, folded_sql: []const u8, sql_c: []const u8, markers: literals.Markers) ![]bool {
    const sel = root.*.u.select;
    const out = try allocator.alloc(bool, @intCast(sel.result_columns.count));
    errdefer allocator.free(out);
    var clean = false;
    if (selectRegion(folded_sql)) |before| if (selectRegion(sql_c)) |after| {
        clean = std.mem.eql(u8, folded_sql[before.start..before.end], sql_c[after.start..after.end]) and
            selectAsWritten(folded_sql, markers);
    };
    const Visit = struct {
        fn enter(data: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const flag: *bool = @ptrCast(@alignCast(data.*.user_data));
            if (node.*.kind == c.LP_EXPR_COLUMN_REF and (node.*.u.column_ref.table != null or node.*.u.column_ref.schema != null)) flag.* = true;
            return 0;
        }
    };
    for (out, 0..) |*ok, i| {
        var qualified = false;
        if (sel.result_columns.items[i]) |item| {
            var visitor: c.LpVisitor = .{ .user_data = &qualified, .enter = Visit.enter, .leave = null };
            if (c.lp_ast_walk(item, &visitor) != 0) return error.OutOfMemory;
        }
        ok.* = clean and !qualified;
    }
    return out;
}

/// `sql` as the parser reads it: comments gone and literals folded, for a caller that plans from
/// the text. Null where the literal rewrite changed more than a `::` cast (a typed literal, ILIKE, GROUP BY ALL), whose
/// markers a second parse would not recognise.
pub fn parserText(allocator: std.mem.Allocator, sql: []const u8) !?[:0]u8 {
    var report: literals.Report = .{};
    const stripped = try stripComments(allocator, sql);
    defer allocator.free(stripped);
    // A RANGE frame's INTERVAL offset is no typed literal `fold` takes: it is read back from the string it becomes.
    const framed = literals.frameIntervals(allocator, stripped, &report) catch |err| {
        if (report.len > 0) diagnosticPrint("sql: {s}\n", .{report.text()});
        return err;
    };
    defer allocator.free(framed);
    const folded = try fold(allocator, framed, &report);
    defer allocator.free(folded);
    if (report.markers.rewrote) return null;
    return try allocator.dupeSentinel(u8, folded, 0);
}

/// A query `fold` rewrote, read with the markers it chose: a join's probe and build queries are its pieces.
/// `join_rows`: the query is a join's probe, whose plain rows run as groups (`rowsAsGroups`).
fn parseFolded(
    comptime structured: bool,
    allocator: std.mem.Allocator,
    folded_sql: []const u8,
    markers: literals.Markers,
    admit: ?Admit,
    join_rows: JoinRows,
) !ParsedQuery {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);

    var error_msg: [*c]const u8 = null;
    const sql_c = try allocator.dupeSentinel(u8, folded_sql, 0);
    defer allocator.free(sql_c);

    // lp_parse() silently stops at the first ';', so trailing statements/clauses
    // would vanish unnoticed. lp_parse_all() returns every statement → we reject
    // anything but exactly one.
    const stmts = try parseAll(sql_c, lp_arena, &error_msg, admit);
    if (stmts == null or stmts.*.count == 0) {
        if (error_msg) |msg| diagnosticPrint("sql parse error: {s}\n", .{std.mem.span(msg)});
        return error.SqlParseError;
    }
    if (stmts.*.count > 1) {
        diagnosticPrint("sql: only a single statement is supported (found {d})\n", .{stmts.*.count});
        return error.MultipleStatements;
    }
    const root = stmts.*.items[0] orelse return error.SqlParseError;
    return planRoot(structured, allocator, root, lp_arena, folded_sql, sql_c, markers, join_rows);
}

pub const Select = struct { root: *c.LpNode, markers: literals.Markers };

/// The one SELECT of `sql` as the parser reads it (literals folded, its one table's qualifier dropped), for a rewrite
/// that plans from the tree. Null where the parser reads no single SELECT there, or GROUP BY ALL: the query's own run
/// says why, so nothing is said here.
pub fn readSelect(allocator: std.mem.Allocator, lp_arena: *c.arena_t, sql: []const u8, admit: Admit) !?Select {
    const saved = diagnostic_fn;
    diagnostic_fn = muteDiagnostics;
    defer diagnostic_fn = saved;
    var report: literals.Report = .{};
    const folded = fold(allocator, sql, &report) catch return null;
    var error_msg: [*c]const u8 = null;
    const stmts = parseAll(try allocator.dupeSentinel(u8, folded, 0), lp_arena, &error_msg, admit) catch return null;
    if (stmts == null or stmts.*.count != 1) return null;
    const root = stmts.*.items[0] orelse return null;
    if (root.*.kind != c.LP_STMT_SELECT) return null;
    const sel = &root.*.u.select;
    if (sel.group_by.count == 1) if (sel.group_by.items[0]) |term| if (term.*.kind == c.LP_EXPR_COLUMN_REF)
        if (std.mem.eql(u8, std.mem.span(term.*.u.column_ref.column orelse return null), report.markers.groupAll())) return null;
    if (sel.from) |from| if (from.*.kind == c.LP_FROM_TABLE and from.*.u.from_table.name != null) {
        const alias: ?[]const u8 = if (from.*.u.from_table.alias) |a| std.mem.span(a) else null;
        const qualifier = tableQualifier(stripQuotes(std.mem.span(from.*.u.from_table.name)), alias);
        markQualifiedOrder(root, qualifier);
        _ = try dropTableQualifier(root, qualifier);
    };
    return .{ .root = root, .markers = report.markers };
}

/// Whether `node`, which reads no column outside an aggregate, is one the aggregate path computes itself: a call, or
/// what `PostBuilder` builds over calls and numbers.
pub fn aggregatesOnly(arena: std.mem.Allocator, lp_arena: *c.arena_t, node: *c.LpNode) bool {
    if (isAggregateCall(node)) return node.u.function.over == null;
    var hidden: std.ArrayList(ast.SelectColumn) = .empty;
    var builder: PostBuilder = .{ .allocator = arena, .arena = arena, .lp_arena = lp_arena, .n_select = 0, .hidden = &hidden, .lower = null };
    const saved = diagnostic_fn;
    diagnostic_fn = muteDiagnostics;
    defer diagnostic_fn = saved;
    // Too deep for it is still its own item: the refusal is the aggregate path's.
    _ = builder.build(node, 0) catch |err| return err == error.PostAggregateTooDeep;
    return true;
}

/// Plan a SELECT node a stage rule built from the user's own parse tree, with no SQL text to read. Planning normalizes
/// the tree in place, so it plans a clone: a rule that declines after this still holds the tree it analysed. With no
/// text, no item is named from it (`namableItems`): the rule gives every computed item an alias.
pub fn planBoundSelect(allocator: std.mem.Allocator, root: *const c.LpNode, lp_arena: *c.arena_t) !ParsedQuery {
    const clone = c.lp_node_clone(lp_arena, root) orelse return error.OutOfMemory;
    return planRoot(true, allocator, clone, lp_arena, "", "", .{}, .none);
}

fn planRoot(
    comptime structured: bool,
    allocator: std.mem.Allocator,
    root: *c.LpNode,
    lp_arena: *c.arena_t,
    folded_sql: []const u8,
    sql_c: []const u8,
    markers: literals.Markers,
    join_rows: JoinRows,
) !ParsedQuery {
    // Only single-table SELECT. UNION/INSERT/etc. arrive as a non-SELECT
    // root; joins and subqueries arrive as a non-LP_FROM_TABLE `from`.
    if (root.*.kind != c.LP_STMT_SELECT) {
        diagnosticPrint("sql: only SELECT is supported (no UNION/INSERT/DDL)\n", .{});
        return error.UnsupportedStatement;
    }
    // What DuckDB would name an unaliased select item from is the text as written: an item that a rewrite touched, here or
    // before the parse, or that reads a column through a table qualifier, is left to be named by an alias.
    const namable = try namableItems(allocator, root, folded_sql, sql_c, markers);
    defer allocator.free(namable);
    if (root.*.u.select.from) |from| if (from.*.kind == c.LP_FROM_TABLE and from.*.u.from_table.name != null) {
        const alias: ?[]const u8 = if (from.*.u.from_table.alias) |a| std.mem.span(a) else null;
        const qualifier = tableQualifier(stripQuotes(std.mem.span(from.*.u.from_table.name)), alias);
        markQualifiedOrder(root, qualifier);
        _ = try dropTableQualifier(root, qualifier);
    };
    try distinctAsGroupBy(root, lp_arena);
    try groupByAll(root, lp_arena, markers.groupAll());
    const repeated = try rowsAsGroups(root, lp_arena, join_rows);
    // Reject clauses we'd otherwise silently drop → wrong answers.
    try rejectUnsupportedClauses(root.*.u.select);
    try quoteWholePaths(root);
    try pushNotsDown(root, lp_arena);
    // Only the structured plan carries WHERE's comparisons of two expressions; the fragment strings would read a
    // value-side column as literal text.
    try rejectColumnComparisons(root, structured);
    if (root.*.u.select.where) |w| {
        const wi = try analyzeExpr(w);
        if (wi.has_window) {
            diagnosticPrint("sql: window functions are not supported yet\n", .{});
            return error.WindowNotSupported;
        }
        if (wi.has_subquery) {
            diagnosticPrint("sql: subqueries are not supported yet\n", .{});
            return error.SubqueryNotSupported;
        }
        try refuseFuncDistinct(w);
        if (wi.has_agg) {
            diagnosticPrint("sql: aggregates are not allowed in WHERE\n", .{});
            return error.AggregateInWhere;
        }
    }

    // Extract table name from FROM clause
    const from_node = root.*.u.select.from orelse return error.MissingFromClause;
    if (from_node.*.kind != c.LP_FROM_TABLE) {
        return error.UnsupportedFromClause;
    }
    if (from_node.*.u.from_table.name == null) {
        return error.MissingTableName;
    }
    const table_name_raw = std.mem.span(from_node.*.u.from_table.name);
    const table_name = try allocator.dupe(u8, stripQuotes(table_name_raw));
    errdefer allocator.free(table_name);

    const syntax_owner: ?*std.heap.ArenaAllocator = if (structured) try allocator.create(std.heap.ArenaAllocator) else null;
    if (syntax_owner) |owner| owner.* = .init(allocator);
    errdefer if (syntax_owner) |owner| {
        owner.deinit();
        allocator.destroy(owner);
    };
    var lower: Lower = .{
        .arena = if (syntax_owner) |owner| owner.allocator() else undefined,
        .lp_arena = lp_arena,
        .ilike_escape = markers.ilikeEscape(),
    };
    const lowering = if (structured) &lower else null;
    const shape = try classifyQuery(allocator, root, lp_arena);
    if (shape.has_group_by) try orderTermsAsKeys(allocator, root, lp_arena);
    const is_aggregate = shape.is_aggregate;
    const has_group_by = shape.has_group_by;
    var i: usize = 0;

    // Unparse result columns
    var columns_list: std.ArrayList([]const u8) = .empty;
    defer {
        for (columns_list.items) |col| allocator.free(col);
        columns_list.deinit(allocator);
    }
    i = 0;
    while (!structured and i < @as(usize, @intCast(root.*.u.select.result_columns.count))) : (i += 1) {
        const rc = root.*.u.select.result_columns.items[i] orelse continue;
        const col_sql = try unparseResultColumn(rc, lp_arena, allocator);
        try columns_list.append(allocator, col_sql);
    }

    const select_cols = try allocator.alloc(ast.SelectColumn, @intCast(root.*.u.select.result_columns.count));
    @memset(select_cols, .{ .expr = "" });
    errdefer freeSelectCols(allocator, select_cols);
    i = 0;
    var col_idx: usize = 0;
    while (i < @as(usize, @intCast(root.*.u.select.result_columns.count))) : (i += 1) {
        const rc = root.*.u.select.result_columns.items[i] orelse continue;
        try selectColumn(rc, lp_arena, allocator, &select_cols[col_idx]);
        const info = try analyzeExpr(rc);
        const has_agg = info.has_agg;
        // An expression over aggregates is computed after the groups are complete, not by the scan.
        const item = selectExpr(root.*.u.select, i) orelse return error.SqlParseError;
        // So is a subquery's value beside aggregates, which reads no row.
        const value = sql_values.written.len > 0 and is_aggregate and !info.has_bare_col;
        const derived = if (has_agg) !isAggregateCall(item) else value and !try groupedExpr(allocator, root.*.u.select, lp_arena, item);
        if (derived) {
            select_cols[col_idx].role = .derived;
        } else if (has_group_by) select_cols[col_idx].role = if (has_agg) .agg else .key;
        col_idx += 1;
    }
    var hidden: std.ArrayList(ast.SelectColumn) = .empty;
    defer {
        freeSelectItems(allocator, hidden.items);
        hidden.deinit(allocator);
    }
    const sel = root.*.u.select;
    var post: PostArena = .{ .allocator = allocator };
    errdefer post.deinit();
    // The aggregates a derived column reads come first among the hidden columns.
    var any_derived = false;
    for (select_cols, 0..) |*col, idx| if (col.role == .derived) {
        any_derived = true;
        var builder: PostBuilder = .{
            .allocator = allocator,
            .arena = try post.get(),
            .lp_arena = lp_arena,
            .n_select = select_cols.len,
            .hidden = &hidden,
            .lower = lowering,
        };
        const item = selectExpr(sel, idx) orelse return error.SqlParseError;
        col.post = try builder.build(item, 0);
        // A result row computed here starts from the scan's: a constant alone reads a count that nothing shows.
        if (hidden.items.len == 0) {
            const term = try orderByCount(lp_arena);
            _ = try hiddenAgg(allocator, lp_arena, term.u.order_term.expr orelse return error.SqlParseError, &hidden, lowering);
        }
    };
    var result_order = try resultOrder(allocator, sel, lp_arena, select_cols, is_aggregate, has_group_by, &hidden, lowering, &post);
    errdefer freeResultOrder(allocator, result_order);
    if (repeated) {
        // The count `rowsAsGroups` ranked last ranks nothing: it is how often each group's row is shown.
        const keys = result_order.keys;
        const ranked = try allocator.dupe(ast.OrderKey, keys[0 .. keys.len - 1]);
        result_order.repeat = keys[keys.len - 1].column;
        result_order.keys = ranked;
        allocator.free(keys);
    }
    if (sel.having) |having| {
        if (!is_aggregate) {
            diagnosticPrint("sql: HAVING needs an aggregate or GROUP BY\n", .{});
            return error.HavingNotSupported;
        }
        const arena = try post.get();
        var ctx: HavingBuilder(@TypeOf(sel)) = .{
            .allocator = allocator,
            .arena = arena,
            .sel = sel,
            .lp_arena = lp_arena,
            .select_cols = select_cols,
            .has_group_by = has_group_by,
            .hidden = &hidden,
            .lower = lowering,
            .post = &post,
        };
        const tree = try arena.create(ast.Having);
        tree.* = try ctx.build(having, 0);
        result_order.having = tree;
    }
    for (hidden.items) |h| any_derived = any_derived or h.role == .derived;
    result_order.post = any_derived;
    result_order.hidden = try hidden.toOwnedSlice(allocator);

    if (structured) {
        const owned = try lower.arena.create(syntax.Query);
        owned.* = try lowerQuery(&lower, root, select_cols, result_order, is_aggregate, has_group_by, namable);
        return .{
            .syntax = owned,
            .syntax_arena = syntax_owner,
            .table_name = table_name,
            .is_aggregate = is_aggregate,
            .select_str = null,
            .aggregate_str = if (is_aggregate) "" else null,
            .filter_str = null,
            .group_by_str = if (has_group_by) "" else null,
            .select_cols = select_cols,
            .result_order = result_order,
            .having_arena = post.owner,
        };
    }

    // Join result columns with ", "
    var joined_cols: std.ArrayList(u8) = .empty;
    errdefer joined_cols.deinit(allocator);
    for (columns_list.items, 0..) |col, idx| {
        if (idx > 0) try joined_cols.appendSlice(allocator, ", ");
        try joined_cols.appendSlice(allocator, col);
    }
    const columns_str = try joined_cols.toOwnedSlice(allocator);
    errdefer allocator.free(columns_str);

    // Extract WHERE filter clause if present
    var filter_str: ?[]const u8 = null;
    if (root.*.u.select.where) |where_node| {
        // A present WHERE must round-trip — never proceed filter-less (that
        // would scan everything and return confidently wrong data).
        const where_c = c.lp_ast_to_sql(where_node, lp_arena);
        if (where_c == null) return error.UnparseError;
        filter_str = try allocator.dupe(u8, std.mem.span(where_c));
    }
    errdefer if (filter_str) |fs| allocator.free(fs);

    // Extract GROUP BY clause if present
    var group_by_str: ?[]const u8 = null;
    if (has_group_by) {
        var group_by_list: std.ArrayList([]const u8) = .empty;
        defer {
            for (group_by_list.items) |col| allocator.free(col);
            group_by_list.deinit(allocator);
        }
        var j: usize = 0;
        while (j < @as(usize, @intCast(root.*.u.select.group_by.count))) : (j += 1) {
            const gb_node = root.*.u.select.group_by.items[j] orelse continue;
            const gb_c = c.lp_ast_to_sql(gb_node, lp_arena);
            if (gb_c == null) return error.UnparseError;
            const gb_sql = try allocator.dupe(u8, std.mem.span(gb_c));
            try group_by_list.append(allocator, gb_sql);
        }

        var joined_gb: std.ArrayList(u8) = .empty;
        errdefer joined_gb.deinit(allocator);
        for (group_by_list.items, 0..) |col, idx| {
            if (idx > 0) try joined_gb.appendSlice(allocator, ", ");
            try joined_gb.appendSlice(allocator, col);
        }
        group_by_str = try joined_gb.toOwnedSlice(allocator);
    }
    errdefer if (group_by_str) |gs| allocator.free(gs);

    var aggregate_str: []const u8 = columns_str;
    if (is_aggregate and has_group_by) {
        var agg_list: std.ArrayList([]const u8) = .empty;
        defer {
            for (agg_list.items) |col| allocator.free(col);
            agg_list.deinit(allocator);
        }
        i = 0;
        while (i < @as(usize, @intCast(root.*.u.select.result_columns.count))) : (i += 1) {
            const rc = root.*.u.select.result_columns.items[i] orelse continue;
            const info = try analyzeExpr(rc);
            if (!info.has_agg or select_cols[i].role == .derived) continue;
            const col_sql = try unparseResultColumn(rc, lp_arena, allocator);
            try agg_list.append(allocator, col_sql);
        }
        // Hidden ORDER BY aggregates follow, in order, so they are the calls after the SELECT list's.
        for (result_order.hidden, 0..) |h, n| if (h.role == .agg) {
            try agg_list.ensureUnusedCapacity(allocator, 1);
            agg_list.appendAssumeCapacity(try std.fmt.allocPrint(allocator, "{s} AS {s}{d}", .{ h.expr, hidden_alias, n }));
        };

        allocator.free(columns_str);
        if (agg_list.items.len == 0) {
            aggregate_str = try allocator.dupe(u8, "");
        } else {
            var joined_agg: std.ArrayList(u8) = .empty;
            errdefer joined_agg.deinit(allocator);
            for (agg_list.items, 0..) |col, idx| {
                if (idx > 0) try joined_agg.appendSlice(allocator, ", ");
                try joined_agg.appendSlice(allocator, col);
            }
            aggregate_str = try joined_agg.toOwnedSlice(allocator);
        }
    } else if (is_aggregate) {
        // Without GROUP BY every SELECT item is an aggregate or derived from them; the derived ones are the result
        // stage's, so the scan gets the aggregates, then the hidden ones that HAVING and derived columns read.
        var joined: std.ArrayList(u8) = .empty;
        errdefer joined.deinit(allocator);
        for (columns_list.items, 0..) |col, idx| {
            if (select_cols[idx].role == .derived) continue;
            if (joined.items.len > 0) try joined.appendSlice(allocator, ", ");
            try joined.appendSlice(allocator, col);
        }
        for (result_order.hidden, 0..) |h, n| if (h.role == .agg) {
            if (joined.items.len > 0) try joined.appendSlice(allocator, ", ");
            try joined.print(allocator, "{s} AS {s}{d}", .{ h.expr, hidden_alias, n });
        };
        aggregate_str = try joined.toOwnedSlice(allocator);
        allocator.free(columns_str);
    }

    if (is_aggregate) {
        return .{
            .table_name = table_name,
            .is_aggregate = true,
            .select_str = null,
            .aggregate_str = aggregate_str,
            .filter_str = filter_str,
            .group_by_str = group_by_str,
            .select_cols = select_cols,
            .result_order = result_order,
            .having_arena = post.owner,
        };
    }
    // `SELECT *` → no projection list → the engine's zero-copy passthrough
    // (byte-copy fast path), which is exactly zpq's surgical sweet spot.
    // A bare star can't be an aggregate, so this only reaches the plain path.
    if (std.mem.eql(u8, std.mem.trim(u8, columns_str, " "), "*")) {
        allocator.free(columns_str);
        freeSelectCols(allocator, select_cols);
        return .{
            .table_name = table_name,
            .is_aggregate = false,
            .select_str = null,
            .aggregate_str = null,
            .filter_str = filter_str,
            .result_order = result_order,
            .having_arena = post.owner,
        };
    }
    return .{
        .table_name = table_name,
        .is_aggregate = false,
        .select_str = columns_str,
        .aggregate_str = null,
        .filter_str = filter_str,
        .select_cols = select_cols,
        .result_order = result_order,
        .having_arena = post.owner,
    };
}

fn lowerQuery(lower: *Lower, root: *const c.LpNode, cols: []const ast.SelectColumn, order: ast.ResultOrder, aggregate: bool, grouped: bool, namable: []const bool) !syntax.Query {
    const a = lower.arena;
    const sel = root.u.select;
    const columns = try a.alloc(syntax.Column, cols.len);
    var calls: std.ArrayList(syntax.Aggregate) = .empty;
    var selected: std.ArrayList(syntax.SelectItem) = .empty;
    var star = false;
    for (cols, columns, 0..) |col, *out, i| {
        const node = selectExpr(sel, i) orelse return error.SqlParseError;
        out.* = .{ .display = try a.dupe(u8, col.expr), .alias = if (col.alias) |alias| try a.dupe(u8, alias) else null, .role = col.role, .post = col.post };
        if (col.role == .derived) {
            // Computed from the aggregates it reads, which are hidden columns: the scan has nothing for it.
        } else if (aggregate and (!grouped or col.role == .agg)) {
            try calls.append(a, try lower.aggregate(node, col.alias, col.expr));
        } else if (node.kind == c.LP_EXPR_STAR) {
            star = true;
        } else {
            out.expr = try lower.expression(node, 0);
            // A computed row column with no alias is named as DuckDB names it, where that is exact.
            if (!aggregate and out.alias == null and namable[i] and out.expr.? != .column) {
                if (sql_names.of(a, node)) |name| {
                    out.alias = name;
                } else |err| switch (err) {
                    error.Unnameable => {},
                    error.OutOfMemory => return error.OutOfMemory,
                }
            }
            if (!aggregate) try selected.append(a, .{ .expr = out.expr.?, .alias = out.alias });
        }
    }
    const hidden = try a.alloc(syntax.Column, order.hidden.len);
    for (order.hidden, hidden, lower.hidden.items, 0..) |col, *out, node, i| {
        out.* = .{ .display = try a.dupe(u8, col.expr), .role = col.role, .post = col.post };
        if (col.role == .agg) {
            const alias = try std.fmt.allocPrint(a, "{s}{d}", .{ hidden_alias, i });
            try calls.append(a, try lower.aggregate(node, alias, col.expr));
        } else if (col.role == .key) out.expr = try lower.expression(node, 0);
    }
    const keys = if (grouped) try a.alloc(syntax.SelectItem, @intCast(sel.group_by.count)) else null;
    if (keys) |items| for (items, 0..) |*out, i| {
        out.* = .{ .expr = try lower.expression(sel.group_by.items[i] orelse return error.SqlParseError, 0) };
    };
    return .{
        .aggregate = aggregate,
        .calls = calls.items,
        .keys = keys,
        .filter = if (sel.where) |node| try lower.predicate(node, 0) else null,
        .select = if (aggregate or star) null else selected.items,
        .columns = if (star) &.{} else columns,
        .hidden = hidden,
        .row_keys = lower.rows.items,
    };
}

/// The alias a hidden ORDER BY aggregate's call carries (followed by its position among the hidden terms): never
/// printed, as its result column is dropped once the rows are ranked.
pub const hidden_alias = "__zpq_order_";

/// ORDER BY / LIMIT / OFFSET as positions in the SELECT list. Only an aggregate's result rows are ordered: plain rows
/// stream out as they are read, and an aggregate without GROUP BY is one row, which a LIMIT may keep but not drop.
/// Under GROUP BY a term no SELECT column gives becomes a hidden result column (`ResultOrder.hidden`): an aggregate,
/// computed as a call of its own, or an expression of the GROUP BY keys.
pub fn resultOrder(
    allocator: std.mem.Allocator,
    sel: anytype,
    lp_arena: *c.arena_t,
    select_cols: []const ast.SelectColumn,
    is_aggregate: bool,
    has_group_by: bool,
    hidden: *std.ArrayList(ast.SelectColumn),
    lower: ?*Lower,
    post: *PostArena,
) !ast.ResultOrder {
    const n_terms: usize = @intCast(sel.order_by.count);
    var order: ast.ResultOrder = .{};
    if (sel.limit) |lim| {
        order.limit = try nonNegativeInt(lim.*.u.limit.count orelse return error.LimitNotSupported);
        if (lim.*.u.limit.offset) |off| order.offset = try nonNegativeInt(off);
    }
    if (!is_aggregate) {
        if (n_terms > 0) order.rows = try rowOrder(allocator, sel, lp_arena, select_cols, lower);
        return order;
    }

    const keys = try allocator.alloc(ast.OrderKey, n_terms);
    errdefer allocator.free(keys);
    for (keys, 0..) |*key, t| {
        const term = sel.order_by.items[t] orelse return error.SqlParseError;
        // The grammar spells NULLS FIRST as LP_SORT_ASC, NULLS LAST as LP_SORT_DESC, neither as LP_SORT_UNDEFINED.
        // NULLs sort last by default, in either direction, so only NULLS FIRST changes the order.
        const expr = term.*.u.order_term.expr orelse return error.SqlParseError;
        const column = try orderColumn(sel, lp_arena, select_cols, expr) orelse
            (select_cols.len + try hiddenTerm(allocator, sel, lp_arena, expr, has_group_by, .order_by, hidden, lower, select_cols.len, post));
        key.* = .{
            .column = column,
            .descending = term.*.u.order_term.direction == c.LP_SORT_DESC,
            .nulls_first = term.*.u.order_term.nulls == c.LP_SORT_ASC,
        };
    }
    order.keys = keys;
    return order;
}

const Clause = enum { order_by, having };

/// ORDER BY over plain rows: each term an expression of the input row (a column, arithmetic, a function, CASE),
/// written directly, through a SELECT alias or by position. No aggregate: there are no groups to rank.
fn rowOrder(
    allocator: std.mem.Allocator,
    sel: anytype,
    lp_arena: *c.arena_t,
    select_cols: []const ast.SelectColumn,
    lower: ?*Lower,
) ![]const ast.RowKey {
    const n_terms: usize = @intCast(sel.order_by.count);
    const keys = try allocator.alloc(ast.RowKey, n_terms);
    var made: usize = 0;
    errdefer {
        for (keys[0..made]) |k| allocator.free(k.expr);
        allocator.free(keys);
    }
    for (keys) |*key| {
        const term = sel.order_by.items[made] orelse return error.SqlParseError;
        var expr: *c.LpNode = term.*.u.order_term.expr orelse return error.SqlParseError;
        // A position or a SELECT alias stands for that item's expression.
        if (expr.kind == c.LP_EXPR_LITERAL_INT) {
            const pos = try nonNegativeInt(expr);
            if (pos < 1 or pos > select_cols.len) {
                diagnosticPrint("sql: ORDER BY position {d} is not in the SELECT list\n", .{pos});
                return error.OrderByNotSupported;
            }
            expr = selectExpr(sel, @intCast(pos - 1)) orelse return error.SqlParseError;
            if (expr.kind == c.LP_EXPR_STAR) {
                diagnosticPrint("sql: ORDER BY position {d} cannot refer to SELECT *\n", .{pos});
                return error.OrderByNotSupported;
            }
        } else if (orderName(expr)) {
            const name = std.mem.span(expr.u.column_ref.column);
            for (select_cols, 0..) |col, idx| if (col.alias) |alias| if (std.ascii.eqlIgnoreCase(alias, name)) {
                expr = selectExpr(sel, idx) orelse return error.SqlParseError;
                break;
            };
        }
        const info = try analyzeExpr(expr);
        if (info.has_agg or info.has_window or info.has_subquery) {
            const text = c.lp_ast_to_sql(expr, lp_arena);
            diagnosticPrint("sql: ORDER BY {s} over plain rows is not supported\n", .{std.mem.span(text)});
            return error.OrderByNotSupported;
        }
        const text_c = c.lp_ast_to_sql(expr, lp_arena);
        if (text_c == null) return error.UnparseError;
        if (lower) |l| try l.rows.append(l.arena, .{
            .expr = try l.expression(expr, 0),
            .display = try l.arena.dupe(u8, std.mem.span(text_c)),
            .descending = term.*.u.order_term.direction == c.LP_SORT_DESC,
            .nulls_first = term.*.u.order_term.nulls == c.LP_SORT_ASC,
        });
        key.* = .{
            .expr = try allocator.dupe(u8, std.mem.span(text_c)),
            .descending = term.*.u.order_term.direction == c.LP_SORT_DESC,
            .nulls_first = term.*.u.order_term.nulls == c.LP_SORT_ASC,
        };
        made += 1;
    }
    return keys;
}

/// The expression of SELECT item `i`, `*` excepted.
pub fn selectExpr(sel: anytype, i: usize) ?*c.LpNode {
    if (i >= @as(usize, @intCast(sel.result_columns.count))) return null;
    const rc = sel.result_columns.items[i] orelse return null;
    return if (rc.*.kind == c.LP_RESULT_COLUMN) rc.*.u.result_column.expr else rc;
}

/// The arena the post-aggregate expressions (and HAVING) of one query are built in; created when the first is needed.
/// `ParsedQuery.having_arena` takes it over.
pub const PostArena = struct {
    allocator: std.mem.Allocator,
    owner: ?*std.heap.ArenaAllocator = null,

    pub fn get(self: *PostArena) !std.mem.Allocator {
        if (self.owner == null) {
            const created = try self.allocator.create(std.heap.ArenaAllocator);
            created.* = .init(self.allocator);
            self.owner = created;
        }
        return self.owner.?.allocator();
    }

    pub fn deinit(self: *PostArena) void {
        if (self.owner) |owner| {
            owner.deinit();
            self.allocator.destroy(owner);
        }
        self.owner = null;
    }
};

/// Whether `node` is itself one aggregate call (`sum(x)`, `count(*)`), which the scan computes as it is: not an
/// expression over aggregates, which `PostBuilder` turns into a derived column.
pub fn isAggregateCall(node: *const c.LpNode) bool {
    if (node.kind != c.LP_EXPR_FUNCTION) return false;
    const name = std.mem.span(node.u.function.name orelse return false);
    return parser.isSqlAggName(name);
}

/// The names `unsupported` gives a post-aggregate expression: what stays refused, by name.
fn postUnsupported(lp_arena: *c.arena_t, node: *c.LpNode, what: []const u8) error{ UnparseError, PostAggNotSupported } {
    const text = c.lp_ast_to_sql(node, lp_arena);
    if (text == null) return error.UnparseError;
    diagnosticPrint("sql: {s} {s} over aggregates is not supported yet\n", .{ what, std.mem.span(text) });
    return error.PostAggNotSupported;
}

/// Builds the `ast.PostExpr` of an expression over aggregates, which the result stage evaluates once per group:
/// arithmetic (`+ - * /`) and `round` over aggregate calls and number literals. Each aggregate call it reads is
/// added to `hidden` (once, as written), so the scan computes it; the expression names it by result row column.
const PostBuilder = struct {
    allocator: std.mem.Allocator,
    arena: std.mem.Allocator,
    lp_arena: *c.arena_t,
    n_select: usize,
    hidden: *std.ArrayList(ast.SelectColumn),
    lower: ?*Lower,

    const Error = error{ OutOfMemory, UnparseError, PostAggNotSupported, PostAggregateTooDeep };
    const max_depth = limits.default.post_aggregate_depth;

    fn build(self: *PostBuilder, node: *c.LpNode, depth: u32) Error!*const ast.PostExpr {
        if (depth >= max_depth) return error.PostAggregateTooDeep;
        const out = try self.arena.create(ast.PostExpr);
        out.* = switch (node.kind) {
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => .{
                .number = try self.arena.dupe(u8, std.mem.span(node.u.literal.value)),
            },
            c.LP_EXPR_UNARY_OP => blk: {
                const operand = node.u.unary.operand orelse return postUnsupported(self.lp_arena, node, "the expression");
                switch (node.u.unary.op) {
                    c.LP_UOP_MINUS => break :blk .{ .neg = try self.build(operand, depth + 1) },
                    c.LP_UOP_PLUS => return self.build(operand, depth + 1),
                    else => return postUnsupported(self.lp_arena, node, "the operator in"),
                }
            },
            c.LP_EXPR_BINARY_OP => blk: {
                const op: ast.PostOp = switch (node.u.binary.op) {
                    c.LP_OP_ADD => .add,
                    c.LP_OP_SUB => .sub,
                    c.LP_OP_MUL => .mul,
                    c.LP_OP_DIV => .div,
                    else => return postUnsupported(self.lp_arena, node, "the operator in"),
                };
                const left = node.u.binary.left orelse return postUnsupported(self.lp_arena, node, "the expression");
                const right = node.u.binary.right orelse return postUnsupported(self.lp_arena, node, "the expression");
                break :blk .{ .binary = .{
                    .op = op,
                    .left = try self.build(left, depth + 1),
                    .right = try self.build(right, depth + 1),
                } };
            },
            c.LP_EXPR_FUNCTION => try self.call(node, depth),
            c.LP_EXPR_CAST => blk: {
                var constants: Lower = .{ .arena = self.arena, .lp_arena = self.lp_arena };
                if (try constants.resultNumber(node)) |number| break :blk number;
                if (sql_values.written.len == 0) return postUnsupported(self.lp_arena, node, "the expression");
                diagnosticPrint("sql: beside an aggregate or GROUP BY, a subquery in SELECT must give a number\n", .{});
                return error.PostAggNotSupported;
            },
            else => return postUnsupported(self.lp_arena, node, "the expression"),
        };
        return out;
    }

    fn call(self: *PostBuilder, node: *c.LpNode, depth: u32) Error!ast.PostExpr {
        const f = node.u.function;
        const name = std.mem.span(f.name orelse return postUnsupported(self.lp_arena, node, "the call"));
        if (isAggregateCall(node)) {
            // An AVG in an expression is read as `avg_state`: its pair has the exact sum and count, so the mean is the
            // type its argument gives it (a DECIMAL for a DECIMAL, else DOUBLE) once the column's lane says which.
            const mean = std.ascii.eqlIgnoreCase(name, "avg");
            const call_node = if (mean) try avgStateCopy(self.lp_arena, node) else node;
            const at = try hiddenAgg(self.allocator, self.lp_arena, call_node, self.hidden, self.lower);
            return .{ .col = .{ .column = self.n_select + at, .mean = mean } };
        }
        const is_abs = std.ascii.eqlIgnoreCase(name, "abs");
        const is_nullif = std.ascii.eqlIgnoreCase(name, "nullif");
        if (f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0 or
            !(std.ascii.eqlIgnoreCase(name, "round") or is_abs or is_nullif) or f.args.count < 1 or f.args.count > 2 or
            (is_abs and f.args.count != 1) or (is_nullif and f.args.count != 2))
            return postUnsupported(self.lp_arena, node, "the function in");
        const value = try self.build(f.args.items[0] orelse return postUnsupported(self.lp_arena, node, "the call"), depth + 1);
        if (is_abs) return .{ .abs = value };
        if (is_nullif) return .{ .nullif = .{
            .value = value,
            .other = try self.build(f.args.items[1] orelse return postUnsupported(self.lp_arena, node, "the call"), depth + 1),
        } };
        var digits: i32 = 0;
        if (f.args.count == 2) {
            digits = integerLiteral(f.args.items[1] orelse return postUnsupported(self.lp_arena, node, "the call")) orelse
                return postUnsupported(self.lp_arena, node, "a digit count that is no integer literal in");
        }
        return .{ .round = .{ .value = value, .digits = digits } };
    }

    /// `node` as a small integer literal (a minus sign folded in), or null.
    fn integerLiteral(node: *c.LpNode) ?i32 {
        var minus: usize = 0;
        var inner = node;
        while (inner.kind == c.LP_EXPR_UNARY_OP and inner.u.unary.op == c.LP_UOP_MINUS) : (minus += 1) inner = inner.u.unary.operand orelse return null;
        if (inner.kind != c.LP_EXPR_LITERAL_INT) return null;
        var v = std.fmt.parseInt(i32, std.mem.span(inner.u.literal.value), 10) catch return null;
        // DuckDB's own bound on a digit count's useful range; past it a result is the input or zero anyway.
        if (v > 1000) return null;
        for (0..minus) |_| v = std.math.negate(v) catch return null;
        return v;
    }
};

const avg_state_name = "avg_state\x00".*;

/// `avg(...)` as `avg_state(...)`: a copy of the call node, so the user's own is untouched.
fn avgStateCopy(lp_arena: *c.arena_t, node: *c.LpNode) error{OutOfMemory}!*c.LpNode {
    const copy: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_FUNCTION) orelse return error.OutOfMemory;
    copy.* = node.*;
    copy.u.function.name = @constCast(&avg_state_name);
    return copy;
}

/// Add the aggregate call `node` to `hidden` (once: the same call written alike is reused); its index there.
fn hiddenAgg(
    allocator: std.mem.Allocator,
    lp_arena: *c.arena_t,
    node: *c.LpNode,
    hidden: *std.ArrayList(ast.SelectColumn),
    lower: ?*Lower,
) !usize {
    const text_c = c.lp_ast_to_sql(node, lp_arena);
    if (text_c == null) return error.UnparseError;
    const text = std.mem.span(text_c);
    for (hidden.items, 0..) |h, i| if (h.role == .agg and std.mem.eql(u8, h.expr, text)) return i;
    try hidden.ensureUnusedCapacity(allocator, 1);
    hidden.appendAssumeCapacity(.{ .expr = try allocator.dupe(u8, text), .role = .agg });
    if (lower) |l| try l.hidden.append(l.arena, node);
    return hidden.items.len - 1;
}

/// Add ORDER BY or HAVING term `expr`, which names no SELECT column, to `hidden` (once: an equal term already there is
/// reused); its index there. Under GROUP BY such a term is an aggregate, an expression over aggregates (a derived
/// column, computed after the groups are complete) or an expression whose columns are all grouped; without GROUP BY,
/// HAVING may read an aggregate the SELECT list lacks, and ORDER BY nothing.
fn hiddenTerm(
    allocator: std.mem.Allocator,
    sel: anytype,
    lp_arena: *c.arena_t,
    expr: *c.LpNode,
    has_group_by: bool,
    clause: Clause,
    hidden: *std.ArrayList(ast.SelectColumn),
    lower: ?*Lower,
    n_select: usize,
    post: *PostArena,
) !usize {
    const text_c = c.lp_ast_to_sql(expr, lp_arena);
    if (text_c == null) return error.UnparseError;
    const text = std.mem.span(text_c);
    const name = if (clause == .order_by) "ORDER BY" else "HAVING";
    const info = try analyzeExpr(expr);
    const constant = clause == .having and !info.has_agg and !info.has_bare_col;
    if (!has_group_by and !constant and (clause == .order_by or !info.has_agg)) {
        diagnosticPrint("sql: {s} {s} must name a result column (by position, alias or expression)\n", .{ name, text });
        return if (clause == .order_by) error.OrderByNotSupported else error.ColumnMustBeGrouped;
    }
    if (info.has_window or info.has_subquery or info.has_func_distinct) {
        diagnosticPrint("sql: {s} {s} is not supported yet\n", .{ name, text });
        return if (clause == .order_by) error.OrderByNotSupported else error.HavingNotSupported;
    }
    if (!info.has_agg and info.has_bare_col and !try groupedExpr(allocator, sel, lp_arena, expr)) {
        diagnosticPrint("sql: {s} {s} must be in the GROUP BY list or aggregated\n", .{ name, text });
        return error.ColumnMustBeGrouped;
    }
    // Written alike, one slot: `ORDER BY count(*) DESC, count(*)` computes one aggregate.
    for (hidden.items, 0..) |h, i| if (std.mem.eql(u8, h.expr, text)) return i;
    if (constant or (info.has_agg and !isAggregateCall(expr))) {
        // The aggregates it reads are hidden columns of their own, added first.
        var builder: PostBuilder = .{
            .allocator = allocator,
            .arena = try post.get(),
            .lp_arena = lp_arena,
            .n_select = n_select,
            .hidden = hidden,
            .lower = lower,
        };
        const tree = try builder.build(expr, 0);
        try hidden.ensureUnusedCapacity(allocator, 1);
        hidden.appendAssumeCapacity(.{ .expr = try allocator.dupe(u8, text), .role = .derived, .post = tree });
        if (lower) |l| try l.hidden.append(l.arena, expr);
        return hidden.items.len - 1;
    }
    try hidden.ensureUnusedCapacity(allocator, 1);
    hidden.appendAssumeCapacity(.{ .expr = try allocator.dupe(u8, text), .role = if (info.has_agg) .agg else .key });
    if (lower) |l| try l.hidden.append(l.arena, expr);
    return hidden.items.len - 1;
}

/// Whether `node` reads a result: an aggregate or a column, not a constant.
fn isResult(node: *const c.LpNode) error{QueryTooDeep}!bool {
    const info = try analyzeExpr(node);
    return info.has_agg or info.has_bare_col;
}

/// Lowers a HAVING clause, its NOTs already at the leaves (`pushNotsDown`), to an `ast.Having` over result row
/// columns: each leaf compares one result (a SELECT column by alias or expression, else a hidden term) with a literal.
/// Chains build in a loop; only grouping recurses, bounded as the filter grammar bounds it.
pub fn HavingBuilder(comptime Sel: type) type {
    return struct {
        allocator: std.mem.Allocator,
        arena: std.mem.Allocator,
        sel: Sel,
        lp_arena: *c.arena_t,
        select_cols: []const ast.SelectColumn,
        has_group_by: bool,
        hidden: *std.ArrayList(ast.SelectColumn),
        lower: ?*Lower,
        post: *PostArena,

        const Self = @This();
        const max_depth = limits.default.having_depth;
        const Error = error{
            FilterTooDeep,
            PostAggregateTooDeep,
            HavingNotSupported,
            UnparseError,
            LimitNotSupported,
            OrderByNotSupported,
            ColumnMustBeGrouped,
            PostAggNotSupported,
            QueryTooDeep,
        } || std.mem.Allocator.Error;

        fn unsupported(self: *Self, node: *c.LpNode) error{ UnparseError, HavingNotSupported } {
            const text = c.lp_ast_to_sql(node, self.lp_arena);
            if (text == null) return error.UnparseError;
            diagnosticPrint("sql: HAVING {s} is not supported yet (compare an aggregate or key with a literal or another)\n", .{
                std.mem.span(text),
            });
            return error.HavingNotSupported;
        }

        pub fn build(self: *Self, node: *c.LpNode, depth: u32) Error!ast.Having {
            if (depth > max_depth) return error.FilterTooDeep;
            switch (node.kind) {
                c.LP_EXPR_LITERAL_BOOL => return if (std.ascii.eqlIgnoreCase(std.mem.span(node.u.literal.value), "true"))
                    .{ .all = &.{} }
                else
                    .{ .any = &.{} },
                c.LP_EXPR_BINARY_OP => {
                    const op = node.u.binary.op;
                    if (op == c.LP_OP_AND or op == c.LP_OP_OR) return self.chain(node, op, depth);
                    const left = node.u.binary.left orelse return self.unsupported(node);
                    const right = node.u.binary.right orelse return self.unsupported(node);
                    if (op == c.LP_OP_IS or op == c.LP_OP_ISNOT) {
                        if (right.*.kind != c.LP_EXPR_LITERAL_NULL) return self.unsupported(node);
                        return .{ .null_check = .{ .column = try self.term(left), .is_not = op == c.LP_OP_ISNOT } };
                    }
                    const cmp: ast.CmpOp = switch (op) {
                        c.LP_OP_EQ => .eq,
                        c.LP_OP_NE => .ne,
                        c.LP_OP_LT => .lt,
                        c.LP_OP_LE => .le,
                        c.LP_OP_GT => .gt,
                        c.LP_OP_GE => .ge,
                        else => return self.unsupported(node),
                    };
                    const reads_left = try isResult(left);
                    if (!reads_left and !(try isResult(right))) return self.unsupported(node);
                    if (try self.literal(left)) |lit| {
                        return .{ .cmp = .{
                            .column = try self.term(right),
                            .op = cmp.flip(),
                            .literal = lit,
                            .in = try self.common(),
                        } };
                    }
                    return self.leaf(try self.term(left), cmp, right, try self.common());
                },
                c.LP_EXPR_UNARY_OP => {
                    if (node.u.unary.op != c.LP_UOP_NOT) return self.unsupported(node);
                    const inner = try self.build(node.u.unary.operand orelse return self.unsupported(node), depth + 1);
                    return inner.negated(self.arena);
                },
                c.LP_EXPR_BETWEEN => {
                    const b = node.u.between;
                    const column = try self.term(b.expr orelse return self.unsupported(node));
                    const terms = try self.arena.alloc(ast.Having, 2);
                    const in = try self.common();
                    terms[0] = try self.leaf(column, .ge, b.low orelse return self.unsupported(node), in);
                    terms[1] = try self.leaf(column, .le, b.high orelse return self.unsupported(node), in);
                    const range: ast.Having = .{ .all = terms };
                    return if (b.is_not != 0) range.negated(self.arena) else range;
                },
                c.LP_EXPR_IN => {
                    const in = node.u.in;
                    const one = try self.common();
                    if (in.select != null or in.values.count == 0) return self.unsupported(node);
                    const column = try self.term(in.expr orelse return self.unsupported(node));
                    const terms = try self.arena.alloc(ast.Having, @intCast(in.values.count));
                    for (terms, 0..) |*t, i| {
                        t.* = try self.leaf(column, .eq, in.values.items[i] orelse return self.unsupported(node), one);
                    }
                    const list: ast.Having = .{ .any = terms };
                    return if (in.is_not != 0) list.negated(self.arena) else list;
                },
                else => return self.unsupported(node),
            }
        }

        /// A chain of one operator, its operands gathered with a stack rather than recursion: left-deep chains of any
        /// length cost no parse depth.
        fn chain(self: *Self, node: *c.LpNode, op: anytype, depth: u32) Error!ast.Having {
            var stack: std.ArrayList(*c.LpNode) = .empty;
            defer stack.deinit(self.allocator);
            var operands: std.ArrayList(ast.Having) = .empty;
            try stack.append(self.allocator, node);
            while (stack.pop()) |n| {
                if (n.kind == c.LP_EXPR_BINARY_OP and n.u.binary.op == op) {
                    try stack.append(self.allocator, n.u.binary.right orelse return self.unsupported(n));
                    try stack.append(self.allocator, n.u.binary.left orelse return self.unsupported(n));
                    continue;
                }
                try operands.append(self.arena, try self.build(n, depth + 1));
            }
            return if (op == c.LP_OP_AND) .{ .all = operands.items } else .{ .any = operands.items };
        }

        /// Result `column` against `node`: a literal, another result, or an expression over results and numbers.
        fn leaf(self: *Self, column: usize, op: ast.CmpOp, node: *c.LpNode, in: *ast.Having.Common) !ast.Having {
            if (try self.literal(node)) |lit|
                return .{ .cmp = .{ .column = column, .op = op, .literal = lit, .in = in } };
            return .{ .cmp_col = .{ .left = column, .op = op, .right = try self.term(node), .in = in } };
        }

        fn common(self: *Self) !*ast.Having.Common {
            const in = try self.arena.create(ast.Having.Common);
            in.* = .{};
            return in;
        }

        /// `node` as a HAVING literal, or null when it is none: a number (a minus sign folded in), a string, a boolean,
        /// NULL, or a cast of one.
        fn literal(self: *Self, node: *c.LpNode) !?ast.HavingLiteral {
            switch (node.kind) {
                c.LP_EXPR_LITERAL_BOOL => return .{ .moment = .{
                    .type = .boolean,
                    .v = @intFromBool(std.ascii.eqlIgnoreCase(std.mem.span(node.u.literal.value), "true")),
                } },
                c.LP_EXPR_CAST => {
                    if (Lower.constantIsNull(node) == true) return .null;
                    var constants: Lower = .{ .arena = self.arena, .lp_arena = self.lp_arena };
                    return switch (constants.constant(node) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else null) {
                        .typed_int => |i| .{ .number = try std.fmt.allocPrint(self.arena, "{d}", .{i.v}) },
                        .typed_dec => |d| .{ .number = try d.v.format(self.arena) },
                        .double => |text| .{ .number = text },
                        .text => |text| .{ .string = try self.arena.dupe(u8, text) },
                        .boolean => |b| .{ .moment = .{ .type = .boolean, .v = @intFromBool(b) } },
                        .date => |m| .{ .moment = .{ .type = .date, .v = m.days } },
                        .timestamp => |m| .{ .moment = .{ .type = .timestamp, .v = @as(i64, m.days) * std.time.us_per_day + m.micros } },
                        else => null,
                    };
                },
                c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => {
                    return .{ .number = try self.arena.dupe(u8, std.mem.span(node.u.literal.value)) };
                },
                c.LP_EXPR_LITERAL_STRING => return .{ .string = try self.arena.dupe(u8, std.mem.span(node.u.literal.value)) },
                c.LP_EXPR_LITERAL_NULL => return .null,
                c.LP_EXPR_UNARY_OP => {
                    if (node.u.unary.op != c.LP_UOP_MINUS) return null;
                    const operand = node.u.unary.operand orelse return null;
                    if (operand.*.kind != c.LP_EXPR_LITERAL_INT and operand.*.kind != c.LP_EXPR_LITERAL_FLOAT) return null;
                    const text = std.mem.span(operand.*.u.literal.value);
                    return .{ .number = try std.fmt.allocPrint(self.arena, "-{s}", .{text}) };
                },
                else => return null,
            }
        }

        /// The result row column a HAVING operand reads: a SELECT column it names, else a hidden term.
        fn term(self: *Self, node: *c.LpNode) !usize {
            // The tested operand names a result; an integer here is a value, never an ORDER BY-style position
            // (`HAVING 1 IN (2, 3)` kept the groups whose first column was 2 or 3).
            switch (node.kind) {
                c.LP_EXPR_LITERAL_INT,
                c.LP_EXPR_LITERAL_FLOAT,
                c.LP_EXPR_LITERAL_STRING,
                c.LP_EXPR_LITERAL_NULL,
                c.LP_EXPR_LITERAL_BOOL,
                c.LP_EXPR_LITERAL_BLOB,
                => {
                    diagnosticPrint("sql: HAVING tests a literal; it compares a result or key with literals\n", .{});
                    return error.HavingNotSupported;
                },
                else => {},
            }
            if (try orderColumn(self.sel, self.lp_arena, self.select_cols, node)) |i| return i;
            return self.select_cols.len + try hiddenTerm(
                self.allocator,
                self.sel,
                self.lp_arena,
                node,
                self.has_group_by,
                .having,
                self.hidden,
                self.lower,
                self.select_cols.len,
                self.post,
            );
        }
    };
}

/// The SELECT-list position an ORDER BY term names: a 1-based position, an alias, or an expression written as in the
/// SELECT list (a column reference matching as GROUP BY matches it). An alias wins over a column of the same name.
/// Null for an expression no SELECT column gives.
fn orderColumn(sel: anytype, lp_arena: *c.arena_t, select_cols: []const ast.SelectColumn, expr: *c.LpNode) !?usize {
    if (expr.kind == c.LP_EXPR_LITERAL_INT) {
        const pos = try nonNegativeInt(expr);
        if (pos >= 1 and pos <= select_cols.len) return @intCast(pos - 1);
        diagnosticPrint("sql: ORDER BY position {d} is not in the SELECT list\n", .{pos});
        return error.OrderByNotSupported;
    }
    if (orderName(expr)) {
        const name = std.mem.span(expr.u.column_ref.column);
        for (select_cols, 0..) |col, idx| {
            if (col.alias) |alias| if (std.ascii.eqlIgnoreCase(alias, name)) return idx;
        }
    }
    const expr_c = c.lp_ast_to_sql(expr, lp_arena);
    if (expr_c == null) return error.UnparseError;
    const text = std.mem.span(expr_c);
    var idx: usize = 0;
    for (0..@intCast(sel.result_columns.count)) |i| {
        const rc = sel.result_columns.items[i] orelse continue;
        const rc_expr = if (rc.*.kind == c.LP_RESULT_COLUMN) rc.*.u.result_column.expr else rc;
        if (sameColumnRef(expr, rc_expr) orelse std.mem.eql(u8, text, select_cols[idx].expr)) return idx;
        idx += 1;
    }
    // Spelled with other letter case (`count(*)` for `COUNT(*)`): the one item that matches so, if only one does.
    var found: ?usize = null;
    for (select_cols, 0..) |col, i| if (sameExprText(text, col.expr)) {
        if (found != null) {
            found = null;
            break;
        }
        found = i;
    };
    return found;
}

/// A LIMIT, OFFSET or ORDER BY position, which must be a plain non-negative integer literal.
fn nonNegativeInt(node: *const c.LpNode) !u64 {
    if (node.kind == c.LP_EXPR_LITERAL_INT) {
        if (std.fmt.parseInt(u64, std.mem.span(node.u.literal.value), 10)) |v| return v else |_| {}
    }
    diagnosticPrint("sql: LIMIT, OFFSET and ORDER BY positions must be non-negative integer literals\n", .{});
    return error.LimitNotSupported;
}

/// Whether two column references name the same segments, ignoring case and quoting (`"r"."v"` is `r.v`): which
/// column each binds is the engine's to decide, as the text both unparsed to once was. Null unless both are column
/// references.
fn sameColumnRef(a: *const c.LpNode, other: *const c.LpNode) ?bool {
    if (a.kind != c.LP_EXPR_COLUMN_REF or other.kind != c.LP_EXPR_COLUMN_REF) return null;
    const x = &a.u.column_ref;
    const y = &other.u.column_ref;
    return partEql(x.schema, y.schema) and partEql(x.table, y.table) and partEql(x.column, y.column);
}

fn partEql(a: [*c]const u8, b: [*c]const u8) bool {
    if (a == null or b == null) return a == null and b == null;
    return std.ascii.eqlIgnoreCase(std.mem.span(a), std.mem.span(b));
}

/// Rewrite each GROUP BY integer constant into the SELECT item at that 1-based position, as DuckDB binds `GROUP BY 1`.
/// A name a SELECT alias gives binds in the engine, which knows whether a column of the name wins
/// (`expr_parser.parseGroupByOf`).
fn substituteGroupRefs(sel: anytype) !void {
    const n_cols: usize = @intCast(sel.result_columns.count);
    for (0..@intCast(sel.group_by.count)) |g| {
        const term = sel.group_by.items[g] orelse continue;
        if (term.*.kind != c.LP_EXPR_LITERAL_INT) continue;
        const pos = std.fmt.parseInt(u64, std.mem.span(term.*.u.literal.value), 10) catch 0;
        if (pos < 1 or pos > n_cols) {
            diagnosticPrint("sql: GROUP BY position {s} is not in the SELECT list\n", .{std.mem.span(term.*.u.literal.value)});
            return error.ColumnMustBeGrouped;
        }
        const rc = sel.result_columns.items[@intCast(pos - 1)] orelse return error.SqlParseError;
        const expr = if (rc.*.kind == c.LP_RESULT_COLUMN) rc.*.u.result_column.expr orelse return error.SqlParseError else rc;
        if ((try analyzeExpr(expr)).has_agg) {
            diagnosticPrint("sql: GROUP BY cannot refer to an aggregate\n", .{});
            return error.AggregateInGroupBy;
        }
        sel.group_by.items[g] = expr;
    }
}

/// Whether `expr` is one of the GROUP BY terms: the same column reference (case and quoting aside, as the engine
/// binds names) or the same expression text.
fn groupedExpr(allocator: std.mem.Allocator, sel: anytype, lp_arena: *c.arena_t, expr: *c.LpNode) !bool {
    _ = allocator;
    const expr_c = c.lp_ast_to_sql(expr, lp_arena);
    if (expr_c == null) return error.UnparseError;
    const a = stripQuotes(std.mem.trim(u8, std.mem.span(expr_c), " "));
    for (0..@intCast(sel.group_by.count)) |g| {
        const gb_node = sel.group_by.items[g] orelse continue;
        if (try sameTerm(lp_arena, expr, a, gb_node)) return true;
        // A term naming a SELECT alias may stand for that item's expression (the engine decides; see
        // `substituteGroupRefs`).
        if (gb_node.*.kind != c.LP_EXPR_COLUMN_REF or gb_node.*.u.column_ref.table != null) continue;
        const name = std.mem.span(gb_node.*.u.column_ref.column);
        for (0..@intCast(sel.result_columns.count)) |i| {
            const rc = sel.result_columns.items[i] orelse continue;
            if (rc.*.kind != c.LP_RESULT_COLUMN or rc.*.u.result_column.alias == null) continue;
            if (!aliasIs(std.mem.span(rc.*.u.result_column.alias), name)) continue;
            if (try sameTerm(lp_arena, expr, a, rc.*.u.result_column.expr orelse continue)) return true;
        }
    }
    return false;
}

/// `GROUP BY k ORDER BY k * 2`: the term reads only grouped columns, so it has one value per group, but the engine binds
/// an ORDER BY term to a result column or a GROUP BY key. Adding the expression to GROUP BY as one more key makes it
/// the latter and cannot change the groups, as it is a function of the keys already there.
fn orderTermsAsKeys(allocator: std.mem.Allocator, root: *c.LpNode, lp_arena: *c.arena_t) !void {
    const sel = &root.*.u.select;
    for (0..@intCast(sel.order_by.count)) |t| {
        const term = sel.order_by.items[t] orelse continue;
        const expr: *c.LpNode = term.*.u.order_term.expr orelse continue;
        if (expr.kind == c.LP_EXPR_LITERAL_INT or expr.kind == c.LP_EXPR_COLUMN_REF) continue;
        const info = try analyzeExpr(expr);
        if (info.has_agg or info.has_window or info.has_subquery or !info.has_bare_col) continue;
        if (try groupedExpr(allocator, sel.*, lp_arena, expr)) continue;
        // A term a SELECT item already spells is that column, not a new key.
        const text_c = c.lp_ast_to_sql(expr, lp_arena);
        if (text_c == null) return error.UnparseError;
        var selected = false;
        for (0..@intCast(sel.result_columns.count)) |i| {
            const item = selectExpr(sel.*, i) orelse continue;
            const item_c = c.lp_ast_to_sql(item, lp_arena);
            if (item_c != null and sameExprText(std.mem.span(text_c), std.mem.span(item_c))) selected = true;
        }
        if (selected or !try columnsGrouped(allocator, sel.*, lp_arena, expr)) continue;
        try pushGroupTerm(sel, lp_arena, expr);
    }
}

/// Whether every column `expr` reads is a GROUP BY term, or sits in a subexpression that is one.
fn columnsGrouped(allocator: std.mem.Allocator, sel: anytype, lp_arena: *c.arena_t, expr: *c.LpNode) !bool {
    const Visit = struct {
        allocator: std.mem.Allocator,
        sel: @TypeOf(sel),
        arena: *c.arena_t,
        all: bool = true,
        failed: bool = false,

        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const is_column = node.*.kind == c.LP_EXPR_COLUMN_REF;
            // A subexpression that is a GROUP BY term (`n - 10` under GROUP BY n - 10) is one value per group, whatever
            // columns it reads; the columns of anything else must each be a term.
            const grouped = groupedExpr(self.allocator, self.sel, self.arena, node) catch {
                self.failed = true;
                return 2;
            };
            if (grouped) return 1;
            if (!is_column) return 0;
            self.all = false;
            return 2;
        }
    };
    var state: Visit = .{ .allocator = allocator, .sel = sel, .arena = lp_arena };
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
    if (c.lp_ast_walk(expr, &visitor) != 0) return error.OutOfMemory;
    if (state.failed) return error.UnparseError;
    return state.all;
}

/// Whether `expr` (unparsed as `text`, quotes stripped) is the term `other`: the same column reference, case and
/// quoting aside, or the same expression text.
pub fn sameTerm(lp_arena: *c.arena_t, expr: *c.LpNode, text: []const u8, other: *c.LpNode) !bool {
    if (sameColumnRef(expr, other)) |same| return same;
    const other_c = c.lp_ast_to_sql(other, lp_arena);
    if (other_c == null) return error.UnparseError;
    return sameExprText(text, stripQuotes(std.mem.trim(u8, std.mem.span(other_c), " ")));
}

/// Reject a SELECT item that reads a column outside an aggregate unless it is a GROUP BY term. The engine binds the
/// items again, structurally against the bound keys; this catches what plainly cannot bind before any file opens.
fn validateGroupBy(allocator: std.mem.Allocator, sel: anytype, lp_arena: *c.arena_t) !void {
    for (0..@intCast(sel.result_columns.count)) |i| {
        const rc = sel.result_columns.items[i] orelse continue;
        if (!(try analyzeExpr(rc)).has_bare_col) continue;
        const expr_node = rc.*.u.result_column.expr orelse continue;
        if (!try groupedExpr(allocator, sel, lp_arena, expr_node)) {
            const expr_c = c.lp_ast_to_sql(expr_node, lp_arena);
            diagnosticPrint("sql: result column '{s}' must be in the GROUP BY list\n", .{std.mem.span(expr_c)});
            return error.ColumnMustBeGrouped;
        }
    }
}

test "sql_parser basic select" {
    const allocator = std.testing.allocator;
    const q = try parseSqlQuery(allocator, "SELECT a, b + c AS sum_val FROM 'test.parquet' WHERE a > 10");
    defer q.deinit(allocator);

    try std.testing.expectEqualStrings("test.parquet", q.table_name);
    try std.testing.expect(!q.is_aggregate);
    try std.testing.expectEqualStrings("a, b + c AS sum_val", q.select_str.?);
    try std.testing.expectEqualStrings("a > 10", q.filter_str.?);
    try std.testing.expect(q.aggregate_str == null);
}

test "the grammar reads //, TRY_CAST, POSITION, EXTRACT and SUBSTRING, and nothing inside a string, comment or name" {
    const allocator = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, select: []const u8 }{
        .{ .sql = "SELECT a // 7 AS q FROM 't.parquet'", .select = "\"//\"(a, 7) AS q" },
        .{ .sql = "SELECT a // b // c FROM 't.parquet'", .select = "\"//\"(\"//\"(a, b), c)" },
        .{ .sql = "SELECT x * y // 3 FROM 't.parquet'", .select = "\"//\"(x * y, 3)" },
        .{ .sql = "SELECT 1 + x // 2 FROM 't.parquet'", .select = "1 + \"//\"(x, 2)" },
        .{ .sql = "SELECT -7 // 2, x // -2 FROM 't.parquet'", .select = "\"//\"(-7, 2), \"//\"(x, -2)" },
        .{ .sql = "SELECT (a + b) // (c - d) FROM 't.parquet'", .select = "\"//\"(a + b, c - d)" },
        .{ .sql = "SELECT a // 2 * 3 FROM 't.parquet'", .select = "\"//\"(a, 2) * 3" },
        .{ .sql = "SELECT try_cast(x AS INT) FROM 't.parquet'", .select = "TRY_CAST(x AS INT)" },
        .{ .sql = "SELECT TRY_CAST ( a + 1 AS DOUBLE ) AS y FROM 't.parquet'", .select = "TRY_CAST(a + 1 AS DOUBLE) AS y" },
        .{ .sql = "SELECT try_cast(try_cast(x AS INT) AS DOUBLE) FROM 't.parquet'", .select = "TRY_CAST(TRY_CAST(x AS INT) AS DOUBLE)" },
        .{ .sql = "SELECT position('a' IN s), POSITION ( 'b'\nin d) FROM 't.parquet'", .select = "strpos(s, 'a'), strpos(d, 'b')" },
        .{ .sql = "SELECT position('x' IN lower(s || ' in ')) FROM 't.parquet'", .select = "strpos(lower(s || ' in '), 'x')" },
        .{ .sql = "SELECT position('a' IN position('b' IN s)) FROM 't.parquet'", .select = "strpos(strpos(s, 'b'), 'a')" },
        .{ .sql = "SELECT extract(minute FROM t) AS m, EXTRACT ( year\nfrom d) FROM 't.parquet'", .select = "date_part('minute', t) AS m, date_part('year', d)" },
        .{ .sql = "SELECT EXTRACT('year' FROM d), extract(\"month\" from d) FROM 't.parquet'", .select = "date_part('year', d), date_part('month', d)" },
        .{ .sql = "SELECT substring(s FROM 2 FOR 3), SUBSTRING (s From 2), substring(s FOR 4), substring(s, 2, 3) FROM 't.parquet'", .select = "substring(s, 2, 3), SUBSTRING(s, 2), substring(s, 1, 4), substring(s, 2, 3)" },
        .{ .sql = "SELECT substring(substring(s FROM 1 FOR 5) FROM 2) FROM 't.parquet'", .select = "substring(substring(s, 1, 5), 2)" },
        // A name that is a keyword form's word, with no `(` after it, is a name.
        .{ .sql = "SELECT position, extract, substring, try_cast FROM 't.parquet' WHERE position = 1", .select = "position, extract, substring, try_cast" },
        // Inside text, a comment or a name they are what they were.
        .{ .sql = "SELECT '// x', 'try_cast(x AS INT)' FROM 't.parquet'", .select = "\'// x\', \'try_cast(x AS INT)\'" },
        .{ .sql = "SELECT a /* // b */ FROM 't.parquet'", .select = "a" },
        .{ .sql = "SELECT a -- // b\nFROM 't.parquet'", .select = "a" },
        .{ .sql = "SELECT \"a//b\", \"try_cast\", my_try_cast FROM 't.parquet'", .select = "\"a//b\", \"try_cast\", my_try_cast" },
    };
    for (cases) |case| {
        const q = parseSqlQuery(allocator, case.sql) catch |err| {
            std.debug.print("{s}: {s}\n", .{ case.sql, @errorName(err) });
            return err;
        };
        defer q.deinit(allocator);
        try std.testing.expectEqualStrings(case.select, q.select_str.?);
    }
    // No operand, or a call with no AS, is a syntax error, as it was.
    for ([_][]const u8{
        "SELECT a // FROM 't.parquet'",
        "SELECT // 2 FROM 't.parquet'",
        "SELECT try_cast(x) FROM 't.parquet'",
        "SELECT a / / 2 FROM 't.parquet'",
        "SELECT position(s) FROM 't.parquet'",
        "SELECT position('a', s) FROM 't.parquet'",
        "SELECT extract(x) FROM 't.parquet'",
        "SELECT substring(s FROM) FROM 't.parquet'",
    }) |sql| try std.testing.expectError(error.SqlParseError, parseSqlQuery(allocator, sql));
}

test "a number with digit separators is the number without them, and a misplaced separator is refused" {
    const allocator = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, filter: []const u8 }{
        .{ .sql = "SELECT a FROM 't.parquet' WHERE a < 1_000", .filter = "a < 1000" },
        .{ .sql = "SELECT a FROM 't.parquet' WHERE a < 1_0.5", .filter = "a < 10.5" },
        .{ .sql = "SELECT a FROM 't.parquet' WHERE a < 1_000e1_0", .filter = "a < 1000e10" },
        .{ .sql = "SELECT a FROM 't.parquet' WHERE d > .5_5", .filter = "d > .55" },
    };
    for (cases) |case| {
        const q = try parseSqlQuery(allocator, case.sql);
        defer q.deinit(allocator);
        try std.testing.expectEqualStrings(case.filter, q.filter_str.?);
    }
    for ([_][]const u8{ "1__0", "1_", "1_.5", "1._5", "0x1_F" }) |lit| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT a FROM 't.parquet' WHERE a < {s}", .{lit});
        defer allocator.free(sql);
        if (parseSqlQuery(allocator, sql)) |q| {
            q.deinit(allocator);
            return error.TestExpectedError;
        } else |_| {}
    }
}

test "sql_parser rejects unsupported clauses instead of silently dropping them" {
    const a = std.testing.allocator;
    // Each of these previously parsed and SILENTLY ignored the clause →
    // a confidently wrong answer. They must error with a named clause now.
    // GROUP BY y: x is aggregated, y is not but y is in GROUP BY, so it's valid:
    const q_gb = try parseSqlQuery(a, "SELECT sum(x) AS s FROM 't' GROUP BY y");
    defer q_gb.deinit(a);
    try std.testing.expectEqualStrings("y", q_gb.group_by_str.?);
    try std.testing.expectEqualStrings("sum(x) AS s", q_gb.aggregate_str.?);

    const q_gb_mixed = try parseSqlQuery(a, "SELECT y, sum(x) AS s FROM 't' GROUP BY y");
    defer q_gb_mixed.deinit(a);
    try std.testing.expectEqualStrings("sum(x) AS s", q_gb_mixed.aggregate_str.?);
    try std.testing.expectEqual(@as(usize, 2), q_gb_mixed.select_cols.len);
    try std.testing.expectEqualStrings("y", q_gb_mixed.select_cols[0].expr);
    try std.testing.expect(q_gb_mixed.select_cols[0].alias == null);
    try std.testing.expectEqualStrings("sum(x)", q_gb_mixed.select_cols[1].expr);
    try std.testing.expectEqualStrings("s", q_gb_mixed.select_cols[1].alias.?);

    const sorted = try parseSqlQuery(a, "SELECT x FROM 't' ORDER BY x");
    defer sorted.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), sorted.result_order.rows.len);
    const limited = try parseSqlQuery(a, "SELECT x FROM 't' LIMIT 5");
    defer limited.deinit(a);
    try std.testing.expectEqual(@as(?u64, 5), limited.result_order.limit);
    try std.testing.expectError(error.DistinctNotSupported, parseSqlQuery(a, "SELECT DISTINCT * FROM 't'"));
    try std.testing.expectError(error.DistinctNotSupported, parseSqlQuery(a, "SELECT DISTINCT count(*) AS c FROM 't'"));
    try std.testing.expectError(error.DistinctNotSupported, parseSqlQuery(a, "SELECT DISTINCT y, sum(x) AS s FROM 't' GROUP BY y"));
    try std.testing.expectError(error.DistinctNotSupported, parseSqlQuery(a, "SELECT DISTINCT ON (y) y, x FROM 't'"));
    try std.testing.expectError(error.HavingNotSupported, parseSqlQuery(a, "SELECT x FROM 't' HAVING x > 1"));
    try std.testing.expectError(error.MixedSelectNotSupported, parseSqlQuery(a, "SELECT y, sum(x) AS s FROM 't'"));
    try std.testing.expectError(error.UnsupportedStatement, parseSqlQuery(a, "SELECT x FROM 't' UNION SELECT x FROM 'u'"));
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, "SELECT y, sum(x) AS s FROM 't' GROUP BY z"));
}

test "sql_parser: DISTINCT, GROUP BY ALL and an ORDER BY expression of the keys are GROUP BY" {
    const a = std.testing.allocator;
    const distinct = try parseSqlQuery(a, "SELECT DISTINCT x, y + 1 AS z, x FROM 't' ORDER BY z");
    defer distinct.deinit(a);
    try std.testing.expect(distinct.is_aggregate);
    try std.testing.expectEqualStrings("x, y + 1", distinct.group_by_str.?);
    try std.testing.expectEqual(@as(usize, 3), distinct.select_cols.len);
    try std.testing.expectEqual(ast.SelectColumn.Role.key, distinct.select_cols[1].role);

    const all = try parseSqlQuery(a, "SELECT g, n - 1 AS m, count(*) AS c FROM 't' GROUP BY ALL");
    defer all.deinit(a);
    try std.testing.expectEqualStrings("g, n - 1", all.group_by_str.?);
    try std.testing.expectEqualStrings("count(*) AS c", all.aggregate_str.?);

    // Only aggregates: one group, as with no GROUP BY at all.
    const none = try parseSqlQuery(a, "SELECT count(*) AS c FROM 't' GROUP BY ALL");
    defer none.deinit(a);
    try std.testing.expect(none.group_by_str == null);

    // `k * 2` reads only a grouped column: one value per group, so it joins the keys.
    const ordered = try parseSqlQuery(a, "SELECT k, count(*) AS c FROM 't' GROUP BY k ORDER BY k * 2 DESC");
    defer ordered.deinit(a);
    try std.testing.expectEqualStrings("k, k * 2", ordered.group_by_str.?);
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, "SELECT k, count(*) AS c FROM 't' GROUP BY k ORDER BY j * 2"));
}

test "sql_parser: NULLS FIRST reaches the order keys and NULLS LAST is the default" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY y NULLS FIRST, c DESC NULLS LAST");
    defer q.deinit(a);
    try std.testing.expectEqualSlices(ast.OrderKey, &.{
        .{ .column = 0, .descending = false, .nulls_first = true },
        .{ .column = 1, .descending = true, .nulls_first = false },
    }, q.result_order.keys);
    const rows = try parseSqlQuery(a, "SELECT x FROM 't' ORDER BY x DESC NULLS FIRST");
    defer rows.deinit(a);
    try std.testing.expect(rows.result_order.rows[0].nulls_first and rows.result_order.rows[0].descending);
}

test "sql_parser resolves ORDER BY / LIMIT / OFFSET against the result columns" {
    const a = std.testing.allocator;
    const Key = ast.OrderKey;
    const Case = struct { sql: []const u8, keys: []const Key, limit: ?u64 = null, offset: u64 = 0 };
    const cases = [_]Case{
        // By alias, DESC; by position; by the expression as written; a column of the same name loses to the alias.
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY c DESC LIMIT 10", .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        .{ .sql = "SELECT y, count(*) FROM 't' GROUP BY y ORDER BY 2 DESC, 1", .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } } },
        .{ .sql = "SELECT y, count(*) FROM 't' GROUP BY y ORDER BY count(*) DESC", .keys = &.{.{ .column = 1, .descending = true }} },
        // Other letter case still names the one item it can.
        .{ .sql = "SELECT y, COUNT(*) FROM 't' GROUP BY y ORDER BY count(*) DESC", .keys = &.{.{ .column = 1, .descending = true }} },
        .{ .sql = "SELECT Y, sum(x) AS y FROM 't' GROUP BY Y ORDER BY y", .keys = &.{.{ .column = 1, .descending = false }} },
        // A column reference matches as GROUP BY matches it: case and quoting aside.
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY \"Y\" ASC NULLS LAST", .keys = &.{.{ .column = 0, .descending = false }} },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY c LIMIT 10 OFFSET 1000", .keys = &.{.{ .column = 1, .descending = false }}, .limit = 10, .offset = 1000 },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y LIMIT 5", .keys = &.{}, .limit = 5 },
        // One aggregate row: ordering it is a no-op, and a LIMIT may keep it.
        .{ .sql = "SELECT count(*) AS c FROM 't' ORDER BY c LIMIT 1", .keys = &.{.{ .column = 0, .descending = false }}, .limit = 1 },
    };
    for (cases) |case| {
        const q = try parseSqlQuery(a, case.sql);
        defer q.deinit(a);
        try std.testing.expectEqualSlices(Key, case.keys, q.result_order.keys);
        try std.testing.expectEqual(case.limit, q.result_order.limit);
        try std.testing.expectEqual(case.offset, q.result_order.offset);
    }

    const rejected = [_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY z", .err = error.ColumnMustBeGrouped },
        .{ .sql = "SELECT count(*) AS c FROM 't' ORDER BY sum(x)", .err = error.OrderByNotSupported },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY 3", .err = error.OrderByNotSupported },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y ORDER BY 0", .err = error.OrderByNotSupported },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y LIMIT -1", .err = error.LimitNotSupported },
        .{ .sql = "SELECT y, count(*) AS c FROM 't' GROUP BY y LIMIT c", .err = error.LimitNotSupported },
    };
    for (rejected) |case| try std.testing.expectError(case.err, parseSqlQuery(a, case.sql));
}

test "regression: sql_parser refuses a comparison that reads a column on its value side" {
    const a = std.testing.allocator;
    const refused = [_][]const u8{
        "SELECT id FROM 't' WHERE s = t",
        "SELECT id FROM 't' WHERE s = x",
        "SELECT id FROM 't' WHERE s <> \"t\"",
        "SELECT id FROM 't' WHERE s = -t",
        "SELECT id FROM 't' WHERE s = upper(t)",
        "SELECT id FROM 't' WHERE s IN (x, 'z')",
        "SELECT id FROM 't' WHERE n BETWEEN 1 AND m",
        "SELECT id FROM 't' WHERE s LIKE t",
        "SELECT id FROM 't' WHERE NOT (s = t AND n > 1)",
        "SELECT count(*) FILTER (WHERE s <> t) AS n FROM 't'",
        "SELECT CASE WHEN s = t THEN 1 ELSE 0 END AS k FROM 't'",
    };
    for (refused) |sql| try std.testing.expectError(error.BadValue, parseSqlQuery(a, sql));
    const kept = [_][]const u8{
        "SELECT id FROM 't' WHERE s = 'x' AND n > -5 AND flag = true AND d IS NULL",
        "SELECT id FROM 't' WHERE s IN ('x', 'y') AND n BETWEEN 1 AND 2 AND s LIKE 'a%'",
    };
    for (kept) |sql| {
        var q = try parseSqlQuery(a, sql);
        q.deinit(a);
    }
}

test "sql_parser: comparison plans keep literal leaves and bind expression operands" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT count(*) AS n FROM 't' WHERE s = t",
        "SELECT count(*) AS n FROM 't' WHERE n + 1 > m * 2 AND s = 'x'",
    }) |sql| {
        var q = try parseSqlPlan(a, sql);
        defer q.deinit(a);
        const f = q.syntax.?.filter.?;
        const compare = switch (f) {
            .expr_compare => f,
            .and_ => |terms| terms[0],
            else => return error.TestUnexpectedResult,
        };
        try std.testing.expect(compare == .expr_compare);
    }
    // A column against a literal stays the leaf statistics prune, constant-first reversed to match.
    var plain = try parseSqlPlan(a, "SELECT count(*) AS n FROM 't' WHERE n > 1 + 1");
    defer plain.deinit(a);
    try std.testing.expectEqualStrings("2", plain.syntax.?.filter.?.comparison.value.text());
    var rev = try parseSqlPlan(a, "SELECT count(*) AS n FROM 't' WHERE 3 < n");
    defer rev.deinit(a);
    try std.testing.expect(rev.syntax.?.filter.?.comparison.op == .Gt);
    try std.testing.expectEqualStrings("n", rev.syntax.?.filter.?.comparison.operand.column);
    try std.testing.expectEqualStrings("3", rev.syntax.?.filter.?.comparison.value.text());
    // A DOUBLE too: binding knows the column's type, so it picks the type they compare in.
    var double = try parseSqlPlan(a, "SELECT count(*) AS n FROM 't' WHERE 1e20 < n");
    defer double.deinit(a);
    try std.testing.expectEqualStrings("1e20", double.syntax.?.filter.?.comparison.value.text());
    var leaves = try parseSqlPlan(a, "SELECT sum(CASE WHEN n <= 3 THEN 1 END) AS c FROM 't' WHERE s IN ('x','y') AND n BETWEEN 1 AND 4");
    defer leaves.deinit(a);
    const terms = leaves.syntax.?.filter.?.and_;
    try std.testing.expect(terms[0] == .in_list and terms[1] == .between);
    try std.testing.expect(leaves.syntax.?.calls[0].arg.?.case_.whens[0].cond == .comparison);
    var computed = try parseSqlPlan(a, "SELECT sum(CASE WHEN a - b <= 30 THEN 1 END) AS c FROM 't' WHERE substring(s,1,2) IN ('13','31')");
    defer computed.deinit(a);
    const xin = computed.syntax.?.filter.?.expr_in;
    try std.testing.expect(xin.values.len == 2 and !xin.negate);
    try std.testing.expect(computed.syntax.?.calls[0].arg.?.case_.whens[0].cond == .expr_compare);
    var computed_one = try parseSqlPlan(a, "SELECT count(*) AS c FROM 't' WHERE substring(s,1,2) IN ('13')");
    defer computed_one.deinit(a);
    try std.testing.expect(computed_one.syntax.?.filter.?.or_.len == 1 and computed_one.syntax.?.filter.?.or_[0] == .expr_compare);
    var xlike = try parseSqlPlan(a, "SELECT count(*) AS c FROM 't' WHERE lower(s) LIKE '%news%'");
    defer xlike.deinit(a);
    try std.testing.expect(xlike.syntax.?.filter.? == .expr_like);
    try std.testing.expect(!xlike.syntax.?.filter.?.expr_like.fold);
    var xilike = try parseSqlPlan(a, "SELECT count(*) AS c FROM 't' WHERE lower(s) ILIKE '%news%'");
    defer xilike.deinit(a);
    try std.testing.expect(xilike.syntax.?.filter.? == .expr_like);
    try std.testing.expect(xilike.syntax.?.filter.?.expr_like.fold);
    var xnull = try parseSqlPlan(a, "SELECT id FROM 't' WHERE CASE WHEN a > 0 THEN b ELSE NULL END IS NOT NULL");
    defer xnull.deinit(a);
    try std.testing.expect(xnull.syntax.?.filter.? == .expr_null_check and xnull.syntax.?.filter.?.expr_null_check.is_not);
    var col_null = try parseSqlPlan(a, "SELECT id FROM 't' WHERE a IS NULL");
    defer col_null.deinit(a);
    try std.testing.expect(col_null.syntax.?.filter.? == .null_check and !col_null.syntax.?.filter.?.null_check.is_not);
    try std.testing.expectError(error.OrderByNotSupported, parseSqlPlan(a, "SELECT * FROM 't' ORDER BY 1"));
    for ([_][]const u8{
        "SELECT count(*) FILTER (WHERE s <> t) AS n FROM 't'",
        "SELECT CASE WHEN s = t THEN 1 ELSE 0 END AS k FROM 't'",
        "SELECT id FROM 't' WHERE s LIKE t",
    }) |sql| try std.testing.expectError(error.BadValue, parseSqlPlan(a, sql));
}

test "sql_parser: a CASE condition continues the depth of the expression it sits in" {
    const a = std.testing.allocator;
    const case_depth = 10;
    const max_pairs = limits.default.filter_group_depth - case_depth - 1;
    // The condition is one level below its CASE, and each `AND (.. OR (..))` pair in it one more (a NOT chain does
    // not count: NOTs are pushed to the leaves first). With the CASE ten levels down, `max_pairs` fill the budget an
    // expression and its predicates share, and one more is refused as nesting.
    for ([_]struct { pairs: usize, ok: bool }{ .{ .pairs = max_pairs, .ok = true }, .{ .pairs = max_pairs + 1, .ok = false } }) |t| {
        var text: std.ArrayList(u8) = .empty;
        defer text.deinit(a);
        try text.appendSlice(a, "SELECT ");
        for (0..case_depth) |_| try text.appendSlice(a, "i + (");
        try text.appendSlice(a, "CASE WHEN ");
        for (0..t.pairs) |_| try text.appendSlice(a, "i > 1 AND (i > 2 OR (");
        try text.appendSlice(a, "i > 1");
        for (0..t.pairs) |_| try text.appendSlice(a, "))");
        try text.appendSlice(a, " THEN 1 ELSE 0 END");
        for (0..case_depth) |_| try text.append(a, ')');
        try text.appendSlice(a, " AS k FROM 't'");
        if (t.ok) {
            var q = try parseSqlPlan(a, text.items);
            q.deinit(a);
        } else {
            try std.testing.expectError(error.FilterTooDeep, parseSqlPlan(a, text.items));
        }
    }
}

test "regression: a HAVING literal operand is a value, not a SELECT position" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT g, count(*) AS c FROM 't' GROUP BY g HAVING 1 BETWEEN 2 AND 3",
        "SELECT g, count(*) AS c FROM 't' GROUP BY g HAVING 1 IN (2, 3)",
        "SELECT g, count(*) AS c FROM 't' GROUP BY g HAVING 9 IS NULL",
    }) |sql| try std.testing.expectError(error.HavingNotSupported, parseSqlQuery(a, sql));
    var q = try parseSqlQuery(a, "SELECT g, count(*) AS c FROM 't' GROUP BY g HAVING c BETWEEN 2 AND 3");
    q.deinit(a);
}

test "a star beside other select items is refused by name; a lone star still parses" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT *, x + 1 AS one FROM 't'",
        "SELECT x, * FROM 't'",
        "SELECT *, * FROM 't'",
        "SELECT t.*, x + 1 AS one FROM 't'",
    }) |sql| try std.testing.expectError(error.StarWithItemsNotSupported, parseSqlQuery(a, sql));
    var q = try parseSqlQuery(a, "SELECT * FROM 't' WHERE x > 1");
    q.deinit(a);
}

test "sql_parser rejects unsupported aggregate shapes" {
    const a = std.testing.allocator;
    // sum(DISTINCT x) — distinct on non-count functions is not supported.
    try std.testing.expectError(error.DistinctNotSupported, parseSqlQuery(a, "SELECT sum(DISTINCT x) AS c FROM 't'"));
    // Bare column inside an aggregate column: `sum(a) + b` is implicit GROUP BY.
    try std.testing.expectError(error.MixedSelectNotSupported, parseSqlQuery(a, "SELECT sum(a) + b AS x FROM 't'"));
    // Aggregate in WHERE is illegal.
    try std.testing.expectError(error.AggregateInWhere, parseSqlQuery(a, "SELECT x FROM 't' WHERE sum(a) > 1"));
    // Trailing statement after ';' must not be silently dropped.
    try std.testing.expectError(error.MultipleStatements, parseSqlQuery(a, "SELECT x FROM 't'; SELECT y FROM 'u'"));
    // Subquery in WHERE.
    try std.testing.expectError(error.SubqueryNotSupported, parseSqlQuery(a, "SELECT x FROM 't' WHERE x IN (SELECT y FROM 'u')"));
}

test "sql_parser accepts count(DISTINCT x)" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT count(DISTINCT x) AS c FROM 't'");
    defer q.deinit(a);
    try std.testing.expect(q.is_aggregate);
    try std.testing.expectEqualStrings("count(DISTINCT x) AS c", q.aggregate_str.?);
}

test "sql_parser aggregate select" {
    const allocator = std.testing.allocator;
    const q = try parseSqlQuery(allocator, "SELECT sum(a) AS total, count(*) AS count_val FROM \"data.parquet\"");
    defer q.deinit(allocator);

    try std.testing.expectEqualStrings("data.parquet", q.table_name);
    try std.testing.expect(q.is_aggregate);
    try std.testing.expectEqualStrings("sum(a) AS total, count(*) AS count_val", q.aggregate_str.?);
    try std.testing.expect(q.select_str == null);
    try std.testing.expect(q.filter_str == null);
}

test "sql_parser hands identifiers on as the flag forms spell them" {
    // The flag parsers bind them: `a.b` is a top-level column so named when there is one, else the path; `"a"."b"`
    // is the path. Re-quoting only where SQL needs it turned `"a"."b"` into `a.b`.
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, select: []const u8, filter: []const u8, group_by: []const u8 };
    const cases = [_]Case{
        .{ .sql = "b", .select = "b", .filter = "b = 1", .group_by = "b" },
        .{ .sql = "a.b", .select = "a.b", .filter = "a.b = 1", .group_by = "a.b" },
        .{ .sql = "\"a.b\"", .select = "\"a.b\"", .filter = "\"a.b\" = 1", .group_by = "\"a.b\"" },
        .{ .sql = "\"a\".\"b\"", .select = "\"a\".\"b\"", .filter = "\"a\".\"b\" = 1", .group_by = "\"a\".\"b\"" },
        // A quoted segment quotes the whole path: the flag forms have no mixed spelling.
        .{ .sql = "a.\"b\"", .select = "\"a\".\"b\"", .filter = "\"a\".\"b\" = 1", .group_by = "\"a\".\"b\"" },
        .{ .sql = "`a`.[b]", .select = "\"a\".\"b\"", .filter = "\"a\".\"b\" = 1", .group_by = "\"a\".\"b\"" },
        .{
            .sql = "\"q\"\"x\".b",
            .select = "\"q\"\"x\".\"b\"",
            .filter = "\"q\"\"x\".\"b\" = 1",
            .group_by = "\"q\"\"x\".\"b\"",
        },
    };
    for (cases) |case| {
        const plain = try std.fmt.allocPrint(a, "SELECT {s} FROM 't' WHERE {s} = 1", .{ case.sql, case.sql });
        defer a.free(plain);
        const q = try parseSqlQuery(a, plain);
        defer q.deinit(a);
        try std.testing.expectEqualStrings(case.select, q.select_str.?);
        try std.testing.expectEqualStrings(case.filter, q.filter_str.?);

        const sql = "SELECT {s}, count(*) AS n FROM 't' GROUP BY {s}";
        const grouped = try std.fmt.allocPrint(a, sql, .{ case.sql, case.sql });
        defer a.free(grouped);
        const g = try parseSqlQuery(a, grouped);
        defer g.deinit(a);
        try std.testing.expectEqualStrings(case.group_by, g.group_by_str.?);
        try std.testing.expectEqualStrings(case.select, g.select_cols[0].expr);
    }
}

test "sql_parser: a grouped column may be spelled with or without quotes in SELECT and GROUP BY" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT \"r\".\"v\", count(*) AS n FROM 't' GROUP BY r.v",
        "SELECT r.v, count(*) AS n FROM 't' GROUP BY \"r\".\"v\"",
        "SELECT \"k\", count(*) AS n FROM 't' GROUP BY K",
    }) |sql| {
        const q = parseSqlQuery(a, sql) catch |err| {
            diagnosticPrint("{s}: {s}\n", .{ sql, @errorName(err) });
            return err;
        };
        q.deinit(a);
    }
    const other = "SELECT \"r\".\"w\", count(*) FROM 't' GROUP BY r.v";
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, other));
}

test "sql_parser binds GROUP BY aliases and positions to SELECT items, as DuckDB does" {
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, group_by: []const u8 };
    const cases = [_]Case{
        .{ .sql = "SELECT 1, URL, count(*) AS c FROM 't' GROUP BY 1, URL", .group_by = "1, URL" },
        // An alias binds in the engine, where a column of its name wins.
        .{ .sql = "SELECT URL AS Dst, count(*) AS c FROM 't' GROUP BY Dst", .group_by = "Dst" },
        .{ .sql = "SELECT a + 1 AS k, count(*) FROM 't' GROUP BY 1", .group_by = "a + 1" },
        .{ .sql = "SELECT a - 1, count(*) FROM 't' GROUP BY a - 1", .group_by = "a - 1" },
    };
    for (cases) |case| {
        const q = try parseSqlQuery(a, case.sql);
        defer q.deinit(a);
        try std.testing.expectEqualStrings(case.group_by, q.group_by_str.?);
        for (q.select_cols) |col| try std.testing.expect(col.role != .named);
    }
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, "SELECT URL, count(*) FROM 't' GROUP BY 3"));
    try std.testing.expectError(error.AggregateInGroupBy, parseSqlQuery(a, "SELECT URL, count(*) FROM 't' GROUP BY 2"));
}

test "sql_parser: constant integers keep DuckDB's width, a signed one after its sign" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT count(*) AS n FROM 't' WHERE i > -2147483648 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > 2147483647 + 1",
        "SELECT count(*) AS n FROM 't' WHERE i > -9223372036854775808 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > 9223372036854775807 + 1",
        "SELECT count(*) AS n FROM 't' WHERE i > 3037000500 * 3037000500",
        "SELECT count(*) AS n FROM 't' WHERE i > 170141183460469231731687303715884105727 + 1",
    }) |sql| try std.testing.expectError(error.BadValue, parseSqlPlan(a, sql));
    for ([_][]const u8{
        "SELECT count(*) AS n FROM 't' WHERE i > -2147483647 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > 2147483648 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > -9223372036854775807 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > 9223372036854775808 - 1",
        "SELECT count(*) AS n FROM 't' WHERE i > -2147483648",
    }) |sql| {
        const q = try parseSqlPlan(a, sql);
        q.deinit(a);
    }
}

test "sql_parser: a column spelled like GROUP BY ALL's marker is a column" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT count(*) AS n FROM 't' GROUP BY __zpq_group_all ORDER BY n");
    defer q.deinit(a);
    try std.testing.expectEqualStrings("__zpq_group_all", q.group_by_str.?);
    // ... in any case, and beside a real GROUP BY ALL.
    const upper = try parseSqlQuery(a, "SELECT __ZPQ_GROUP_ALL, count(*) AS n FROM 't' GROUP BY ALL");
    defer upper.deinit(a);
    try std.testing.expectEqualStrings("__ZPQ_GROUP_ALL", upper.group_by_str.?);
}

test "sql_parser: GROUP BY ALL keeps constants out of the keys" {
    const a = std.testing.allocator;
    // Constants alone: no grouping, so one row per input row, as plain rows are.
    const one = try parseSqlQuery(a, "SELECT 1 AS one FROM 't' GROUP BY ALL");
    defer one.deinit(a);
    try std.testing.expect(!one.is_aggregate and one.group_by_str == null);
    try std.testing.expectEqualStrings("1 AS one", one.select_str.?);
    // With a key they join it, binding each SELECT item to a key.
    const keyed = try parseSqlQuery(a, "SELECT 1 AS one, g, count(*) AS n FROM 't' GROUP BY ALL");
    defer keyed.deinit(a);
    try std.testing.expectEqualStrings("1, g", keyed.group_by_str.?);
    // With only aggregates there is no key, and the constant has no place in the one group: named.
    try std.testing.expectError(error.MixedSelectNotSupported, parseSqlQuery(a, "SELECT 1 AS one, count(*) AS n FROM 't' GROUP BY ALL"));
    // DISTINCT of a constant is one row, and stays one grouping.
    const distinct = try parseSqlQuery(a, "SELECT DISTINCT 1 AS one FROM 't'");
    defer distinct.deinit(a);
    try std.testing.expectEqualStrings("1", distinct.group_by_str.?);
}

test "sql_parser: an ESCAPE the user writes is refused, whatever it spells" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT count(*) AS n FROM 't' WHERE s LIKE 'a%' ESCAPE 'zpq:ilike'",
        "SELECT count(*) AS n FROM 't' WHERE s LIKE 'a%' ESCAPE '\\'",
        "SELECT count(*) AS n FROM 't' WHERE s NOT LIKE 'a%' ESCAPE 'zpq:ilike_'",
    }) |sql| try std.testing.expectError(error.BadValue, parseSqlPlan(a, sql));
    const q = try parseSqlPlan(a, "SELECT count(*) AS n FROM 't' WHERE s ILIKE 'a%' AND t LIKE 'zpq:ilike'");
    defer q.deinit(a);
    try std.testing.expect(q.syntax.?.filter.?.and_[0].like.fold);
    try std.testing.expect(!q.syntax.?.filter.?.and_[1].like.fold);
}

test "sql_parser: expressions that differ only in a string literal's case are two group keys" {
    const a = std.testing.allocator;
    try std.testing.expect(sameExprText("CASE WHEN i = 1 THEN 'a' END", "case when I = 1 then 'a' end"));
    try std.testing.expect(!sameExprText("CASE WHEN i = 1 THEN 'a' END", "CASE WHEN i = 1 THEN 'A' END"));
    try std.testing.expect(!sameExprText("x = 'it''s'", "x = 'IT''S'"));
    const q = try parseSqlQuery(a, "SELECT DISTINCT CASE WHEN i = 1 THEN 'a' ELSE 'a' END AS a, CASE WHEN i = 1 THEN 'a' ELSE 'A' END AS b FROM 't'");
    defer q.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, q.group_by_str.?, "CASE"));
    const same = try parseSqlQuery(a, "SELECT DISTINCT CASE WHEN i = 1 THEN 'a' END AS a, case when I = 1 then 'a' end AS b FROM 't'");
    defer same.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, same.group_by_str.?, "CASE"));
}

test "sql_parser makes an expression over aggregates a derived column that reads hidden aggregates" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k, sum(a) / sum(b) AS r, count(*) AS c FROM 't' GROUP BY k");
    defer q.deinit(a);
    try std.testing.expect(q.result_order.post);
    try std.testing.expectEqual(ast.SelectColumn.Role.key, q.select_cols[0].role);
    try std.testing.expectEqual(ast.SelectColumn.Role.derived, q.select_cols[1].role);
    try std.testing.expectEqual(ast.SelectColumn.Role.agg, q.select_cols[2].role);
    // The scan computes count(*), then the hidden sum(a) and sum(b); `r` reads them by result column.
    try std.testing.expectEqualStrings("count(*) AS c, sum(a) AS " ++ hidden_alias ++ "0, sum(b) AS " ++ hidden_alias ++ "1", q.aggregate_str.?);
    const post = q.select_cols[1].post.?.binary;
    try std.testing.expectEqual(ast.PostOp.div, post.op);
    try std.testing.expectEqual(@as(usize, 3), post.left.col.column);
    try std.testing.expectEqual(@as(usize, 4), post.right.col.column);

    // Structured: the derived column has no call of its own, and the hidden ones are the calls after the SELECT list's.
    const s = try parseSqlPlan(a, "SELECT k, sum(a) / sum(b) AS r, count(*) AS c FROM 't' GROUP BY k");
    defer s.deinit(a);
    try std.testing.expectEqual(@as(usize, 3), s.syntax.?.calls.len);
    try std.testing.expectEqual(ast.SelectColumn.Role.derived, s.syntax.?.columns[1].role);
    try std.testing.expect(s.syntax.?.columns[1].post != null);
}

test "sql_parser reads a derived ORDER BY or HAVING term and an AVG as a mean" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k, sum(a) AS s FROM 't' GROUP BY k HAVING sum(a) > avg(a) * 1000 ORDER BY sum(a) / count(*) DESC, s");
    defer q.deinit(a);
    try std.testing.expect(q.result_order.post);
    // ORDER BY's term first: its aggregates, then it; HAVING's right side after them. HAVING's `sum(a)` is the
    // SELECT list's own column.
    try std.testing.expectEqual(@as(usize, 5), q.result_order.hidden.len);
    try std.testing.expectEqualStrings("sum(a)", q.result_order.hidden[0].expr);
    try std.testing.expectEqualStrings("count(*)", q.result_order.hidden[1].expr);
    try std.testing.expectEqual(ast.SelectColumn.Role.derived, q.result_order.hidden[2].role);
    // An AVG in an expression is read as `avg_state`, for its exact sum and count.
    try std.testing.expectEqualStrings("avg_state(a)", q.result_order.hidden[3].expr);
    try std.testing.expectEqual(ast.SelectColumn.Role.derived, q.result_order.hidden[4].role);
    try std.testing.expect(q.result_order.hidden[3].role == .agg);
    // Result columns: k, s, then the hidden ones from 2.
    try std.testing.expectEqual(@as(usize, 4), q.result_order.keys[0].column);
    try std.testing.expectEqual(@as(usize, 1), q.result_order.keys[1].column);
    const cmp = q.result_order.having.?.cmp_col;
    try std.testing.expectEqual(@as(usize, 1), cmp.left);
    try std.testing.expectEqual(@as(usize, 6), cmp.right);
    try std.testing.expect(q.result_order.hidden[4].post.?.binary.left.col.mean);

    // Without GROUP BY: the derived column reads hidden aggregates, whose calls follow the plain ones.
    const scalar = try parseSqlQuery(a, "SELECT count(*) AS c, 100 * sum(a) / sum(b) AS pct FROM 't'");
    defer scalar.deinit(a);
    try std.testing.expect(scalar.result_order.post);
    try std.testing.expectEqualStrings("count(*) AS c, sum(a) AS " ++ hidden_alias ++ "0, sum(b) AS " ++ hidden_alias ++ "1", scalar.aggregate_str.?);
}

test "sql_parser: abs and nullif over aggregates are post-aggregate expressions; over rows abs is a call, nullif a CASE" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT g, sum(a) / nullif(sum(b), 0) AS r, abs(sum(a)) AS m FROM 't' GROUP BY g");
    defer q.deinit(a);
    try std.testing.expectEqual(ast.SelectColumn.Role.derived, q.select_cols[1].role);
    try std.testing.expect(q.select_cols[1].post.?.binary.right.* == .nullif);
    try std.testing.expect(q.select_cols[2].post.?.* == .abs);
    // Over plain rows `nullif` is the CASE the batch evaluator already runs, `abs` a function.
    const rows = try parseSqlPlan(a, "SELECT nullif(n, 0) AS z, abs(n - 1) AS m, nullif(s, 'x') AS t FROM 't'");
    defer rows.deinit(a);
    const items = rows.syntax.?.select.?;
    try std.testing.expect(items[0].expr == .case_);
    try std.testing.expect(items[0].expr.case_.whens[0].then == null);
    try std.testing.expectEqualStrings("abs", items[1].expr.call.name);
    try std.testing.expect(items[2].expr == .case_);
    const col_nullif = try parseSqlPlan(a, "SELECT nullif(n, m) AS z FROM 't'");
    defer col_nullif.deinit(a);
    try std.testing.expect(col_nullif.syntax.?.select.?[0].expr == .case_);
    try std.testing.expect(col_nullif.syntax.?.select.?[0].expr.case_.whens[0].cond == .expr_compare);
    const expr_nullif = try parseSqlPlan(a, "SELECT nullif(n - 1, 0) AS z FROM 't'");
    defer expr_nullif.deinit(a);
    try std.testing.expect(expr_nullif.syntax.?.select.?[0].expr == .case_);
    try std.testing.expect(expr_nullif.syntax.?.select.?[0].expr.case_.whens[0].cond == .expr_compare);
    try std.testing.expectError(error.WrongArity, parseSqlPlan(a, "SELECT nullif(n) AS z FROM 't'"));
}

test "sql_parser names what stays refused in an expression over aggregates" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT sum(a) % 2 AS r FROM 't'",
        "SELECT sqrt(sum(a)) AS r FROM 't'",
        "SELECT sum(a) || 'x' AS r FROM 't'",
        "SELECT round(sum(a), count(*)) AS r FROM 't'",
        "SELECT CASE WHEN sum(a) > 1 THEN 1 ELSE 0 END AS r FROM 't'",
        "SELECT sum(a) + 'x' AS r FROM 't'",
    }) |sql| try std.testing.expectError(error.PostAggNotSupported, parseSqlQuery(a, sql));
    // A column beside an aggregate must be a GROUP BY term as a whole, as before.
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, "SELECT k, sum(a) / k AS r FROM 't' GROUP BY k"));
}

test "sql_parser makes ORDER BY terms the SELECT list lacks hidden result columns" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k FROM 't' GROUP BY k, g ORDER BY count(*) DESC, g, k LIMIT 3");
    defer q.deinit(a);
    try std.testing.expectEqual(@as(usize, 2), q.result_order.hidden.len);
    try std.testing.expectEqualStrings("count(*)", q.result_order.hidden[0].expr);
    try std.testing.expectEqual(ast.SelectColumn.Role.agg, q.result_order.hidden[0].role);
    try std.testing.expectEqual(ast.SelectColumn.Role.key, q.result_order.hidden[1].role);
    try std.testing.expectEqualSlices(ast.OrderKey, &.{
        .{ .column = 1, .descending = true },
        .{ .column = 2, .descending = false },
        .{ .column = 0, .descending = false },
    }, q.result_order.keys);
    // The hidden aggregate is a call of its own, after the SELECT list's.
    try std.testing.expectEqualStrings("count(*) AS " ++ hidden_alias ++ "0", q.aggregate_str.?);

    // A term written twice is one hidden column and one call.
    const twice = try parseSqlQuery(a, "SELECT b FROM 't' GROUP BY b ORDER BY count(*) DESC, count(*) ASC");
    defer twice.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), twice.result_order.hidden.len);
    try std.testing.expectEqualSlices(ast.OrderKey, &.{
        .{ .column = 1, .descending = true },
        .{ .column = 1, .descending = false },
    }, twice.result_order.keys);
    try std.testing.expectEqualStrings("count(*) AS " ++ hidden_alias ++ "0", twice.aggregate_str.?);
}

test "sql_parser hands NOT over groups on as the predicate written" {
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, filter: []const u8 };
    const cases = [_]Case{
        .{ .sql = "SELECT x FROM 't' WHERE NOT (a = 1 AND b = 2)", .filter = "NOT a = 1 OR NOT b = 2" },
        .{ .sql = "SELECT x FROM 't' WHERE NOT ((a = 1 OR b = 2) AND c = 3)", .filter = "NOT a = 1 AND NOT b = 2 OR NOT c = 3" },
        .{ .sql = "SELECT x FROM 't' WHERE NOT NOT (a = 1 OR b = 2) AND c = 3", .filter = "(a = 1 OR b = 2) AND c = 3" },
        .{ .sql = "SELECT x FROM 't' WHERE (a = 1 OR b = 2) AND NOT c IN (1, 2)", .filter = "(a = 1 OR b = 2) AND NOT c IN (1, 2)" },
    };
    for (cases) |case| {
        const q = try parseSqlQuery(a, case.sql);
        defer q.deinit(a);
        try std.testing.expectEqualStrings(case.filter, q.filter_str.?);
    }
}

test "sql_parser lowers HAVING to result columns, hidden terms and literals" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k, count(*) AS c FROM 't' GROUP BY k HAVING c > 100000 AND NOT (sum(x) BETWEEN -1 AND 2.5 OR k IS NULL) ORDER BY sum(x)");
    defer q.deinit(a);
    const h = q.result_order.having.?.*;
    // NOT (range OR null) pushes down to (outside the range AND not null), which joins the top chain.
    try std.testing.expectEqual(@as(usize, 3), h.all.len);
    try std.testing.expectEqual(@as(usize, 1), h.all[0].cmp.column);
    try std.testing.expectEqual(ast.CmpOp.gt, h.all[0].cmp.op);
    try std.testing.expectEqualStrings("100000", h.all[0].cmp.literal.number);
    // The hidden sum(x) is shared with ORDER BY.
    try std.testing.expectEqual(ast.CmpOp.lt, h.all[1].any[0].cmp.op);
    try std.testing.expectEqualStrings("-1", h.all[1].any[0].cmp.literal.number);
    try std.testing.expectEqual(@as(usize, 2), h.all[1].any[0].cmp.column);
    try std.testing.expect(h.all[2].null_check.is_not);
    try std.testing.expectEqual(@as(usize, 1), q.result_order.hidden.len);
    try std.testing.expectEqual(@as(usize, 2), q.result_order.keys[0].column);

    // Without GROUP BY a HAVING aggregate may be hidden; a literal on the left flips.
    const g = try parseSqlQuery(a, "SELECT count(*) FROM 't' HAVING 5 < sum(x)");
    defer g.deinit(a);
    try std.testing.expectEqual(ast.CmpOp.gt, g.result_order.having.?.cmp.op);
    try std.testing.expectEqual(@as(usize, 1), g.result_order.having.?.cmp.column);
    try std.testing.expectEqualStrings("count(*), sum(x) AS " ++ hidden_alias ++ "0", g.aggregate_str.?);

    // Two results compare as columns, and so do a result and constant arithmetic.
    const cols = try parseSqlQuery(a, "SELECT k, count(*) FROM 't' GROUP BY k HAVING count(*) > sum(x)");
    defer cols.deinit(a);
    try std.testing.expectEqual(ast.CmpOp.gt, cols.result_order.having.?.cmp_col.op);
    try std.testing.expectEqual(@as(usize, 1), cols.result_order.having.?.cmp_col.left);
    try std.testing.expectEqual(@as(usize, 2), cols.result_order.having.?.cmp_col.right);
    const sum = try parseSqlQuery(a, "SELECT k, count(*) FROM 't' GROUP BY k HAVING count(*) > 1 + 1");
    defer sum.deinit(a);
    try std.testing.expectEqual(ast.CmpOp.gt, sum.result_order.having.?.cmp_col.op);
    try std.testing.expectError(error.HavingNotSupported, parseSqlQuery(a, "SELECT k, count(*) FROM 't' GROUP BY k HAVING 2 > 1 + 1"));
    try std.testing.expectError(error.ColumnMustBeGrouped, parseSqlQuery(a, "SELECT k, count(*) FROM 't' GROUP BY k HAVING z > 1"));
}

test "sql_parser reads unquoted true and false as boolean literals" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT x FROM 't' WHERE flag = true AND NOT b = False AND \"true\" = 1");
    defer q.deinit(a);
    try std.testing.expectEqualStrings("flag = TRUE AND NOT b = FALSE AND \"true\" = 1", q.filter_str.?);

    // Qualified `t.true` stays a column reference even after dropping `t.`, and quoted table aliases dequote at birth.
    const qual = try parseSqlPlan(a, "SELECT \"T\".true AS k, count(*) AS n FROM 't' AS \"T\" WHERE t.true = false GROUP BY \"T\".true");
    defer qual.deinit(a);
    try std.testing.expectEqualStrings("true", qual.syntax.?.keys.?[0].expr.column);
    try std.testing.expectEqualStrings("true", qual.syntax.?.filter.?.comparison.operand.column);
    try std.testing.expectEqual(syntax.Literal{ .sql_bool = false }, qual.syntax.?.filter.?.comparison.value);

    const star = try parseSqlPlan(a, "SELECT \"T\".* FROM 't' AS \"T\" WHERE t.a > 1");
    defer star.deinit(a);
    try std.testing.expectEqualStrings("a", star.syntax.?.filter.?.comparison.operand.column);
}

test "sql_parser binds ORDER BY over plain rows to row expressions" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT SearchPhrase AS p FROM 't' WHERE SearchPhrase <> '' ORDER BY EventTime, p DESC, 1 LIMIT 10 OFFSET 2");
    defer q.deinit(a);
    const rows = q.result_order.rows;
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings("EventTime", rows[0].expr);
    try std.testing.expectEqualStrings("SearchPhrase", rows[1].expr);
    try std.testing.expect(rows[1].descending);
    try std.testing.expectEqualStrings("SearchPhrase", rows[2].expr);
    try std.testing.expectEqual(@as(?u64, 10), q.result_order.limit);
    try std.testing.expectEqual(@as(u64, 2), q.result_order.offset);
    // Without a LIMIT every row is sorted; an expression of the row is a key, an aggregate is not.
    const all = try parseSqlQuery(a, "SELECT x FROM 't' ORDER BY x + 1, strlen(s) DESC");
    defer all.deinit(a);
    try std.testing.expectEqualStrings("x + 1", all.result_order.rows[0].expr);
    try std.testing.expectEqual(@as(?u64, null), all.result_order.limit);
    try std.testing.expectError(error.OrderByNotSupported, parseSqlQuery(a, "SELECT x FROM 't' ORDER BY count(*) LIMIT 3"));
}

test "regression: a quoted alias names its text, a doubled quote one quote" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k AS \"a\"\"b\", count(*) AS \"n m\", sum(x) AS s FROM 't' GROUP BY k");
    defer q.deinit(a);
    try std.testing.expectEqualStrings("a\"b", q.select_cols[0].alias.?);
    try std.testing.expectEqualStrings("n m", q.select_cols[1].alias.?);
    try std.testing.expectEqualStrings("s", q.select_cols[2].alias.?);
}

test "regression: an alias in any delimiters names its text, as DuckDB names it" {
    const a = std.testing.allocator;
    const q = try parseSqlQuery(a, "SELECT k AS `n`, count(*) AS 'm', sum(x) AS [s], max(x) AS `a``b`, min(x) AS 'it''s' FROM 't' GROUP BY k");
    defer q.deinit(a);
    try std.testing.expectEqualStrings("n", q.select_cols[0].alias.?);
    try std.testing.expectEqualStrings("m", q.select_cols[1].alias.?);
    try std.testing.expectEqualStrings("s", q.select_cols[2].alias.?);
    try std.testing.expectEqualStrings("a`b", q.select_cols[3].alias.?);
    try std.testing.expectEqualStrings("it's", q.select_cols[4].alias.?);
    try std.testing.expect(aliasIs("`n`", "N") and aliasIs("'a''b'", "a'b") and aliasIs("[n]", "n"));
    try std.testing.expect(!aliasIs("`n`", "`n`") and !aliasIs("[n]", "[n]") and !aliasIs("'n'", "'n'"));
}

test "sql_parser names an unaliased computed row column as DuckDB does, and leaves what it cannot for an alias" {
    const a = std.testing.allocator;
    const named = [_][2][]const u8{
        .{ "n + 1", "(n + 1)" },
        .{ "N+1", "(N + 1)" },
        .{ "n * 2 + 1", "((n * 2) + 1)" },
        .{ "(n) + (1)", "(n + 1)" },
        .{ "-n", "(-(n))" },
        .{ "-5 + n", "(-5 + n)" },
        .{ "n + -1", "(n + -1)" },
        .{ "n % 3", "(n % 3)" },
        .{ "n / 2", "(n / 2)" },
        .{ "s || s2", "(s || s2)" },
        .{ "'it''s' || s", "('it''s' || s)" },
        .{ "1.50 + n", "(1.50 + n)" },
        .{ "1E3 * n", "(1E3 * n)" },
        .{ "abs(n)", "abs(n)" },
        .{ "ABS( n )", "abs(n)" },
        .{ "round(x,2)", "round(x, 2)" },
        .{ "length(s) * 2", "(length(s) * 2)" },
        .{ "mod(n, 3)", "mod(n, 3)" },
        .{ "coalesce(x, y)", "COALESCE(x, y)" },
        .{ "ifnull(x, y)", "COALESCE(x, y)" },
        .{ "year(d)", "\"year\"(d)" },
        .{ "substring(s, 2, 3)", "\"substring\"(s, 2, 3)" },
        .{ "left(s, 2)", "\"left\"(s, 2)" },
        // The keyword forms of substring are DuckDB's call, named as it names the call.
        .{ "substring(s FROM 2)", "\"substring\"(s, 2)" },
        .{ "substring(s FROM 2 FOR 3)", "\"substring\"(s, 2, 3)" },
        .{ "substring(s FOR 3)", "\"substring\"(s, 1, 3)" },
        .{ "\"name\" + 1", "(\"name\" + 1)" },
        .{ "\"Mixed Case\" + 1", "(\"Mixed Case\" + 1)" },
        .{ "CAST(n AS BIGINT)", "CAST(n AS BIGINT)" },
        .{ "cast(n as int)", "CAST(n AS INTEGER)" },
        .{ "n::real", "CAST(n AS FLOAT)" },
        .{ "x::double", "CAST(x AS double)" },
        .{ "x::DOUBLE", "CAST(x AS DOUBLE)" },
        .{ "d::date", "CAST(d AS date)" },
        .{ "date_trunc('month', d)::date", "CAST(date_trunc('month', d) AS date)" },
        .{ "n::INT + n::BIGINT", "(CAST(n AS INTEGER) + CAST(n AS BIGINT))" },
        .{ "n::decimal(10,2)", "CAST(n AS DECIMAL(10, 2))" },
    };
    for (named) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM 'f.parquet'", .{case[0]});
        defer a.free(sql);
        const q = try parseSqlPlan(a, sql);
        defer q.deinit(a);
        const items = q.syntax.?.select.?;
        try std.testing.expectEqual(@as(usize, 1), items.len);
        try std.testing.expectEqualStrings(case[1], items[0].alias orelse "<none>");
    }
    // Another call than the one DuckDB names, or printed by DuckDB in a form not followed: the alias stays for the user to give.
    const left = [_][]const u8{
        "n // 2",
        "- -5",
        "extract(year FROM d)",
        "position('a' IN s)",
        "TRY_CAST(n AS SMALLINT)",
        "n::tinyint2",
        "n::varchar(10)",
        "CASE WHEN n > 1 THEN 1 ELSE 0 END",
        "DATE '2020-01-01' + n",
        "unknown_fn(n)",
    };
    for (left) |item| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM 'f.parquet'", .{item});
        defer a.free(sql);
        const q = parseSqlPlan(a, sql) catch continue;
        defer q.deinit(a);
        const items = q.syntax.?.select orelse continue;
        try std.testing.expect(items[0].alias == null);
    }
    // A qualifier dropped from a column is a rewrite too; an alias the user gave is theirs.
    const qualified = try parseSqlPlan(a, "SELECT t.n + 1 FROM 'f.parquet' t");
    defer qualified.deinit(a);
    try std.testing.expect(qualified.syntax.?.select.?[0].alias == null);
    const given = try parseSqlPlan(a, "SELECT n + 1 AS z, n FROM 'f.parquet'");
    defer given.deinit(a);
    try std.testing.expectEqualStrings("z", given.syntax.?.select.?[0].alias.?);
}

test "syntax: owned SQL releases partial nodes and result-order storage on allocation failure" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            const parsed = try parseSqlPlan(a, "SELECT b AS k, count(*) AS n FROM 't.parquet' WHERE b > 0 GROUP BY b HAVING sum(n) > 1 ORDER BY n DESC LIMIT 2");
            defer parsed.deinit(a);
            try std.testing.expect(parsed.syntax != null);
            try std.testing.expectEqual(@as(usize, 2), parsed.syntax.?.calls.len);
        }
    };
    var baseline = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try Check.run(baseline.allocator());
    try std.testing.expectEqual(baseline.allocated_bytes, baseline.freed_bytes);
    for (0..baseline.alloc_index) |fail_index| {
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{
            .fail_index = fail_index,
            .resize_fail_index = 0,
        });
        try std.testing.expectError(error.OutOfMemory, Check.run(failing.allocator()));
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
}

test "a join's plain rows parse as their groups, with a hidden count to repeat by" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const markers: literals.Markers = .{};
    const q = try parseFolded(
        true,
        a,
        "SELECT q, kind AS k FROM 't' WHERE q > 1 ORDER BY id DESC, k LIMIT 5 OFFSET 2",
        markers,
        null,
        .ordered_groups,
    );
    try std.testing.expect(q.is_aggregate);
    // Keys: the two items and the ORDER BY term no item gives. Hidden: that term, then the count.
    try std.testing.expectEqual(@as(usize, 3), q.syntax.?.keys.?.len);
    try std.testing.expectEqual(@as(usize, 2), q.result_order.hidden.len);
    try std.testing.expectEqual(ast.SelectColumn.Role.key, q.result_order.hidden[0].role);
    try std.testing.expectEqual(ast.SelectColumn.Role.agg, q.result_order.hidden[1].role);
    try std.testing.expectEqual(@as(?usize, 3), q.result_order.repeat);
    // The count ranks nothing: the ORDER BY is the query's own.
    try std.testing.expectEqual(@as(usize, 2), q.result_order.keys.len);
    try std.testing.expectEqual(@as(usize, 2), q.result_order.keys[0].column);
    try std.testing.expect(q.result_order.keys[0].descending);
    try std.testing.expectEqual(@as(usize, 1), q.result_order.keys[1].column);
    try std.testing.expectEqual(@as(?u64, 5), q.result_order.limit);
    try std.testing.expectEqual(@as(u64, 2), q.result_order.offset);
    // Without an ORDER BY (or under `.direct`), plain join rows stream directly as a projection.
    const plain = try parseFolded(true, a, "SELECT q FROM 't'", markers, null, .ordered_groups);
    try std.testing.expect(!plain.is_aggregate);
    try std.testing.expectEqual(@as(?usize, null), plain.result_order.repeat);
    const direct = try parseFolded(true, a, "SELECT q FROM 't' ORDER BY id DESC LIMIT 5", markers, null, .direct);
    try std.testing.expect(!direct.is_aggregate);
    try std.testing.expectEqual(@as(usize, 1), direct.result_order.rows.len);
    // A query that groups, aggregates or is DISTINCT already is as it was; so is any query that is no join's.
    for ([_][]const u8{ "SELECT q, count(*) AS n FROM 't' GROUP BY q", "SELECT count(*) AS n FROM 't'", "SELECT DISTINCT q FROM 't'" }) |sql| {
        try std.testing.expectEqual(
            @as(?usize, null),
            (try parseFolded(true, a, sql, markers, null, .ordered_groups)).result_order.repeat,
        );
    }
    const single = try parseFolded(true, a, "SELECT q FROM 't'", markers, null, .none);
    try std.testing.expect(!single.is_aggregate);
    try std.testing.expectError(error.JoinRowsShape, parseFolded(true, a, "SELECT * FROM 't'", markers, null, .ordered_groups));
    try std.testing.expectError(
        error.JoinRowsShape,
        parseFolded(true, a, "SELECT q + 1 FROM 't'", markers, null, .ordered_groups),
    );
}

test "an ORDER BY name that is a select alias is that item, quoted or not, whatever a column is called" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const markers: literals.Markers = .{};
    // REVIEW-WP4b: the raw alias `"dup"` matched no name, so `dup` became a hidden key and ranked by the column.
    for ([_][]const u8{
        "SELECT q AS \"dup\" FROM 't' ORDER BY \"dup\"",
        "SELECT q AS \"dup\" FROM 't' ORDER BY dup",
        "SELECT q AS dup FROM 't' ORDER BY \"dup\"",
        "SELECT q AS \"Dup\" FROM 't' ORDER BY DUP",
        "SELECT q AS \"my n\" FROM 't' ORDER BY \"my n\"",
        "SELECT q AS \"a\"\"b\" FROM 't' ORDER BY \"a\"\"b\"",
    }) |sql| {
        const q = try parseFolded(true, a, sql, markers, null, .ordered_groups);
        // One key (the item), one hidden term (the count), and the ranking is the item itself.
        try std.testing.expectEqual(@as(usize, 1), q.syntax.?.keys.?.len);
        try std.testing.expectEqual(@as(usize, 1), q.result_order.hidden.len);
        try std.testing.expectEqual(@as(usize, 1), q.result_order.keys.len);
        try std.testing.expectEqual(@as(usize, 0), q.result_order.keys[0].column);
    }
    // A name no item is aliased is a column: a key of its own, ranked by but not shown.
    const col = try parseFolded(true, a, "SELECT q AS \"dup2\" FROM 't' ORDER BY dup", markers, null, .ordered_groups);
    try std.testing.expectEqual(@as(usize, 2), col.syntax.?.keys.?.len);
    try std.testing.expectEqual(@as(usize, 1), col.result_order.keys[0].column);
    // A qualified name is the column, never the alias: one key more, ranked by it.
    for ([_][]const u8{ "SELECT q AS dup FROM 't' ORDER BY t.dup", "SELECT q AS \"dup\" FROM 't' x ORDER BY \"x\".\"dup\"" }) |sql| {
        const q = try parseFolded(true, a, sql, markers, null, .ordered_groups);
        try std.testing.expectEqual(@as(usize, 2), q.syntax.?.keys.?.len);
        try std.testing.expectEqual(@as(usize, 1), q.result_order.keys[0].column);
    }
    // On one table's plain rows too: ranked by the column `dup`, not by the item aliased so.
    const rows = try parseFolded(true, a, "SELECT q AS dup FROM 't' ORDER BY t.dup", markers, null, .none);
    try std.testing.expectEqualStrings("dup", rows.result_order.rows[0].expr);
    const by_alias = try parseFolded(true, a, "SELECT q AS dup FROM 't' ORDER BY dup", markers, null, .none);
    try std.testing.expectEqualStrings("q", by_alias.result_order.rows[0].expr);
    try std.testing.expect(aliasIs("\"a\"\"b\"", "a\"b"));
    try std.testing.expect(aliasIs("Dup", "dup"));
    try std.testing.expect(!aliasIs("\"dup\"", "\"dup\""));
    try std.testing.expect(!aliasIs("\"dup\"", "du"));
    try std.testing.expect(!aliasIs("\"du\"", "dup"));
}

/// The text of a query whose expression is a chain `depth` links long, in a shape the parser builds without growing its
/// own stack: a constant sum (folded), an OR chain (read as written), a sum over a column (refused by
/// `MAX_EXPR_DEPTH`), a constant sum in the select list, and a COLLATE chain (a postfix chain, refused once read).
fn deepChain(a: std.mem.Allocator, shape: usize, depth: usize) ![]u8 {
    const head = [_][]const u8{ "SELECT count(*) AS n FROM 't' WHERE i < 1", "SELECT count(*) AS n FROM 't' WHERE i = 1", "SELECT count(*) AS n FROM 't' WHERE i < 1", "SELECT 1", "SELECT count(*) AS n FROM 't' WHERE s" };
    const link = [_][]const u8{ " + 1", " OR i = 1", " + i", " + 1", " COLLATE nocase" };
    const tail = [_][]const u8{ "", "", "", " AS x FROM 't'", " = 'a'" };
    var text: std.ArrayList(u8) = .empty;
    errdefer text.deinit(a);
    try text.appendSlice(a, head[shape]);
    for (0..depth) |_| try text.appendSlice(a, link[shape]);
    try text.appendSlice(a, tail[shape]);
    return text.toOwnedSlice(a);
}

const DeepRead = struct {
    shape: usize,
    depth: usize,
    failure: ?anyerror = null,

    fn run(self: *DeepRead) void {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const text = deepChain(arena.allocator(), self.shape, self.depth) catch |err| {
            self.failure = err;
            return;
        };
        // Read through the raised limit: what is measured is the walks, not the refusal of a chain this long.
        _ = parseSqlPlanWith(
            arena.allocator(),
            text,
            .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } },
        ) catch |err| switch (err) {
            // The refusal the lowering makes, by name, of a tree that deep: `MAX_EXPR_DEPTH`.
            error.ExpressionTooDeep => {},
            error.UnexpectedChar => if (self.shape != 4) {
                self.failure = err;
            },
            else => self.failure = err,
        };
    }
};

test "regression: a chain deeper than the recursive walks used to overflow at is read on a small thread" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "thread stack-size hints do not set distinct Windows reservation sizes");
    const builtin = @import("builtin");
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    // The parser builds these chains without growing its own stack, and the walks over them used to recurse once per
    // level: liteparser's `fix_node` at 6,864 (x86_64) to 21,408 (arm64) bytes a level in Debug, and `analyzeExpr` at
    // 240 to 276 optimized, so an 8 MiB thread overflowed by 1,222 levels in Debug and 34,953 optimized. Each shape is
    // read here past that, on such a thread; the walks now take at most 528 bytes a level in Debug and 96 optimized
    // (the fold, which guards its own stack, refuses by name). A crash fails the test run.
    const depth: usize = if (builtin.mode == .debug) 3_000 else 40_000;
    for (0..5) |shape| {
        var read: DeepRead = .{ .shape = shape, .depth = depth };
        const thread = try std.Thread.spawn(.{ .stack_size = 8 << 20 }, DeepRead.run, .{&read});
        thread.join();
        if (read.failure) |err| return err;
    }
}

fn muted(_: []const u8) void {}

/// The select items of `sql`, parsed.
fn itemsOf(sql: [:0]const u8, lp_arena: *c.arena_t) ![]*c.LpNode {
    var message: [*c]const u8 = null;
    const stmts = try parseAll(sql, lp_arena, &message, null);
    if (stmts == null) return error.SqlParseError;
    const sel = stmts.*.items[0].*.u.select;
    const out = try std.testing.allocator.alloc(*c.LpNode, @intCast(sel.result_columns.count));
    for (out, 0..) |*item, i| item.* = sel.result_columns.items[i].*.u.result_column.expr;
    return out;
}

test "an expression is analyzed along its chain in a loop, and off the chain behind the stack guard" {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    const saved = diagnostic_fn;
    diagnostic_fn = muted;
    defer diagnostic_fn = saved;
    var long: std.ArrayList(u8) = .empty;
    defer long.deinit(std.testing.allocator);
    try long.appendSlice(std.testing.allocator, "SELECT i");
    for (0..100_000) |_| try long.appendSlice(std.testing.allocator, " + 1");
    try long.appendSlice(std.testing.allocator, ", 1");
    for (0..100_000) |_| try long.appendSlice(std.testing.allocator, " + 1");
    try long.appendSlice(std.testing.allocator, " + sum(i)");
    for (0..100) |_| try long.appendSlice(std.testing.allocator, " + (1");
    for (0..100) |_| try long.appendSlice(std.testing.allocator, " + i)");
    const sql = try std.testing.allocator.dupeSentinel(u8, long.items, 0);
    defer std.testing.allocator.free(sql);
    const items = try itemsOf(sql, lp_arena);
    defer std.testing.allocator.free(items);
    // The two chains answer, a hundred thousand links each, whatever the thread's stack.
    const column = try analyzeExpr(items[0]);
    try std.testing.expect(column.has_bare_col and !column.has_agg);
    const aggregate = try analyzeExpr(items[1]);
    try std.testing.expect(aggregate.has_agg and aggregate.has_bare_col);
    // What nests off the chain is held to the stack it is given: this one is a hundred levels, and 1 KiB cannot hold it.
    try std.testing.expectError(error.QueryTooDeep, analyzeFrom(items[1], stack_guard.Guard.within(1024)));
    const roomy = try analyzeFrom(items[1], stack_guard.Guard.within(1 << 20));
    try std.testing.expect(roomy.has_agg);
}

test "constantOnly follows a chain in a loop and reads each operand once, whatever the order" {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var long: std.ArrayList(u8) = .empty;
    defer long.deinit(std.testing.allocator);
    try long.appendSlice(std.testing.allocator, "SELECT 1 + (2 * -3), CAST('x' AS date), 1 + i, -(-5), (i + 1) + 2, 1 + (2 + i), NULL, 1");
    for (0..100_000) |_| try long.appendSlice(std.testing.allocator, " + 2");
    try long.appendSlice(std.testing.allocator, ", i");
    for (0..100_000) |_| try long.appendSlice(std.testing.allocator, " + 2");
    try long.appendSlice(std.testing.allocator, ", 1");
    for (0..100_000) |_| try long.appendSlice(std.testing.allocator, " + 2");
    try long.appendSlice(std.testing.allocator, " + i");
    const sql = try std.testing.allocator.dupeSentinel(u8, long.items, 0);
    defer std.testing.allocator.free(sql);
    const items = try itemsOf(sql, lp_arena);
    defer std.testing.allocator.free(items);
    // A constant, wherever the column would stand: the left end, the right end, nested, or nowhere.
    const want = [_]bool{ true, true, false, true, false, false, true, true, false, false };
    try std.testing.expectEqual(want.len, items.len);
    for (items, want, 0..) |item, expect, i| {
        std.testing.expectEqual(expect, constantOnly(item)) catch |err| {
            std.debug.print("item {d}\n", .{i});
            return err;
        };
    }
}

test "the join binder counts the subqueries it is inside, and holds them to the stack" {
    const a = std.testing.allocator;
    const saved = diagnostic_fn;
    diagnostic_fn = muted;
    defer diagnostic_fn = saved;
    const report: literals.Report = .{};
    const Unused = struct {
        fn footer(_: *const anyopaque, _: []const u8) anyerror!*const schema.FileMetaData {
            return error.TestUnexpectedResult;
        }
    };
    const open: Schemas = .{ .ctx = undefined, .footer = Unused.footer };
    var tracker: ReducedTracker = .{ .mark = "__zpq_reduced_in" };
    // At the parser's own limit another subquery is refused before anything is read.
    var deepest = open;
    deepest.depth = c.LP_PARSER_STACK_LIMIT;
    try std.testing.expectError(error.QueryTooDeep, resolveJoin(a, "SELECT 1", &.{}, deepest, report.markers, &tracker, null, false));
    // So is one with no stack left to go on with.
    var starved = open;
    starved.guard = stack_guard.Guard.within(0);
    try std.testing.expectError(error.QueryTooDeep, resolveJoin(a, "SELECT 1", &.{}, starved, report.markers, &tracker, null, false));
    // Short of both, the walk goes on to read the query, and whatever it makes of this one is not that refusal.
    if (resolveJoin(a, "SELECT 1", &.{}, open, report.markers, &tracker, null, false)) |_| {} else |err| try std.testing.expect(err != error.QueryTooDeep);
}

/// `text` of the statement `sql` as `lp_expr_depth` measures it, parsed with no admission.
fn levelsOf(sql: [:0]const u8) !c_long {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const stmts = try parseAll(sql, lp_arena, &message, null);
    try std.testing.expect(stmts != null and stmts.*.count == 1);
    var levels: c_long = 0;
    try std.testing.expectEqual(@as(c_int, 0), c.lp_expr_depth(stmts.*.items[0], &levels));
    return levels;
}

fn chainSql(a: std.mem.Allocator, head: []const u8, link: []const u8, links: usize, tail: []const u8) ![:0]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, head);
    for (0..links) |_| try out.appendSlice(a, link);
    try out.appendSlice(a, tail);
    return out.toOwnedSliceSentinel(a, 0);
}

test "a query's depth counts expression nodes: a run of AND or OR once, a subquery six" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqual(@as(c_long, 1), try levelsOf("SELECT 1"));
    try std.testing.expectEqual(@as(c_long, 2), try levelsOf("SELECT 1 + 1"));
    // The call's own level, and its arguments': `count(*)` has none, as in DuckDB's tree.
    try std.testing.expectEqual(@as(c_long, 1), try levelsOf("SELECT count(*)"));
    try std.testing.expectEqual(@as(c_long, 2), try levelsOf("SELECT sum(i)"));
    // Parentheses are no level: the grammar keeps no node for them.
    try std.testing.expectEqual(@as(c_long, 3), try levelsOf("SELECT ((1 + 1) + 1)"));
    // A chain of k operators is k + 1 levels; a comparison over it is one more.
    try std.testing.expectEqual(
        @as(c_long, 994),
        try levelsOf(try chainSql(a, "SELECT 1", " + 1", 993, " AS x FROM t")),
    );
    try std.testing.expectEqual(
        @as(c_long, 994),
        try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i < 1", " + 1", 992, "")),
    );
    // A run of one AND is one level, 5,000 terms or three, and so is a run of OR; the terms are one level each below
    // it.
    const terms = try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i = 1", " AND i = 1", 5_000, ""));
    try std.testing.expectEqual(@as(c_long, 3), terms);
    try std.testing.expectEqual(
        @as(c_long, 3),
        try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i = 1", " OR i = 1", 5_000, "")),
    );
    // A different operator between them is a level of its own, and so is a nested group on the right.
    try std.testing.expectEqual(
        @as(c_long, 4),
        try levelsOf("SELECT 1 FROM t WHERE i = 1 AND (i = 1 OR i = 2 OR i = 3)"),
    );
    try std.testing.expectEqual(
        @as(c_long, 5),
        try levelsOf("SELECT 1 FROM t WHERE i = 1 AND (i = 1 AND (i = 2 AND i = 3))"),
    );
    // A subquery an expression holds binds with that expression's depth, and costs DuckDB six levels: the `IN` and
    // five.
    const plain = try levelsOf("SELECT 1 FROM t WHERE i < 1 + 1");
    try std.testing.expectEqual(@as(c_long, 3), plain);
    try std.testing.expectEqual(
        plain + 6,
        try levelsOf("SELECT 1 FROM t WHERE i IN (SELECT i FROM u WHERE i < 1 + 1)"),
    );
    try std.testing.expectEqual(
        plain + 6,
        try levelsOf("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE i < 1 + 1)"),
    );
    try std.testing.expectEqual(
        plain + 12,
        try levelsOf("SELECT 1 FROM t WHERE i IN (SELECT i FROM u WHERE i IN (SELECT i FROM v WHERE i < 1 + 1))"),
    );
    // A derived table, a CTE and a compound branch start afresh.
    try std.testing.expectEqual(plain, try levelsOf("SELECT i FROM (SELECT i FROM t WHERE i < 1 + 1) d"));
    try std.testing.expectEqual(plain, try levelsOf("WITH c AS (SELECT i FROM t WHERE i < 1 + 1) SELECT i FROM c"));
    try std.testing.expectEqual(plain, try levelsOf("SELECT i FROM t UNION ALL SELECT i FROM t WHERE i < 1 + 1"));
}

/// Whether `sql` is admitted by `admit`, with what the refusal said.
fn admitted(sql: [:0]const u8, admit: Admit, said: *std.ArrayList(u8)) !void {
    const Capture = struct {
        var out: ?*std.ArrayList(u8) = null;
        fn take(text: []const u8) void {
            out.?.appendSlice(std.testing.allocator, text) catch {};
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.take;
    Capture.out = said;
    defer diagnostic_fn = saved;
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const stmts = try parseAll(sql, lp_arena, &message, admit);
    try std.testing.expect(stmts != null);
}

test "the default limit admits a chain of 993 operators and refuses 994, in each clause, as DuckDB 2.0.1 does" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    // The boundary DuckDB 2.0.1 shows with its default 1000, measured clause by clause: the most operators each
    // answers. Where an expression sits inside a comparison (WHERE, ON, QUALIFY), that comparison is a level of the
    // 994.
    const Region = struct { name: []const u8, head: []const u8, link: []const u8, tail: []const u8, most: usize };
    const clauses = [_]Region{
        .{ .name = "select list", .head = "SELECT i", .link = " + i", .tail = " AS x FROM t", .most = 993 },
        .{ .name = "constants", .head = "SELECT 1", .link = " + 1", .tail = " AS x", .most = 993 },
        .{ .name = "concatenation", .head = "SELECT s", .link = " || s", .tail = " AS x FROM t", .most = 993 },
        .{ .name = "WHERE", .head = "SELECT 1 FROM t WHERE i < i", .link = " + i", .tail = "", .most = 992 },
        .{ .name = "GROUP BY", .head = "SELECT count(*) FROM t GROUP BY i", .link = " + i", .tail = "", .most = 993 },
        .{ .name = "ORDER BY", .head = "SELECT i FROM t ORDER BY i", .link = " + i", .tail = "", .most = 993 },
        .{
            .name = "ON",
            .head = "SELECT 1 FROM t a JOIN t b ON a.i = b.i + 1",
            .link = " + 1",
            .tail = "",
            .most = 991,
        },
        .{
            .name = "HAVING",
            .head = "SELECT i, count(*) FROM t GROUP BY i HAVING count(*) + 1",
            .link = " + 1",
            .tail = " > 0",
            .most = 991,
        },
    };
    for (clauses) |cl| {
        errdefer std.debug.print("clause {s}: its boundary is not {d} operators\n", .{ cl.name, cl.most });
        said.clearRetainingCapacity();
        try admitted(try chainSql(a, cl.head, cl.link, cl.most, cl.tail), .{}, &said);
        try std.testing.expectError(
            error.QueryTooDeep,
            admitted(try chainSql(a, cl.head, cl.link, cl.most + 1, cl.tail), .{}, &said),
        );
    }
}

test "the refusal names the query's depth, the limit and what raises it" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const sql = try chainSql(a, "SELECT 1", " + 1", 20_000, " AS x");
    const Case = struct { knob: Admit.Knob, limit: u32, text: []const u8 };
    const cases = [_]Case{
        .{
            .knob = .flag,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; " ++
                "--max-expression-depth raises it\n",
        },
        .{
            .knob = .option,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; the " ++
                "max_expression_depth option of zpq_open raises it\n",
        },
        .{
            .knob = .setting,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; the " ++
                "operator's ZPQ_MAX_EXPRESSION_DEPTH setting raises it\n",
        },
        .{
            .knob = .none,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is\n",
        },
        // A limit that is not DuckDB's default is not described as DuckDB's.
        .{
            .knob = .flag,
            .limit = 5000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 5000; " ++
                "--max-expression-depth raises it\n",
        },
    };
    for (cases) |case| {
        said.clearRetainingCapacity();
        try std.testing.expectError(
            error.QueryTooDeep,
            admitted(sql, .{ .limits = .{ .max_expression_depth = case.limit }, .knob = case.knob }, &said),
        );
        try std.testing.expectEqualStrings(case.text, said.items);
    }
    // The limit is the query's own depth and no lower: 20,007 levels fit exactly.
    said.clearRetainingCapacity();
    try admitted(sql, .{ .limits = .{ .max_expression_depth = 20_007 } }, &said);
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted(sql, .{ .limits = .{ .max_expression_depth = 20_006 } }, &said),
    );
    // Any whole number from 1 is a limit: `SELECT 1` is 1 + 6 levels, and the least limit that admits it is 7.
    try admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 7 } }, &said);
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 6 } }, &said),
    );
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 1 } }, &said),
    );
}

test "a text zpq wrote itself is not held to the limit, and a user's parse draws on the query's memory" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const sql = try chainSql(a, "SELECT 1", " + 1", 5_000, " AS x");
    // No admission at all: what zpq writes from a query it already admitted.
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    try std.testing.expect((try parseAll(sql, lp_arena, &message, null)) != null);
    // A budget that holds the text and its tree admits the query; one that does not refuses it, by the memory
    // diagnostic's error, before a tree that size is built.
    errdefer std.debug.print("budget {d} of a text of {d}\n", .{ 64 << 20, sql.len });
    const deep: limits.Limits = .{ .max_expression_depth = 100_000 };
    try admitted(sql, .{ .limits = deep, .max_memory = 64 << 20 }, &said);
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = 64 << 10 }, &said),
    );
    // The text alone may be as much as the budget, or more.
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = sql.len }, &said),
    );
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = sql.len - 1 }, &said),
    );
    // A tree 100 times the budget is not built: the parse stops within a token of the limit.
    var long: std.ArrayList(u8) = .empty;
    try long.appendSlice(a, "SELECT 1");
    for (0..200_000) |_| try long.appendSlice(a, " + 1");
    try long.appendSlice(a, " AS x");
    const big = try a.dupeSentinel(u8, long.items, 0);
    const lp_small = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_small);
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        parseAll(big, lp_small, &message, .{ .limits = deep, .max_memory = big.len + (1 << 20) }),
    );
    var held: usize = 0;
    c.arena_stats(lp_small, &held, null, null);
    errdefer std.debug.print("the parse held {d} bytes under a limit of 1 MiB\n", .{held});
    try std.testing.expect(held < 4 << 20);
}

test "a staged query's user text is admitted before a stage runs, and a syntax error is left to the real parse" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const Capture = struct {
        var out: ?*std.ArrayList(u8) = null;
        fn take(text: []const u8) void {
            out.?.appendSlice(std.testing.allocator, text) catch {};
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.take;
    Capture.out = &said;
    defer diagnostic_fn = saved;
    // The outer query of a CTE or a derived table, over the scratch files its stages wrote, is the user's own text.
    const outer = try chainSql(a, "SELECT count(*) AS n FROM '.zpq-cte-1/c0.parquet' WHERE id < 1", " + 1", 1_000, "");
    try std.testing.expectError(error.QueryTooDeep, admitText(a, outer, .{ .knob = .flag }));
    try std.testing.expect(std.mem.indexOf(u8, said.items, "--max-expression-depth raises it") != null);
    // Raised, or short enough, it is admitted; so is the budget's refusal.
    try admitText(a, outer, .{ .limits = .{ .max_expression_depth = 2_000 } });
    try admitText(a, "SELECT count(*) AS n FROM 't' WHERE id < 1 + 1", .{});
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitText(a, outer, .{ .limits = .{ .max_expression_depth = 2_000 }, .max_memory = 64 << 10 }),
    );
    // A text the grammar does not take, or a rewrite refuses, is the real parse's to report, with its own message.
    said.clearRetainingCapacity();
    try admitText(a, "SELEKT 1", .{});
    try admitText(a, "SELECT count(*) AS n FROM 't' WHERE", .{});
    try std.testing.expectEqual(@as(usize, 0), said.items.len);
}

test "a reduction's IN needs unique keys, and the query's own IN takes repeats" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fakeFile = @import("parser_tests.zig").fakeFile;

    var f = try fakeFile(a, &.{ "fk1", "fk2", "fk3", "amt" }, &.{ .INT64, .INT64, .INT64, .INT64 });
    f.num_rows = 1000;
    var b = try fakeFile(a, &.{ "pk1", "bcol", "tag" }, &.{ .INT64, .INT64, .INT64 });
    b.num_rows = 100;
    var c_tab = try fakeFile(a, &.{ "pk2", "cval" }, &.{ .INT64, .INT64 });
    c_tab.num_rows = 50;
    var d = try fakeFile(a, &.{ "pk3", "dval" }, &.{ .INT64, .INT64 });
    d.num_rows = 10;

    const TableMap = struct {
        entries: []const struct { path: []const u8, meta: *const schema.FileMetaData },
        fn footer(raw: *const anyopaque, path: []const u8) anyerror!*const schema.FileMetaData {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            for (self.entries) |e| if (std.mem.eql(u8, e.path, path)) return e.meta;
            return error.FileNotFound;
        }
    };
    const map: TableMap = .{ .entries = &.{
        .{ .path = "f.parquet", .meta = &f },
        .{ .path = "b.parquet", .meta = &b },
        .{ .path = "c.parquet", .meta = &c_tab },
        .{ .path = "d.parquet", .meta = &d },
    } };
    const schemas: Schemas = .{ .ctx = &map, .footer = TableMap.footer };

    // TPC-DS 33/56/60 shape: 2 reduced dimensions on probe (`c`, `d`) + user IN on read build (`b`).
    {
        const pq = (try parseSqlJoinPlan(
            a,
            "SELECT b.bcol, sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b, 'c.parquet' c, 'd.parquet' d " ++
                "WHERE b.tag IN (SELECT tag FROM 'b.parquet' WHERE bcol = 1) " ++
                "AND f.fk1 = b.pk1 AND f.fk2 = c.pk2 AND c.cval > 2 AND f.fk3 = d.pk3 AND d.dval = 7 GROUP BY b.bcol",
            schemas,
        )).?;
        const j = pq.syntax.?.join.?;
        try std.testing.expectEqual(@as(usize, 2), j.semis.len);
        try std.testing.expect(j.semis[0].unique);
        try std.testing.expectEqualStrings("c.parquet", j.semis[0].build.path);
        try std.testing.expect(j.semis[1].unique);
        try std.testing.expectEqualStrings("d.parquet", j.semis[1].build.path);
        try std.testing.expectEqual(@as(usize, 1), j.build.semis.len);
        try std.testing.expect(!j.build.semis[0].unique);
        try std.testing.expectEqualStrings("b.parquet", j.build.semis[0].build.path);
    }

    // User IN on probe beside 0, 1, and 2 reduced dims; includes same (fk, path, key) with different WHERE
    // and user IN on build with identical (fk, path, key, where) as probe's reduced dim.
    {
        const zero = (try parseSqlJoinPlan(
            a,
            "SELECT b.bcol, sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b WHERE f.fk1 = b.pk1 AND f.fk2 IN (SELECT pk2 FROM 'c.parquet') GROUP BY b.bcol",
            schemas,
        )).?;
        try std.testing.expectEqual(@as(usize, 1), zero.syntax.?.join.?.semis.len);
        try std.testing.expect(!zero.syntax.?.join.?.semis[0].unique);

        const one = (try parseSqlJoinPlan(
            a,
            "SELECT b.bcol, sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b, 'c.parquet' c " ++
                "WHERE f.fk1 = b.pk1 AND f.fk2 = c.pk2 AND c.cval > 2 " ++
                "AND f.fk2 IN (SELECT pk2 FROM 'c.parquet' WHERE cval > 9) GROUP BY b.bcol",
            schemas,
        )).?;
        const s1 = one.syntax.?.join.?.semis;
        try std.testing.expectEqual(@as(usize, 2), s1.len);
        // The user's own IN (cval > 9) was already in WHERE; reduction appended cval > 2.
        try std.testing.expect(!s1[0].unique);
        try std.testing.expect(s1[1].unique);

        const two = (try parseSqlJoinPlan(
            a,
            "SELECT b.bcol, sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b, 'c.parquet' c, 'd.parquet' d " ++
                "WHERE f.fk1 = b.pk1 AND f.fk2 = c.pk2 AND c.cval > 2 AND f.fk3 = d.pk3 AND d.dval = 7 " ++
                "AND b.tag IN (SELECT pk2 FROM 'c.parquet' WHERE cval > 2) GROUP BY b.bcol",
            schemas,
        )).?;
        const j2 = two.syntax.?.join.?;
        try std.testing.expectEqual(@as(usize, 2), j2.semis.len);
        try std.testing.expect(j2.semis[0].unique);
        try std.testing.expect(j2.semis[1].unique);
        try std.testing.expectEqual(@as(usize, 1), j2.build.semis.len);
        try std.testing.expect(!j2.build.semis[0].unique);
    }

    // Chained reduction c -> b -> f beside a user IN on b: reduced edge is unique, user IN is not.
    {
        var b2 = try fakeFile(a, &.{ "pk1", "fk2", "tag" }, &.{ .INT64, .INT64, .INT64 });
        b2.num_rows = 100;
        const map2: TableMap = .{ .entries = &.{
            .{ .path = "f.parquet", .meta = &f },
            .{ .path = "b.parquet", .meta = &b2 },
            .{ .path = "c.parquet", .meta = &c_tab },
            .{ .path = "d.parquet", .meta = &d },
        } };
        const schemas2: Schemas = .{ .ctx = &map2, .footer = TableMap.footer };
        const chained = (try parseSqlJoinPlan(
            a,
            "SELECT sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b, 'c.parquet' c " ++
                "WHERE f.fk1 = b.pk1 AND b.fk2 = c.pk2 AND c.cval = 1 " ++
                "AND b.tag IN (SELECT pk3 FROM 'd.parquet' WHERE dval = 2)",
            schemas2,
        )).?;
        const outer_semi = chained.syntax.?.join.?;
        // Single reduced dimension (`b` -> `f`, main build = `b`) stays unique; user IN inside `b` stays non-unique.
        try std.testing.expectEqualStrings("b.parquet", outer_semi.build.path);
        try std.testing.expectEqual(@as(usize, 2), outer_semi.build.semis.len);
        try std.testing.expect(!outer_semi.build.semis[0].unique);
        try std.testing.expectEqualStrings("d.parquet", outer_semi.build.semis[0].build.path);
        try std.testing.expect(outer_semi.build.semis[1].unique);
        try std.testing.expectEqualStrings("c.parquet", outer_semi.build.semis[1].build.path);
    }

    // Plan preservation: star join with read dims picks identical build, dims, and reduced semis.
    {
        const star = (try parseSqlJoinPlan(
            a,
            "SELECT b.bcol, c.cval, sum(amt) AS s FROM 'f.parquet' f, 'b.parquet' b, 'c.parquet' c, 'd.parquet' d " ++
                "WHERE f.fk1 = b.pk1 AND f.fk2 = c.pk2 AND f.fk3 = d.pk3 AND d.dval = 1 GROUP BY b.bcol, c.cval",
            schemas,
        )).?;
        const j = star.syntax.?.join.?;
        try std.testing.expectEqual(syntax.JoinKind.inner, j.kind);
        try std.testing.expectEqualStrings("b.parquet", j.build.path);
        try std.testing.expectEqual(@as(usize, 1), j.dims.len);
        try std.testing.expectEqualStrings("c.parquet", j.dims[0].build.path);
        try std.testing.expectEqual(@as(usize, 1), j.semis.len);
        try std.testing.expect(j.semis[0].unique);
        try std.testing.expectEqualStrings("d.parquet", j.semis[0].build.path);
    }

    // A user's alias that spells the mark makes no IN a reduction's.
    {
        const aliased = (try parseSqlJoinPlan(
            a,
            "SELECT count(*) AS n FROM 'f.parquet' f, 'd.parquet' d, 'b.parquet' b WHERE f.fk1 = d.pk3 AND f.fk2 = b.pk1 " ++
                "AND f.fk3 IN (SELECT pk2 AS \"__zpq_reduced_in\" FROM 'c.parquet')",
            schemas,
        )).?;
        const aj = aliased.syntax.?.join.?;
        try std.testing.expectEqual(@as(usize, 2), aj.semis.len);
        try std.testing.expect(!aj.semis[0].unique);
        try std.testing.expectEqualStrings("c.parquet", aj.semis[0].build.path);
        try std.testing.expect(aj.semis[1].unique);
    }
}

test "sql_parser: diagnosticPrint prints what fits above 8 KiB and still scrubs inline SAS (P1-1)" {
    const Capture = struct {
        var bytes: [8192]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };
    const saved = diagnostic_fn;
    diagnostic_fn = Capture.write;
    defer diagnostic_fn = saved;

    const a = std.testing.allocator;
    const pad = try a.alloc(u8, 9000);
    defer a.free(pad);
    @memset(pad, 'x');

    // Over-8 KiB diagnostic is truncated to what fits rather than dropped.
    Capture.len = 0;
    diagnosticPrint("sql parse error: near '{s}'\n", .{pad});
    try std.testing.expectEqual(@as(usize, 8192), Capture.len);
    try std.testing.expect(std.mem.startsWith(u8, Capture.bytes[0..Capture.len], "sql parse error: near 'xxxx"));

    // Over-8 KiB diagnostic with a signed URL still strips the comma-bearing SAS query.
    Capture.len = 0;
    const marker = "SAS_MARKER_DO_NOT_PRINT";
    diagnosticPrint(
        "sql parse error: near 'https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&spr=https,http&sig={s}' {s}\n",
        .{ marker, pad },
    );
    const out = Capture.bytes[0..Capture.len];
    try std.testing.expect(out.len > 4096);
    try std.testing.expect(std.mem.startsWith(u8, out, "sql parse error: near 'https://exampleaccount.blob.core.windows.net/c/a.parquet' xxx"));
    try std.testing.expect(std.mem.indexOf(u8, out, marker) == null);
}

test "the parser gives its later forms only to a caller who knows them" {
    const lp_arena = c.arena_create(16 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const clause = "SELECT a FROM t QUALIFY a > 1";
    try std.testing.expect((try parseAll(clause, lp_arena, &message, null)) == null);
    const read = try parse_admit.parseAll(clause, lp_arena, &message, null, null, c.LP_ALL_FORMS);
    try std.testing.expect(read.*.items[0].*.u.select.qualify != null);
    for ([_][:0]const u8{
        "SELECT * EXCLUDE (a) FROM t",
        "SELECT COLUMNS(* EXCLUDE a REPLACE (b + 1 AS b) RENAME (b AS c)), t.* REPLACE (1 AS a) FROM t",
        "SELECT a FROM t OFFSET 2",
        "SELECT a FROM t ORDER BY a OFFSET 2 LIMIT 1",
        "SELECT DISTINCT ON (a) a, b FROM t",
        "(SELECT a FROM t) UNION ALL (SELECT a FROM t)",
        "SELECT a FROM ((SELECT a FROM t) UNION ALL SELECT a FROM t)",
        "SELECT a FROM t EXCEPT ALL SELECT a FROM t",
        "SELECT a FROM t UNION ALL BY NAME SELECT a FROM t",
        "SELECT x.a FROM t, LATERAL (SELECT t.a) x",
        "SELECT count(*) FROM t GROUP BY GROUPING SETS (a, ())",
        "SELECT sum(a,) FROM t",
        "SELECT count(*) FROM t GROUP BY ROLLUP ((a, b,))",
    }) |form| {
        errdefer std.debug.print("{s}\n", .{form});
        try std.testing.expect((try parseAll(form, lp_arena, &message, null)) == null);
        const known = try parse_admit.parseAll(form, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(known != null);
        // Printed, copied and compared with all that is new in it.
        const root = known.*.items[0];
        const printed = c.lp_ast_to_sql(root, lp_arena) orelse return error.OutOfMemory;
        const again = try parse_admit.parseAll(printed, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(again != null and c.lp_node_equal(root, again.*.items[0]) != 0);
        try std.testing.expect(c.lp_node_equal(root, c.lp_node_clone(lp_arena, root)) != 0);
    }
    // The same words as names mean the same to both.
    for ([_][:0]const u8{
        "SELECT qualify FROM t WHERE qualify > 1 GROUP BY qualify ORDER BY qualify DESC",
        "SELECT qualify.a, a qualify FROM t qualify",
        "SELECT a FROM t AS qualify JOIN u ON qualify.a = u.a",
        "SELECT offset, offset - 1 FROM t offset WHERE offset + 1 > 2 ORDER BY a, offset DESC LIMIT 1",
        "SELECT ALL offset - 1, substring(b FOR offset + 1) FROM t",
        "SELECT a * exclude, lateral, name, grouping sets FROM lateral",
        "SELECT (a), ((b)), (SELECT max(a) FROM t) FROM ((SELECT a FROM t) x JOIN u ON ((x.a) = (u.a)))",
    }) |names| {
        errdefer std.debug.print("{s}\n", .{names});
        const old = try parseAll(names, lp_arena, &message, null);
        const new = try parse_admit.parseAll(names, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(old != null and new != null);
        try std.testing.expect(c.lp_node_equal(old.*.items[0], new.*.items[0]) != 0);
    }
}
