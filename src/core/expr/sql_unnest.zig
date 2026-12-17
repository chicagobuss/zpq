//! Subquery unnesting into derived `WITH` tables (step 1b correlated scalars, step 1c EXISTS/IN).
//!
//! Runs inside `stages.dispatch` after `sql_cte.plan` and `sql_columns.expand`, so every table in the current block's
//! `FROM` is already a file, glob, or staged `MemTable` / scratch file with a real column list.
//!
//! Ownership contract: `step` takes `scratch` (AST inspection, column lists, intermediate work) and `query` (table
//! paths passed to `table_columns`/`key_compat` and the returned SQL string). Nothing from `lp_arena` or `scratch` is
//! ever returned or handed to a callback that can outlive `step`.
const std = @import("std");
const c = @import("liteparser_c");
const literals = @import("sql_literals.zig");
const sql_setops = @import("sql_setops.zig");
const sql_parser = @import("sql_parser.zig");
const sql_join = @import("sql_join.zig");
const parser = @import("parser.zig");
const stack_guard = @import("../stack_guard.zig");

const span = sql_join.span;
const stripQuotes = sql_join.stripQuotes;

pub const KeyCompat = struct {
    in_filter: bool = false,
    direct_copy: bool = false,
};

pub const TableColumns = struct {
    ctx: *anyopaque,
    columns: *const fn (ctx: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8,
    key_compat: ?*const fn (
        ctx: *anyopaque,
        arena: std.mem.Allocator,
        inner_table: []const u8,
        inner_col: []const u8,
        outer_table: []const u8,
        outer_col: []const u8,
    ) KeyCompat = null,
};

pub const TableRef = struct {
    node: *c.LpNode,
    path: []const u8,
    alias: ?[]const u8,
    stem: []const u8,
    cols: []const []const u8,
    null_supplied: bool = false,

    fn qualifier(self: TableRef) []const u8 {
        return self.alias orelse self.stem;
    }

    fn matchesQualifier(self: TableRef, q: []const u8) bool {
        return std.ascii.eqlIgnoreCase(self.qualifier(), q);
    }

    fn hasCol(self: TableRef, col: []const u8) bool {
        for (self.cols) |name| if (std.ascii.eqlIgnoreCase(name, col)) return true;
        return false;
    }
};

const Scope = struct {
    sc: std.mem.Allocator,
    q: std.mem.Allocator,
    outer: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
};

fn fileStem(path: []const u8) []const u8 {
    const base = std.fs.path.basename(path);
    return if (std.mem.lastIndexOfScalar(u8, base, '.')) |dot| base[0..dot] else base;
}

/// Fast O(N) check to skip parsing when `sql` cannot contain a subquery (`(SELECT`, `(WITH`, or `EXISTS`).
pub fn mayHaveSubquery(sql: []const u8) bool {
    var i: usize = 0;
    while (i < sql.len) {
        const ch = sql[i];
        if (ch == '\'' or ch == '"') {
            i = sql_setops.quotedEnd(sql, i);
        } else if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            i = (std.mem.indexOfScalarPos(u8, sql, i + 2, '\n') orelse return false) + 1;
        } else if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            i = (std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse return false) + 2;
        } else if (ch == '(') {
            var j = i + 1;
            while (j < sql.len and (std.ascii.isWhitespace(sql[j]) or sql[j] == '(')) j += 1;
            if (j < sql.len and sql_setops.startsWord(sql, j)) {
                const w = sql_setops.wordAt(sql, j);
                if (sql_setops.eql(w, "select") or sql_setops.eql(w, "with")) return true;
            }
            i += 1;
        } else if (sql_setops.startsWord(sql, i)) {
            const w = sql_setops.wordAt(sql, i);
            if (sql_setops.eql(w, "exists")) return true;
            i += w.len;
        } else i += 1;
    }
    return false;
}

fn isNameTaken(sql: []const u8, outer: []const TableRef, inner: []const TableRef, used: []const []const u8, cand: []const u8) bool {
    if (std.ascii.findIgnoreCase(sql, cand) != null) return true;
    for (used) |u| if (std.ascii.eqlIgnoreCase(u, cand)) return true;
    for ([_][]const TableRef{ outer, inner }) |tables| for (tables) |t| {
        if (t.matchesQualifier(cand) or std.ascii.eqlIgnoreCase(t.stem, cand) or t.hasCol(cand)) return true;
    };
    return false;
}

/// Choose a collision-free identifier (`start_idx = null` tries `base` first, then `base_0..`; else `base0..`).
fn pickFreshName(
    sc: std.mem.Allocator,
    sql: []const u8,
    outer: []const TableRef,
    inner: []const TableRef,
    used: *std.ArrayList([]const u8),
    base: []const u8,
    start_idx: ?usize,
) ![]const u8 {
    if (start_idx == null and !isNameTaken(sql, outer, inner, used.items, base)) {
        try used.append(sc, base);
        return base;
    }
    var idx: usize = start_idx orelse 0;
    while (true) : (idx += 1) {
        const cand = if (start_idx == null)
            try std.fmt.allocPrint(sc, "{s}_{d}", .{ base, idx })
        else
            try std.fmt.allocPrint(sc, "{s}{d}", .{ base, idx });
        if (!isNameTaken(sql, outer, inner, used.items, cand)) {
            try used.append(sc, cand);
            return cand;
        }
    }
}

/// Restore `sql_literals` markers (`GROUP BY ALL`, `ILIKE`) after `sql_join.toSql`.
pub fn restoreMarkers(arena: std.mem.Allocator, unparsed: []const u8, markers: literals.Markers) ![]const u8 {
    var out = try arena.dupe(u8, unparsed);
    if (!markers.rewrote) return out;
    const g = markers.groupAll();
    if (g.len > 0 and std.mem.indexOf(u8, out, g) != null) out = try std.mem.replaceOwned(u8, arena, out, g, "ALL");
    const esc = markers.ilikeEscape();
    if (esc.len > 0) {
        const needle = try std.fmt.allocPrint(arena, " ESCAPE '{s}'", .{esc});
        while (std.ascii.findIgnoreCase(out, needle)) |esc_at| {
            var last: ?usize = null;
            var i: usize = 0;
            while (i < esc_at) {
                if (out[i] == '\'' or out[i] == '"') {
                    i = sql_setops.quotedEnd(out, i);
                } else if (sql_setops.startsWord(out, i)) {
                    const w = sql_setops.wordAt(out, i);
                    if (std.ascii.eqlIgnoreCase(w, "like")) last = i;
                    i += w.len;
                } else i += 1;
            }
            const like_at = last orelse break;
            out = try std.mem.concat(arena, u8, &.{ out[0..like_at], "ILIKE", out[like_at + 4 .. esc_at], out[esc_at + needle.len ..] });
        }
    }
    return out;
}

// ---------------------------------------------------------------------------
// Table collection & lexical scope resolution
// ---------------------------------------------------------------------------

/// Collect FROM tables into `out`, duping table paths into `q` before calling `tc.columns`.
fn collectFromTables(
    sc: std.mem.Allocator,
    q: std.mem.Allocator,
    from_opt: ?*c.LpNode,
    tc: TableColumns,
    out: *std.ArrayList(TableRef),
    null_supplied: bool,
) !void {
    const from = from_opt orelse return;
    switch (from.kind) {
        c.LP_FROM_TABLE => {
            const raw = span(from.u.from_table.name);
            if (raw.len == 0) return;
            const path = try q.dupe(u8, stripQuotes(raw));
            const alias = if (from.u.from_table.alias) |a| try sc.dupe(u8, stripQuotes(span(a))) else null;
            const cols = tc.columns(tc.ctx, sc, path) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => &.{},
            };
            try out.append(sc, .{ .node = from, .path = path, .alias = alias, .stem = fileStem(path), .cols = cols, .null_supplied = null_supplied });
        },
        c.LP_JOIN_CLAUSE => {
            const j = from.u.join;
            try collectFromTables(sc, q, j.left, tc, out, null_supplied or (j.join_type & (c.LP_JOIN_RIGHT | c.LP_JOIN_FULL) != 0));
            try collectFromTables(sc, q, j.right, tc, out, null_supplied or (j.join_type & (c.LP_JOIN_LEFT | c.LP_JOIN_FULL) != 0));
        },
        c.LP_FROM_SUBQUERY => {
            const sub: *c.LpNode = from.u.from_subquery.select orelse return;
            if (sub.kind == c.LP_JOIN_CLAUSE or sub.kind == c.LP_FROM_TABLE or sub.kind == c.LP_FROM_SUBQUERY)
                return collectFromTables(sc, q, sub, tc, out, null_supplied);
            const alias = if (from.u.from_subquery.alias) |a| try sc.dupe(u8, stripQuotes(span(a))) else null;
            var cols: std.ArrayList([]const u8) = .empty;
            if (sub.kind == c.LP_STMT_SELECT) {
                for (0..@intCast(sub.u.select.result_columns.count)) |i| {
                    const rc: *c.LpNode = sub.u.select.result_columns.items[i] orelse continue;
                    if (rc.kind != c.LP_RESULT_COLUMN) continue;
                    if (rc.u.result_column.alias) |al| {
                        try cols.append(sc, try sc.dupe(u8, stripQuotes(span(al))));
                    } else if (rc.u.result_column.expr) |e_c| {
                        const e: *c.LpNode = e_c;
                        if (e.kind == c.LP_EXPR_COLUMN_REF) try cols.append(sc, try sc.dupe(u8, stripQuotes(span(e.u.column_ref.column))));
                    }
                }
            }
            try out.append(sc, .{ .node = from, .path = "", .alias = alias, .stem = alias orelse "", .cols = cols.items, .null_supplied = null_supplied });
        },
        else => {},
    }
}

const ColScope = union(enum) { inner: usize, outer: usize, ambiguous, unresolved };

fn resolveColRef(ref: *c.LpNode, inner: []const TableRef, outer: []const TableRef) ColScope {
    const col = stripQuotes(span(ref.u.column_ref.column));
    if (ref.u.column_ref.table) |tbl| {
        const q = stripQuotes(span(tbl));
        for ([_][]const TableRef{ inner, outer }, 0..) |tables, scope| {
            var hit: ?usize = null;
            for (tables, 0..) |t, i| if (t.matchesQualifier(q)) {
                if (hit != null) return .ambiguous;
                hit = i;
            };
            if (hit) |idx| return if (scope == 0) .{ .inner = idx } else .{ .outer = idx };
        }
        return .unresolved;
    }
    for ([_][]const TableRef{ inner, outer }, 0..) |tables, scope| {
        var hit: ?usize = null;
        for (tables, 0..) |t, i| if (t.hasCol(col)) {
            if (hit != null) return .ambiguous;
            hit = i;
        };
        if (hit) |idx| return if (scope == 0) .{ .inner = idx } else .{ .outer = idx };
    }
    return .unresolved;
}

// ---------------------------------------------------------------------------
// Unified AST walker & scope-boundary inspection
// ---------------------------------------------------------------------------

fn subquerySelect(nd: *c.LpNode) ?*c.LpNode {
    return switch (nd.kind) {
        c.LP_EXPR_SUBQUERY => nd.u.subquery.select,
        c.LP_EXPR_EXISTS => nd.u.exists.select,
        c.LP_EXPR_IN => nd.u.in.select,
        else => null,
    };
}

fn walkAst(root_opt: ?*c.LpNode, ctx: anytype) bool {
    const root = root_opt orelse return false;
    const Ctx = @TypeOf(ctx.*);
    const H = struct {
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            return @as(*Ctx, @ptrCast(@alignCast(v.*.user_data))).visit(n, v);
        }
    };
    var visitor: c.LpVisitor = .{ .user_data = ctx, .enter = H.enter, .leave = null };
    return c.lp_ast_walk(root, &visitor) != 0;
}

fn walkJoinOns(from_opt: ?*c.LpNode, ctx: anytype) anyerror!bool {
    const from = from_opt orelse return false;
    if (from.kind != c.LP_JOIN_CLAUSE) return false;
    if (try walkJoinOns(from.u.join.left, ctx)) return true;
    if (try walkJoinOns(from.u.join.right, ctx)) return true;
    return try ctx.onExpr(from.u.join.on_expr);
}

fn exprHasOuterRef(s: Scope, expr_opt: ?*c.LpNode, inner: []const TableRef) error{ OutOfMemory, QueryTooDeep }!bool {
    const Ctx = struct {
        s: Scope,
        inner: []const TableRef,
        found: bool = false,
        err: ?anyerror = null,

        fn visit(self: *@This(), n: [*c]c.LpNode, v: [*c]c.LpVisitor) c_int {
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_COLUMN_REF) {
                if (resolveColRef(nd, self.inner, self.s.outer) == .outer) {
                    self.found = true;
                    return 2;
                }
                return 0;
            }
            if (subquerySelect(nd)) |sub| {
                if (nd.kind == c.LP_EXPR_IN) {
                    if (nd.u.in.expr) |lhs| _ = c.lp_ast_walk(lhs, v);
                    if (self.found or self.err != null) return 2;
                }
                if (hasOuterRefWithShadow(self.s, sub, self.inner) catch |e| {
                    self.err = e;
                    return 2;
                }) {
                    self.found = true;
                    return 2;
                }
                return 1;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .s = s, .inner = inner };
    if (walkAst(expr_opt, &ctx)) return error.OutOfMemory;
    if (ctx.err) |e| return if (e == error.QueryTooDeep) error.QueryTooDeep else error.OutOfMemory;
    return ctx.found;
}

fn joinOnHasOuterRef(s: Scope, from_opt: ?*c.LpNode, inner: []const TableRef) error{ OutOfMemory, QueryTooDeep }!bool {
    const H = struct {
        s: Scope,
        inner: []const TableRef,
        fn onExpr(self: *@This(), expr: ?*c.LpNode) error{ OutOfMemory, QueryTooDeep }!bool {
            return exprHasOuterRef(self.s, expr, self.inner);
        }
    };
    var h: H = .{ .s = s, .inner = inner };
    return walkJoinOns(from_opt, &h) catch |e| switch (e) {
        error.QueryTooDeep => error.QueryTooDeep,
        else => error.OutOfMemory,
    };
}

fn hasOuterRefWithShadow(s: Scope, node: *c.LpNode, shadow: []const TableRef) error{ OutOfMemory, QueryTooDeep }!bool {
    if (!s.guard.ok()) return error.QueryTooDeep;
    switch (node.kind) {
        c.LP_COMPOUND_SELECT => {
            if (node.u.compound.left) |l| if (try hasOuterRefWithShadow(s, l, shadow)) return true;
            if (node.u.compound.right) |r| if (try hasOuterRefWithShadow(s, r, shadow)) return true;
            return false;
        },
        c.LP_STMT_SELECT => {},
        else => return false,
    }
    const sel = &node.u.select;
    var local_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(s.sc, s.q, sel.from, s.tc, &local_tables, false);
    const inner = if (shadow.len == 0) local_tables.items else try std.mem.concat(s.sc, TableRef, &.{ local_tables.items, shadow });

    if (sel.with) |w_c| {
        const w: *c.LpNode = w_c;
        if (w.kind == c.LP_WITH) for (0..@intCast(w.u.with.ctes.count)) |i| {
            const cte: *c.LpNode = w.u.with.ctes.items[i] orelse continue;
            if (cte.kind == c.LP_CTE and cte.u.cte.select != null)
                if (try hasOuterRefWithShadow(s, cte.u.cte.select, inner)) return true;
        };
    }
    for ([_]c.LpNodeList{ sel.result_columns, sel.group_by, sel.order_by }) |lst| {
        for (0..@intCast(lst.count)) |i| if (try exprHasOuterRef(s, lst.items[i], inner)) return true;
    }
    for ([_]?*c.LpNode{ sel.where, sel.having }) |opt| if (try exprHasOuterRef(s, opt, inner)) return true;
    return joinOnHasOuterRef(s, sel.from, inner);
}

fn scanSubqueries(sc: ?std.mem.Allocator, root_opt: ?*c.LpNode, out: ?*std.ArrayList(*c.LpNode), include_in: bool) !bool {
    const Ctx = struct {
        sc: ?std.mem.Allocator,
        out: ?*std.ArrayList(*c.LpNode),
        include_in: bool,
        hit: bool = false,
        err: bool = false,
        fn visit(self: *@This(), n: [*c]c.LpNode, v: [*c]c.LpVisitor) c_int {
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_SUBQUERY) {
                if (self.out) |lst| lst.append(self.sc.?, nd) catch {
                    self.err = true;
                    return 2;
                };
                self.hit = true;
                return if (self.out != null) 1 else 2;
            }
            if (nd.kind == c.LP_EXPR_EXISTS or
                (self.include_in and ((nd.kind == c.LP_EXPR_IN and nd.u.in.select != null) or nd.kind == c.LP_EXPR_VARIABLE)))
            {
                if (self.out == null) {
                    self.hit = true;
                    return 2;
                }
                return 1;
            }
            if (nd.kind == c.LP_EXPR_IN and nd.u.in.select != null) {
                if (nd.u.in.expr) |lhs| _ = c.lp_ast_walk(lhs, v);
                return if (self.err or (self.out == null and self.hit)) 2 else 1;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .sc = sc, .out = out, .include_in = include_in };
    if (walkAst(root_opt, &ctx) or ctx.err) return error.OutOfMemory;
    return ctx.hit;
}

// ---------------------------------------------------------------------------
// Step 1b provably-INNER scalar proof checks
// ---------------------------------------------------------------------------

fn isHb1AggName(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "avg") or std.ascii.eqlIgnoreCase(name, "sum") or
        std.ascii.eqlIgnoreCase(name, "min") or std.ascii.eqlIgnoreCase(name, "max");
}

fn isAnyAggFuncName(name: []const u8) bool {
    return isHb1AggName(name) or std.ascii.eqlIgnoreCase(name, "count") or parser.isSqlAggName(name);
}

/// Validates that `expr` evaluates to NULL on an empty group (>= 1 agg in {sum,avg,min,max}, NULL-preserving wrapper).
fn validateCorrAggExpr(expr_opt: ?*c.LpNode) error{CorrelatedSubqueryNotSupported}!void {
    const S = struct {
        aggs: usize = 0,
        fn check(self: *@This(), node_opt: ?*c.LpNode, inside_agg: bool) error{CorrelatedSubqueryNotSupported}!void {
            const nd = node_opt orelse return error.CorrelatedSubqueryNotSupported;
            if (inside_agg) {
                switch (nd.kind) {
                    c.LP_EXPR_COLUMN_REF, c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_BOOL, c.LP_EXPR_LITERAL_NULL, c.LP_EXPR_VARIABLE => return,
                    c.LP_EXPR_UNARY_OP => return self.check(nd.u.unary.operand, true),
                    c.LP_EXPR_BINARY_OP => {
                        try self.check(nd.u.binary.left, true);
                        return self.check(nd.u.binary.right, true);
                    },
                    c.LP_EXPR_CAST => return self.check(nd.u.cast.expr, true),
                    c.LP_EXPR_CASE => {
                        if (nd.u.case_.operand) |op| try self.check(op, true);
                        for (0..@intCast(nd.u.case_.when_exprs.count)) |i| try self.check(nd.u.case_.when_exprs.items[i], true);
                        if (nd.u.case_.else_expr) |el| try self.check(el, true);
                    },
                    c.LP_EXPR_FUNCTION => {
                        if (isAnyAggFuncName(span(nd.u.function.name)) or nd.u.function.over != null)
                            return error.CorrelatedSubqueryNotSupported;
                        for (0..@intCast(nd.u.function.args.count)) |i| try self.check(nd.u.function.args.items[i], true);
                    },
                    else => return error.CorrelatedSubqueryNotSupported,
                }
                return;
            }
            switch (nd.kind) {
                c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_NULL, c.LP_EXPR_VARIABLE => return,
                c.LP_EXPR_UNARY_OP => {
                    if (nd.u.unary.op != c.LP_UOP_MINUS and nd.u.unary.op != c.LP_UOP_PLUS)
                        return error.CorrelatedSubqueryNotSupported;
                    return self.check(nd.u.unary.operand, false);
                },
                c.LP_EXPR_BINARY_OP => {
                    switch (nd.u.binary.op) {
                        c.LP_OP_ADD, c.LP_OP_SUB, c.LP_OP_MUL, c.LP_OP_DIV, c.LP_OP_MOD => {},
                        else => return error.CorrelatedSubqueryNotSupported,
                    }
                    try self.check(nd.u.binary.left, false);
                    return self.check(nd.u.binary.right, false);
                },
                c.LP_EXPR_CAST => {
                    if (nd.u.cast.is_try != 0) return error.CorrelatedSubqueryNotSupported;
                    return self.check(nd.u.cast.expr, false);
                },
                c.LP_EXPR_FUNCTION => {
                    const f = nd.u.function;
                    if (!isHb1AggName(span(f.name)) or f.distinct != 0 or f.over != null or
                        f.filter != null or f.order_by.count != 0 or f.args.count != 1)
                        return error.CorrelatedSubqueryNotSupported;
                    self.aggs += 1;
                    return self.check(f.args.items[0], true);
                },
                else => return error.CorrelatedSubqueryNotSupported,
            }
        }
    };
    var st: S = .{};
    try st.check(expr_opt, false);
    if (st.aggs == 0) return error.CorrelatedSubqueryNotSupported;
}

/// Verifies `conj` is strictly NULL-rejecting in `target` (comparison root + NULL-preserving arithmetic/cast path).
fn pathToTargetIsNullRejecting(conj: *c.LpNode, target: *c.LpNode) bool {
    if (conj.kind != c.LP_EXPR_BINARY_OP) return false;
    switch (conj.u.binary.op) {
        c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => {},
        else => return false,
    }
    const Match = struct {
        fn is(tgt: *c.LpNode, nd: *c.LpNode) bool {
            return nd == tgt;
        }
    };
    return sql_join.isNullRejecting(conj, target, Match.is);
}

// ---------------------------------------------------------------------------
// AST node builders, correlation extraction & correlated scalar rewrite
// ---------------------------------------------------------------------------

fn allocNode(arena: *c.arena_t, kind: c_uint) !*c.LpNode {
    return c.lp_node_alloc(arena, @intCast(kind)) orelse return error.OutOfMemory;
}

fn cloneNode(arena: *c.arena_t, node: *c.LpNode) !*c.LpNode {
    return c.lp_node_clone(arena, node) orelse return error.OutOfMemory;
}

fn makeColRef(arena: *c.arena_t, table_z: [:0]const u8, col_z: [:0]const u8) !*c.LpNode {
    const nd = try allocNode(arena, c.LP_EXPR_COLUMN_REF);
    nd.u.column_ref.table = @constCast(table_z.ptr);
    nd.u.column_ref.column = @constCast(col_z.ptr);
    return nd;
}

fn makeResCol(arena: *c.arena_t, expr: *c.LpNode, alias_z: [:0]const u8) !*c.LpNode {
    const rc = try allocNode(arena, c.LP_RESULT_COLUMN);
    rc.u.result_column.expr = expr;
    rc.u.result_column.alias = @constCast(alias_z.ptr);
    return rc;
}

fn makeAgg1(arena: *c.arena_t, name: [:0]const u8, arg: *c.LpNode) !*c.LpNode {
    const fn_node = try allocNode(arena, c.LP_EXPR_FUNCTION);
    fn_node.u.function.name = @constCast(name.ptr);
    c.lp_list_push(arena, &fn_node.u.function.args, try cloneNode(arena, arg));
    return fn_node;
}

const CorrPair = struct { inner_col: *c.LpNode, outer_col: *c.LpNode, inner_idx: usize, outer_idx: usize };

fn sameColRef(a: *c.LpNode, b: *c.LpNode) bool {
    if (!std.ascii.eqlIgnoreCase(stripQuotes(span(a.u.column_ref.column)), stripQuotes(span(b.u.column_ref.column))))
        return false;
    const ta = if (a.u.column_ref.table) |t| stripQuotes(span(t)) else "";
    const tb = if (b.u.column_ref.table) |t| stripQuotes(span(t)) else "";
    return std.ascii.eqlIgnoreCase(ta, tb);
}

fn splitInnerWhere(s: Scope, where_opt: ?*c.LpNode, inner_tables: []const TableRef, allow_neq: bool) !struct { inner_only: []*c.LpNode, pairs: []CorrPair, neq: ?CorrPair } {
    var terms: std.ArrayList(*c.LpNode) = .empty;
    try sql_join.flatten(where_opt, &terms, s.sc);
    var inner_only: std.ArrayList(*c.LpNode) = .empty;
    var pairs: std.ArrayList(CorrPair) = .empty;
    var neq: ?CorrPair = null;
    for (terms.items) |term| {
        if (!(try exprHasOuterRef(s, term, inner_tables))) {
            try inner_only.append(s.sc, term);
            continue;
        }
        if (term.kind != c.LP_EXPR_BINARY_OP) return error.CorrelatedSubqueryNotSupported;
        const op = term.u.binary.op;
        if (op != c.LP_OP_EQ and !(allow_neq and op == c.LP_OP_NE)) return error.CorrelatedSubqueryNotSupported;
        const l: *c.LpNode = term.u.binary.left orelse return error.CorrelatedSubqueryNotSupported;
        const r: *c.LpNode = term.u.binary.right orelse return error.CorrelatedSubqueryNotSupported;
        if (l.kind != c.LP_EXPR_COLUMN_REF or r.kind != c.LP_EXPR_COLUMN_REF) return error.CorrelatedSubqueryNotSupported;
        const ls = resolveColRef(l, inner_tables, s.outer);
        const rs = resolveColRef(r, inner_tables, s.outer);
        const pair: CorrPair = switch (ls) {
            .inner => |ii| switch (rs) {
                .outer => |oi| .{ .inner_col = l, .outer_col = r, .inner_idx = ii, .outer_idx = oi },
                else => return error.CorrelatedSubqueryNotSupported,
            },
            .outer => |oi| switch (rs) {
                .inner => |ii| .{ .inner_col = r, .outer_col = l, .inner_idx = ii, .outer_idx = oi },
                else => return error.CorrelatedSubqueryNotSupported,
            },
            else => return error.CorrelatedSubqueryNotSupported,
        };
        if (s.outer[pair.outer_idx].null_supplied) return error.CorrelatedSubqueryNotSupported;
        if (op == c.LP_OP_EQ) {
            const dup = for (pairs.items) |prev| {
                if (prev.outer_idx == pair.outer_idx and sameColRef(prev.inner_col, pair.inner_col) and sameColRef(prev.outer_col, pair.outer_col)) break true;
            } else false;
            if (!dup) try pairs.append(s.sc, pair);
        } else if (neq) |prev| {
            if (prev.outer_idx != pair.outer_idx or !sameColRef(prev.inner_col, pair.inner_col) or !sameColRef(prev.outer_col, pair.outer_col))
                return error.CorrelatedSubqueryNotSupported;
        } else {
            neq = pair;
        }
    }
    if (pairs.items.len == 0) return error.CorrelatedSubqueryNotSupported;
    return .{ .inner_only = inner_only.items, .pairs = pairs.items, .neq = neq };
}

fn ensureOuterTableAlias(
    s: Scope,
    sql: []const u8,
    tr: *TableRef,
    inner: []const TableRef,
    used: *std.ArrayList([]const u8),
    outer_stmt: *c.LpNode,
) ![]const u8 {
    if (tr.alias) |a| return a;
    if (tr.stem.len > 0) {
        var count: usize = 0;
        for (s.outer) |other| if (other.matchesQualifier(tr.stem)) {
            count += 1;
        };
        if (count == 1) {
            const Ctx = struct {
                stem: []const u8,
                hit: bool = false,
                fn visit(self: *@This(), n: [*c]c.LpNode, _: [*c]c.LpVisitor) c_int {
                    const nd: *c.LpNode = n;
                    if (nd.kind == c.LP_EXPR_COLUMN_REF and nd.u.column_ref.table != null and
                        std.ascii.eqlIgnoreCase(stripQuotes(span(nd.u.column_ref.table)), self.stem))
                    {
                        self.hit = true;
                        return 2;
                    }
                    return 0;
                }
            };
            var ctx: Ctx = .{ .stem = tr.stem };
            _ = walkAst(outer_stmt, &ctx);
            if (ctx.hit) return tr.stem;
        }
    }
    const al = try pickFreshName(s.sc, sql, s.outer, inner, used, "__zpq_o", 0);
    const al_z = try s.sc.dupeSentinel(u8, al, 0);
    if (tr.node.kind == c.LP_FROM_TABLE) tr.node.u.from_table.alias = al_z.ptr else if (tr.node.kind == c.LP_FROM_SUBQUERY) tr.node.u.from_subquery.alias = al_z.ptr;
    tr.alias = al;
    return al;
}

fn hasBareStarSelect(sel: *const @FieldType(c.LpNode, "u")) bool {
    for (0..@intCast(sel.select.result_columns.count)) |i| {
        const rc: *c.LpNode = sel.select.result_columns.items[i] orelse continue;
        if (rc.kind == c.LP_EXPR_STAR and rc.u.star.table == null) return true;
        if (rc.kind == c.LP_RESULT_COLUMN) {
            const e: *c.LpNode = rc.u.result_column.expr orelse continue;
            if (e.kind == c.LP_EXPR_STAR and e.u.star.table == null) return true;
        }
    }
    return false;
}

fn tryCorrelatedScalarSubquery(
    sc: std.mem.Allocator,
    q: std.mem.Allocator,
    parsed: sql_join.Parsed,
    sql: []const u8,
    outer_tables: []TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
    markers: literals.Markers,
) !?[]const u8 {
    const s: Scope = .{ .sc = sc, .q = q, .outer = outer_tables, .tc = tc, .guard = guard };
    const root = parsed.root;
    const sel = &root.u.select;

    // Correlated scalar subqueries outside WHERE are refused; uncorrelated ones stay for step 1a.
    var outside: std.ArrayList(*c.LpNode) = .empty;
    _ = try scanSubqueries(sc, sel.having, &outside, false);
    for ([_]c.LpNodeList{ sel.result_columns, sel.group_by, sel.order_by }) |lst| {
        for (0..@intCast(lst.count)) |i| _ = try scanSubqueries(sc, lst.items[i], &outside, false);
    }
    const JoinCollect = struct {
        sc: std.mem.Allocator,
        out: *std.ArrayList(*c.LpNode),
        fn onExpr(self: *@This(), expr: ?*c.LpNode) !bool {
            _ = try scanSubqueries(self.sc, expr, self.out, false);
            return false;
        }
    };
    var jc_collect: JoinCollect = .{ .sc = sc, .out = &outside };
    _ = try walkJoinOns(sel.from, &jc_collect);
    for (outside.items) |sq| {
        const sub = sq.u.subquery.select orelse return error.CorrelatedSubqueryNotSupported;
        if (try hasOuterRefWithShadow(s, sub, &.{})) return error.CorrelatedSubqueryNotSupported;
    }

    if (sel.where == null) return null;
    var outer_conjs: std.ArrayList(*c.LpNode) = .empty;
    try sql_join.flatten(sel.where, &outer_conjs, sc);

    var target_sq: ?*c.LpNode = null;
    for (outer_conjs.items) |conj| {
        var sqs: std.ArrayList(*c.LpNode) = .empty;
        _ = try scanSubqueries(sc, conj, &sqs, false);
        for (sqs.items) |sq| {
            const sub = sq.u.subquery.select orelse return error.CorrelatedSubqueryNotSupported;
            if (!(try hasOuterRefWithShadow(s, sub, &.{}))) continue;
            if (!pathToTargetIsNullRejecting(conj, sq)) return error.CorrelatedSubqueryNotSupported;
            if (target_sq == null) target_sq = sq;
        }
    }
    const sq = target_sq orelse return null;
    if (hasBareStarSelect(&root.u)) return error.CorrelatedSubqueryNotSupported;

    const sub_node: *c.LpNode = sq.u.subquery.select orelse return error.CorrelatedSubqueryNotSupported;
    if (sub_node.kind != c.LP_STMT_SELECT) return error.CorrelatedSubqueryNotSupported;
    const sub = &sub_node.u.select;
    if (sub.distinct != 0 or sub.group_by.count != 0 or sub.having != null or sub.order_by.count != 0 or
        sub.limit != null or sub.window_defs.count != 0 or sub.with != null or
        sub.result_columns.count != 1 or sub.from == null)
        return error.CorrelatedSubqueryNotSupported;

    const sub_rc: *c.LpNode = sub.result_columns.items[0] orelse return error.CorrelatedSubqueryNotSupported;
    if (sub_rc.kind != c.LP_RESULT_COLUMN) return error.CorrelatedSubqueryNotSupported;
    try validateCorrAggExpr(sub_rc.u.result_column.expr);

    var inner_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(sc, q, sub.from, tc, &inner_tables, false);

    // No outer refs allowed outside inner WHERE.
    for ([_]c.LpNodeList{ sub.result_columns, sub.group_by, sub.order_by }) |lst| {
        for (0..@intCast(lst.count)) |i| if (try exprHasOuterRef(s, lst.items[i], inner_tables.items)) return error.CorrelatedSubqueryNotSupported;
    }
    if (try joinOnHasOuterRef(s, sub.from, inner_tables.items)) return error.CorrelatedSubqueryNotSupported;

    const split = try splitInnerWhere(s, sub.where, inner_tables.items, false);

    var inner_where: std.ArrayList(*c.LpNode) = .empty;
    try inner_where.appendSlice(sc, split.inner_only);
    try key_filter.append(s, parsed.arena, outer_conjs.items, outer_tables, inner_tables.items, split.pairs, &inner_where);

    var used: std.ArrayList([]const u8) = .empty;
    const sub_alias = try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_sub_", 0);
    const sub_alias_z = try sc.dupeSentinel(u8, sub_alias, 0);

    const staged_sel = try allocNode(parsed.arena, c.LP_STMT_SELECT);
    staged_sel.u.select.from = try cloneNode(parsed.arena, sub.from);
    staged_sel.u.select.where = try sql_join.andOf(sc, inner_where.items);

    var join_eqs: std.ArrayList(*c.LpNode) = .empty;
    for (split.pairs) |p| {
        const k_name_z = try sc.dupeSentinel(u8, try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_k", 0), 0);
        c.lp_list_push(parsed.arena, &staged_sel.u.select.result_columns, try makeResCol(parsed.arena, try cloneNode(parsed.arena, p.inner_col), k_name_z));
        c.lp_list_push(parsed.arena, &staged_sel.u.select.group_by, try cloneNode(parsed.arena, p.inner_col));

        const o_alias_z = try sc.dupeSentinel(u8, try ensureOuterTableAlias(s, sql, &outer_tables[p.outer_idx], inner_tables.items, &used, root), 0);
        const eq = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
        eq.u.binary.op = c.LP_OP_EQ;
        eq.u.binary.left = try makeColRef(parsed.arena, sub_alias_z, k_name_z);
        eq.u.binary.right = try cloneNode(parsed.arena, p.outer_col);
        eq.u.binary.right.*.u.column_ref.table = o_alias_z.ptr;
        try join_eqs.append(sc, eq);
    }

    const v_name_z = try sc.dupeSentinel(u8, try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_v", null), 0);
    c.lp_list_push(parsed.arena, &staged_sel.u.select.result_columns, try makeResCol(parsed.arena, try cloneNode(parsed.arena, sub_rc.u.result_column.expr), v_name_z));
    const stage_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, staged_sel), markers);

    // Replace `sq` with `sub_alias.v_name`, add `CROSS JOIN sub_alias`, prepend key equalities FIRST in WHERE.
    sq.* = std.mem.zeroes(c.LpNode);
    sq.kind = c.LP_EXPR_COLUMN_REF;
    sq.u.column_ref.table = sub_alias_z.ptr;
    sq.u.column_ref.column = v_name_z.ptr;

    const staged_from = try allocNode(parsed.arena, c.LP_FROM_TABLE);
    staged_from.u.from_table.name = sub_alias_z.ptr;
    const jc = try allocNode(parsed.arena, c.LP_JOIN_CLAUSE);
    jc.u.join.join_type = c.LP_JOIN_CROSS;
    jc.u.join.left = sel.from;
    jc.u.join.right = staged_from;
    sel.from = jc;

    var new_where: std.ArrayList(*c.LpNode) = .empty;
    try new_where.appendSlice(sc, join_eqs.items);
    if (sel.where) |w| try new_where.append(sc, w);
    sel.where = try sql_join.andOf(sc, new_where.items);

    const outer_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, root), markers);
    return try std.fmt.allocPrint(q, "WITH {s} AS ({s}) {s}", .{ sub_alias, stage_sql, outer_sql });
}

// ---------------------------------------------------------------------------
// Optional key-filter copy optimization (bounded, non-failing predicates only)
// ---------------------------------------------------------------------------

const key_filter = struct {
    fn isPlainLiteral(node_opt: ?*c.LpNode) bool {
        const nd = node_opt orelse return false;
        return switch (nd.kind) {
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_BOOL, c.LP_EXPR_LITERAL_NULL => true,
            c.LP_EXPR_UNARY_OP => (nd.u.unary.op == c.LP_UOP_PLUS or nd.u.unary.op == c.LP_UOP_MINUS) and
                nd.u.unary.operand != null and
                (nd.u.unary.operand.*.kind == c.LP_EXPR_LITERAL_INT or nd.u.unary.operand.*.kind == c.LP_EXPR_LITERAL_FLOAT),
            else => false,
        };
    }

    fn conjunctSingleOuterTable(node_opt: ?*c.LpNode, t_idx: usize, outer_tables: []const TableRef, key_col: []const u8) struct { ok: bool, only_key: bool } {
        const Check = struct {
            t_idx: usize,
            outer: []const TableRef,
            key_col: []const u8,
            reads_t: bool = false,
            only_key: bool = true,

            fn colOk(self: *@This(), nd_opt: ?*c.LpNode) bool {
                const nd = nd_opt orelse return false;
                if (nd.kind != c.LP_EXPR_COLUMN_REF) return false;
                switch (resolveColRef(nd, self.outer, &.{})) {
                    .inner => |idx| if (idx == self.t_idx) {
                        self.reads_t = true;
                        if (!std.ascii.eqlIgnoreCase(stripQuotes(span(nd.u.column_ref.column)), self.key_col)) self.only_key = false;
                        return true;
                    },
                    else => {},
                }
                return false;
            }

            fn predOk(self: *@This(), nd_opt: ?*c.LpNode) bool {
                const nd = nd_opt orelse return false;
                return switch (nd.kind) {
                    c.LP_EXPR_UNARY_OP => nd.u.unary.op == c.LP_UOP_NOT and self.predOk(nd.u.unary.operand),
                    c.LP_EXPR_BINARY_OP => switch (nd.u.binary.op) {
                        c.LP_OP_AND, c.LP_OP_OR => self.predOk(nd.u.binary.left) and self.predOk(nd.u.binary.right),
                        c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => (self.colOk(nd.u.binary.left) and isPlainLiteral(nd.u.binary.right)) or
                            (isPlainLiteral(nd.u.binary.left) and self.colOk(nd.u.binary.right)),
                        c.LP_OP_LIKE => nd.u.binary.escape == null and self.colOk(nd.u.binary.left) and
                            nd.u.binary.right != null and nd.u.binary.right.*.kind == c.LP_EXPR_LITERAL_STRING,
                        c.LP_OP_IS, c.LP_OP_ISNOT => self.colOk(nd.u.binary.left) and
                            nd.u.binary.right != null and nd.u.binary.right.*.kind == c.LP_EXPR_LITERAL_NULL,
                        else => false,
                    },
                    c.LP_EXPR_BETWEEN => self.colOk(nd.u.between.expr) and isPlainLiteral(nd.u.between.low) and isPlainLiteral(nd.u.between.high),
                    c.LP_EXPR_IN => blk: {
                        const in_e = nd.u.in;
                        if (in_e.select != null or !self.colOk(in_e.expr) or in_e.values.count == 0) break :blk false;
                        for (0..@intCast(in_e.values.count)) |i| if (!isPlainLiteral(in_e.values.items[i])) break :blk false;
                        break :blk true;
                    },
                    else => false,
                };
            }
        };
        var chk: Check = .{ .t_idx = t_idx, .outer = outer_tables, .key_col = key_col };
        const ok = chk.predOk(node_opt);
        return .{ .ok = ok and chk.reads_t, .only_key = ok and chk.reads_t and chk.only_key };
    }

    fn cloneReplacingCol(lp_arena: *c.arena_t, node: *c.LpNode, repl: *c.LpNode) !*c.LpNode {
        const cloned = try cloneNode(lp_arena, node);
        const Ctx = struct {
            lp_arena: *c.arena_t,
            repl: *c.LpNode,
            err: bool = false,
            fn visit(self: *@This(), n: [*c]c.LpNode, _: [*c]c.LpVisitor) c_int {
                const nd: *c.LpNode = n;
                if (nd.kind != c.LP_EXPR_COLUMN_REF) return 0;
                const copy = c.lp_node_clone(self.lp_arena, self.repl) orelse {
                    self.err = true;
                    return 2;
                };
                nd.* = copy.*;
                return 1;
            }
        };
        var ctx: Ctx = .{ .lp_arena = lp_arena, .repl = repl };
        _ = walkAst(cloned, &ctx);
        return if (ctx.err) error.OutOfMemory else cloned;
    }

    fn simpleInTarget(s: Scope, sub_opt: ?*c.LpNode) !?struct { path: []const u8, col: []const u8 } {
        const sub_node = sub_opt orelse return null;
        if (sub_node.kind != c.LP_STMT_SELECT) return null;
        const sub = &sub_node.u.select;
        if (sub.distinct != 0 or sub.group_by.count != 0 or sub.having != null or sub.limit != null or
            sub.window_defs.count != 0 or sub.with != null or sub.result_columns.count != 1) return null;
        const from: *c.LpNode = sub.from orelse return null;
        if (from.kind != c.LP_FROM_TABLE) return null;
        const raw_path = stripQuotes(span(from.u.from_table.name));
        if (raw_path.len == 0) return null;
        const rc: *c.LpNode = sub.result_columns.items[0] orelse return null;
        if (rc.kind != c.LP_RESULT_COLUMN) return null;
        const e: *c.LpNode = rc.u.result_column.expr orelse return null;
        if (e.kind != c.LP_EXPR_COLUMN_REF) return null;
        if (try scanSubqueries(null, sub.where, null, true)) return null;
        if (try hasOuterRefWithShadow(s, sub_node, &.{})) return null;
        return .{ .path = raw_path, .col = stripQuotes(span(e.u.column_ref.column)) };
    }

    fn compatOf(q: std.mem.Allocator, inner_t: TableRef, inner_col: *c.LpNode, other_path: []const u8, other_col: []const u8, tc: TableColumns) KeyCompat {
        if (inner_t.node.kind != c.LP_FROM_TABLE or inner_t.path.len == 0 or other_path.len == 0) return .{};
        const func = tc.key_compat orelse return .{ .in_filter = true, .direct_copy = true };
        return func(tc.ctx, q, inner_t.path, stripQuotes(span(inner_col.u.column_ref.column)), other_path, other_col);
    }

    fn append(
        s: Scope,
        lp_arena: *c.arena_t,
        outer_conjs: []const *c.LpNode,
        outer_tables: []const TableRef,
        inner_tables: []const TableRef,
        pairs: []const CorrPair,
        inner_where: *std.ArrayList(*c.LpNode),
    ) !void {
        for (pairs) |p| {
            const ot = outer_tables[p.outer_idx];
            if (ot.null_supplied or ot.node.kind != c.LP_FROM_TABLE or ot.path.len == 0) continue;
            const outer_k = stripQuotes(span(p.outer_col.u.column_ref.column));
            const compat = compatOf(s.q, inner_tables[p.inner_idx], p.inner_col, ot.path, outer_k, s.tc);
            if (!compat.in_filter and !compat.direct_copy) continue;

            var t_preds: std.ArrayList(*c.LpNode) = .empty;
            for (outer_conjs) |cn| {
                const info = conjunctSingleOuterTable(cn, p.outer_idx, outer_tables, outer_k);
                if (!info.ok) continue;
                if (info.only_key and compat.direct_copy) {
                    try inner_where.append(s.sc, try cloneReplacingCol(lp_arena, cn, p.inner_col));
                } else if (compat.in_filter) {
                    try t_preds.append(s.sc, try cloneNode(lp_arena, cn));
                }
            }
            if (t_preds.items.len > 0) {
                const sub_sel = try allocNode(lp_arena, c.LP_STMT_SELECT);
                const rc = try allocNode(lp_arena, c.LP_RESULT_COLUMN);
                rc.u.result_column.expr = try cloneNode(lp_arena, p.outer_col);
                c.lp_list_push(lp_arena, &sub_sel.u.select.result_columns, rc);
                sub_sel.u.select.from = try cloneNode(lp_arena, ot.node);
                sub_sel.u.select.where = try sql_join.andOf(s.sc, t_preds.items);
                const in_node = try allocNode(lp_arena, c.LP_EXPR_IN);
                in_node.u.in.expr = try cloneNode(lp_arena, p.inner_col);
                in_node.u.in.select = sub_sel;
                try inner_where.append(s.sc, in_node);
            }

            for (outer_conjs) |cn| {
                if (cn.kind != c.LP_EXPR_IN or cn.u.in.is_not != 0 or cn.u.in.select == null or cn.u.in.expr == null) continue;
                const lhs: *c.LpNode = cn.u.in.expr;
                if (lhs.kind != c.LP_EXPR_COLUMN_REF or !std.ascii.eqlIgnoreCase(stripQuotes(span(lhs.u.column_ref.column)), outer_k)) continue;
                const r = resolveColRef(lhs, outer_tables, &.{});
                if (r != .inner or r.inner != p.outer_idx) continue;
                const tgt = (try simpleInTarget(s, cn.u.in.select)) orelse continue;
                if (!compatOf(s.q, inner_tables[p.inner_idx], p.inner_col, try s.q.dupe(u8, tgt.path), tgt.col, s.tc).in_filter) continue;
                const in_node = try allocNode(lp_arena, c.LP_EXPR_IN);
                in_node.u.in.expr = try cloneNode(lp_arena, p.inner_col);
                in_node.u.in.select = try cloneNode(lp_arena, cn.u.in.select);
                try inner_where.append(s.sc, in_node);
                break;
            }
        }
    }
};

fn hasAnyLimit(node_opt: ?*c.LpNode) bool {
    const nd = node_opt orelse return false;
    return switch (nd.kind) {
        c.LP_STMT_SELECT => nd.u.select.limit != null,
        c.LP_COMPOUND_SELECT => hasAnyLimit(nd.u.compound.left) or hasAnyLimit(nd.u.compound.right),
        else => false,
    };
}

fn firstSelectLeaf(node_opt: ?*c.LpNode) ?*c.LpNode {
    var cur = node_opt;
    while (cur) |nd| {
        if (nd.kind == c.LP_STMT_SELECT) return nd;
        if (nd.kind == c.LP_COMPOUND_SELECT) {
            cur = nd.u.compound.left;
            continue;
        }
        return null;
    }
    return null;
}

fn isSimple1TableIn(sub_opt: ?*c.LpNode) bool {
    const nd = sub_opt orelse return false;
    if (nd.kind != c.LP_STMT_SELECT) return false;
    const sub = &nd.u.select;
    const from: *c.LpNode = sub.from orelse return false;
    if (from.kind != c.LP_FROM_TABLE or sub.group_by.count != 0 or sub.having != null or
        sub.limit != null or sub.window_defs.count != 0 or sub.with != null or
        sub.result_columns.count != 1) return false;
    const rc: *c.LpNode = sub.result_columns.items[0] orelse return false;
    if (rc.kind != c.LP_RESULT_COLUMN) return false;
    const e: *c.LpNode = rc.u.result_column.expr orelse return false;
    if (e.kind != c.LP_EXPR_COLUMN_REF) return false;
    return !(scanSubqueries(null, sub.where, null, true) catch true);
}

fn selectHasAgg(sub: anytype) bool {
    const Ctx = struct {
        hit: bool = false,
        fn visit(self: *@This(), n: [*c]c.LpNode, _: [*c]c.LpVisitor) c_int {
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_FUNCTION and isAnyAggFuncName(span(nd.u.function.name))) {
                self.hit = true;
                return 2;
            }
            if (subquerySelect(nd) != null) return 1;
            return 0;
        }
    };
    var ctx: Ctx = .{};
    for (0..@intCast(sub.result_columns.count)) |i| _ = walkAst(sub.result_columns.items[i], &ctx);
    _ = walkAst(sub.having, &ctx);
    return ctx.hit;
}

fn existsResultColsSafe(sub: anytype) bool {
    for (0..@intCast(sub.result_columns.count)) |i| {
        const rc: *c.LpNode = sub.result_columns.items[i] orelse continue;
        if (rc.kind == c.LP_EXPR_STAR) continue;
        if (rc.kind != c.LP_RESULT_COLUMN) return false;
        const e: *c.LpNode = rc.u.result_column.expr orelse continue;
        switch (e.kind) {
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_NULL, c.LP_EXPR_LITERAL_BOOL, c.LP_EXPR_COLUMN_REF, c.LP_EXPR_STAR => {},
            else => return false,
        }
    }
    return true;
}

fn qualifyBareOuterRefs(
    s: Scope,
    arena: *c.arena_t,
    expr_opt: ?*c.LpNode,
    inner_tables: []const TableRef,
    outer_tables: []TableRef,
    used: *std.ArrayList([]const u8),
    sql: []const u8,
    root: *c.LpNode,
) !bool {
    const Ctx = struct {
        s: Scope,
        arena: *c.arena_t,
        inner: []const TableRef,
        outer_mut: []TableRef,
        used: *std.ArrayList([]const u8),
        sql: []const u8,
        root: *c.LpNode,
        changed: bool = false,
        err: ?anyerror = null,

        fn visit(self: *@This(), n: [*c]c.LpNode, _: [*c]c.LpVisitor) c_int {
            const nd: *c.LpNode = n;
            if (subquerySelect(nd) != null) return 1;
            if (nd.kind != c.LP_EXPR_COLUMN_REF or nd.u.column_ref.table != null) return 0;
            switch (resolveColRef(nd, self.inner, self.s.outer)) {
                .outer => |oi| {
                    const al = ensureOuterTableAlias(self.s, self.sql, &self.outer_mut[oi], self.inner, self.used, self.root) catch |e| {
                        self.err = e;
                        return 2;
                    };
                    const al_z = self.s.sc.dupeSentinel(u8, al, 0) catch |e| {
                        self.err = e;
                        return 2;
                    };
                    nd.u.column_ref.table = al_z.ptr;
                    nd.u.column_ref.quoted &= ~@as(@TypeOf(nd.u.column_ref.quoted), c.LP_QUOTED_TABLE);
                    self.changed = true;
                },
                else => {},
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .s = s, .arena = arena, .inner = inner_tables, .outer_mut = outer_tables, .used = used, .sql = sql, .root = root };
    if (walkAst(expr_opt, &ctx)) return error.OutOfMemory;
    if (ctx.err) |e| return e;
    return ctx.changed;
}

fn lowerCorrInToExists(s: Scope, arena: *c.arena_t, cn: *c.LpNode, sql: []const u8, outer_tables: []TableRef, used: *std.ArrayList([]const u8), root: *c.LpNode) !bool {
    const sub_node: *c.LpNode = cn.u.in.select;
    if (sub_node.kind != c.LP_STMT_SELECT) return false;
    const sub = &sub_node.u.select;
    if (sub.group_by.count != 0 or sub.having != null or sub.order_by.count != 0 or sub.limit != null or
        sub.window_defs.count != 0 or sub.with != null or sub.result_columns.count != 1 or sub.from == null) return false;
    const sub_rc: *c.LpNode = sub.result_columns.items[0] orelse return false;
    if (sub_rc.kind != c.LP_RESULT_COLUMN) return false;
    const y: *c.LpNode = sub_rc.u.result_column.expr orelse return false;
    if (y.kind != c.LP_EXPR_COLUMN_REF) return false;

    var inner_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(s.sc, s.q, sub.from, s.tc, &inner_tables, false);
    if (resolveColRef(y, inner_tables.items, &.{}) != .inner) return false;

    const x: *c.LpNode = cn.u.in.expr;
    const x_scope = resolveColRef(x, outer_tables, &.{});
    if (x_scope != .inner or outer_tables[x_scope.inner].null_supplied) return false;

    if (try exprHasOuterRef(s, y, inner_tables.items)) return false;
    if (try joinOnHasOuterRef(s, sub.from, inner_tables.items)) return false;
    _ = splitInnerWhere(s, sub.where, inner_tables.items, false) catch |e| switch (e) {
        error.CorrelatedSubqueryNotSupported => return false,
        else => return e,
    };

    const o_al = try ensureOuterTableAlias(s, sql, &outer_tables[x_scope.inner], inner_tables.items, used, root);
    const eq = try allocNode(arena, c.LP_EXPR_BINARY_OP);
    eq.u.binary.op = c.LP_OP_EQ;
    eq.u.binary.left = try cloneNode(arena, y);
    eq.u.binary.right = try makeColRef(arena, try s.sc.dupeSentinel(u8, o_al, 0), try s.sc.dupeSentinel(u8, stripQuotes(span(x.u.column_ref.column)), 0));

    var terms: std.ArrayList(*c.LpNode) = .empty;
    try terms.append(s.sc, eq);
    if (sub.where) |w| try terms.append(s.sc, w);
    sub.where = try sql_join.andOf(s.sc, terms.items);

    const one = try allocNode(arena, c.LP_EXPR_LITERAL_INT);
    one.u.literal.value = @constCast("1");
    sub.result_columns.count = 0;
    const rc = try allocNode(arena, c.LP_RESULT_COLUMN);
    rc.u.result_column.expr = one;
    c.lp_list_push(arena, &sub.result_columns, rc);

    cn.* = std.mem.zeroes(c.LpNode);
    cn.kind = c.LP_EXPR_EXISTS;
    cn.u.exists.select = sub_node;
    return true;
}

fn trySemiAntiSubquery(
    sc: std.mem.Allocator,
    q: std.mem.Allocator,
    parsed: sql_join.Parsed,
    sql: []const u8,
    outer_tables: []TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
    markers: literals.Markers,
) !?[]const u8 {
    const s: Scope = .{ .sc = sc, .q = q, .outer = outer_tables, .tc = tc, .guard = guard };
    const root = parsed.root;
    const sel = &root.u.select;
    if (sel.where == null) return null;

    var conjs: std.ArrayList(*c.LpNode) = .empty;
    try sql_join.flatten(sel.where, &conjs, sc);
    var used: std.ArrayList([]const u8) = .empty;

    for (conjs.items) |cn| {
        var changed_to_exists = false;
        if (cn.kind == c.LP_EXPR_IN and cn.u.in.select != null) {
            if (cn.u.in.expr == null or cn.u.in.expr.*.kind != c.LP_EXPR_COLUMN_REF) continue;
            const sub_node: *c.LpNode = cn.u.in.select;
            if (!(try hasOuterRefWithShadow(s, sub_node, &.{}))) {
                if (isSimple1TableIn(sub_node)) continue;
                if (hasAnyLimit(sub_node)) return error.SubqueryLimitNotSupported;
                const leaf = firstSelectLeaf(sub_node) orelse return error.SubqueryNotSupported;
                if (leaf.u.select.from == null) continue;
                if (leaf.u.select.result_columns.count != 1) return error.SubqueryNotSupported;
                const rc: *c.LpNode = leaf.u.select.result_columns.items[0] orelse return error.SubqueryNotSupported;
                if (rc.kind != c.LP_RESULT_COLUMN) return error.SubqueryNotSupported;
                const e: *c.LpNode = rc.u.result_column.expr orelse return error.SubqueryNotSupported;
                if (e.kind == c.LP_EXPR_STAR) return error.SubqueryNotSupported;

                var inner_tables: std.ArrayList(TableRef) = .empty;
                try collectFromTables(sc, q, leaf.u.select.from, tc, &inner_tables, false);
                const k_name = if (rc.u.result_column.alias) |al|
                    stripQuotes(span(al))
                else blk: {
                    const k = try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_in_k", null);
                    rc.u.result_column.alias = (try sc.dupeSentinel(u8, k, 0)).ptr;
                    break :blk k;
                };
                const in_alias = try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_in_", 0);
                const stage_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, sub_node), markers);

                const new_sel = try allocNode(parsed.arena, c.LP_STMT_SELECT);
                const col_e = try allocNode(parsed.arena, c.LP_EXPR_COLUMN_REF);
                col_e.u.column_ref.column = (try sc.dupeSentinel(u8, k_name, 0)).ptr;
                const new_rc = try allocNode(parsed.arena, c.LP_RESULT_COLUMN);
                new_rc.u.result_column.expr = col_e;
                c.lp_list_push(parsed.arena, &new_sel.u.select.result_columns, new_rc);
                const new_from = try allocNode(parsed.arena, c.LP_FROM_TABLE);
                new_from.u.from_table.name = (try sc.dupeSentinel(u8, in_alias, 0)).ptr;
                new_sel.u.select.from = new_from;
                cn.u.in.select = new_sel;

                const outer_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, root), markers);
                return try std.fmt.allocPrint(q, "WITH {s} AS ({s}) {s}", .{ in_alias, stage_sql, outer_sql });
            }
            if (cn.u.in.is_not != 0) return error.CorrelatedNotIn;
            if (!(try lowerCorrInToExists(s, parsed.arena, cn, sql, outer_tables, &used, root))) {
                if (sub_node.kind == c.LP_STMT_SELECT and sub_node.u.select.from != null and
                    sub_node.u.select.from.*.kind == c.LP_FROM_TABLE) continue;
                return error.SubqueryNotSupported;
            }
            changed_to_exists = true;
        }

        const is_not_ex = cn.kind == c.LP_EXPR_UNARY_OP and cn.u.unary.op == c.LP_UOP_NOT and
            cn.u.unary.operand != null and cn.u.unary.operand.*.kind == c.LP_EXPR_EXISTS;
        const ex: *c.LpNode = if (is_not_ex) cn.u.unary.operand else if (cn.kind == c.LP_EXPR_EXISTS) cn else continue;
        const sub_node: *c.LpNode = ex.u.exists.select orelse return error.ExistsSubquery;
        if (sub_node.kind != c.LP_STMT_SELECT) return error.ExistsSubquery;
        const sub = &sub_node.u.select;
        const sub_from: *c.LpNode = sub.from orelse return error.ExistsSubquery;

        var inner_tables: std.ArrayList(TableRef) = .empty;
        try collectFromTables(sc, q, sub_from, tc, &inner_tables, false);

        if (sub_from.kind == c.LP_FROM_TABLE and sub.group_by.count == 0 and sub.having == null and
            sub.order_by.count == 0 and sub.limit == null and sub.window_defs.count == 0 and sub.with == null and
            sub.distinct == 0 and !selectHasAgg(sub) and !(try scanSubqueries(null, sub.where, null, true)))
        {
            const neq_probe = if (!is_not_ex)
                splitInnerWhere(s, sub.where, inner_tables.items, true) catch null
            else
                null;
            if (neq_probe == null or neq_probe.?.neq == null) {
                if ((try qualifyBareOuterRefs(s, parsed.arena, sub.where, inner_tables.items, outer_tables, &used, sql, root)) or
                    changed_to_exists)
                {
                    const outer_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, root), markers);
                    return try q.dupe(u8, outer_sql);
                }
                continue;
            }
        }

        if (sub.order_by.count != 0 or sub.limit != null or sub.window_defs.count != 0 or sub.with != null)
            return error.ExistsSubquery;
        if (sub.group_by.count == 0 and (sub.having != null or selectHasAgg(sub) or !existsResultColsSafe(sub)))
            return error.ExistsSubquery;
        for (0..@intCast(sub.group_by.count)) |i| {
            const g: *c.LpNode = sub.group_by.items[i] orelse return error.ExistsSubquery;
            if (g.kind != c.LP_EXPR_COLUMN_REF) return error.ExistsSubquery;
        }
        for ([_]c.LpNodeList{ sub.result_columns, sub.group_by }) |lst| {
            for (0..@intCast(lst.count)) |i| if (try exprHasOuterRef(s, lst.items[i], inner_tables.items)) return error.ExistsSubquery;
        }
        if ((try exprHasOuterRef(s, sub.having, inner_tables.items)) or
            (try joinOnHasOuterRef(s, sub_from, inner_tables.items))) return error.ExistsSubquery;

        const allow_neq = !is_not_ex and sub.group_by.count == 0 and sub.having == null and !selectHasAgg(sub);
        const split = splitInnerWhere(s, sub.where, inner_tables.items, allow_neq) catch |e| switch (e) {
            error.CorrelatedSubqueryNotSupported => return error.ExistsSubquery,
            else => return e,
        };
        if (split.neq != null and hasBareStarSelect(&root.u)) return error.ExistsSubquery;
        const oi = split.pairs[0].outer_idx;
        for (split.pairs[1..]) |p| if (p.outer_idx != oi) return error.ExistsSubquery;

        const ex_alias = try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_ex_", 0);
        const ex_alias_z = try sc.dupeSentinel(u8, ex_alias, 0);
        const o_alias_z = try sc.dupeSentinel(u8, try ensureOuterTableAlias(s, sql, &outer_tables[oi], inner_tables.items, &used, root), 0);

        const staged = try allocNode(parsed.arena, c.LP_STMT_SELECT);
        staged.u.select.from = try cloneNode(parsed.arena, sub_from);
        var s_where: std.ArrayList(*c.LpNode) = .empty;
        try s_where.appendSlice(sc, split.inner_only);
        for (split.pairs) |p| {
            const nn = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
            nn.u.binary.op = c.LP_OP_ISNOT;
            nn.u.binary.left = try cloneNode(parsed.arena, p.inner_col);
            nn.u.binary.right = try allocNode(parsed.arena, c.LP_EXPR_LITERAL_NULL);
            try s_where.append(sc, nn);
        }
        if (split.neq) |nq| {
            const seen = for (split.pairs) |p| {
                if (sameColRef(p.inner_col, nq.inner_col)) break true;
            } else false;
            if (!seen) {
                const nn = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
                nn.u.binary.op = c.LP_OP_ISNOT;
                nn.u.binary.left = try cloneNode(parsed.arena, nq.inner_col);
                nn.u.binary.right = try allocNode(parsed.arena, c.LP_EXPR_LITERAL_NULL);
                try s_where.append(sc, nn);
            }
        }
        staged.u.select.where = try sql_join.andOf(sc, s_where.items);

        var eqs: std.ArrayList(*c.LpNode) = .empty;
        for (split.pairs) |p| {
            const k_z = try sc.dupeSentinel(u8, try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_ex_k", 0), 0);
            c.lp_list_push(parsed.arena, &staged.u.select.result_columns, try makeResCol(parsed.arena, try cloneNode(parsed.arena, p.inner_col), k_z));
            const eq = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
            eq.u.binary.op = c.LP_OP_EQ;
            eq.u.binary.left = try makeColRef(parsed.arena, ex_alias_z, k_z);
            eq.u.binary.right = try cloneNode(parsed.arena, p.outer_col);
            eq.u.binary.right.*.u.column_ref.table = o_alias_z.ptr;
            try eqs.append(sc, eq);
        }
        if (split.neq) |nq| {
            const lo_z = try sc.dupeSentinel(u8, try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_ex_lo", null), 0);
            const hi_z = try sc.dupeSentinel(u8, try pickFreshName(sc, sql, outer_tables, inner_tables.items, &used, "__zpq_ex_hi", null), 0);
            c.lp_list_push(parsed.arena, &staged.u.select.result_columns, try makeResCol(parsed.arena, try makeAgg1(parsed.arena, "min", nq.inner_col), lo_z));
            c.lp_list_push(parsed.arena, &staged.u.select.result_columns, try makeResCol(parsed.arena, try makeAgg1(parsed.arena, "max", nq.inner_col), hi_z));
            for (split.pairs) |p| {
                c.lp_list_push(parsed.arena, &staged.u.select.group_by, try cloneNode(parsed.arena, p.inner_col));
            }
            const stage_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, staged), markers);

            const nq_o_z = if (nq.outer_idx == oi)
                o_alias_z
            else
                try sc.dupeSentinel(u8, try ensureOuterTableAlias(s, sql, &outer_tables[nq.outer_idx], inner_tables.items, &used, root), 0);
            const ox_z = try sc.dupeSentinel(u8, stripQuotes(span(nq.outer_col.u.column_ref.column)), 0);

            const ne_lo = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
            ne_lo.u.binary.op = c.LP_OP_NE;
            ne_lo.u.binary.left = try makeColRef(parsed.arena, ex_alias_z, lo_z);
            ne_lo.u.binary.right = try makeColRef(parsed.arena, nq_o_z, ox_z);

            const ne_hi = try allocNode(parsed.arena, c.LP_EXPR_BINARY_OP);
            ne_hi.u.binary.op = c.LP_OP_NE;
            ne_hi.u.binary.left = try makeColRef(parsed.arena, ex_alias_z, hi_z);
            ne_hi.u.binary.right = try makeColRef(parsed.arena, nq_o_z, ox_z);

            ex.* = std.mem.zeroes(c.LpNode);
            ex.kind = c.LP_EXPR_BINARY_OP;
            ex.u.binary.op = c.LP_OP_OR;
            ex.u.binary.left = ne_lo;
            ex.u.binary.right = ne_hi;

            const staged_from = try allocNode(parsed.arena, c.LP_FROM_TABLE);
            staged_from.u.from_table.name = ex_alias_z.ptr;
            const jc = try allocNode(parsed.arena, c.LP_JOIN_CLAUSE);
            jc.u.join.join_type = c.LP_JOIN_CROSS;
            jc.u.join.left = sel.from;
            jc.u.join.right = staged_from;
            sel.from = jc;

            var new_where: std.ArrayList(*c.LpNode) = .empty;
            try new_where.appendSlice(sc, eqs.items);
            if (sel.where) |w| try new_where.append(sc, w);
            sel.where = try sql_join.andOf(sc, new_where.items);

            const outer_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, root), markers);
            return try std.fmt.allocPrint(q, "WITH {s} AS ({s}) {s}", .{ ex_alias, stage_sql, outer_sql });
        }

        if (sub.group_by.count == 0) {
            staged.u.select.distinct = 1;
        } else {
            for (0..@intCast(sub.group_by.count)) |i| {
                c.lp_list_push(parsed.arena, &staged.u.select.group_by, try cloneNode(parsed.arena, sub.group_by.items[i]));
            }
            for (split.pairs) |p| {
                const seen = for (0..@intCast(sub.group_by.count)) |i| {
                    if (sameColRef(sub.group_by.items[i], p.inner_col)) break true;
                } else false;
                if (!seen) c.lp_list_push(parsed.arena, &staged.u.select.group_by, try cloneNode(parsed.arena, p.inner_col));
            }
            staged.u.select.having = if (sub.having) |h| try cloneNode(parsed.arena, h) else null;
        }
        const stage_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, staged), markers);

        const new_ex = try allocNode(parsed.arena, c.LP_STMT_SELECT);
        const one = try allocNode(parsed.arena, c.LP_EXPR_LITERAL_INT);
        one.u.literal.value = @constCast("1");
        const rc1 = try allocNode(parsed.arena, c.LP_RESULT_COLUMN);
        rc1.u.result_column.expr = one;
        c.lp_list_push(parsed.arena, &new_ex.u.select.result_columns, rc1);
        const ex_from = try allocNode(parsed.arena, c.LP_FROM_TABLE);
        ex_from.u.from_table.name = ex_alias_z.ptr;
        ex_from.u.from_table.alias = ex_alias_z.ptr;
        new_ex.u.select.from = ex_from;
        new_ex.u.select.where = try sql_join.andOf(sc, eqs.items);
        ex.u.exists.select = new_ex;

        const outer_sql = try restoreMarkers(sc, try sql_join.toSql(sc, parsed, root), markers);
        return try std.fmt.allocPrint(q, "WITH {s} AS ({s}) {s}", .{ ex_alias, stage_sql, outer_sql });
    }
    return null;
}

/// Inspect `sql` and rewrite one supported subquery into a `WITH` derived table, or return `null` when none matches.
/// All returned memory lives in `query`; `scratch` and the parser's C arena are never returned or leaked to callbacks.
pub fn step(scratch: std.mem.Allocator, query: std.mem.Allocator, sql: []const u8, admit: sql_parser.Admit, tc: TableColumns) anyerror!?[]const u8 {
    if (!mayHaveSubquery(sql)) return null;
    const clean = try sql_parser.stripComments(scratch, sql);
    var report: literals.Report = .{};
    const folded = try literals.rewrite(scratch, clean, &report);
    const parsed = (try sql_join.parseRaw(try scratch.dupeSentinel(u8, folded, 0), admit)) orelse return null;
    defer parsed.deinit();

    var outer_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(scratch, query, parsed.root.u.select.from, tc, &outer_tables, false);
    const guard = stack_guard.Guard.start();
    return (try tryCorrelatedScalarSubquery(scratch, query, parsed, clean, outer_tables.items, tc, guard, report.markers)) orelse
        try trySemiAntiSubquery(scratch, query, parsed, clean, outer_tables.items, tc, guard, report.markers);
}

const testing = std.testing;

const TestTables = struct {
    fn columns(_: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8 {
        const stem = fileStem(table);
        if (std.mem.eql(u8, stem, "o") or std.mem.eql(u8, stem, "__zpq_o0")) {
            return try arena.dupe([]const u8, &.{ "k", "v", "only_o" });
        }
        if (std.mem.eql(u8, stem, "s")) {
            return try arena.dupe([]const u8, &.{ "k", "v", "only_s", "__zpq_v" });
        }
        if (std.mem.eql(u8, stem, "p")) {
            return try arena.dupe([]const u8, &.{ "p_partkey", "p_size", "p_name" });
        }
        if (std.mem.eql(u8, stem, "ps")) {
            return try arena.dupe([]const u8, &.{ "ps_partkey", "ps_suppkey", "ps_supplycost", "ps_availqty" });
        }
        if (std.mem.eql(u8, stem, "l")) {
            return try arena.dupe([]const u8, &.{ "l_partkey", "l_suppkey", "l_quantity" });
        }
        if (std.mem.eql(u8, stem, "__zpq_tbl")) {
            return try arena.dupe([]const u8, &.{ "__zpq_k0", "__zpq_v", "v" });
        }
        return &.{};
    }

    fn tc() TableColumns {
        return .{ .ctx = undefined, .columns = columns };
    }
};

test "sql_unnest HB1 rewrites provably-INNER correlated scalars and keeps key equality first" {
    var scratch_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch_state.deinit();
    var query_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer query_state.deinit();

    const q1 = "SELECT ps.ps_partkey FROM 'ps.parquet' ps, 'p.parquet' p WHERE ps.ps_partkey = p.p_partkey AND p.p_size = 15 AND ps.ps_supplycost = (SELECT min(ps2.ps_supplycost) FROM 'ps.parquet' ps2 WHERE ps2.ps_partkey = p.p_partkey)";
    const rw1 = (try step(scratch_state.allocator(), query_state.allocator(), q1, .{}, TestTables.tc())).?;
    // Destroy scratch before inspecting rw1 to prove query owns the result.
    _ = scratch_state.reset(.free_all);

    try testing.expect(std.mem.startsWith(u8, rw1, "WITH __zpq_sub_0 AS ("));
    try testing.expect(std.mem.indexOf(u8, rw1, "GROUP BY ps2.ps_partkey") != null);
    // Key equality comes BEFORE ps.ps_supplycost = __zpq_sub_0.__zpq_v.
    const k_eq = std.mem.indexOf(u8, rw1, "__zpq_sub_0.__zpq_k0 = p.p_partkey").?;
    const v_eq = std.mem.indexOf(u8, rw1, "ps.ps_supplycost = __zpq_sub_0.__zpq_v").?;
    try testing.expect(k_eq < v_eq);
    // Key restriction on p.p_size = 15 is lifted.
    try testing.expect(std.mem.indexOf(u8, rw1, "ps2.ps_partkey IN (SELECT p.p_partkey FROM 'p.parquet' AS p WHERE p.p_size = 15)") != null);
}

test "sql_unnest HB1 handles uncorrelated skip, duplicate/nested shadow, alias=table, and __zpq_ collisions" {
    var scratch_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch_state.deinit();
    var query_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer query_state.deinit();
    const sc = scratch_state.allocator();
    const qa = query_state.allocator();

    // Uncorrelated scalar is skipped for step 1a.
    try testing.expect((try step(sc, qa, "SELECT v FROM 'o.parquet' WHERE v > (SELECT avg(v) FROM 's.parquet')", .{}, TestTables.tc())) == null);

    // Same column name inside and outside (`k = k` is inner = inner -> uncorrelated -> skipped for 1a).
    try testing.expect((try step(sc, qa, "SELECT v FROM 'o.parquet' WHERE v > (SELECT avg(v) FROM 's.parquet' WHERE k = k)", .{}, TestTables.tc())) == null);

    // Unaliased outer + unqualified `only_o` gets qualified cleanly (both when `o.` is written and when omitted).
    const q_unaliased = "SELECT o.k FROM 'o.parquet' WHERE o.v > (SELECT avg(v) FROM 's.parquet' WHERE k = only_o)";
    const rw_un = (try step(sc, qa, q_unaliased, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_un, "__zpq_sub_0.__zpq_k0 = o.only_o") != null);

    const q_unaliased_bare = "SELECT k FROM 'o.parquet' WHERE v > (SELECT avg(v) FROM 's.parquet' WHERE k = only_o)";
    const rw_bare = (try step(sc, qa, q_unaliased_bare, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_bare, "'o.parquet' AS __zpq_o0") != null);
    try testing.expect(std.mem.indexOf(u8, rw_bare, "__zpq_sub_0.__zpq_k0 = __zpq_o0.only_o") != null);

    // Alias equal to inner table stem: inner `'s.parquet'` unaliased shadows outer alias `s`.
    const q_shadow = "SELECT s.k FROM 'o.parquet' s WHERE s.v > (SELECT avg(v) FROM 's.parquet' WHERE k = s.k)";
    try testing.expect((try step(sc, qa, q_shadow, .{}, TestTables.tc())) == null);

    // User table/column starting with `__zpq_` avoids collisions.
    const q_zpq = "SELECT t.__zpq_k0 FROM '__zpq_tbl.parquet' t WHERE t.v > (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = t.__zpq_k0)";
    const rw_zpq = (try step(sc, qa, q_zpq, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_zpq, "__zpq_k0 AS __zpq_k0") == null);
    try testing.expect(std.mem.indexOf(u8, rw_zpq, "AS __zpq_v ") == null);

    // Multi-agg expression over sum/min/max works.
    const q_multi_agg = "SELECT o.k FROM 'o.parquet' o WHERE o.v > (SELECT max(s.v) - min(s.v) FROM 's.parquet' s WHERE s.k = o.k)";
    const rw_ma = (try step(sc, qa, q_multi_agg, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_ma, "max(s.v) - min(s.v)") != null);

    // Double-quoted output alias preserves exact column name without triple quotes.
    const q_quoted_alias = "SELECT sum(o.v) AS \"excess discount amount\" FROM 'o.parquet' o WHERE o.v < (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k)";
    const rw_qa = (try step(sc, qa, q_quoted_alias, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_qa, "AS \"excess discount amount\"") != null);
    try testing.expect(std.mem.indexOf(u8, rw_qa, "\"\"\"excess discount amount\"\"\"") == null);
}

test "sql_unnest HB1 refuses non-INNER shapes, count, COALESCE, OR, SELECT, HAVING, GROUP BY, and unsafe key restrictions" {
    var scratch_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch_state.deinit();
    var query_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer query_state.deinit();
    const sc = scratch_state.allocator();
    const qa = query_state.allocator();

    const refused = [_][]const u8{
        "SELECT o.k FROM 'o.parquet' o WHERE o.v = (SELECT count(*) FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v = (SELECT coalesce(avg(s.v), 0) FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.k = 1 OR o.v < (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE NOT (o.v < (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k))",
        "SELECT o.k FROM 'o.parquet' o WHERE (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k) IS NULL",
        "SELECT o.k FROM 'o.parquet' o WHERE coalesce((SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k), 0) > 1",
        "SELECT o.k FROM 'o.parquet' o WHERE (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k) IS NULL",
        "SELECT o.k FROM 'o.parquet' o WHERE coalesce((SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k), 0) > 1",
        "SELECT o.k FROM 'o.parquet' o WHERE NOT (o.v < (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k))",
        "SELECT o.k FROM 'o.parquet' o WHERE (SELECT min(s.v) FROM 's.parquet' s WHERE s.k = o.k) IS NULL",
        "SELECT o.k FROM 'o.parquet' o WHERE coalesce((SELECT min(s.v) FROM 's.parquet' s WHERE s.k = o.k), 0) > 1",
        "SELECT o.k FROM 'o.parquet' o WHERE NOT (o.v < (SELECT min(s.v) FROM 's.parquet' s WHERE s.k = o.k))",
        "SELECT o.k FROM 'o.parquet' o WHERE (SELECT max(s.v) FROM 's.parquet' s WHERE s.k = o.k) IS NULL",
        "SELECT o.k FROM 'o.parquet' o WHERE coalesce((SELECT max(s.v) FROM 's.parquet' s WHERE s.k = o.k), 0) > 1",
        "SELECT o.k FROM 'o.parquet' o WHERE NOT (o.v < (SELECT max(s.v) FROM 's.parquet' s WHERE s.k = o.k))",
        "SELECT o.k, (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k) AS a FROM 'o.parquet' o",
        "SELECT o.k FROM 'o.parquet' o GROUP BY o.k HAVING max(o.v) > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k GROUP BY s.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k HAVING count(*) > 0)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v > (SELECT s.v FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k < o.k)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v < (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k ORDER BY missing)",
        "SELECT o.k FROM 'o.parquet' o WHERE o.v < (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k ORDER BY 2)",
        "SELECT * FROM 'o.parquet' o WHERE o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k)",
        "SELECT o.k FROM 'o.parquet' o LEFT JOIN 'p.parquet' p ON o.k = p.p_partkey WHERE o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = p.p_partkey)",
    };
    for (refused) |q| {
        try testing.expectError(error.CorrelatedSubqueryNotSupported, step(sc, qa, q, .{}, TestTables.tc()));
    }

    // Unsafe/arithmetic outer predicates (CAST, /, +, -, *, unary -) are NOT lifted into key restriction.
    const q_unsafe_kr = "SELECT o.k FROM 'o.parquet' o WHERE o.k + 1 > 0 AND -o.k < 0 AND o.k * 2 < 20 AND CAST(o.only_o AS INTEGER) > 0 AND 10 / o.v > 1 AND o.v > (SELECT avg(s.v) FROM 's.parquet' s WHERE s.k = o.k)";
    const rw_unsafe = (try step(sc, qa, q_unsafe_kr, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_unsafe, "CAST(") != null);
    try testing.expect(std.mem.indexOf(u8, rw_unsafe, "IN (SELECT") == null);
    const cte_end = std.mem.indexOf(u8, rw_unsafe, ") SELECT").?;
    try testing.expect(std.mem.indexOf(u8, rw_unsafe[0..cte_end], "s.k + 1") == null);
    try testing.expect(std.mem.indexOf(u8, rw_unsafe[0..cte_end], "-s.k") == null);
    try testing.expect(std.mem.indexOf(u8, rw_unsafe[0..cte_end], "s.k * 2") == null);

    // Incompatible key_compat skips synthesized IN / direct key-filter copy without refusing the query.
    const Incompat = struct {
        fn incompat(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: []const u8) KeyCompat {
            return .{ .in_filter = false, .direct_copy = false };
        }
    };
    var tc_incompat = TestTables.tc();
    tc_incompat.key_compat = Incompat.incompat;
    const q_incompat = "SELECT o.k FROM 'o.parquet' o WHERE o.only_o > 0 AND o.k > 0 AND o.v < (SELECT sum(s.v) FROM 's.parquet' s WHERE s.k = o.k)";
    const rw_incompat = (try step(sc, qa, q_incompat, .{}, tc_incompat)).?;
    const cte_end_inc = std.mem.indexOf(u8, rw_incompat, ") SELECT").?;
    try testing.expect(std.mem.indexOf(u8, rw_incompat[0..cte_end_inc], "IN (SELECT") == null);
    try testing.expect(std.mem.indexOf(u8, rw_incompat[0..cte_end_inc], "s.k > 0") == null);
}

test "sql_unnest HB2 1c qualifies 1-table EXISTS, stages multi-table/grouped EXISTS, stages complex IN/NOT IN preserving NULLs, lowers corr positive IN" {
    var scratch_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch_state.deinit();
    var query_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer query_state.deinit();
    const sc = scratch_state.allocator();
    const qa = query_state.allocator();

    // 1-table EXISTS with bare outer ref gets qualified in place (aliased and unaliased).
    const q_h04 = "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT * FROM 's.parquet' s WHERE s.k = only_o AND s.v > 0)";
    const rw_h04 = (try step(sc, qa, q_h04, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_h04, "WITH ") == null);
    try testing.expect(std.mem.indexOf(u8, rw_h04, "s.k = o.only_o") != null);

    // Already-qualified 1-table EXISTS passes straight through untouched.
    try testing.expect((try step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s WHERE s.k = o.k AND s.v > o.v)", .{}, TestTables.tc())) == null);

    // Multi-table EXISTS stages DISTINCT keys with IS NOT NULL.
    const q_ds69 = "SELECT o.k FROM 'o.parquet' o WHERE NOT EXISTS (SELECT * FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v = p.p_partkey)";
    const rw_ds69 = (try step(sc, qa, q_ds69, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.startsWith(u8, rw_ds69, "WITH __zpq_ex_0 AS (SELECT DISTINCT s.k AS __zpq_ex_k0"));
    try testing.expect(std.mem.indexOf(u8, rw_ds69, "s.k IS NOT NULL") != null);
    try testing.expect(std.mem.indexOf(u8, rw_ds69, "NOT EXISTS (SELECT 1 FROM __zpq_ex_0 AS __zpq_ex_0 WHERE __zpq_ex_0.__zpq_ex_k0 = o.k)") != null);

    // Grouped EXISTS with HAVING stages GROUP BY + HAVING.
    const q_grp_ex = "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s WHERE s.k = o.k GROUP BY s.k HAVING sum(s.v) > 10)";
    const rw_grp_ex = (try step(sc, qa, q_grp_ex, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_grp_ex, "GROUP BY s.k HAVING sum(s.v) > 10") != null);

    // Complex NOT IN preserves NULLs (NO IS NOT NULL, NO DISTINCT added).
    const q_not_in = "SELECT o.k FROM 'o.parquet' o WHERE o.k NOT IN (SELECT l.l_partkey FROM 'l.parquet' l GROUP BY l.l_partkey HAVING sum(l.l_quantity) > 5)";
    const rw_ni = (try step(sc, qa, q_not_in, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.startsWith(u8, rw_ni, "WITH __zpq_in_0 AS (SELECT l.l_partkey AS __zpq_in_k"));
    try testing.expect(std.mem.indexOf(u8, rw_ni, "IS NOT NULL") == null);
    try testing.expect(std.mem.indexOf(u8, rw_ni, "DISTINCT") == null);
    try testing.expect(std.mem.indexOf(u8, rw_ni, "o.k NOT IN (SELECT __zpq_in_k FROM __zpq_in_0)") != null);

    // Correlated positive IN lowers to EXISTS (1-table -> qualified EXISTS; multi-table -> staged __zpq_ex_0).
    const q_cin1 = "SELECT o.k FROM 'o.parquet' o WHERE o.k IN (SELECT s.k FROM 's.parquet' s WHERE s.v = o.v)";
    const rw_cin1 = (try step(sc, qa, q_cin1, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.indexOf(u8, rw_cin1, "EXISTS (SELECT 1 FROM 's.parquet' AS s WHERE s.k = o.k AND s.v = o.v)") != null);

    const q_cin2 = "SELECT o.k FROM 'o.parquet' o WHERE o.k IN (SELECT s.k FROM 's.parquet' s, 'p.parquet' p WHERE s.v = p.p_partkey AND p.p_size = o.v)";
    const rw_cin2 = (try step(sc, qa, q_cin2, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.startsWith(u8, rw_cin2, "WITH __zpq_ex_0 AS (SELECT DISTINCT s.k AS __zpq_ex_k0, p.p_size AS __zpq_ex_k1"));

    // Refusals: correlated NOT IN, LIMIT in IN, EXISTS with agg without GROUP BY, uncorrelated EXISTS, multi-table EXISTS residual.
    try testing.expectError(error.CorrelatedNotIn, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE o.k NOT IN (SELECT s.k FROM 's.parquet' s WHERE s.v = o.v)", .{}, TestTables.tc()));
    try testing.expectError(error.SubqueryLimitNotSupported, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE o.k IN (SELECT s.k FROM 's.parquet' s, 'p.parquet' p LIMIT 5)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT count(*) FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.v = p.p_partkey)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v < o.v)", .{}, TestTables.tc()));

    // EXISTS with key equality plus one `inner.x <> outer.x` stages min/max CTE + CROSS JOIN + OR.
    const q_ex_ne1 = "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT * FROM 's.parquet' s WHERE s.k = o.k AND s.v <> o.v)";
    const rw_ex_ne1 = (try step(sc, qa, q_ex_ne1, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.startsWith(u8, rw_ex_ne1, "WITH __zpq_ex_0 AS (SELECT s.k AS __zpq_ex_k0, min(s.v) AS __zpq_ex_lo, max(s.v) AS __zpq_ex_hi FROM 's.parquet' AS s WHERE s.k IS NOT NULL AND s.v IS NOT NULL GROUP BY s.k)"));
    try testing.expect(std.mem.indexOf(u8, rw_ex_ne1, "CROSS JOIN __zpq_ex_0") != null);
    try testing.expect(std.mem.indexOf(u8, rw_ex_ne1, "__zpq_ex_0.__zpq_ex_lo != o.v OR __zpq_ex_0.__zpq_ex_hi != o.v") != null);

    const q_ex_ne_multi = "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.k = p.p_partkey AND p.p_size > 5 AND s.v <> o.v)";
    const rw_ex_ne_multi = (try step(sc, qa, q_ex_ne_multi, .{}, TestTables.tc())).?;
    try testing.expect(std.mem.startsWith(u8, rw_ex_ne_multi, "WITH __zpq_ex_0 AS (SELECT s.k AS __zpq_ex_k0, min(s.v) AS __zpq_ex_lo, max(s.v) AS __zpq_ex_hi"));

    // Refusals for <>: outer SELECT *, NOT EXISTS, two <> terms, no key equality, GROUP BY/HAVING/LIMIT/ORDER BY.
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT * FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s WHERE s.k = o.k AND s.v <> o.v)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE NOT EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v <> o.v)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v <> o.v AND p.p_size <> o.only_o)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.v <> o.v)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v <> o.v GROUP BY s.k)", .{}, TestTables.tc()));
    try testing.expectError(error.ExistsSubquery, step(sc, qa, "SELECT o.k FROM 'o.parquet' o WHERE EXISTS (SELECT 1 FROM 's.parquet' s, 'p.parquet' p WHERE s.k = o.k AND s.v <> o.v ORDER BY s.k LIMIT 1)", .{}, TestTables.tc()));
}
