//! Subquery unnesting into derived `WITH` tables (step 1b correlated scalars, step 1c EXISTS/IN).
//!
//! Runs inside `stages.dispatch` after `sql_cte.plan` and `sql_columns.expand`, so every table in the current block's
//! `FROM` is already a file, glob, or staged `MemTable` / scratch file with a real column list.
//!
//! Ownership contract: `step` takes `scratch` (for AST inspection, column lists, and intermediate work) and `query`
//! (for table paths passed to `table_columns` and the returned SQL string). Nothing from `lp_arena` or `scratch` is
//! ever returned or handed to a callback that can outlive `step`.
const std = @import("std");
const c = @import("liteparser_c");
const literals = @import("sql_literals.zig");
const sql_setops = @import("sql_setops.zig");
const sql_parser = @import("sql_parser.zig");
const parser = @import("parser.zig");
const stack_guard = @import("../stack_guard.zig");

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

pub const Error = error{
    OutOfMemory,
    SqlParseError,
    UnparseError,
    QueryTooDeep,
    ExceededMemoryBudget,
    BadValue,
    BadInterval,
    IntervalNotSupported,
    DistinctNotSupported,
    SubqueryNotSupported,
    CorrelatedSubqueryNotSupported,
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
        for (self.cols) |name| {
            if (std.ascii.eqlIgnoreCase(name, col)) return true;
        }
        return false;
    }
};

fn span(s: [*c]const u8) []const u8 {
    return if (s) |p| std.mem.span(p) else "";
}

fn stripQuotes(name: []const u8) []const u8 {
    if (name.len >= 2 and ((name[0] == '"' and name[name.len - 1] == '"') or
        (name[0] == '\'' and name[name.len - 1] == '\'')))
    {
        return name[1 .. name.len - 1];
    }
    return name;
}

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
            continue;
        }
        if (ch == '-' and i + 1 < sql.len and sql[i + 1] == '-') {
            const nl = std.mem.indexOfScalarPos(u8, sql, i + 2, '\n') orelse return false;
            i = nl + 1;
            continue;
        }
        if (ch == '/' and i + 1 < sql.len and sql[i + 1] == '*') {
            const end = std.mem.indexOfPos(u8, sql, i + 2, "*/") orelse return false;
            i = end + 2;
            continue;
        }
        if (ch == '(') {
            var j = i + 1;
            while (j < sql.len and (std.ascii.isWhitespace(sql[j]) or sql[j] == '(')) j += 1;
            if (j < sql.len and sql_setops.startsWord(sql, j)) {
                const w = sql_setops.wordAt(sql, j);
                if (sql_setops.eql(w, "select") or sql_setops.eql(w, "with")) return true;
            }
            i += 1;
            continue;
        }
        if (sql_setops.startsWord(sql, i)) {
            const w = sql_setops.wordAt(sql, i);
            if (sql_setops.eql(w, "exists")) return true;
            i += w.len;
            continue;
        }
        i += 1;
    }
    return false;
}

/// Choose an identifier starting with `prefix` that does not appear in `sql`, in any table's name/columns, or in `used`.
fn freshName(
    scratch: std.mem.Allocator,
    sql: []const u8,
    outer_tables: []const TableRef,
    inner_tables: []const TableRef,
    used: *std.ArrayList([]const u8),
    prefix: []const u8,
    start_idx: usize,
) ![]const u8 {
    var idx = start_idx;
    while (true) : (idx += 1) {
        const cand = try std.fmt.allocPrint(scratch, "{s}{d}", .{ prefix, idx });
        if (isNameTaken(sql, outer_tables, inner_tables, used.items, cand)) continue;
        try used.append(scratch, cand);
        return cand;
    }
}

fn freshFixedName(
    scratch: std.mem.Allocator,
    sql: []const u8,
    outer_tables: []const TableRef,
    inner_tables: []const TableRef,
    used: *std.ArrayList([]const u8),
    base: []const u8,
) ![]const u8 {
    if (!isNameTaken(sql, outer_tables, inner_tables, used.items, base)) {
        try used.append(scratch, base);
        return base;
    }
    var idx: usize = 0;
    while (true) : (idx += 1) {
        const cand = try std.fmt.allocPrint(scratch, "{s}_{d}", .{ base, idx });
        if (isNameTaken(sql, outer_tables, inner_tables, used.items, cand)) continue;
        try used.append(scratch, cand);
        return cand;
    }
}

fn isNameTaken(
    sql: []const u8,
    outer_tables: []const TableRef,
    inner_tables: []const TableRef,
    used: []const []const u8,
    cand: []const u8,
) bool {
    if (std.ascii.findIgnoreCase(sql, cand) != null) return true;
    for (used) |u| if (std.ascii.eqlIgnoreCase(u, cand)) return true;
    for ([_][]const TableRef{ outer_tables, inner_tables }) |tables| {
        for (tables) |t| {
            if (t.matchesQualifier(cand) or std.ascii.eqlIgnoreCase(t.stem, cand)) return true;
            if (t.hasCol(cand)) return true;
        }
    }
    return false;
}

/// Restore `sql_literals` markers (`GROUP BY ALL`, `ILIKE`) into `arena` after `lp_ast_to_sql`.
fn restoreMarkers(arena: std.mem.Allocator, unparsed: []const u8, markers: literals.Markers) ![]const u8 {
    var out = try arena.dupe(u8, unparsed);
    if (markers.rewrote) {
        const g = markers.groupAll();
        if (g.len > 0 and std.mem.indexOf(u8, out, g) != null) {
            out = try std.mem.replaceOwned(u8, arena, out, g, "ALL");
        }
        const esc = markers.ilikeEscape();
        if (esc.len > 0) {
            const needle = try std.fmt.allocPrint(arena, " ESCAPE '{s}'", .{esc});
            while (std.ascii.findIgnoreCase(out, needle)) |esc_at| {
                const before = out[0..esc_at];
                const like_at = lastWordIgnoreCaseOutsideQuotes(before, "like") orelse break;
                out = try std.mem.concat(arena, u8, &.{
                    out[0..like_at],
                    "ILIKE",
                    out[like_at + 4 .. esc_at],
                    out[esc_at + needle.len ..],
                });
            }
        }
    }
    return out;
}

fn lastWordIgnoreCaseOutsideQuotes(sql: []const u8, word: []const u8) ?usize {
    var last: ?usize = null;
    var i: usize = 0;
    while (i < sql.len) {
        if (sql[i] == '\'' or sql[i] == '"') {
            i = sql_setops.quotedEnd(sql, i);
            continue;
        }
        if (sql_setops.startsWord(sql, i)) {
            const w = sql_setops.wordAt(sql, i);
            if (std.ascii.eqlIgnoreCase(w, word)) last = i;
            i += w.len;
            continue;
        }
        i += 1;
    }
    return last;
}

/// Collect FROM tables of `sel_node` into `out`, duping table paths into `query` before calling `tc.columns`.
fn collectFromTables(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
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
            const path = try query.dupe(u8, stripQuotes(raw));
            const alias: ?[]const u8 = if (from.u.from_table.alias) |a|
                try scratch.dupe(u8, stripQuotes(span(a)))
            else
                null;
            const cols = tc.columns(tc.ctx, scratch, path) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => &.{},
            };
            try out.append(scratch, .{
                .node = from,
                .path = path,
                .alias = alias,
                .stem = fileStem(path),
                .cols = cols,
                .null_supplied = null_supplied,
            });
        },
        c.LP_JOIN_CLAUSE => {
            const j = from.u.join;
            const jt = j.join_type;
            const left_null = null_supplied or (jt & (c.LP_JOIN_RIGHT | c.LP_JOIN_FULL) != 0);
            const right_null = null_supplied or (jt & (c.LP_JOIN_LEFT | c.LP_JOIN_FULL) != 0);
            try collectFromTables(scratch, query, j.left, tc, out, left_null);
            try collectFromTables(scratch, query, j.right, tc, out, right_null);
        },
        c.LP_FROM_SUBQUERY => {
            const sub_opt = from.u.from_subquery.select;
            if (sub_opt) |sub_c| {
                const sub: *c.LpNode = sub_c;
                if (sub.kind == c.LP_JOIN_CLAUSE or sub.kind == c.LP_FROM_TABLE or sub.kind == c.LP_FROM_SUBQUERY) {
                    try collectFromTables(scratch, query, sub, tc, out, null_supplied);
                    return;
                }
                const alias: ?[]const u8 = if (from.u.from_subquery.alias) |a|
                    try scratch.dupe(u8, stripQuotes(span(a)))
                else
                    null;
                var cols: std.ArrayList([]const u8) = .empty;
                if (sub.kind == c.LP_STMT_SELECT) {
                    for (0..@intCast(sub.u.select.result_columns.count)) |i| {
                        const rc_c = sub.u.select.result_columns.items[i] orelse continue;
                        const rc: *c.LpNode = rc_c;
                        if (rc.kind == c.LP_RESULT_COLUMN) {
                            if (rc.u.result_column.alias) |al| {
                                try cols.append(scratch, try scratch.dupe(u8, stripQuotes(span(al))));
                            } else if (rc.u.result_column.expr) |e_c| {
                                const e: *c.LpNode = e_c;
                                if (e.kind == c.LP_EXPR_COLUMN_REF) {
                                    try cols.append(scratch, try scratch.dupe(u8, stripQuotes(span(e.u.column_ref.column))));
                                }
                            }
                        }
                    }
                }
                try out.append(scratch, .{
                    .node = from,
                    .path = "",
                    .alias = alias,
                    .stem = alias orelse "",
                    .cols = cols.items,
                    .null_supplied = null_supplied,
                });
            }
        },
        else => {},
    }
}

const ColScope = union(enum) {
    inner: usize,
    outer: usize,
    ambiguous,
    unresolved,
};

fn resolveColRef(ref: *c.LpNode, inner: []const TableRef, outer: []const TableRef) ColScope {
    const col = stripQuotes(span(ref.u.column_ref.column));
    if (ref.u.column_ref.table) |tbl| {
        const q = stripQuotes(span(tbl));
        var inner_hit: ?usize = null;
        for (inner, 0..) |t, i| {
            if (t.matchesQualifier(q)) {
                if (inner_hit != null) return .ambiguous;
                inner_hit = i;
            }
        }
        if (inner_hit) |idx| return .{ .inner = idx };
        var outer_hit: ?usize = null;
        for (outer, 0..) |t, i| {
            if (t.matchesQualifier(q)) {
                if (outer_hit != null) return .ambiguous;
                outer_hit = i;
            }
        }
        if (outer_hit) |idx| return .{ .outer = idx };
        return .unresolved;
    }
    var inner_hit: ?usize = null;
    for (inner, 0..) |t, i| {
        if (t.hasCol(col)) {
            if (inner_hit != null) return .ambiguous;
            inner_hit = i;
        }
    }
    if (inner_hit) |idx| return .{ .inner = idx };
    var outer_hit: ?usize = null;
    for (outer, 0..) |t, i| {
        if (t.hasCol(col)) {
            if (outer_hit != null) return .ambiguous;
            outer_hit = i;
        }
    }
    if (outer_hit) |idx| return .{ .outer = idx };
    return .unresolved;
}

/// Checks whether `node` references any column from `outer_tables` (not shadowed by `inner_tables`).
fn hasOuterRef(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    node: *c.LpNode,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) !bool {
    return hasOuterRefWithShadow(scratch, query, node, &.{}, outer_tables, tc, guard);
}

fn hasOuterRefWithShadow(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    node: *c.LpNode,
    shadow: []const TableRef,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) !bool {
    if (!guard.ok()) return error.QueryTooDeep;
    switch (node.kind) {
        c.LP_STMT_SELECT => {
            var inner_tables: std.ArrayList(TableRef) = .empty;
            try collectFromTables(scratch, query, node.u.select.from, tc, &inner_tables, false);
            const effective_inner = try std.mem.concat(scratch, TableRef, &.{ inner_tables.items, shadow });
            return try selectHasOuterRef(scratch, query, node, effective_inner, outer_tables, tc, guard);
        },
        c.LP_COMPOUND_SELECT => {
            if (node.u.compound.left) |l| {
                if (try hasOuterRefWithShadow(scratch, query, l, shadow, outer_tables, tc, guard)) return true;
            }
            if (node.u.compound.right) |r| {
                if (try hasOuterRefWithShadow(scratch, query, r, shadow, outer_tables, tc, guard)) return true;
            }
            return false;
        },
        else => return false,
    }
}

fn exprHasOuterRef(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    expr_opt: ?*c.LpNode,
    inner_tables: []const TableRef,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) error{ OutOfMemory, QueryTooDeep }!bool {
    const expr = expr_opt orelse return false;
    const Ctx = struct {
        scratch: std.mem.Allocator,
        query: std.mem.Allocator,
        inner: []const TableRef,
        outer: []const TableRef,
        tc: TableColumns,
        guard: stack_guard.Guard,
        found: bool = false,
        err: ?anyerror = null,

        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const nd: *c.LpNode = n;
            switch (nd.kind) {
                c.LP_EXPR_COLUMN_REF => {
                    switch (resolveColRef(nd, self.inner, self.outer)) {
                        .outer => {
                            self.found = true;
                            return 2;
                        },
                        else => return 0,
                    }
                },
                c.LP_EXPR_SUBQUERY => {
                    if (nd.u.subquery.select) |sub| {
                        const hit = hasOuterRefWithShadow(
                            self.scratch,
                            self.query,
                            sub,
                            self.inner,
                            self.outer,
                            self.tc,
                            self.guard,
                        ) catch |e| {
                            self.err = e;
                            return 2;
                        };
                        if (hit) {
                            self.found = true;
                            return 2;
                        }
                    }
                    return 1;
                },
                c.LP_EXPR_EXISTS => {
                    if (nd.u.exists.select) |sub| {
                        const hit = hasOuterRefWithShadow(
                            self.scratch,
                            self.query,
                            sub,
                            self.inner,
                            self.outer,
                            self.tc,
                            self.guard,
                        ) catch |e| {
                            self.err = e;
                            return 2;
                        };
                        if (hit) {
                            self.found = true;
                            return 2;
                        }
                    }
                    return 1;
                },
                c.LP_EXPR_IN => {
                    if (nd.u.in.select) |sub| {
                        const hit = hasOuterRefWithShadow(
                            self.scratch,
                            self.query,
                            sub,
                            self.inner,
                            self.outer,
                            self.tc,
                            self.guard,
                        ) catch |e| {
                            self.err = e;
                            return 2;
                        };
                        if (hit) {
                            self.found = true;
                            return 2;
                        }
                        if (nd.u.in.expr) |lhs| {
                            var sub_v = v.*;
                            if (c.lp_ast_walk(lhs, &sub_v) != 0) {
                                self.err = error.OutOfMemory;
                                return 2;
                            }
                            if (self.found or self.err != null) return 2;
                        }
                        return 1;
                    }
                    return 0;
                },
                else => return 0,
            }
        }
    };
    var ctx: Ctx = .{
        .scratch = scratch,
        .query = query,
        .inner = inner_tables,
        .outer = outer_tables,
        .tc = tc,
        .guard = guard,
    };
    var visitor: c.LpVisitor = .{ .user_data = &ctx, .enter = Ctx.enter, .leave = null };
    if (c.lp_ast_walk(expr, &visitor) != 0) return error.OutOfMemory;
    if (ctx.err) |e| return if (e == error.QueryTooDeep) error.QueryTooDeep else error.OutOfMemory;
    return ctx.found;
}

fn selectHasOuterRef(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    sel_node: *c.LpNode,
    inner_tables: []const TableRef,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) error{ OutOfMemory, QueryTooDeep }!bool {
    const sel = &sel_node.u.select;
    if (sel.with) |w_c| {
        const w: *c.LpNode = w_c;
        if (w.kind == c.LP_WITH) {
            for (0..@intCast(w.u.with.ctes.count)) |i| {
                const cte_c = w.u.with.ctes.items[i] orelse continue;
                const cte: *c.LpNode = cte_c;
                if (cte.kind == c.LP_CTE and cte.u.cte.select != null) {
                    const cte_sel: *c.LpNode = cte.u.cte.select;
                    if (try hasOuterRefWithShadow(
                        scratch,
                        query,
                        cte_sel,
                        inner_tables,
                        outer_tables,
                        tc,
                        guard,
                    )) return true;
                }
            }
        }
    }
    const lists = [_]c.LpNodeList{ sel.result_columns, sel.group_by, sel.order_by };
    for (lists) |lst| {
        for (0..@intCast(lst.count)) |i| {
            if (try exprHasOuterRef(scratch, query, lst.items[i], inner_tables, outer_tables, tc, guard)) return true;
        }
    }
    const nodes = [_]?*c.LpNode{ sel.where, sel.having };
    for (nodes) |opt| {
        if (try exprHasOuterRef(scratch, query, opt, inner_tables, outer_tables, tc, guard)) return true;
    }
    if (sel.from) |from| {
        if (try joinOnHasOuterRef(scratch, query, from, inner_tables, outer_tables, tc, guard)) return true;
    }
    return false;
}

fn joinOnHasOuterRef(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    from: *c.LpNode,
    inner_tables: []const TableRef,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) error{ OutOfMemory, QueryTooDeep }!bool {
    if (from.kind != c.LP_JOIN_CLAUSE) return false;
    if (from.u.join.left) |l| {
        if (try joinOnHasOuterRef(scratch, query, l, inner_tables, outer_tables, tc, guard)) return true;
    }
    if (from.u.join.right) |r| {
        if (try joinOnHasOuterRef(scratch, query, r, inner_tables, outer_tables, tc, guard)) return true;
    }
    return try exprHasOuterRef(scratch, query, from.u.join.on_expr, inner_tables, outer_tables, tc, guard);
}

fn collectSubqueryNodes(scratch: std.mem.Allocator, root_opt: ?*c.LpNode, out: *std.ArrayList(*c.LpNode)) !void {
    const root = root_opt orelse return;
    const Ctx = struct {
        scratch: std.mem.Allocator,
        out: *std.ArrayList(*c.LpNode),
        err: bool = false,
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_SUBQUERY) {
                self.out.append(self.scratch, nd) catch {
                    self.err = true;
                    return 2;
                };
                return 1;
            }
            if (nd.kind == c.LP_EXPR_EXISTS) return 1;
            if (nd.kind == c.LP_EXPR_IN and nd.u.in.select != null) {
                if (nd.u.in.expr) |lhs| {
                    var sub_v = v.*;
                    _ = c.lp_ast_walk(lhs, &sub_v);
                    if (self.err) return 2;
                }
                return 1;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .scratch = scratch, .out = out };
    var visitor: c.LpVisitor = .{ .user_data = &ctx, .enter = Ctx.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0 or ctx.err) return error.OutOfMemory;
}

fn collectSubqueryInJoinOn(scratch: std.mem.Allocator, from: *c.LpNode, out: *std.ArrayList(*c.LpNode)) !void {
    if (from.kind != c.LP_JOIN_CLAUSE) return;
    if (from.u.join.left) |l| try collectSubqueryInJoinOn(scratch, l, out);
    if (from.u.join.right) |r| try collectSubqueryInJoinOn(scratch, r, out);
    try collectSubqueryNodes(scratch, from.u.join.on_expr, out);
}

fn flattenAnd(scratch: std.mem.Allocator, root_opt: ?*c.LpNode) ![]*c.LpNode {
    var out: std.ArrayList(*c.LpNode) = .empty;
    var stack: std.ArrayList(*c.LpNode) = .empty;
    if (root_opt) |r| try stack.append(scratch, r);
    while (stack.pop()) |n| {
        if (n.kind == c.LP_EXPR_BINARY_OP and n.u.binary.op == c.LP_OP_AND) {
            if (n.u.binary.right) |r| try stack.append(scratch, r);
            if (n.u.binary.left) |l| try stack.append(scratch, l);
        } else {
            try out.append(scratch, n);
        }
    }
    return out.items;
}

fn andChain(lp_arena: *c.arena_t, nodes: []const *c.LpNode) !?*c.LpNode {
    if (nodes.len == 0) return null;
    var cur = nodes[0];
    for (nodes[1..]) |rhs| {
        const bin: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
        bin.u.binary.op = c.LP_OP_AND;
        bin.u.binary.left = cur;
        bin.u.binary.right = rhs;
        cur = bin;
    }
    return cur;
}

fn nodeContainsSubqueryOrExists(expr_opt: ?*c.LpNode, include_in: bool) bool {
    const expr = expr_opt orelse return false;
    const Ctx = struct {
        include_in: bool,
        hit: bool = false,
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_SUBQUERY or nd.kind == c.LP_EXPR_EXISTS) {
                self.hit = true;
                return 2;
            }
            if (nd.kind == c.LP_EXPR_IN and nd.u.in.select != null) {
                if (self.include_in) {
                    self.hit = true;
                    return 2;
                }
                if (nd.u.in.expr) |lhs| {
                    var sub_v = v.*;
                    _ = c.lp_ast_walk(lhs, &sub_v);
                    if (self.hit) return 2;
                }
                return 1;
            }
            if (nd.kind == c.LP_EXPR_VARIABLE and self.include_in) {
                self.hit = true;
                return 2;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .include_in = include_in };
    var visitor: c.LpVisitor = .{ .user_data = &ctx, .enter = Ctx.enter, .leave = null };
    _ = c.lp_ast_walk(expr, &visitor);
    return ctx.hit;
}

fn isHb1AggName(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "avg") or
        std.ascii.eqlIgnoreCase(name, "sum") or
        std.ascii.eqlIgnoreCase(name, "min") or
        std.ascii.eqlIgnoreCase(name, "max");
}

fn isAnyAggFuncName(name: []const u8) bool {
    return isHb1AggName(name) or
        std.ascii.eqlIgnoreCase(name, "count") or
        parser.isSqlAggName(name);
}

/// Validates that `expr` is an expression over >= 1 aggregates in `{avg, sum, min, max}`, wrapped outside aggregates
/// only in NULL-preserving arithmetic/numeric constants/non-TRY casts (refusing `count`, `COALESCE`, `CASE`, bare
/// columns outside aggregates, nested aggregates, etc.), so the empty-group value is provably `NULL`.
fn validateCorrAggExpr(expr_opt: ?*c.LpNode) error{CorrelatedSubqueryNotSupported}!void {
    const State = struct {
        agg_count: usize = 0,
        fn check(self: *@This(), node_opt: ?*c.LpNode, inside_agg: bool) error{CorrelatedSubqueryNotSupported}!void {
            const node = node_opt orelse return error.CorrelatedSubqueryNotSupported;
            if (inside_agg) {
                switch (node.kind) {
                    c.LP_EXPR_COLUMN_REF,
                    c.LP_EXPR_LITERAL_INT,
                    c.LP_EXPR_LITERAL_FLOAT,
                    c.LP_EXPR_LITERAL_STRING,
                    c.LP_EXPR_LITERAL_BOOL,
                    c.LP_EXPR_LITERAL_NULL,
                    c.LP_EXPR_VARIABLE,
                    => return,
                    c.LP_EXPR_UNARY_OP => return self.check(node.u.unary.operand, true),
                    c.LP_EXPR_BINARY_OP => {
                        try self.check(node.u.binary.left, true);
                        try self.check(node.u.binary.right, true);
                        return;
                    },
                    c.LP_EXPR_CAST => return self.check(node.u.cast.expr, true),
                    c.LP_EXPR_CASE => {
                        const cs = node.u.case_;
                        if (cs.operand) |op| try self.check(op, true);
                        for (0..@intCast(cs.when_exprs.count)) |i| try self.check(cs.when_exprs.items[i], true);
                        if (cs.else_expr) |el| try self.check(el, true);
                        return;
                    },
                    c.LP_EXPR_FUNCTION => {
                        const f = node.u.function;
                        if (isAnyAggFuncName(span(f.name))) return error.CorrelatedSubqueryNotSupported;
                        if (f.over != null) return error.CorrelatedSubqueryNotSupported;
                        for (0..@intCast(f.args.count)) |i| try self.check(f.args.items[i], true);
                        return;
                    },
                    else => return error.CorrelatedSubqueryNotSupported,
                }
            }
            switch (node.kind) {
                c.LP_EXPR_LITERAL_INT,
                c.LP_EXPR_LITERAL_FLOAT,
                c.LP_EXPR_LITERAL_NULL,
                c.LP_EXPR_VARIABLE,
                => return,
                c.LP_EXPR_UNARY_OP => {
                    if (node.u.unary.op != c.LP_UOP_MINUS and node.u.unary.op != c.LP_UOP_PLUS)
                        return error.CorrelatedSubqueryNotSupported;
                    return self.check(node.u.unary.operand, false);
                },
                c.LP_EXPR_BINARY_OP => {
                    switch (node.u.binary.op) {
                        c.LP_OP_ADD, c.LP_OP_SUB, c.LP_OP_MUL, c.LP_OP_DIV, c.LP_OP_MOD => {},
                        else => return error.CorrelatedSubqueryNotSupported,
                    }
                    try self.check(node.u.binary.left, false);
                    try self.check(node.u.binary.right, false);
                },
                c.LP_EXPR_CAST => {
                    if (node.u.cast.is_try != 0) return error.CorrelatedSubqueryNotSupported;
                    return self.check(node.u.cast.expr, false);
                },
                c.LP_EXPR_FUNCTION => {
                    const f = node.u.function;
                    if (!isHb1AggName(span(f.name))) return error.CorrelatedSubqueryNotSupported;
                    if (f.distinct != 0 or f.over != null or f.filter != null or f.order_by.count != 0)
                        return error.CorrelatedSubqueryNotSupported;
                    if (f.args.count != 1) return error.CorrelatedSubqueryNotSupported;
                    self.agg_count += 1;
                    return self.check(f.args.items[0], true);
                },
                else => return error.CorrelatedSubqueryNotSupported,
            }
        }
    };
    var st: State = .{};
    try st.check(expr_opt, false);
    if (st.agg_count == 0) return error.CorrelatedSubqueryNotSupported;
}

/// Verifies `conj` is strictly NULL-rejecting in `target` (comparison root + NULL-preserving arithmetic/cast path).
fn pathToTargetIsNullRejecting(conj: *c.LpNode, target: *c.LpNode) bool {
    if (conj.kind != c.LP_EXPR_BINARY_OP) return false;
    switch (conj.u.binary.op) {
        c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => {},
        else => return false,
    }
    const H = struct {
        fn checkArith(node_opt: ?*c.LpNode, tgt: *c.LpNode) ?bool {
            const node = node_opt orelse return false;
            if (node == tgt) return true;
            switch (node.kind) {
                c.LP_EXPR_BINARY_OP => {
                    const in_l = checkArith(node.u.binary.left, tgt) orelse return null;
                    const in_r = checkArith(node.u.binary.right, tgt) orelse return null;
                    if (!in_l and !in_r) return false;
                    return switch (node.u.binary.op) {
                        c.LP_OP_ADD, c.LP_OP_SUB, c.LP_OP_MUL, c.LP_OP_DIV, c.LP_OP_MOD => true,
                        else => null,
                    };
                },
                c.LP_EXPR_UNARY_OP => {
                    const in_c = checkArith(node.u.unary.operand, tgt) orelse return null;
                    if (!in_c) return false;
                    return switch (node.u.unary.op) {
                        c.LP_UOP_PLUS, c.LP_UOP_MINUS => true,
                        else => null,
                    };
                },
                c.LP_EXPR_CAST => {
                    const in_c = checkArith(node.u.cast.expr, tgt) orelse return null;
                    if (!in_c) return false;
                    return if (node.u.cast.is_try != 0) null else true;
                },
                c.LP_EXPR_SUBQUERY, c.LP_EXPR_EXISTS, c.LP_EXPR_IN => {
                    return if (containsNodePtr(node, tgt)) null else false;
                },
                else => return if (containsNodePtr(node, tgt)) null else false,
            }
        }
    };
    const in_l = H.checkArith(conj.u.binary.left, target) orelse return false;
    const in_r = H.checkArith(conj.u.binary.right, target) orelse return false;
    return in_l or in_r;
}

fn containsNodePtr(root_opt: ?*c.LpNode, target: *c.LpNode) bool {
    const root = root_opt orelse return false;
    const Ctx = struct {
        target: *c.LpNode,
        found: bool = false,
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const nd: *c.LpNode = n;
            if (nd == self.target) {
                self.found = true;
                return 2;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .target = target };
    var visitor: c.LpVisitor = .{ .user_data = &ctx, .enter = Ctx.enter, .leave = null };
    _ = c.lp_ast_walk(root, &visitor);
    return ctx.found;
}

const CorrPair = struct {
    inner_col: *c.LpNode,
    outer_col: *c.LpNode,
    inner_idx: usize,
    outer_idx: usize,
};

fn sameColRef(a: *c.LpNode, b: *c.LpNode) bool {
    if (!std.ascii.eqlIgnoreCase(stripQuotes(span(a.u.column_ref.column)), stripQuotes(span(b.u.column_ref.column))))
        return false;
    const ta = if (a.u.column_ref.table) |t| stripQuotes(span(t)) else "";
    const tb = if (b.u.column_ref.table) |t| stripQuotes(span(t)) else "";
    return std.ascii.eqlIgnoreCase(ta, tb);
}

fn splitInnerWhere(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    where_opt: ?*c.LpNode,
    inner_tables: []const TableRef,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) !struct { inner_only: []*c.LpNode, pairs: []CorrPair } {
    const terms = try flattenAnd(scratch, where_opt);
    var inner_only: std.ArrayList(*c.LpNode) = .empty;
    var pairs: std.ArrayList(CorrPair) = .empty;
    for (terms) |term| {
        const has_outer = try exprHasOuterRef(scratch, query, term, inner_tables, outer_tables, tc, guard);
        if (!has_outer) {
            try inner_only.append(scratch, term);
            continue;
        }
        if (term.kind != c.LP_EXPR_BINARY_OP or term.u.binary.op != c.LP_OP_EQ)
            return error.CorrelatedSubqueryNotSupported;
        const l: *c.LpNode = term.u.binary.left orelse return error.CorrelatedSubqueryNotSupported;
        const r: *c.LpNode = term.u.binary.right orelse return error.CorrelatedSubqueryNotSupported;
        if (l.kind != c.LP_EXPR_COLUMN_REF or r.kind != c.LP_EXPR_COLUMN_REF)
            return error.CorrelatedSubqueryNotSupported;
        const ls = resolveColRef(l, inner_tables, outer_tables);
        const rs = resolveColRef(r, inner_tables, outer_tables);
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
        if (outer_tables[pair.outer_idx].null_supplied) return error.CorrelatedSubqueryNotSupported;
        const dup = for (pairs.items) |prev| {
            if (prev.outer_idx == pair.outer_idx and sameColRef(prev.inner_col, pair.inner_col) and
                sameColRef(prev.outer_col, pair.outer_col)) break true;
        } else false;
        if (!dup) try pairs.append(scratch, pair);
    }
    if (pairs.items.len == 0) return error.CorrelatedSubqueryNotSupported;
    return .{ .inner_only = inner_only.items, .pairs = pairs.items };
}

fn ensureOuterTableAlias(
    scratch: std.mem.Allocator,
    sql: []const u8,
    tr: *TableRef,
    outer_tables: []const TableRef,
    inner_tables: []const TableRef,
    used: *std.ArrayList([]const u8),
    outer_stmt: *c.LpNode,
) ![]const u8 {
    if (tr.alias) |a| return a;
    // If the outer query already references `stem.col` and `stem` is unique among outer tables, keep `stem` intact.
    var stem_unique = tr.stem.len > 0;
    if (stem_unique) {
        var count: usize = 0;
        for (outer_tables) |other| {
            if (other.matchesQualifier(tr.stem)) count += 1;
        }
        if (count != 1) stem_unique = false;
    }
    if (stem_unique) {
        const Check = struct {
            stem: []const u8,
            hit: bool = false,
            fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
                const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
                const nd: *c.LpNode = n;
                if (nd.kind == c.LP_EXPR_COLUMN_REF and nd.u.column_ref.table != null) {
                    if (std.ascii.eqlIgnoreCase(stripQuotes(span(nd.u.column_ref.table)), self.stem)) {
                        self.hit = true;
                        return 2;
                    }
                }
                return 0;
            }
        };
        var chk: Check = .{ .stem = tr.stem };
        var v: c.LpVisitor = .{ .user_data = &chk, .enter = Check.enter, .leave = null };
        _ = c.lp_ast_walk(outer_stmt, &v);
        if (chk.hit) return tr.stem;
    }

    const al = try freshName(scratch, sql, outer_tables, inner_tables, used, "__zpq_o", 0);
    const al_z = try scratch.dupeSentinel(u8, al, 0);
    if (tr.node.kind == c.LP_FROM_TABLE) {
        tr.node.u.from_table.alias = al_z.ptr;
    } else if (tr.node.kind == c.LP_FROM_SUBQUERY) {
        tr.node.u.from_subquery.alias = al_z.ptr;
    }
    tr.alias = al;
    return al;
}

fn isPlainLiteral(node_opt: ?*c.LpNode) bool {
    const nd = node_opt orelse return false;
    return switch (nd.kind) {
        c.LP_EXPR_LITERAL_INT,
        c.LP_EXPR_LITERAL_FLOAT,
        c.LP_EXPR_LITERAL_STRING,
        c.LP_EXPR_LITERAL_BOOL,
        c.LP_EXPR_LITERAL_NULL,
        => true,
        c.LP_EXPR_UNARY_OP => (nd.u.unary.op == c.LP_UOP_PLUS or nd.u.unary.op == c.LP_UOP_MINUS) and
            nd.u.unary.operand != null and
            (nd.u.unary.operand.*.kind == c.LP_EXPR_LITERAL_INT or
                nd.u.unary.operand.*.kind == c.LP_EXPR_LITERAL_FLOAT),
        else => false,
    };
}

/// Only non-faulting boolean combinations of single-column filters against plain literals may copy into inner WHERE
/// (`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN (...)`, `BETWEEN ... AND ...`, `LIKE '...'`, `IS [NOT] NULL`; no arithmetic/CAST/fns).
fn conjunctSingleOuterTable(
    node_opt: ?*c.LpNode,
    t_idx: usize,
    outer_tables: []const TableRef,
    key_col: []const u8,
) struct { ok: bool, only_key: bool } {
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
                .inner => |idx| {
                    if (idx != self.t_idx) return false;
                    self.reads_t = true;
                    if (!std.ascii.eqlIgnoreCase(stripQuotes(span(nd.u.column_ref.column)), self.key_col)) {
                        self.only_key = false;
                    }
                    return true;
                },
                else => return false,
            }
        }

        fn predOk(self: *@This(), nd_opt: ?*c.LpNode) bool {
            const nd = nd_opt orelse return false;
            switch (nd.kind) {
                c.LP_EXPR_UNARY_OP => {
                    if (nd.u.unary.op != c.LP_UOP_NOT) return false;
                    return self.predOk(nd.u.unary.operand);
                },
                c.LP_EXPR_BINARY_OP => {
                    const op = nd.u.binary.op;
                    const l = nd.u.binary.left;
                    const r = nd.u.binary.right;
                    switch (op) {
                        c.LP_OP_AND, c.LP_OP_OR => return self.predOk(l) and self.predOk(r),
                        c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => {
                            return (self.colOk(l) and isPlainLiteral(r)) or
                                (isPlainLiteral(l) and self.colOk(r));
                        },
                        c.LP_OP_LIKE => {
                            if (nd.u.binary.escape != null) return false;
                            return self.colOk(l) and r != null and r.*.kind == c.LP_EXPR_LITERAL_STRING;
                        },
                        c.LP_OP_IS, c.LP_OP_ISNOT => {
                            return self.colOk(l) and r != null and r.*.kind == c.LP_EXPR_LITERAL_NULL;
                        },
                        else => return false,
                    }
                },
                c.LP_EXPR_BETWEEN => {
                    const b = nd.u.between;
                    return self.colOk(b.expr) and isPlainLiteral(b.low) and isPlainLiteral(b.high);
                },
                c.LP_EXPR_IN => {
                    const in_e = nd.u.in;
                    if (in_e.select != null) return false;
                    if (!self.colOk(in_e.expr)) return false;
                    if (in_e.values.count == 0) return false;
                    for (0..@intCast(in_e.values.count)) |i| {
                        if (!isPlainLiteral(in_e.values.items[i])) return false;
                    }
                    return true;
                },
                else => return false,
            }
        }
    };
    var chk: Check = .{ .t_idx = t_idx, .outer = outer_tables, .key_col = key_col };
    const ok = chk.predOk(node_opt);
    return .{ .ok = ok and chk.reads_t, .only_key = ok and chk.reads_t and chk.only_key };
}

fn cloneReplacingCol(
    lp_arena: *c.arena_t,
    node: *c.LpNode,
    replacement: *c.LpNode,
) !*c.LpNode {
    const cloned: *c.LpNode = c.lp_node_clone(lp_arena, node) orelse return error.OutOfMemory;
    const Ctx = struct {
        lp_arena: *c.arena_t,
        repl: *c.LpNode,
        err: bool = false,
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const nd: *c.LpNode = n;
            if (nd.kind == c.LP_EXPR_COLUMN_REF) {
                const copy: *c.LpNode = c.lp_node_clone(self.lp_arena, self.repl) orelse {
                    self.err = true;
                    return 2;
                };
                nd.* = copy.*;
                return 1;
            }
            return 0;
        }
    };
    var ctx: Ctx = .{ .lp_arena = lp_arena, .repl = replacement };
    var visitor: c.LpVisitor = .{ .user_data = &ctx, .enter = Ctx.enter, .leave = null };
    _ = c.lp_ast_walk(cloned, &visitor);
    if (ctx.err) return error.OutOfMemory;
    return cloned;
}

fn simpleUncorrelatedInTarget(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    sub_opt: ?*c.LpNode,
    outer_tables: []const TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
) !?struct { path: []const u8, col: []const u8 } {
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
    if (nodeContainsSubqueryOrExists(sub.where, true)) return null;
    if (try hasOuterRef(scratch, query, sub_node, outer_tables, tc, guard)) return null;
    return .{ .path = raw_path, .col = stripQuotes(span(e.u.column_ref.column)) };
}

fn checkKeyCompat(
    query: std.mem.Allocator,
    inner_table: TableRef,
    inner_col: *c.LpNode,
    other_path: []const u8,
    other_col: []const u8,
    tc: TableColumns,
) KeyCompat {
    if (inner_table.node.kind != c.LP_FROM_TABLE or inner_table.path.len == 0 or other_path.len == 0) return .{};
    const func = tc.key_compat orelse return .{ .in_filter = true, .direct_copy = true };
    const in_col = stripQuotes(span(inner_col.u.column_ref.column));
    return func(tc.ctx, query, inner_table.path, in_col, other_path, other_col);
}

fn maybeAppendKeyRestrictions(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    lp_arena: *c.arena_t,
    outer_conjuncts: []const *c.LpNode,
    outer_tables: []const TableRef,
    inner_tables: []const TableRef,
    pairs: []const CorrPair,
    inner_where: *std.ArrayList(*c.LpNode),
    tc: TableColumns,
    guard: stack_guard.Guard,
) !void {
    for (pairs) |p| {
        const ot = outer_tables[p.outer_idx];
        if (ot.null_supplied or ot.node.kind != c.LP_FROM_TABLE or ot.path.len == 0) continue;

        const outer_k_name = stripQuotes(span(p.outer_col.u.column_ref.column));
        const compat = checkKeyCompat(query, inner_tables[p.inner_idx], p.inner_col, ot.path, outer_k_name, tc);
        if (!compat.in_filter and !compat.direct_copy) continue;

        var t_preds: std.ArrayList(*c.LpNode) = .empty;
        for (outer_conjuncts) |c_node| {
            const info = conjunctSingleOuterTable(c_node, p.outer_idx, outer_tables, outer_k_name);
            if (!info.ok) continue;
            if (info.only_key and compat.direct_copy) {
                try inner_where.append(scratch, try cloneReplacingCol(lp_arena, c_node, p.inner_col));
            } else if (compat.in_filter) {
                try t_preds.append(scratch, c.lp_node_clone(lp_arena, c_node) orelse return error.OutOfMemory);
            }
        }
        if (t_preds.items.len > 0) {
            const sub_sel: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_STMT_SELECT) orelse return error.OutOfMemory;
            const rc: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_RESULT_COLUMN) orelse return error.OutOfMemory;
            const out_k_clone: *c.LpNode = c.lp_node_clone(lp_arena, p.outer_col) orelse return error.OutOfMemory;
            rc.u.result_column.expr = out_k_clone;
            c.lp_list_push(lp_arena, &sub_sel.u.select.result_columns, rc);
            sub_sel.u.select.from = c.lp_node_clone(lp_arena, ot.node) orelse return error.OutOfMemory;
            sub_sel.u.select.where = try andChain(lp_arena, t_preds.items);

            const in_node: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_IN) orelse return error.OutOfMemory;
            in_node.u.in.expr = c.lp_node_clone(lp_arena, p.inner_col) orelse return error.OutOfMemory;
            in_node.u.in.select = sub_sel;
            try inner_where.append(scratch, in_node);
        }

        // Outer `outer_k IN (SELECT c FROM 'p' [WHERE ...])`: copy onto `inner_col` when key types are semi-compatible.
        for (outer_conjuncts) |c_node| {
            if (c_node.kind == c.LP_EXPR_IN and c_node.u.in.is_not == 0 and c_node.u.in.select != null and c_node.u.in.expr != null) {
                const lhs: *c.LpNode = c_node.u.in.expr;
                if (lhs.kind == c.LP_EXPR_COLUMN_REF and
                    std.ascii.eqlIgnoreCase(stripQuotes(span(lhs.u.column_ref.column)), outer_k_name))
                {
                    const r = resolveColRef(lhs, outer_tables, &.{});
                    if (r == .inner and r.inner == p.outer_idx) {
                        if (try simpleUncorrelatedInTarget(scratch, query, c_node.u.in.select, outer_tables, tc, guard)) |sub_target| {
                            const sub_path = try query.dupe(u8, sub_target.path);
                            if (checkKeyCompat(query, inner_tables[p.inner_idx], p.inner_col, sub_path, sub_target.col, tc).in_filter) {
                                const in_node: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_IN) orelse return error.OutOfMemory;
                                in_node.u.in.expr = c.lp_node_clone(lp_arena, p.inner_col) orelse return error.OutOfMemory;
                                in_node.u.in.select = c.lp_node_clone(lp_arena, c_node.u.in.select) orelse return error.OutOfMemory;
                                try inner_where.append(scratch, in_node);
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
}

fn hasBareStarSelect(sel: *const @FieldType(c.LpNode, "u")) bool {
    const lst = sel.select.result_columns;
    for (0..@intCast(lst.count)) |i| {
        const rc: *c.LpNode = lst.items[i] orelse continue;
        if (rc.kind == c.LP_EXPR_STAR and rc.u.star.table == null) return true;
        if (rc.kind == c.LP_RESULT_COLUMN) {
            const e: *c.LpNode = rc.u.result_column.expr orelse continue;
            if (e.kind == c.LP_EXPR_STAR and e.u.star.table == null) return true;
        }
    }
    return false;
}

fn tryCorrelatedScalarSubquery(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    lp_arena: *c.arena_t,
    sql: []const u8,
    root: *c.LpNode,
    outer_tables: []TableRef,
    tc: TableColumns,
    guard: stack_guard.Guard,
    markers: literals.Markers,
) !?[]const u8 {
    const sel = &root.u.select;

    // Correlated scalar subqueries outside WHERE are refused; uncorrelated ones stay for step 1a.
    var outside: std.ArrayList(*c.LpNode) = .empty;
    try collectSubqueryNodes(scratch, sel.having, &outside);
    for ([_]c.LpNodeList{ sel.result_columns, sel.group_by, sel.order_by }) |lst| {
        for (0..@intCast(lst.count)) |i| try collectSubqueryNodes(scratch, lst.items[i], &outside);
    }
    if (sel.from) |from| try collectSubqueryInJoinOn(scratch, from, &outside);
    for (outside.items) |sq| {
        const sub = sq.u.subquery.select orelse return error.CorrelatedSubqueryNotSupported;
        if (try hasOuterRef(scratch, query, sub, outer_tables, tc, guard)) return error.CorrelatedSubqueryNotSupported;
    }

    if (sel.where == null) return null;
    const outer_conjs = try flattenAnd(scratch, sel.where);

    var target_sq: ?*c.LpNode = null;
    for (outer_conjs) |conj| {
        var sqs: std.ArrayList(*c.LpNode) = .empty;
        try collectSubqueryNodes(scratch, conj, &sqs);
        for (sqs.items) |sq| {
            const sub = sq.u.subquery.select orelse return error.CorrelatedSubqueryNotSupported;
            if (!(try hasOuterRef(scratch, query, sub, outer_tables, tc, guard))) continue;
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
    {
        return error.CorrelatedSubqueryNotSupported;
    }

    const sub_rc: *c.LpNode = sub.result_columns.items[0] orelse return error.CorrelatedSubqueryNotSupported;
    if (sub_rc.kind != c.LP_RESULT_COLUMN) return error.CorrelatedSubqueryNotSupported;
    try validateCorrAggExpr(sub_rc.u.result_column.expr);

    var inner_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(scratch, query, sub.from, tc, &inner_tables, false);

    // No outer refs allowed outside inner WHERE.
    for ([_]c.LpNodeList{ sub.result_columns, sub.group_by, sub.order_by }) |lst| {
        for (0..@intCast(lst.count)) |i| {
            if (try exprHasOuterRef(scratch, query, lst.items[i], inner_tables.items, outer_tables, tc, guard))
                return error.CorrelatedSubqueryNotSupported;
        }
    }
    if (sub.from) |sf| {
        if (try joinOnHasOuterRef(scratch, query, sf, inner_tables.items, outer_tables, tc, guard))
            return error.CorrelatedSubqueryNotSupported;
    }

    const split = try splitInnerWhere(scratch, query, sub.where, inner_tables.items, outer_tables, tc, guard);

    var inner_where_list: std.ArrayList(*c.LpNode) = .empty;
    try inner_where_list.appendSlice(scratch, split.inner_only);
    try maybeAppendKeyRestrictions(
        scratch,
        query,
        lp_arena,
        outer_conjs,
        outer_tables,
        inner_tables.items,
        split.pairs,
        &inner_where_list,
        tc,
        guard,
    );

    var used_names: std.ArrayList([]const u8) = .empty;
    const sub_alias = try freshName(scratch, sql, outer_tables, inner_tables.items, &used_names, "__zpq_sub_", 0);
    const sub_alias_z = try scratch.dupeSentinel(u8, sub_alias, 0);

    // Construct staged GROUP BY SELECT.
    const staged_sel: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_STMT_SELECT) orelse return error.OutOfMemory;
    staged_sel.u.select.from = c.lp_node_clone(lp_arena, sub.from) orelse return error.OutOfMemory;
    staged_sel.u.select.where = try andChain(lp_arena, inner_where_list.items);

    var join_eqs: std.ArrayList(*c.LpNode) = .empty;
    for (split.pairs) |p| {
        const k_name = try freshName(scratch, sql, outer_tables, inner_tables.items, &used_names, "__zpq_k", 0);
        const k_name_z = try scratch.dupeSentinel(u8, k_name, 0);

        const k_rc: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_RESULT_COLUMN) orelse return error.OutOfMemory;
        k_rc.u.result_column.expr = c.lp_node_clone(lp_arena, p.inner_col) orelse return error.OutOfMemory;
        k_rc.u.result_column.alias = k_name_z.ptr;
        c.lp_list_push(lp_arena, &staged_sel.u.select.result_columns, k_rc);
        c.lp_list_push(
            lp_arena,
            &staged_sel.u.select.group_by,
            c.lp_node_clone(lp_arena, p.inner_col) orelse return error.OutOfMemory,
        );

        const o_alias = try ensureOuterTableAlias(
            scratch,
            sql,
            &outer_tables[p.outer_idx],
            outer_tables,
            inner_tables.items,
            &used_names,
            root,
        );
        const o_alias_z = try scratch.dupeSentinel(u8, o_alias, 0);

        const lhs: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
        lhs.u.column_ref.table = sub_alias_z.ptr;
        lhs.u.column_ref.column = k_name_z.ptr;

        const rhs: *c.LpNode = c.lp_node_clone(lp_arena, p.outer_col) orelse return error.OutOfMemory;
        rhs.u.column_ref.table = o_alias_z.ptr;

        const eq: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
        eq.u.binary.op = c.LP_OP_EQ;
        eq.u.binary.left = lhs;
        eq.u.binary.right = rhs;
        try join_eqs.append(scratch, eq);
    }

    const v_name = try freshFixedName(scratch, sql, outer_tables, inner_tables.items, &used_names, "__zpq_v");
    const v_name_z = try scratch.dupeSentinel(u8, v_name, 0);
    const v_rc: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_RESULT_COLUMN) orelse return error.OutOfMemory;
    v_rc.u.result_column.expr = c.lp_node_clone(lp_arena, sub_rc.u.result_column.expr) orelse return error.OutOfMemory;
    v_rc.u.result_column.alias = v_name_z.ptr;
    c.lp_list_push(lp_arena, &staged_sel.u.select.result_columns, v_rc);

    const stage_c = c.lp_ast_to_sql(staged_sel, lp_arena) orelse return error.UnparseError;
    const stage_sql = try restoreMarkers(scratch, std.mem.span(stage_c), markers);

    // Replace `sq` with `sub_alias.v_name`, add `CROSS JOIN sub_alias`, prepend key equalities FIRST in WHERE.
    sq.* = std.mem.zeroes(c.LpNode);
    sq.kind = c.LP_EXPR_COLUMN_REF;
    sq.u.column_ref.table = sub_alias_z.ptr;
    sq.u.column_ref.column = v_name_z.ptr;

    const staged_from: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_FROM_TABLE) orelse return error.OutOfMemory;
    staged_from.u.from_table.name = sub_alias_z.ptr;

    const jc: *c.LpNode = c.lp_node_alloc(lp_arena, c.LP_JOIN_CLAUSE) orelse return error.OutOfMemory;
    jc.u.join.join_type = c.LP_JOIN_CROSS;
    jc.u.join.left = sel.from;
    jc.u.join.right = staged_from;
    sel.from = jc;

    var new_where_terms: std.ArrayList(*c.LpNode) = .empty;
    try new_where_terms.appendSlice(scratch, join_eqs.items);
    if (sel.where) |w| try new_where_terms.append(scratch, w);
    sel.where = try andChain(lp_arena, new_where_terms.items);

    const out_c = c.lp_ast_to_sql(root, lp_arena) orelse return error.UnparseError;
    const outer_sql = try restoreMarkers(scratch, std.mem.span(out_c), markers);
    return try std.fmt.allocPrint(query, "WITH {s} AS ({s}) {s}", .{ sub_alias, stage_sql, outer_sql });
}

/// Strip surrounding quotes and unescape `""` -> `"` on parsed aliases so `lp_ast_to_sql` does not double-quote them.
fn unquoteAliases(root: *c.LpNode, arena: *c.arena_t) error{OutOfMemory}!void {
    const Visit = struct {
        arena: *c.arena_t,
        failed: bool = false,

        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const alias: *[*c]u8 = switch (node.*.kind) {
                c.LP_RESULT_COLUMN => &node.*.u.result_column.alias,
                c.LP_FROM_SUBQUERY => &node.*.u.from_subquery.alias,
                c.LP_FROM_TABLE => &node.*.u.from_table.alias,
                else => return 0,
            };
            if (alias.* == null) return 0;
            const raw = std.mem.span(alias.*);
            if (raw.len < 2 or raw[0] != '"' or raw[raw.len - 1] != '"') return 0;
            const out: [*]u8 = @ptrCast(c.arena_alloc(self.arena, raw.len - 1) orelse {
                self.failed = true;
                return 2;
            });
            var n: usize = 0;
            var i: usize = 1;
            while (i < raw.len - 1) : (i += 1) {
                if (raw[i] == '"' and i + 2 < raw.len and raw[i + 1] == '"') i += 1;
                out[n] = raw[i];
                n += 1;
            }
            out[n] = 0;
            alias.* = out;
            return 0;
        }
    };
    var state: Visit = .{ .arena = arena };
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    if (state.failed) return error.OutOfMemory;
}

/// Inspect `sql` and rewrite one supported subquery into a `WITH` derived table, or return `null` when none matches.
/// All returned memory lives in `query`; `scratch` and the parser's C arena are never returned or leaked to callbacks.
pub fn step(
    scratch: std.mem.Allocator,
    query: std.mem.Allocator,
    sql: []const u8,
    admit: sql_parser.Admit,
    tc: TableColumns,
) anyerror!?[]const u8 {
    if (!mayHaveSubquery(sql)) return null;

    const clean = try sql_parser.stripComments(scratch, sql);
    var report: literals.Report = .{};
    const folded = try literals.rewrite(scratch, clean, &report);
    const z = try scratch.dupeSentinel(u8, folded, 0);

    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);

    var error_msg: [*c]const u8 = null;
    const stmts = try sql_parser.parseAll(z, lp_arena, &error_msg, admit);
    if (stmts == null or stmts.*.count != 1) return null;
    const root: *c.LpNode = stmts.*.items[0] orelse return null;
    if (root.kind != c.LP_STMT_SELECT) return null;
    try unquoteAliases(root, lp_arena);

    var outer_tables: std.ArrayList(TableRef) = .empty;
    try collectFromTables(scratch, query, root.u.select.from, tc, &outer_tables, false);
    const guard = stack_guard.Guard.start();

    return try tryCorrelatedScalarSubquery(
        scratch,
        query,
        lp_arena,
        clean,
        root,
        outer_tables.items,
        tc,
        guard,
        report.markers,
    );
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
