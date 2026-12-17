//! A join of any shape, planned for the hash join: each table's own query, the keys between them, and the query that
//! reads the joined rows. `sql_join.plan` is asked first and keeps every join it takes.

const std = @import("std");
const c = @import("liteparser_c");
const join = @import("sql_join.zig");
const sql_parser = @import("sql_parser.zig");
const expr_parser = @import("parser.zig");
const expr_eval = @import("eval.zig");
const syntax = @import("syntax.zig");
const literals = @import("sql_literals.zig");
const sql_columns = @import("sql_columns.zig");
const sql_names = @import("sql_names.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const schema_tree = @import("../parquet/schema_tree.zig");
const decimal = @import("../parquet/decimal.zig");
const filter_eval = @import("../filter/eval.zig");
const hash_join = @import("../join/hash_join.zig");
const span = join.span;

pub const Residual = struct {
    refs: []const Ref,
    names: []const []const u8,
    predicate: syntax.Predicate,
};

/// One table of the FROM: the columns the join reads of it, computed key expressions, and its own conditions.
pub const Input = struct {
    path: []const u8,
    columns: []const []const u8,
    extra: []const ExtraCol = &.{},
    where: ?[]const u8,
    left_join: bool = false,
    null_supplied: bool = false,
    deps: u64 = 0,
    left_residual: ?Residual = null,
};

pub const ExtraCol = struct {
    expr_sql: []const u8,
    alias: []const u8,
    display: []const u8 = "",
    /// Value this expression evaluates to when all columns of its table are NULL (null = SQL NULL).
    empty_fill: ?filter_eval.Batch.Column = null,
};

/// A column: its table, and its place among that table's `Input.columns` (or `Input.extra` when `extra`).
pub const Ref = struct { table: usize, at: usize, extra: bool = false };
pub const Edge = struct { left: Ref, right: Ref, is_left: bool = false };
pub const Output = struct { ref: Ref, name: []const u8 };

pub const Plan = struct {
    inputs: []const Input,
    edges: []const Edge,
    /// The joined rows' columns, in the order of the leaves `reader` binds to.
    outputs: []const Output,
    /// The query over the joined rows, with the conditions that read more than one table.
    reader: sql_parser.ParsedQuery,
    markers: literals.Markers,

    /// Table `t`'s own query.
    pub fn query(p: *const Plan, a: std.mem.Allocator, t: usize) !sql_parser.ParsedQuery {
        return p.queryFiltered(a, t, false);
    }

    /// Empty 0-row variant of table `t`'s query, preserving column schemas without evaluating fallible expressions.
    pub fn queryEmpty(p: *const Plan, a: std.mem.Allocator, t: usize) !sql_parser.ParsedQuery {
        return p.queryFiltered(a, t, true);
    }

    fn queryFiltered(p: *const Plan, a: std.mem.Allocator, t: usize, empty_only: bool) !sql_parser.ParsedQuery {
        const in = p.inputs[t];
        var text: std.ArrayList(u8) = .empty;
        var count: usize = 0;
        for (in.columns) |name| {
            try text.appendSlice(a, if (count == 0) "SELECT " else ", ");
            try sql_columns.quoted(a, &text, name);
            count += 1;
        }
        for (in.extra) |ex| {
            try text.appendSlice(a, if (count == 0) "SELECT " else ", ");
            try text.print(a, "({s}) AS ", .{ex.expr_sql});
            try sql_columns.quoted(a, &text, ex.alias);
            count += 1;
        }
        if (count == 0) try text.appendSlice(a, "SELECT 1");
        try text.print(a, " FROM '{s}'", .{in.path});
        if (empty_only) {
            try text.appendSlice(a, " WHERE FALSE");
        } else if (in.where) |w| {
            try text.print(a, " WHERE {s}", .{w});
        }
        return sql_parser.parsePiece(a, text.items, if (empty_only) .{} else p.markers);
    }
};

/// The columns read of each table, and which of them the joined rows carry, by the name each goes by there.
const Columns = struct {
    a: std.mem.Allocator,
    sql: []const u8,
    sides: join.Sides,
    of: []std.ArrayList([]const u8),
    extra: []std.ArrayList(ExtraCol),
    outputs: std.ArrayList(Output) = .empty,
    /// References that name their column by another name than the query does.
    renamed: std.ArrayList(*c.LpNode) = .empty,

    fn add(self: *Columns, table: usize, ref: *c.LpNode) !Ref {
        const name = try self.a.dupe(u8, span(ref.u.column_ref.column));
        return .{ .table = table, .at = try join.addName(self.a, &self.of[table], name) };
    }

    fn addExpr(
        self: *Columns,
        table: usize,
        expr_sql: []const u8,
        display: []const u8,
        empty_fill: ?filter_eval.Batch.Column,
    ) !Ref {
        for (self.extra[table].items, 0..) |*ex, i| {
            if (std.mem.eql(u8, ex.expr_sql, expr_sql)) {
                if (ex.empty_fill == null and empty_fill != null) ex.empty_fill = empty_fill;
                return .{ .table = table, .at = i, .extra = true };
            }
        }
        var name: std.ArrayList(u8) = .empty;
        try name.print(self.a, "__zpq_k{d}", .{self.extra[table].items.len});
        while (true) : (try name.append(self.a, '_')) {
            const used = self.sides.t.has(self.sides.t.ctx, table, name.items) or for (self.of[table].items) |col| {
                if (std.ascii.eqlIgnoreCase(col, name.items)) break true;
            } else for (self.extra[table].items) |ex| {
                if (std.ascii.eqlIgnoreCase(ex.alias, name.items)) break true;
            } else false;
            if (!used) break;
        }
        const at = self.extra[table].items.len;
        try self.extra[table].append(self.a, .{
            .expr_sql = expr_sql,
            .alias = name.items,
            .display = display,
            .empty_fill = empty_fill,
        });
        return .{ .table = table, .at = at, .extra = true };
    }

    /// Makes `ref` read the joined rows. A name no table has stays as it is: a SELECT alias, or the reader's error.
    fn publish(self: *Columns, ref: *c.LpNode) !void {
        const table = try self.sides.at(ref) orelse return;
        const own = try self.add(table, ref);
        const name = self.of[table].items[own.at];
        const out = for (self.outputs.items) |o| {
            if (std.meta.eql(o.ref, own)) break o;
        } else blk: {
            // Two tables' columns of one name: the second goes by a name the query spells nowhere.
            var taken: std.ArrayList([]const u8) = .empty;
            for (self.outputs.items) |o| try taken.append(self.a, o.name);
            const shared = for (taken.items) |t| {
                if (std.ascii.eqlIgnoreCase(t, name)) break true;
            } else false;
            const o: Output = .{
                .ref = own,
                .name = if (shared) try join.publishedName(self.a, self.sql, self.sides.t, taken.items, self.sides.aliases[table], name) else name,
            };
            try self.outputs.append(self.a, o);
            break :blk o;
        };
        ref.u.column_ref.table = null;
        if (std.mem.eql(u8, out.name, span(ref.u.column_ref.column))) return;
        ref.u.column_ref.column = (try self.a.dupeSentinel(u8, out.name, 0)).ptr;
        ref.u.column_ref.quoted &= ~@as(@TypeOf(ref.u.column_ref.quoted), c.LP_QUOTED_COLUMN);
        try self.renamed.append(self.a, ref);
    }
};

/// `sql` is the folded text, `rows_table` the name the reader's FROM gives the joined rows. The plan's text is `a`'s.
pub fn plan(a: std.mem.Allocator, sql: [:0]const u8, markers: literals.Markers, t: join.Tables, rows_table: []const u8) !Plan {
    return planWithMetas(a, sql, markers, t, null, rows_table);
}

pub fn planWithMetas(
    a: std.mem.Allocator,
    sql: [:0]const u8,
    markers: literals.Markers,
    t: join.Tables,
    metas: ?[]const *const schema.FileMetaData,
    rows_table: []const u8,
) !Plan {
    const p = try join.parse(sql);
    defer p.deinit();
    try join.refuseNested(p.root);
    const using = try usingKey(p.root);
    if (try join.count(p.root, isSelect) > 1) return error.UnsupportedJoin;
    try join.lowerUsing(a, p.root, t);
    const sel = &p.root.u.select;
    const from = sel.from orelse return error.UnsupportedJoin;
    if (from.*.kind != c.LP_JOIN_CLAUSE) return error.UnsupportedJoin;
    var nodes: std.ArrayList(*c.LpNode) = .empty;
    var conjuncts: std.ArrayList(*c.LpNode) = .empty;
    var nulls: std.ArrayList(join.NullSide) = .empty;
    try join.flattenFrom(from, &nodes, &conjuncts, &nulls, a);
    if (nodes.items.len != t.paths.len) return error.UnsupportedJoin;
    for (nulls.items) |ns| if (ns.table == 0) return error.UnsupportedJoin;
    try join.flatten(sel.where, &conjuncts, a);

    const n = nodes.items.len;
    const aliases = try a.alloc([]const u8, n);
    const all = try a.alloc(usize, n);
    for (nodes.items, aliases, all, 0..) |node, *al, *slot, i| {
        // `Sides.at` knows a reference written here by this very string.
        const from_table = join.fromTable(node).?;
        al.* = from_table.alias orelse try a.dupeSentinel(u8, from_table.name(), 0);
        slot.* = i;
    }
    const sides: join.Sides = .{ .t = t, .tables = all, .aliases = aliases };
    try expandStars(a, sel, sides, using);
    try nameItems(a, sel, sql_parser.selectAsWritten(sql, markers));
    var all_conds: std.ArrayList(*c.LpNode) = .empty;
    try all_conds.appendSlice(a, conjuncts.items);
    for (nulls.items) |ns| try all_conds.appendSlice(a, ns.on.items);
    try refuseMisuse(a, p.root, all_conds.items, sides);
    if (try join.hoistOrs(a, p, sides, conjuncts.items)) |rewritten| conjuncts = rewritten;

    const left_join = try a.alloc(bool, n);
    @memset(left_join, false);
    const null_supplied = try a.alloc(bool, n);
    @memset(null_supplied, false);
    for (nulls.items) |ns| {
        left_join[ns.table] = true;
        null_supplied[ns.table] = true;
    }

    var cols: Columns = .{
        .a = a,
        .sql = sql,
        .sides = sides,
        .of = try a.alloc(std.ArrayList([]const u8), n),
        .extra = try a.alloc(std.ArrayList(ExtraCol), n),
    };
    @memset(cols.of, .empty);
    @memset(cols.extra, .empty);
    const wheres = try a.alloc(std.ArrayList(*c.LpNode), n);
    @memset(wheres, .empty);
    const deps = try a.alloc(u64, n);
    @memset(deps, 0);
    const left_residuals = try a.alloc(?Residual, n);
    @memset(left_residuals, null);
    var edges: std.ArrayList(Edge) = .empty;
    var across: std.ArrayList(*c.LpNode) = .empty;

    const parent = try a.alloc(usize, n);
    for (parent, 0..) |*slot, i| slot.* = i;
    var deferred: std.ArrayList(*c.LpNode) = .empty;
    for (conjuncts.items) |node| {
        const refs = try join.columnRefs(node, a);
        for (refs) |ref| if (try sides.at(ref) == null) return error.UnsupportedJoin;
        const reads = try sides.reads(node, a);
        if (@popCount(reads) == 1) {
            const tbl = @ctz(reads);
            if (!null_supplied[tbl]) {
                for (refs) |ref| ref.u.column_ref.table = null;
                try wheres[tbl].append(a, node);
                continue;
            }
            try across.append(a, node);
            continue;
        }
        if (try join.keyEquality(sides, node)) |eq| if (sides.keyable(eq.l, eq.l_ref, eq.x, eq.x_ref)) {
            if (!left_join[@max(eq.l, eq.x)]) {
                try edges.append(a, .{ .left = try cols.add(eq.l, eq.l_ref), .right = try cols.add(eq.x, eq.x_ref) });
                ufUnite(parent, eq.l, eq.x);
                continue;
            }
        };
        try deferred.append(a, node);
    }
    for (nulls.items) |ns| {
        const r = ns.table;
        var ns_deferred: std.ArrayList(*c.LpNode) = .empty;
        var ns_res: std.ArrayList(*c.LpNode) = .empty;
        for (ns.on.items) |node| {
            const refs = try join.columnRefs(node, a);
            for (refs) |ref| {
                const tbl = try sides.at(ref) orelse return error.UnsupportedJoin;
                if (tbl > r) return error.UnsupportedJoin;
            }
            const reads = try sides.reads(node, a);
            if (@popCount(reads) == 1 and @ctz(reads) == r) {
                for (refs) |ref| ref.u.column_ref.table = null;
                try wheres[r].append(a, node);
                continue;
            }
            if (try join.keyEquality(sides, node)) |eq| if (sides.keyable(eq.l, eq.l_ref, eq.x, eq.x_ref)) {
                if (eq.l == r or eq.x == r) {
                    const other = if (eq.l == r) eq.x else eq.l;
                    deps[r] |= @as(u64, 1) << @intCast(other);
                    try edges.append(a, .{ .left = try cols.add(eq.l, eq.l_ref), .right = try cols.add(eq.x, eq.x_ref), .is_left = true });
                    ufUnite(parent, eq.l, eq.x);
                    continue;
                }
            };
            try ns_deferred.append(a, node);
        }
        for (ns_deferred.items) |node| {
            if (try exprKeyEquality(a, sides, node)) |eq| if (eq.lt == r or eq.rt == r) {
                if (ufFind(parent, eq.lt) != ufFind(parent, eq.rt)) {
                    const l_fill = try probeExprKey(a, p, sides, metas, markers, null_supplied, eq.lt, eq.l_node);
                    const r_fill = try probeExprKey(a, p, sides, metas, markers, null_supplied, eq.rt, eq.r_node);
                    if (l_fill != .err and r_fill != .err) {
                        const other = if (eq.lt == r) eq.rt else eq.lt;
                        deps[r] |= @as(u64, 1) << @intCast(other);
                        const l_ref = try exprOperandWithFill(a, p, &cols, eq.lt, eq.l_node, l_fill.fill());
                        const r_ref = try exprOperandWithFill(a, p, &cols, eq.rt, eq.r_node, r_fill.fill());
                        try edges.append(a, .{ .left = l_ref, .right = r_ref, .is_left = true });
                        ufUnite(parent, eq.lt, eq.rt);
                        continue;
                    }
                }
            };
            try ns_res.append(a, node);
        }
        if (ns_res.items.len > 0) {
            left_residuals[r] = try buildResidual(a, p, sides, &cols, t.paths[r], ns_res.items, markers);
            for (left_residuals[r].?.refs) |ref| if (ref.table != r) {
                deps[r] |= @as(u64, 1) << @intCast(ref.table);
            };
        }
        if (deps[r] == 0) deps[r] = 1;
    }
    for (deferred.items) |node| {
        if (try exprKeyEquality(a, sides, node)) |eq| if (!left_join[@max(eq.lt, eq.rt)] and ufFind(parent, eq.lt) != ufFind(parent, eq.rt)) {
            const l_fill = try probeExprKey(a, p, sides, metas, markers, null_supplied, eq.lt, eq.l_node);
            const r_fill = try probeExprKey(a, p, sides, metas, markers, null_supplied, eq.rt, eq.r_node);
            if (l_fill != .err and r_fill != .err) {
                const l_ref = try exprOperandWithFill(a, p, &cols, eq.lt, eq.l_node, l_fill.fill());
                const r_ref = try exprOperandWithFill(a, p, &cols, eq.rt, eq.r_node, r_fill.fill());
                try edges.append(a, .{ .left = l_ref, .right = r_ref });
                ufUnite(parent, eq.lt, eq.rt);
                continue;
            }
        };
        try across.append(a, node);
    }
    for (edges.items) |e| if (!e.is_left) {
        if (left_join[e.left.table] and !left_join[e.right.table]) deps[e.right.table] |= @as(u64, 1) << @intCast(e.left.table);
        if (left_join[e.right.table] and !left_join[e.left.table]) deps[e.left.table] |= @as(u64, 1) << @intCast(e.right.table);
    };

    // The reader: the query with the joined rows for its FROM. A selected column keeps the name the query gave it.
    const named = try a.alloc(?[:0]const u8, @intCast(sel.result_columns.count));
    for (named, 0..) |*nm, i| {
        const rc = sel.result_columns.items[i];
        if (rc.*.kind != c.LP_RESULT_COLUMN or rc.*.u.result_column.expr == null) return error.UnsupportedJoin;
        const e = rc.*.u.result_column.expr;
        const bare = rc.*.u.result_column.alias == null and e.*.kind == c.LP_EXPR_COLUMN_REF;
        nm.* = if (bare) try a.dupeSentinel(u8, span(e.*.u.column_ref.column), 0) else null;
    }
    const order_columns = try join.orderColumns(a, p.root);
    for (try join.columnRefs(p.root, a)) |ref| try cols.publish(ref);
    for (across.items) |node| for (try join.columnRefs(node, a)) |ref| try cols.publish(ref);
    for (named, 0..) |nm, i| {
        const rc = sel.result_columns.items[i];
        const e: *c.LpNode = rc.*.u.result_column.expr;
        if (nm) |name| {
            if (!std.mem.eql(u8, span(e.u.column_ref.column), name)) rc.*.u.result_column.alias = @constCast(name.ptr);
        } else if (rc.*.u.result_column.alias == null) {
            // Named by its text, which would hold a name the query never wrote.
            for (try join.columnRefs(e, a)) |ref|
                if (std.mem.indexOfScalar(*c.LpNode, cols.renamed.items, ref) != null) return error.JoinColumnNeedsAlias;
        }
    }
    try join.keepOrderColumns(a, p.root, order_columns, rows_table);
    for (0..n) |i| if (cols.of[i].items.len == 0 and cols.extra[i].items.len == 0 and wheres[i].items.len != 0) {
        if (try firstWhereCol(a, wheres[i].items)) |wcol| {
            _ = try join.addName(a, &cols.of[i], wcol);
        } else if (sides.t.columns) |columns_fn| if (try columns_fn(sides.t.ctx, a, i)) |tcols| if (tcols.len > 0) {
            _ = try join.addName(a, &cols.of[i], tcols[0]);
        };
    };
    if (cols.outputs.items.len == 0) {
        // Rows that are only counted still need a column to be.
        const out = try fallbackOutput(a, sides, &cols, edges.items);
        try cols.outputs.append(a, out);
    }
    const rows_from = nodes.items[0];
    rows_from.u.from_table.name = (try a.dupeSentinel(u8, rows_table, 0)).ptr;
    rows_from.u.from_table.alias = null;
    rows_from.u.from_table.single_quoted = 1;
    sel.from = rows_from;
    sel.where = try join.andOf(a, across.items);

    const inputs = try a.alloc(Input, n);
    for (inputs, 0..) |*in, i| in.* = .{
        .path = t.paths[i],
        .columns = cols.of[i].items,
        .extra = cols.extra[i].items,
        .where = if (try join.andOf(a, wheres[i].items)) |w| try join.toSql(a, p, w) else null,
        .left_join = left_join[i],
        .null_supplied = null_supplied[i],
        .deps = deps[i],
        .left_residual = left_residuals[i],
    };
    return .{
        .inputs = inputs,
        .edges = edges.items,
        .outputs = cols.outputs.items,
        .reader = try sql_parser.parsePiece(a, try join.toSql(a, p, p.root), markers),
        .markers = markers,
    };
}

/// Refuses what the reader would answer from a UUID's, a fixed-length binary's or an INTERVAL's stored bytes and SQL
/// wouldn't (`join.Carried`).
fn refuseMisuse(a: std.mem.Allocator, root: *c.LpNode, conditions: []const *c.LpNode, sides: join.Sides) !void {
    const carried = sides.t.carried orelse return;
    if (c.lp_fix_parents(root) != 0) return error.OutOfMemory;
    const kinds: Kinds = .{ .a = a, .sides = sides, .items = root.u.select.result_columns, .carried = carried };
    for (try join.columnRefs(root, a)) |ref| try kinds.check(ref);
    // `columnRefs` leaves out a term that only names a select item.
    const sel = &root.u.select;
    for (nodesOf(sel.order_by)) |term| try kinds.checkTerm(term.*.u.order_term.expr);
    for (nodesOf(sel.group_by)) |key| try kinds.checkTerm(key);
    // An item is a key of every grouping that shows it, `GROUP BY ALL` included.
    if (sel.distinct != 0 or sel.group_by.count != 0) for (kinds.list()) |rc| try kinds.grouped(rc);
    for (conditions) |node| {
        // A USING's equality is in no tree yet.
        if (c.lp_fix_parents(node) != 0) return error.OutOfMemory;
        for (try join.columnRefs(node, a)) |ref| try kinds.check(ref);
    }
}

/// The parser gives an empty list no items to point at.
fn nodesOf(list: anytype) []const [*c]c.LpNode {
    return if (list.count == 0) &.{} else list.items[0..@intCast(list.count)];
}

const Kinds = struct {
    a: std.mem.Allocator,
    sides: join.Sides,
    items: @FieldType(@FieldType(@FieldType(c.LpNode, "u"), "select"), "result_columns"),
    carried: *const fn (ctx: *const anyopaque, table: usize, name: []const u8) join.Carried,

    fn list(k: Kinds) []const [*c]c.LpNode {
        return nodesOf(k.items);
    }

    fn refuse(k: Kinds, kind: join.Carried, name: []const u8) error{ JoinIntervalUse, JoinBytesUse, OutOfMemory } {
        if (k.sides.t.misused) |to| to.* = try k.a.dupe(u8, name);
        return if (kind == .interval) error.JoinIntervalUse else error.JoinBytesUse;
    }

    /// What a table's column holds. Names that are no one table's are the plan's to refuse.
    fn column(k: Kinds, ref: *c.LpNode) join.Carried {
        const table = (k.sides.at(ref) catch return .value) orelse return .value;
        return k.carried(k.sides.t.ctx, table, span(ref.u.column_ref.column));
    }

    /// What an expression gives: a column's kind, through an aggregate that gives back one of its values.
    fn of(k: Kinds, expr: *c.LpNode) join.Carried {
        var e = expr;
        while (e.kind == c.LP_EXPR_FUNCTION and picks(e) and e.u.function.args.count != 0) e = e.u.function.args.items[0];
        return if (e.kind == c.LP_EXPR_COLUMN_REF) k.column(e) else .value;
    }

    fn check(k: Kinds, ref: *c.LpNode) !void {
        const name = span(ref.u.column_ref.column);
        const kind = blk: {
            // A bare name may be a select item's.
            if (ref.u.column_ref.table == null) for (k.list()) |rc| {
                const alias = rc.*.u.result_column.alias;
                if (alias != null and std.ascii.eqlIgnoreCase(span(alias), name)) {
                    const item = k.of(rc.*.u.result_column.expr orelse continue);
                    if (item != .value) break :blk item;
                }
            };
            break :blk k.column(ref);
        };
        if (kind == .value) return;
        var at = ref;
        while (kind != .interval and !k.sides.t.stage) {
            const up: *c.LpNode = at.parent orelse break;
            if (up.kind != c.LP_EXPR_FUNCTION or !picks(up)) break;
            at = up;
        }
        const up: *c.LpNode = at.parent orelse return k.refuse(kind, name);
        const fine = switch (up.kind) {
            c.LP_RESULT_COLUMN => !k.sides.t.stage,
            c.LP_EXPR_FUNCTION => std.ascii.eqlIgnoreCase(span(up.u.function.name), "count") and (kind != .interval or up.u.function.distinct == 0),
            c.LP_EXPR_BINARY_OP => switch (up.u.binary.op) {
                c.LP_OP_IS, c.LP_OP_ISNOT => up.u.binary.right.*.kind == c.LP_EXPR_LITERAL_NULL or k.compare(kind, &.{ up.u.binary.left, up.u.binary.right }),
                c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => k.compare(kind, &.{ up.u.binary.left, up.u.binary.right }),
                else => false,
            },
            c.LP_EXPR_IN => up.u.in.select == null and k.compare(kind, &.{up.u.in.expr}) and
                k.compare(kind, nodesOf(up.u.in.values)),
            c.LP_EXPR_BETWEEN => k.compare(kind, &.{ up.u.between.expr, up.u.between.low, up.u.between.high }),
            c.LP_ORDER_TERM, c.LP_STMT_SELECT => kind != .interval,
            else => false,
        };
        if (!fine) return k.refuse(kind, name);
    }

    /// Whether `kind` compares with each of `nodes`: one of its own kind, or a literal.
    fn compare(k: Kinds, kind: join.Carried, nodes: []const [*c]c.LpNode) bool {
        if (kind == .interval) return false;
        for (nodes) |node| switch (node.*.kind) {
            c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_BLOB, c.LP_EXPR_LITERAL_NULL => {},
            else => if (k.of(node) != kind) return false,
        };
        return true;
    }

    /// An ORDER BY or GROUP BY term that takes a select item by its name or its place.
    fn checkTerm(k: Kinds, term: *c.LpNode) !void {
        switch (term.kind) {
            c.LP_EXPR_COLUMN_REF => {
                const name = span(term.u.column_ref.column);
                if (term.u.column_ref.table == null) for (k.list()) |rc| {
                    const alias = rc.*.u.result_column.alias;
                    if (alias != null and std.ascii.eqlIgnoreCase(span(alias), name)) try k.grouped(rc);
                };
            },
            c.LP_EXPR_LITERAL_INT => {
                const place = std.fmt.parseInt(usize, span(term.u.literal.value), 10) catch return;
                if (place >= 1 and place <= k.list().len) try k.grouped(k.list()[place - 1]);
            },
            else => {},
        }
    }

    /// No INTERVAL is sorted or told apart from another.
    fn grouped(k: Kinds, rc: *c.LpNode) !void {
        var e: *c.LpNode = rc.u.result_column.expr orelse return;
        if (k.of(e) != .interval) return;
        while (e.kind == c.LP_EXPR_FUNCTION) e = e.u.function.args.items[0];
        return k.refuse(.interval, span(e.u.column_ref.column));
    }

    /// Whether an aggregate gives back one of its first argument's values.
    fn picks(f: *c.LpNode) bool {
        for ([_][]const u8{ "min", "max", "first", "last", "any_value", "arg_min", "arg_max", "min_by", "max_by", "mode" }) |name|
            if (std.ascii.eqlIgnoreCase(span(f.u.function.name), name)) return true;
        return false;
    }
};

/// The column a join's USING names, which `lowerUsing` takes out of the query: it reads one.
fn usingKey(root: *c.LpNode) !?[]const u8 {
    const from = root.u.select.from orelse return null;
    if (from.*.kind != c.LP_JOIN_CLAUSE or from.*.u.join.using_columns.count != 1) return null;
    const key = from.*.u.join.using_columns.items[0] orelse return null;
    return if (key.*.kind == c.LP_EXPR_COLUMN_REF) span(key.*.u.column_ref.column) else null;
}

/// The `*` or `t.*` a select item is.
fn starOf(rc: *c.LpNode) ?*c.LpNode {
    const n: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse return null else rc;
    return if (n.kind == c.LP_EXPR_STAR) n else null;
}

/// Gives `item`, the column `name`, that name among `names`, or the first of `name_1`, `name_2`, ... that none has, as
/// DuckDB writes it to a file.
fn freeName(a: std.mem.Allocator, names: *std.ArrayList([]const u8), item: *c.LpNode, name: []const u8) !void {
    var unused = name;
    var n: usize = 0;
    while (for (names.items) |other| {
        if (std.ascii.eqlIgnoreCase(other, unused)) break true;
    } else false) {
        n += 1;
        unused = try std.fmt.allocPrint(a, "{s}_{d}", .{ name, n });
    }
    if (n != 0) item.u.result_column.alias = (try a.dupeSentinel(u8, unused, 0)).ptr;
    try names.append(a, unused);
}

/// Names each computed item of a query for rows that has no alias as DuckDB does, by its text: `as_written` says that
/// the tree still holds it. An aggregate query's items are named by the reader.
fn nameItems(a: std.mem.Allocator, sel: anytype, as_written: bool) !void {
    if (sel.group_by.count != 0 or sel.having != null or sel.distinct != 0) return;
    const items = sel.result_columns.items[0..@intCast(sel.result_columns.count)];
    for (items) |rc| if ((try sql_parser.analyzeExpr(rc)).has_agg) return;
    for (items) |rc| {
        if (rc.*.kind != c.LP_RESULT_COLUMN or rc.*.u.result_column.alias != null) continue;
        const e: *c.LpNode = rc.*.u.result_column.expr orelse continue;
        if (e.kind == c.LP_EXPR_COLUMN_REF) continue;
        if (!as_written) return error.JoinColumnNeedsAlias;
        const name = sql_names.ofJoin(a, e) catch |err| return if (err == error.OutOfMemory) err else error.JoinColumnNeedsAlias;
        rc.*.u.result_column.alias = (try a.dupeSentinel(u8, name, 0)).ptr;
    }
}

/// Writes each star of the select list out as its columns, table by table. A bare `*` shows `using` once.
fn expandStars(a: std.mem.Allocator, sel: anytype, sides: join.Sides, using: ?[]const u8) !void {
    const written = sel.result_columns.items[0..@intCast(sel.result_columns.count)];
    for (written) |rc| {
        if (starOf(rc) != null) break;
    } else return;
    const columns = sides.t.columns orelse return error.UnsupportedJoin;
    var items: std.ArrayList([*c]c.LpNode) = .empty;
    var names: std.ArrayList([]const u8) = .empty;
    for (written) |rc| {
        const star = starOf(rc) orelse {
            try items.append(a, rc);
            const item = &rc.*.u.result_column;
            if (item.alias != null)
                try names.append(a, span(item.alias))
            else if (item.expr.*.kind == c.LP_EXPR_COLUMN_REF)
                try freeName(a, &names, rc, span(item.expr.*.u.column_ref.column));
            continue;
        };
        const only: ?[]const u8 = if (star.u.star.table != null) span(star.u.star.table) else null;
        var shown = false;
        for (sides.aliases, 0..) |alias, table| {
            if (only) |name| if (!std.ascii.eqlIgnoreCase(alias, name)) continue;
            shown = true;
            for (try columns(sides.t.ctx, a, table) orelse return error.UnsupportedJoin) |name| {
                if (only == null and table != 0) if (using) |key| if (std.ascii.eqlIgnoreCase(key, name)) continue;
                const ref = try join.create(a, c.LP_EXPR_COLUMN_REF);
                ref.u.column_ref.column = (try a.dupeSentinel(u8, name, 0)).ptr;
                ref.u.column_ref.table = @constCast(alias.ptr);
                const item = try join.create(a, c.LP_RESULT_COLUMN);
                item.u.result_column.expr = ref;
                try freeName(a, &names, item, name);
                try items.append(a, item);
            }
        }
        if (!shown) return error.UnsupportedJoin;
    }
    sel.result_columns = .{ .items = items.items.ptr, .count = @intCast(items.items.len), .capacity = @intCast(items.items.len) };
}

/// `sql_join.Tables.columns`, from the footers.
pub fn columnsOf(raw: *const anyopaque, a: std.mem.Allocator, table: usize) std.mem.Allocator.Error!?[]const []const u8 {
    const owners: *const sql_parser.Owners = @ptrCast(@alignCast(raw));
    const fields = owners.metas[table].schema.items[1..];
    const names = try a.alloc([]const u8, fields.len);
    for (fields, names) |f, *name| {
        if ((f.num_children orelse 0) > 0 or f.repetition_type == .REPEATED) return null;
        name.* = f.name;
    }
    return names;
}

/// `sql_join.Tables.carried`, from the footers.
pub fn carriedOf(raw: *const anyopaque, table: usize, name: []const u8) join.Carried {
    const owners: *const sql_parser.Owners = @ptrCast(@alignCast(raw));
    return carriedAs(owners.elem(table, name) orelse return .value);
}

pub fn carriedAs(elem: schema.SchemaElement) join.Carried {
    if (elem.type != .FIXED_LEN_BYTE_ARRAY or schema.isFloat16(elem) or decimal.kindFromSchema(&elem) != null) return .value;
    return if (elem.converted_type == .INTERVAL) .interval else .value;
}

fn isSelect(node: *c.LpNode) bool {
    return node.kind == c.LP_STMT_SELECT;
}

const ExprKey = struct {
    lt: usize,
    rt: usize,
    l_node: *c.LpNode,
    r_node: *c.LpNode,
};

fn ufFind(parent: []usize, i: usize) usize {
    var x = i;
    while (parent[x] != x) : (x = parent[x]) parent[x] = parent[parent[x]];
    return x;
}

fn ufUnite(parent: []usize, x: usize, y: usize) void {
    const rx = ufFind(parent, x);
    const ry = ufFind(parent, y);
    if (rx != ry) parent[ry] = rx;
}

/// Identifies an equality whose operands each belong to one distinct table without aggregates,
/// without mutating AST nodes until the caller decides to promote it to a join edge.
fn exprKeyEquality(a: std.mem.Allocator, sides: join.Sides, node: *c.LpNode) !?ExprKey {
    if (node.kind != c.LP_EXPR_BINARY_OP or node.u.binary.op != c.LP_OP_EQ) return null;
    const l: *c.LpNode = node.u.binary.left orelse return null;
    const r: *c.LpNode = node.u.binary.right orelse return null;
    const l_reads = try sides.reads(l, a);
    const r_reads = try sides.reads(r, a);
    if (@popCount(l_reads) != 1 or @popCount(r_reads) != 1 or l_reads == r_reads) return null;
    if ((try sql_parser.analyzeExpr(l)).has_agg or (try sql_parser.analyzeExpr(r)).has_agg) return null;
    return .{ .lt = @ctz(l_reads), .rt = @ctz(r_reads), .l_node = l, .r_node = r };
}

const NullRowResult = union(enum) {
    is_null,
    value: filter_eval.Batch.Column,
    err,

    fn fill(self: NullRowResult) ?filter_eval.Batch.Column {
        return switch (self) {
            .value => |col| col,
            .is_null, .err => null,
        };
    }
};

fn probeExprKey(
    a: std.mem.Allocator,
    p: join.Parsed,
    sides: join.Sides,
    metas: ?[]const *const schema.FileMetaData,
    markers: literals.Markers,
    null_supplied: []const bool,
    table: usize,
    node: *c.LpNode,
) !NullRowResult {
    if (node.kind == c.LP_EXPR_COLUMN_REF or !null_supplied[table]) return .is_null;
    const ms = metas orelse return .err;
    return evalNullRow(a, p, node, sides.t.paths[table], ms[table], markers);
}

/// Evaluates an expression-key operand once on a synthetic 1-row all-NULL row of `meta` without mutating `node`.
fn evalNullRow(
    a: std.mem.Allocator,
    p: join.Parsed,
    node: *c.LpNode,
    path: []const u8,
    meta: *const schema.FileMetaData,
    markers: literals.Markers,
) !NullRowResult {
    const refs = try join.columnRefs(node, a);
    const saved = try a.alloc(@TypeOf(refs[0].u.column_ref.table), refs.len);
    for (refs, saved) |ref, *s| {
        s.* = ref.u.column_ref.table;
        ref.u.column_ref.table = null;
    }
    defer for (refs, saved) |ref, s| {
        ref.u.column_ref.table = s;
    };

    const expr_sql = try join.toSql(a, p, node);
    const piece_sql = try std.fmt.allocPrint(a, "SELECT ({s}) AS \"__zpq_null_probe\" FROM '{s}'", .{ expr_sql, path });
    const prev_diag = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = sql_parser.muteDiagnostics;
    defer sql_parser.diagnostic_fn = prev_diag;

    const parsed = sql_parser.parsePiece(a, piece_sql, markers) catch return .err;
    defer parsed.deinit(a);
    const syn = parsed.syntax orelse return .err;
    const sel_items = syn.select orelse return .err;
    if (sel_items.len != 1) return .err;
    const bound_expr = expr_parser.bindSyntax(a, sel_items[0].expr, meta, null) catch return .err;

    const tree = schema_tree.SchemaTree.build(a, meta.schema.items) catch return .err;
    const ncols = tree.leaves.len;
    const cols = try a.alloc(filter_eval.Batch.Column, ncols);
    const lookup = try a.alloc(?usize, ncols);
    const def0 = &[_]u32{0};
    const b0 = &[_]bool{false};
    const i32_0 = &[_]i32{0};
    const i64_0 = &[_]i64{0};
    const i128_0 = &[_]i128{0};
    const f32_0 = &[_]f32{0};
    const f64_0 = &[_]f64{0};
    const str_0 = &[_][]const u8{""};
    for (tree.leaves, 0..) |leaf, i| {
        lookup[i] = i;
        const elem = metadata.leafSchemaElement(meta, i) orelse return .err;
        const max_rep: u32 = if (leaf.max_rep > 0) 1 else 0;
        if (decimal.kindFromSchema(&elem) != null) {
            cols[i] = .{ .i128 = .{ .values = i128_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } };
        } else switch (elem.type orelse return .err) {
            .BOOLEAN => cols[i] = .{ .boolean = .{ .values = b0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
            .INT32 => cols[i] = .{ .i32 = .{ .values = i32_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
            .INT64, .INT96 => cols[i] = .{ .i64 = .{ .values = i64_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
            .FLOAT => cols[i] = .{ .f32 = .{ .values = f32_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
            .DOUBLE => cols[i] = .{ .f64 = .{ .values = f64_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => cols[i] = .{ .string = .{ .values = str_0, .def_levels = def0, .max_def = 1, .max_rep = max_rep, .has_nulls = true } },
        }
    }
    const batch: filter_eval.Batch = .{ .cols = cols, .num_rows = 1 };
    const res = expr_eval.evalGroupKeyExpr(a, &batch, lookup, bound_expr) catch return .err;
    const ni = res.nullInfo();
    if (ni.def_levels) |dl| if (dl[0] < ni.max_def) return .is_null;
    if (res == .string) {
        var copy = res.string;
        const vals = try a.alloc([]const u8, 1);
        vals[0] = try a.dupe(u8, res.string.values[0]);
        copy.values = vals;
        copy.def_levels = null;
        copy.max_def = 0;
        copy.has_nulls = false;
        copy.codes = null;
        copy.dict = &.{};
        return .{ .value = .{ .string = copy } };
    }
    return .{ .value = res };
}

fn exprOperandWithFill(
    a: std.mem.Allocator,
    p: join.Parsed,
    cols: *Columns,
    table: usize,
    node: *c.LpNode,
    empty_fill: ?filter_eval.Batch.Column,
) !Ref {
    if (node.kind == c.LP_EXPR_COLUMN_REF) return cols.add(table, node);
    const display = try join.toSql(a, p, node);
    for (try join.columnRefs(node, a)) |ref| ref.u.column_ref.table = null;
    const expr_sql = try join.toSql(a, p, node);
    return cols.addExpr(table, expr_sql, display, empty_fill);
}

fn buildResidual(
    a: std.mem.Allocator,
    p: join.Parsed,
    sides: join.Sides,
    cols: *Columns,
    base_path: []const u8,
    nodes: []const *c.LpNode,
    markers: literals.Markers,
) !Residual {
    var refs_list: std.ArrayList(Ref) = .empty;
    var names_list: std.ArrayList([]const u8) = .empty;
    for (nodes) |node| {
        for (try join.columnRefs(node, a)) |ref| {
            const tbl = (try sides.at(ref)).?;
            const col_ref = try cols.add(tbl, ref);
            const rname = for (refs_list.items, names_list.items) |prev, pname| {
                if (std.meta.eql(prev, col_ref)) break pname;
            } else blk: {
                const cand = try std.fmt.allocPrint(a, "__zpq_res_{d}", .{refs_list.items.len});
                try refs_list.append(a, col_ref);
                try names_list.append(a, cand);
                break :blk cand;
            };
            ref.u.column_ref.table = null;
            ref.u.column_ref.column = (try a.dupeSentinel(u8, rname, 0)).ptr;
            ref.u.column_ref.quoted &= ~@as(@TypeOf(ref.u.column_ref.quoted), c.LP_QUOTED_COLUMN);
        }
    }
    const combined = (try join.andOf(a, nodes)).?;
    const where_sql = try join.toSql(a, p, combined);
    const pred_sql = try std.fmt.allocPrint(a, "SELECT 1 FROM '{s}' WHERE {s}", .{ base_path, where_sql });
    const parsed = try sql_parser.parsePiece(a, pred_sql, markers);
    const pred = parsed.syntax.?.filter orelse return error.UnsupportedJoin;
    return .{ .refs = refs_list.items, .names = names_list.items, .predicate = pred };
}

fn firstWhereCol(a: std.mem.Allocator, nodes: []const *c.LpNode) !?[]const u8 {
    for (nodes) |w| {
        const refs = try join.columnRefs(w, a);
        if (refs.len > 0) return span(refs[0].u.column_ref.column);
    }
    return null;
}

fn fallbackOutput(a: std.mem.Allocator, sides: join.Sides, cols: *Columns, edges: []const Edge) !Output {
    for (edges) |e| {
        if (!e.left.extra) return .{ .ref = e.left, .name = cols.of[e.left.table].items[e.left.at] };
        if (!e.right.extra) return .{ .ref = e.right, .name = cols.of[e.right.table].items[e.right.at] };
    }
    for (cols.of, 0..) |c_list, ti| {
        if (c_list.items.len > 0) return .{ .ref = .{ .table = ti, .at = 0 }, .name = c_list.items[0] };
    }
    if (sides.t.columns) |columns_fn| {
        if (try columns_fn(sides.t.ctx, a, 0)) |tcols| if (tcols.len > 0) {
            const at = try join.addName(a, &cols.of[0], tcols[0]);
            return .{ .ref = .{ .table = 0, .at = at }, .name = cols.of[0].items[at] };
        };
    }
    if (edges.len > 0) {
        const e = edges[0].left;
        return .{ .ref = e, .name = cols.extra[e.table].items[e.at].alias };
    }
    return error.UnsupportedJoin;
}

/// `sql_join.Tables.same_key`, by the hash join's rule for which keys compare.
pub fn sameKey(raw: *const anyopaque, table: usize, name: []const u8, other: usize, other_name: []const u8) bool {
    const owners: *const sql_parser.Owners = @ptrCast(@alignCast(raw));
    const l = owners.elem(table, name) orelse return false;
    const r = owners.elem(other, other_name) orelse return false;
    _ = hash_join.KeySpec.resolvePair(l, r) catch return false;
    return true;
}

test "a plan gives each table its own conditions, joins on the keys and leaves the rest to the reader" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tables: join.Tables = .{ .paths = &.{ "x", "y" }, .rows = &.{}, .ctx = &arena, .has = struct {
        fn has(_: *const anyopaque, table: usize, name: []const u8) bool {
            return std.mem.eql(u8, name, "k") or std.mem.eql(u8, name, "v") or (table == 1 and std.mem.eql(u8, name, "w"));
        }
    }.has };
    const p = try plan(a, "SELECT a.k, b.v AS bv, a.v FROM 'x' a, 'y' b WHERE a.k = b.k AND a.v > 3 AND a.v < b.v AND w = 1", .{}, tables, "rows");
    try t.expectEqualStrings("v > 3", p.inputs[0].where.?);
    try t.expectEqualStrings("w = 1", p.inputs[1].where.?);
    try t.expectEqualDeep(@as([]const []const u8, &.{ "k", "v" }), p.inputs[1].columns);
    try t.expectEqualDeep(@as([]const Edge, &.{.{ .left = .{ .table = 0, .at = 0 }, .right = .{ .table = 1, .at = 0 } }}), p.edges);
    // Two columns are named v: the second goes by another name, in the reader too.
    try t.expectEqual(3, p.outputs.len);
    try t.expectEqualStrings("k", p.outputs[0].name);
    try t.expectEqualStrings("v", p.outputs[1].name);
    try t.expectEqual(Ref{ .table = 0, .at = 1 }, p.outputs[2].ref);
    try t.expect(!std.mem.eql(u8, "v", p.outputs[2].name));
    try t.expectEqualStrings("rows", p.reader.table_name);
    try t.expect(p.reader.syntax.?.filter != null);

    try t.expectError(error.UnsupportedJoin, plan(a, "SELECT * FROM 'x' a, 'y' b WHERE a.k = b.k", .{}, tables, "rows"));
    var shown = tables;
    shown.columns = struct {
        fn columns(_: *const anyopaque, arena_a: std.mem.Allocator, table: usize) std.mem.Allocator.Error!?[]const []const u8 {
            return try arena_a.dupe([]const u8, if (table == 0) &.{ "k", "v" } else &.{ "k", "V", "w" });
        }
    }.columns;
    for ([_]struct { [:0]const u8, []const []const u8 }{
        .{ "SELECT * FROM 'x' a, 'y' b WHERE a.k = b.k", &.{ "k", "v", "k_1", "V_1", "w" } },
        .{ "SELECT * FROM 'x' a JOIN 'y' b USING (k)", &.{ "k", "v", "V_1", "w" } },
        .{ "SELECT b.*, a.v + 1 AS k_1, a.* FROM 'x' a JOIN 'y' b USING (k)", &.{ "k", "V", "w", "k_1", "k_2", "v_1" } },
        .{ "SELECT a.*, b.v, a.v * b.w FROM 'x' a JOIN 'y' b USING (k)", &.{ "k", "v", "v_1", "(a.v * b.w)" } },
        .{ "SELECT * FROM 'x' JOIN 'x' ON 'x'.k = 'x'.k", &.{} },
    }) |q| {
        const s = plan(a, q[0], .{}, shown, "rows") catch |err| {
            try t.expect(q[1].len == 0 and err == error.AmbiguousJoinColumn);
            continue;
        };
        const items = s.reader.select_cols;
        try t.expectEqual(q[1].len, items.len);
        for (items, q[1]) |item, want| try t.expectEqualStrings(want, item.alias orelse item.expr);
    }

    // Queries with no ORDER BY, no GROUP BY or neither: the lists they leave out are read for misuse too.
    shown.carried = struct {
        fn carried(_: *const anyopaque, _: usize, name: []const u8) join.Carried {
            return if (std.mem.eql(u8, name, "w")) .interval else .value;
        }
    }.carried;
    for ([_]struct { [:0]const u8, bool }{
        .{ "SELECT b.w FROM 'x' a, 'y' b WHERE a.k = b.k", true },
        .{ "SELECT b.w FROM 'x' a, 'y' b WHERE a.k = b.k ORDER BY a.v", true },
        .{ "SELECT a.v, count(b.w) AS n FROM 'x' a, 'y' b WHERE a.k = b.k GROUP BY a.v", true },
        .{ "SELECT b.w FROM 'x' a, 'y' b WHERE a.k = b.k ORDER BY 1", false },
        .{ "SELECT min(b.w) AS m FROM 'x' a, 'y' b WHERE a.k = b.k", false },
    }) |q| {
        if (q[1]) _ = try plan(a, q[0], .{}, shown, "rows") else try t.expectError(error.JoinIntervalUse, plan(a, q[0], .{}, shown, "rows"));
    }

    const keyless = try plan(a, "SELECT a.k FROM 'x' a, 'y' b WHERE a.v < b.v", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 0), keyless.edges.len);
    try t.expect(keyless.reader.syntax.?.filter != null);

    const expr_k = try plan(a, "SELECT a.k FROM 'x' a JOIN 'y' b ON a.k = b.v + 1", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 1), expr_k.edges.len);
    try t.expect(!expr_k.edges[0].left.extra);
    try t.expect(expr_k.edges[0].right.extra);
    try t.expectEqual(@as(usize, 1), expr_k.inputs[1].extra.len);
    try t.expectEqualStrings("v + 1", expr_k.inputs[1].extra[0].expr_sql);
    try t.expectEqualStrings("b.v + 1", expr_k.inputs[1].extra[0].display);

    // Plain-column equality connects the component first: an extra equality between already-connected tables
    // stays in the reader filter with its qualifiers intact rather than promoting an expression key.
    const keep_res = try plan(a, "SELECT count(*) AS n FROM 'x' a JOIN 'y' b ON a.k = b.k AND a.v / 2 = b.v / 2", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 1), keep_res.edges.len);
    try t.expectEqual(@as(usize, 0), keep_res.inputs[0].extra.len);
    try t.expectEqual(@as(usize, 0), keep_res.inputs[1].extra.len);
    try t.expect(keep_res.reader.syntax.?.filter != null);

    const cross_cnt = try plan(a, "SELECT count(*) AS n FROM 'x' a CROSS JOIN 'y' b", .{}, shown, "rows");
    try t.expectEqual(@as(usize, 0), cross_cnt.edges.len);
    try t.expectEqual(@as(usize, 1), cross_cnt.outputs.len);

    try t.expectError(error.UnsupportedJoin, plan(a, "SELECT a.k FROM 'x' a RIGHT JOIN 'y' b ON a.k = b.k", .{}, tables, "rows"));
    const left_p = try plan(a, "SELECT a.k, b.v FROM 'x' a LEFT JOIN 'y' b ON a.k = b.k AND a.v > 0 AND b.w = 1 WHERE b.v IS NULL", .{}, tables, "rows");
    try t.expect(left_p.inputs[1].left_join);
    try t.expect(left_p.inputs[1].null_supplied);
    try t.expectEqualStrings("w = 1", left_p.inputs[1].where.?);
    try t.expect(left_p.inputs[1].left_residual != null);
    try t.expect(left_p.reader.syntax.?.filter != null);

    // A JOIN C LEFT JOIN B must not introduce circular deps between C (INNER) and B (LEFT).
    const chain_tables: join.Tables = .{ .paths = &.{ "a", "c", "b" }, .rows = &.{}, .ctx = &arena, .has = struct {
        fn has(_: *const anyopaque, table: usize, name: []const u8) bool {
            return std.mem.eql(u8, name, "k") or std.mem.eql(u8, name, "v") or
                (table == 2 and (std.mem.eql(u8, name, "w") or std.mem.eql(u8, name, "order")));
        }
    }.has };
    const chain_p = try plan(a, "SELECT a.k, b.w FROM 'a' a JOIN 'c' c ON a.k = c.k LEFT JOIN 'b' b ON c.k = b.k AND c.v < b.\"order\"", .{}, chain_tables, "rows");
    try t.expectEqual(@as(u64, 0), chain_p.inputs[1].deps);
    try t.expectEqual(@as(u64, @as(u64, 1) << 1), chain_p.inputs[2].deps);
    try t.expect(chain_p.inputs[2].left_residual != null);
    try t.expectEqualStrings("__zpq_res_0", chain_p.inputs[2].left_residual.?.names[0]);
    try t.expectEqualStrings("__zpq_res_1", chain_p.inputs[2].left_residual.?.names[1]);
}
