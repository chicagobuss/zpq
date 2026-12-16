//! A join of any shape, planned for the hash join: each table's own query, the keys between them, and the query that
//! reads the joined rows. `sql_join.plan` is asked first and keeps every join it takes.

const std = @import("std");
const c = @import("liteparser_c");
const join = @import("sql_join.zig");
const sql_parser = @import("sql_parser.zig");
const syntax = @import("syntax.zig");
const literals = @import("sql_literals.zig");
const sql_columns = @import("sql_columns.zig");
const hash_join = @import("../join/hash_join.zig");
const span = join.span;

/// One table of the FROM: the columns the join reads of it, and its own conditions.
pub const Input = struct {
    path: []const u8,
    columns: []const []const u8,
    where: ?[]const u8,
};

/// A column: its table, and its place among that table's `Input.columns`.
pub const Ref = struct { table: usize, at: usize };
pub const Edge = struct { left: Ref, right: Ref };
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
        const in = p.inputs[t];
        var text: std.ArrayList(u8) = .empty;
        for (in.columns, 0..) |name, i| {
            try text.appendSlice(a, if (i == 0) "SELECT " else ", ");
            try sql_columns.quoted(a, &text, name);
        }
        try text.print(a, " FROM '{s}'", .{in.path});
        if (in.where) |w| try text.print(a, " WHERE {s}", .{w});
        return sql_parser.parsePiece(a, text.items, p.markers);
    }
};

/// The columns read of each table, and which of them the joined rows carry, by the name each goes by there.
const Columns = struct {
    a: std.mem.Allocator,
    sql: []const u8,
    sides: join.Sides,
    of: []std.ArrayList([]const u8),
    outputs: std.ArrayList(Output) = .empty,
    /// References that name their column by another name than the query does.
    renamed: std.ArrayList(*c.LpNode) = .empty,

    fn add(self: *Columns, table: usize, ref: *c.LpNode) !Ref {
        const name = try self.a.dupe(u8, span(ref.u.column_ref.column));
        return .{ .table = table, .at = try join.addName(self.a, &self.of[table], name) };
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
    const p = try join.parse(sql);
    defer p.deinit();
    try join.refuseNested(p.root);
    if (try join.count(p.root, isSelect) > 1) return error.UnsupportedJoin;
    try join.lowerUsing(a, p.root, t);
    const sel = &p.root.u.select;
    const from = sel.from orelse return error.UnsupportedJoin;
    if (from.*.kind != c.LP_JOIN_CLAUSE) return error.UnsupportedJoin;
    var nodes: std.ArrayList(*c.LpNode) = .empty;
    var conjuncts: std.ArrayList(*c.LpNode) = .empty;
    var nulls: std.ArrayList(join.NullSide) = .empty;
    try join.flattenFrom(from, &nodes, &conjuncts, &nulls, a);
    if (nulls.items.len != 0 or nodes.items.len != t.paths.len) return error.UnsupportedJoin;
    try join.flatten(sel.where, &conjuncts, a);

    const n = nodes.items.len;
    const aliases = try a.alloc([]const u8, n);
    const all = try a.alloc(usize, n);
    for (nodes.items, aliases, all, 0..) |node, *al, *slot, i| {
        al.* = try a.dupe(u8, join.fromTable(node).?.name());
        slot.* = i;
    }
    const sides: join.Sides = .{ .t = t, .tables = all, .aliases = aliases };
    if (try join.hoistOrs(a, p, sides, conjuncts.items)) |rewritten| conjuncts = rewritten;

    var cols: Columns = .{ .a = a, .sql = sql, .sides = sides, .of = try a.alloc(std.ArrayList([]const u8), n) };
    @memset(cols.of, .empty);
    const wheres = try a.alloc(std.ArrayList(*c.LpNode), n);
    @memset(wheres, .empty);
    var edges: std.ArrayList(Edge) = .empty;
    var across: std.ArrayList(*c.LpNode) = .empty;
    for (conjuncts.items) |node| {
        const refs = try join.columnRefs(node, a);
        for (refs) |ref| if (try sides.at(ref) == null) return error.UnsupportedJoin;
        const reads = try sides.reads(node, a);
        if (@popCount(reads) == 1) {
            for (refs) |ref| ref.u.column_ref.table = null;
            try wheres[@ctz(reads)].append(a, node);
            continue;
        }
        if (try join.keyEquality(sides, node)) |eq| if (sides.keyable(eq.l, eq.l_ref, eq.x, eq.x_ref)) {
            try edges.append(a, .{ .left = try cols.add(eq.l, eq.l_ref), .right = try cols.add(eq.x, eq.x_ref) });
            continue;
        };
        try across.append(a, node);
    }

    // Keys must tie every table to the first: each round reaches one more at least.
    var tied: u64 = 1;
    for (edges.items) |_| for (edges.items) |e| {
        const pair = @as(u64, 1) << @intCast(e.left.table) | @as(u64, 1) << @intCast(e.right.table);
        if (tied & pair != 0) tied |= pair;
    };
    if (@popCount(tied) != n) return error.JoinKeyNotFound;

    // The reader: the query with the joined rows for its FROM. A selected column keeps the name the query gave it.
    const named = try a.alloc(?[:0]const u8, @intCast(sel.result_columns.count));
    for (named, 0..) |*nm, i| {
        const rc = sel.result_columns.items[i];
        if (rc.*.kind != c.LP_RESULT_COLUMN or rc.*.u.result_column.expr == null) return error.UnsupportedJoin;
        const e = rc.*.u.result_column.expr;
        if (e.*.kind == c.LP_EXPR_STAR) return error.UnsupportedJoin;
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
    if (cols.outputs.items.len == 0) {
        // Rows that are only counted still need a column to be.
        const ref = edges.items[0].left;
        try cols.outputs.append(a, .{ .ref = ref, .name = cols.of[ref.table].items[ref.at] });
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
        .where = if (try join.andOf(a, wheres[i].items)) |w| try join.toSql(a, p, w) else null,
    };
    return .{
        .inputs = inputs,
        .edges = edges.items,
        .outputs = cols.outputs.items,
        .reader = try sql_parser.parsePiece(a, try join.toSql(a, p, p.root), markers),
        .markers = markers,
    };
}

fn isSelect(node: *c.LpNode) bool {
    return node.kind == c.LP_STMT_SELECT;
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

    try t.expectError(error.JoinKeyNotFound, plan(a, "SELECT a.k FROM 'x' a, 'y' b WHERE a.v < b.v", .{}, tables, "rows"));
    try t.expectError(error.UnsupportedJoin, plan(a, "SELECT a.k FROM 'x' a LEFT JOIN 'y' b ON a.k = b.k", .{}, tables, "rows"));
}
