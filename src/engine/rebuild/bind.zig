//! The rebuild's first binder: one SELECT, read from the SQL parser's tree, into the shape the new join operation
//! runs. No SQL text is matched, rewritten or printed for another parser. Anything outside the shape is declined with
//! a reason; nothing is guessed and nothing falls back to another route.
//!
//!   [WITH name AS (SELECT * FROM 'file' [WHERE pred] {UNION ALL SELECT * FROM 'file' [WHERE pred]})]
//!   SELECT items FROM rel [alias] JOIN rel [alias] ON q.col [+|- integer] = q.col GROUP BY q.col
//!
//! `items` are the grouped column, SUM(q.col) and COUNT(*), in any order. Every column is written with its relation.
//! This step is schema-independent: names only. `query.zig` opens the files and gives each name its type once.

const std = @import("std");
const c = @import("liteparser_c");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const sql_lower = @import("../../core/expr/sql_lower.zig");
const syntax = @import("../../core/expr/syntax.zig");
const bound_key = @import("../../core/join/bound_key.zig");

/// Why a query is not this slice's. The caller reports it; the query is not run another way.
pub const Decline = enum {
    /// Not one SELECT the parser reads.
    not_one_select,
    /// DISTINCT, an outer WHERE, HAVING, ORDER BY, LIMIT or a window.
    clause,
    /// FROM is not exactly two relations joined once.
    from,
    /// Not a plain INNER JOIN ... ON.
    join_kind,
    /// ON is not one equality between the two relations' keys.
    join_condition,
    /// A key is not `q.col`, `q.col + integer` or `q.col - integer`.
    key_expression,
    /// A relation is neither a quoted file nor a CTE of this query.
    relation,
    /// A CTE that is not `SELECT * FROM 'file' [WHERE ...]` arms joined by UNION ALL.
    cte,
    /// A WHERE the existing predicate lowering does not read.
    predicate,
    /// A select item that is not the grouped column, SUM(q.col) or COUNT(*).
    select_item,
    /// GROUP BY is not one qualified column, or the select list has a bare column that is not it.
    group_by,
    /// A column written without its relation, or with one this query does not name.
    column,
    /// A column the file does not have exactly once.
    unknown_column,
    /// A key, grouped or summed column that is not a signed 32- or 64-bit integer, or arms that disagree on it.
    column_type,
    /// A key the bound key reader does not evaluate exactly (its constant or type is too wide).
    key_type,
    /// A nested, repeated or dictionary-folded column where a flat one is needed.
    column_shape,
    /// The documented order makes a side the probe whose other side is not one unfiltered, single-row-group file.
    build_needs_compaction,
    /// A relation's UNION ALL arms read different files. `SELECT *` arms join by position; only one file's is known.
    arm_layout,
};

pub const Side = enum { left, right };

pub const ColumnRef = struct { side: Side, name: []const u8 };

/// `SELECT * FROM 'path' [WHERE filter]`.
pub const Arm = struct { path: []const u8, filter: ?syntax.Predicate };

/// A FROM item: what its columns are written with, and the arms that make its rows, in order.
pub const Relation = struct { qualifier: []const u8, arms: []const Arm };

pub const Key = struct { column: []const u8, op: bound_key.Op };

pub const Item = union(enum) { group, sum: ColumnRef, count_star };

pub const Query = struct {
    relations: [2]Relation,
    keys: [2]Key,
    group: ColumnRef,
    items: []const Item,

    pub fn relation(q: *const Query, side: Side) *const Relation {
        return &q.relations[@backingInt(side)];
    }
};

pub const Error = error{ RebuildDeclined, OutOfMemory };

const Binder = struct {
    arena: std.mem.Allocator,
    lower: sql_lower.Lower,
    decline: *?Decline,
    ctes: ?*const c.LpNodeList = null,

    fn no(b: *Binder, why: Decline) error{RebuildDeclined} {
        b.decline.* = why;
        return error.RebuildDeclined;
    }

    fn text(b: *Binder, raw: [*c]const u8) error{OutOfMemory}![]const u8 {
        return b.arena.dupe(u8, std.mem.span(raw));
    }

    fn query(b: *Binder, root: *const c.LpNode) Error!Query {
        const sel = &root.u.select;
        if (sel.distinct != 0 or sel.where != null or sel.having != null or sel.limit != null) return b.no(.clause);
        if (sel.order_by.count != 0 or sel.window_defs.count != 0) return b.no(.clause);
        if (sel.with) |with| {
            if (with.*.kind != c.LP_WITH or with.*.u.with.recursive != 0) return b.no(.cte);
            b.ctes = &with.*.u.with.ctes;
            // A name defined twice has no one meaning; taking the first would run a query the engines refuse.
            const ctes = b.ctes.?;
            for (0..@intCast(ctes.count)) |i| for (0..i) |j| {
                const x = ctes.items[i] orelse return b.no(.cte);
                const y = ctes.items[j] orelse return b.no(.cte);
                if (x.*.kind != c.LP_CTE or y.*.kind != c.LP_CTE) return b.no(.cte);
                const xn = x.*.u.cte.name orelse return b.no(.cte);
                const yn = y.*.u.cte.name orelse return b.no(.cte);
                if (std.ascii.eqlIgnoreCase(std.mem.span(xn), std.mem.span(yn))) return b.no(.cte);
            };
        }
        const from = sel.from orelse return b.no(.from);
        if (from.*.kind != c.LP_JOIN_CLAUSE) return b.no(.from);
        const join = &from.*.u.join;
        if (join.join_type != c.LP_JOIN_INNER or join.using_columns.count != 0) return b.no(.join_kind);
        const on = join.on_expr orelse return b.no(.join_kind);
        var out: Query = undefined;
        out.relations = .{
            try b.relation(join.left orelse return b.no(.from)),
            try b.relation(join.right orelse return b.no(.from)),
        };
        if (std.ascii.eqlIgnoreCase(out.relations[0].qualifier, out.relations[1].qualifier)) return b.no(.from);

        if (on.*.kind != c.LP_EXPR_BINARY_OP or on.*.u.binary.op != c.LP_OP_EQ) return b.no(.join_condition);
        const first = try b.key(&out, on.*.u.binary.left orelse return b.no(.join_condition));
        const second = try b.key(&out, on.*.u.binary.right orelse return b.no(.join_condition));
        if (first.side == second.side) return b.no(.join_condition);
        out.keys[@backingInt(first.side)] = first.key;
        out.keys[@backingInt(second.side)] = second.key;

        if (sel.group_by.count != 1) return b.no(.group_by);
        out.group = b.column(&out, sel.group_by.items[0] orelse return b.no(.group_by)) catch |err| switch (err) {
            error.RebuildDeclined => return b.no(.group_by),
            else => |e| return e,
        };

        const n: usize = @intCast(sel.result_columns.count);
        if (n == 0) return b.no(.select_item);
        const items = try b.arena.alloc(Item, n);
        for (items, 0..) |*slot, i| {
            slot.* = try b.item(&out, sel.result_columns.items[i] orelse return b.no(.select_item));
        }
        out.items = items;
        return out;
    }

    /// A quoted file is its own one arm; a bare name is a CTE of this query.
    fn relation(b: *Binder, node: *const c.LpNode) Error!Relation {
        if (node.kind != c.LP_FROM_TABLE) return b.no(.from);
        const t = &node.u.from_table;
        if (t.name == null or t.schema != null or t.indexed_by != null) return b.no(.relation);
        if (t.func_args.count != 0) return b.no(.relation);
        const name = try b.text(t.name);
        const qualifier = if (t.alias != null) try b.text(t.alias) else name;
        if (t.single_quoted != 0) {
            const one = try b.arena.alloc(Arm, 1);
            one[0] = .{ .path = name, .filter = null };
            return .{ .qualifier = qualifier, .arms = one };
        }
        const ctes = b.ctes orelse return b.no(.relation);
        for (0..@intCast(ctes.count)) |i| {
            const cte = ctes.items[i] orelse continue;
            if (cte.*.kind != c.LP_CTE or cte.*.u.cte.name == null) return b.no(.cte);
            if (!std.ascii.eqlIgnoreCase(std.mem.span(cte.*.u.cte.name), name)) continue;
            if (cte.*.u.cte.columns.count != 0) return b.no(.cte);
            var list: std.ArrayList(Arm) = .empty;
            try b.arms(&list, cte.*.u.cte.select orelse return b.no(.cte), 0);
            return .{ .qualifier = qualifier, .arms = list.items };
        }
        return b.no(.relation);
    }

    /// UNION ALL is left-deep in the tree; its arms are collected left to right, the order their rows come in.
    fn arms(b: *Binder, out: *std.ArrayList(Arm), node: *const c.LpNode, depth: u32) Error!void {
        if (depth > 64) return b.no(.cte);
        if (node.kind == c.LP_COMPOUND_SELECT) {
            if (node.u.compound.op != c.LP_COMPOUND_UNION_ALL) return b.no(.cte);
            try b.arms(out, node.u.compound.left orelse return b.no(.cte), depth + 1);
            return b.arms(out, node.u.compound.right orelse return b.no(.cte), depth + 1);
        }
        if (node.kind != c.LP_STMT_SELECT) return b.no(.cte);
        const sel = &node.u.select;
        if (sel.distinct != 0 or sel.having != null or sel.limit != null or sel.with != null) return b.no(.cte);
        if (sel.group_by.count != 0 or sel.order_by.count != 0 or sel.window_defs.count != 0) return b.no(.cte);
        if (sel.result_columns.count != 1) return b.no(.cte);
        var star: *const c.LpNode = sel.result_columns.items[0] orelse return b.no(.cte);
        if (star.kind == c.LP_RESULT_COLUMN) star = star.u.result_column.expr orelse return b.no(.cte);
        if (star.kind != c.LP_EXPR_STAR or star.u.star.table != null) return b.no(.cte);
        const from = sel.from orelse return b.no(.cte);
        if (from.*.kind != c.LP_FROM_TABLE) return b.no(.cte);
        const t = &from.*.u.from_table;
        if (t.single_quoted == 0 or t.name == null or t.func_args.count != 0) return b.no(.cte);
        const filter: ?syntax.Predicate = if (sel.where) |w| b.lower.predicate(w, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return b.no(.predicate),
        } else null;
        try out.append(b.arena, .{ .path = try b.text(t.name), .filter = filter });
    }

    fn column(b: *Binder, q: *const Query, node: *const c.LpNode) Error!ColumnRef {
        if (node.kind != c.LP_EXPR_COLUMN_REF) return b.no(.column);
        const ref = &node.u.column_ref;
        if (ref.schema != null or ref.table == null or ref.column == null) return b.no(.column);
        const qualifier = std.mem.span(ref.table);
        const side: Side = for (q.relations, 0..) |r, i| {
            if (std.ascii.eqlIgnoreCase(r.qualifier, qualifier)) break @fromBackingInt(@intCast(i));
        } else return b.no(.column);
        return .{ .side = side, .name = try b.text(ref.column) };
    }

    fn integer(node: *const c.LpNode) ?i64 {
        if (node.kind != c.LP_EXPR_LITERAL_INT or node.u.literal.value == null) return null;
        return std.fmt.parseInt(i64, std.mem.span(node.u.literal.value), 10) catch null;
    }

    const SideKey = struct { side: Side, key: Key };

    fn key(b: *Binder, q: *const Query, node: *const c.LpNode) Error!SideKey {
        if (node.kind == c.LP_EXPR_COLUMN_REF) {
            const col = try b.column(q, node);
            return .{ .side = col.side, .key = .{ .column = col.name, .op = .column } };
        }
        if (node.kind != c.LP_EXPR_BINARY_OP) return b.no(.key_expression);
        const bin = &node.u.binary;
        const left: *const c.LpNode = bin.left orelse return b.no(.key_expression);
        const right: *const c.LpNode = bin.right orelse return b.no(.key_expression);
        // `col + k`, `k + col` and `col - k`. `k - col` is another expression, not an offset.
        const col_node, const k = if (integer(right)) |k| .{ left, k } else if (bin.op == c.LP_OP_ADD)
            .{ right, integer(left) orelse return b.no(.key_expression) }
        else
            return b.no(.key_expression);
        if (col_node.kind != c.LP_EXPR_COLUMN_REF) return b.no(.key_expression);
        const col = try b.column(q, col_node);
        const op: bound_key.Op = switch (bin.op) {
            c.LP_OP_ADD => .{ .add = k },
            c.LP_OP_SUB => .{ .sub = k },
            else => return b.no(.key_expression),
        };
        return .{ .side = col.side, .key = .{ .column = col.name, .op = op } };
    }

    fn item(b: *Binder, q: *const Query, result: *const c.LpNode) Error!Item {
        var node = result;
        if (node.kind == c.LP_RESULT_COLUMN) node = node.u.result_column.expr orelse return b.no(.select_item);
        if (node.kind == c.LP_EXPR_COLUMN_REF) {
            const col = try b.column(q, node);
            if (col.side != q.group.side or !std.ascii.eqlIgnoreCase(col.name, q.group.name)) return b.no(.group_by);
            return .group;
        }
        if (node.kind != c.LP_EXPR_FUNCTION or node.u.function.name == null) return b.no(.select_item);
        const f = &node.u.function;
        if (f.distinct != 0 or f.filter != null or f.over != null or f.order_by.count != 0) return b.no(.select_item);
        if (f.args.count != 1) return b.no(.select_item);
        const arg: *const c.LpNode = f.args.items[0] orelse return b.no(.select_item);
        const name = std.mem.span(f.name);
        if (std.ascii.eqlIgnoreCase(name, "count")) {
            if (arg.kind != c.LP_EXPR_STAR or arg.u.star.table != null) return b.no(.select_item);
            return .count_star;
        }
        if (!std.ascii.eqlIgnoreCase(name, "sum")) return b.no(.select_item);
        if (arg.kind != c.LP_EXPR_COLUMN_REF) return b.no(.select_item);
        return .{ .sum = try b.column(q, arg) };
    }
};

/// `sql` as this slice's query. Everything returned lives in `arena`. `decline` says why on `RebuildDeclined`.
pub fn bind(arena: std.mem.Allocator, sql: []const u8, decline: *?Decline) Error!Query {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    var b: Binder = .{ .arena = arena, .lower = .{ .arena = arena, .lp_arena = lp }, .decline = decline };
    const select = try sql_parser.readSelect(arena, lp, sql, .{}) orelse return b.no(.not_one_select);
    return b.query(select.root);
}

const testing = std.testing;

fn expectDecline(want: Decline, sql: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var why: ?Decline = null;
    try testing.expectError(error.RebuildDeclined, bind(arena.allocator(), sql, &why));
    try testing.expectEqual(@as(?Decline, want), why);
}

test "rebuild bind: the tree gives arms in order, keys by side, and items as written" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var why: ?Decline = null;
    const q = try bind(arena.allocator(),
        \\with s as (select * from 'p.parquet' where idx<2 union all select * from 'p.parquet' where idx>2
        \\  union all select * from 'q.parquet')
        \\select count(*), b.bucket, SUM(s.amount) from s join 'b.parquet' b on b.k = 1 + s.k group by b.bucket
    , &why);
    try testing.expectEqualStrings("s", q.relations[0].qualifier);
    try testing.expectEqual(@as(usize, 3), q.relations[0].arms.len);
    try testing.expectEqualStrings("p.parquet", q.relations[0].arms[1].path);
    try testing.expect(q.relations[0].arms[0].filter != null and q.relations[0].arms[2].filter == null);
    try testing.expectEqualStrings("q.parquet", q.relations[0].arms[2].path);
    try testing.expectEqualStrings("b.parquet", q.relations[1].arms[0].path);
    try testing.expectEqualDeep(Key{ .column = "k", .op = .{ .add = 1 } }, q.keys[0]);
    try testing.expectEqualDeep(Key{ .column = "k", .op = .column }, q.keys[1]);
    try testing.expectEqualDeep(ColumnRef{ .side = .right, .name = "bucket" }, q.group);
    try testing.expect(q.items[0] == .count_star and q.items[1] == .group and q.items[2] == .sum);

    const minus_sql = "select a.g, count(*) from 'x' a join 'y' b on a.k - 2 = b.k group by a.g";
    const minus = try bind(arena.allocator(), minus_sql, &why);
    try testing.expectEqualDeep(Key{ .column = "k", .op = .{ .sub = 2 } }, minus.keys[0]);
    try testing.expectEqual(Side.left, minus.group.side);
}

test "rebuild bind: what the slice does not run is declined by name" {
    const head = "select b.g, count(*) from 'x' a join 'y' b on a.k = b.k ";
    try expectDecline(.not_one_select, "select from");
    try expectDecline(.clause, head ++ "group by b.g order by b.g");
    try expectDecline(.clause, head ++ "where a.k > 1 group by b.g");
    try expectDecline(.clause, head ++ "group by b.g limit 1");
    try expectDecline(.from, "select a.g, count(*) from 'x' a group by a.g");
    try expectDecline(.join_kind, "select b.g, count(*) from 'x' a left join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.join_kind, "select b.g, count(*) from 'x' a join 'y' b using (k) group by b.g");
    try expectDecline(.join_condition, "select b.g, count(*) from 'x' a join 'y' b on a.k < b.k group by b.g");
    try expectDecline(.join_condition, "select b.g, count(*) from 'x' a join 'y' b on a.k = a.j group by b.g");
    try expectDecline(.key_expression, "select b.g, count(*) from 'x' a join 'y' b on a.k * 2 = b.k group by b.g");
    try expectDecline(.key_expression, "select b.g, count(*) from 'x' a join 'y' b on 1 - a.k = b.k group by b.g");
    try expectDecline(.key_expression, "select b.g, count(*) from 'x' a join 'y' b on a.k + 1 + 1 = b.k group by b.g");
    try expectDecline(.relation, "select b.g, count(*) from t a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.cte, "with s as (select * from 'x'), S as (select * from 'y') " ++
        "select b.g, count(*) from s join 'y' b on s.k = b.k group by b.g");
    try expectDecline(.cte, "with s as (select k from 'x') " ++
        "select b.g, count(*) from s join 'y' b on s.k = b.k group by b.g");
    try expectDecline(.cte, "with s as (select * from 'x' union select * from 'x') " ++
        "select b.g, count(*) from s join 'y' b on s.k = b.k group by b.g");
    try expectDecline(.select_item, "select b.g, min(a.v) from 'x' a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.select_item, "select b.g, sum(a.v + 1) from 'x' a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.select_item, "select b.g, count(distinct a.v) from 'x' a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.group_by, "select b.h, count(*) from 'x' a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.group_by, "select b.g, count(*) from 'x' a join 'y' b on a.k = b.k group by b.g, b.h");
    try expectDecline(.column, "select b.g, sum(v) from 'x' a join 'y' b on a.k = b.k group by b.g");
    try expectDecline(.column, "select b.g, count(*) from 'x' a join 'y' b on a.k = z.k group by b.g");
}
