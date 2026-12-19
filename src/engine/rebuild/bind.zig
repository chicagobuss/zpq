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
const builtin = @import("builtin");
const c = @import("liteparser_c");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const sql_join = @import("../../core/expr/sql_join.zig");
const sql_lower = @import("../../core/expr/sql_lower.zig");
const syntax = @import("../../core/expr/syntax.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const plan = @import("plan.zig");
const ast = @import("../../core/expr/ast.zig");
const agg = @import("../../core/expr/agg.zig");
const parser = @import("../../core/expr/parser.zig");
const filter_parser = @import("../../core/filter/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const decimal_mod = @import("../../core/parquet/decimal.zig");
const result_program = @import("../../core/result_program.zig");
const scan = @import("../../core/scan.zig");
const hash_join = @import("../../core/join/hash_join.zig");
const owner_support = @import("../../core/scan/owner_support.zig");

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
    /// Arms with no common type, including different DECIMAL scales.
    arm_types,
    /// A DECIMAL result past 38 digits.
    decimal_width,
    /// A WHERE conjunct that names two relations, or that cannot be pushed into an arm.
    where_scope,
    /// A join that is not fact to dimension.
    join_shape,
    /// ORDER BY something that is not an output.
    order_key,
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
pub const PlanError = anyerror;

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

    const SideKey = struct { side: Side, key: Key };

    fn key(b: *Binder, q: *const Query, node: *const c.LpNode) Error!SideKey {
        const parsed = keyOperand(node) orelse return b.no(.key_expression);
        const col = try b.column(q, parsed.col);
        return .{ .side = col.side, .key = .{ .column = col.name, .op = parsed.op } };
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

pub const Counts = struct { parses: usize = 0 };

/// Bind `sql` to a typed plan. Footers come from `sources`. One parse. Everything lives in `arena`.
pub fn bindPlan(
    arena: std.mem.Allocator,
    sql: []const u8,
    sources: plan.Sources,
    decline: *?Decline,
    counts: *Counts,
) PlanError!plan.Plan {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer releaseParser(lp);
    var p: Planner = .{
        .arena = arena,
        .lower = .{ .arena = arena, .lp_arena = lp },
        .decline = decline,
        .sources = sources,
        .lp = lp,
    };
    counts.parses += 1;
    const select = try sql_parser.readSelect(arena, lp, sql, .{}) orelse return p.no(.not_one_select);
    return p.build(select.root);
}

const ArmWrite = struct {
    path: []const u8,
    items: []const *const c.LpNode,
    aliases: []const []const u8,
    filter: ?syntax.Predicate,
};

const RelWrite = struct {
    qualifier: []const u8,
    arms: []const ArmWrite,
    cte: bool,
};

const Planner = struct {
    arena: std.mem.Allocator,
    lower: sql_lower.Lower,
    decline: *?Decline,
    sources: plan.Sources,
    lp: *c.arena_t,
    ctes: ?*const c.LpNodeList = null,
    rels: std.ArrayList(RelWrite) = .empty,
    /// Type DATE and the other shipping-answered types after join keys are checked, so a DATE vs BIGINT
    /// join still raises JoinKeyTypeMismatch.
    hold_types: bool = false,
    held_column_type: bool = false,

    fn no(p: *Planner, why: Decline) error{RebuildDeclined} {
        p.decline.* = why;
        return error.RebuildDeclined;
    }

    fn cannotRun(p: *Planner, dummy: plan.Type) PlanError!plan.Type {
        if (p.hold_types) {
            p.held_column_type = true;
            return dummy;
        }
        return p.no(.column_type);
    }

    fn text(p: *Planner, raw: [*c]const u8) error{OutOfMemory}![]const u8 {
        return p.arena.dupe(u8, std.mem.span(raw));
    }

    fn nodeOf(raw: [*c]c.LpNode) ?*const c.LpNode {
        if (raw == null) return null;
        return @ptrCast(raw);
    }

    fn build(p: *Planner, root: *const c.LpNode) PlanError!plan.Plan {
        const sel = &root.u.select;
        if (sel.distinct != 0 or sel.window_defs.count != 0) return p.no(.clause);
        if (sel.limit) |lim| if (lim.*.u.limit.offset != null) return p.no(.clause);
        if (sel.with) |with| {
            if (with.*.kind != c.LP_WITH or with.*.u.with.recursive != 0) return p.no(.cte);
            p.ctes = &with.*.u.with.ctes;
            const ctes = p.ctes.?;
            for (0..@intCast(ctes.count)) |i| for (0..i) |j| {
                const x = ctes.items[i] orelse return p.no(.cte);
                const y = ctes.items[j] orelse return p.no(.cte);
                if (x.*.kind != c.LP_CTE or y.*.kind != c.LP_CTE) return p.no(.cte);
                const xn = x.*.u.cte.name orelse return p.no(.cte);
                const yn = y.*.u.cte.name orelse return p.no(.cte);
                if (std.ascii.eqlIgnoreCase(std.mem.span(xn), std.mem.span(yn))) return p.no(.cte);
            };
        }
        try p.walkFrom(sel.from orelse return p.no(.from));
        if (p.rels.items.len < 2) return p.no(.from);
        const built = try p.arena.alloc(plan.Relation, p.rels.items.len);
        p.hold_types = true;
        for (p.rels.items, built, 0..) |written, *rel, i| rel.* = try p.relation(written, @intCast(i));
        try p.fillFiles(sel, built);
        const join_list = try p.bindJoins(sel.from.?, built);
        p.hold_types = false;
        if (p.held_column_type) return p.no(.column_type);
        try p.pushWhere(sel.where, built);
        if (sel.where) |w| try p.refuseDistinct(w);
        try p.refuseJoinAlias(root, built);
        const grouped = try p.groups(sel, built);
        const row = try p.synthMeta(built);
        const keys = try p.bindKeys(built, grouped, row);
        return try p.finish(sel, built, join_list, grouped, row, keys);
    }

    fn walkFrom(p: *Planner, node: *const c.LpNode) PlanError!void {
        if (node.kind == c.LP_JOIN_CLAUSE) {
            const join = &node.u.join;
            if (join.join_type != c.LP_JOIN_INNER or join.using_columns.count != 0) return p.no(.join_kind);
            try p.walkFrom(join.left orelse return p.no(.from));
            try p.rels.append(p.arena, try p.relWrite(join.right orelse return p.no(.from)));
            return;
        }
        try p.rels.append(p.arena, try p.relWrite(node));
    }

    fn relWrite(p: *Planner, node: *const c.LpNode) PlanError!RelWrite {
        if (node.kind != c.LP_FROM_TABLE) return p.no(.from);
        const t = &node.u.from_table;
        if (t.name == null or t.schema != null or t.indexed_by != null) return p.no(.relation);
        if (t.func_args.count != 0) return p.no(.relation);
        const name = try p.text(t.name);
        const qualifier = if (t.alias != null) try p.text(t.alias) else name;
        if (t.single_quoted != 0) {
            const one = try p.arena.alloc(ArmWrite, 1);
            one[0] = .{ .path = name, .items = &.{}, .aliases = &.{}, .filter = null };
            return .{ .qualifier = qualifier, .arms = one, .cte = false };
        }
        const ctes = p.ctes orelse return p.no(.relation);
        for (0..@intCast(ctes.count)) |i| {
            const cte = ctes.items[i] orelse continue;
            if (cte.*.kind != c.LP_CTE or cte.*.u.cte.name == null) return p.no(.cte);
            if (!std.ascii.eqlIgnoreCase(std.mem.span(cte.*.u.cte.name), name)) continue;
            if (cte.*.u.cte.columns.count != 0) return p.no(.cte);
            var arms: std.ArrayList(ArmWrite) = .empty;
            try p.cteArms(&arms, cte.*.u.cte.select orelse return p.no(.cte), 0);
            return .{ .qualifier = qualifier, .arms = arms.items, .cte = true };
        }
        return p.no(.relation);
    }

    fn cteArms(p: *Planner, out: *std.ArrayList(ArmWrite), node: *const c.LpNode, depth: u32) PlanError!void {
        if (depth > 64) return p.no(.cte);
        if (node.kind == c.LP_COMPOUND_SELECT) {
            if (node.u.compound.op != c.LP_COMPOUND_UNION_ALL) return p.no(.cte);
            try p.cteArms(out, node.u.compound.left orelse return p.no(.cte), depth + 1);
            return p.cteArms(out, node.u.compound.right orelse return p.no(.cte), depth + 1);
        }
        if (node.kind != c.LP_STMT_SELECT) return p.no(.cte);
        const sel = &node.u.select;
        if (sel.distinct != 0 or sel.having != null or sel.limit != null or sel.with != null) return p.no(.cte);
        if (sel.group_by.count != 0 or sel.order_by.count != 0 or sel.window_defs.count != 0) return p.no(.cte);
        const n: usize = @intCast(sel.result_columns.count);
        if (n == 0) return p.no(.cte);
        const items = try p.arena.alloc(*const c.LpNode, n);
        const aliases = try p.arena.alloc([]const u8, n);
        for (0..n) |i| {
            var rc: *const c.LpNode = nodeOf(sel.result_columns.items[i]) orelse return p.no(.cte);
            var alias: ?[]const u8 = null;
            if (rc.kind == c.LP_RESULT_COLUMN) {
                if (rc.u.result_column.alias) |a| alias = try p.text(a);
                rc = rc.u.result_column.expr orelse return p.no(.cte);
            }
            if (rc.kind == c.LP_EXPR_STAR) return p.no(.cte);
            items[i] = rc;
            aliases[i] = alias orelse try p.defaultAlias(rc, i);
        }
        if (out.items.len != 0 and out.items[0].aliases.len != n) return p.no(.cte);
        const from_node = sel.from orelse return p.no(.cte);
        if (from_node.*.kind != c.LP_FROM_TABLE) return p.no(.cte);
        const t = &from_node.*.u.from_table;
        if (t.single_quoted == 0 or t.name == null or t.func_args.count != 0) return p.no(.cte);
        const filter: ?syntax.Predicate = if (sel.where) |w| p.lower.predicate(w, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.predicate),
        } else null;
        try out.append(p.arena, .{ .path = try p.text(t.name), .items = items, .aliases = aliases, .filter = filter });
    }

    fn defaultAlias(p: *Planner, node: *const c.LpNode, i: usize) PlanError![]const u8 {
        if (node.kind == c.LP_EXPR_COLUMN_REF and node.u.column_ref.column != null)
            return p.text(node.u.column_ref.column);
        return std.fmt.allocPrint(p.arena, "col{d}", .{i});
    }

    fn relation(p: *Planner, written: RelWrite, idx: u8) PlanError!plan.Relation {
        const id: plan.Rel = @fromBackingInt(idx);
        if (!written.cte) {
            const armw = written.arms[0];
            const src = try p.sources.identity(armw.path);
            // File relations take names from later uses; filled after the first pass with every leaf the query names.
            return .{
                .id = id,
                .qualifier = written.qualifier,
                .names = &.{},
                .types = &.{},
                .arms = try p.arena.dupe(plan.Arm, &.{.{
                    .source = src,
                    .path = armw.path,
                    .values = &.{},
                    .filter = null,
                }}),
            };
        }
        const names = written.arms[0].aliases;
        const arms = try p.arena.alloc(plan.Arm, written.arms.len);
        const types = try p.arena.alloc(plan.Type, names.len);
        var settled = try p.arena.alloc(?plan.Type, names.len);
        @memset(settled, null);
        const arm_tys = try p.arena.alloc([]plan.Type, written.arms.len);
        for (written.arms, arms, arm_tys) |armw, *arm, *tys| {
            const src = try p.sources.identity(armw.path);
            const meta = p.sources.meta(src);
            const values = try p.arena.alloc(plan.Value, names.len);
            tys.* = try p.arena.alloc(plan.Type, names.len);
            for (armw.items, values, tys.*) |item, *val, *ty| {
                const bound = try p.bindArmItem(item, meta);
                val.* = bound.value;
                ty.* = bound.ty;
            }
            for (tys.*, 0..) |ty, pos| settled[pos] = try p.meet(settled[pos], ty);
            const filter: ?filter_ast.Filter = if (armw.filter) |pred|
                filter_parser.bindSyntax(p.arena, pred, meta, null) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    error.UnknownColumn => return error.UnknownColumn,
                    else => return p.no(.predicate),
                }
            else
                null;
            arm.* = .{ .source = src, .path = armw.path, .values = values, .filter = filter };
        }
        for (settled, types) |s, *t| t.* = s orelse return p.no(.arm_types);
        for (arm_tys) |tys| for (tys, types) |from, to| {
            if (!castWidens(from, to)) return p.no(.column_type);
        };
        return .{ .id = id, .qualifier = written.qualifier, .names = names, .types = types, .arms = arms };
    }

    const BoundItem = struct { value: plan.Value, ty: plan.Type };

    fn bindArmItem(p: *Planner, node: *const c.LpNode, meta: *const schema.FileMetaData) PlanError!BoundItem {
        if (node.kind == c.LP_EXPR_CAST and node.u.cast.is_try != 0) return p.no(.select_item);
        if (node.kind == c.LP_EXPR_LITERAL_INT or node.kind == c.LP_EXPR_LITERAL_FLOAT or
            node.kind == c.LP_EXPR_LITERAL_STRING or node.kind == c.LP_EXPR_LITERAL_NULL or
            node.kind == c.LP_EXPR_CAST)
        {
            if (p.lower.constant(node)) |folded| {
                if (node.kind == c.LP_EXPR_CAST) try p.declineScaleNarrow(node);
                return constItem(p, folded);
            } else |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => if (node.kind == c.LP_EXPR_CAST and !readsColumn(node)) return p.no(.column_type) else {},
            }
        }
        const syn = p.lower.expression(node, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.select_item),
        };
        const expr = parser.bindSyntax(p.arena, syn, meta, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnknownColumn => return error.UnknownColumn,
            error.UnsupportedColumnType => return p.no(.column_type),
            error.TypeMismatch => return p.no(.column_type),
            else => return p.no(.select_item),
        };
        return p.valueOf(expr, meta);
    }

    fn valueOf(p: *Planner, expr: ast.Expr, meta: *const schema.FileMetaData) PlanError!BoundItem {
        switch (expr) {
            .col_ref => |c_ref| return .{ .value = .{ .leaf = @intCast(c_ref.col_idx) }, .ty = try typeOfBound(p, expr, meta) },
            .literal => return .{ .value = .{ .constant = try constOf(p, expr) }, .ty = try typeOfBound(p, expr, meta) },
            .call => |call| {
                if (call.lenient) return p.no(.select_item);
                if (isCast(call.func)) {
                    const arg = call.args[0].*;
                    if (arg == .literal) return .{ .value = .{ .constant = try constOf(p, expr) }, .ty = try typeOfBound(p, expr, meta) };
                    if (arg == .col_ref) {
                        const from = try typeOfBound(p, arg, meta);
                        const to = try typeOfBound(p, expr, meta);
                        if (!castWidens(from, to)) return p.no(.column_type);
                        return .{
                            .value = .{ .cast = .{ .leaf = @intCast(arg.col_ref.col_idx), .to = to } },
                            .ty = to,
                        };
                    }
                }
                return p.no(.select_item);
            },
            else => return p.no(.select_item),
        }
    }

    fn meet(p: *Planner, have: ?plan.Type, got: plan.Type) PlanError!plan.Type {
        const a = have orelse return got;
        if (a.eql(got)) return a;
        if (a == .int and got == .int) return .{ .int = ast.IntType.combine(a.int, got.int) };
        if (a == .decimal and got == .decimal) {
            if (a.decimal.scale != got.decimal.scale) return p.no(.arm_types);
            return .{ .decimal = .{
                .precision = @max(a.decimal.precision, got.decimal.precision),
                .scale = a.decimal.scale,
            } };
        }
        return p.no(.arm_types);
    }

    fn fillFiles(p: *Planner, sel: anytype, rels: []plan.Relation) PlanError!void {
        for (p.rels.items, rels) |written, *rel| {
            if (written.cte) continue;
            var names: std.ArrayList([]const u8) = .empty;
            try p.collectFileNames(sel, written.qualifier, &names);
            const meta = p.sources.meta(rel.arms[0].source);
            const types = try p.arena.alloc(plan.Type, names.items.len);
            const values = try p.arena.alloc(plan.Value, names.items.len);
            for (names.items, types, values) |name, *ty, *val| {
                const leaf = metadata.resolveColumn(meta, name) catch return error.UnknownColumn;
                const elem = metadata.leafSchemaElement(meta, leaf) orelse return error.UnknownColumn;
                ty.* = try typeOfElem(p, elem);
                val.* = .{ .leaf = @intCast(leaf) };
            }
            const arms = try p.arena.alloc(plan.Arm, 1);
            arms[0] = rel.arms[0];
            arms[0].values = values;
            rel.names = names.items;
            rel.types = types;
            rel.arms = arms;
        }
    }

    fn collectFileNames(p: *Planner, sel: anytype, qualifier: []const u8, names: *std.ArrayList([]const u8)) PlanError!void {
        if (sel.from) |from_node| try p.walkJoinKeys(from_node, qualifier, names);
        if (sel.where) |w| try p.walkCols(w, qualifier, names);
        for (0..@intCast(sel.group_by.count)) |i| if (nodeOf(sel.group_by.items[i])) |g| try p.walkCols(g, qualifier, names);
        for (0..@intCast(sel.result_columns.count)) |i| if (nodeOf(sel.result_columns.items[i])) |rc| try p.walkCols(rc, qualifier, names);
        if (sel.having) |h| try p.walkCols(h, qualifier, names);
        for (0..@intCast(sel.order_by.count)) |i| if (nodeOf(sel.order_by.items[i])) |o| {
            if (o.kind == c.LP_ORDER_TERM) if (o.u.order_term.expr) |e| try p.walkCols(e, qualifier, names);
        };
    }

    fn walkJoinKeys(p: *Planner, node: *const c.LpNode, qualifier: []const u8, names: *std.ArrayList([]const u8)) PlanError!void {
        if (node.kind != c.LP_JOIN_CLAUSE) return;
        try p.walkJoinKeys(node.u.join.left orelse return, qualifier, names);
        if (node.u.join.on_expr) |on| try p.walkCols(@ptrCast(on), qualifier, names);
    }

    fn walkCols(p: *Planner, node: *const c.LpNode, qualifier: []const u8, names: *std.ArrayList([]const u8)) PlanError!void {
        switch (node.kind) {
            c.LP_RESULT_COLUMN => if (node.u.result_column.expr) |e| try p.walkCols(e, qualifier, names),
            c.LP_EXPR_COLUMN_REF => {
                const ref = &node.u.column_ref;
                if (ref.table == null or ref.column == null) return;
                if (!std.ascii.eqlIgnoreCase(std.mem.span(ref.table), qualifier)) return;
                const name = std.mem.span(ref.column);
                for (names.items) |have| if (std.ascii.eqlIgnoreCase(have, name)) return;
                try names.append(p.arena, try p.text(ref.column));
            },
            c.LP_EXPR_BINARY_OP => {
                if (node.u.binary.left) |l| try p.walkCols(l, qualifier, names);
                if (node.u.binary.right) |r| try p.walkCols(r, qualifier, names);
            },
            c.LP_EXPR_UNARY_OP => if (node.u.unary.operand) |x| try p.walkCols(x, qualifier, names),
            c.LP_EXPR_FUNCTION => {
                for (0..@intCast(node.u.function.args.count)) |i| if (nodeOf(node.u.function.args.items[i])) |a| try p.walkCols(a, qualifier, names);
            },
            c.LP_EXPR_CAST => if (node.u.cast.expr) |e| try p.walkCols(e, qualifier, names),
            c.LP_EXPR_BETWEEN => {
                const b = node.u.between;
                if (b.expr) |e| try p.walkCols(e, qualifier, names);
                if (b.low) |lo| try p.walkCols(lo, qualifier, names);
                if (b.high) |hi| try p.walkCols(hi, qualifier, names);
            },
            c.LP_EXPR_IN => {
                const in = node.u.in;
                if (in.select != null) return p.no(.clause);
                if (in.expr) |e| try p.walkCols(e, qualifier, names);
                for (0..@intCast(in.values.count)) |i| if (nodeOf(in.values.items[i])) |v| try p.walkCols(v, qualifier, names);
            },
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_BLOB, c.LP_EXPR_LITERAL_NULL, c.LP_EXPR_LITERAL_BOOL, c.LP_EXPR_STAR => {},
            else => return p.no(.clause),
        }
    }

    fn bindJoins(p: *Planner, from_node: *const c.LpNode, rels: []plan.Relation) PlanError![]const plan.Join {
        var list: std.ArrayList(plan.Join) = .empty;
        try p.collectJoins(from_node, rels, &list);
        return list.items;
    }

    fn collectJoins(p: *Planner, node: *const c.LpNode, rels: []plan.Relation, list: *std.ArrayList(plan.Join)) PlanError!void {
        if (node.kind != c.LP_JOIN_CLAUSE) return;
        try p.collectJoins(node.u.join.left orelse return p.no(.from), rels, list);
        const on = node.u.join.on_expr orelse return p.no(.join_kind);
        const on_node: *const c.LpNode = @ptrCast(on);
        if (on_node.kind != c.LP_EXPR_BINARY_OP or on_node.u.binary.op != c.LP_OP_EQ) return p.no(.join_condition);
        const a = try p.joinKey(rels, on_node.u.binary.left orelse return p.no(.join_condition));
        const b = try p.joinKey(rels, on_node.u.binary.right orelse return p.no(.join_condition));
        if (a.rel == b.rel) return p.no(.join_condition);
        const fact = rels[0].id;
        const probe, const dim = if (a.rel == fact) .{ a, b } else if (b.rel == fact) .{ b, a } else return p.no(.join_shape);
        try p.checkJoinKeys(rels, probe, dim);
        if (probe.ty != .int or dim.ty != .int) return p.no(.key_type);
        // A dimension build is selective: the worked example marks both returns_netted joins so, store unfiltered.
        const selective = dim.rel != fact;
        try list.append(p.arena, .{
            .probe = .{ .producer = plan.bindingId(probe.rel), .col_idx = probe.pos, .sql = probe.ty.int, .op = probe.op },
            .build = .{ .producer = plan.bindingId(dim.rel), .col_idx = dim.pos, .sql = dim.ty.int, .op = dim.op },
            .selective = selective,
        });
    }

    /// Shipping's join-key rule (`sql_join_run.validateEdges`): `resolvePair`, then `isKeyable`.
    fn checkJoinKeys(p: *Planner, rels: []plan.Relation, probe: KeyAt, dim: KeyAt) PlanError!void {
        const l_elem = try p.keyElem(rels, probe);
        const r_elem = try p.keyElem(rels, dim);
        _ = hash_join.KeySpec.resolvePair(l_elem, r_elem) catch {
            if (!hash_join.KeySpec.isKeyable(l_elem)) return error.JoinKeyType;
            if (!hash_join.KeySpec.isKeyable(r_elem)) return error.JoinKeyType;
            return error.JoinKeyTypeMismatch;
        };
    }

    fn keyElem(p: *Planner, rels: []plan.Relation, at: KeyAt) PlanError!schema.SchemaElement {
        const rel = rels[plan.relIndex(at.rel)];
        const arm = rel.arms[0];
        return switch (arm.values[at.pos]) {
            .leaf => |leaf| metadata.leafSchemaElement(p.sources.meta(arm.source), leaf) orelse error.UnknownColumn,
            .cast, .constant => elemOf(rel.names[at.pos], rel.types[at.pos]),
        };
    }

    const KeyAt = struct { rel: plan.Rel, pos: u32, ty: plan.Type, op: bound_key.Op };

    fn joinKey(p: *Planner, rels: []plan.Relation, node: *const c.LpNode) PlanError!KeyAt {
        const parsed = keyOperand(node) orelse return p.no(.key_expression);
        const ref = try p.colRef(rels, parsed.col);
        return .{ .rel = ref.rel, .pos = ref.pos, .ty = rels[plan.relIndex(ref.rel)].types[ref.pos], .op = parsed.op };
    }

    fn colRef(p: *Planner, rels: []plan.Relation, node: *const c.LpNode) PlanError!plan.Ref {
        if (node.kind != c.LP_EXPR_COLUMN_REF) return p.no(.column);
        const ref = &node.u.column_ref;
        if (ref.schema != null or ref.table == null or ref.column == null) return p.no(.column);
        const qualifier = std.mem.span(ref.table);
        const name = std.mem.span(ref.column);
        for (rels) |rel| {
            if (!std.ascii.eqlIgnoreCase(rel.qualifier, qualifier)) continue;
            for (rel.names, 0..) |n, i| if (std.ascii.eqlIgnoreCase(n, name))
                return .{ .rel = rel.id, .pos = @intCast(i) };
            return error.UnknownColumn;
        }
        return p.no(.column);
    }

    fn pushWhere(p: *Planner, where: ?*c.LpNode, rels: []plan.Relation) PlanError!void {
        const w = where orelse return;
        const pred = p.lower.predicate(w, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.predicate),
        };
        var conjuncts: std.ArrayList(syntax.Predicate) = .empty;
        try splitAnd(p.arena, pred, &conjuncts);
        for (conjuncts.items) |conj| {
            const rel_i = try p.conjunctRel(rels, conj);
            try p.pushConjunct(&rels[rel_i], conj);
        }
    }

    fn conjunctRel(p: *Planner, rels: []plan.Relation, pred: syntax.Predicate) PlanError!usize {
        var seen: ?usize = null;
        try p.predRels(rels, pred, &seen);
        return seen orelse p.no(.where_scope);
    }

    fn predRels(p: *Planner, rels: []plan.Relation, pred: syntax.Predicate, seen: *?usize) PlanError!void {
        switch (pred) {
            .and_, .or_ => |terms| for (terms) |t| try p.predRels(rels, t, seen),
            .not_ => |inner| try p.predRels(rels, inner.*, seen),
            .comparison => |c_mp| try p.nameRel(rels, c_mp.operand.column, seen),
            .null_check => |n| try p.nameRel(rels, n.column, seen),
            .like => |l| try p.nameRel(rels, l.column, seen),
            .in_list => |l| try p.nameRel(rels, l.operand.column, seen),
            .between => |b| try p.nameRel(rels, b.operand.column, seen),
            .boolean => |n| try p.nameRel(rels, n, seen),
            .expr_compare => |e| {
                try p.exprRels(rels, e.left.*, seen);
                try p.exprRels(rels, e.right.*, seen);
            },
            else => return p.no(.where_scope),
        }
    }

    fn exprRels(p: *Planner, rels: []plan.Relation, expr: syntax.Expr, seen: *?usize) PlanError!void {
        switch (expr) {
            .column => |n| try p.nameRel(rels, n, seen),
            .negate => |x| try p.exprRels(rels, x.*, seen),
            .plus => |x| try p.exprRels(rels, x.*, seen),
            .binary => |b| {
                try p.exprRels(rels, b.left.*, seen);
                try p.exprRels(rels, b.right.*, seen);
            },
            .call => |c_all| for (c_all.args) |a| try p.exprRels(rels, a.*, seen),
            else => {},
        }
    }

    fn nameRel(p: *Planner, rels: []plan.Relation, raw: []const u8, seen: *?usize) PlanError!void {
        const dot = std.mem.indexOfScalar(u8, raw, '.') orelse return p.no(.column);
        const qualifier = raw[0..dot];
        const idx = for (rels, 0..) |rel, i| {
            if (std.ascii.eqlIgnoreCase(rel.qualifier, qualifier)) break i;
        } else return p.no(.column);
        if (seen.*) |s| if (s != idx) return p.no(.where_scope);
        seen.* = idx;
    }

    fn pushConjunct(p: *Planner, rel: *plan.Relation, conj: syntax.Predicate) PlanError!void {
        const arms = @constCast(rel.arms);
        for (arms) |*arm| {
            const rewritten = try p.rewritePred(rel, arm, conj);
            switch (rewritten) {
                .true_ => {},
                .false_ => arm.empty = true,
                .pred => |pred| {
                    const meta = p.sources.meta(arm.source);
                    const bound = filter_parser.bindSyntax(p.arena, pred, meta, null) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        error.UnknownColumn => return error.UnknownColumn,
                        else => return p.no(.predicate),
                    };
                    arm.filter = if (arm.filter) |have| try filter_ast.join(p.arena, true, &.{ have, bound }) else bound;
                },
            }
        }
    }

    const Fold = union(enum) { true_, false_, pred: syntax.Predicate };

    fn rewritePred(p: *Planner, rel: *const plan.Relation, arm: *const plan.Arm, pred: syntax.Predicate) PlanError!Fold {
        switch (pred) {
            .comparison => |cmp| {
                const pos = try p.relPos(rel, cmp.operand.column);
                return switch (arm.values[pos]) {
                    .leaf => |leaf| .{ .pred = .{ .comparison = .{
                        .operand = .{ .column = try p.leafName(arm.source, leaf) },
                        .op = cmp.op,
                        .value = cmp.value,
                    } } },
                    .cast => |c_ast| .{ .pred = .{ .comparison = .{
                        .operand = .{ .column = try p.leafName(arm.source, c_ast.leaf) },
                        .op = cmp.op,
                        .value = cmp.value,
                    } } },
                    .constant => |k| foldConst(p, k, cmp.op, cmp.value),
                };
            },
            else => return p.no(.where_scope),
        }
    }

    fn relPos(p: *Planner, rel: *const plan.Relation, raw: []const u8) PlanError!usize {
        const name = if (std.mem.indexOfScalar(u8, raw, '.')) |dot| raw[dot + 1 ..] else raw;
        for (rel.names, 0..) |n, i| if (std.ascii.eqlIgnoreCase(n, name)) return i;
        _ = p;
        return error.UnknownColumn;
    }

    fn leafName(p: *Planner, src: plan.Source, leaf: u32) PlanError![]const u8 {
        const meta = p.sources.meta(src);
        return (try metadata.leafPath(p.arena, meta, leaf)) orelse error.UnknownColumn;
    }

    fn groups(p: *Planner, sel: anytype, rels: []plan.Relation) PlanError![]const plan.Ref {
        const n: usize = @intCast(sel.group_by.count);
        if (n == 0) {
            // No GROUP BY: every select item must be an aggregate.
            for (0..@intCast(sel.result_columns.count)) |i| {
                const rc = nodeOf(sel.result_columns.items[i]) orelse return p.no(.select_item);
                const node = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse return p.no(.select_item) else rc;
                if (!sql_parser.isAggregateCall(node) and !isPostAgg(node)) return p.no(.group_by);
            }
            return &.{};
        }
        const out = try p.arena.alloc(plan.Ref, n);
        for (out, 0..) |*g, i| g.* = try p.colRef(rels, nodeOf(sel.group_by.items[i]) orelse return p.no(.group_by));
        return out;
    }

    fn bindKeys(p: *Planner, rels: []plan.Relation, grouped: []const plan.Ref, row: *const schema.FileMetaData) PlanError![]const ast.Expr {
        const keys = try p.arena.alloc(ast.Expr, grouped.len);
        for (grouped, keys) |g, *k| {
            const rel = rels[plan.relIndex(g.rel)];
            const name = try std.fmt.allocPrint(p.arena, "{s}.{s}", .{ rel.qualifier, rel.names[g.pos] });
            k.* = parser.bindSyntax(p.arena, .{ .column = name }, row, null) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.UnknownColumn => return error.UnknownColumn,
                error.UnsupportedColumnType => return p.no(.column_type),
                else => return p.no(.column_type),
            };
        }
        return keys;
    }

    fn finish(
        p: *Planner,
        sel: anytype,
        rels: []plan.Relation,
        joins: []const plan.Join,
        grouped: []const plan.Ref,
        row: *const schema.FileMetaData,
        keys: []const ast.Expr,
    ) PlanError!plan.Plan {
        const n: usize = @intCast(sel.result_columns.count);
        if (n == 0) return p.no(.select_item);
        for (0..@intCast(sel.order_by.count)) |i| if (nodeOf(sel.order_by.items[i])) |o| try p.refuseDistinct(o);
        var hidden: std.ArrayList(ast.SelectColumn) = .empty;
        var hidden_nodes: std.ArrayList(*const c.LpNode) = .empty;
        var aggs: std.ArrayList(agg.AggCall) = .empty;
        const select_cols = try p.arena.alloc(ast.SelectColumn, n);
        const nodes = try p.arena.alloc(*const c.LpNode, n);
        for (0..n) |i| {
            var rc: *const c.LpNode = nodeOf(sel.result_columns.items[i]) orelse return p.no(.select_item);
            var alias: ?[]const u8 = null;
            if (rc.kind == c.LP_RESULT_COLUMN) {
                if (rc.u.result_column.alias) |a| alias = try p.text(a);
                rc = rc.u.result_column.expr orelse return p.no(.select_item);
            }
            nodes[i] = rc;
            try p.refuseDistinct(rc);
            const cli_name = try p.selectName(rc, true);
            // Aliased items keep the written text so HAVING and ORDER BY match `sum(s.v)`.
            const written = if (alias == null) cli_name else try p.selectName(rc, false);
            if (sql_parser.isAggregateCall(rc)) {
                const call = try p.aggCall(rc, row, alias, cli_name, false);
                try aggs.append(p.arena, call);
                select_cols[i] = .{ .expr = written, .alias = alias, .role = .agg };
            } else if (rc.kind == c.LP_EXPR_COLUMN_REF) {
                const ref = try p.colRef(rels, rc);
                const at = for (grouped, 0..) |g, gi| {
                    if (g.rel == ref.rel and g.pos == ref.pos) break gi;
                } else return p.no(.group_by);
                select_cols[i] = .{
                    .expr = written,
                    .alias = alias,
                    .role = .key,
                    .bound_expr = keys[at],
                };
            } else if (isPostAgg(rc)) {
                select_cols[i] = .{ .expr = written, .alias = alias, .role = .derived };
            } else return p.no(.select_item);
        }
        for (select_cols, 0..) |*sc, i| if (sc.role == .derived) {
            sc.post = try p.postExpr(nodes[i], row, &aggs, &hidden, &hidden_nodes, n);
        };
        const post_hidden = hidden.items.len;
        var post: sql_parser.PostArena = .{ .allocator = p.arena };
        var result_order = sql_parser.resultOrder(
            p.arena,
            sel,
            p.lp,
            select_cols,
            true,
            grouped.len != 0,
            &hidden,
            &p.lower,
            &post,
        ) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.OrderByNotSupported => return p.no(.order_key),
            error.LimitNotSupported => return p.no(.clause),
            error.ColumnMustBeGrouped => return p.no(.group_by),
            else => return p.no(.order_key),
        };
        if (sel.having) |having| {
            try p.refuseDistinct(having);
            const arena = post.get() catch return error.OutOfMemory;
            var ctx: sql_parser.HavingBuilder(@TypeOf(sel)) = .{
                .allocator = p.arena,
                .arena = arena,
                .sel = sel,
                .lp_arena = p.lp,
                .select_cols = select_cols,
                .has_group_by = grouped.len != 0,
                .hidden = &hidden,
                .lower = &p.lower,
                .post = &post,
            };
            const tree = arena.create(ast.Having) catch return error.OutOfMemory;
            tree.* = ctx.build(@constCast(having), 0) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.clause),
            };
            result_order.having = tree;
        }
        var any_derived = false;
        for (select_cols) |sc| any_derived = any_derived or sc.role == .derived;
        for (hidden.items) |h| any_derived = any_derived or h.role == .derived;
        result_order.post = any_derived;
        result_order.hidden = hidden.items;
        for (hidden.items[0..post_hidden], hidden_nodes.items) |h, node|
            try aggs.append(p.arena, try p.aggCall(node, row, h.alias, h.alias orelse try p.selectName(node, true), true));
        if (p.lower.hidden.items.len != hidden.items.len - post_hidden) return p.no(.clause);
        for (hidden.items[post_hidden..], p.lower.hidden.items, 0..) |*h, node, hi| switch (h.role) {
            .agg => {
                const alias = h.alias orelse try std.fmt.allocPrint(p.arena, "{s}{d}", .{ sql_parser.hidden_alias, hi });
                h.alias = alias;
                try aggs.append(p.arena, try p.aggCall(node, row, alias, alias, true));
            },
            .key => {
                if (node.kind != c.LP_EXPR_COLUMN_REF) return p.no(.group_by);
                const ref = try p.colRef(rels, node);
                const at = for (grouped, 0..) |g, gi| {
                    if (g.rel == ref.rel and g.pos == ref.pos) break gi;
                } else return p.no(.group_by);
                h.bound_expr = keys[at];
            },
            .derived => {},
            else => return p.no(.select_item),
        };
        const sources = try p.arena.alloc(?schema.SchemaElement, aggs.items.len);
        var slots: usize = 0;
        for (select_cols) |sc| slots += @intFromBool(sc.role != .derived);
        for (hidden.items) |sc| slots += @intFromBool(sc.role != .derived);
        const raw_types = try p.arena.alloc(scan.GroupColType, slots);
        var raw_i: usize = 0;
        var call_i: usize = 0;
        for (select_cols) |sc| {
            if (sc.role == .derived) continue;
            if (sc.role == .agg) {
                sources[call_i] = owner_support.passThroughSource(aggs.items[call_i], row);
                raw_types[raw_i] = scan.GroupColType.ofAgg(aggs.items[call_i], sources[call_i]);
                call_i += 1;
            } else raw_types[raw_i] = groupType(try typeOfBound(p, sc.bound_expr.?, row));
            raw_i += 1;
        }
        for (hidden.items) |sc| {
            if (sc.role == .derived) continue;
            if (sc.role == .agg) {
                sources[call_i] = owner_support.passThroughSource(aggs.items[call_i], row);
                raw_types[raw_i] = scan.GroupColType.ofAgg(aggs.items[call_i], sources[call_i]);
                call_i += 1;
            } else raw_types[raw_i] = groupType(try typeOfBound(p, sc.bound_expr.?, row));
            raw_i += 1;
        }
        const bound_outputs = try p.boundOutputs(select_cols, hidden.items, keys);
        _ = result_program.PostPlan.init(p.arena, select_cols, result_order, raw_types[0..raw_i], aggs.items, sources) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.TypeMismatch, error.HavingTypeMismatch => return p.no(.column_type),
            error.DecimalScaleTooLarge, error.AvgDecimalScaleTooLarge => return p.no(.decimal_width),
            else => return p.no(.select_item),
        };
        var order_total = grouped.len != 0 and result_order.keys.len != 0;
        if (order_total) {
            var seen = try p.arena.alloc(bool, grouped.len);
            @memset(seen, false);
            for (result_order.keys) |k| if (k.column < select_cols.len) {
                const sc = select_cols[k.column];
                if (sc.role != .key) continue;
                const bound = sc.bound_expr orelse continue;
                for (keys, 0..) |key, ki| if (key.eql(bound)) {
                    seen[ki] = true;
                };
            };
            for (seen) |s| if (!s) {
                order_total = false;
            };
        }
        return .{
            .relations = rels,
            .fact = rels[0].id,
            .joins = joins,
            .row = row,
            .keys = keys,
            .aggregate = .{
                .calls = aggs.items,
                .keys = if (keys.len == 0) null else keys,
                .outputs = bound_outputs,
                .filter = null,
            },
            .agg_sources = sources,
            .select = select_cols,
            .result_order = result_order,
            .order_total = order_total,
        };
    }

    fn boundOutputs(p: *Planner, select_cols: []const ast.SelectColumn, hidden: []const ast.SelectColumn, keys: []const ast.Expr) PlanError![]const scan.scan_types.BoundOutputColumn {
        var slots: usize = 0;
        for (select_cols) |sc| slots += @intFromBool(sc.role != .derived);
        for (hidden) |sc| slots += @intFromBool(sc.role != .derived);
        const bound = try p.arena.alloc(scan.scan_types.BoundOutputColumn, slots);
        var next_agg: usize = 0;
        var at: usize = 0;
        for (0..select_cols.len + hidden.len) |i| {
            const spec = if (i < select_cols.len) select_cols[i] else hidden[i - select_cols.len];
            if (spec.role == .derived) continue;
            const source: scan.scan_types.ColSource = if (spec.role == .agg) blk: {
                next_agg += 1;
                break :blk .{ .agg = next_agg - 1 };
            } else blk: {
                const e = spec.bound_expr orelse return p.no(.group_by);
                for (keys, 0..) |k, ki| if (k.eql(e)) break :blk .{ .key = ki };
                return p.no(.group_by);
            };
            bound[at] = .{ .source = source, .name = if (i >= select_cols.len) "" else spec.alias orelse spec.expr };
            at += 1;
        }
        return bound;
    }

    fn synthMeta(p: *Planner, rels: []plan.Relation) PlanError!*const schema.FileMetaData {
        var n: usize = 0;
        for (rels) |rel| n += rel.names.len;
        const elems = try p.arena.alloc(schema.SchemaElement, n + 1);
        elems[0] = .{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = @intCast(n),
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        var i: usize = 1;
        for (rels) |rel| for (rel.names, rel.types) |name, ty| {
            elems[i] = elemOf(try std.fmt.allocPrint(p.arena, "{s}.{s}", .{ rel.qualifier, name }), ty);
            i += 1;
        };
        const meta = try p.arena.create(schema.FileMetaData);
        meta.* = .{
            .version = 1,
            .schema = .fromOwnedSlice(elems),
            .num_rows = 0,
            .created_by = null,
            .row_groups = .empty,
        };
        return meta;
    }

    fn refuseDistinct(p: *Planner, node: *const c.LpNode) PlanError!void {
        const saved = sql_parser.diagnostic_fn;
        sql_parser.diagnostic_fn = sql_parser.muteDiagnostics;
        defer sql_parser.diagnostic_fn = saved;
        sql_parser.refuseFuncDistinct(node) catch |err| switch (err) {
            error.QueryTooDeep => return p.no(.clause),
            else => return err,
        };
    }

    /// Probe is FROM's first table, the fact this route streams. A build column whose name the probe table
    /// has, or another build publishes, is renamed by shipping; an unaliased expression that reads it needs AS.
    fn refuseJoinAlias(p: *Planner, root: *const c.LpNode, rels: []plan.Relation) PlanError!void {
        const refs = sql_join.columnRefs(@constCast(root), p.arena) catch return error.OutOfMemory;
        var published = try p.arena.alloc(std.ArrayList([]const u8), rels.len);
        @memset(published, .empty);
        for (refs) |ref| {
            const at = p.relOf(rels, ref) orelse continue;
            if (at == 0) continue;
            const name = std.mem.span(ref.u.column_ref.column);
            var seen = false;
            for (published[at].items) |have| if (std.ascii.eqlIgnoreCase(have, name)) {
                seen = true;
            };
            if (!seen) try published[at].append(p.arena, name);
        }
        const sel = root.u.select;
        for (0..@intCast(sel.result_columns.count)) |i| {
            var rc: *const c.LpNode = nodeOf(sel.result_columns.items[i]) orelse continue;
            var aliased = false;
            if (rc.kind == c.LP_RESULT_COLUMN) {
                aliased = rc.u.result_column.alias != null;
                rc = rc.u.result_column.expr orelse continue;
            }
            if (aliased or rc.kind == c.LP_EXPR_COLUMN_REF) continue;
            for (sql_join.columnRefs(@constCast(rc), p.arena) catch return error.OutOfMemory) |ref| {
                const at = p.relOf(rels, ref) orelse continue;
                if (at == 0) continue;
                const name = std.mem.span(ref.u.column_ref.column);
                if (try p.relHas(rels[0], name)) return error.JoinColumnNeedsAlias;
                for (published, 0..) |names, e| if (e != 0 and e != at) {
                    for (names.items) |y| if (std.ascii.eqlIgnoreCase(name, y)) return error.JoinColumnNeedsAlias;
                };
            }
        }
    }

    fn relOf(p: *Planner, rels: []plan.Relation, ref: *const c.LpNode) ?usize {
        _ = p;
        if (ref.kind != c.LP_EXPR_COLUMN_REF) return null;
        const table = ref.u.column_ref.table orelse return null;
        if (ref.u.column_ref.column == null) return null;
        const q = std.mem.span(table);
        for (rels, 0..) |rel, i| if (std.ascii.eqlIgnoreCase(rel.qualifier, q)) return i;
        return null;
    }

    fn relHas(p: *Planner, rel: plan.Relation, name: []const u8) PlanError!bool {
        const written = p.rels.items[plan.relIndex(rel.id)];
        if (written.cte) {
            for (rel.names) |n| if (std.ascii.eqlIgnoreCase(n, name)) return true;
            return false;
        }
        const meta = p.sources.meta(rel.arms[0].source);
        for (0..metadata.leafCount(meta)) |i| {
            const path = (try metadata.leafPath(p.arena, meta, i)) orelse continue;
            if (std.ascii.eqlIgnoreCase(path, name)) return true;
        }
        return false;
    }

    /// Shipping SELECT names an item with `sql_parser.selectColumn`. The join drops table qualifiers first, so
    /// `sum(s.amount)` is named `sum(amount)`.
    fn selectName(p: *Planner, node: *const c.LpNode, strip: bool) PlanError![]const u8 {
        const named: *c.LpNode = if (strip) blk: {
            const clone: *c.LpNode = c.lp_node_clone(p.lp, @constCast(node)) orelse return error.OutOfMemory;
            dropQualifiers(clone);
            break :blk clone;
        } else @constCast(node);
        var col: ast.SelectColumn = .{ .expr = "" };
        sql_parser.selectColumn(named, p.lp, p.arena, &col) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.select_item),
        };
        return col.expr;
    }

    fn aggCall(p: *Planner, node: *const c.LpNode, synth: *const schema.FileMetaData, alias: ?[]const u8, display: []const u8, post: bool) PlanError!agg.AggCall {
        var syn = p.lower.aggregate(node, alias, display) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.select_item),
        };
        if (post and syn.func == .avg) syn.state = true;
        return parser.bindAggSyntax(p.arena, syn, synth, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnknownColumn => return error.UnknownColumn,
            error.UnsupportedAggType => return error.UnsupportedAggType,
            error.UnsupportedColumnType, error.TypeMismatch => return p.no(.column_type),
            else => return p.no(.select_item),
        };
    }

    fn postExpr(
        p: *Planner,
        node: *const c.LpNode,
        synth: *const schema.FileMetaData,
        aggs: *std.ArrayList(agg.AggCall),
        hidden: *std.ArrayList(ast.SelectColumn),
        hidden_nodes: *std.ArrayList(*const c.LpNode),
        n_select: usize,
    ) PlanError!*const ast.PostExpr {
        const out = try p.arena.create(ast.PostExpr);
        out.* = switch (node.kind) {
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => .{ .number = try p.text(node.u.literal.value) },
            c.LP_EXPR_UNARY_OP => blk: {
                const operand = node.u.unary.operand orelse return p.no(.select_item);
                if (node.u.unary.op == c.LP_UOP_MINUS) break :blk .{ .neg = try p.postExpr(operand, synth, aggs, hidden, hidden_nodes, n_select) };
                if (node.u.unary.op == c.LP_UOP_PLUS) return p.postExpr(operand, synth, aggs, hidden, hidden_nodes, n_select);
                return p.no(.select_item);
            },
            c.LP_EXPR_BINARY_OP => .{ .binary = .{
                .op = switch (node.u.binary.op) {
                    c.LP_OP_ADD => .add,
                    c.LP_OP_SUB => .sub,
                    c.LP_OP_MUL => .mul,
                    c.LP_OP_DIV => .div,
                    else => return p.no(.select_item),
                },
                .left = try p.postExpr(node.u.binary.left orelse return p.no(.select_item), synth, aggs, hidden, hidden_nodes, n_select),
                .right = try p.postExpr(node.u.binary.right orelse return p.no(.select_item), synth, aggs, hidden, hidden_nodes, n_select),
            } },
            c.LP_EXPR_FUNCTION => blk: {
                if (!sql_parser.isAggregateCall(node)) return p.no(.select_item);
                const name = try p.text(node.u.function.name orelse return p.no(.select_item));
                const mean = std.ascii.eqlIgnoreCase(name, "avg");
                const at = hidden.items.len;
                try hidden.append(p.arena, .{ .expr = name, .role = .agg });
                try hidden_nodes.append(p.arena, node);
                break :blk .{ .col = .{ .column = n_select + at, .mean = mean } };
            },
            else => return p.no(.select_item),
        };
        return out;
    }

    fn declineScaleNarrow(p: *Planner, node: *const c.LpNode) PlanError!void {
        const child = node.u.cast.expr orelse return;
        const src = p.lower.constant(child) catch return;
        const dst = p.lower.constant(node) catch return;
        const src_scale = constScale(src) orelse return;
        const dst_scale = constScale(dst) orelse return;
        if (src_scale > dst_scale) return p.no(.column_type);
    }
};

fn readsColumn(node: *const c.LpNode) bool {
    if (node.kind == c.LP_EXPR_COLUMN_REF) return true;
    if (node.kind == c.LP_EXPR_CAST) if (node.u.cast.expr) |x| return readsColumn(x);
    if (node.kind == c.LP_EXPR_UNARY_OP) if (node.u.unary.operand) |x| return readsColumn(x);
    if (node.kind == c.LP_EXPR_BINARY_OP) {
        if (node.u.binary.left) |x| if (readsColumn(x)) return true;
        if (node.u.binary.right) |x| if (readsColumn(x)) return true;
    }
    return false;
}

fn isCast(func: ast.Func) bool {
    return switch (func) {
        .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_dec, .cast_double => true,
        else => false,
    };
}

fn heldType(elem: schema.SchemaElement) plan.Type {
    return switch (elem.type orelse .BYTE_ARRAY) {
        .INT32 => .{ .int = .i32 },
        .INT64, .INT96 => .{ .int = .i64 },
        .FLOAT, .DOUBLE => .double,
        else => .text,
    };
}

fn typeOfElem(p: *Planner, elem: schema.SchemaElement) PlanError!plan.Type {
    // INT96 is a timestamp the frozen CLI answers; exactKind would otherwise call it DECIMAL(38,0).
    if (elem.type == .INT96) return p.cannotRun(heldType(elem));
    if (decimal_mod.exactKind(&elem)) |k| {
        if (!ast.Dec.valid(k.precision, k.scale)) return error.InvalidDecimalType;
        return .{ .decimal = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) } };
    }
    if (ast.IntType.ofElement(elem)) |t| return .{ .int = t };
    if (elem.effectiveLogicalType()) |lt| switch (lt) {
        .DATE, .TIME, .TIMESTAMP => return p.cannotRun(heldType(elem)),
        else => {},
    };
    const phys = elem.type orelse return error.UnsupportedColumnType;
    return switch (phys) {
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => .text,
        .FLOAT, .DOUBLE => .double,
        .BOOLEAN, .INT32, .INT64 => p.cannotRun(heldType(elem)),
        else => error.UnsupportedColumnType,
    };
}

fn typeOfBound(p: *Planner, expr: ast.Expr, meta: *const schema.FileMetaData) PlanError!plan.Type {
    return switch (expr) {
        .col_ref => |c_ref| typeOfElem(p, metadata.leafSchemaElement(meta, c_ref.col_idx) orelse return error.UnknownColumn),
        .literal => |lit| switch (lit) {
            .i64 => |v| .{ .int = if (std.math.cast(i32, v) != null) .i32 else .i64 },
            .dec => |d| .{ .decimal = d.spec },
            .str => .text,
            .f64 => .double,
            else => try p.cannotRun(.text),
        },
        .binop, .call, .case_ => switch (expr.typeOf()) {
            .dec => .{ .decimal = expr.decSpec() orelse return try p.cannotRun(.text) },
            .f64 => .double,
            .str => .text,
            .i64 => .{ .int = switch (expr) {
                .call => |call| call.int orelse .i64,
                else => .i64,
            } },
        },
    };
}

fn constOf(p: *Planner, expr: ast.Expr) PlanError!plan.Const {
    const lit: ast.Literal = switch (expr) {
        .literal => |l| l,
        else => return p.no(.column_type),
    };
    return switch (lit) {
        .i64 => |v| .{ .int = v },
        .dec => |d| .{ .decimal = .{ .unscaled = d.unscaled, .spec = d.spec } },
        .str => |s| .{ .text = s },
        .null_ => .null,
        else => p.no(.column_type),
    };
}

fn constScale(folded: anytype) ?u32 {
    return switch (folded) {
        .int, .typed_int => 0,
        .dec => |d| d.scale,
        .typed_dec => |d| d.v.scale,
        else => null,
    };
}

fn constItem(p: *Planner, folded: anytype) PlanError!Planner.BoundItem {
    switch (folded) {
        .int => |i| {
            const v = std.math.cast(i64, i.v) orelse return p.no(.column_type);
            return .{ .value = .{ .constant = .{ .int = v } }, .ty = .{ .int = if (i.width == .i32) .i32 else .i64 } };
        },
        .typed_int => |i| {
            const v = std.math.cast(i64, i.v) orelse return p.no(.column_type);
            return .{ .value = .{ .constant = .{ .int = v } }, .ty = .{ .int = i.type } };
        },
        .dec => |d| return decimalItem(p, d.mant, d.scale, std.math.cast(u8, d.digits()) orelse return p.no(.column_type)),
        .typed_dec => |d| return decimalItem(p, d.v.mant, d.v.scale, d.precision),
        .text => |s| return .{ .value = .{ .constant = .{ .text = try p.arena.dupe(u8, s) } }, .ty = .text },
        else => return p.no(.column_type),
    }
}

fn decimalItem(p: *Planner, mant: i256, scale: u32, precision: u8) PlanError!Planner.BoundItem {
    const unscaled = std.math.cast(i128, mant) orelse return p.no(.column_type);
    const sc = std.math.cast(u8, scale) orelse return p.no(.column_type);
    const digits: u8 = if (precision == 0) 1 else precision;
    if (!ast.Dec.valid(digits, sc)) return p.no(.column_type);
    return .{
        .value = .{ .constant = .{ .decimal = .{ .unscaled = unscaled, .spec = .{ .precision = digits, .scale = sc } } } },
        .ty = .{ .decimal = .{ .precision = digits, .scale = sc } },
    };
}

const KeyOperand = struct { col: *const c.LpNode, op: bound_key.Op };

fn integerLit(node: *const c.LpNode) ?i64 {
    if (node.kind != c.LP_EXPR_LITERAL_INT or node.u.literal.value == null) return null;
    return std.fmt.parseInt(i64, std.mem.span(node.u.literal.value), 10) catch null;
}

/// `q.col`, `q.col + k`, `k + q.col` and `q.col - k`. `k - q.col` is another expression, not an offset.
fn keyOperand(node: *const c.LpNode) ?KeyOperand {
    if (node.kind == c.LP_EXPR_COLUMN_REF) return .{ .col = node, .op = .column };
    if (node.kind != c.LP_EXPR_BINARY_OP) return null;
    const bin = &node.u.binary;
    const left: *const c.LpNode = bin.left orelse return null;
    const right: *const c.LpNode = bin.right orelse return null;
    const col_node, const k = if (integerLit(right)) |k| .{ left, k } else if (bin.op == c.LP_OP_ADD)
        .{ right, integerLit(left) orelse return null }
    else
        return null;
    if (col_node.kind != c.LP_EXPR_COLUMN_REF) return null;
    const op: bound_key.Op = switch (bin.op) {
        c.LP_OP_ADD => .{ .add = k },
        c.LP_OP_SUB => .{ .sub = k },
        else => return null,
    };
    return .{ .col = col_node, .op = op };
}

fn intDigits(t: ast.IntType) ?u8 {
    return switch (t) {
        .i8 => 3,
        .i16 => 5,
        .i32 => 10,
        .i64 => 19,
        else => null,
    };
}

/// Whether every value of `from` is a value of `to`: an integer of no more digits, a DECIMAL of no smaller
/// scale with room for the digits before the point, an integer whose digits fit those whole digits, text for text.
fn castWidens(from: plan.Type, to: plan.Type) bool {
    if (from.eql(to)) return true;
    switch (to) {
        .int => |t| {
            if (from != .int) return false;
            const fd = intDigits(from.int) orelse return false;
            const td = intDigits(t) orelse return false;
            return fd <= td;
        },
        .decimal => |d| {
            if (d.scale > d.precision) return false;
            const whole: i32 = d.precision - d.scale;
            if (from == .decimal) {
                const k = from.decimal;
                return k.scale >= 0 and k.scale <= d.scale and k.precision - k.scale <= whole;
            }
            if (from == .int) {
                const digits = intDigits(from.int) orelse return false;
                return digits <= whole;
            }
            return false;
        },
        .text => return from == .text,
        .double => return false,
    }
}

fn intBits(t: ast.IntType) u8 {
    return switch (t) {
        .i8, .u8 => 8,
        .i16, .u16 => 16,
        .i32, .u32 => 32,
        .i64, .u64 => 64,
        .i128 => 128,
    };
}

fn intSigned(t: ast.IntType) bool {
    return switch (t) {
        .i8, .i16, .i32, .i64, .i128 => true,
        .u8, .u16, .u32, .u64 => false,
    };
}

fn splitAnd(arena: std.mem.Allocator, pred: syntax.Predicate, out: *std.ArrayList(syntax.Predicate)) PlanError!void {
    switch (pred) {
        .and_ => |terms| for (terms) |t| try splitAnd(arena, t, out),
        else => try out.append(arena, pred),
    }
}

fn foldConst(p: *Planner, k: plan.Const, op: filter_ast.Operator, lit: syntax.Literal) PlanError!Planner.Fold {
    const left: i128 = switch (k) {
        .int => |v| v,
        .decimal, .text, .null => return p.no(.predicate),
    };
    const right: i128 = switch (lit) {
        .sql_int => |s| std.fmt.parseInt(i64, s, 10) catch return p.no(.predicate),
        .sql_number => |s| std.fmt.parseInt(i128, s, 10) catch return p.no(.predicate),
        else => return p.no(.predicate),
    };
    const ord = std.math.order(left, right);
    const holds = switch (op) {
        .Eq => ord == .eq,
        .NotEq => ord != .eq,
        .Lt => ord == .lt,
        .LtEq => ord != .gt,
        .Gt => ord == .gt,
        .GtEq => ord != .lt,
    };
    return if (holds) .true_ else .false_;
}

fn dropQualifiers(node: *c.LpNode) void {
    const Visit = struct {
        fn enter(_: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            if (n.*.kind == c.LP_EXPR_COLUMN_REF) n.*.u.column_ref.table = null;
            if (n.*.kind == c.LP_EXPR_STAR) n.*.u.star.table = null;
            return 0;
        }
    };
    var visitor: c.LpVisitor = .{ .user_data = null, .enter = Visit.enter, .leave = null };
    _ = c.lp_ast_walk(node, &visitor);
}

fn isPostAgg(node: *const c.LpNode) bool {
    return !sql_parser.isAggregateCall(node) and containsAgg(node);
}

fn containsAgg(node: *const c.LpNode) bool {
    if (sql_parser.isAggregateCall(node)) return true;
    if (node.kind == c.LP_EXPR_BINARY_OP) {
        if (node.u.binary.left) |l| if (containsAgg(l)) return true;
        if (node.u.binary.right) |r| if (containsAgg(r)) return true;
    }
    if (node.kind == c.LP_EXPR_UNARY_OP) if (node.u.unary.operand) |x| return containsAgg(x);
    if (node.kind == c.LP_RESULT_COLUMN) if (node.u.result_column.expr) |e| return containsAgg(e);
    if (node.kind == c.LP_EXPR_FUNCTION) {
        for (0..@intCast(node.u.function.args.count)) |i| if (Planner.nodeOf(node.u.function.args.items[i])) |a| if (containsAgg(a)) return true;
    }
    return false;
}

fn elemOf(name: []const u8, ty: plan.Type) schema.SchemaElement {
    return switch (ty) {
        .int => |t| .{
            .type = if (intBits(t) <= 32) .INT32 else .INT64,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = name,
            .num_children = null,
            .converted_type = switch (t) {
                .i8 => .INT_8,
                .i16 => .INT_16,
                .i32 => .INT_32,
                .i64 => .INT_64,
                .u8 => .UINT_8,
                .u16 => .UINT_16,
                .u32 => .UINT_32,
                .u64 => .UINT_64,
                .i128 => null,
            },
            .logical_type = if (intBits(t) <= 64) .{ .INTEGER = .{ .bitWidth = @intCast(intBits(t)), .isSigned = intSigned(t) } } else null,
            .scale = null,
            .precision = null,
            .field_id = null,
        },
        .decimal => |d| .{
            .type = d.physical(),
            .type_length = if (d.physical() == .FIXED_LEN_BYTE_ARRAY) 16 else null,
            .repetition_type = .OPTIONAL,
            .name = name,
            .num_children = null,
            .converted_type = .DECIMAL,
            .logical_type = .{ .DECIMAL = .{ .scale = d.scale, .precision = d.precision } },
            .scale = d.scale,
            .precision = d.precision,
            .field_id = null,
        },
        .text => .{
            .type = .BYTE_ARRAY,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = name,
            .num_children = null,
            .converted_type = .UTF8,
            .logical_type = .{ .STRING = .{} },
            .scale = null,
            .precision = null,
            .field_id = null,
        },
        .double => .{
            .type = .DOUBLE,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = name,
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        },
    };
}

fn groupType(t: plan.Type) scan.GroupColType {
    return switch (t) {
        .int => .{ .lane = .i64, .nullable = true },
        .decimal => |d| .{ .lane = .dec, .dec = d, .nullable = true },
        .text => .{ .lane = .string, .nullable = true },
        .double => .{ .lane = .f64, .nullable = true },
    };
}

fn releaseParser(lp: *c.arena_t) void {
    if (builtin.is_test) poisonParser(lp);
    c.arena_destroy(lp);
}

/// liteparser's arena is opaque; the layout is arena.c's, used only to overwrite parser bytes in tests.
const ParserBlock = extern struct {
    next: ?*ParserBlock,
    used: usize,
    capacity: usize,
};
const ParserArena = extern struct {
    head: ?*ParserBlock,
    current: ?*ParserBlock,
    default_cap: usize,
    limit: usize,
    charged: usize,
    exceeded: c_int,
};

fn poisonParser(lp: *c.arena_t) void {
    const arena: *ParserArena = @ptrCast(@alignCast(lp));
    var block = arena.head;
    while (block) |b| {
        const data: [*]u8 = @ptrCast(b);
        @memset(data[@sizeOf(ParserBlock)..][0..b.used], 0xA5);
        block = b.next;
    }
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

test "rebuild bind: F12 TINYINT and SMALLINT synth elements keep their integer type" {
    try testing.expectEqual(ast.IntType.i8, ast.IntType.ofElement(elemOf("t", .{ .int = .i8 })).?);
    try testing.expectEqual(ast.IntType.i16, ast.IntType.ofElement(elemOf("s", .{ .int = .i16 })).?);
}
