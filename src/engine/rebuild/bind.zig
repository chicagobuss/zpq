//! Bind SQL to the rebuild's typed plan. `query.zig` runs that plan. Anything outside the shape is declined with a
//! reason; nothing is guessed and nothing falls back to another route.

const std = @import("std");
const builtin = @import("builtin");
const c = @import("liteparser_c");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const sql_join = @import("../../core/expr/sql_join.zig");
const sql_join_stage = @import("../../core/expr/sql_join_stage.zig");
const sql_lower = @import("../../core/expr/sql_lower.zig");
const syntax = @import("../../core/expr/syntax.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const plan = @import("plan.zig");
const inputs = @import("sources.zig");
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
const text_types = @import("../text_types.zig");
const mem_stage = @import("../mem_stage.zig");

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
    /// A column type or conversion the joined row cannot carry exactly.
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

pub const PlanError = anyerror;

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
    p.lower.ilike_escape = select.markers.ilikeEscape();
    return p.build(select.root);
}

const ArmWrite = struct {
    path: []const u8,
    qualifier: []const u8 = "",
    items: []const *const c.LpNode,
    aliases: []const []const u8,
    filter: ?syntax.Predicate,
    where: ?*const c.LpNode = null,
};

const ArmScope = struct {
    path: []const u8,
    qualifier: []const u8,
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
    /// The bound relations, for `tableHas`.
    built: []const plan.Relation = &.{},
    /// The ON conjuncts in FROM order, then the WHERE's: one list, as `sql_join_stage.planWithMetas` reads them.
    conds: std.ArrayList(*c.LpNode) = .empty,
    /// How many of `conds` are ON conjuncts. Inner joins read both kinds alike; an outer join's ON would not be.
    on_len: usize = 0,
    /// Defer a held column decline until shipping has checked the join key types.
    hold_types: bool = false,
    held_column_type: bool = false,
    /// Set while a CTE arm is bound, so `miss` searches that arm's file.
    miss_arm: ?ArmScope = null,

    fn no(p: *Planner, why: Decline) error{RebuildDeclined} {
        p.decline.* = why;
        return error.RebuildDeclined;
    }

    /// Window calls and subqueries are not this slice. Every expression of the parsed tree passes here before binding.
    fn refuseClauses(p: *Planner, root: *const c.LpNode) PlanError!void {
        const Visit = struct {
            hit: bool = false,
            fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
                const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
                const bad = (n.*.kind == c.LP_EXPR_FUNCTION and n.*.u.function.over != null) or
                    n.*.kind == c.LP_EXPR_EXISTS or n.*.kind == c.LP_EXPR_SUBQUERY or
                    (n.*.kind == c.LP_EXPR_IN and n.*.u.in.select != null);
                if (bad) {
                    self.hit = true;
                    return 2;
                }
                return 0;
            }
        };
        var state: Visit = .{};
        var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = null };
        if (c.lp_ast_walk(@constCast(root), &visitor) != 0) return error.OutOfMemory;
        if (state.hit) return p.no(.clause);
    }

    /// UnknownColumn only where the frozen CLI raises it. Grammar text is already dequoted
    /// (`lp_token_dequote`); column names compare exactly, as `metadata.zig` `find` does.
    /// An unknown qualifier or a three-part name declines `.column` before any name is judged.
    fn miss(p: *Planner, node: ?*const c.LpNode) PlanError {
        const n = node orelse return p.no(.column);
        const refs = sql_join.columnRefs(@constCast(n), p.arena) catch return error.OutOfMemory;
        if (refs.len == 0) return p.no(.column);
        for (refs) |ref| {
            if (ref.u.column_ref.schema != null) return p.no(.column);
            if (ref.u.column_ref.column == null) return p.no(.column);
            if (ref.u.column_ref.table) |t| {
                if (!p.qualifierKnown(std.mem.span(t))) return p.no(.column);
            }
        }
        for (refs) |ref| {
            const name = std.mem.span(ref.u.column_ref.column);
            const found = p.nameInScope(name) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.column),
            };
            if (!found) return error.UnknownColumn;
        }
        return p.no(.column);
    }

    fn qualifierKnown(p: *Planner, q: []const u8) bool {
        if (p.miss_arm) |arm| return std.ascii.eqlIgnoreCase(arm.qualifier, q);
        for (p.rels.items) |rel| {
            if (std.ascii.eqlIgnoreCase(rel.qualifier, q)) return true;
        }
        return false;
    }

    fn nameInScope(p: *Planner, name: []const u8) PlanError!bool {
        if (p.miss_arm) |arm| return p.fileHas(try p.sources.identity(arm.path), name, true);
        for (p.rels.items, p.built) |written, rel| {
            if (written.cte) {
                for (written.arms[0].aliases) |a| if (std.mem.eql(u8, a, name)) return true;
                continue;
            }
            if (try p.fileHas(rel.arms[0].source, name, true)) return true;
        }
        return false;
    }

    fn fileHas(p: *Planner, src: plan.Source, name: []const u8, exact: bool) PlanError!bool {
        const meta = p.sources.meta(src);
        for (0..metadata.leafCount(meta)) |i| {
            const leaf = (try metadata.leafPath(p.arena, meta, i)) orelse continue;
            if (exact) {
                if (std.mem.eql(u8, leaf, name)) return true;
            } else if (std.ascii.eqlIgnoreCase(leaf, name)) return true;
        }
        return false;
    }

    /// File-column miss after `fillFiles`. Case-wrong names and names used in WHERE, JOIN, HAVING
    /// or an aggregate raise UnknownColumn, as the CLI does. A missing name only in SELECT,
    /// GROUP BY or ORDER BY declines: the CLI says ColumnMustBeGrouped there.
    fn fileMiss(p: *Planner, sel: anytype, written: RelWrite, src: plan.Source, name: []const u8) PlanError {
        if (try p.outerBadRef(sel)) return p.no(.column);
        const folded = p.fileHas(src, name, false) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.column),
        };
        if (folded) return error.UnknownColumn;
        if (try p.nameInValueClause(sel, written.qualifier, name)) return error.UnknownColumn;
        return p.no(.column);
    }

    fn outerBadRef(p: *Planner, sel: anytype) PlanError!bool {
        var refs: std.ArrayList(*const c.LpNode) = .empty;
        try p.collectSelectRefs(sel, &refs);
        for (refs.items) |ref| {
            if (ref.u.column_ref.schema != null) return true;
            if (ref.u.column_ref.table) |t| {
                if (!p.qualifierKnown(std.mem.span(t))) return true;
            }
        }
        return false;
    }

    fn nameInValueClause(p: *Planner, sel: anytype, qualifier: []const u8, name: []const u8) PlanError!bool {
        for (p.conds.items) |n| if (try p.nodeHasName(n, qualifier, name)) return true;
        if (sel.having) |h| if (try p.nodeHasName(h, qualifier, name)) return true;
        for (0..@intCast(sel.result_columns.count)) |i| {
            const rc = nodeOf(sel.result_columns.items[i]) orelse continue;
            const node = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse continue else rc;
            if (sql_parser.isAggregateCall(node) and try p.nodeHasName(node, qualifier, name)) return true;
        }
        return false;
    }

    fn nodeHasName(p: *Planner, node: *const c.LpNode, qualifier: []const u8, name: []const u8) PlanError!bool {
        const refs = sql_join.columnRefs(@constCast(node), p.arena) catch return error.OutOfMemory;
        for (refs) |ref| {
            if (ref.u.column_ref.column == null or ref.u.column_ref.table == null) continue;
            if (!std.ascii.eqlIgnoreCase(std.mem.span(ref.u.column_ref.table), qualifier)) continue;
            if (std.mem.eql(u8, std.mem.span(ref.u.column_ref.column), name)) return true;
        }
        return false;
    }

    fn collectSelectRefs(p: *Planner, sel: anytype, out: *std.ArrayList(*const c.LpNode)) PlanError!void {
        for (p.conds.items) |n| try p.appendRefs(n, out);
        for (0..@intCast(sel.group_by.count)) |i| if (nodeOf(sel.group_by.items[i])) |g| try p.appendRefs(g, out);
        for (0..@intCast(sel.result_columns.count)) |i| if (nodeOf(sel.result_columns.items[i])) |rc| try p.appendRefs(rc, out);
        if (sel.having) |h| try p.appendRefs(h, out);
        for (0..@intCast(sel.order_by.count)) |i| if (nodeOf(sel.order_by.items[i])) |o| {
            if (o.kind == c.LP_ORDER_TERM) if (o.u.order_term.expr) |e| try p.appendRefs(e, out);
        };
    }

    fn appendRefs(p: *Planner, node: *const c.LpNode, out: *std.ArrayList(*const c.LpNode)) PlanError!void {
        const refs = sql_join.columnRefs(@constCast(node), p.arena) catch return error.OutOfMemory;
        try out.appendSlice(p.arena, refs);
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
        try p.refuseClauses(root);
        const sel = &root.u.select;
        if (sel.window_defs.count != 0) return p.no(.clause);
        if (sel.distinct != 0) {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = sql_parser.muteDiagnostics;
            defer sql_parser.diagnostic_fn = saved;
            sql_parser.checkDistinct(sel.*) catch |err| switch (err) {
                error.SqlParseError, error.QueryTooDeep, error.DistinctNotSupported => return p.no(.clause),
            };
        }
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
        try sql_parser.pushNotsDown(@constCast(root), p.lp);
        try p.walkFrom(sel.from orelse return p.no(.from));
        if (p.rels.items.len < 2) return p.no(.from);
        const built = try p.arena.alloc(plan.Relation, p.rels.items.len);
        p.hold_types = true;
        for (p.rels.items, built, 0..) |written, *rel, i| rel.* = try p.relation(written, @intCast(i));
        p.built = built;
        // Shipping stages CTEs first (`stages.zig:653`); the join route unquotes the outer root after that.
        try sql_join.unquoteAliases(@constCast(root), p.lp);
        try sql_join.flatten(sel.where, &p.conds, p.arena);
        const tables = try p.sides();
        try p.qualify(@constCast(root), tables);
        try p.fillFiles(sel, built);
        const join_list = try p.bindJoins(tables, built);
        p.hold_types = false;
        if (p.held_column_type) return p.no(.column_type);
        try p.pushFilters(tables, built);
        try p.refuseJoinAlias(root, built, join_list);
        const grouped = try p.groups(sel, built);
        const row = try p.synthMeta(built);
        const keys = try p.bindKeys(built, grouped, row);
        return try p.finish(sel, built, join_list, grouped, row, keys);
    }

    /// The FROM's tables and its ON conjuncts as shipping reads them (`sql_join.flattenFrom`): a comma is a join
    /// with no ON. An outer join, USING and NATURAL are not this slice.
    fn walkFrom(p: *Planner, from: *c.LpNode) PlanError!void {
        if (from.kind != c.LP_JOIN_CLAUSE) return p.no(.from);
        var tables: std.ArrayList(*c.LpNode) = .empty;
        var outer: std.ArrayList(sql_join.NullSide) = .empty;
        sql_join.flattenFrom(from, &tables, &p.conds, &outer, p.arena) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.join_kind),
        };
        if (outer.items.len != 0) return p.no(.join_kind);
        p.on_len = p.conds.items.len;
        for (tables.items) |t| try p.rels.append(p.arena, try p.relWrite(t));
    }

    /// The relations as `sql_join.Sides` names them, so a name resolves and a conjunct is classified by the shipping
    /// functions. Two relations of one qualifier would leave a qualified name meaning either.
    fn sides(p: *Planner) PlanError!sql_join.Sides {
        const n = p.rels.items.len;
        const aliases = try p.arena.alloc([]const u8, n);
        const all = try p.arena.alloc(usize, n);
        for (p.rels.items, aliases, all, 0..) |rel, *alias, *slot, i| {
            for (p.rels.items[0..i]) |before| {
                if (std.ascii.eqlIgnoreCase(before.qualifier, rel.qualifier)) return p.no(.relation);
            }
            alias.* = try p.arena.dupeSentinel(u8, rel.qualifier, 0);
            slot.* = i;
        }
        return .{ .t = .{ .paths = &.{}, .has = tableHas, .rows = &.{}, .ctx = p }, .tables = all, .aliases = aliases };
    }

    fn tableHas(ctx: *const anyopaque, table: usize, name: []const u8) bool {
        const p: *const Planner = @ptrCast(@alignCast(ctx));
        const rel = p.built[table];
        if (p.rels.items[table].cte) {
            for (rel.names) |have| if (std.mem.eql(u8, have, name)) return true;
            return false;
        }
        return if (metadata.resolveColumn(p.sources.meta(rel.arms[0].source), name)) |_| true else |_| false;
    }

    /// A name written without a qualifier gets the qualifier of the one relation that has the column
    /// (`sql_join.Sides.at`), so every later step reads a qualified name. A name two relations have is the CLI's
    /// AmbiguousJoinColumn. A name no relation has (a select alias) stays as written.
    fn qualify(p: *Planner, root: *c.LpNode, s: sql_join.Sides) PlanError!void {
        var refs: std.ArrayList(*c.LpNode) = .empty;
        try refs.appendSlice(p.arena, try sql_join.columnRefs(root, p.arena));
        for (p.conds.items) |n| try refs.appendSlice(p.arena, try sql_join.columnRefs(n, p.arena));
        for (refs.items) |ref| {
            if (ref.u.column_ref.table != null or ref.u.column_ref.column == null) continue;
            const at = s.at(ref) catch |err| switch (err) {
                error.OutOfMemory, error.AmbiguousJoinColumn => return err,
                else => return p.no(.column),
            } orelse continue;
            ref.u.column_ref.table = @constCast(s.aliases[at].ptr);
        }
    }

    /// The relations a conjunct reads, as a bit set (`sql_join.Sides.reads`).
    fn reads(p: *Planner, s: sql_join.Sides, n: *c.LpNode) PlanError!u64 {
        return s.reads(n, p.arena) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.column),
        };
    }

    fn relWrite(p: *Planner, node: *const c.LpNode) PlanError!RelWrite {
        if (node.kind != c.LP_FROM_TABLE) return p.no(.from);
        const t = &node.u.from_table;
        if (t.name == null or t.schema != null or t.indexed_by != null) return p.no(.relation);
        if (t.func_args.count != 0) return p.no(.relation);
        const name = try p.text(t.name);
        var qualifier = if (t.alias != null) try p.text(t.alias) else name;
        if (t.single_quoted != 0) {
            // A file without an alias goes by its own name (`t.k` for 'dir/t.parquet'), as shipping names it.
            if (t.alias == null) qualifier = (sql_join.FromTable{ .path = name, .alias = null }).name();
            const one = try p.arena.alloc(ArmWrite, 1);
            one[0] = .{ .path = name, .qualifier = qualifier, .items = &.{}, .aliases = &.{}, .filter = null };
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
                // Shipping CTE columns take aliasText in `sql_parser.selectColumn` (`sql_parser.zig:748`).
                if (rc.u.result_column.alias) |a| alias = try sql_parser.aliasText(p.arena, std.mem.span(a));
                rc = rc.u.result_column.expr orelse return p.no(.cte);
            }
            if (rc.kind == c.LP_EXPR_STAR) return p.no(.cte);
            items[i] = rc;
            aliases[i] = alias orelse try p.defaultAlias(rc, i, out.items.len == 0);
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
        const arm_qual = if (t.alias != null) try p.text(t.alias) else try p.text(t.name);
        try out.append(p.arena, .{
            .path = try p.text(t.name),
            .qualifier = arm_qual,
            .items = items,
            .aliases = aliases,
            .filter = filter,
            .where = sel.where,
        });
    }

    fn defaultAlias(p: *Planner, node: *const c.LpNode, i: usize, publish: bool) PlanError![]const u8 {
        if (node.kind == c.LP_EXPR_COLUMN_REF and node.u.column_ref.column != null)
            return p.text(node.u.column_ref.column);
        // The first arm publishes the CTE names. Later UNION ALL arms match by position.
        if (publish) return p.no(.cte);
        return std.fmt.allocPrint(p.arena, "col{d}", .{i});
    }

    fn relation(p: *Planner, written: RelWrite, idx: u8) PlanError!plan.Relation {
        const id: plan.Rel = @fromBackingInt(idx);
        if (!written.cte) {
            const arms = try inputs.expand(p.arena, p.sources, written.arms[0].path);
            // File relations take names from later uses; filled after the first pass with every leaf the query names.
            return .{
                .id = id,
                .qualifier = written.qualifier,
                .names = &.{},
                .types = &.{},
                .arms = arms,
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
            {
                p.miss_arm = .{ .path = armw.path, .qualifier = armw.qualifier };
                defer p.miss_arm = null;
                for (armw.items, values, tys.*) |item, *val, *ty| {
                    const bound = try p.bindArmItem(item, meta);
                    val.* = bound.value;
                    ty.* = bound.ty;
                }
                for (tys.*, 0..) |ty, pos| settled[pos] = try p.meet(settled[pos], ty);
                const filter: ?filter_ast.Filter = if (armw.filter) |pred|
                    filter_parser.bindSyntax(p.arena, pred, meta, null) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        error.UnknownColumn => return p.miss(armw.where),
                        else => return p.no(.predicate),
                    }
                else
                    null;
                arm.* = .{ .source = src, .path = armw.path, .values = values, .filter = filter };
            }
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
            error.UnknownColumn => return p.miss(node),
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
        // Shipping setops only combines signed integers across widths; unsigned types must match exactly.
        if (a == .int and got == .int and intSigned(a.int) and intSigned(got.int))
            return .{ .int = ast.IntType.combine(a.int, got.int) };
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
        var refs: std.ArrayList(*const c.LpNode) = .empty;
        try p.collectSelectRefs(sel, &refs);
        for (refs.items) |node| {
            if (node.u.column_ref.schema != null) return p.no(.column);
        }
        for (p.rels.items, rels) |written, *rel| {
            if (written.cte) continue;
            var names: std.ArrayList([]const u8) = .empty;
            for (refs.items) |node| {
                const ref = &node.u.column_ref;
                if (ref.table == null or ref.column == null) continue;
                if (!std.ascii.eqlIgnoreCase(std.mem.span(ref.table), written.qualifier)) continue;
                const name = std.mem.span(ref.column);
                const seen = for (names.items) |have| {
                    if (std.mem.eql(u8, have, name)) break true;
                } else false;
                if (!seen) try names.append(p.arena, try p.text(ref.column));
            }
            const first_src = rel.arms[0].source;
            const first = p.sources.meta(first_src);
            const types = try p.arena.alloc(plan.Type, names.items.len);
            const values = try p.arena.alloc(plan.Value, names.items.len);
            for (names.items, values) |name, *val| {
                const leaf = metadata.resolveColumn(first, name) catch return p.fileMiss(sel, written, first_src, name);
                val.* = .{ .leaf = @intCast(leaf) };
            }
            const arms = try p.arena.dupe(plan.Arm, rel.arms);
            const meta = inputs.settledMeta(p.arena, p.sources, arms, values) catch |err| switch (err) {
                error.IncompatibleLayout => return p.no(.arm_layout),
                error.SchemaMismatch => return p.no(.arm_types),
                else => return err,
            };
            for (names.items, types, values) |name, *ty, val| {
                const elem = metadata.leafSchemaElement(meta, val.leaf) orelse return p.fileMiss(sel, written, first_src, name);
                ty.* = try typeOfElem(p, elem);
            }
            for (arms) |*arm| arm.values = values;
            rel.names = names.items;
            rel.types = types;
            rel.arms = arms;
        }
    }

    /// The join graph, by shipping's rule for which conjuncts are keys (`sql_join_stage.planWithMetas`). First every
    /// equality of two columns whose types pair as a key (`sql_join.keyEquality`, `Sides.keyable`), even a second one
    /// between two relations. Then, of the rest in order, an equality with one relation on each side
    /// (`exprKeyEquality`) joins them if nothing has yet, and its key types are then checked as `validateEdges`
    /// checks them. Shipping runs any other conjunct over two relations on the joined rows, which is not this slice.
    fn bindJoins(p: *Planner, s: sql_join.Sides, rels: []plan.Relation) PlanError![]const plan.Join {
        var list: std.ArrayList(plan.Join) = .empty;
        var rest: std.ArrayList(*c.LpNode) = .empty;
        // The joined component each relation is in.
        const part = try p.arena.alloc(usize, rels.len);
        for (part, 0..) |*slot, i| slot.* = i;
        for (p.conds.items) |n| {
            if (@popCount(try p.reads(s, n)) < 2) continue;
            const eq = sql_join.keyEquality(s, n) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.column),
            };
            if (eq) |cols| {
                const a = try p.joinKey(rels, cols.l_ref);
                const b = try p.joinKey(rels, cols.x_ref);
                if (hash_join.KeySpec.resolvePair(try p.keyElem(rels, a), try p.keyElem(rels, b))) |_| {
                    try p.addJoin(&list, part, a, b);
                    continue;
                } else |_| {}
            }
            try rest.append(p.arena, n);
        }
        for (rest.items) |n| {
            const eq = sql_join_stage.exprKeyEquality(p.arena, s, n) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.join_condition),
            } orelse return p.no(.join_condition);
            if (part[eq.lt] == part[eq.rt]) return p.no(.join_condition);
            const a = try p.joinKey(rels, eq.l_node);
            const b = try p.joinKey(rels, eq.r_node);
            try p.checkJoinKeys(rels, a, b);
            try p.addJoin(&list, part, a, b);
        }
        // Relations no equality joins are a product, which is not this slice.
        for (part) |at| if (at != part[0]) return p.no(.join_shape);
        return list.items;
    }

    fn addJoin(p: *Planner, list: *std.ArrayList(plan.Join), part: []usize, a: KeyAt, b: KeyAt) PlanError!void {
        try list.append(p.arena, .{
            .left = .{ .producer = plan.bindingId(a.rel), .col_idx = a.pos, .sql = a.ty, .op = a.op },
            .right = .{ .producer = plan.bindingId(b.rel), .col_idx = b.pos, .sql = b.ty, .op = b.op },
        });
        const from = part[plan.relIndex(b.rel)];
        for (part) |*slot| {
            if (slot.* == from) slot.* = part[plan.relIndex(a.rel)];
        }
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
        const idx = plan.relIndex(at.rel);
        const rel = rels[idx];
        const arm = rel.arms[0];
        return switch (arm.values[at.pos]) {
            .leaf => |leaf| blk: {
                const meta = arm.settled orelse p.sources.meta(arm.source);
                const elem = metadata.leafSchemaElement(meta, leaf) orelse return error.UnknownColumn;
                // For an unkeyable glob (e.g. INTEGER with DOUBLE), shipping's first error
                // depends on the other key. Leave it to shipping in either file order.
                if (rel.arms.len > 1 and !p.rels.items[idx].cte and !hash_join.KeySpec.isKeyable(elem))
                    return p.no(.key_type);
                break :blk elem;
            },
            .cast, .constant => elemOf(rel.names[at.pos], rel.types[at.pos]),
        };
    }

    const KeyAt = struct { rel: plan.Rel, pos: u32, ty: plan.Type, op: bound_key.Op };

    fn joinKey(p: *Planner, rels: []plan.Relation, node: *const c.LpNode) PlanError!KeyAt {
        const parsed = keyOperand(node) orelse return p.no(.key_expression);
        const ref = p.colRef(rels, parsed.col) catch |err| switch (err) {
            error.RebuildDeclined => return p.miss(parsed.col),
            else => return err,
        };
        const ty = rels[plan.relIndex(ref.rel)].types[ref.pos];
        // `column + k` is evaluated by the checked integer reader, which takes signed integers up to BIGINT
        // (`bound_key.storedBits`): no other type's arithmetic is this slice, unsigned arithmetic included.
        const adds = ty == .int and bound_key.storedBits(ty.int) != null;
        if (parsed.op != .column and !adds) return p.no(.key_expression);
        return .{ .rel = ref.rel, .pos = ref.pos, .ty = ty, .op = parsed.op };
    }

    fn findRef(p: *Planner, rels: []plan.Relation, qualifier: []const u8, name: []const u8) PlanError!plan.Ref {
        for (rels) |rel| {
            if (!std.ascii.eqlIgnoreCase(rel.qualifier, qualifier)) continue;
            for (rel.names, 0..) |n, i| if (std.mem.eql(u8, n, name))
                return .{ .rel = rel.id, .pos = @intCast(i) };
            // GROUP BY / SELECT of a missing name: CLI says ColumnMustBeGrouped. A case-wrong
            // name is UnknownColumn, as shipping compares exactly.
            if (try p.relHasFold(rel, name)) return error.UnknownColumn;
            return p.no(.column);
        }
        return p.no(.column);
    }

    fn colRef(p: *Planner, rels: []plan.Relation, node: *const c.LpNode) PlanError!plan.Ref {
        if (node.kind != c.LP_EXPR_COLUMN_REF) return p.no(.column);
        const ref = &node.u.column_ref;
        if (ref.schema != null or ref.table == null or ref.column == null) return p.no(.column);
        return p.findRef(rels, std.mem.span(ref.table), std.mem.span(ref.column));
    }

    /// A conjunct that reads one relation is that relation's filter, in ON or in WHERE.
    fn pushFilters(p: *Planner, s: sql_join.Sides, rels: []plan.Relation) PlanError!void {
        for (p.conds.items) |n| {
            const set = try p.reads(s, n);
            if (@popCount(set) > 1) continue;
            if (set == 0) return p.no(.where_scope);
            for (try sql_join.columnRefs(n, p.arena)) |ref| {
                if (ref.u.column_ref.table == null) return p.no(.column);
            }
            const pred = p.lower.predicate(n, 0) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.predicate),
            };
            try p.pushConjunct(&rels[@ctz(set)], pred);
        }
    }

    fn pushConjunct(p: *Planner, rel: *plan.Relation, conj: syntax.Predicate) PlanError!void {
        const arms = @constCast(rel.arms);
        for (arms) |*arm| {
            const rewritten = try p.rewritePred(rel, arm, conj);
            switch (rewritten) {
                .true_ => {},
                .false_ => arm.empty = true,
                .pred => |pred| {
                    const meta = arm.settled orelse p.sources.meta(arm.source);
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
            .and_, .or_ => |terms| {
                const is_and = pred == .and_;
                var kept: std.ArrayList(syntax.Predicate) = .empty;
                var short = false;
                for (terms) |term| switch (try p.rewritePred(rel, arm, term)) {
                    .true_ => if (!is_and) {
                        short = true;
                    },
                    .false_ => if (is_and) {
                        short = true;
                    },
                    .pred => |pr| try kept.append(p.arena, pr),
                };
                if (short) return if (is_and) .false_ else .true_;
                if (kept.items.len == 0) return if (is_and) .true_ else .false_;
                if (kept.items.len == 1) return .{ .pred = kept.items[0] };
                return .{ .pred = if (is_and) .{ .and_ = kept.items } else .{ .or_ = kept.items } };
            },
            .not_ => |inner| return switch (try p.rewritePred(rel, arm, inner.*)) {
                .true_ => .false_,
                .false_ => .true_,
                .pred => |pr| blk: {
                    const boxed = try p.arena.create(syntax.Predicate);
                    boxed.* = pr;
                    break :blk .{ .pred = .{ .not_ = boxed } };
                },
            },
            .comparison => |cmp| {
                const pos = try p.relPos(rel, cmp.operand.column);
                if (arm.values[pos] == .constant) {
                    if (cmp.operand.make_date) return p.no(.predicate);
                    return foldConst(p, arm.values[pos].constant, cmp.op, cmp.value);
                }
                var rewritten = cmp;
                rewritten.operand.column = try p.armOperandName(rel, arm, cmp.operand);
                return .{ .pred = .{ .comparison = rewritten } };
            },
            .null_check => |nc| {
                const pos = try p.relPos(rel, nc.column);
                const leaf = switch (arm.values[pos]) {
                    .leaf => |idx| idx,
                    .cast => |cast| cast.leaf,
                    .constant => |k| return if ((k == .null) != nc.is_not) .true_ else .false_,
                };
                return .{ .pred = .{ .null_check = .{ .column = try p.leafName(arm.source, leaf), .is_not = nc.is_not } } };
            },
            .like => |lk| {
                var out = lk;
                out.column = try p.armOperandName(rel, arm, .{ .column = lk.column });
                return .{ .pred = .{ .like = out } };
            },
            .boolean => |col| return .{ .pred = .{ .boolean = try p.armOperandName(rel, arm, .{ .column = col }) } },
            .in_list => |list| {
                var out = list;
                out.operand.column = try p.armOperandName(rel, arm, list.operand);
                return .{ .pred = .{ .in_list = out } };
            },
            .between => |b| {
                var out = b;
                out.operand.column = try p.armOperandName(rel, arm, b.operand);
                return .{ .pred = .{ .between = out } };
            },
            .expr_compare => |x| return .{ .pred = .{ .expr_compare = .{
                .left = try p.rewriteExprPtr(rel, arm, x.left),
                .op = x.op,
                .right = try p.rewriteExprPtr(rel, arm, x.right),
            } } },
            .expr_like => |lk| return .{ .pred = .{ .expr_like = .{
                .expr = try p.rewriteExprPtr(rel, arm, lk.expr),
                .pattern = lk.pattern,
                .negate = lk.negate,
                .fold = lk.fold,
            } } },
            .expr_in => |list| {
                const vals = try p.arena.alloc(syntax.Expr, list.values.len);
                for (list.values, vals) |v, *out| out.* = try p.rewriteExpr(rel, arm, v);
                return .{ .pred = .{ .expr_in = .{
                    .expr = try p.rewriteExprPtr(rel, arm, list.expr),
                    .values = vals,
                    .negate = list.negate,
                } } };
            },
            .expr_null_check => |nc| return .{ .pred = .{ .expr_null_check = .{
                .expr = try p.rewriteExprPtr(rel, arm, nc.expr),
                .is_not = nc.is_not,
            } } },
        }
    }

    fn armOperandName(p: *Planner, rel: *const plan.Relation, arm: *const plan.Arm, op: syntax.Operand) PlanError![]const u8 {
        const pos = try p.relPos(rel, op.column);
        // Only the leaf's name changes. Dropping make_date turns an invalid make_date(DATE) into a valid comparison
        // of the stored column, and a cast to DOUBLE changes FLOAT vs literal rounding in filter_parser.
        return switch (arm.values[pos]) {
            .leaf => |idx| p.leafName(arm.source, idx),
            .cast => |cast| if (op.make_date)
                p.no(.predicate)
            else if (cast.to == .double)
                p.no(.where_scope)
            else
                p.leafName(arm.source, cast.leaf),
            .constant => p.no(if (op.make_date) .predicate else .where_scope),
        };
    }

    fn rewriteExprPtr(p: *Planner, rel: *const plan.Relation, arm: *const plan.Arm, expr: *const syntax.Expr) PlanError!*const syntax.Expr {
        const out = try p.arena.create(syntax.Expr);
        out.* = try p.rewriteExpr(rel, arm, expr.*);
        return out;
    }

    fn rewriteExpr(p: *Planner, rel: *const plan.Relation, arm: *const plan.Arm, expr: syntax.Expr) PlanError!syntax.Expr {
        return switch (expr) {
            .number, .string, .bool_, .null_ => expr,
            .column => |col| {
                const pos = try p.relPos(rel, col);
                return switch (arm.values[pos]) {
                    .leaf => |idx| .{ .column = try p.leafName(arm.source, idx) },
                    .cast, .constant => p.no(.where_scope),
                };
            },
            .negate => |inner| .{ .negate = try p.rewriteExprPtr(rel, arm, inner) },
            .plus => |inner| .{ .plus = try p.rewriteExprPtr(rel, arm, inner) },
            .cast_text => |inner| .{ .cast_text = try p.rewriteExprPtr(rel, arm, inner) },
            .binary => |b| .{ .binary = .{
                .op = b.op,
                .left = try p.rewriteExprPtr(rel, arm, b.left),
                .right = try p.rewriteExprPtr(rel, arm, b.right),
            } },
            .call => |call| {
                const args = try p.arena.alloc(*const syntax.Expr, call.args.len);
                for (call.args, args) |arg, *out| out.* = try p.rewriteExprPtr(rel, arm, arg);
                return .{ .call = .{ .name = call.name, .args = args } };
            },
            .case_ => |cs| {
                const whens = try p.arena.alloc(syntax.Expr.When, cs.whens.len);
                for (cs.whens, whens) |w, *out| {
                    const cond = switch (try p.rewritePred(rel, arm, w.cond)) {
                        .pred => |pr| pr,
                        .true_, .false_ => return p.no(.where_scope),
                    };
                    out.* = .{
                        .cond = cond,
                        .then = if (w.then) |t| try p.rewriteExprPtr(rel, arm, t) else null,
                    };
                }
                return .{ .case_ = .{
                    .whens = whens,
                    .else_ = if (cs.else_) |e| try p.rewriteExprPtr(rel, arm, e) else null,
                } };
            },
        };
    }

    fn relPos(p: *Planner, rel: *const plan.Relation, raw: []const u8) PlanError!usize {
        const name = if (std.mem.indexOfScalar(u8, raw, '.')) |dot| raw[dot + 1 ..] else raw;
        for (rel.names, 0..) |n, i| if (std.mem.eql(u8, n, name)) return i;
        // A quoted name comes here in its quoted spelling, which this split does not read: no unknown column.
        if (std.mem.indexOfScalar(u8, raw, '"') != null) return p.no(.column);
        return error.UnknownColumn;
    }

    fn leafName(p: *Planner, src: plan.Source, leaf: u32) PlanError![]const u8 {
        const meta = p.sources.meta(src);
        return (try metadata.leafPath(p.arena, meta, leaf)) orelse error.UnknownColumn;
    }

    fn isRowQuery(sel: anytype) bool {
        if (sel.distinct != 0 or sel.group_by.count != 0 or sel.having != null) return false;
        const m: usize = @intCast(sel.result_columns.count);
        if (m == 0) return false;
        for (0..m) |i| {
            const rc = nodeOf(sel.result_columns.items[i]) orelse return false;
            const node: *const c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse return false else rc;
            if (sql_parser.isAggregateCall(node) or isPostAgg(node)) return false;
        }
        return true;
    }

    fn groups(p: *Planner, sel: anytype, rels: []plan.Relation) PlanError![]const plan.Ref {
        if (sel.distinct != 0 or isRowQuery(sel)) {
            const m: usize = @intCast(sel.result_columns.count);
            if (m == 0) return p.no(.select_item);
            var out: std.ArrayList(plan.Ref) = .empty;
            for (0..m) |i| {
                const rc = nodeOf(sel.result_columns.items[i]) orelse return p.no(.select_item);
                const node: *const c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse return p.no(.select_item) else rc;
                if (node.kind != c.LP_EXPR_COLUMN_REF) return p.no(.select_item);
                const ref = try p.colRef(rels, node);
                const dup = for (out.items) |have| {
                    if (have.rel == ref.rel and have.pos == ref.pos) break true;
                } else false;
                if (!dup) try out.append(p.arena, ref);
            }
            return out.items;
        }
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

    fn bindKey(p: *Planner, rels: []plan.Relation, g: plan.Ref, row: *const schema.FileMetaData) PlanError!ast.Expr {
        const rel = rels[plan.relIndex(g.rel)];
        const name = try std.fmt.allocPrint(p.arena, "{s}.{s}", .{ rel.qualifier, rel.names[g.pos] });
        return parser.bindSyntax(p.arena, .{ .column = name }, row, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnknownColumn => return error.UnknownColumn,
            error.UnsupportedColumnType => return p.no(.column_type),
            else => return p.no(.column_type),
        };
    }

    fn bindKeys(p: *Planner, rels: []plan.Relation, grouped: []const plan.Ref, row: *const schema.FileMetaData) PlanError![]const ast.Expr {
        const keys = try p.arena.alloc(ast.Expr, grouped.len);
        for (grouped, keys) |g, *k| k.* = try p.bindKey(rels, g, row);
        return keys;
    }

    fn rowOrderRef(p: *Planner, rels: []plan.Relation, col: []const u8) PlanError!plan.Ref {
        if (col.len > 0 and col[0] == '"') {
            if (!metadata.isQuotedPath(col)) return p.no(.column);
            const segs = try metadata.quotedPathSegments(p.arena, col);
            if (segs.len != 2) return p.no(.column);
            return p.findRef(rels, segs[0], segs[1]);
        }
        for (rels) |rel| {
            if (col.len > rel.qualifier.len + 1 and col[rel.qualifier.len] == '.' and
                std.ascii.eqlIgnoreCase(col[0..rel.qualifier.len], rel.qualifier))
            {
                return p.findRef(rels, rel.qualifier, col[rel.qualifier.len + 1 ..]);
            }
        }
        return p.no(.column);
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
        const is_rows = isRowQuery(sel);
        if (!is_rows and grouped.len == 0) {
            if (sel.limit) |lim| if (lim.*.u.limit.offset != null) return p.no(.clause);
        }
        const n: usize = @intCast(sel.result_columns.count);
        if (n == 0) return p.no(.select_item);
        var hidden: std.ArrayList(ast.SelectColumn) = .empty;
        var hidden_nodes: std.ArrayList(*const c.LpNode) = .empty;
        var aggs: std.ArrayList(agg.AggCall) = .empty;
        const select_cols = try p.arena.alloc(ast.SelectColumn, n);
        const select_refs = try p.arena.alloc(?plan.Ref, n);
        @memset(select_refs, null);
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
            // An unaliased key is named by its column text, as the CLI prints `my col` and `` `d` ``, not the quoted SQL.
            const cli_name = if (rc.kind == c.LP_EXPR_COLUMN_REF and rc.u.column_ref.column != null)
                try p.text(rc.u.column_ref.column)
            else
                try p.selectName(rc, true);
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
                select_refs[i] = ref;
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
        const saved_diag = sql_parser.diagnostic_fn;
        sql_parser.diagnostic_fn = sql_parser.muteDiagnostics;
        defer sql_parser.diagnostic_fn = saved_diag;
        var result_order = sql_parser.resultOrder(
            p.arena,
            sel,
            p.lp,
            select_cols,
            !is_rows,
            !is_rows and grouped.len != 0,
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
        var mode: plan.Mode = .aggregate;
        var final_keys: []const ast.Expr = keys;
        if (is_rows) {
            for (select_refs) |sr| if (sr) |r| {
                if (rels[plan.relIndex(r.rel)].types[r.pos] == .float) return p.no(.column_type);
            };
            var all_refs: std.ArrayList(plan.Ref) = .empty;
            var all_keys: std.ArrayList(ast.Expr) = .empty;
            var hidden_refs: std.ArrayList(plan.Ref) = .empty;
            try all_refs.appendSlice(p.arena, grouped);
            try all_keys.appendSlice(p.arena, keys);
            const order_keys = try p.arena.alloc(ast.OrderKey, p.lower.rows.items.len);
            for (p.lower.rows.items, order_keys) |rk, *ok| {
                if (rk.expr != .column) return p.no(.order_key);
                const ref = try p.rowOrderRef(rels, rk.expr.column);
                const ki = for (all_refs.items, 0..) |r, ri| {
                    if (r.rel == ref.rel and r.pos == ref.pos) break ri;
                } else blk: {
                    const bound = try p.bindKey(rels, ref, row);
                    try all_refs.append(p.arena, ref);
                    try all_keys.append(p.arena, bound);
                    break :blk all_refs.items.len - 1;
                };
                const col_idx = for (select_refs, 0..) |sr, j| {
                    if (sr) |r| if (r.rel == ref.rel and r.pos == ref.pos) break j;
                } else for (hidden_refs.items, 0..) |hr, hi| {
                    if (hr.rel == ref.rel and hr.pos == ref.pos) break n + hi;
                } else blk: {
                    try hidden_refs.append(p.arena, ref);
                    try hidden.append(p.arena, .{ .expr = rk.display, .alias = null, .role = .key, .bound_expr = all_keys.items[ki] });
                    break :blk n + hidden_refs.items.len - 1;
                };
                ok.* = .{ .column = col_idx, .descending = rk.descending, .nulls_first = rk.nulls_first };
            }
            result_order.keys = order_keys;
            result_order.rows = &.{};
            const has_float = for (all_refs.items) |r| {
                const ty = rels[plan.relIndex(r.rel)].types[r.pos];
                if (ty == .float or ty == .double) break true;
            } else false;
            if (order_keys.len > 0 and !has_float) {
                try aggs.append(p.arena, .{ .func = .count, .arg = null, .where = null, .result = .i64, .alias = "" });
                try hidden.append(p.arena, .{ .expr = "count(*)", .alias = null, .role = .agg });
                result_order.repeat = n + hidden_refs.items.len;
                mode = .aggregate;
            } else {
                mode = .rows;
            }
            result_order.post = false;
            result_order.hidden = hidden.items;
            final_keys = all_keys.items;
        } else {
            if (sel.having) |having| {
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
        }
        const sources = try p.arena.alloc(?schema.SchemaElement, aggs.items.len);
        for (aggs.items, sources) |call, *source| source.* = owner_support.passThroughSource(call, row);
        const bound_outputs = try p.boundOutputs(select_cols, hidden.items, final_keys);
        const raw_types = try scan.scan_binding.groupColTypes(p.arena, bound_outputs, final_keys, aggs.items, sources, row);
        _ = result_program.PostPlan.init(
            p.arena,
            select_cols,
            result_order,
            raw_types,
            aggs.items,
            sources,
        ) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.TypeMismatch, error.HavingTypeMismatch => return p.no(.column_type),
            error.DecimalScaleTooLarge, error.AvgDecimalScaleTooLarge => return p.no(.decimal_width),
            else => return p.no(.select_item),
        };
        var order_total = mode == .aggregate and final_keys.len != 0 and result_order.keys.len != 0;
        if (order_total) {
            var seen = try p.arena.alloc(bool, final_keys.len);
            @memset(seen, false);
            for (result_order.keys) |k| {
                const sc = if (k.column < select_cols.len)
                    select_cols[k.column]
                else if (k.column < select_cols.len + hidden.items.len)
                    hidden.items[k.column - select_cols.len]
                else
                    continue;
                if (sc.role != .key) continue;
                const bound = sc.bound_expr orelse continue;
                for (final_keys, 0..) |key, ki| if (key.eql(bound)) {
                    seen[ki] = true;
                };
            }
            for (seen) |s| if (!s) {
                order_total = false;
            };
        }
        return .{
            .mode = mode,
            .relations = rels,
            .joins = joins,
            .row = row,
            .keys = final_keys,
            .aggregate = .{
                .calls = aggs.items,
                .keys = if (final_keys.len == 0) null else final_keys,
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

    /// Shipping's renaming follows its planner's probe choice (`sql_join.zig:1335-1405`). The rebuild doesn't
    /// copy it; it declines.
    fn refuseJoinAlias(p: *Planner, root: *const c.LpNode, rels: []plan.Relation, joins: []const plan.Join) PlanError!void {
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
                const name = std.mem.span(ref.u.column_ref.column);
                var seen: usize = 0;
                for (rels) |rel| if (try p.relHas(rel, name)) {
                    seen += 1;
                };
                if (seen >= 2) return p.no(.select_item);
                if (p.differentlyNamedOn(rels, joins, at, name)) return p.no(.select_item);
            }
        }
    }

    fn differentlyNamedOn(p: *Planner, rels: []plan.Relation, joins: []const plan.Join, at: usize, name: []const u8) bool {
        _ = p;
        const id = rels[at].id;
        for (joins) |j| {
            const left_i = for (rels, 0..) |rel, i| {
                if (plan.bindingId(rel.id) == j.left.producer) break i;
            } else continue;
            const right_i = for (rels, 0..) |rel, i| {
                if (plan.bindingId(rel.id) == j.right.producer) break i;
            } else continue;
            const left_name = rels[left_i].names[j.left.col_idx];
            const right_name = rels[right_i].names[j.right.col_idx];
            if (std.ascii.eqlIgnoreCase(left_name, right_name)) continue;
            if (j.left.producer == plan.bindingId(id) and std.ascii.eqlIgnoreCase(left_name, name)) return true;
            if (j.right.producer == plan.bindingId(id) and std.ascii.eqlIgnoreCase(right_name, name)) return true;
        }
        return false;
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

    fn relHasFold(p: *Planner, rel: plan.Relation, name: []const u8) PlanError!bool {
        for (rel.names) |n| if (std.ascii.eqlIgnoreCase(n, name)) return true;
        const written = p.rels.items[plan.relIndex(rel.id)];
        if (written.cte) {
            for (written.arms[0].aliases) |a| if (std.ascii.eqlIgnoreCase(a, name)) return true;
            return false;
        }
        return p.fileHas(rel.arms[0].source, name, false);
    }

    fn relHas(p: *Planner, rel: plan.Relation, name: []const u8) PlanError!bool {
        const written = p.rels.items[plan.relIndex(rel.id)];
        if (written.cte) {
            for (rel.names) |n| if (std.mem.eql(u8, n, name)) return true;
            return false;
        }
        const meta = p.sources.meta(rel.arms[0].source);
        for (0..metadata.leafCount(meta)) |i| {
            const path = (try metadata.leafPath(p.arena, meta, i)) orelse continue;
            if (std.mem.eql(u8, path, name)) return true;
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
        for (sql_join.columnRefs(@constCast(node), p.arena) catch return error.OutOfMemory) |ref| {
            if (ref.u.column_ref.table == null) return p.no(.column);
        }
        var syn = p.lower.aggregate(node, alias, display) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.select_item),
        };
        if (post and syn.func == .avg) syn.state = true;
        return parser.bindAggSyntax(p.arena, syn, synth, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnknownColumn => return p.miss(node),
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
        .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_dec, .cast_double, .cast_bool => true,
        else => false,
    };
}

const bool_elem: schema.SchemaElement = .{
    .type = .BOOLEAN,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "",
    .num_children = null,
    .scale = null,
    .precision = null,
    .field_id = null,
};

// The joined row can outlive the mapped footer. Own any raw annotation, and give the column
// its qualified name in elemOf just like the other columns of the synthetic row.
fn annotation(p: *Planner, elem: schema.SchemaElement) !*const schema.SchemaElement {
    const src = try p.arena.create(schema.SchemaElement);
    src.* = try mem_stage.cloneSchemaElem(p.arena, elem, "");
    src.repetition_type = .OPTIONAL;
    src.field_id = null;
    return src;
}

fn typeOfElem(p: *Planner, elem: schema.SchemaElement) PlanError!plan.Type {
    // INT96 is a timestamp the frozen CLI answers; exactKind would otherwise call it DECIMAL(38,0).
    if (elem.type == .INT96) return p.cannotRun(.text);
    if (decimal_mod.exactKind(&elem)) |k| {
        if (!ast.Dec.valid(k.precision, k.scale)) return error.InvalidDecimalType;
        return .{ .decimal = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) } };
    }
    if (ast.IntType.ofElement(elem)) |t| return .{ .int = t };
    if (text_types.Temporal.of(elem) != null) return .{ .temporal = try annotation(p, elem) };
    if (schema.isFloat16(elem)) return p.cannotRun(.text);
    const phys = elem.type orelse return error.UnsupportedColumnType;
    return switch (phys) {
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => switch (text_types.TextKind.of(elem)) {
            .utf8 => .text,
            .uuid, .bytes, .base64 => .{ .binary = try annotation(p, elem) },
            .interval, .boolean => p.cannotRun(.text),
        },
        .BOOLEAN => .{ .boolean = try annotation(p, elem) },
        .FLOAT => .float,
        .DOUBLE => .double,
        .INT32, .INT64 => p.cannotRun(.text),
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
            .bool_ => .{ .boolean = &bool_elem },
            else => try p.cannotRun(.text),
        },
        .binop, .call, .case_ => blk: {
            if (expr == .call and expr.call.func == .cast_bool) break :blk .{ .boolean = &bool_elem };
            break :blk switch (expr.typeOf()) {
                .dec => .{ .decimal = expr.decSpec() orelse return try p.cannotRun(.text) },
                .f64 => .double,
                .str => .text,
                .i64 => .{ .int = switch (expr) {
                    .call => |call| call.int orelse .i64,
                    else => .i64,
                } },
            };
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
        .f64 => |v| .{ .double = v },
        .bool_ => |v| .{ .boolean = v },
        .null_ => .null,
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
            // Shipping CLI rejects CAST(... AS UINTEGER/UBIGINT) in SELECT with unknown scalar function.
            if (!intSigned(i.type) or i.type == .i128) return p.no(.column_type);
            const v = std.math.cast(i64, i.v) orelse return p.no(.column_type);
            return .{ .value = .{ .constant = .{ .int = v } }, .ty = .{ .int = i.type } };
        },
        .dec => |d| return decimalItem(p, d.mant, d.scale, std.math.cast(u8, d.digits()) orelse return p.no(.column_type)),
        .typed_dec => |d| return decimalItem(p, d.v.mant, d.v.scale, d.precision),
        .text => |s| return .{ .value = .{ .constant = .{ .text = try p.arena.dupe(u8, s) } }, .ty = .text },
        .double => |s| return .{
            .value = .{ .constant = .{ .double = std.fmt.parseFloat(f64, s) catch return p.no(.column_type) } },
            .ty = .double,
        },
        .boolean => |b| return .{ .value = .{ .constant = .{ .boolean = b } }, .ty = .{ .boolean = &bool_elem } },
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

/// Whether every value of `from` is a value of `to`: an integer whose range fits, a DECIMAL of no smaller scale with
/// room for the digits before the point, an integer whose digits fit those whole digits, or an exact widening to DOUBLE.
fn castWidens(from: plan.Type, to: plan.Type) bool {
    if (from.eql(to)) return true;
    switch (to) {
        .int => |t| {
            if (from != .int or from.int == .i128 or t == .i128) return false;
            return t.minValue() <= from.int.minValue() and from.int.maxValue() <= t.maxValue();
        },
        .decimal => |d| {
            if (d.scale > d.precision) return false;
            const whole: i32 = d.precision - d.scale;
            if (from == .decimal) {
                const k = from.decimal;
                return k.scale >= 0 and k.scale <= d.scale and k.precision - k.scale <= whole;
            }
            if (from == .int and from.int != .i128) return from.int.digits() <= whole;
            return false;
        },
        .double => return switch (from) {
            .float => true,
            .int => |t| intBits(t) <= 32,
            else => false,
        },
        .text, .float, .temporal, .binary, .boolean => return false,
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

fn foldConst(p: *Planner, k: plan.Const, op: filter_ast.Operator, lit: syntax.Literal) PlanError!Planner.Fold {
    const ord: std.math.Order = switch (k) {
        .int => |left| std.math.order(@as(i128, left), switch (lit) {
            .sql_int => |s| std.fmt.parseInt(i64, s, 10) catch return p.no(.predicate),
            .sql_number => |s| std.fmt.parseInt(i128, s, 10) catch return p.no(.predicate),
            else => return p.no(.predicate),
        }),
        .boolean => |left| std.math.order(@intFromBool(left), @intFromBool(switch (lit) {
            .sql_bool => |b| b,
            else => return p.no(.predicate),
        })),
        .decimal, .text, .double, .null => return p.no(.predicate),
    };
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
            if (n.*.kind == c.LP_EXPR_COLUMN_REF) {
                n.*.u.column_ref.table = null;
                n.*.u.column_ref.quoted &= ~@as(@TypeOf(n.*.u.column_ref.quoted), c.LP_QUOTED_COLUMN);
            }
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

/// The schema element of a relation's column of type `ty`: what the joined row's lane of that type holds.
pub fn elemOf(name: []const u8, ty: plan.Type) schema.SchemaElement {
    return switch (ty) {
        .temporal, .binary, .boolean => |src| blk: {
            var elem = src.*;
            elem.name = name;
            break :blk elem;
        },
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
        .float, .double => .{
            .type = if (ty == .float) .FLOAT else .DOUBLE,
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

test "rebuild bind: F12 TINYINT and SMALLINT synth elements keep their integer type" {
    try testing.expectEqual(ast.IntType.i8, ast.IntType.ofElement(elemOf("t", .{ .int = .i8 })).?);
    try testing.expectEqual(ast.IntType.i16, ast.IntType.ofElement(elemOf("s", .{ .int = .i16 })).?);
}
