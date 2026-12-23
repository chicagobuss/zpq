//! Bind SQL to the rebuild's typed plan. `query.zig` runs that plan. Anything outside the shape is declined with a
//! reason; nothing is guessed and nothing falls back to another route.

const std = @import("std");
const builtin = @import("builtin");
const c = @import("liteparser_c");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const sql_cte = @import("../../core/expr/sql_cte.zig");
const stack_guard = @import("../../core/stack_guard.zig");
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
const lookup = @import("../../core/join/lookup.zig");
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
    /// A join shipping's FROM walk does not take: FULL, NATURAL, a RIGHT JOIN of more than two tables, a USING that
    /// is not one column of two tables, an outer ON that names a table joined later, or a subquery in FROM.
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
    /// A conjunct that names no relation, or that cannot be pushed into an arm.
    where_scope,
    /// A join that is not fact to dimension.
    join_shape,
    /// ORDER BY something that is not an output.
    order_key,
};

pub const PlanError = anyerror;

pub const Counts = struct { parses: usize = 0 };

pub const Parsed = struct {
    lp: *c.arena_t,
    root: *c.LpNode,
    ilike_escape: []const u8,
    pub fn deinit(self: *Parsed) void {
        releaseParser(self.lp);
        self.* = undefined;
    }
};

/// Parse `sql` once into liteparser's AST for `bindPlan` and stage binding.
pub fn parseSelect(arena: std.mem.Allocator, sql: []const u8, decline: *?Decline, counts: *Counts) PlanError!Parsed {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    errdefer releaseParser(lp);
    counts.parses += 1;
    const select = try sql_parser.readSelect(arena, lp, sql, .{}) orelse {
        decline.* = .not_one_select;
        return error.RebuildDeclined;
    };
    return .{ .lp = lp, .root = select.root, .ilike_escape = try arena.dupe(u8, select.markers.ilikeEscape()) };
}

/// Bind `sql` to a typed plan. Footers come from `sources`. One parse. Everything lives in `arena`.
pub fn bindPlan(arena: std.mem.Allocator, sql: []const u8, sources: plan.Sources, decline: *?Decline, counts: *Counts) PlanError!plan.Plan {
    var parsed = try parseSelect(arena, sql, decline, counts);
    defer parsed.deinit();
    var hub = StageHub.init(arena, parsed, sources, decline);
    var p: Planner = .{ .arena = arena, .lower = .{ .arena = arena, .lp_arena = parsed.lp, .ilike_escape = parsed.ilike_escape }, .decline = decline, .sources = sources, .lp = parsed.lp, .hub = &hub };
    var out = try p.build(parsed.root);
    out.stages = hub.stages.items;
    return out;
}

pub const ArmWrite = struct {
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

/// One outer join's ON: the relation it pads with NULLs, and its conjuncts' place in `Planner.conds`.
const OuterOn = struct { rel: usize, lo: usize, hi: usize };

const RelWrite = struct {
    qualifier: []const u8,
    backing: union(enum) {
        file: []const u8,
        cte_arms: []const ArmWrite,
        stage: plan.StageId,
    },
};

const DerivedEntry = struct { stage: plan.StageId, alias: []const u8 };

const Planner = struct {
    arena: std.mem.Allocator,
    lower: sql_lower.Lower,
    decline: *?Decline,
    sources: plan.Sources,
    lp: *c.arena_t,
    hub: *StageHub,
    cte_scope: ?*const CteScope = null,
    is_child: bool = false,
    derived: std.AutoHashMapUnmanaged(*const c.LpNode, DerivedEntry) = .empty,
    rels: std.ArrayList(RelWrite) = .empty,
    /// The bound relations, for `tableHas`.
    built: []const plan.Relation = &.{},
    /// Every conjunct: the inner joins' ON conjuncts in FROM order, then each outer join's, then the WHERE's.
    conds: std.ArrayList(*c.LpNode) = .empty,
    /// How many of `conds` are inner ON conjuncts, and how many are ON conjuncts of either kind. An inner ON and
    /// the WHERE read alike, as `sql_join_stage.planWithMetas` reads them; an outer join's ON stays its own.
    inner_len: usize = 0,
    on_len: usize = 0,
    outers: []const OuterOn = &.{},
    /// The FROM is the two-table `a RIGHT JOIN b`: relation 0 is `b`, the preserved table, and the join is a LEFT
    /// JOIN from there on. Only the relations' order knows; every name still resolves by its qualifier.
    swapped: bool = false,
    /// By relation: the conjuncts of its outer ON that are neither its own filter nor a key.
    on_rest: []std.ArrayList(*c.LpNode) = &.{},
    /// The conjuncts that filter joined rows: over several relations and no key, or over one an outer join pads.
    across: std.ArrayList(*c.LpNode) = .empty,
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
        for (0..p.built.len) |i| {
            if (p.relHasNameExact(i, name)) return true;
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
        p.cte_scope = try p.hub.pushWith(sel.with, p.cte_scope);
        try sql_parser.pushNotsDown(@constCast(root), p.lp);
        try p.walkFrom(sel.from orelse return p.no(.from));
        if (p.rels.items.len == 0) return p.no(.from);
        if (p.rels.items.len < 2 and !p.is_child and p.rels.items[0].backing != .stage) return p.no(.from);
        const built = try p.arena.alloc(plan.Relation, p.rels.items.len);
        p.hold_types = true;
        for (p.rels.items, built, 0..) |written, *rel, i| rel.* = try p.relation(written, @intCast(i));
        p.built = built;
        // Shipping stages CTEs first (`stages.zig:653`); the join route unquotes the outer root after that.
        try sql_join.unquoteAliases(@constCast(root), p.lp);
        const tables = try p.sides();
        if (built.len > 1) try p.normalizeFrom(@constCast(root), tables);
        try sql_join.flatten(sel.where, &p.conds, p.arena);
        try p.qualify(@constCast(root), tables);
        if (built.len > 1) try p.hoistOrs(@constCast(root), tables);
        try p.fillFiles(sel, built);
        const join_list: []const plan.Join = if (built.len == 1) &.{} else try p.bindJoins(tables, built);
        p.hold_types = false;
        if (p.held_column_type) return p.no(.column_type);
        try p.pushFilters(tables, built);
        if (built.len > 1) try p.refuseJoinAlias(root, built, join_list);
        const grouped = try p.groups(sel, built);
        const row = try p.synthMeta(built);
        const keys = try p.bindKeys(built, grouped, row);
        if (built.len > 1) try p.bindOuter(tables, built, join_list, row);
        var bound = try p.finish(sel, built, join_list, grouped, row, keys);
        bound.aggregate.filter = try p.rowFilter(tables, row, p.across.items);
        return bound;
    }

    fn leafCallback(p: *const Planner) sql_join.Leaf {
        return .{
            .ctx = p,
            .resolve = struct {
                fn f(ctx: *const anyopaque, node: *const c.LpNode) ?sql_join.FromTable {
                    const self: *const Planner = @ptrCast(@alignCast(ctx));
                    const entry = self.derived.get(node) orelse return null;
                    return .{ .path = "", .alias = entry.alias };
                }
            }.f,
        };
    }

    fn bindDerived(p: *Planner, node: *const c.LpNode, is_sole: bool) PlanError!void {
        switch (node.kind) {
            c.LP_JOIN_CLAUSE => {
                if (node.u.join.left) |l| try p.bindDerived(l, false);
                if (node.u.join.right) |r| try p.bindDerived(r, false);
            },
            c.LP_FROM_TABLE => {},
            c.LP_FROM_SUBQUERY => {
                const sub = node.u.from_subquery.select orelse return p.no(.join_kind);
                // Non-SELECT subqueries (e.g. parenthesized joins) stay unrecorded so `flattenFrom` declines `.join_kind`.
                if (sub.*.kind != c.LP_STMT_SELECT) return;
                const alias = if (node.u.from_subquery.alias) |raw|
                    try sql_join.unquoteDouble(p.arena, std.mem.span(raw))
                else if (is_sole)
                    "__sub"
                else
                    return p.no(.join_kind);
                const id = try p.hub.bindStageNode(p.cte_scope, sub);
                try p.derived.put(p.arena, node, .{ .stage = id, .alias = alias });
            },
            else => {},
        }
    }

    /// The FROM's tables in order, as shipping lists them (`sql_join.flattenFrom`): a comma is a join with no ON.
    /// Its conjuncts wait for `normalizeFrom`, which needs the relations bound.
    fn walkFrom(p: *Planner, from: *c.LpNode) PlanError!void {
        try p.bindDerived(from, from.kind != c.LP_JOIN_CLAUSE);
        if (from.kind != c.LP_JOIN_CLAUSE) {
            try p.rels.append(p.arena, try p.relWrite(from));
            return;
        }
        var tables: std.ArrayList(*c.LpNode) = .empty;
        var nulls: std.ArrayList(sql_join.NullSide) = .empty;
        sql_join.flattenFrom(from, &tables, null, &nulls, p.leafCallback(), p.arena) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.join_kind),
        };
        // Only the two-table RIGHT JOIN pads its first table.
        p.swapped = nulls.items.len != 0 and nulls.items[0].table == 0;
        if (p.swapped) std.mem.swap(*c.LpNode, &tables.items[0], &tables.items[1]);
        for (tables.items) |t| try p.rels.append(p.arena, try p.relWrite(t));
    }

    /// A subquery in FROM, bound read-only into `p.derived` by `bindDerived`.
    fn derivedLeaf(p: *Planner, node: *const c.LpNode) PlanError!RelWrite {
        const entry = p.derived.get(node) orelse return p.no(.join_kind);
        return .{ .qualifier = entry.alias, .backing = .{ .stage = entry.stage } };
    }

    /// The FROM as shipping's join routes ready it, in their order (`sql_open`): a LEFT JOIN whose padded rows the
    /// WHERE or an enclosing INNER ON cannot keep becomes INNER (`simplifyLeftJoins`), and a two-table USING becomes
    /// its ON (`lowerUsing`). Then the conjuncts are listed by the join that wrote them.
    fn normalizeFrom(p: *Planner, root: *c.LpNode, s: sql_join.Sides) PlanError!void {
        var tables: std.ArrayList(*c.LpNode) = .empty;
        var nulls: std.ArrayList(sql_join.NullSide) = .empty;
        p.listFrom(root, s, &tables, &nulls) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.join_kind),
        };
        p.inner_len = p.conds.items.len;
        const outers = try p.arena.alloc(OuterOn, nulls.items.len);
        for (nulls.items, outers) |side, *o| {
            const rel = if (p.swapped) 1 - side.table else side.table;
            o.* = .{ .rel = rel, .lo = p.conds.items.len, .hi = p.conds.items.len + side.on.items.len };
            try p.conds.appendSlice(p.arena, side.on.items);
        }
        p.outers = outers;
        p.on_len = p.conds.items.len;
    }

    /// An OR whose every branch holds the same key equality is that key, each table's own conditions ORed across
    /// the branches, and what is left of the OR (`sql_join.hoistOrs`, PDS-H q19's shape): the key joins, the rest
    /// filters. Only among inner joins: an outer join's rows do not depend on the WHERE, so nothing of it may
    /// become that join's key or its table's filter.
    fn hoistOrs(p: *Planner, root: *c.LpNode, s: sql_join.Sides) PlanError!void {
        if (p.outers.len != 0) return;
        const parsed: sql_join.Parsed = .{ .arena = p.lp, .root = root };
        const hoisted = sql_join.hoistOrs(p.arena, parsed, s, p.conds.items) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.column),
        } orelse return;
        p.conds = hoisted;
        p.inner_len = hoisted.items.len;
        p.on_len = hoisted.items.len;
    }

    fn listFrom(
        p: *Planner,
        root: *c.LpNode,
        s: sql_join.Sides,
        tables: *std.ArrayList(*c.LpNode),
        nulls: *std.ArrayList(sql_join.NullSide),
    ) sql_join.Error!void {
        const leaf = p.leafCallback();
        if (try sql_join.leftJoinNodes(p.arena, root, leaf)) |nodes| {
            _ = try sql_join.simplifyLeftJoins(p.arena, root, nodes, s.t, leaf);
        }
        try sql_join.lowerUsing(p.arena, root, s.t);
        try sql_join.flattenFrom(root.u.select.from.?, tables, &p.conds, nulls, leaf, p.arena);
    }

    /// The relations as `sql_join.Sides` names them, so a name resolves and a conjunct is classified by the shipping
    /// functions. Two relations of one qualifier would leave a qualified name meaning either.
    fn sides(p: *Planner) PlanError!sql_join.Sides {
        const n = p.rels.items.len;
        const aliases = try p.arena.alloc([]const u8, n);
        const all = try p.arena.alloc(usize, n);
        // One name a table: shipping counts the tables by these (`lowerUsing`, `simplifyLeftJoins`).
        const paths = try p.arena.alloc([]const u8, n);
        for (p.rels.items, aliases, all, paths, 0..) |rel, *alias, *slot, *path, i| {
            for (p.rels.items[0..i]) |before| {
                if (std.ascii.eqlIgnoreCase(before.qualifier, rel.qualifier)) return p.no(.relation);
            }
            alias.* = try p.arena.dupeSentinel(u8, rel.qualifier, 0);
            slot.* = i;
            path.* = switch (rel.backing) {
                .file => |fp| fp,
                .cte_arms => |arms| arms[0].path,
                .stage => rel.qualifier,
            };
        }
        const t: sql_join.Tables = .{ .paths = paths, .has = tableHas, .rows = &.{}, .ctx = p };
        return .{ .t = t, .tables = all, .aliases = aliases };
    }

    fn relHasNameExact(p: *const Planner, table: usize, name: []const u8) bool {
        const rel = p.built[table];
        if (p.rels.items[table].backing != .file) {
            for (rel.names) |have| if (std.mem.eql(u8, have, name)) return true;
            return false;
        }
        return if (metadata.resolveColumn(p.sources.meta(rel.arms[0].source), name)) |_| true else |_| false;
    }

    fn tableHas(ctx: *const anyopaque, table: usize, name: []const u8) bool {
        const p: *const Planner = @ptrCast(@alignCast(ctx));
        return p.relHasNameExact(table, name);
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
        if (node.kind == c.LP_FROM_SUBQUERY) return p.derivedLeaf(node);
        if (node.kind != c.LP_FROM_TABLE) return p.no(.from);
        const t = &node.u.from_table;
        if (t.name == null or t.schema != null or t.indexed_by != null) return p.no(.relation);
        if (t.func_args.count != 0) return p.no(.relation);
        const name = try p.text(t.name);
        var qualifier = if (t.alias != null) try p.text(t.alias) else name;
        if (t.single_quoted != 0) {
            // A file without an alias goes by its own name (`t.k` for 'dir/t.parquet'), as shipping names it.
            if (t.alias == null) qualifier = (sql_join.FromTable{ .path = name, .alias = null }).name();
            return .{ .qualifier = qualifier, .backing = .{ .file = name } };
        }
        const resolved = (try p.hub.resolveCte(p.cte_scope, name)) orelse return p.no(.relation);
        return .{
            .qualifier = qualifier,
            .backing = switch (resolved) {
                .arms => |arms| .{ .cte_arms = arms },
                .stage => |sid| .{ .stage = sid },
            },
        };
    }

    fn relation(p: *Planner, written: RelWrite, idx: u8) PlanError!plan.Relation {
        const id: plan.Rel = @fromBackingInt(idx);
        const arm_writes = switch (written.backing) {
            .file => |fp| {
                const arms = try inputs.expand(p.arena, p.sources, fp);
                // File relations take names from later uses; filled after the first pass with every leaf the query names.
                const rel: plan.Relation = .{
                    .id = id,
                    .qualifier = written.qualifier,
                    .names = &.{},
                    .types = &.{},
                    .arms = arms,
                };
                assertBacking(rel);
                return rel;
            },
            .stage => |sid| return stageRelation(id, written.qualifier, sid, p.hub.schemaOf(sid), null),
            .cte_arms => |arms| arms,
        };
        const names = arm_writes[0].aliases;
        const arms = try p.arena.alloc(plan.Arm, arm_writes.len);
        const types = try p.arena.alloc(plan.Type, names.len);
        var settled = try p.arena.alloc(?plan.Type, names.len);
        @memset(settled, null);
        const arm_tys = try p.arena.alloc([]plan.Type, arm_writes.len);
        for (arm_writes, arms, arm_tys) |armw, *arm, *tys| {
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
            if (!plan.castWidens(from, to)) return p.no(.column_type);
        };
        const rel: plan.Relation = .{ .id = id, .qualifier = written.qualifier, .names = names, .types = types, .arms = arms };
        assertBacking(rel);
        return rel;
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
                        if (!plan.castWidens(from, to)) return p.no(.column_type);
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
        if (a == .int and got == .int and a.int.minValue() < 0 and got.int.minValue() < 0)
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
        const expand_star = try p.singleStar(sel, rels);
        for (p.rels.items, rels) |written, *rel| {
            if (written.backing != .file) continue;
            var names: std.ArrayList([]const u8) = .empty;
            const first_src = rel.arms[0].source;
            const first = p.sources.meta(first_src);
            if (expand_star) {
                for (0..metadata.leafCount(first)) |li| {
                    const elem = metadata.leafSchemaElement(first, li) orelse return p.no(.column_shape);
                    if (elem.repetition_type == .REPEATED) return p.no(.column_shape);
                    const leaf_name = (try metadata.leafPath(p.arena, first, li)) orelse return p.no(.column_shape);
                    if (std.mem.indexOfScalar(u8, leaf_name, '.') != null) return p.no(.column_shape);
                    for (names.items) |have| if (std.mem.eql(u8, have, leaf_name)) return p.no(.column_shape);
                    try names.append(p.arena, leaf_name);
                }
            }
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

    /// The join graph and what is left of every conjunct over several relations, by shipping's rules for a join's
    /// conjuncts (`sql_join_stage.planWithMetas`). Of the inner ON conjuncts and the WHERE's: every equality of two
    /// columns whose types pair as a key (`sql_join.keyEquality`, `Sides.keyable`) is one, even a second one between
    /// two relations, unless the later relation is an outer join's, whose key only its own ON gives. Of an outer
    /// join's ON: such an equality with that join's relation on one side. Then, of what neither took, in the same
    /// order: an equality with one relation on each side (`exprKeyEquality`) joins them if nothing has yet, its key
    /// types checked as `validateEdges` checks them. Any other conjunct of an outer ON decides which rows match
    /// (`on_rest`); any other filters the joined rows (`across`).
    fn bindJoins(p: *Planner, s: sql_join.Sides, rels: []plan.Relation) PlanError![]const plan.Join {
        var list: std.ArrayList(plan.Join) = .empty;
        var rest: std.ArrayList(*c.LpNode) = .empty;
        // The joined component each relation is in.
        const part = try p.arena.alloc(usize, rels.len);
        for (part, 0..) |*slot, i| slot.* = i;
        p.on_rest = try p.arena.alloc(std.ArrayList(*c.LpNode), rels.len);
        @memset(p.on_rest, .empty);
        for (p.outers) |o| rels[o.rel].outer = true;
        for (p.conds.items, 0..) |n, i| {
            if (i >= p.inner_len and i < p.on_len) continue;
            if (@popCount(try p.reads(s, n)) < 2) continue;
            if (try p.columnKeys(s, rels, n)) |eq| if (!rels[@max(eq.l, eq.x)].outer) {
                try p.addJoin(&list, part, eq.a, eq.b, false);
                continue;
            };
            try rest.append(p.arena, n);
        }
        for (p.outers) |o| {
            var later: std.ArrayList(*c.LpNode) = .empty;
            for (p.conds.items[o.lo..o.hi]) |n| {
                const set = try p.reads(s, n);
                // An ON reads its own join's tables: one joined later is not there yet.
                if (set >> @intCast(o.rel + 1) != 0) return p.no(.join_kind);
                if (set == @as(u64, 1) << @intCast(o.rel)) continue;
                if (try p.columnKeys(s, rels, n)) |eq| if (eq.l == o.rel or eq.x == o.rel) {
                    try p.addJoin(&list, part, eq.a, eq.b, true);
                    continue;
                };
                try later.append(p.arena, n);
            }
            for (later.items) |n| {
                if (try p.exprKeys(s, n)) |eq| if ((eq.lt == o.rel or eq.rt == o.rel) and part[eq.lt] != part[eq.rt]) {
                    try p.addExprJoin(&list, part, rels, eq, true);
                    continue;
                };
                try p.on_rest[o.rel].append(p.arena, n);
            }
        }
        for (rest.items) |n| {
            if (try p.exprKeys(s, n)) |eq| if (!rels[@max(eq.lt, eq.rt)].outer and part[eq.lt] != part[eq.rt]) {
                try p.addExprJoin(&list, part, rels, eq, false);
                continue;
            };
            try p.across.append(p.arena, n);
        }
        // Relations no equality joins are a product, which is not this slice.
        for (part) |at| if (at != part[0]) return p.no(.join_shape);
        return list.items;
    }

    const ColumnKeys = struct { l: usize, x: usize, a: KeyAt, b: KeyAt };

    /// `n` as an equality of two relations' columns whose types pair as one key, or null.
    fn columnKeys(p: *Planner, s: sql_join.Sides, rels: []plan.Relation, n: *c.LpNode) PlanError!?ColumnKeys {
        const eq = sql_join.keyEquality(s, n) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.column),
        } orelse return null;
        const a = try p.joinKey(rels, eq.l_ref);
        const b = try p.joinKey(rels, eq.x_ref);
        _ = hash_join.KeySpec.resolvePair(try p.keyElem(rels, a), try p.keyElem(rels, b)) catch return null;
        return .{ .l = eq.l, .x = eq.x, .a = a, .b = b };
    }

    fn exprKeys(p: *Planner, s: sql_join.Sides, n: *c.LpNode) PlanError!?sql_join_stage.ExprKeyEq {
        return sql_join_stage.exprKeyEquality(p.arena, s, n) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return p.no(.join_condition),
        };
    }

    fn addExprJoin(
        p: *Planner,
        list: *std.ArrayList(plan.Join),
        part: []usize,
        rels: []plan.Relation,
        eq: sql_join_stage.ExprKeyEq,
        is_left: bool,
    ) PlanError!void {
        const a = try p.joinKey(rels, eq.l_node);
        const b = try p.joinKey(rels, eq.r_node);
        try p.checkJoinKeys(rels, a, b);
        try p.addJoin(list, part, a, b, is_left);
    }

    /// What an outer join's relation waits for and what its ON still decides, once the joined row is known: the
    /// order rule is shipping's (`sql_join_stage.outerDeps`).
    fn bindOuter(
        p: *Planner,
        s: sql_join.Sides,
        rels: []plan.Relation,
        joins: []const plan.Join,
        row: *const schema.FileMetaData,
    ) PlanError!void {
        if (p.outers.len == 0) return;
        const deps = try p.arena.alloc(u64, rels.len);
        const outer = try p.arena.alloc(bool, rels.len);
        const on_reads = try p.arena.alloc(u64, rels.len);
        @memset(deps, 0);
        for (rels, p.on_rest, outer, on_reads) |*rel, nodes, *is_outer, *set| {
            is_outer.* = rel.outer;
            set.* = 0;
            for (nodes.items) |n| set.* |= try p.reads(s, n);
            rel.on_residual = try p.rowFilter(s, row, nodes.items);
        }
        sql_join_stage.outerDeps(deps, outer, try linksOf(p.arena, joins), on_reads);
        for (rels, deps) |*rel, waits| rel.deps = waits;
    }

    /// `nodes` as one predicate over the joined row, every column named as the row names it; null for none.
    fn rowFilter(
        p: *Planner,
        s: sql_join.Sides,
        row: *const schema.FileMetaData,
        nodes: []const *c.LpNode,
    ) PlanError!?filter_ast.Filter {
        if (nodes.len == 0) return null;
        const bound = try p.arena.alloc(filter_ast.Filter, nodes.len);
        for (nodes, bound) |n, *out| {
            for (try sql_join.columnRefs(n, p.arena)) |ref| {
                const at = s.at(ref) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    else => return p.no(.column),
                } orelse return p.no(.column);
                ref.u.column_ref.table = @constCast(s.aliases[at].ptr);
            }
            const pred = p.lower.predicate(n, 0) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.predicate),
            };
            out.* = filter_parser.bindSyntax(p.arena, pred, row, null) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return p.no(.predicate),
            };
        }
        return if (bound.len == 1) bound[0] else try filter_ast.join(p.arena, true, bound);
    }

    fn addJoin(
        p: *Planner,
        list: *std.ArrayList(plan.Join),
        part: []usize,
        a: KeyAt,
        b: KeyAt,
        is_left: bool,
    ) PlanError!void {
        try list.append(p.arena, .{
            .left = .{ .producer = plan.bindingId(a.rel), .col_idx = a.pos, .sql = a.ty, .op = a.op },
            .right = .{ .producer = plan.bindingId(b.rel), .col_idx = b.pos, .sql = b.ty, .op = b.op },
            .is_left = is_left,
        });
        const from = part[plan.relIndex(b.rel)];
        for (part) |*slot| {
            if (slot.* == from) slot.* = part[plan.relIndex(a.rel)];
        }
    }

    /// Shipping's join-key rule (`sql_join_run.validateEdges`): `resolvePair`, then `isKeyable`. The CLI reports that
    /// refusal only when its lookup join, which it asks first, could have read both keys (`lookup.KeyDomain.of`):
    /// for a key the lookup join does not read (a UUID) it reports the lookup join's own, which is not this slice's.
    fn checkJoinKeys(p: *Planner, rels: []plan.Relation, probe: KeyAt, dim: KeyAt) PlanError!void {
        const l_elem = try p.keyElem(rels, probe);
        const r_elem = try p.keyElem(rels, dim);
        _ = hash_join.KeySpec.resolvePair(l_elem, r_elem) catch {
            if (!hash_join.KeySpec.isKeyable(l_elem)) return error.JoinKeyType;
            if (!hash_join.KeySpec.isKeyable(r_elem)) return error.JoinKeyType;
            if (lookup.KeyDomain.of(l_elem) == null or lookup.KeyDomain.of(r_elem) == null) return p.no(.key_type);
            return error.JoinKeyTypeMismatch;
        };
    }

    fn keyElem(p: *Planner, rels: []plan.Relation, at: KeyAt) PlanError!schema.SchemaElement {
        const idx = plan.relIndex(at.rel);
        const rel = rels[idx];
        if (rel.stage != null) return plan.elemOf(rel.names[at.pos], rel.types[at.pos]);
        const arm = rel.arms[0];
        return switch (arm.values[at.pos]) {
            .leaf => |leaf| blk: {
                const meta = arm.settled orelse p.sources.meta(arm.source);
                const elem = metadata.leafSchemaElement(meta, leaf) orelse return error.UnknownColumn;
                // For an unkeyable glob (e.g. INTEGER with DOUBLE), shipping's first error
                // depends on the other key. Leave it to shipping in either file order.
                if (rel.arms.len > 1 and p.rels.items[idx].backing == .file and !hash_join.KeySpec.isKeyable(elem))
                    return p.no(.key_type);
                break :blk elem;
            },
            .cast, .constant => plan.elemOf(rel.names[at.pos], rel.types[at.pos]),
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

    /// A conjunct that reads one relation is that relation's filter: in an outer ON when the relation is that
    /// join's own, and elsewhere unless an outer join pads the relation, whose padded rows the conjunct must still
    /// meet (`across`).
    fn pushFilters(p: *Planner, s: sql_join.Sides, rels: []plan.Relation) PlanError!void {
        for (p.conds.items, 0..) |n, i| {
            const set = try p.reads(s, n);
            if (@popCount(set) > 1) continue;
            if (set == 0) return p.no(.where_scope);
            const own_on = for (p.outers) |o| {
                if (i >= o.lo and i < o.hi) break o.rel == @ctz(set);
            } else null;
            // Another relation's column alone in an outer ON is one of `bindJoins`' `on_rest`.
            if (own_on == false) continue;
            if (own_on == null and rels[@ctz(set)].outer) {
                try p.across.append(p.arena, n);
                continue;
            }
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
        if (rel.stage) |*sr| {
            const st = p.hub.schemaOf(sr.id);
            switch (try p.rewritePred(rel, null, conj)) {
                .true_ => {},
                .false_ => return p.no(.predicate),
                .pred => |pred| {
                    const bound = filter_parser.bindSyntax(p.arena, pred, st.meta, null) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        error.UnknownColumn => return error.UnknownColumn,
                        else => return p.no(.predicate),
                    };
                    sr.filter = if (sr.filter) |have| try filter_ast.join(p.arena, true, &.{ have, bound }) else bound;
                },
            }
            return;
        }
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

    fn rewritePred(p: *Planner, rel: *const plan.Relation, arm: ?*const plan.Arm, pred: syntax.Predicate) PlanError!Fold {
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
                if (arm) |a| if (a.values[pos] == .constant) {
                    if (cmp.operand.make_date) return p.no(.predicate);
                    return foldConst(p, a.values[pos].constant, cmp.op, cmp.value);
                };
                var rewritten = cmp;
                rewritten.operand.column = try p.armOperandName(rel, arm, cmp.operand);
                return .{ .pred = .{ .comparison = rewritten } };
            },
            .null_check => |nc| {
                const pos = try p.relPos(rel, nc.column);
                const a = arm orelse return .{ .pred = .{ .null_check = .{ .column = rel.names[pos], .is_not = nc.is_not } } };
                const leaf = switch (a.values[pos]) {
                    .leaf => |idx| idx,
                    .cast => |cast| cast.leaf,
                    .constant => |k| return if ((k == .null) != nc.is_not) .true_ else .false_,
                };
                return .{ .pred = .{ .null_check = .{ .column = try p.leafName(a.source, leaf), .is_not = nc.is_not } } };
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

    fn armOperandName(p: *Planner, rel: *const plan.Relation, arm: ?*const plan.Arm, op: syntax.Operand) PlanError![]const u8 {
        const pos = try p.relPos(rel, op.column);
        const a = arm orelse return rel.names[pos];
        // Only the leaf's name changes. Dropping make_date turns an invalid make_date(DATE) into a valid comparison
        // of the stored column, and a cast to DOUBLE changes FLOAT vs literal rounding in filter_parser.
        return switch (a.values[pos]) {
            .leaf => |idx| p.leafName(a.source, idx),
            .cast => |cast| if (op.make_date)
                p.no(.predicate)
            else if (cast.to == .double)
                p.no(.where_scope)
            else
                p.leafName(a.source, cast.leaf),
            .constant => p.no(if (op.make_date) .predicate else .where_scope),
        };
    }

    fn rewriteExprPtr(p: *Planner, rel: *const plan.Relation, arm: ?*const plan.Arm, expr: *const syntax.Expr) PlanError!*const syntax.Expr {
        const out = try p.arena.create(syntax.Expr);
        out.* = try p.rewriteExpr(rel, arm, expr.*);
        return out;
    }

    fn rewriteExpr(p: *Planner, rel: *const plan.Relation, arm: ?*const plan.Arm, expr: syntax.Expr) PlanError!syntax.Expr {
        return switch (expr) {
            .number, .string, .bool_, .null_ => expr,
            .column => |col| {
                const pos = try p.relPos(rel, col);
                const a = arm orelse return .{ .column = rel.names[pos] };
                return switch (a.values[pos]) {
                    .leaf => |idx| .{ .column = try p.leafName(a.source, idx) },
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

    fn singleStar(p: *Planner, sel: anytype, rels: []const plan.Relation) PlanError!bool {
        if (rels.len != 1 or sel.group_by.count != 0 or sel.having != null or sel.result_columns.count != 1) return false;
        const rc = nodeOf(sel.result_columns.items[0]) orelse return false;
        const expr: *const c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) blk: {
            if (rc.u.result_column.alias != null) return false;
            break :blk rc.u.result_column.expr orelse return false;
        } else rc;
        if (expr.kind != c.LP_EXPR_STAR) return false;
        if (expr.u.star.table) |raw_t| {
            if (!std.ascii.eqlIgnoreCase(std.mem.span(raw_t), rels[0].qualifier)) return p.no(.column);
        }
        return true;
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
        if (try p.singleStar(sel, rels)) {
            const names = rels[0].names;
            if (names.len == 0) return p.no(.column_shape);
            const out = try p.arena.alloc(plan.Ref, names.len);
            for (names, out, 0..) |name, *ref, i| {
                for (names[0..i]) |prev| if (std.mem.eql(u8, prev, name)) return p.no(.column_shape);
                ref.* = .{ .rel = rels[0].id, .pos = @intCast(i) };
            }
            return out;
        }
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
        const expand_star = try p.singleStar(sel, rels);
        if (!is_rows and grouped.len == 0) {
            if (sel.limit) |lim| if (lim.*.u.limit.offset != null) return p.no(.clause);
        }
        const n: usize = if (expand_star) grouped.len else @intCast(sel.result_columns.count);
        if (n == 0) return p.no(.select_item);
        var hidden: std.ArrayList(ast.SelectColumn) = .empty;
        var hidden_nodes: std.ArrayList(*const c.LpNode) = .empty;
        var aggs: std.ArrayList(agg.AggCall) = .empty;
        const select_cols = try p.arena.alloc(ast.SelectColumn, n);
        const select_refs = try p.arena.alloc(?plan.Ref, n);
        @memset(select_refs, null);
        const nodes = try p.arena.alloc(*const c.LpNode, n);
        if (expand_star) {
            for (grouped, rels[0].names, keys, select_cols, select_refs) |ref, name, key, *sc, *sr| {
                sr.* = ref;
                sc.* = .{ .expr = name, .alias = null, .role = .key, .bound_expr = key };
            }
        } else for (0..n) |i| {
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
            elems[i] = plan.elemOf(try std.fmt.allocPrint(p.arena, "{s}.{s}", .{ rel.qualifier, name }), ty);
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
                for (rels, 0..) |_, ri| if (p.relHasNameExact(ri, name)) {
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
        if (p.rels.items[plan.relIndex(rel.id)].backing != .file) return false;
        return p.fileHas(rel.arms[0].source, name, false);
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

/// The joins as the shipping order rules read them (`sql_join_stage.Link`), by relation.
pub fn linksOf(a: std.mem.Allocator, joins: []const plan.Join) ![]const sql_join_stage.Link {
    const links = try a.alloc(sql_join_stage.Link, joins.len);
    for (joins, links) |j, *l| l.* = .{
        .left_member = @backingInt(j.left.producer),
        .right_member = @backingInt(j.right.producer),
        .is_left = j.is_left,
    };
    return links;
}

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
// its qualified name in plan.elemOf just like the other columns of the synthetic row.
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
        .i128 => return p.no(.column_type),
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
            if (i.type.minValue() >= 0 or i.type == .i128) return p.no(.column_type);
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

pub const max_stage_depth: u16 = 64;
pub const StageSchema = struct { names: []const []const u8, types: []const plan.Type, meta: *const schema.FileMetaData };
pub const CteResolved = union(enum) { arms: []const ArmWrite, stage: plan.StageId };
pub const CteEntry = struct { name: []const u8, node: *const c.LpNode, resolved: ?CteResolved = null, active: bool = false };
pub const CteScope = struct { entries: []CteEntry, len: usize, parent: ?*const CteScope = null };
const CteHit = struct { entry: *CteEntry, inner: CteScope };

/// Every relation has exactly one backing (`arms` OR `stage`), including empty-result stages.
pub fn assertBacking(rel: plan.Relation) void {
    std.debug.assert((rel.arms.len != 0) != (rel.stage != null));
}

pub fn stageRelation(id: plan.Rel, qualifier: []const u8, stage_id: plan.StageId, st: StageSchema, filter: ?filter_ast.Filter) plan.Relation {
    const rel: plan.Relation = .{ .id = id, .qualifier = qualifier, .names = st.names, .types = st.types, .arms = &.{}, .stage = .{ .id = stage_id, .filter = filter } };
    assertBacking(rel);
    return rel;
}

/// Lexical scope visible inside CTE `name` (earlier siblings, itself, and enclosing scopes).
pub fn cteScopeFor(scope: ?*const CteScope, name: []const u8) ?CteScope {
    return if (lookupCte(scope, name)) |hit| hit.inner else null;
}

fn lookupCte(scope: ?*const CteScope, name: []const u8) ?CteHit {
    var cur = scope;
    while (cur) |at| : (cur = at.parent) {
        var k = at.len;
        while (k > 0) {
            k -= 1;
            if (std.ascii.eqlIgnoreCase(at.entries[k].name, name))
                return .{ .entry = &at.entries[k], .inner = .{ .entries = at.entries, .len = k + 1, .parent = at.parent } };
        }
    }
    return null;
}

fn checkCycle(entry: *const CteEntry) sql_cte.Error!void {
    if (entry.active) return sql_cte.Error.CteCircular;
}

/// Root-owned topological list of deduplicated child stage plans and shared AST/source context.
pub const StageHub = struct {
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    ilike_escape: []const u8 = "",
    sources: plan.Sources,
    decline: *?Decline,
    stages: std.ArrayList(*const plan.Plan) = .empty,
    schemas: std.ArrayList(StageSchema) = .empty,
    depth: u16 = 0,
    guard: stack_guard.Guard,

    pub fn init(arena: std.mem.Allocator, parsed: Parsed, sources: plan.Sources, decline: *?Decline) StageHub {
        return .{ .arena = arena, .lp = parsed.lp, .ilike_escape = parsed.ilike_escape, .sources = sources, .decline = decline, .guard = .start() };
    }

    pub fn schemaOf(h: *const StageHub, id: plan.StageId) StageSchema {
        return h.schemas.items[@backingInt(id)];
    }

    fn no(h: *StageHub, why: Decline) error{RebuildDeclined} {
        h.decline.* = why;
        return error.RebuildDeclined;
    }

    /// Push a `WITH` clause onto `parent`, matching shipping duplicate/recursive checks and lexical visibility.
    pub fn pushWith(h: *StageHub, with_node: ?*const c.LpNode, parent: ?*const CteScope) PlanError!?*const CteScope {
        const with = with_node orelse return parent;
        if (with.kind != c.LP_WITH or with.u.with.recursive != 0) return h.no(.cte);
        const list = &with.u.with.ctes;
        const count: usize = @intCast(list.count);
        const entries = try h.arena.alloc(CteEntry, count);
        for (0..count) |i| {
            const cte = list.items[i] orelse return h.no(.cte);
            if (cte.*.kind != c.LP_CTE or cte.*.u.cte.columns.count != 0) return h.no(.cte);
            const raw_name = cte.*.u.cte.name orelse return h.no(.cte);
            const body = cte.*.u.cte.select orelse return h.no(.cte);
            const name = try sql_parser.aliasText(h.arena, std.mem.span(raw_name));
            for (entries[0..i]) |prev| if (std.ascii.eqlIgnoreCase(prev.name, name)) return h.no(.cte);
            entries[i] = .{ .name = name, .node = body };
        }
        const scope = try h.arena.create(CteScope);
        scope.* = .{ .entries = entries, .len = count, .parent = parent };
        return scope;
    }

    /// Resolve `name` in `scope`: try the zero-materialization `cteArms` fast path first, else bind a stage once.
    pub fn resolveCte(h: *StageHub, scope: ?*const CteScope, name: []const u8) PlanError!?CteResolved {
        const hit = lookupCte(scope, try sql_parser.aliasText(h.arena, name)) orelse return null;
        if (hit.entry.resolved) |res| return res;
        try checkCycle(hit.entry);
        hit.entry.active = true;
        defer hit.entry.active = false;
        var arms: std.ArrayList(ArmWrite) = .empty;
        if (h.tryCteArms(&arms, hit.entry.node, 0)) |_| {
            const res: CteResolved = .{ .arms = arms.items };
            hit.entry.resolved = res;
            return res;
        } else |err| switch (err) {
            error.RebuildDeclined => h.decline.* = null,
            else => return err,
        }
        const id = try h.bindStageNode(&hit.inner, hit.entry.node);
        const res: CteResolved = .{ .stage = id };
        hit.entry.resolved = res;
        return res;
    }

    fn tryCteArms(h: *StageHub, out: *std.ArrayList(ArmWrite), node: *const c.LpNode, depth: u32) PlanError!void {
        if (depth > max_stage_depth) return h.no(.cte);
        if (node.kind == c.LP_COMPOUND_SELECT) {
            if (node.u.compound.op != c.LP_COMPOUND_UNION_ALL) return h.no(.cte);
            try h.tryCteArms(out, node.u.compound.left orelse return h.no(.cte), depth + 1);
            return h.tryCteArms(out, node.u.compound.right orelse return h.no(.cte), depth + 1);
        }
        if (node.kind != c.LP_STMT_SELECT) return h.no(.cte);
        const sel = &node.u.select;
        if (sel.distinct != 0 or sel.having != null or sel.limit != null or sel.with != null) return h.no(.cte);
        if (sel.group_by.count != 0 or sel.order_by.count != 0 or sel.window_defs.count != 0) return h.no(.cte);
        const n: usize = @intCast(sel.result_columns.count);
        if (n == 0) return h.no(.cte);
        const items = try h.arena.alloc(*const c.LpNode, n);
        const aliases = try h.arena.alloc([]const u8, n);
        for (0..n) |i| {
            var rc: *const c.LpNode = Planner.nodeOf(sel.result_columns.items[i]) orelse return h.no(.cte);
            var alias: ?[]const u8 = null;
            if (rc.kind == c.LP_RESULT_COLUMN) {
                if (rc.u.result_column.alias) |a| alias = try sql_parser.aliasText(h.arena, std.mem.span(a));
                rc = rc.u.result_column.expr orelse return h.no(.cte);
            }
            if (rc.kind == c.LP_EXPR_STAR or containsAgg(rc)) return h.no(.cte);
            items[i] = rc;
            aliases[i] = alias orelse try h.defaultAlias(rc, i, out.items.len == 0);
        }
        if (out.items.len != 0 and out.items[0].aliases.len != n) return h.no(.cte);
        const from_node = sel.from orelse return h.no(.cte);
        if (from_node.*.kind != c.LP_FROM_TABLE) return h.no(.cte);
        const t = &from_node.*.u.from_table;
        if (t.single_quoted == 0 or t.name == null or t.func_args.count != 0) return h.no(.cte);
        var lower: sql_lower.Lower = .{ .arena = h.arena, .lp_arena = h.lp, .ilike_escape = h.ilike_escape };
        const filter: ?syntax.Predicate = if (sel.where) |w| lower.predicate(w, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return h.no(.predicate),
        } else null;
        const arm_qual = try h.arena.dupe(u8, std.mem.span(if (t.alias != null) t.alias else t.name));
        try out.append(h.arena, .{
            .path = try h.arena.dupe(u8, std.mem.span(t.name)),
            .qualifier = arm_qual,
            .items = items,
            .aliases = aliases,
            .filter = filter,
            .where = sel.where,
        });
    }

    fn defaultAlias(h: *StageHub, node: *const c.LpNode, i: usize, publish: bool) PlanError![]const u8 {
        if (node.kind == c.LP_EXPR_COLUMN_REF and node.u.column_ref.column != null)
            return h.arena.dupe(u8, std.mem.span(node.u.column_ref.column));
        // The first arm publishes the CTE names. Later UNION ALL arms match by position.
        if (publish) return h.no(.cte);
        return std.fmt.allocPrint(h.arena, "col{d}", .{i});
    }

    fn checkScope(h: *StageHub, scope: ?*const CteScope, node: *const c.LpNode) PlanError!void {
        if (h.depth >= max_stage_depth or !h.guard.ok()) return h.no(.cte);
        h.depth += 1;
        defer h.depth -= 1;
        switch (node.kind) {
            c.LP_COMPOUND_SELECT => {
                if (node.u.compound.left) |l| try h.checkScope(scope, l);
                if (node.u.compound.right) |r| try h.checkScope(scope, r);
            },
            c.LP_STMT_SELECT => {
                const inner = try h.pushWith(node.u.select.with, scope);
                if (node.u.select.from) |from| try h.checkScope(inner, from);
            },
            c.LP_JOIN_CLAUSE => {
                if (node.u.join.left) |l| try h.checkScope(scope, l);
                if (node.u.join.right) |r| try h.checkScope(scope, r);
            },
            c.LP_FROM_SUBQUERY => try h.checkScope(scope, node.u.from_subquery.select orelse return h.no(.from)),
            c.LP_FROM_TABLE => {
                const t = &node.u.from_table;
                if (t.single_quoted != 0) return;
                if (t.name == null or t.schema != null or t.func_args.count != 0) return h.no(.relation);
                const hit = lookupCte(scope, try sql_parser.aliasText(h.arena, std.mem.span(t.name))) orelse return h.no(.relation);
                try checkCycle(hit.entry);
                if (hit.entry.resolved != null) return;
                hit.entry.active = true;
                defer hit.entry.active = false;
                try h.checkScope(&hit.inner, hit.entry.node);
            },
            else => return h.no(.cte),
        }
    }

    /// Bind a child SELECT AST node into `h.stages` without reparsing SQL.
    pub fn bindStageNode(h: *StageHub, scope: ?*const CteScope, node: *const c.LpNode) PlanError!plan.StageId {
        if (h.depth >= max_stage_depth or !h.guard.ok()) return h.no(.cte);
        h.depth += 1;
        defer h.depth -= 1;
        try h.checkScope(scope, node);
        if (node.kind != c.LP_STMT_SELECT) return h.no(.cte);
        const cloned: *c.LpNode = c.lp_node_clone(h.lp, @constCast(node)) orelse return error.OutOfMemory;
        var p: Planner = .{ .arena = h.arena, .lower = .{ .arena = h.arena, .lp_arena = h.lp, .ilike_escape = h.ilike_escape }, .decline = h.decline, .sources = h.sources, .lp = h.lp, .hub = h, .cte_scope = scope, .is_child = true };
        const child = try p.build(cloned);
        std.debug.assert(child.stages.len == 0);
        for (child.relations) |rel| assertBacking(rel);
        const st_schema = try stageSchemaOf(&p, &child);
        const idx = std.math.cast(u16, h.stages.items.len) orelse return h.no(.cte);
        const stored = try h.arena.create(plan.Plan);
        stored.* = child;
        try h.stages.append(h.arena, stored);
        try h.schemas.append(h.arena, st_schema);
        return @fromBackingInt(idx);
    }
};

fn stageSchemaOf(p: *Planner, child: *const plan.Plan) PlanError!StageSchema {
    const n = child.select.len;
    for (child.select) |sc| if (sc.alias == null and sc.role != .key) return p.no(.select_item);
    const raw_types = try scan.scan_binding.groupColTypes(p.arena, child.aggregate.outputs orelse return p.no(.select_item), child.keys, child.aggregate.calls, child.agg_sources, child.row);
    const post_plan = result_program.PostPlan.init(p.arena, child.select, child.result_order, raw_types, child.aggregate.calls, child.agg_sources) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.TypeMismatch, error.HavingTypeMismatch => return p.no(.column_type),
        error.DecimalScaleTooLarge, error.AvgDecimalScaleTooLarge => return p.no(.decimal_width),
        else => return p.no(.select_item),
    };
    const names = try p.arena.alloc([]const u8, n);
    const types = try p.arena.alloc(plan.Type, n);
    const elems = try p.arena.alloc(schema.SchemaElement, n);
    for (child.select, post_plan.types[0..n], names, types, elems) |sc, ct, *name, *ty, *elem| {
        name.* = sc.alias orelse sc.expr;
        ty.* = switch (ct.lane) {
            .i64 => if (ct.source) |src| try typeOfElem(p, src) else .{ .int = .i64 },
            .f64 => if (ct.source) |src| try typeOfElem(p, src) else .double,
            .string => if (ct.source) |src| try typeOfElem(p, src) else .text,
            .dec => .{ .decimal = ct.dec orelse return p.no(.column_type) },
            .avg, .avg_dec => return p.no(.column_type),
        };
        elem.* = plan.elemOf(name.*, ty.*);
    }
    const meta = try p.arena.create(schema.FileMetaData);
    meta.* = try mem_stage.metaOf(p.arena, elems, 0);
    return .{ .names = names, .types = types, .meta = meta };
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
