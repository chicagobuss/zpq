//! Recursive AST-level SQL optimizer behind `stage_plan.analyze`.
//! Pass 1: pushes safe predicates top-down across WITH CTEs, derived tables, joins (incl. LEFT JOIN ON
//! same-type exact equivalence), windows (PARTITION BY intersection), GROUP BY keys, and UNION [ALL].
const std = @import("std");
const c = @import("liteparser_c");
const sp = @import("stage_plan.zig");
const sql_parser = @import("sql_parser.zig");
const stack_guard = @import("../stack_guard.zig");

const CteInfo = struct {
    name: []const u8,
    node: *c.LpNode,
    schema: ?sp.BoundSchema = null,
    total_refs: usize = 0,
    seen_refs: usize = 0,
    unconstrained: bool = false,
    readers: std.ArrayList([]const *c.LpNode) = .empty,
};
const NullSide = struct { table: usize, on: std.ArrayList(*c.LpNode) = .empty };
const FlatFrom = struct {
    nodes: std.ArrayList(*c.LpNode) = .empty,
    inner_ons: std.ArrayList(*c.LpNode) = .empty,
    nulls: std.ArrayList(NullSide) = .empty,
    fn isNullSide(self: *const FlatFrom, t: usize) bool {
        for (self.nulls.items) |ns| if (ns.table == t) return true;
        return false;
    }
};
const BoundFrom = struct {
    flat: FlatFrom,
    schema: sp.BoundSchema,
    table_of_col: []usize,
    cte_of_table: []?usize,
    sub_schemas: []?sp.BoundSchema,
};
const EqEdge = struct { src_t: usize, src_col: sp.ColOrdinal, dst_t: usize, dst_col: sp.ColOrdinal };
const Ctx = struct {
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    provider: sp.SchemaProvider,
    guard: stack_guard.Guard,
    ctes: []CteInfo,
    no_grouping_sets: bool,
    changed: bool = false,
    pushed_window: bool = false,
    bind_err: ?[]const u8 = null,
};

pub fn pushPredicates(
    arena: std.mem.Allocator,
    root: *c.LpNode,
    clean_sql: []const u8,
    provider: sp.SchemaProvider,
    lp: *c.arena_t,
    text_rewritten: bool,
) ?sp.Decision {
    if (root.kind != c.LP_STMT_SELECT) return null;
    // Binding opens a footer (15 ms for one of 100 million rows), so not for a query no filter of which can move.
    if (!filterOverStage(root, stack_guard.Guard.start())) return null;
    const q: *c.LpNode = c.lp_node_clone(lp, root) orelse return null;
    var ctes_buf: []CteInfo = &.{};
    if (q.u.select.with != null) {
        const w = q.u.select.with.*.u.with;
        if (w.recursive != 0) return null;
        ctes_buf = arena.alloc(CteInfo, @intCast(w.ctes.count)) catch return null;
        for (0..ctes_buf.len) |i| {
            const cn: *c.LpNode = w.ctes.items[i] orelse return null;
            if (cn.u.cte.columns.count != 0) return null;
            const nm = sp.parseSqlAlias(arena, sp.spanOrEmpty(cn.u.cte.name)) catch return null;
            ctes_buf[i] = .{
                .name = nm,
                .node = cn.u.cte.select orelse return null,
                .total_refs = sp.countCteRefsInTree(arena, q, nm) orelse 0,
            };
        }
    }
    var ctx: Ctx = .{
        .arena = arena,
        .lp = lp,
        .provider = provider,
        .guard = stack_guard.Guard.start(),
        .ctes = ctes_buf,
        .no_grouping_sets = !sp.scanSyntaxHints(clean_sql).grouping,
    };
    for (0..ctx.ctes.len) |i| ctx.ctes[i].schema = resolveSchema(&ctx, ctx.ctes[i].node, i, 1);
    _ = optSelect(&ctx, q, &.{}, null, ctx.ctes.len, true);
    var ci: usize = ctx.ctes.len;
    while (ci > 0) {
        ci -= 1;
        const cte = &ctx.ctes[ci];
        const cs = cte.schema orelse continue;
        const inc: []const *c.LpNode = if (!cte.unconstrained and cte.seen_refs == cte.total_refs and
            cte.readers.items.len > 0) (combineReaders(&ctx, cte) orelse &.{}) else &.{};
        _ = optNode(&ctx, cte.node, inc, cs, ci);
    }
    if (!ctx.changed) return if (ctx.bind_err) |r| sp.decline(r) else null;
    sp.prepareForUnparse(arena, lp, q, text_rewritten) catch return null;
    const sql = sp.unparsed(arena, lp, q) orelse return null;
    return .{
        .rule = if (ctx.pushed_window) .window_partition_constant_predicate_pushdown else .group_key_predicate_pushdown,
        .reason = if (ctx.pushed_window)
            "pushed_partition_constant_predicate_below_windows"
        else
            "pushed_group_key_predicate_into_grouped_subquery",
        .action = .{ .rewritten_sql = .{ .sql = sql, .preserve_required_i64 = false } },
    };
}

/// Whether some SELECT of `node` has a WHERE or a join beside a subquery or a CTE name in its FROM: what `optSelect`
/// moves a predicate from, and where to.
fn filterOverStage(node: *c.LpNode, g: stack_guard.Guard) bool {
    if (!g.ok()) return true;
    switch (node.kind) {
        c.LP_COMPOUND_SELECT => {
            const l: *c.LpNode = node.u.compound.left orelse return true;
            const r: *c.LpNode = node.u.compound.right orelse return true;
            return filterOverStage(l, g) or filterOverStage(r, g);
        },
        c.LP_STMT_SELECT => {
            const sel = &node.u.select;
            if (sel.with != null) {
                const ctes = sel.with.*.u.with.ctes;
                for (0..@intCast(ctes.count)) |i| {
                    const cte: *c.LpNode = ctes.items[i] orelse return true;
                    const body: *c.LpNode = cte.u.cte.select orelse return true;
                    if (filterOverStage(body, g)) return true;
                }
            }
            const from: *c.LpNode = sel.from orelse return false;
            return filterOverFrom(from, sel.where != null or from.kind == c.LP_JOIN_CLAUSE, g);
        },
        else => return true,
    }
}

fn filterOverFrom(from: *c.LpNode, filtered: bool, g: stack_guard.Guard) bool {
    if (!g.ok()) return true;
    switch (from.kind) {
        c.LP_FROM_TABLE => return filtered and from.u.from_table.single_quoted == 0,
        c.LP_FROM_SUBQUERY => {
            const sub: *c.LpNode = from.u.from_subquery.select orelse return true;
            return filtered or filterOverStage(sub, g);
        },
        c.LP_JOIN_CLAUSE => {
            const l: *c.LpNode = from.u.join.left orelse return true;
            const r: *c.LpNode = from.u.join.right orelse return true;
            return filterOverFrom(l, filtered, g) or filterOverFrom(r, filtered, g);
        },
        else => return true,
    }
}

fn flattenFrom(n: *c.LpNode, out: *FlatFrom, a: std.mem.Allocator, g: stack_guard.Guard) bool {
    if (!g.ok()) return false;
    if (n.kind == c.LP_FROM_TABLE or n.kind == c.LP_FROM_SUBQUERY) {
        out.nodes.append(a, n) catch return false;
        return true;
    }
    if (n.kind != c.LP_JOIN_CLAUSE) return false;
    const j = n.u.join;
    const is_left = (j.join_type & c.LP_JOIN_LEFT) != 0;
    const ok_flags: c_int = if (is_left) c.LP_JOIN_LEFT | c.LP_JOIN_OUTER else c.LP_JOIN_INNER | c.LP_JOIN_CROSS;
    if ((j.join_type & ~ok_flags) != 0 or j.using_columns.count != 0) return false;
    const l: *c.LpNode = j.left orelse return false;
    const r: *c.LpNode = j.right orelse return false;
    if (!flattenFrom(l, out, a, g)) return false;
    if (is_left) {
        if (r.kind != c.LP_FROM_TABLE and r.kind != c.LP_FROM_SUBQUERY) return false;
        out.nodes.append(a, r) catch return false;
        var ns: NullSide = .{ .table = out.nodes.items.len - 1 };
        if (j.on_expr != null) sp.splitNodeAnd(a, j.on_expr, &ns.on) catch return false;
        out.nulls.append(a, ns) catch return false;
        return true;
    }
    if (!flattenFrom(r, out, a, g)) return false;
    if (j.on_expr != null) sp.splitNodeAnd(a, j.on_expr, &out.inner_ons) catch return false;
    return true;
}

fn resolveSchema(ctx: *Ctx, node: *c.LpNode, vis: usize, rel_id: sp.RelationId) ?sp.BoundSchema {
    if (!ctx.guard.ok()) return null;
    if (node.kind == c.LP_COMPOUND_SELECT) {
        const cs = node.u.compound;
        if (cs.op != c.LP_COMPOUND_UNION and cs.op != c.LP_COMPOUND_UNION_ALL) return null;
        const l: *c.LpNode = cs.left orelse return null;
        const r: *c.LpNode = cs.right orelse return null;
        const ls = resolveSchema(ctx, l, vis, rel_id) orelse return null;
        const rs = resolveSchema(ctx, r, vis, rel_id) orelse return null;
        if (ls.cols.len != rs.cols.len) return null;
        const cols = ctx.arena.alloc(sp.BoundCol, ls.cols.len) catch return null;
        for (ls.cols, rs.cols, cols) |lc, rc, *oc| {
            if (lc.col_type != .unknown and rc.col_type != .unknown and
                sp.unifyBranchColTypes(lc.col_type, rc.col_type) == null) return null;
            const ut: sp.ColType = if (lc.col_type != .unknown and lc.col_type.eql(rc.col_type))
                lc.col_type
            else
                .unknown;
            oc.* = .{ .name = lc.name, .col_type = ut, .non_null = lc.non_null and rc.non_null };
        }
        return .{ .rel_id = rel_id, .qualifier = null, .cols = cols };
    }
    if (node.kind != c.LP_STMT_SELECT or node.u.select.with != null) return null;
    const fr: *c.LpNode = node.u.select.from orelse return null;
    const bf = bindFrom(ctx, fr, vis, rel_id) orelse return null;
    const items = sp.bindSelectList(
        ctx.arena, node.u.select.result_columns, bf.schema, ctx.guard, false, false,
    ) catch |e| {
        ctx.bind_err = sp.bindErrorReason(e);
        return null;
    };
    if (sp.hasDuplicateOutputNames(items)) return null;
    return (sp.buildOutputSchemaAndAliases(ctx.arena, items, bf.schema, rel_id, null) catch return null).schema;
}

fn bindFrom(ctx: *Ctx, from_node: *c.LpNode, vis: usize, rel_id: sp.RelationId) ?BoundFrom {
    var flat: FlatFrom = .{};
    if (!flattenFrom(from_node, &flat, ctx.arena, ctx.guard)) return null;
    const nt = flat.nodes.items.len;
    const quals = ctx.arena.alloc([]const u8, nt) catch return null;
    const cte_of_t = ctx.arena.alloc(?usize, nt) catch return null;
    const sub_sch = ctx.arena.alloc(?sp.BoundSchema, nt) catch return null;
    var cols: std.ArrayList(sp.BoundCol) = .empty;
    var tbl_of_col: std.ArrayList(usize) = .empty;
    for (flat.nodes.items, 0..) |nd, ti| {
        cte_of_t[ti] = null;
        sub_sch[ti] = null;
        const start = cols.items.len;
        if (nd.kind == c.LP_FROM_TABLE) {
            const ft = nd.u.from_table;
            const raw = sp.spanOrEmpty(ft.name);
            if (ft.schema != null or ft.func_args.count != 0 or raw.len == 0) return null;
            const al: ?[]const u8 = if (ft.alias != null) sp.spanOrEmpty(ft.alias) else null;
            const cidx: ?usize = if (ft.single_quoted == 0) blk: {
                const nm = sp.parseSqlAlias(ctx.arena, raw) catch return null;
                var k: usize = vis;
                while (k > 0) {
                    k -= 1;
                    if (std.ascii.eqlIgnoreCase(ctx.ctes[k].name, nm)) break :blk k;
                }
                break :blk null;
            } else null;
            if (cidx) |ci| {
                quals[ti] = sp.parseSqlAlias(ctx.arena, al orelse raw) catch return null;
                cte_of_t[ti] = ci;
                sub_sch[ti] = ctx.ctes[ci].schema orelse return null;
            } else {
                const meta = ctx.provider.get(ctx.arena, raw) orelse return null;
                quals[ti] = sp.tableQualifierFromPath(raw, al);
                sp.addMetaCols(ctx.arena, &cols, meta, if (nt > 1) quals[ti] else null) catch return null;
            }
        } else {
            const fs = nd.u.from_subquery;
            const sub: *c.LpNode = fs.select orelse return null;
            sub_sch[ti] = resolveSchema(ctx, sub, vis, rel_id) orelse return null;
            quals[ti] = if (fs.alias != null)
                (sp.parseSqlAlias(ctx.arena, sp.spanOrEmpty(fs.alias)) catch return null)
            else
                "";
        }
        if (sub_sch[ti]) |ss| for (ss.cols) |cc| {
            var cp = cc;
            cp.qualifier = if (nt > 1 and quals[ti].len > 0) quals[ti] else null;
            cols.append(ctx.arena, cp) catch return null;
        };
        if (quals[ti].len > 0) for (quals[0..ti]) |pq| {
            if (pq.len > 0 and std.ascii.eqlIgnoreCase(pq, quals[ti])) return null;
        };
        for (start..cols.items.len) |_| tbl_of_col.append(ctx.arena, ti) catch return null;
    }
    const q0: ?[]const u8 = if (nt == 1 and quals[0].len > 0) quals[0] else null;
    return .{
        .flat = flat,
        .schema = .{ .rel_id = rel_id, .qualifier = q0, .cols = cols.items },
        .table_of_col = tbl_of_col.items,
        .cte_of_table = cte_of_t,
        .sub_schemas = sub_sch,
    };
}

/// Checked integer literal folding (`2002 - 1`, `2001 + 1`, `a * b`). Overflow leaves the node untouched.
fn foldIntLits(a: std.mem.Allocator, lp: *c.arena_t, node: *c.LpNode) void {
    if (node.kind != c.LP_EXPR_BINARY_OP) return;
    const l: *c.LpNode = node.u.binary.left orelse return;
    const r: *c.LpNode = node.u.binary.right orelse return;
    foldIntLits(a, lp, l);
    foldIntLits(a, lp, r);
    const op = node.u.binary.op;
    if (op != c.LP_OP_ADD and op != c.LP_OP_SUB and op != c.LP_OP_MUL) return;
    const lv = sp.parseLitNode(l) orelse return;
    const rv = sp.parseLitNode(r) orelse return;
    if (lv != .int_val or rv != .int_val) return;
    const li = std.math.cast(i64, lv.int_val) orelse return;
    const ri = std.math.cast(i64, rv.int_val) orelse return;
    const res: i64 = switch (op) {
        c.LP_OP_ADD => std.math.add(i64, li, ri) catch return,
        c.LP_OP_SUB => std.math.sub(i64, li, ri) catch return,
        c.LP_OP_MUL => std.math.mul(i64, li, ri) catch return,
        else => unreachable,
    };
    const txt = std.fmt.allocPrintSentinel(a, "{d}", .{@abs(res)}, 0) catch return;
    const z = c.lp_strdup(lp, txt.ptr) orelse return;
    if (res >= 0) {
        node.kind = c.LP_EXPR_LITERAL_INT;
        node.u.literal.value = z;
    } else {
        const inner: *c.LpNode = c.lp_node_alloc(lp, c.LP_EXPR_LITERAL_INT) orelse return;
        inner.u.literal.value = z;
        node.kind = c.LP_EXPR_UNARY_OP;
        node.u.unary = .{ .op = c.LP_UOP_MINUS, .operand = inner };
    }
}

const ColRewrite = union(enum) {
    strip,
    replace: sp.BoundCol,
    remap: struct { from: sp.BoundSchema, to: sp.BoundSchema },
};

fn rewriteColRefs(a: std.mem.Allocator, lp: *c.arena_t, node: *c.LpNode, mode: ColRewrite) bool {
    const St = struct {
        a: std.mem.Allocator,
        lp: *c.arena_t,
        mode: ColRewrite,
        ok: bool = true,
        fn enter(v: [*c]c.LpVisitor, nd: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            if (nd.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
            const ref = &nd.*.u.column_ref;
            switch (self.mode) {
                .strip => ref.table = null,
                .replace => |dst| {
                    ref.table = if (dst.qualifier) |q|
                        (sp.lpStr(self.a, self.lp, q) orelse { self.ok = false; return 2; })
                    else
                        null;
                    ref.column = sp.lpStr(self.a, self.lp, dst.name) orelse { self.ok = false; return 2; };
                },
                .remap => |rm| {
                    if (ref.schema != null) return 0;
                    const tbl: ?[]const u8 = if (ref.table != null) std.mem.span(ref.table) else null;
                    const ord = rm.from.findCol(tbl, sp.spanOrEmpty(ref.column)) orelse { self.ok = false; return 2; };
                    ref.table = null;
                    ref.column = sp.lpStr(self.a, self.lp, rm.to.cols[ord].name) orelse { self.ok = false; return 2; };
                },
            }
            return 0;
        }
    };
    var st: St = .{ .a = a, .lp = lp, .mode = mode };
    var vis: c.LpVisitor = .{ .user_data = &st, .enter = St.enter, .leave = null };
    return c.lp_ast_walk(node, &vis) == 0 and st.ok;
}

fn optNode(ctx: *Ctx, node: *c.LpNode, incoming: []const *c.LpNode, out_sch: sp.BoundSchema, vis: usize) []bool {
    const pushed = ctx.arena.alloc(bool, incoming.len) catch return &.{};
    @memset(pushed, false);
    if (!ctx.guard.ok()) return pushed;
    if (node.kind == c.LP_COMPOUND_SELECT) return optCompound(ctx, node, incoming, out_sch, vis, pushed);
    if (node.kind == c.LP_STMT_SELECT) return optSelect(ctx, node, incoming, out_sch, vis, false);
    return pushed;
}

fn collectCompound(
    a: std.mem.Allocator,
    n: *c.LpNode,
    op: c.LpCompoundOp,
    out: *std.ArrayList(*c.LpNode),
    g: stack_guard.Guard,
) bool {
    if (!g.ok()) return false;
    if (n.kind == c.LP_COMPOUND_SELECT and n.u.compound.op == op) {
        const l: *c.LpNode = n.u.compound.left orelse return false;
        const r: *c.LpNode = n.u.compound.right orelse return false;
        return collectCompound(a, l, op, out, g) and collectCompound(a, r, op, out, g);
    }
    out.append(a, n) catch return false;
    return true;
}

fn optCompound(
    ctx: *Ctx,
    node: *c.LpNode,
    incoming: []const *c.LpNode,
    out_sch: sp.BoundSchema,
    vis: usize,
    pushed: []bool,
) []bool {
    const op = node.u.compound.op;
    if (op != c.LP_COMPOUND_UNION and op != c.LP_COMPOUND_UNION_ALL) return pushed;
    var branches: std.ArrayList(*c.LpNode) = .empty;
    if (!collectCompound(ctx.arena, node, op, &branches, ctx.guard)) return pushed;
    const br_schs = ctx.arena.alloc(sp.BoundSchema, branches.items.len) catch return pushed;
    for (branches.items, br_schs) |br, *bs| {
        if (br.kind == c.LP_STMT_SELECT and (br.u.select.limit != null or br.u.select.order_by.count > 0)) {
            return pushed;
        }
        bs.* = resolveSchema(ctx, br, vis, out_sch.rel_id) orelse return pushed;
        if (bs.cols.len != out_sch.cols.len) return pushed;
    }
    const per_br = ctx.arena.alloc(std.ArrayList(*c.LpNode), branches.items.len) catch return pushed;
    for (per_br) |*l| l.* = .empty;
    var orig_idx: std.ArrayList(usize) = .empty;
    for (incoming, 0..) |pn, pi| {
        const pb = sp.bindExpr(ctx.arena, pn, out_sch, ctx.guard) catch continue;
        if (sp.boundContainsWindow(pb) or sp.boundExprMayFault(pb, false) or
            sp.predHasImplicitCast(pb, out_sch)) continue;
        var refs: std.ArrayList(sp.BoundRef) = .empty;
        sp.collectBoundRefs(ctx.arena, pb, &refs) catch continue;
        const types_ok = for (refs.items) |r| {
            const ot = out_sch.cols[r.ordinal].col_type;
            if (ot == .unknown) break false;
            const all_eq = for (br_schs) |bs| {
                if (!bs.cols[r.ordinal].col_type.eql(ot)) break false;
            } else true;
            if (!all_eq) break false;
        } else true;
        if (!types_ok) continue;
        const mapped = ctx.arena.alloc(*c.LpNode, branches.items.len) catch continue;
        const ok = for (br_schs, mapped) |bs, *mp| {
            const cl: *c.LpNode = c.lp_node_clone(ctx.lp, pn) orelse break false;
            if (!rewriteColRefs(ctx.arena, ctx.lp, cl, .{ .remap = .{ .from = out_sch, .to = bs } })) break false;
            mp.* = cl;
        } else true;
        if (!ok) continue;
        for (mapped, per_br) |m, *l| l.append(ctx.arena, m) catch {};
        orig_idx.append(ctx.arena, pi) catch {};
        pushed[pi] = true;
    }
    for (branches.items, br_schs, per_br) |br, bs, l| {
        const res = optNode(ctx, br, l.items, bs, vis);
        for (res, orig_idx.items) |ok, pi| if (!ok) { pushed[pi] = false; };
    }
    return pushed;
}

fn collectPreds(
    ctx: *Ctx,
    bf: *const BoundFrom,
    conjs: []const *c.LpNode,
    null_tbl: ?usize,
    track_src: bool,
    per_tbl: []std.ArrayList(*c.LpNode),
    per_src: []std.ArrayList(?usize),
    edges: *std.ArrayList(EqEdge),
) void {
    for (conjs, 0..) |cn, wi| {
        const folded: *c.LpNode = c.lp_node_clone(ctx.lp, cn) orelse continue;
        foldIntLits(ctx.arena, ctx.lp, folded);
        const cb = sp.bindExpr(ctx.arena, folded, bf.schema, ctx.guard) catch |e| {
            if (track_src and bf.flat.nodes.items.len == 1) ctx.bind_err = sp.bindErrorReason(e);
            continue;
        };
        if (sp.boundContainsWindow(cb) or sp.boundExprMayFault(cb, false)) continue;
        var refs: std.ArrayList(sp.BoundRef) = .empty;
        sp.collectBoundRefs(ctx.arena, cb, &refs) catch continue;
        var cnt: usize = 0;
        var t0: usize = 0;
        var t1: usize = 0;
        for (refs.items) |r| {
            const t = bf.table_of_col[r.ordinal];
            if (cnt == 0) { t0 = t; cnt = 1; } else if (t != t0) {
                if (cnt == 1) { t1 = t; cnt = 2; } else if (t != t1) cnt = 3;
            }
        }
        if (cnt == 1) {
            if (if (null_tbl) |ntbl| t0 == ntbl else !bf.flat.isNullSide(t0)) {
                per_tbl[t0].append(ctx.arena, folded) catch {};
                per_src[t0].append(ctx.arena, if (track_src) wi else null) catch {};
            }
        } else if (cnt == 2 and cb.* == .binary and cb.binary.op == c.LP_OP_EQ and
            cb.binary.left.* == .col_ref and cb.binary.right.* == .col_ref)
        {
            const lo = cb.binary.left.col_ref.ordinal;
            const ro = cb.binary.right.col_ref.ordinal;
            const lt = bf.table_of_col[lo];
            const rt = bf.table_of_col[ro];
            const lct = bf.schema.cols[lo].col_type;
            if (lt == rt or !lct.eql(bf.schema.cols[ro].col_type) or !sp.isExactKeyType(lct)) continue;
            if (null_tbl) |ntbl| {
                if (rt == ntbl and lt != ntbl) {
                    edges.append(ctx.arena, .{ .src_t = lt, .src_col = lo, .dst_t = rt, .dst_col = ro }) catch {};
                } else if (lt == ntbl and rt != ntbl) {
                    edges.append(ctx.arena, .{ .src_t = rt, .src_col = ro, .dst_t = lt, .dst_col = lo }) catch {};
                }
            } else if (!bf.flat.isNullSide(lt) and !bf.flat.isNullSide(rt)) {
                edges.appendSlice(ctx.arena, &.{
                    .{ .src_t = lt, .src_col = lo, .dst_t = rt, .dst_col = ro },
                    .{ .src_t = rt, .src_col = ro, .dst_t = lt, .dst_col = lo },
                }) catch {};
            }
        }
    }
}

fn optSelect(
    ctx: *Ctx,
    node: *c.LpNode,
    incoming: []const *c.LpNode,
    out_sch: ?sp.BoundSchema,
    vis: usize,
    is_root: bool,
) []bool {
    const pushed = ctx.arena.alloc(bool, incoming.len) catch return &.{};
    @memset(pushed, false);
    if (!ctx.guard.ok() or node.kind != c.LP_STMT_SELECT) return pushed;
    const sel = &node.u.select;
    const fr: *c.LpNode = sel.from orelse return pushed;
    const bf = bindFrom(ctx, fr, vis, 0) orelse return pushed;
    if (incoming.len > 0 and out_sch != null) acceptIncoming(ctx, node, &bf, incoming, out_sch.?, pushed);

    const nt = bf.flat.nodes.items.len;
    const has_stage = for (bf.flat.nodes.items, bf.cte_of_table) |nd, ci| {
        if (nd.kind == c.LP_FROM_SUBQUERY or ci != null) break true;
    } else false;
    if (!has_stage) return pushed;
    const single_nd = bf.flat.nodes.items[0];
    if (is_root and nt == 1 and ctx.ctes.len <= 1 and isBarePlainSingleTable(ctx, single_nd, bf.cte_of_table[0])) {
        if (bf.cte_of_table[0]) |ci| ctx.ctes[ci].unconstrained = true;
        return pushed;
    }
    if (nt == 1 and childHasWindows(ctx, single_nd, bf.cte_of_table[0])) {
        if (sel.group_by.count > 0 or sel.having != null or sel.distinct != 0) return pushed;
        const os_items = sp.bindSelectList(
            ctx.arena, sel.result_columns, bf.schema, ctx.guard, false, false,
        ) catch |e| {
            ctx.bind_err = sp.bindErrorReason(e);
            return pushed;
        };
        if (sp.hasDuplicateOutputNames(os_items)) return pushed;
        for (os_items) |it| if (sp.boundContainsWindow(it.expr)) return pushed;
        const os_als = sp.buildBoundAliasesFromOuter(ctx.arena, os_items, .explicit_only) catch return pushed;
        _ = sp.bindOrderByList(ctx.arena, sel.order_by, bf.schema, os_als, .explicit_only, ctx.guard) catch |e| {
            ctx.bind_err = sp.bindErrorReason(e);
            return pushed;
        };
        _ = sp.parseLimitClause(sel.limit) catch return pushed;
    }

    var where_conjs: std.ArrayList(*c.LpNode) = .empty;
    if (sel.where != null) sp.splitNodeAnd(ctx.arena, sel.where, &where_conjs) catch return pushed;
    const per_tbl = ctx.arena.alloc(std.ArrayList(*c.LpNode), nt) catch return pushed;
    const per_src = ctx.arena.alloc(std.ArrayList(?usize), nt) catch return pushed;
    for (per_tbl, per_src) |*p, *s| { p.* = .empty; s.* = .empty; }
    var edges: std.ArrayList(EqEdge) = .empty;
    collectPreds(ctx, &bf, where_conjs.items, null, true, per_tbl, per_src, &edges);
    collectPreds(ctx, &bf, bf.flat.inner_ons.items, null, false, per_tbl, per_src, &edges);
    for (bf.flat.nulls.items) |ns| collectPreds(ctx, &bf, ns.on.items, ns.table, false, per_tbl, per_src, &edges);
    propagateEqEdges(ctx, &bf, edges.items, per_tbl, per_src);

    for (bf.flat.nodes.items, 0..) |nd, ti| {
        var stripped: std.ArrayList(*c.LpNode) = .empty;
        for (per_tbl[ti].items) |pn| {
            const cp: *c.LpNode = c.lp_node_clone(ctx.lp, pn) orelse continue;
            _ = rewriteColRefs(ctx.arena, ctx.lp, cp, .strip);
            stripped.append(ctx.arena, cp) catch {};
        }
        if (bf.cte_of_table[ti]) |ci| {
            const cte = &ctx.ctes[ci];
            cte.seen_refs += 1;
            if (nt == 1 and cte.total_refs == 1 and stripped.items.len > 0 and cte.schema != null) {
                const res = optNode(ctx, cte.node, stripped.items, cte.schema.?, ci);
                cte.unconstrained = true;
                dropPushed(ctx, sel, where_conjs.items, per_src[0].items, res);
            } else if (stripped.items.len > 0) {
                cte.readers.append(ctx.arena, stripped.items) catch {};
            } else {
                cte.unconstrained = true;
            }
        } else if (nd.kind == c.LP_FROM_SUBQUERY) {
            const sub_s = bf.sub_schemas[ti] orelse continue;
            const sub: *c.LpNode = nd.u.from_subquery.select orelse continue;
            const res = optNode(ctx, sub, stripped.items, sub_s, vis);
            if (nt == 1) dropPushed(ctx, sel, where_conjs.items, per_src[0].items, res);
        }
    }
    return pushed;
}

fn acceptIncoming(
    ctx: *Ctx,
    node: *c.LpNode,
    bf: *const BoundFrom,
    incoming: []const *c.LpNode,
    out_sch: sp.BoundSchema,
    pushed: []bool,
) void {
    const sel = &node.u.select;
    if (sel.limit != null or sel.order_by.count > 0 or sel.window_defs.count > 0 or sel.distinct != 0) return;
    const items = sp.bindSelectList(ctx.arena, sel.result_columns, bf.schema, ctx.guard, false, false) catch return;
    if (sp.hasDuplicateOutputNames(items)) return;

    var win_nodes: std.ArrayList(*const sp.BoundExpr) = .empty;
    var has_agg = false;
    for (items, 0..) |it, i| {
        const rc: *c.LpNode = sel.result_columns.items[i] orelse return;
        const en: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse return else rc;
        if ((sql_parser.analyzeExpr(en) catch return).has_agg) has_agg = true;
        var lw: std.ArrayList(*const sp.BoundExpr) = .empty;
        sp.collectBoundWindows(ctx.arena, it.expr, &lw) catch return;
        if (lw.items.len > 0) {
            if (lw.items.len != 1 or it.expr != lw.items[0]) return;
            win_nodes.append(ctx.arena, it.expr) catch return;
        }
    }

    var allowed: std.ArrayList(*const sp.BoundExpr) = .empty;
    var reject_floats = true;
    var is_window = false;
    if (win_nodes.items.len > 0) {
        if (sel.group_by.count > 0 or sel.having != null or bf.flat.nodes.items.len != 1) return;
        const base = sp.bindBaseSource(ctx.arena, node, null, 0, ctx.provider) orelse return;
        _ = sp.bindSelectList(ctx.arena, sel.result_columns, base.schema, ctx.guard, false, true) catch return;
        for (win_nodes.items) |wn| {
            const f = wn.func;
            if (std.ascii.eqlIgnoreCase(f.name, "sum") and f.args.len == 1) {
                const at = sp.inferBoundType(f.args[0], base.schema);
                if (at.isFloat() or at == .unknown) return;
            }
            if (f.args.len > 2 and (std.ascii.eqlIgnoreCase(f.name, "lag") or
                std.ascii.eqlIgnoreCase(f.name, "lead")) and !sp.lagDefaultFits(f.args[0], f.args[2])) return;
        }
        if (sp.intersectWindowPartitions(ctx.arena, win_nodes.items, &allowed) != null) return;
        reject_floats = false;
        is_window = true;
    } else if (sel.group_by.count > 0) {
        if (!ctx.no_grouping_sets) return;
        for (0..@intCast(sel.group_by.count)) |i| {
            const gn: *c.LpNode = sel.group_by.items[i] orelse return;
            if (gn.kind == c.LP_EXPR_LITERAL_INT) return;
            const gb = sp.bindExpr(ctx.arena, gn, bf.schema, ctx.guard) catch return;
            if (sp.boundContainsWindow(gb)) return;
            if (gb.* == .col_ref and !bf.flat.isNullSide(bf.table_of_col[gb.col_ref.ordinal])) {
                if (std.ascii.eqlIgnoreCase(gb.col_ref.name, "all")) return;
                if (gn.kind == c.LP_EXPR_COLUMN_REF and gn.u.column_ref.table == null) {
                    for (items) |it| if (it.explicit_alias and
                        std.ascii.eqlIgnoreCase(it.out_name, gb.col_ref.name) and
                        !sp.boundExprEqual(it.expr, gb)) return;
                }
                allowed.append(ctx.arena, gb) catch return;
            }
        }
        if (allowed.items.len == 0) return;
    } else {
        if (has_agg or sel.having != null) return;
        for (items) |it| if (it.expr.* == .col_ref and !bf.flat.isNullSide(bf.table_of_col[it.expr.col_ref.ordinal]))
            allowed.append(ctx.arena, it.expr) catch return;
    }

    var sub: sp.Substitute = .{ .lp = ctx.lp, .schema = out_sch, .items = sel.result_columns };
    for (incoming, 0..) |pn, pi| {
        const pb = sp.bindExpr(ctx.arena, pn, out_sch, ctx.guard) catch continue;
        if (sp.boundContainsWindow(pb) or sp.boundExprMayFault(pb, false)) continue;
        if (sp.predHasImplicitCast(pb, out_sch)) continue;
        if (!(sp.pushable(ctx.arena, pb, allowed.items, items, reject_floats) catch continue)) continue;
        const copy: *c.LpNode = c.lp_node_clone(ctx.lp, pn) orelse continue;
        if (!sub.run(copy)) continue;
        const inner_pb = sp.bindExpr(ctx.arena, copy, bf.schema, ctx.guard) catch continue;
        if (sp.boundExprMayFault(inner_pb, false) or sp.predHasImplicitCast(inner_pb, bf.schema)) continue;
        sel.where = sp.andNodes(ctx.lp, sel.where, copy) catch continue;
        pushed[pi] = true;
        ctx.changed = true;
        if (is_window) ctx.pushed_window = true;
    }
}

fn propagateEqEdges(
    ctx: *Ctx,
    bf: *const BoundFrom,
    edges: []const EqEdge,
    per_tbl: []std.ArrayList(*c.LpNode),
    per_src: []std.ArrayList(?usize),
) void {
    for (0..if (edges.len > 0) @as(usize, 8) else 0) |_| {
        var added = false;
        for (edges) |ed| for (0..per_tbl[ed.src_t].items.len) |pi| {
            const pn = per_tbl[ed.src_t].items[pi];
            const pb = sp.bindExpr(ctx.arena, pn, bf.schema, ctx.guard) catch continue;
            if (!unaryExactPredOn(ctx.arena, pb, ed.src_col)) continue;
            const copy: *c.LpNode = c.lp_node_clone(ctx.lp, pn) orelse continue;
            if (!rewriteColRefs(ctx.arena, ctx.lp, copy, .{ .replace = bf.schema.cols[ed.dst_col] })) continue;
            const txt = sp.unparsed(ctx.arena, ctx.lp, copy) orelse continue;
            const dup = for (per_tbl[ed.dst_t].items) |ex| {
                if (sp.unparsed(ctx.arena, ctx.lp, ex)) |et| if (std.mem.eql(u8, et, txt)) break true;
            } else false;
            if (!dup) {
                per_tbl[ed.dst_t].append(ctx.arena, copy) catch {};
                per_src[ed.dst_t].append(ctx.arena, null) catch {};
                added = true;
            }
        };
        if (!added) break;
    }
}

fn unaryExactPredOn(a: std.mem.Allocator, e: *const sp.BoundExpr, ord: sp.ColOrdinal) bool {
    if (e.* == .binary and e.binary.op == c.LP_OP_IS and e.binary.right.* == .lit and e.binary.right.lit == .null_val) {
        return false;
    }
    var refs: std.ArrayList(sp.BoundRef) = .empty;
    sp.collectBoundRefs(a, e, &refs) catch return false;
    if (refs.items.len == 0) return false;
    for (refs.items) |r| if (r.ordinal != ord) return false;
    return true;
}

fn dropPushed(ctx: *Ctx, sel: anytype, conjs: []const *c.LpNode, srcs: []const ?usize, pushed: []const bool) void {
    var any = false;
    for (pushed, srcs) |ok, s| if (ok and s != null) { any = true; break; };
    if (!any) return;
    var residual: ?*c.LpNode = null;
    for (conjs, 0..) |cn, wi| {
        const dropped = for (pushed, srcs) |ok, s| { if (ok and s != null and s.? == wi) break true; } else false;
        if (!dropped) residual = sp.andNodes(ctx.lp, residual, cn) catch return;
    }
    sel.where = residual;
}

fn combineReaders(ctx: *Ctx, cte: *const CteInfo) ?[]const *c.LpNode {
    if (cte.readers.items.len == 1) return cte.readers.items[0];
    const cs = cte.schema orelse return null;
    // Pass 0..cs.cols.len-1: prefer a single column constrained in every reader; final pass: union of full reader pred.
    var col_idx: usize = 0;
    while (col_idx <= cs.cols.len) : (col_idx += 1) {
        var acc: ?*c.LpNode = null;
        var seen: std.ArrayList([]const u8) = .empty;
        const all_ok = for (cte.readers.items) |rlist| {
            var r_and: ?*c.LpNode = null;
            for (rlist) |pn| {
                if (col_idx < cs.cols.len) {
                    const pb = sp.bindExpr(ctx.arena, pn, cs, ctx.guard) catch continue;
                    if (!unaryExactPredOn(ctx.arena, pb, @intCast(col_idx))) continue;
                }
                r_and = sp.andNodes(ctx.lp, r_and, c.lp_node_clone(ctx.lp, pn) orelse return null) catch return null;
            }
            if (r_and == null) break false;
            const txt = sp.unparsed(ctx.arena, ctx.lp, r_and.?) orelse break false;
            const dup = for (seen.items) |s| { if (std.mem.eql(u8, s, txt)) break true; } else false;
            if (!dup) {
                seen.append(ctx.arena, txt) catch return null;
                if (acc) |l| {
                    const n: *c.LpNode = c.lp_node_alloc(ctx.lp, c.LP_EXPR_BINARY_OP) orelse return null;
                    n.u.binary = .{ .op = c.LP_OP_OR, .left = l, .right = r_and.?, .escape = null };
                    acc = n;
                } else acc = r_and.?;
            }
        } else true;
        if (all_ok and acc != null) {
            const out = ctx.arena.alloc(*c.LpNode, 1) catch return null;
            out[0] = acc.?;
            return out;
        }
    }
    return null;
}

fn isBarePlainSingleTable(ctx: *const Ctx, nd: *c.LpNode, cidx: ?usize) bool {
    const t = childSelect(ctx, nd, cidx) orelse return false;
    const s = t.u.select;
    if (s.group_by.count > 0 or s.having != null or s.distinct != 0 or
        s.limit != null or s.window_defs.count > 0) return false;
    return s.from != null and s.from.*.kind == c.LP_FROM_TABLE and !childHasWindows(ctx, nd, cidx);
}

fn childHasWindows(ctx: *const Ctx, nd: *c.LpNode, cidx: ?usize) bool {
    const t = childSelect(ctx, nd, cidx) orelse return false;
    for (0..@intCast(t.u.select.result_columns.count)) |i| {
        const rc: *c.LpNode = t.u.select.result_columns.items[i] orelse continue;
        const en: *c.LpNode = if (rc.kind == c.LP_RESULT_COLUMN) rc.u.result_column.expr orelse continue else rc;
        if ((sql_parser.analyzeExpr(en) catch return false).has_window) return true;
    }
    return false;
}

fn childSelect(ctx: *const Ctx, nd: *c.LpNode, cidx: ?usize) ?*c.LpNode {
    const t: *c.LpNode = if (cidx) |ci| ctx.ctes[ci].node else if (nd.kind == c.LP_FROM_SUBQUERY)
        (nd.u.from_subquery.select orelse return null)
    else
        return null;
    return if (t.kind == c.LP_STMT_SELECT) t else null;
}
