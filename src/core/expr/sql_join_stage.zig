//! A join of any shape, planned for the hash join: each table's own query, nested join stages, the keys
//! between them, and the query that reads the joined rows. `sql_join.plan` is asked first and keeps every join it takes.

const std = @import("std");
const c = @import("liteparser_c");
const join = @import("sql_join.zig");
const limits = @import("../limits.zig");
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

/// One base table of the FROM: the columns the join reads of it, computed key expressions, and its own conditions.
pub const Input = struct {
    path: []const u8,
    columns: []const []const u8,
    extra: []const ExtraCol = &.{},
    where: ?[]const u8,
    null_supplied: bool = false,
};

pub const ExtraCol = struct {
    expr_sql: []const u8,
    alias: []const u8,
    display: []const u8 = "",
    /// Value this expression evaluates to when all columns of its table are NULL (null = SQL NULL).
    empty_fill: ?filter_eval.Batch.Column = null,
};

/// A column: its base table (`0..inputs.len-1`), and its place among that table's `Input.columns` (or `Input.extra`).
pub const Ref = struct { table: usize, at: usize, extra: bool = false };

pub const Member = union(enum) { table: usize, stage: usize };

pub const StageMember = struct {
    kind: Member,
    left_join: bool = false,
    deps: u64 = 0,
    residual: ?Residual = null,
};

pub const StageEdge = struct {
    left_member: usize,
    left: Ref,
    right_member: usize,
    right: Ref,
    is_left: bool = false,
};

/// The two members an equality joins, and whether an outer join's ON wrote it: all the ordering rules read of an edge.
pub const Link = struct { left_member: usize, right_member: usize, is_left: bool = false };

pub fn linksOf(a: std.mem.Allocator, edges: []const StageEdge) ![]const Link {
    const links = try a.alloc(Link, edges.len);
    for (edges, links) |e, *l| {
        l.* = .{ .left_member = e.left_member, .right_member = e.right_member, .is_left = e.is_left };
    }
    return links;
}

fn memberBit(member: usize) u64 {
    return @as(u64, 1) << @intCast(member);
}

/// Adds to `deps` the members each member waits for before it may join. An outer join's member waits for the other
/// end of each equality its ON wrote (always an earlier member) and for every member its ON's residual reads
/// (`residual_reads`), or for member 0 when its ON names no other. A plain member that an INNER equality ties to an
/// outer join's member waits for that member: joined first, it would meet rows the outer join has yet to pad.
pub fn outerDeps(deps: []u64, left_join: []const bool, links: []const Link, residual_reads: []const u64) void {
    for (links) |e| if (e.is_left) {
        deps[@max(e.left_member, e.right_member)] |= memberBit(@min(e.left_member, e.right_member));
    };
    for (deps, left_join, residual_reads, 0..) |*waits, left, reads, i| {
        if (!left) continue;
        waits.* |= reads & ~memberBit(i);
        if (waits.* == 0) waits.* = 1;
    }
    for (links) |e| if (!e.is_left) {
        if (left_join[e.left_member] and !left_join[e.right_member]) deps[e.right_member] |= memberBit(e.left_member);
        if (left_join[e.right_member] and !left_join[e.left_member]) deps[e.left_member] |= memberBit(e.right_member);
    };
}

/// The members that may be the probe, whose rows the join streams. `plain[i]`: member `i` is no outer join's, waits
/// for none and has no residual. All of them when every member is plain; otherwise those an INNER equality chain of
/// plain members ties to member 0, and none when member 0 is not plain.
pub fn probeEligible(a: std.mem.Allocator, plain: []const bool, links: []const Link) ![]bool {
    const eligible = try a.alloc(bool, plain.len);
    @memset(eligible, std.mem.allEqual(bool, plain, true));
    if (eligible[0] or !plain[0]) return eligible;
    eligible[0] = true;
    var changed = true;
    while (changed) {
        changed = false;
        for (links) |e| {
            const l = e.left_member;
            const r = e.right_member;
            if (e.is_left or !plain[l] or !plain[r] or eligible[l] == eligible[r]) continue;
            eligible[l] = true;
            eligible[r] = true;
            changed = true;
        }
    }
    return eligible;
}

/// The member that joins next: of the unplaced members an equality ties to a placed one, and whose `deps` are all
/// placed, the one with the fewest rows, the earlier equality on a tie. When there is none, the unplaced member with
/// the fewest rows whose `deps` are placed, the earlier on a tie: a join with no key. Null when nothing is ready.
pub fn nextMember(placed: u64, deps: []const u64, rows: []const usize, links: []const Link) ?usize {
    var next: ?usize = null;
    for (links) |e| {
        for ([_]usize{ e.left_member, e.right_member }, [_]usize{ e.right_member, e.left_member }) |there, new| {
            if (placed & memberBit(there) == 0 or placed & memberBit(new) != 0) continue;
            if (deps[new] & placed != deps[new]) continue;
            if (next == null or rows[new] < rows[next.?]) next = new;
        }
    }
    if (next != null) return next;
    for (rows, deps, 0..) |n, waits, i| {
        if (placed & memberBit(i) != 0 or waits & placed != waits) continue;
        if (next == null or n < rows[next.?]) next = i;
    }
    return next;
}

pub const StagePlan = struct {
    members: []const StageMember,
    edges: []const StageEdge,
    /// Base-table Refs this stage materializes for ancestor stages (empty on the root stage, which uses `Plan.outputs`).
    outputs: []const Ref = &.{},
    table_mask: u64 = 0,
};

pub const Output = struct { ref: Ref, name: []const u8 };

pub const Plan = struct {
    inputs: []const Input,
    /// Bottom-up stage plans: child stages first (`0..stages.len-2`), root stage last (`stages[stages.len-1]`).
    stages: []const StagePlan,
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

/// liteparser wraps `(seltablist) ON ...` in an unaliased `LP_FROM_SUBQUERY` whose `select` is the inner join or table.
fn unwrapJoin(n: *c.LpNode) *c.LpNode {
    var cur = n;
    while (cur.kind == c.LP_FROM_SUBQUERY and cur.u.from_subquery.alias == null) {
        const inner: *c.LpNode = cur.u.from_subquery.select orelse break;
        if (inner.kind != c.LP_JOIN_CLAUSE and inner.kind != c.LP_FROM_TABLE) break;
        cur = inner;
    }
    return cur;
}

/// Base table paths in DFS order when `sql` is a FROM-join tree this binder admits; else null.
pub fn tablesAdmit(a: std.mem.Allocator, sql: [:0]const u8, admit: ?sql_parser.Admit) join.Error!?[]const []const u8 {
    const arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(arena);
    var msg: [*c]const u8 = null;
    const stmts = sql_parser.parseAll(sql.ptr, arena, &msg, admit) catch |err| switch (err) {
        error.QueryTooDeep, error.OutOfMemory, error.ExceededMemoryBudget => return err,
    };
    if (stmts == null or stmts.*.count != 1) return null;
    const root = stmts.*.items[0] orelse return null;
    if (root.*.kind != c.LP_STMT_SELECT) return null;
    const from = unwrapJoin(root.*.u.select.from orelse return null);
    if (from.*.kind != c.LP_JOIN_CLAUSE) return null;

    var list: std.ArrayList([]const u8) = .empty;
    defer list.deinit(a);
    var seen: usize = 1;
    try collectTreeTables(a, from, &list, &seen);
    if (list.items.len > limits.default.join_tables) return error.JoinTooManyTables;
    if (list.items.len < 2) return error.UnsupportedJoin;
    const out = try a.alloc([]const u8, list.items.len);
    for (list.items, out) |path, *dst| dst.* = try a.dupe(u8, path);
    return out;
}

fn collectTreeTables(a: std.mem.Allocator, n: *c.LpNode, out: *std.ArrayList([]const u8), seen: *usize) join.Error!void {
    var joins: std.ArrayList(*c.LpNode) = .empty;
    defer joins.deinit(a);
    var node = unwrapJoin(n);
    while (node.kind == c.LP_JOIN_CLAUSE) {
        const j = node.u.join;
        seen.* += 1;
        if (seen.* > limits.default.join_tables) return error.JoinTooManyTables;
        const left = (j.join_type & c.LP_JOIN_LEFT) != 0;
        const allowed: c_int = if (left) c.LP_JOIN_LEFT | c.LP_JOIN_OUTER else c.LP_JOIN_INNER | c.LP_JOIN_CROSS;
        if (j.join_type & ~allowed != 0) return error.UnsupportedJoin;
        try joins.append(a, node);
        node = unwrapJoin(j.left orelse return error.UnsupportedJoin);
    }
    const ft = join.fromTable(node) orelse return error.UnsupportedJoin;
    try out.append(a, ft.path);
    while (joins.pop()) |jn| {
        const right = unwrapJoin(jn.u.join.right orelse return error.UnsupportedJoin);
        if (right.kind == c.LP_JOIN_CLAUSE) {
            try collectTreeTables(a, right, out, seen);
        } else {
            const rft = join.fromTable(right) orelse return error.UnsupportedJoin;
            try out.append(a, rft.path);
        }
    }
}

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

const RawConj = struct { node: *c.LpNode, intro_member: usize };
const RawMember = struct {
    kind: Member,
    left_join: bool = false,
    on: std.ArrayList(*c.LpNode) = .empty,
};
const RawStage = struct {
    members: std.ArrayList(RawMember) = .empty,
    inner_on: std.ArrayList(RawConj) = .empty,
    table_mask: u64 = 0,
    local_nulls: u64 = 0,

    /// The member whose residual holds an INNER JOIN's condition that reads the members of `read_m`: the last of them.
    /// When one is a LEFT JOIN's, its own residual would null-extend the rows the condition drops, so it is the member
    /// the condition's own join brought in: always an INNER one, and joined after every member the condition may read.
    fn filterMember(st: RawStage, read_m: u64, intro_member: usize) usize {
        for (st.members.items, 0..) |m, i| if (m.left_join and (read_m >> @intCast(i)) & 1 != 0) return intro_member;
        const last = 63 - @clz(read_m);
        return if (last == 0) intro_member else last;
    }
};

fn hasLeftJoin(n: *c.LpNode) bool {
    const cur = unwrapJoin(n);
    if (cur.kind != c.LP_JOIN_CLAUSE) return false;
    const j = cur.u.join;
    if ((j.join_type & c.LP_JOIN_LEFT) != 0) return true;
    if (j.left) |l| if (hasLeftJoin(l)) return true;
    if (j.right) |r| if (hasLeftJoin(r)) return true;
    return false;
}

fn flattenInnerSubtree(
    a: std.mem.Allocator,
    n: *c.LpNode,
    st: *RawStage,
    raw_nodes: *std.ArrayList(*c.LpNode),
    seen: *usize,
    allow_using: bool,
) join.Error!void {
    var joins: std.ArrayList(*c.LpNode) = .empty;
    var cur = unwrapJoin(n);
    while (cur.kind == c.LP_JOIN_CLAUSE) {
        const j = cur.u.join;
        seen.* += 1;
        if (seen.* > limits.default.join_tables) return error.JoinTooManyTables;
        const allowed: c_int = c.LP_JOIN_INNER | c.LP_JOIN_CROSS;
        if (j.join_type & ~allowed != 0) return error.UnsupportedJoin;
        if (j.using_columns.count != 0 and !allow_using) return error.UsingJoinNotSupported;
        try joins.append(a, cur);
        cur = unwrapJoin(j.left orelse return error.UnsupportedJoin);
    }
    _ = join.fromTable(cur) orelse return error.UnsupportedJoin;
    const l_tbl = raw_nodes.items.len;
    try raw_nodes.append(a, cur);
    st.table_mask |= @as(u64, 1) << @intCast(l_tbl);
    try st.members.append(a, .{ .kind = .{ .table = l_tbl }, .left_join = false });

    while (joins.pop()) |jn| {
        const j = jn.u.join;
        const right = unwrapJoin(j.right orelse return error.UnsupportedJoin);
        if (right.kind == c.LP_JOIN_CLAUSE) {
            try flattenInnerSubtree(a, right, st, raw_nodes, seen, false);
        } else {
            _ = join.fromTable(right) orelse return error.UnsupportedJoin;
            const r_tbl = raw_nodes.items.len;
            try raw_nodes.append(a, right);
            st.table_mask |= @as(u64, 1) << @intCast(r_tbl);
            try st.members.append(a, .{ .kind = .{ .table = r_tbl }, .left_join = false });
        }
        const intro_m = st.members.items.len - 1;
        var tmp_on: std.ArrayList(*c.LpNode) = .empty;
        try join.flatten(j.on_expr, &tmp_on, a);
        for (tmp_on.items) |ond| try st.inner_on.append(a, .{ .node = ond, .intro_member = intro_m });
    }
}

fn parseStage(
    a: std.mem.Allocator,
    n: *c.LpNode,
    raw_stages: *std.ArrayList(RawStage),
    raw_nodes: *std.ArrayList(*c.LpNode),
    seen: *usize,
    allow_using: bool,
) join.Error!usize {
    var joins: std.ArrayList(*c.LpNode) = .empty;
    var cur = unwrapJoin(n);
    while (cur.kind == c.LP_JOIN_CLAUSE) {
        const j = cur.u.join;
        seen.* += 1;
        if (seen.* > limits.default.join_tables) return error.JoinTooManyTables;
        const is_left = (j.join_type & c.LP_JOIN_LEFT) != 0;
        const allowed: c_int = if (is_left) c.LP_JOIN_LEFT | c.LP_JOIN_OUTER else c.LP_JOIN_INNER | c.LP_JOIN_CROSS;
        if (j.join_type & ~allowed != 0) return error.UnsupportedJoin;
        if (j.using_columns.count != 0 and !allow_using) return error.UsingJoinNotSupported;
        try joins.append(a, cur);
        cur = unwrapJoin(j.left orelse return error.UnsupportedJoin);
    }
    _ = join.fromTable(cur) orelse return error.UnsupportedJoin;
    const l_tbl = raw_nodes.items.len;
    try raw_nodes.append(a, cur);
    var st: RawStage = .{};
    st.table_mask |= @as(u64, 1) << @intCast(l_tbl);
    try st.members.append(a, .{ .kind = .{ .table = l_tbl }, .left_join = false });

    while (joins.pop()) |jn| {
        const j = jn.u.join;
        const is_left = (j.join_type & c.LP_JOIN_LEFT) != 0;
        const right = unwrapJoin(j.right orelse return error.UnsupportedJoin);
        if (is_left) {
            if (right.kind == c.LP_JOIN_CLAUSE) {
                const cs = try parseStage(a, right, raw_stages, raw_nodes, seen, false);
                const child_mask = raw_stages.items[cs].table_mask;
                st.table_mask |= child_mask;
                st.local_nulls |= child_mask;
                var rm: RawMember = .{ .kind = .{ .stage = cs }, .left_join = true };
                try join.flatten(j.on_expr, &rm.on, a);
                try st.members.append(a, rm);
            } else {
                _ = join.fromTable(right) orelse return error.UnsupportedJoin;
                const r_tbl = raw_nodes.items.len;
                try raw_nodes.append(a, right);
                const bit = @as(u64, 1) << @intCast(r_tbl);
                st.table_mask |= bit;
                st.local_nulls |= bit;
                var rm: RawMember = .{ .kind = .{ .table = r_tbl }, .left_join = true };
                try join.flatten(j.on_expr, &rm.on, a);
                try st.members.append(a, rm);
            }
            continue;
        }
        if (right.kind == c.LP_JOIN_CLAUSE) {
            if (!hasLeftJoin(right)) {
                try flattenInnerSubtree(a, right, &st, raw_nodes, seen, false);
            } else {
                const cs = try parseStage(a, right, raw_stages, raw_nodes, seen, false);
                st.table_mask |= raw_stages.items[cs].table_mask;
                st.local_nulls |= raw_stages.items[cs].local_nulls;
                try st.members.append(a, .{ .kind = .{ .stage = cs }, .left_join = false });
            }
        } else {
            _ = join.fromTable(right) orelse return error.UnsupportedJoin;
            const r_tbl = raw_nodes.items.len;
            try raw_nodes.append(a, right);
            st.table_mask |= @as(u64, 1) << @intCast(r_tbl);
            try st.members.append(a, .{ .kind = .{ .table = r_tbl }, .left_join = false });
        }
        const intro_m = st.members.items.len - 1;
        var tmp_on: std.ArrayList(*c.LpNode) = .empty;
        try join.flatten(j.on_expr, &tmp_on, a);
        for (tmp_on.items) |ond| try st.inner_on.append(a, .{ .node = ond, .intro_member = intro_m });
    }
    const idx = raw_stages.items.len;
    try raw_stages.append(a, st);
    return idx;
}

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
    const from = unwrapJoin(sel.from orelse return error.UnsupportedJoin);
    if (from.*.kind != c.LP_JOIN_CLAUSE) return error.UnsupportedJoin;

    var raw_stages: std.ArrayList(RawStage) = .empty;
    var nodes: std.ArrayList(*c.LpNode) = .empty;
    var seen: usize = 1;
    _ = try parseStage(a, from, &raw_stages, &nodes, &seen, true);
    if (nodes.items.len != t.paths.len) return error.UnsupportedJoin;

    const root_raw = &raw_stages.items[raw_stages.items.len - 1];
    var where_list: std.ArrayList(*c.LpNode) = .empty;
    try join.flatten(sel.where, &where_list, a);

    const n = nodes.items.len;
    const aliases = try a.alloc([]const u8, n);
    const all = try a.alloc(usize, n);
    for (nodes.items, aliases, all, 0..) |node, *al, *slot, i| {
        const from_table = join.fromTable(node).?;
        al.* = from_table.alias orelse try a.dupeSentinel(u8, from_table.name(), 0);
        slot.* = i;
    }
    const sides: join.Sides = .{ .t = t, .tables = all, .aliases = aliases };
    try expandStars(a, sel, sides, using);
    try nameItems(a, sel, sql_parser.selectAsWritten(sql, markers));

    var all_conds: std.ArrayList(*c.LpNode) = .empty;
    try all_conds.appendSlice(a, where_list.items);
    for (raw_stages.items) |rs| {
        for (rs.inner_on.items) |ic| try all_conds.append(a, ic.node);
        for (rs.members.items) |rm| try all_conds.appendSlice(a, rm.on.items);
    }
    try refuseMisuse(a, p.root, all_conds.items, sides);

    // Run hoistOrs on the root stage's inner conditions + WHERE, keeping intro_member from existing conjuncts when unchanged.
    var root_inner_nodes: std.ArrayList(*c.LpNode) = .empty;
    for (root_raw.inner_on.items) |ic| try root_inner_nodes.append(a, ic.node);
    try root_inner_nodes.appendSlice(a, where_list.items);
    var root_conj: std.ArrayList(RawConj) = .empty;
    if (try join.hoistOrs(a, p, sides, root_inner_nodes.items)) |rewritten| {
        const fallback_m = root_raw.members.items.len - 1;
        for (rewritten.items) |node| try root_conj.append(a, .{ .node = node, .intro_member = fallback_m });
    } else {
        try root_conj.appendSlice(a, root_raw.inner_on.items);
        const fallback_m = root_raw.members.items.len - 1;
        for (where_list.items) |wn| try root_conj.append(a, .{ .node = wn, .intro_member = fallback_m });
    }

    const global_null_mask = root_raw.local_nulls;
    const global_null_supplied = try a.alloc(bool, n);
    for (0..n) |i| global_null_supplied[i] = (global_null_mask & (@as(u64, 1) << @intCast(i))) != 0;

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
    var across: std.ArrayList(*c.LpNode) = .empty;

    const stages_out = try a.alloc(StagePlan, raw_stages.items.len);
    const member_of = try a.alloc(usize, n);
    for (raw_stages.items, stages_out, 0..) |rs, *st_out, si| {
        const is_root = (si + 1 == raw_stages.items.len);
        const m_count = rs.members.items.len;
        @memset(member_of, std.math.maxInt(usize));
        for (rs.members.items, 0..) |rm, mi| switch (rm.kind) {
            .table => |tbl| member_of[tbl] = mi,
            .stage => |cs| {
                const cmask = raw_stages.items[cs].table_mask;
                for (0..n) |tbl| if ((cmask & (@as(u64, 1) << @intCast(tbl))) != 0) {
                    member_of[tbl] = mi;
                };
            },
        };

        const st_deps = try a.alloc(u64, m_count);
        @memset(st_deps, 0);
        // By LEFT member: the members its ON's residual reads.
        const ns_reads = try a.alloc(u64, m_count);
        @memset(ns_reads, 0);
        const res_lists = try a.alloc(std.ArrayList(*c.LpNode), m_count);
        @memset(res_lists, .empty);
        var st_edges: std.ArrayList(StageEdge) = .empty;
        const parent = try a.alloc(usize, m_count);
        for (parent, 0..) |*slot, i| slot.* = i;
        var deferred: std.ArrayList(RawConj) = .empty;

        const in_items = if (is_root) root_conj.items else rs.inner_on.items;
        for (in_items) |ic| {
            const node = ic.node;
            const refs = try join.columnRefs(node, a);
            for (refs) |ref| {
                const tbl = try sides.at(ref) orelse return error.UnsupportedJoin;
                if ((rs.table_mask & (@as(u64, 1) << @intCast(tbl))) == 0) return error.UnsupportedJoin;
            }
            const reads = try sides.reads(node, a);
            if (@popCount(reads) == 1) {
                const tbl = @ctz(reads);
                const mi = member_of[tbl];
                const blocked_null = ((rs.local_nulls & (@as(u64, 1) << @intCast(tbl))) != 0) or (is_root and global_null_supplied[tbl]);
                if (rs.members.items[mi].kind == .table and !blocked_null) {
                    for (refs) |ref| ref.u.column_ref.table = null;
                    try wheres[tbl].append(a, node);
                    continue;
                }
                if (is_root) {
                    try across.append(a, node);
                } else {
                    const read_m = @as(u64, 1) << @intCast(mi);
                    const at = rs.filterMember(read_m, ic.intro_member);
                    st_deps[at] |= read_m & ~(@as(u64, 1) << @intCast(at));
                    try res_lists[at].append(a, node);
                }
                continue;
            }
            if (try join.keyEquality(sides, node)) |eq| if (sides.keyable(eq.l, eq.l_ref, eq.x, eq.x_ref)) {
                const lm = member_of[eq.l];
                const rm = member_of[eq.x];
                if (lm != rm and !rs.members.items[@max(lm, rm)].left_join) {
                    try st_edges.append(a, .{
                        .left_member = lm,
                        .left = try cols.add(eq.l, eq.l_ref),
                        .right_member = rm,
                        .right = try cols.add(eq.x, eq.x_ref),
                        .is_left = false,
                    });
                    ufUnite(parent, lm, rm);
                    continue;
                }
            };
            try deferred.append(a, ic);
        }

        for (rs.members.items, 0..) |rm, r_mi| {
            if (!rm.left_join) continue;
            var ns_deferred: std.ArrayList(*c.LpNode) = .empty;
            var ns_res: std.ArrayList(*c.LpNode) = .empty;
            for (rm.on.items) |node| {
                const refs = try join.columnRefs(node, a);
                for (refs) |ref| {
                    const tbl = try sides.at(ref) orelse return error.UnsupportedJoin;
                    if ((rs.table_mask & (@as(u64, 1) << @intCast(tbl))) == 0) return error.UnsupportedJoin;
                    if (member_of[tbl] > r_mi) return error.UnsupportedJoin;
                }
                const reads = try sides.reads(node, a);
                if (@popCount(reads) == 1) {
                    const tbl = @ctz(reads);
                    if (member_of[tbl] == r_mi and rm.kind == .table) {
                        for (refs) |ref| ref.u.column_ref.table = null;
                        try wheres[tbl].append(a, node);
                        continue;
                    }
                }
                if (try join.keyEquality(sides, node)) |eq| if (sides.keyable(eq.l, eq.l_ref, eq.x, eq.x_ref)) {
                    const lm = member_of[eq.l];
                    const xm = member_of[eq.x];
                    if (lm != xm and (lm == r_mi or xm == r_mi)) {
                        try st_edges.append(a, .{
                            .left_member = lm,
                            .left = try cols.add(eq.l, eq.l_ref),
                            .right_member = xm,
                            .right = try cols.add(eq.x, eq.x_ref),
                            .is_left = true,
                        });
                        ufUnite(parent, lm, xm);
                        continue;
                    }
                };
                try ns_deferred.append(a, node);
            }
            for (ns_deferred.items) |node| {
                if (try exprKeyEquality(a, sides, node)) |eq| {
                    const lm = member_of[eq.lt];
                    const xm = member_of[eq.rt];
                    if (lm != xm and (lm == r_mi or xm == r_mi) and ufFind(parent, lm) != ufFind(parent, xm)) {
                        const l_fill = try probeExprKey(a, p, sides, metas, markers, raw_stages.items, rs, member_of, eq.lt, eq.l_node);
                        const r_fill = try probeExprKey(a, p, sides, metas, markers, raw_stages.items, rs, member_of, eq.rt, eq.r_node);
                        if (l_fill != .err and r_fill != .err) {
                            const l_ref = try exprOperandWithFill(a, p, &cols, eq.lt, eq.l_node, l_fill.fill());
                            const r_ref = try exprOperandWithFill(a, p, &cols, eq.rt, eq.r_node, r_fill.fill());
                            try st_edges.append(a, .{ .left_member = lm, .left = l_ref, .right_member = xm, .right = r_ref, .is_left = true });
                            ufUnite(parent, lm, xm);
                            continue;
                        }
                    }
                }
                try ns_res.append(a, node);
            }
            for (ns_res.items) |node| try res_lists[r_mi].append(a, node);
            for (ns_res.items) |node| {
                const reads = try sides.reads(node, a);
                for (0..n) |tbl| if ((reads & (@as(u64, 1) << @intCast(tbl))) != 0) {
                    ns_reads[r_mi] |= @as(u64, 1) << @intCast(member_of[tbl]);
                };
            }
        }

        for (deferred.items) |ic| {
            const node = ic.node;
            if (try exprKeyEquality(a, sides, node)) |eq| {
                const lm = member_of[eq.lt];
                const xm = member_of[eq.rt];
                if (lm != xm and !rs.members.items[@max(lm, xm)].left_join and ufFind(parent, lm) != ufFind(parent, xm)) {
                    const l_fill = try probeExprKey(a, p, sides, metas, markers, raw_stages.items, rs, member_of, eq.lt, eq.l_node);
                    const r_fill = try probeExprKey(a, p, sides, metas, markers, raw_stages.items, rs, member_of, eq.rt, eq.r_node);
                    if (l_fill != .err and r_fill != .err) {
                        const l_ref = try exprOperandWithFill(a, p, &cols, eq.lt, eq.l_node, l_fill.fill());
                        const r_ref = try exprOperandWithFill(a, p, &cols, eq.rt, eq.r_node, r_fill.fill());
                        try st_edges.append(a, .{ .left_member = lm, .left = l_ref, .right_member = xm, .right = r_ref, .is_left = false });
                        ufUnite(parent, lm, xm);
                        continue;
                    }
                }
            }
            if (is_root) {
                try across.append(a, node);
            } else {
                const reads = try sides.reads(node, a);
                var read_m: u64 = 0;
                for (0..n) |tbl| if ((reads & (@as(u64, 1) << @intCast(tbl))) != 0) {
                    read_m |= @as(u64, 1) << @intCast(member_of[tbl]);
                };
                const at = rs.filterMember(read_m, ic.intro_member);
                st_deps[at] |= (read_m | @as(u64, 1)) & ~(@as(u64, 1) << @intCast(at));
                try res_lists[at].append(a, node);
            }
        }

        const left_join = try a.alloc(bool, m_count);
        for (rs.members.items, left_join) |rm, *left| left.* = rm.left_join;
        outerDeps(st_deps, left_join, try linksOf(a, st_edges.items), ns_reads);

        const members_out = try a.alloc(StageMember, m_count);
        for (rs.members.items, members_out, res_lists) |rm, *m_out, rlist| {
            m_out.* = .{
                .kind = rm.kind,
                .left_join = rm.left_join,
                .deps = st_deps[m_out - members_out.ptr],
                .residual = if (rlist.items.len > 0)
                    try buildResidual(a, p, sides, &cols, t.paths[0], rlist.items, markers)
                else
                    null,
            };
        }
        st_out.* = .{
            .members = members_out,
            .edges = st_edges.items,
            .table_mask = rs.table_mask,
        };
    }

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
    const root_stage = &stages_out[stages_out.len - 1];
    if (cols.outputs.items.len == 0) {
        const out = try fallbackOutput(a, sides, &cols, root_stage.edges);
        try cols.outputs.append(a, out);
    }

    // Propagate needed Refs top-down to every child stage (`stages_out[0..len-1]`).
    if (stages_out.len > 1) {
        var si: usize = stages_out.len - 1;
        while (si > 0) {
            si -= 1;
            const st = &stages_out[si];
            var needed: std.ArrayList(Ref) = .empty;
            for (cols.outputs.items) |out| {
                if ((st.table_mask & (@as(u64, 1) << @intCast(out.ref.table))) != 0) {
                    try addRefUnique(a, &needed, out.ref);
                }
            }
            for (stages_out[si + 1 ..]) |anc| {
                for (anc.edges) |e| {
                    if ((st.table_mask & (@as(u64, 1) << @intCast(e.left.table))) != 0) try addRefUnique(a, &needed, e.left);
                    if ((st.table_mask & (@as(u64, 1) << @intCast(e.right.table))) != 0) try addRefUnique(a, &needed, e.right);
                }
                for (anc.members) |m| if (m.residual) |res| for (res.refs) |ref| {
                    if ((st.table_mask & (@as(u64, 1) << @intCast(ref.table))) != 0) try addRefUnique(a, &needed, ref);
                };
                for (anc.outputs) |ref| {
                    if ((st.table_mask & (@as(u64, 1) << @intCast(ref.table))) != 0) try addRefUnique(a, &needed, ref);
                }
            }
            if (needed.items.len == 0) {
                try needed.append(a, try fallbackStageRef(a, sides, &cols, st));
            }
            st.outputs = needed.items;
        }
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
        .null_supplied = global_null_supplied[i],
    };
    return .{
        .inputs = inputs,
        .stages = stages_out,
        .outputs = cols.outputs.items,
        .reader = try sql_parser.parsePiece(a, try join.toSql(a, p, p.root), markers),
        .markers = markers,
    };
}

fn addRefUnique(a: std.mem.Allocator, list: *std.ArrayList(Ref), ref: Ref) !void {
    for (list.items) |prev| if (std.meta.eql(prev, ref)) return;
    try list.append(a, ref);
}

fn fallbackStageRef(a: std.mem.Allocator, sides: join.Sides, cols: *Columns, st: *const StagePlan) !Ref {
    for (st.edges) |e| {
        if (!e.left.extra) return e.left;
        if (!e.right.extra) return e.right;
    }
    for (0..cols.of.len) |ti| {
        if ((st.table_mask & (@as(u64, 1) << @intCast(ti))) != 0 and cols.of[ti].items.len > 0) {
            return .{ .table = ti, .at = 0 };
        }
    }
    if (sides.t.columns) |columns_fn| {
        for (0..cols.of.len) |ti| if ((st.table_mask & (@as(u64, 1) << @intCast(ti))) != 0) {
            if (try columns_fn(sides.t.ctx, a, ti)) |tcols| if (tcols.len > 0) {
                const at = try join.addName(a, &cols.of[ti], tcols[0]);
                return .{ .table = ti, .at = at };
            };
        };
    }
    if (st.edges.len > 0) return st.edges[0].left;
    return error.UnsupportedJoin;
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

fn isSelect(n: *const c.LpNode) bool {
    return n.kind == c.LP_STMT_SELECT;
}

fn ufFind(parent: []usize, x_in: usize) usize {
    var x = x_in;
    while (parent[x] != x) {
        parent[x] = parent[parent[x]];
        x = parent[x];
    }
    return x;
}

fn ufUnite(parent: []usize, a_idx: usize, b_idx: usize) void {
    const ra = ufFind(parent, a_idx);
    const rb = ufFind(parent, b_idx);
    if (ra != rb) parent[rb] = ra;
}

pub const ExprKeyEq = struct {
    lt: usize,
    rt: usize,
    l_node: *c.LpNode,
    r_node: *c.LpNode,
};

/// Identifies an equality whose operands each belong to one distinct table without aggregates,
/// without mutating AST nodes until the caller decides to promote it to a join edge.
pub fn exprKeyEquality(a: std.mem.Allocator, sides: join.Sides, node: *c.LpNode) !?ExprKeyEq {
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
    raw_stages: []const RawStage,
    rs: RawStage,
    member_of: []const usize,
    table: usize,
    node: *c.LpNode,
) !NullRowResult {
    if (node.kind == c.LP_EXPR_COLUMN_REF) return .is_null;
    const bit = @as(u64, 1) << @intCast(table);
    if ((rs.local_nulls & bit) == 0) return .is_null;
    const child_null = switch (rs.members.items[member_of[table]].kind) {
        .table => false,
        .stage => |cs| (raw_stages[cs].local_nulls & bit) != 0,
    };
    const ms = metas orelse return .err;
    const res = try evalNullRow(a, p, node, sides.t.paths[table], ms[table], markers);
    if (res == .value and child_null) return .err;
    return res;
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
        if (refs.len != 0) return span(refs[0].u.column_ref.column);
    }
    return null;
}

fn fallbackOutput(a: std.mem.Allocator, sides: join.Sides, cols: *Columns, edges: []const StageEdge) !Output {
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
    try t.expectEqual(@as(usize, 1), p.stages.len);
    const root_edges = p.stages[0].edges;
    try t.expectEqualStrings("v > 3", p.inputs[0].where.?);
    try t.expectEqualStrings("w = 1", p.inputs[1].where.?);
    try t.expectEqualDeep(@as([]const []const u8, &.{ "k", "v" }), p.inputs[1].columns);
    try t.expectEqualDeep(@as([]const StageEdge, &.{.{ .left_member = 0, .left = .{ .table = 0, .at = 0 }, .right_member = 1, .right = .{ .table = 1, .at = 0 } }}), root_edges);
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

    const three: join.Tables = .{ .paths = &.{ "x", "y", "z" }, .rows = &.{}, .ctx = &arena, .has = struct {
        fn has(_: *const anyopaque, _: usize, name: []const u8) bool {
            return std.mem.eql(u8, name, "k") or std.mem.eql(u8, name, "v");
        }
    }.has };
    const cross = try plan(a, "SELECT a.k, b.v AS bv FROM 'x' a CROSS JOIN 'y' b", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 0), cross.stages[0].edges.len);
    const comma_cross = try plan(a, "SELECT a.k, b.v AS bv FROM 'x' a, 'y' b", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 0), comma_cross.stages[0].edges.len);
    const join_no_on = try plan(a, "SELECT a.k, b.v AS bv FROM 'x' a JOIN 'y' b", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 0), join_no_on.stages[0].edges.len);
    const keyless = try plan(a, "SELECT a.k, b.v AS bv FROM 'x' a JOIN 'y' b ON a.v < b.v", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 0), keyless.stages[0].edges.len);
    try t.expect(keyless.reader.syntax.?.filter != null);

    const expr_k = try plan(a, "SELECT a.k, b.v AS bv FROM 'x' a JOIN 'y' b ON a.k = b.k + 1", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 1), expr_k.stages[0].edges.len);
    try t.expect(!expr_k.stages[0].edges[0].left.extra);
    try t.expect(expr_k.stages[0].edges[0].right.extra);
    try t.expectEqualStrings("k + 1", expr_k.inputs[1].extra[0].expr_sql);

    const cycle = try plan(a, "SELECT a.k FROM 'x' a, 'y' b, 'z' c WHERE a.k = b.k AND b.k = c.k AND c.k + 1 = a.k", .{}, three, "rows");
    try t.expectEqual(@as(usize, 2), cycle.stages[0].edges.len);
    try t.expectEqual(@as(usize, 0), cycle.inputs[0].extra.len);
    try t.expectEqual(@as(usize, 0), cycle.inputs[2].extra.len);
    try t.expect(cycle.reader.syntax.?.filter != null);

    const keep_res = try plan(a, "SELECT a.k FROM 'x' a JOIN 'y' b ON a.k = b.k AND a.v / 2 = b.v / 2", .{}, tables, "rows");
    try t.expectEqual(@as(usize, 1), keep_res.stages[0].edges.len);
    try t.expectEqual(@as(usize, 0), keep_res.inputs[0].extra.len);
    try t.expect(keep_res.reader.syntax.?.filter != null);

    const cross_cnt = try plan(a, "SELECT count(*) AS n FROM 'x' a CROSS JOIN 'y' b", .{}, shown, "rows");
    try t.expectEqual(@as(usize, 0), cross_cnt.stages[0].edges.len);
    try t.expectEqual(@as(usize, 1), cross_cnt.outputs.len);

    try t.expectError(error.UnsupportedJoin, plan(a, "SELECT a.k FROM 'x' a RIGHT JOIN 'y' b ON a.k = b.k", .{}, tables, "rows"));
    const left_p = try plan(a, "SELECT a.k, b.v FROM 'x' a LEFT JOIN 'y' b ON a.k = b.k AND a.v > 0 AND b.w = 1 WHERE b.v IS NULL", .{}, tables, "rows");
    try t.expect(left_p.stages[0].members[1].left_join);
    try t.expect(left_p.inputs[1].null_supplied);
    try t.expectEqualStrings("w = 1", left_p.inputs[1].where.?);
    try t.expect(left_p.stages[0].members[1].residual != null);
    try t.expect(left_p.reader.syntax.?.filter != null);

    // A JOIN C LEFT JOIN B must not introduce circular deps between C (INNER) and B (LEFT).
    const chain_tables: join.Tables = .{ .paths = &.{ "a", "c", "b" }, .rows = &.{}, .ctx = &arena, .has = struct {
        fn has(_: *const anyopaque, table: usize, name: []const u8) bool {
            return std.mem.eql(u8, name, "k") or std.mem.eql(u8, name, "v") or
                (table == 2 and (std.mem.eql(u8, name, "w") or std.mem.eql(u8, name, "order")));
        }
    }.has };
    const chain_p = try plan(a, "SELECT a.k, b.w FROM 'a' a JOIN 'c' c ON a.k = c.k LEFT JOIN 'b' b ON c.k = b.k AND c.v < b.\"order\"", .{}, chain_tables, "rows");
    try t.expectEqual(@as(u64, 0), chain_p.stages[0].members[1].deps);
    try t.expectEqual(@as(u64, @as(u64, 1) << 1), chain_p.stages[0].members[2].deps);
    try t.expect(chain_p.stages[0].members[2].residual != null);
    try t.expectEqualStrings("__zpq_res_0", chain_p.stages[0].members[2].residual.?.names[0]);
    try t.expectEqualStrings("__zpq_res_1", chain_p.stages[0].members[2].residual.?.names[1]);

    // Bushy LEFT: a LEFT JOIN (c JOIN b ON c.k = b.k) ON a.k = c.k
    const bushy_paths = (try tablesAdmit(a, "SELECT a.k, b.w FROM 'a' a LEFT JOIN ('c' c JOIN 'b' b ON c.k = b.k) ON a.k = c.k", null)).?;
    try t.expectEqual(@as(usize, 3), bushy_paths.len);
    try t.expectEqualStrings("a", bushy_paths[0]);
    try t.expectEqualStrings("c", bushy_paths[1]);
    try t.expectEqualStrings("b", bushy_paths[2]);
    const bushy_p = try plan(a, "SELECT a.k, b.w FROM 'a' a LEFT JOIN ('c' c JOIN 'b' b ON c.k = b.k) ON a.k = c.k", .{}, chain_tables, "rows");
    try t.expectEqual(@as(usize, 2), bushy_p.stages.len);
    try t.expect(!bushy_p.inputs[0].null_supplied);
    try t.expect(bushy_p.inputs[1].null_supplied);
    try t.expect(bushy_p.inputs[2].null_supplied);
    try t.expectEqual(@as(usize, 2), bushy_p.stages[0].outputs.len); // c.k for parent edge + b.w for output
    try t.expect(bushy_p.stages[1].members[1].left_join);
    try t.expect(bushy_p.stages[1].members[1].kind == .stage);

    // Nested bushy: a JOIN (c LEFT JOIN b ON c.k = b.k) ON a.k = c.k
    const inner_bushy = try plan(a, "SELECT a.k, b.w FROM 'a' a JOIN ('c' c LEFT JOIN 'b' b ON c.k = b.k) ON a.k = c.k", .{}, chain_tables, "rows");
    try t.expectEqual(@as(usize, 2), inner_bushy.stages.len);
    try t.expect(!inner_bushy.inputs[0].null_supplied);
    try t.expect(!inner_bushy.inputs[1].null_supplied);
    try t.expect(inner_bushy.inputs[2].null_supplied);
    try t.expect(!inner_bushy.stages[1].members[1].left_join);
}
