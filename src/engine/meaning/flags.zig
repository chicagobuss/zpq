//! CLI flag queries translated directly into the parser's `LP_STMT_SELECT` tree.
//!
//! No SQL text is generated and no type decisions live here: `--filter`, `--select`, `--group-by`, and `--aggregate`
//! parse through the existing flag fragment parsers into `core/expr/syntax.zig` and convert directly to `tree.Node`s.
//! Filter literals travel as `LP_EXPR_FLAG_TOKEN` so `bind` and `Programs` apply `Rules.flags` cleanly.

const std = @import("std");
const lp = @import("liteparser_c");
const Diag = @import("../../core/diag.zig").Diag;
const expr_parser = @import("../../core/expr/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_parser = @import("../../core/filter/parser.zig");
const syntax = @import("../../core/expr/syntax.zig");
const Piece = @import("../contract.zig").Piece;
const tree = @import("tree.zig");
const key_ranges = @import("key_ranges.zig");

const Node = tree.Node;
const Memory = tree.Memory;

pub const Join = syntax.Join;

pub const FlagQuery = struct {
    inputs: []const []const u8,
    columns: ?[]const u8 = null,
    /// The same as a list, for whoever has no commas to look for: a name may have one in it.
    names: ?[]const []const u8 = null,
    select: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    aggregate: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    limit: ?usize = null,
    /// Other tables that the inputs are joined to, each from one name, which may have a glob in it.
    join: ?*const syntax.Join = null,
    /// Only what one range of the first join's first key has to do with counts, in both of its tables.
    range: ?*const key_ranges.Range = null,
    /// What to read of that join's table, which is one file then, and in which version. Null: what `range` says.
    joined: ?Piece = null,
    /// Whatever has no alias is called by its text: `sum(x)`, and `id % 2` as a key. A fan-out has always answered so.
    /// `zpq query` says `sum`, and asks for an alias if a key is no column.
    names_by_text: bool = false,
    /// Instead of `aggregate`, `group_by` and `filter`: the same, but parsed before.
    parsed: ?Parsed = null,
    /// By input, whose name is one file's then: what to read of it, and in which version.
    pieces: ?[]const Piece = null,
    /// See `partial.Question.settled`.
    settled: ?[]const u8 = null,

    pub const Parsed = struct {
        calls: []const syntax.Aggregate,
        keys: ?[]const syntax.SelectItem = null,
        filter: ?syntax.Predicate = null,
    };
};

/// What the inputs are called beside tables that they are joined to. One of those may be the same file.
pub const joined_inputs = "(inputs)";
/// And what the first of those tables is called: only a part of it may be meant, but all of it where it stands again.
pub const joined_table = "(joined)";

pub const Built = struct {
    node: *Node,
    /// Set for `--columns`: settled against the source's full schema in file order (deduplicated) inside `bind`.
    column_set: ?[]const []const u8 = null,
};

pub fn build(arena: std.mem.Allocator, mem: Memory, q: FlagQuery, diag: ?*Diag) !Built {
    const columns = q.names orelse if (q.columns) |csv| try splitCsv(arena, csv) else null;
    if (columns != null and q.select != null) return error.AggregateMutexWithSelect;
    const folds = q.aggregate != null or q.group_by != null or q.parsed != null;
    if (folds and (q.select != null or columns != null)) return error.AggregateMutexWithSelect;
    std.debug.assert(q.parsed == null or (q.aggregate == null and q.group_by == null and q.filter == null));
    if (q.column_order != null and q.group_by == null) return error.BadArgs;
    if (q.inputs.len == 0) return error.NoInputs;

    const sel = try allocNode(mem, lp.LP_STMT_SELECT);
    sel.u.select.from = if (q.join != null)
        try fromFile(arena, mem, joined_inputs, joined_inputs)
    else
        try fromFile(arena, mem, q.inputs[0], null);

    const condition: ?syntax.Predicate = if (q.parsed) |parsed|
        parsed.filter
    else if (q.filter) |text|
        if (text.len > 0) try filter_parser.parseSyntaxWithDiag(arena, text, diag) else null
    else
        null;
    if (condition) |predicate| sel.u.select.where = try fromPredicate(arena, mem, predicate);
    if (q.join) |join| {
        var joined: Joined = .{ .arena = arena, .mem = mem };
        var first = join.*;
        first.build.path = joined_table;
        if (q.range) |range| {
            if (try within(arena, range.inputs, join.fk)) |own|
                sel.u.select.where = try tree.both(mem, sel.u.select.where, try joined.conditionOn(joined_inputs, own));
            if (try within(arena, range.joined, join.build.key)) |own|
                first.build.filter = if (join.build.filter) |filter|
                    .{ .and_ = try arena.dupe(syntax.Predicate, &.{ filter, own }) }
                else
                    own;
        }
        try joined.addTo(&sel.u.select, &first);
    }

    var column_set: ?[]const []const u8 = null;
    if (folds) {
        const fold: Fold = if (q.parsed) |parsed|
            .{ .keys = parsed.keys, .calls = try arena.dupe(syntax.Aggregate, parsed.calls), .keys_by_text = true }
        else
            try .parse(arena, q, diag);
        const items = try buildAggregate(arena, mem, sel, fold, q.column_order, diag);
        sel.u.select.result_columns = try makeList(arena, items);
    } else if (q.select) |spec| {
        const pref = try expr_parser.parseSelectSyntaxPrefix(arena, spec);
        if (pref.tail_err) |te| {
            if (diag) |d| d.* = te.diag;
            return te.err;
        }
        const items = try arena.alloc(*Node, pref.items.len);
        for (pref.items, items) |item, *dst| {
            if (item.expr != .column and item.alias == null) return error.SelectAliasRequired;
            dst.* = try makeResultCol(arena, mem, try fromExpr(arena, mem, item.expr), item.alias);
        }
        sel.u.select.result_columns = try makeList(arena, items);
    } else if (columns) |cols| {
        if (cols.len == 0) return error.EmptyColumnList;
        column_set = cols;
        const star = try allocNode(mem, lp.LP_EXPR_STAR);
        star.u = .{ .star = .{ .table = null } };
        sel.u.select.result_columns = try makeList(arena, &.{star});
    } else {
        const star = try allocNode(mem, lp.LP_EXPR_STAR);
        star.u = .{ .star = .{ .table = null } };
        sel.u.select.result_columns = try makeList(arena, &.{star});
    }

    if (q.limit) |lim| try tree.attachLimit(arena, mem, sel, lim);
    return .{ .node = sel, .column_set = column_set };
}

/// An aggregate's keys and calls, and what those are called that have no name.
const Fold = struct {
    keys: ?[]const syntax.SelectItem,
    calls: []syntax.Aggregate,
    /// See `FlagQuery.names_by_text`.
    keys_by_text: bool,
    calls_by_text: bool = false,

    fn parse(arena: std.mem.Allocator, q: FlagQuery, diag: ?*Diag) !Fold {
        var fold: Fold = .{ .keys = null, .calls = &.{}, .keys_by_text = q.names_by_text, .calls_by_text = q.names_by_text };
        if (q.group_by) |text| {
            const parsed = try expr_parser.parseSelectSyntaxPrefix(arena, text);
            if (parsed.tail_err) |tail| {
                if (diag) |d| d.* = tail.diag;
                return tail.err;
            }
            fold.keys = parsed.items;
        }
        const text = q.aggregate orelse return fold;
        if (q.group_by != null and std.mem.trim(u8, text, " \t\r\n").len == 0) return fold;
        const parsed = try expr_parser.parseAggSyntaxPrefix(arena, text);
        if (parsed.tail_err) |tail| {
            if (diag) |d| d.* = tail.diag;
            return tail.err;
        }
        fold.calls = try arena.dupe(syntax.Aggregate, parsed.calls);
        return fold;
    }
};

/// Which rows of a table a worker answers for, or null if that is all of them.
fn within(a: std.mem.Allocator, side: key_ranges.Side, column: []const u8) !?syntax.Predicate {
    var terms: std.ArrayList(syntax.Predicate) = .empty;
    for ([_]?i64{ side.from, side.to }, [_]filter_ast.Operator{ .GtEq, .LtEq }) |end, op| if (end) |key| {
        try terms.append(a, .{ .comparison = .{
            .operand = .{ .column = column },
            .op = op,
            .value = .{ .flag = try std.fmt.allocPrint(a, "{d}", .{key}) },
        } });
    };
    const missing: syntax.Predicate = .{ .null_check = .{ .column = column, .is_not = !side.nulls } };
    if (terms.items.len == 0) return if (side.nulls) null else missing;
    const between: syntax.Predicate = .{ .and_ = terms.items };
    return if (side.nulls) .{ .or_ = try a.dupe(syntax.Predicate, &.{ missing, between }) } else between;
}

fn fromFile(arena: std.mem.Allocator, mem: Memory, name: []const u8, alias: ?[]const u8) !*Node {
    // The tree's names end at a NUL, and what stands before it can be the name of another file.
    if (std.mem.indexOfScalar(u8, name, 0) != null) return error.OpenFailed;
    const from = try allocNode(mem, lp.LP_FROM_TABLE);
    from.u = .{ .from_table = .{
        .name = (try arena.dupeSentinel(u8, name, 0)).ptr,
        .schema = null,
        .alias = if (alias) |called| (try arena.dupeSentinel(u8, called, 0)).ptr else null,
        .indexed_by = null,
        .not_indexed = 0,
        .func_args = emptyList(),
        .single_quoted = 1,
    } };
    return from;
}

/// Puts a `syntax.Join` into a query. Each table comes as a subquery that has only what the join says of it: its keys,
/// under names that nobody can write by accident, and the columns that the query may name. So the conditions on a table
/// see that table alone, and none of its other columns gets in the way of a name that means one of the inputs'.
///
/// The join says of each of its names which table it is in, so it means that one whatever the others publish: `fk` is
/// the inputs' or the table's that the join stands in, and all else is the table's own. Only the query's texts have
/// names that can be of any table.
const Joined = struct {
    arena: std.mem.Allocator,
    mem: Memory,
    /// How many tables and keys have a name.
    named: usize = 0,

    /// Whether the query sees the columns that a table publishes, and those that others publish through it.
    const Columns = enum { shown, hidden };
    const Select = @FieldType(@FieldType(Node, "u"), "select");
    /// Those of a table that is there already, and what they are called in the one that is joined to it.
    const Keys = struct { from: []const *Node, to: []const []const u8 };

    fn addTo(j: *Joined, to: *Select, join: *const syntax.Join) !void {
        const keys = try j.keysOf(joined_inputs, join.fk, join.fk_more, join.key_more, join.build);
        switch (join.kind) {
            .inner, .left => _ = try j.beside(to, keys, join.build, join.kind == .left, .shown),
            .semi => try j.keep(to, keys, join.build, .there),
            .anti => try j.keep(to, keys, join.build, if (join.not_exists) .not_there else .not_in),
        }
        for (join.dims) |dim| {
            const dim_keys = try j.keysOf(joined_inputs, dim.fk, dim.fk_more, dim.key_more, dim.build);
            _ = try j.beside(to, dim_keys, dim.build, dim.left, .shown);
        }
        for (join.semis) |semi| try j.asked(to, joined_inputs, semi);
    }

    fn asked(j: *Joined, to: *Select, table: []const u8, semi: syntax.Semi) !void {
        const keys = try j.keysOf(table, semi.fk, semi.fk_more, semi.key_more, semi.build);
        if (semi.anti) return j.keep(to, keys, semi.build, if (semi.not_exists) .not_there else .not_in);
        if (!semi.unique) return j.keep(to, keys, semi.build, .there);
        // An inner join that nobody reads a column of, so its keys have to be unique too.
        _ = try j.beside(to, keys, semi.build, false, .hidden);
    }

    fn keysOf(
        j: *Joined,
        table: []const u8,
        fk: []const u8,
        fk_more: []const []const u8,
        key_more: []const []const u8,
        side: syntax.Build,
    ) !Keys {
        const more = if (side.key_more.len == 0) key_more else side.key_more;
        if (more.len != fk_more.len) return error.JoinKeyNotFound;
        const from = try j.arena.alloc(*Node, 1 + fk_more.len);
        for (from, 0..) |*key, i| key.* = try j.columnIn(table, if (i == 0) fk else fk_more[i - 1]);
        return .{
            .from = from,
            .to = try std.mem.concat(j.arena, []const u8, &.{ &.{side.key}, more }),
        };
    }

    /// Joins the table to what is in FROM already, and says what it is called there.
    fn beside(
        j: *Joined,
        to: *Select,
        keys: Keys,
        side: syntax.Build,
        keeps_left: bool,
        columns: Columns,
    ) anyerror![*c]const u8 {
        const table, const names = try j.tableOf(keys.to, side, columns);
        to.from = try tree.uniqueJoin(j.mem, keeps_left, to.from, table, try j.equal(keys.from, names));
        return table.u.from_subquery.alias;
    }

    /// Which rows stay by whether their key is in the table.
    fn keep(
        j: *Joined,
        to: *Select,
        keys: Keys,
        side: syntax.Build,
        when: enum { there, not_there, not_in },
    ) anyerror!void {
        if (when == .not_in and keys.from.len > 1) return error.JoinNotInComposite;
        const table, const names = try j.tableOf(keys.to, side, .hidden);
        const sub = try allocNode(j.mem, lp.LP_STMT_SELECT);
        sub.u.select.from = table;
        const node = try allocNode(j.mem, if (when == .not_in) lp.LP_EXPR_IN else lp.LP_EXPR_EXISTS);
        if (when == .not_in) {
            const only = try makeResultCol(j.arena, j.mem, try j.own(names[0]), null);
            sub.u.select.result_columns = try makeList(j.arena, &.{only});
            node.u = .{ .in = .{
                .expr = keys.from[0],
                .values = emptyList(),
                .select = sub,
                .is_not = 1,
            } };
        } else {
            const one = try allocNode(j.mem, lp.LP_EXPR_LITERAL_INT);
            one.u = .{ .literal = .{ .value = (try cstr(j.arena, "1")).ptr } };
            sub.u.select.result_columns = try makeList(j.arena, &.{try makeResultCol(j.arena, j.mem, one, null)});
            sub.u.select.where = try j.equal(keys.from, names);
            node.u = .{ .exists = .{ .select = sub } };
        }
        const condition = if (when != .not_there) node else not: {
            const not = try allocNode(j.mem, lp.LP_EXPR_UNARY_OP);
            not.u = .{ .unary = .{ .op = lp.LP_UOP_NOT, .operand = node } };
            break :not not;
        };
        to.where = try tree.both(j.mem, to.where, condition);
    }

    /// `(SELECT key AS name, ..., columns FROM 'path' WHERE filter)`, and the names of its keys. Tables that are joined
    /// to this one stand around it.
    fn tableOf(
        j: *Joined,
        keys: []const []const u8,
        side: syntax.Build,
        columns: Columns,
    ) anyerror!struct { *Node, []const []const u8 } {
        if (side.columns_as.len != 0 and side.columns_as.len != side.columns.len) return error.InvalidBoundPlan;
        const sel = try allocNode(j.mem, lp.LP_STMT_SELECT);
        const file = try j.newName("file");
        sel.u.select.from = try fromFile(j.arena, j.mem, side.path, file);
        if (side.filter) |filter| sel.u.select.where = try j.conditionOn(file, filter);
        for (side.semis) |semi| try j.asked(&sel.u.select, file, semi);

        var shown: std.ArrayList(*Node) = .empty;
        const names = try j.arena.alloc([]const u8, keys.len);
        for (keys, names) |key, *name| {
            name.* = try j.newName("key");
            try shown.append(j.arena, try j.as(try j.columnIn(file, key), name.*));
        }
        const published = if (columns == .shown) try j.namesOf(side) else &.{};
        for (side.columns[0..published.len], published) |column, name|
            try shown.append(j.arena, try j.as(try j.columnIn(file, column), name));
        const dim_keys = try j.arena.alloc(Keys, side.dims.len);
        for (side.dims, dim_keys) |dim, *own_keys| {
            const written = try j.keysOf(file, dim.fk, dim.fk_more, dim.key_more, dim.build);
            const from = try j.arena.alloc(*Node, written.from.len);
            for (from, written.from) |*key, column| {
                const name = try j.newName("key");
                try shown.append(j.arena, try j.as(column, name));
                key.* = try j.own(name);
            }
            own_keys.* = .{ .from = from, .to = written.to };
        }
        sel.u.select.result_columns = try makeList(j.arena, shown.items);
        const table = try j.subquery(sel);
        if (side.dims.len == 0) return .{ table, names };

        // Once more, without the keys that only its own joins need.
        const all = try allocNode(j.mem, lp.LP_STMT_SELECT);
        all.u.select.from = table;
        shown.clearRetainingCapacity();
        for ([_][]const []const u8{ names, published }) |some| try j.passOn(table.u.from_subquery.alias, some, &shown);
        for (side.dims, dim_keys) |dim, own_keys| {
            const called = try j.beside(&all.u.select, own_keys, dim.build, false, columns);
            if (columns == .shown) try j.publishedBy(dim.build, called, &shown);
        }
        all.u.select.result_columns = try makeList(j.arena, shown.items);
        return .{ try j.subquery(all), names };
    }

    /// The columns that a table has for the query, with those of the tables that are joined to it.
    fn publishedBy(j: *Joined, side: syntax.Build, table: [*c]const u8, out: *std.ArrayList(*Node)) anyerror!void {
        try j.passOn(table, try j.namesOf(side), out);
        for (side.dims) |dim| try j.publishedBy(dim.build, table, out);
    }

    /// What a table calls the columns that it has for the query. Somebody may have written a name in quotes.
    fn namesOf(j: *Joined, side: syntax.Build) ![]const []const u8 {
        if (side.columns_as.len != 0) return side.columns_as;
        const names = try j.arena.alloc([]const u8, side.columns.len);
        for (names, side.columns) |*name, column| name.* = try tree.unquoteIdent(j.arena, column);
        return names;
    }

    fn passOn(j: *Joined, table: [*c]const u8, names: []const []const u8, out: *std.ArrayList(*Node)) !void {
        for (names) |name| {
            const column = try j.own(name);
            column.u.column_ref.table = @constCast(table);
            try out.append(j.arena, try makeResultCol(j.arena, j.mem, column, name));
        }
    }

    fn subquery(j: *Joined, select: *Node) !*Node {
        const node = try allocNode(j.mem, lp.LP_FROM_SUBQUERY);
        node.u = .{ .from_subquery = .{
            .select = select,
            .alias = (try cstr(j.arena, try j.newName("table"))).ptr,
            .columns = emptyList(),
            .lateral = 0,
        } };
        return node;
    }

    fn newName(j: *Joined, what: []const u8) ![]const u8 {
        j.named += 1;
        return std.fmt.allocPrint(j.arena, "({s} {d})", .{ what, j.named });
    }

    /// A column by the name that it was given here.
    fn own(j: *Joined, name: []const u8) !*Node {
        return tree.columnRef(j.mem, j.arena, name);
    }

    /// The column that `table` calls so.
    fn columnIn(j: *Joined, table: []const u8, name: []const u8) !*Node {
        const column = try makeColumnRef(j.arena, j.mem, name);
        try tree.giveTable(j.arena, column, table);
        return column;
    }

    /// A condition on the rows of `table`.
    fn conditionOn(j: *Joined, table: []const u8, predicate: syntax.Predicate) !*Node {
        const node = try fromPredicate(j.arena, j.mem, predicate);
        const Give = struct {
            arena: std.mem.Allocator,
            table: []const u8,
            pub fn enter(g: *@This(), n: *Node) !tree.Walk {
                if (n.kind == lp.LP_EXPR_COLUMN_REF) try tree.giveTable(g.arena, n, g.table);
                return .children;
            }
        };
        var give: Give = .{ .arena = j.arena, .table = table };
        try tree.walk(node, &give);
        return node;
    }

    /// `column AS name`
    fn as(j: *Joined, column: *Node, name: []const u8) !*Node {
        return makeResultCol(j.arena, j.mem, column, name);
    }

    fn equal(j: *Joined, from: []const *Node, names: []const []const u8) !*Node {
        var all: ?*Node = null;
        for (from, names) |fk, name| {
            const node = try allocNode(j.mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = lp.LP_OP_EQ,
                .left = fk,
                .right = try j.own(name),
                .escape = null,
            } };
            all = try tree.both(j.mem, all, node);
        }
        return all.?;
    }
};

fn buildAggregate(
    arena: std.mem.Allocator,
    mem: Memory,
    sel: *Node,
    fold: Fold,
    column_order_opt: ?[]const u8,
    diag: ?*Diag,
) ![]const *Node {
    const key_items = fold.keys orelse &.{};
    const calls = fold.calls;
    if (calls.len == 0 and fold.keys == null) return error.EmptyAggregate;

    const key_labels = try arena.alloc([]const u8, key_items.len);
    const key_sources = try arena.alloc([]const u8, key_items.len);
    const group_nodes = try arena.alloc(*Node, key_items.len);
    for (key_items, key_labels, key_sources, group_nodes) |item, *lbl, *src, *gn| {
        if (item.expr == .column) {
            src.* = try tree.unquoteIdent(arena, item.expr.column);
        } else {
            src.* = item.alias orelse if (fold.keys_by_text) item.display else return error.GroupKeyAliasRequired;
        }
        lbl.* = item.alias orelse src.*;
        gn.* = try fromExpr(arena, mem, item.expr);
    }
    if (group_nodes.len > 0) sel.u.select.group_by = try makeList(arena, group_nodes);

    if (fold.calls_by_text) {
        for (calls) |*call| call.alias = call.default_name orelse call.alias;
    } else try resolveUnaliasedAggNames(arena, calls, key_labels, key_sources);
    for (calls, 0..) |call, i| {
        for (calls[0..i]) |prev| {
            if (std.ascii.eqlIgnoreCase(call.alias, prev.alias)) {
                Diag.setColumn(diag, call.alias);
                return error.DuplicateOutputColumn;
            }
        }
    }

    if (column_order_opt) |order_csv| {
        const names = try splitCsv(arena, order_csv);
        if (names.len == 0) return error.UnknownColumn;
        const out = try arena.alloc(*Node, names.len);
        for (names, out) |raw, *dst| {
            const spec: Ordered = .of(raw);
            const expr_name = try tree.unquoteIdent(arena, spec.expr);
            const given: ?[]const u8 = if (spec.alias) |alias| try tree.unquoteIdent(arena, alias) else null;
            const alias_name = given orelse expr_name;

            var matched_key: ?usize = null;
            var matched_agg: ?usize = null;
            for (tree.Spelling.in_order) |spelling| {
                for ([_][]const u8{ expr_name, alias_name }) |cand| {
                    for (key_labels, key_sources, 0..) |lbl, src, k| {
                        if (spelling.same(cand, lbl) or spelling.same(cand, src)) {
                            matched_key = k;
                            break;
                        }
                    }
                    if (matched_key != null) break;
                }
                for (calls, 0..) |call, a_idx| {
                    if (spelling.same(alias_name, call.alias) or spelling.same(expr_name, call.alias)) {
                        matched_agg = a_idx;
                        break;
                    }
                    if (call.default_name) |text| {
                        if (spelling.same(expr_name, text)) {
                            matched_agg = a_idx;
                            break;
                        }
                    }
                }
                if (matched_key != null or matched_agg != null) break;
            }
            if (matched_key != null and matched_agg != null) {
                Diag.setColumn(diag, expr_name);
                return error.AmbiguousOutputColumn;
            }
            if (matched_key) |k| {
                const key_node = try fromExpr(arena, mem, key_items[k].expr);
                const out_name = given orelse key_items[k].alias;
                dst.* = try makeResultCol(arena, mem, key_node, out_name);
            } else if (matched_agg) |a_idx| {
                const call = calls[a_idx];
                const agg_node = try fromAgg(arena, mem, call);
                const out_name = given orelse expr_name;
                dst.* = try makeResultCol(arena, mem, agg_node, out_name);
            } else {
                Diag.setColumn(diag, expr_name);
                return error.UnknownColumn;
            }
        }
        return out;
    }

    const out = try arena.alloc(*Node, key_items.len + calls.len);
    for (key_items, key_labels, out[0..key_items.len]) |item, label, *dst| {
        const key_node = try fromExpr(arena, mem, item.expr);
        dst.* = try makeResultCol(arena, mem, key_node, if (item.expr == .column) item.alias else label);
    }
    for (calls, out[key_items.len..]) |call, *dst| {
        const agg_node = try fromAgg(arena, mem, call);
        dst.* = try makeResultCol(arena, mem, agg_node, call.alias);
    }
    return out;
}

/// An unaliased aggregate uses its function name (`sum`, `count`, ...)
/// unless another aggregate or a group key already claims that name case-insensitively, then uses its call text.
fn resolveUnaliasedAggNames(
    arena: std.mem.Allocator,
    calls: []syntax.Aggregate,
    key_labels: []const []const u8,
    key_sources: []const []const u8,
) !void {
    const taken = try arena.alloc(bool, calls.len);
    for (calls, taken, 0..) |call, *t, i| {
        t.* = false;
        if (call.default_name == null) continue;
        for (calls, 0..) |other, j| {
            if (i != j and std.ascii.eqlIgnoreCase(call.alias, other.alias)) t.* = true;
        }
        for (key_labels, key_sources) |lbl, src| {
            if (std.ascii.eqlIgnoreCase(call.alias, lbl) or std.ascii.eqlIgnoreCase(call.alias, src)) t.* = true;
        }
    }
    for (calls, taken) |*call, t| {
        if (t) call.alias = call.default_name.?;
    }
}

fn fromExpr(arena: std.mem.Allocator, mem: Memory, expr: syntax.Expr) anyerror!*Node {
    switch (expr) {
        .number => |n| {
            const node = try allocNode(mem, if (n.floating) lp.LP_EXPR_LITERAL_FLOAT else lp.LP_EXPR_LITERAL_INT);
            node.u = .{ .literal = .{ .value = (try arena.dupeSentinel(u8, n.token, 0)).ptr } };
            return node;
        },
        .string => |s| {
            const node = try allocNode(mem, lp.LP_EXPR_LITERAL_STRING);
            node.u = .{ .literal = .{ .value = (try arena.dupeSentinel(u8, s, 0)).ptr } };
            return node;
        },
        .bool_ => |b| {
            const node = try allocNode(mem, lp.LP_EXPR_LITERAL_BOOL);
            node.u = .{ .literal = .{ .value = (try cstr(arena, if (b) "TRUE" else "FALSE")).ptr } };
            return node;
        },
        .null_ => return allocNode(mem, lp.LP_EXPR_LITERAL_NULL),
        .column => |name| return makeColumnRef(arena, mem, name),
        .negate => |inner| {
            const node = try allocNode(mem, lp.LP_EXPR_UNARY_OP);
            node.u = .{ .unary = .{ .op = lp.LP_UOP_MINUS, .operand = try fromExpr(arena, mem, inner.*) } };
            return node;
        },
        .plus => |inner| {
            const node = try allocNode(mem, lp.LP_EXPR_UNARY_OP);
            node.u = .{ .unary = .{ .op = lp.LP_UOP_PLUS, .operand = try fromExpr(arena, mem, inner.*) } };
            return node;
        },
        .binary => |b| {
            if (b.op == .intdiv) {
                const node = try allocNode(mem, lp.LP_EXPR_FUNCTION);
                const args = try arena.alloc(*Node, 2);
                args[0] = try fromExpr(arena, mem, b.left.*);
                args[1] = try fromExpr(arena, mem, b.right.*);
                node.u = .{ .function = .{
                    .name = (try cstr(arena, "//")).ptr,
                    .args = try makeList(arena, args),
                    .distinct = 0,
                    .is_ctime_kw = 0,
                    .keyword_form = 0,
                    .order_by = emptyList(),
                    .filter = null,
                    .over = null,
                } };
                return node;
            }
            const op: lp.LpBinOp = switch (b.op) {
                .add => lp.LP_OP_ADD,
                .sub => lp.LP_OP_SUB,
                .mul => lp.LP_OP_MUL,
                .div => lp.LP_OP_DIV,
                .concat => lp.LP_OP_CONCAT,
                .mod => lp.LP_OP_MOD,
                .neg => return error.BadOperator,
                .intdiv => unreachable,
            };
            const node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = op,
                .left = try fromExpr(arena, mem, b.left.*),
                .right = try fromExpr(arena, mem, b.right.*),
                .escape = null,
            } };
            return node;
        },
        .call => |call| {
            const node = try allocNode(mem, lp.LP_EXPR_FUNCTION);
            const args = try arena.alloc(*Node, call.args.len);
            for (call.args, args) |arg, *dst| dst.* = try fromExpr(arena, mem, arg.*);
            node.u = .{ .function = .{
                .name = (try arena.dupeSentinel(u8, call.name, 0)).ptr,
                .args = try makeList(arena, args),
                .distinct = 0,
                .is_ctime_kw = 0,
                .keyword_form = 0,
                .order_by = emptyList(),
                .filter = null,
                .over = null,
            } };
            return node;
        },
        .cast_text => |inner| {
            const node = try allocNode(mem, lp.LP_EXPR_CAST);
            node.u = .{ .cast = .{
                .expr = try fromExpr(arena, mem, inner.*),
                .type_name = (try cstr(arena, "VARCHAR")).ptr,
                .is_try = 0,
            } };
            return node;
        },
        .case_ => |cs| {
            const whens = try arena.alloc(*Node, cs.whens.len * 2);
            for (cs.whens, 0..) |w, i| {
                whens[i * 2] = try fromPredicate(arena, mem, w.cond);
                whens[i * 2 + 1] = if (w.then) |then_expr|
                    try fromExpr(arena, mem, then_expr.*)
                else
                    try allocNode(mem, lp.LP_EXPR_LITERAL_NULL);
            }
            const node = try allocNode(mem, lp.LP_EXPR_CASE);
            node.u = .{ .case_ = .{
                .operand = null,
                .when_exprs = try makeList(arena, whens),
                .else_expr = if (cs.else_) |el| try fromExpr(arena, mem, el.*) else null,
            } };
            return node;
        },
    }
}

fn fromPredicate(arena: std.mem.Allocator, mem: Memory, pred: syntax.Predicate) anyerror!*Node {
    switch (pred) {
        .and_, .or_ => |terms| {
            if (terms.len == 0) return error.BadOperator;
            const op: lp.LpBinOp = if (pred == .and_) lp.LP_OP_AND else lp.LP_OP_OR;
            var acc = try fromPredicate(arena, mem, terms[0]);
            for (terms[1..]) |term| {
                const bin = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
                bin.u = .{ .binary = .{
                    .op = op,
                    .left = acc,
                    .right = try fromPredicate(arena, mem, term),
                    .escape = null,
                } };
                acc = bin;
            }
            return acc;
        },
        .not_ => |inner| {
            const node = try allocNode(mem, lp.LP_EXPR_UNARY_OP);
            node.u = .{ .unary = .{ .op = lp.LP_UOP_NOT, .operand = try fromPredicate(arena, mem, inner.*) } };
            return node;
        },
        .comparison => |cmp| {
            const node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = binOpOf(cmp.op),
                .left = try fromOperand(arena, mem, cmp.operand),
                .right = try flagToken(arena, mem, cmp.value),
                .escape = null,
            } };
            return node;
        },
        .null_check => |nc| {
            const node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = if (nc.is_not) lp.LP_OP_ISNOT else lp.LP_OP_IS,
                .left = try conditionColumn(arena, mem, nc.column),
                .right = try allocNode(mem, lp.LP_EXPR_LITERAL_NULL),
                .escape = null,
            } };
            return node;
        },
        .like => |lk| {
            if (lk.fold) return error.BadOperator;
            const like_node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            like_node.u = .{ .binary = .{
                .op = lp.LP_OP_LIKE,
                .left = try conditionColumn(arena, mem, lk.column),
                .right = try flagToken(arena, mem, lk.pattern),
                .escape = null,
            } };
            if (!lk.negate) return like_node;
            const not_node = try allocNode(mem, lp.LP_EXPR_UNARY_OP);
            not_node.u = .{ .unary = .{ .op = lp.LP_UOP_NOT, .operand = like_node } };
            return not_node;
        },
        .in_list => |il| {
            const values = try arena.alloc(*Node, il.values.len);
            for (il.values, values) |v, *dst| dst.* = try flagToken(arena, mem, v);
            const node = try allocNode(mem, lp.LP_EXPR_IN);
            node.u = .{ .in = .{
                .expr = try fromOperand(arena, mem, il.operand),
                .values = try makeList(arena, values),
                .select = null,
                .is_not = @intFromBool(il.negate),
            } };
            return node;
        },
        .between => |bt| {
            const node = try allocNode(mem, lp.LP_EXPR_BETWEEN);
            node.u = .{ .between = .{
                .expr = try fromOperand(arena, mem, bt.operand),
                .low = try flagToken(arena, mem, bt.low),
                .high = try flagToken(arena, mem, bt.high),
                .is_not = @intFromBool(bt.negate),
            } };
            return node;
        },
        .boolean => |col| return conditionColumn(arena, mem, col),
        .expr_compare => |ec| {
            const node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = binOpOf(ec.op),
                .left = try fromExpr(arena, mem, ec.left.*),
                .right = try fromExpr(arena, mem, ec.right.*),
                .escape = null,
            } };
            return node;
        },
        .expr_like => |el| {
            if (el.fold) return error.BadOperator;
            const like_node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            like_node.u = .{ .binary = .{
                .op = lp.LP_OP_LIKE,
                .left = try fromExpr(arena, mem, el.expr.*),
                .right = try flagToken(arena, mem, el.pattern),
                .escape = null,
            } };
            if (!el.negate) return like_node;
            const not_node = try allocNode(mem, lp.LP_EXPR_UNARY_OP);
            not_node.u = .{ .unary = .{ .op = lp.LP_UOP_NOT, .operand = like_node } };
            return not_node;
        },
        .expr_in => |ei| {
            const values = try arena.alloc(*Node, ei.values.len);
            for (ei.values, values) |v, *dst| dst.* = try fromExpr(arena, mem, v);
            const node = try allocNode(mem, lp.LP_EXPR_IN);
            node.u = .{ .in = .{
                .expr = try fromExpr(arena, mem, ei.expr.*),
                .values = try makeList(arena, values),
                .select = null,
                .is_not = @intFromBool(ei.negate),
            } };
            return node;
        },
        .expr_between => |eb| {
            const node = try allocNode(mem, lp.LP_EXPR_BETWEEN);
            node.u = .{ .between = .{
                .expr = try fromExpr(arena, mem, eb.expr.*),
                .low = try fromExpr(arena, mem, eb.low.*),
                .high = try fromExpr(arena, mem, eb.high.*),
                .is_not = @intFromBool(eb.negate),
            } };
            return node;
        },
        .expr_null_check => |en| {
            const node = try allocNode(mem, lp.LP_EXPR_BINARY_OP);
            node.u = .{ .binary = .{
                .op = if (en.is_not) lp.LP_OP_ISNOT else lp.LP_OP_IS,
                .left = try fromExpr(arena, mem, en.expr.*),
                .right = try allocNode(mem, lp.LP_EXPR_LITERAL_NULL),
                .escape = null,
            } };
            return node;
        },
    }
}

fn fromAgg(arena: std.mem.Allocator, mem: Memory, call: syntax.Aggregate) !*Node {
    const fn_name: []const u8 = if (call.state)
        "avg_state"
    else if (call.boolean_only)
        if (call.func == .max) "bool_or" else "bool_and"
    else if (call.func == .count_distinct)
        "count"
    else if (call.func == .quantile_cont and call.arg2 == null)
        "median"
    else
        @tagName(call.func);

    var args: std.ArrayList(*Node) = .empty;
    if (call.arg) |arg| {
        try args.append(arena, try fromExpr(arena, mem, arg));
    } else {
        const star = try allocNode(mem, lp.LP_EXPR_STAR);
        star.u = .{ .star = .{ .table = null } };
        try args.append(arena, star);
    }
    if (call.arg2) |arg2| try args.append(arena, try fromExpr(arena, mem, arg2));

    const node = try allocNode(mem, lp.LP_EXPR_FUNCTION);
    node.u = .{ .function = .{
        .name = (try arena.dupeSentinel(u8, fn_name, 0)).ptr,
        .args = try makeList(arena, args.items),
        .distinct = @intFromBool(call.func == .count_distinct),
        .is_ctime_kw = 0,
        .keyword_form = 0,
        .order_by = emptyList(),
        .filter = if (call.where) |w| try fromPredicate(arena, mem, w) else null,
        .over = null,
    } };
    return node;
}

fn fromOperand(arena: std.mem.Allocator, mem: Memory, op: syntax.Operand) !*Node {
    const col = try conditionColumn(arena, mem, op.column);
    if (!op.make_date) return col;
    const node = try allocNode(mem, lp.LP_EXPR_FUNCTION);
    node.u = .{ .function = .{
        .name = (try cstr(arena, "make_date")).ptr,
        .args = try makeList(arena, &.{col}),
        .distinct = 0,
        .is_ctime_kw = 0,
        .keyword_form = 0,
        .order_by = emptyList(),
        .filter = null,
        .over = null,
    } };
    return node;
}

fn cstr(arena: std.mem.Allocator, s: []const u8) ![:0]u8 {
    return arena.dupeSentinel(u8, s, 0);
}

fn flagToken(arena: std.mem.Allocator, mem: Memory, lit: syntax.Literal) !*Node {
    const node = try allocNode(mem, lp.LP_EXPR_FLAG_TOKEN);
    node.u = .{ .literal = .{ .value = (try arena.dupeSentinel(u8, lit.text(), 0)).ptr } };
    return node;
}

/// What a condition of a filter is about: a column. An expression is refused as one where no column is called so.
fn conditionColumn(arena: std.mem.Allocator, mem: Memory, raw: []const u8) !*Node {
    const name = std.mem.trim(u8, raw, " \t\r\n");
    const operator = try filter_parser.operatorOutsideQuotes(name) orelse return makeColumnRef(arena, mem, name);
    return tree.columnOrExpression(mem, arena, name, operator);
}

fn makeColumnRef(arena: std.mem.Allocator, mem: Memory, raw: []const u8) !*Node {
    return tree.columnRef(mem, arena, try tree.unquoteIdent(arena, std.mem.trim(u8, raw, " \t\r\n")));
}

fn makeResultCol(arena: std.mem.Allocator, mem: Memory, expr: *Node, alias: ?[]const u8) !*Node {
    const node = try allocNode(mem, lp.LP_RESULT_COLUMN);
    node.u = .{ .result_column = .{
        .expr = expr,
        .alias = if (alias) |al| (try tree.quoted(arena, al)).ptr else null,
    } };
    return node;
}

/// `name` or `expr AS name`, as an entry of `--column-order` says it.
const Ordered = struct {
    expr: []const u8,
    alias: ?[]const u8 = null,

    fn of(text: []const u8) Ordered {
        const clean = std.mem.trim(u8, text, " ");
        const as = std.mem.lastIndexOf(u8, clean, " AS ") orelse return .{ .expr = clean };
        return .{ .expr = std.mem.trim(u8, clean[0..as], " "), .alias = std.mem.trim(u8, clean[as + 4 ..], " ") };
    }
};

fn binOpOf(op: filter_ast.Operator) lp.LpBinOp {
    return switch (op) {
        .Eq => lp.LP_OP_EQ,
        .NotEq => lp.LP_OP_NE,
        .Lt => lp.LP_OP_LT,
        .LtEq => lp.LP_OP_LE,
        .Gt => lp.LP_OP_GT,
        .GtEq => lp.LP_OP_GE,
    };
}

fn splitCsv(arena: std.mem.Allocator, csv: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, csv, ',');
    while (it.next()) |part| {
        const trimmed = std.mem.trim(u8, part, " \t\r\n");
        if (trimmed.len > 0) try out.append(arena, trimmed);
    }
    return out.items;
}

fn allocNode(mem: Memory, kind: lp.LpNodeKind) !*Node {
    return lp.lp_node_alloc(mem, kind) orelse error.OutOfMemory;
}

fn emptyList() lp.LpNodeList {
    return .{ .items = null, .count = 0, .capacity = 0 };
}

fn makeList(arena: std.mem.Allocator, nodes: []const *Node) !lp.LpNodeList {
    if (nodes.len == 0) return emptyList();
    const items = try arena.alloc([*c]Node, nodes.len);
    for (nodes, items) |n, *dst| dst.* = n;
    return .{ .items = items.ptr, .count = @intCast(nodes.len), .capacity = @intCast(nodes.len) };
}
