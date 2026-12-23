//! A select item beside aggregates that is a literal, or computed from grouping keys, literals and aggregates, is a
//! second stage over the groups: `SELECT <items> FROM (SELECT <keys>, <aggregates> ... GROUP BY ...) AS g`, which the
//! derived-table stages run. A HAVING that computes from keys moves out with it, as the outer WHERE, and so does a
//! literal beside the rows of a join, which run as groups too.
//!
//! Text in, text out. The rewrite is made only where every column the moved text reads lies inside a grouping key or an
//! aggregate, or names an output: anything else is left to the parser, which refuses it, or refused here by name.
const std = @import("std");
const c = @import("liteparser_c");
const sql = @import("sql_parser.zig");
const setops = @import("sql_setops.zig");
const grouping = @import("sql_grouping.zig");
const unnest = @import("sql_unnest.zig");
const expr_parser = @import("parser.zig");

/// The inner query's names. A query that holds the prefix itself is not rewritten.
const prefix = "__zpq_";

/// The top-level clauses of one SELECT, as byte offsets; `end` of the text where a clause is absent.
const Cut = struct { items: usize, from: usize, group: usize, keys: usize, having: usize, order: usize, limit: usize, distinct: bool };

fn cut(text: []const u8) ?Cut {
    var out: Cut = .{ .items = 0, .from = text.len, .group = text.len, .keys = text.len, .having = text.len, .order = text.len, .limit = text.len, .distinct = false };
    const head = setops.nextWord(text, 0);
    if (!setops.eql(head.word, "select")) return null;
    out.items = head.end;
    const quantifier = setops.nextWord(text, head.end);
    if (setops.eql(quantifier.word, "distinct") or setops.eql(quantifier.word, "all")) {
        out.items = quantifier.end;
        out.distinct = setops.eql(quantifier.word, "distinct");
    }
    var depth: usize = 0;
    var i = out.items;
    var last: []const u8 = "";
    while (i < text.len) {
        if (text[i] == '\'' or text[i] == '"') {
            i = setops.quotedEnd(text, i);
            last = "";
            continue;
        }
        if (text[i] == '(') depth += 1;
        if (text[i] == ')') depth -|= 1;
        if (depth != 0 or !setops.startsWord(text, i)) {
            i += 1;
            continue;
        }
        const word = setops.wordAt(text, i);
        const next = setops.nextWord(text, i + word.len);
        const by = setops.eql(next.word, "by");
        // `a IS DISTINCT FROM b` has a FROM of its own.
        if (setops.eql(word, "from") and out.from == text.len and !setops.eql(last, "distinct")) out.from = i;
        if (setops.eql(word, "group") and by and out.group == text.len) {
            out.group = i;
            out.keys = next.end;
        }
        if (setops.eql(word, "having") and out.having == text.len and out.from != text.len) out.having = i;
        if (setops.eql(word, "order") and by and out.order == text.len) out.order = i;
        if ((setops.eql(word, "limit") or setops.eql(word, "offset")) and out.limit == text.len) out.limit = i;
        inline for (.{ "union", "intersect", "except", "window", "qualify" }) |w| if (setops.eql(word, w)) return null;
        last = word;
        i += word.len;
    }
    if (out.from == text.len) return null;
    return out;
}

const Item = struct {
    /// As written, its alias included.
    text: []const u8,
    expr: *c.LpNode,
    /// The expression as the parser spells it, before any part of it is replaced.
    spelled: []const u8,
    alias: ?[]const u8,
    /// The output column's name.
    name: []const u8,
    /// The inner query's column, or null for an item the outer query computes.
    inner: ?[]const u8 = null,
};

const State = struct {
    arena: std.mem.Allocator,
    lp: *c.arena_t,
    /// The grouping keys as expressions, and each one's inner column once something reads it.
    terms: []const *c.LpNode = &.{},
    term_names: []?[]const u8 = &.{},
    having_items: ?[]const Item = null,
    aggregates: std.ArrayList(struct { text: []const u8, name: []const u8 }) = .empty,
    replaced: bool = false,
    failed: ?anyerror = null,

    fn spell(s: *State, node: *c.LpNode) ![]const u8 {
        const z = c.lp_ast_to_sql(node, s.lp) orelse return error.UnparseError;
        return std.mem.span(z);
    }

    fn term(s: *State, node: *c.LpNode) !?usize {
        for (s.terms, 0..) |t, i| {
            if (try sql.sameTerm(s.lp, node, sql.stripQuotes(try s.spell(node)), t)) return i;
        }
        return null;
    }

    fn replace(s: *State, node: *c.LpNode, name: []const u8) !void {
        const z = try s.arena.dupeSentinel(u8, name, 0);
        node.u = std.mem.zeroes(@TypeOf(node.u));
        node.kind = c.LP_EXPR_COLUMN_REF;
        node.u.column_ref.column = z.ptr;
        s.replaced = true;
    }

    fn visit(s: *State, node: *c.LpNode) !c_int {
        if (try s.term(node)) |g| {
            if (s.term_names[g] == null) s.term_names[g] = try std.fmt.allocPrint(s.arena, prefix ++ "k{d}", .{g});
            try s.replace(node, s.term_names[g].?);
            return 1;
        }
        if (s.having_items) |items| if (sql.mayBeAlias(node)) if (node.u.column_ref.column) |raw_col| {
            const name = sql.stripQuotes(std.mem.span(raw_col));
            for (items) |item| if (item.alias != null and std.ascii.eqlIgnoreCase(item.alias.?, name)) {
                if (item.inner) |col| {
                    try s.replace(node, col);
                    node.u.column_ref.quoted = c.LP_QUOTED_COLUMN;
                    return 1;
                }
                break;
            };
        };
        if (node.kind != c.LP_EXPR_FUNCTION or node.u.function.over != null) return 0;
        if (!sql.isAggregateCall(node) and !isGrouping(node)) return 0;
        const text = try s.spell(node);
        const name = for (s.aggregates.items) |a| {
            if (std.mem.eql(u8, a.text, text)) break a.name;
        } else name: {
            const name = try std.fmt.allocPrint(s.arena, prefix ++ "a{d}", .{s.aggregates.items.len});
            try s.aggregates.append(s.arena, .{ .text = text, .name = name });
            break :name name;
        };
        try s.replace(node, name);
        return 1;
    }

    /// Replace every grouping key and aggregate under `root` by its inner column.
    fn lift(s: *State, root: *c.LpNode) !void {
        const Visit = struct {
            fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
                const state: *State = @ptrCast(@alignCast(v.*.user_data));
                return state.visit(node) catch |err| {
                    state.failed = err;
                    return 2;
                };
            }
        };
        var visitor: c.LpVisitor = .{ .user_data = s, .enter = Visit.enter, .leave = null };
        if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
        if (s.failed) |err| return err;
    }
};

fn isGrouping(node: *const c.LpNode) bool {
    if (node.kind != c.LP_EXPR_FUNCTION) return false;
    const name = std.mem.span(node.u.function.name orelse return false);
    return std.ascii.eqlIgnoreCase(name, "grouping") or std.ascii.eqlIgnoreCase(name, "grouping_id");
}

/// Whether `root` holds an aggregate of this query's groups: a call with no OVER, wherever it stands, a window's
/// arguments and OVER clause included. A windowed `sum(v) OVER ()` alone groups nothing.
fn holdsAggregate(root: *c.LpNode) !bool {
    const Find = struct {
        hit: bool = false,
        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            if (!sql.isAggregateCall(node) or node.*.u.function.over != null) return 0;
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.hit = true;
            return 2;
        }
    };
    var find: Find = .{};
    var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    return find.hit;
}

/// Whether `root` reads the column `name`.
fn reads(root: *c.LpNode, name: []const u8) !bool {
    const Find = struct {
        name: []const u8,
        hit: bool = false,
        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            if (node.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
            const column = node.*.u.column_ref.column orelse return 0;
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            if (!std.ascii.eqlIgnoreCase(std.mem.span(column), self.name)) return 0;
            self.hit = true;
            return 2;
        }
    };
    var find: Find = .{ .name = name };
    var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    return find.hit;
}

/// Whether `node` is a condition. No projection computes one, so an item that is one stays as the parser refuses it.
fn isCondition(node: *const c.LpNode) bool {
    switch (node.kind) {
        c.LP_EXPR_IN, c.LP_EXPR_BETWEEN, c.LP_EXPR_EXISTS => return true,
        c.LP_EXPR_UNARY_OP => return node.u.unary.op == c.LP_UOP_NOT,
        c.LP_EXPR_BINARY_OP => switch (node.u.binary.op) {
            c.LP_OP_ADD, c.LP_OP_SUB, c.LP_OP_MUL, c.LP_OP_DIV, c.LP_OP_MOD, c.LP_OP_CONCAT => return false,
            c.LP_OP_BITAND, c.LP_OP_BITOR, c.LP_OP_LSHIFT, c.LP_OP_RSHIFT, c.LP_OP_PTR, c.LP_OP_PTR2 => return false,
            else => return true,
        },
        else => return false,
    }
}

/// The first column under `root` that is none of the inner query's.
fn leftover(root: *c.LpNode, inner_items: ?[]const Item) !?*c.LpNode {
    const Find = struct {
        items: ?[]const Item,
        hit: ?*c.LpNode = null,
        fn enter(v: [*c]c.LpVisitor, node: [*c]c.LpNode) callconv(.c) c_int {
            if (node.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
            const column = node.*.u.column_ref.column orelse return 0;
            const col = sql.stripQuotes(std.mem.span(column));
            if (std.mem.startsWith(u8, col, prefix)) return 0;
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            if (node.*.u.column_ref.table == null) if (self.items) |items| {
                for (items) |item| if (item.inner) |ic| if (std.ascii.eqlIgnoreCase(ic, col)) return 0;
            };
            self.hit = node;
            return 2;
        }
    };
    var find: Find = .{ .items = inner_items };
    var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
    if (c.lp_ast_walk(root, &visitor) != 0) return error.OutOfMemory;
    return find.hit;
}

/// Whether a HAVING expression reads a group result (key, aggregate, or SELECT column), as opposed to a bare literal.
fn havingReadsResult(node: *const c.LpNode) !bool {
    const info = try sql.analyzeExpr(node);
    return info.has_agg or info.has_bare_col;
}

/// Whether one HAVING operand is outside what `HavingBuilder` + `PostBuilder` evaluate natively (e.g. `lower(s)`,
/// `sum(id) % 7`, `CASE WHEN sum(id) ...`, `sum(id) + g`, or `alias % 7`), so HAVING should move to the outer WHERE.
fn havingOperandNeedsOuter(s: *State, items: []const Item, node: *c.LpNode) !bool {
    const info = try sql.analyzeExpr(node);
    if (!info.has_agg and !info.has_bare_col) return false;
    if (try s.term(node) != null) return false;
    if (sql.isAggregateCall(node) and node.u.function.over == null) return false;
    if (named(items, node)) |item| return item.inner == null;
    if (info.has_agg and !info.has_bare_col and sql.aggregatesOnly(s.arena, s.lp, node)) return false;
    if (node.kind == c.LP_EXPR_COLUMN_REF) return false;
    return true;
}

/// Whether HAVING holds a predicate or operand that `HavingBuilder` does not run natively (`LIKE`, `%`, `//`, functions,
/// `CASE`, key expressions), so moving HAVING to the outer WHERE answers it without touching native fast HAVING routes.
fn havingNeedsOuter(s: *State, items: []const Item, node: *c.LpNode, depth: u32) !bool {
    if (depth > 64) return false;
    const info = try sql.analyzeExpr(node);
    if (info.has_subquery or info.has_window) return false;
    return switch (node.kind) {
        c.LP_EXPR_UNARY_OP => node.u.unary.op == c.LP_UOP_NOT and
            if (node.u.unary.operand) |o| try havingNeedsOuter(s, items, o, depth + 1) else false,
        c.LP_EXPR_BINARY_OP => blk: {
            const left = node.u.binary.left orelse break :blk false;
            const right = node.u.binary.right orelse break :blk false;
            switch (node.u.binary.op) {
                c.LP_OP_AND, c.LP_OP_OR => break :blk (try havingNeedsOuter(s, items, left, depth + 1)) or
                    (try havingNeedsOuter(s, items, right, depth + 1)),
                c.LP_OP_LIKE, c.LP_OP_ILIKE => break :blk try havingReadsResult(left),
                c.LP_OP_IS, c.LP_OP_ISNOT => break :blk right.*.kind == c.LP_EXPR_LITERAL_NULL and
                    try havingOperandNeedsOuter(s, items, left),
                c.LP_OP_EQ, c.LP_OP_NE, c.LP_OP_LT, c.LP_OP_LE, c.LP_OP_GT, c.LP_OP_GE => {
                    if (!(try havingReadsResult(left)) and !(try havingReadsResult(right))) break :blk false;
                    break :blk (try havingOperandNeedsOuter(s, items, left)) or
                        (try havingOperandNeedsOuter(s, items, right));
                },
                else => break :blk false,
            }
        },
        c.LP_EXPR_BETWEEN => blk: {
            const b = node.u.between;
            const e = b.expr orelse break :blk false;
            if (!(try havingReadsResult(e))) break :blk false;
            if (try havingOperandNeedsOuter(s, items, e)) break :blk true;
            if (b.low) |lo| if (try havingOperandNeedsOuter(s, items, lo)) break :blk true;
            break :blk if (b.high) |hi| try havingOperandNeedsOuter(s, items, hi) else false;
        },
        c.LP_EXPR_IN => blk: {
            const in = node.u.in;
            if (in.select != null or in.values.count == 0) break :blk false;
            const e = in.expr orelse break :blk false;
            if (!(try havingReadsResult(e))) break :blk false;
            if (try havingOperandNeedsOuter(s, items, e)) break :blk true;
            for (0..@intCast(in.values.count)) |i| {
                const v = in.values.items[i] orelse continue;
                if (try havingOperandNeedsOuter(s, items, v)) break :blk true;
            }
            break :blk false;
        },
        c.LP_EXPR_FUNCTION => blk: {
            const f = node.u.function;
            if (f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0) break :blk false;
            const name_ = std.mem.span(f.name orelse break :blk false);
            const func = expr_parser.resolveFunc(name_) orelse break :blk false;
            break :blk (func == .str_test or func == .regexp_matches) and try havingReadsResult(node);
        },
        else => false,
    };
}

fn quoted(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(arena, "\"{s}\"", .{try std.mem.replaceOwned(u8, arena, name, "\"", "\"\"")});
}

/// `term` of ORDER BY without its direction and NULLS words, and those words.
fn direction(term: []const u8) struct { expr: []const u8, suffix: []const u8 } {
    var end = std.mem.trimEnd(u8, term, " \t\r\n").len;
    while (true) {
        var start = end;
        while (start > 0 and std.ascii.isAlphabetic(term[start - 1])) start -= 1;
        const word = term[start..end];
        var is_word = false;
        inline for (.{ "asc", "desc", "nulls", "first", "last" }) |w| is_word = is_word or setops.eql(word, w);
        if (!is_word or start == 0 or !std.ascii.isWhitespace(term[start - 1]) and term[start - 1] != ')') break;
        end = std.mem.trimEnd(u8, term[0..start], " \t\r\n").len;
    }
    return .{ .expr = term[0..end], .suffix = term[end..] };
}

/// Which select items of a SELECT the parser cannot plan as written are a bare NULL: a set operation reads that
/// from the branch's text, so its NULL still takes the other side's type.
pub fn bareNulls(arena: std.mem.Allocator, raw: []const u8, n: usize) ?[]const bool {
    const text = std.mem.trim(u8, raw, " \t\r\n;");
    const at = cut(text) orelse return null;
    const items = grouping.split(arena, text[at.items..at.from]) catch return null;
    if (items.len != n) return null;
    const out = arena.alloc(bool, n) catch return null;
    for (items, out) |item, *is_null| {
        const written = std.mem.trim(u8, item, " \t\r\n");
        const head = setops.wordAt(written, 0);
        const next = setops.nextWord(written, head.len);
        is_null.* = setops.eql(head, "null") and
            (std.mem.trim(u8, written[head.len..], " \t\r\n").len == 0 or setops.eql(next.word, "as"));
    }
    return out;
}

/// The rewrite of `text`, one SELECT without CTEs, derived tables or set operators, or null where it needs none.
pub fn rewrite(arena: std.mem.Allocator, raw: []const u8, admit: sql.Admit) !?[]const u8 {
    const text = std.mem.trim(u8, raw, " \t\r\n;");
    if (std.ascii.findIgnoreCase(text, prefix) != null) return null;
    const at = cut(text) orelse return null;
    const tail_end = @min(at.order, at.limit);
    const group_end = @min(at.having, tail_end);
    const has_keys = at.group != text.len;

    // ROLLUP, CUBE and GROUPING SETS are read here as their keys; the inner query keeps them as written.
    var read_text = text;
    const keys_text = if (has_keys) std.mem.trim(u8, text[at.keys..group_end], " \t\r\n") else "";
    const plain_keys = grouping.keysOf(arena, keys_text) catch return null;
    if (plain_keys) |keys| read_text = try std.mem.concat(arena, u8, &.{
        text[0..at.keys], " ", try std.mem.join(arena, ", ", keys), " ", text[group_end..],
    });

    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    const read = (try sql.readSelect(arena, lp, read_text, admit)) orelse return null;
    const sel = &read.root.u.select;
    if (sel.with != null or sel.window_defs.count > 0) return null;
    const from = sel.from orelse return null;
    const join = from.*.kind != c.LP_FROM_TABLE;

    const n: usize = @intCast(sel.result_columns.count);
    const written = try grouping.split(arena, text[at.items..at.from]);
    if (written.len != n) return null;
    var s: State = .{ .arena = arena, .lp = lp };
    const items = try arena.alloc(Item, n);
    var aggregated = false;
    var windowed = false;
    for (items, written, 0..) |*item, item_text, i| {
        const rc = sel.result_columns.items[i] orelse return null;
        const expr = sql.selectExpr(sel.*, i) orelse return null;
        if (expr.kind == c.LP_EXPR_STAR) return null;
        const info = try sql.analyzeExpr(rc);
        if (info.has_subquery) return null;
        aggregated = aggregated or try holdsAggregate(expr);
        windowed = windowed or info.has_window;
        const alias = if (rc.*.kind == c.LP_RESULT_COLUMN) rc.*.u.result_column.alias else null;
        const spelled = try s.spell(expr);
        item.* = .{
            .text = std.mem.trim(u8, item_text, " \t\r\n"),
            .expr = expr,
            .spelled = spelled,
            .alias = if (alias) |a| try sql.aliasText(arena, std.mem.span(a)) else null,
            .name = undefined,
        };
        item.name = item.alias orelse
            if (expr.kind == c.LP_EXPR_COLUMN_REF) std.mem.span(expr.u.column_ref.column) else spelled;
    }
    const having: ?*c.LpNode = if (at.having != text.len) sel.having else null;
    if (having) |h| aggregated = aggregated or try holdsAggregate(h);
    if (!has_keys and !aggregated and !join) return null;
    const rows_of_join = join and !has_keys and !aggregated;
    // A window reads the join's rows by their own names, which rows run as groups do not keep.
    if (rows_of_join and windowed) return null;

    // The keys: a position or an alias stands for its item.
    var terms: std.ArrayList(*c.LpNode) = .empty;
    const keyed = try arena.alloc(?usize, @intCast(sel.group_by.count));
    for (keyed, 0..) |*k, g| {
        var node: *c.LpNode = sel.group_by.items[g] orelse return null;
        k.* = null;
        if (node.kind == c.LP_EXPR_LITERAL_INT) {
            const pos = std.fmt.parseInt(usize, std.mem.span(node.u.literal.value), 10) catch return null;
            if (pos < 1 or pos > n) return null;
            k.* = pos - 1;
            node = items[pos - 1].expr;
        } else if (node.kind == c.LP_EXPR_COLUMN_REF and node.u.column_ref.table == null) {
            const name = std.mem.span(node.u.column_ref.column);
            // The engine takes the column of that name where there is one, and the alias's item where not.
            for (items, 0..) |item, i| if (item.alias != null and std.ascii.eqlIgnoreCase(item.alias.?, name) and
                !try reads(item.expr, name))
            {
                k.* = i;
                try terms.append(arena, node);
            };
        }
        try terms.append(arena, if (k.*) |i| items[i].expr else node);
    }
    s.terms = terms.items;
    s.term_names = try arena.alloc(?[]const u8, terms.items.len);
    @memset(s.term_names, null);

    // Each item is the inner query's own where the engine takes it as it is, else the outer query computes it.
    var computed = false;
    var inner: std.ArrayList([]const u8) = .empty;
    const position = try arena.alloc(usize, n);
    for (items, 0..) |*item, i| {
        const info = try sql.analyzeExpr(item.expr);
        // A window item is named by its alias alone: without one the query is refused as written.
        if (info.has_window and item.alias == null) return null;
        const constant = !info.has_agg and !info.has_bare_col and !info.has_window;
        const is_key = for (keyed) |k| {
            if (k == i) break true;
        } else try s.term(item.expr) != null;
        const own = is_key or (!info.has_window and (item.expr.kind == c.LP_EXPR_COLUMN_REF or
            (rows_of_join and !constant) or isGrouping(item.expr) or
            (info.has_agg and !info.has_bare_col and sql.aggregatesOnly(arena, lp, item.expr))));
        if (!own) {
            if (isCondition(item.expr)) return null;
            // The window split computes its own calls: one alone needs no rewrite.
            computed = computed or !info.has_window;
            continue;
        }
        item.inner = item.alias orelse try std.fmt.allocPrint(arena, prefix ++ "i{d}", .{i});
        position[i] = inner.items.len + 1;
        try inner.append(arena, if (item.alias != null) item.text else try std.fmt.allocPrint(arena, "{s} AS {s}", .{ item.text, item.inner.? }));
    }

    const move_having = if (having) |h| try havingNeedsOuter(&s, items, h, 0) else false;
    if (!computed and !move_having) return null;
    if (rows_of_join and (inner.items.len == 0 or having != null)) return null;

    var outer: std.ArrayList(u8) = .empty;
    try outer.appendSlice(arena, if (at.distinct) "SELECT DISTINCT " else "SELECT ");
    for (items, 0..) |*item, i| {
        if (i != 0) try outer.appendSlice(arena, ", ");
        const name = try quoted(arena, item.name);
        if (item.inner) |column| {
            try outer.print(arena, "{s} AS {s}", .{ try quoted(arena, column), name });
            continue;
        }
        s.replaced = false;
        try s.lift(item.expr);
        if (try leftover(item.expr, null)) |column| return refuse(&s, items, column, item.spelled);
        if (!s.replaced and item.alias != null) {
            try outer.appendSlice(arena, item.text);
        } else try outer.print(arena, "{s} AS {s}", .{ if (s.replaced) try s.spell(item.expr) else item.text, name });
    }

    var where: []const u8 = "";
    if (move_having) {
        const h = having.?;
        const spelled = try s.spell(h);
        s.having_items = items;
        defer s.having_items = null;
        try s.lift(h);
        if (try leftover(h, items)) |column| {
            if (has_keys and setops.eql(keys_text, "all")) return null;
            return refuse(&s, items, column, spelled);
        }
        where = try std.fmt.allocPrint(arena, " WHERE {s}", .{try s.spell(h)});
    }

    // ORDER BY goes to the inner query, and LIMIT with it, where every term is a column there, so its top-N cuts the
    // groups before the outer query computes anything. DISTINCT, a moved HAVING and a window read all of them.
    var order: std.ArrayList(u8) = .empty;
    var inner_order: std.ArrayList(u8) = .empty;
    var sink = !at.distinct and !move_having and !windowed;
    if (at.order != text.len) {
        const start = setops.nextWord(text, at.order + "order".len).end;
        const terms_text = try grouping.split(arena, text[start..if (at.limit > at.order) at.limit else text.len]);
        if (terms_text.len != @as(usize, @intCast(sel.order_by.count))) return null;
        for (terms_text, 0..) |term_text, i| {
            const node: *c.LpNode = (sel.order_by.items[i] orelse return null).*.u.order_term.expr orelse return null;
            const written_term = std.mem.trim(u8, term_text, " \t\r\n");
            const parts = direction(written_term);
            var column: ?[]const u8 = null;
            var out = written_term;
            if (node.kind == c.LP_EXPR_LITERAL_INT) {
                const pos = std.fmt.parseInt(usize, std.mem.span(node.u.literal.value), 10) catch return null;
                if (pos >= 1 and pos <= n) column = items[pos - 1].inner;
            } else if (named(items, node)) |item| {
                column = item.inner;
            } else {
                const spelled = try s.spell(node);
                const same = for (items) |item| {
                    if (std.ascii.eqlIgnoreCase(item.spelled, spelled)) break item;
                } else null;
                if (same) |item| {
                    column = item.inner;
                    out = try std.fmt.allocPrint(arena, "{s}{s}", .{ try quoted(arena, item.name), parts.suffix });
                } else {
                    try s.lift(node);
                    if (try leftover(node, null)) |left| return refuse(&s, items, left, spelled);
                    if (node.kind == c.LP_EXPR_COLUMN_REF) column = std.mem.span(node.u.column_ref.column);
                    out = try std.fmt.allocPrint(arena, "{s}{s}", .{ try s.spell(node), parts.suffix });
                }
            }
            const separator = if (i == 0) " ORDER BY " else ", ";
            try order.print(arena, "{s}{s}", .{ separator, out });
            if (column) |called| {
                try inner_order.print(arena, "{s}{s}{s}", .{ separator, try quoted(arena, called), parts.suffix });
            } else sink = false;
        }
    }
    var tail: []const u8 = if (at.limit != text.len) text[at.limit..if (at.order > at.limit) at.order else text.len] else "";
    if (sink) {
        if (tail.len != 0) try inner_order.print(arena, " {s}", .{tail});
        order.clearRetainingCapacity();
        tail = "";
    } else inner_order.clearRetainingCapacity();

    for (s.term_names, s.terms) |name, term| if (name) |called|
        try inner.append(arena, try std.fmt.allocPrint(arena, "{s} AS {s}", .{ try s.spell(term), called }));
    for (s.aggregates.items) |a| try inner.append(arena, try std.fmt.allocPrint(arena, "{s} AS {s}", .{ a.text, a.name }));
    // Nothing the outer query reads: the groups still have to be counted out, one row each.
    if (inner.items.len == 0) {
        if (s.terms.len == 0) return null;
        try inner.append(arena, try std.fmt.allocPrint(arena, "{s} AS " ++ prefix ++ "k0", .{try s.spell(s.terms[0])}));
    }

    var group: []const u8 = "";
    if (has_keys) {
        const keys = try grouping.split(arena, keys_text);
        const moved = try arena.dupe([]const u8, keys);
        if (plain_keys == null) for (moved, 0..) |*key, g| {
            if (g < keyed.len and sel.group_by.items[g].?.*.kind == c.LP_EXPR_LITERAL_INT) {
                const i = keyed[g].?;
                if (items[i].inner == null) return null;
                key.* = try std.fmt.allocPrint(arena, "{d}", .{position[i]});
            }
        };
        group = try std.fmt.allocPrint(arena, " GROUP BY {s}", .{try std.mem.join(arena, ",", moved)});
    }
    const staged = try std.fmt.allocPrint(arena, "{s} FROM (SELECT {s} {s}{s}{s}{s}) AS " ++ prefix ++ "g{s}{s} {s}", .{
        outer.items,
        try std.mem.join(arena, ", ", inner.items),
        std.mem.trim(u8, text[at.from..@min(at.group, group_end)], " \t\r\n"),
        group,
        if (move_having or at.having == text.len) "" else try std.fmt.allocPrint(arena, " {s}", .{std.mem.trim(u8, text[at.having..tail_end], " \t\r\n")}),
        inner_order.items,
        where,
        order.items,
        tail,
    });
    return try unnest.restoreMarkers(arena, staged, read.markers);
}

/// The output column an ORDER BY term names, where it is a bare name of one.
fn named(items: []const Item, node: *const c.LpNode) ?Item {
    if (!sql.mayBeAlias(node)) return null;
    const name = std.mem.span(node.u.column_ref.column orelse return null);
    for (items) |item| if (std.ascii.eqlIgnoreCase(item.name, name)) return item;
    return null;
}

/// A column left over: one that no key spells is neither grouped nor aggregated, and is refused by name. One a key
/// or an alias does spell another way is the parser's to judge.
fn refuse(s: *State, items: []const Item, column: *c.LpNode, within: []const u8) !?[]const u8 {
    const name = std.mem.span(column.u.column_ref.column);
    for (items) |item| if (item.alias != null and std.ascii.eqlIgnoreCase(item.alias.?, name)) return null;
    for (s.terms) |term| if (term.kind == c.LP_EXPR_COLUMN_REF and
        std.ascii.eqlIgnoreCase(std.mem.span(term.u.column_ref.column), name)) return null;
    sql.diagnosticPrint("sql: column '{s}' must be in the GROUP BY list or aggregated (in {s})\n", .{ try s.spell(column), within });
    return error.ColumnMustBeGrouped;
}

fn expectRewrite(arena: std.mem.Allocator, query: []const u8) ![]const u8 {
    return (try rewrite(arena, query, .{})) orelse error.TestExpectedRewrite;
}

test "grouped items: only a query the engine would refuse is rewritten" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    for ([_][]const u8{
        "SELECT g, count(*) AS n FROM t GROUP BY g",
        "SELECT g, sum(n) * 2 AS s FROM t GROUP BY g ORDER BY s",
        "SELECT a + 1 FROM t",
        "SELECT count(*) FROM t",
        "SELECT g, rank() OVER (ORDER BY sum(n)) FROM t GROUP BY g",
        // A window groups nothing: an expression beside one is the window query's own.
        "SELECT a + 1 AS e, sum(a) OVER (ORDER BY a) AS s FROM t",
        "SELECT 'x' AS k, a + 1 AS e, count(*) OVER (PARTITION BY a) AS c FROM t",
        "SELECT a + 1 AS e FROM t ORDER BY sum(a) OVER (ORDER BY a)",
        "SELECT g, 'x' AS k, sum(count(*)) OVER () FROM t GROUP BY g",
        "SELECT g, a > 1, count(*) FROM t GROUP BY g, a",
        "SELECT g, 'x' FROM t GROUP BY g UNION ALL SELECT 'a', 'b'",
        "SELECT *, 1 FROM t GROUP BY g",
        "SELECT g, (SELECT 1), count(*) FROM t GROUP BY g",
    }) |query| try std.testing.expectEqual(null, try rewrite(arena.allocator(), query, .{}));
}

test "grouped items: a column neither grouped nor aggregated is refused" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const saved = sql.diagnostic_fn;
    sql.diagnostic_fn = sql.muteDiagnostics;
    defer sql.diagnostic_fn = saved;
    for ([_][]const u8{
        "SELECT n + 1, count(*) FROM t GROUP BY g",
        "SELECT g || n, count(*) FROM t GROUP BY g",
        "SELECT upper(g), count(*) FROM t",
        "SELECT CASE WHEN g = 'a' THEN n END, count(*) FROM t GROUP BY g",
        "SELECT substr(g, 1, 2), count(*) FROM t GROUP BY substr(g, 1, 1)",
        "SELECT upper(g) FROM t GROUP BY g HAVING n * 2 > 1",
        "SELECT upper(g) FROM t GROUP BY g ORDER BY n",
        "SELECT g, a + n, rank() OVER (ORDER BY a) AS r FROM t GROUP BY g, a",
    }) |query| try std.testing.expectError(error.ColumnMustBeGrouped, rewrite(arena.allocator(), query, .{}));
}

test "grouped items: ORDER BY and LIMIT go with the groups when every term is a column there" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const close = ") AS " ++ prefix ++ "g";
    const sunk = try expectRewrite(arena.allocator(), "SELECT g, 'x' AS k, count(*) AS c FROM t GROUP BY g ORDER BY c DESC NULLS LAST, g LIMIT 10 OFFSET 2");
    const end = std.mem.indexOf(u8, sunk, close).?;
    try std.testing.expect(std.mem.indexOf(u8, sunk[0..end], "NULLS LAST") != null);
    try std.testing.expect(std.mem.indexOf(u8, sunk[0..end], "LIMIT 10 OFFSET 2") != null);
    try std.testing.expect(std.mem.indexOf(u8, sunk[end..], "ORDER BY") == null);
    for ([_][]const u8{
        "SELECT g, upper(g) AS u FROM t GROUP BY g ORDER BY u LIMIT 3",
        "SELECT DISTINCT 'x', g FROM t GROUP BY g LIMIT 3",
        "SELECT g, upper(g) FROM t GROUP BY g HAVING upper(g) = 'A' LIMIT 3",
    }) |query| {
        const kept = try expectRewrite(arena.allocator(), query);
        const after = kept[std.mem.indexOf(u8, kept, close).?..];
        try std.testing.expect(std.mem.indexOf(u8, after, "LIMIT 3") != null);
    }
}

test "grouped items: a bare NULL item is read from the text" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const got = bareNulls(arena.allocator(), "SELECT NULL, NULL AS n, NULL + 1, 'null' FROM t", 4).?;
    try std.testing.expectEqualSlices(bool, &.{ true, true, false, false }, got);
}

test "grouped items: HAVING expressions outside HavingBuilder move to outer WHERE, native ones stay" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{
        "SELECT g, count(*) AS c FROM t GROUP BY g HAVING count(*) > 20000",
        "SELECT g, sum(n) AS s FROM t GROUP BY g HAVING sum(n) / count(*) BETWEEN -1 AND 1",
        "SELECT g, sum(n) AS s FROM t GROUP BY g HAVING s > 10",
        "SELECT g, count(*) AS c FROM t GROUP BY g HAVING 1 IN (2, 3)",
        "SELECT g, count(*) AS c FROM t GROUP BY g HAVING 9 IS NULL",
    }) |q| try std.testing.expectEqual(null, try rewrite(a, q, .{}));

    const mod_in = try expectRewrite(a, "SELECT s, sum(id) AS sm FROM t GROUP BY s HAVING sum(id) % 7 IN (1, 2, 3)");
    try std.testing.expect(std.mem.indexOf(u8, mod_in, "WHERE __zpq_a0 % 7 IN (1, 2, 3)") != null);
    const alias_mod = try expectRewrite(a, "SELECT s, sum(id) AS sm FROM t GROUP BY s HAVING sm % 7 IN (1, 2, 3)");
    try std.testing.expect(std.mem.indexOf(u8, alias_mod, "WHERE \"sm\" % 7 IN (1, 2, 3)") != null);
    const ilike = try expectRewrite(a, "SELECT s, count(*) AS c FROM t GROUP BY s HAVING lower(s) ILIKE 'al%'");
    try std.testing.expect(std.mem.indexOf(u8, ilike, "ILIKE 'al%'") != null);
    const like_key = try expectRewrite(a, "SELECT s, count(*) AS c FROM t GROUP BY s HAVING s LIKE 'al%'");
    try std.testing.expect(std.mem.indexOf(u8, like_key, "WHERE __zpq_k0 LIKE 'al%'") != null);
    const scalar = try expectRewrite(a, "SELECT 1 AS one FROM t HAVING sum(id) % 7 = 0");
    try std.testing.expect(std.mem.indexOf(u8, scalar, "WHERE __zpq_a0 % 7 = 0") != null);
}
