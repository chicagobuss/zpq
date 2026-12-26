//! What a column without an alias is called. Programs read answers by these names, so they stay what they have been:
//!
//! - For plain rows it is what DuckDB prints, `(n + 1)` (`core/expr/sql_names.zig`). Not every expression has such a name.
//! - Where rows are grouped or aggregated it is the text of the expression, `n + 1`, without the names of the tables:
//!   `sum(f.price)` is `sum(price)`.
//! - `sum(price)` alone is `sum` if nothing is grouped, no other column would be called so, and nothing is computed from
//!   the aggregates but arithmetic. Beside `upper(min(name))` or a constant it is `sum(price)`.
//! - In a join the names of the tables stay where something else than that is computed after the groups, or a constant
//!   stands beside its rows. They also stay where two columns would be called the same without them.

const std = @import("std");
const lp = @import("liteparser_c");
const bind = @import("bind.zig");
const tree = @import("tree.zig");

const Node = tree.Node;
const Walk = tree.Walk;
const walk = tree.walk;

/// What a SELECT says about its rows, as it is written.
pub const Select = struct {
    arena: std.mem.Allocator,
    memory: tree.Memory,
    /// The columns of the tables in FROM.
    columns: []const bind.Name,
    keys: []const *Node,
    /// GROUP BY ALL: each item with a column and no aggregate is a key.
    all_keys: bool,
    having: ?*Node,
    distinct: bool,
    joined: bool,

    pub const Item = struct { node: *Node, alias: ?[]const u8 };
};

pub const Names = struct {
    /// Each item as text, or null if they are called what DuckDB prints.
    texts: ?[]const []const u8,
    /// Whether an aggregate that is a whole item goes by its function alone.
    short: bool = false,
};

pub fn names(s: Select, items: []const Select.Item) !Names {
    const parts = try s.arena.alloc(Parts, items.len);
    var aggregated = false;
    var windowed = false;
    var constant = false;
    for (items, parts) |item, *part| {
        part.* = try .of(item.node);
        aggregated = aggregated or part.aggregate;
        windowed = windowed or part.window;
        constant = constant or part.isConstant();
    }
    if (s.having) |having| aggregated = aggregated or (try Parts.of(having)).aggregate;
    const grouped = s.keys.len > 0 or s.all_keys;
    const rows = !aggregated and !grouped;
    if (rows and !s.distinct and !(s.joined and constant and !windowed)) return .{ .texts = null };

    const short = try s.arena.alloc([]const u8, items.len);
    const long = try s.arena.alloc([]const u8, items.len);
    for (items, short, long) |item, *less, *all| {
        all.* = try tree.text(s.memory, try plain(s, item.node, .tables));
        less.* = try tree.text(s.memory, try plain(s, item.node, .no_tables));
    }
    var keyed = s.keys.len > 0;
    var computed = false;
    for (items, parts, 0..) |item, part, at| {
        const key = if (s.all_keys) part.column and !part.aggregate and !part.window else try isKey(s, item, at);
        keyed = keyed or key;
        const known = key or if (rows) !part.isConstant() else item.node.kind == lp.LP_EXPR_COLUMN_REF or
            isCall(item.node, "grouping") or (part.aggregate and try isArithmetic(item.node));
        computed = computed or !(known or part.window);
    }
    if (!rows and !computed) if (s.having) |having| {
        computed = try computes(s, having);
    };
    if (s.joined) {
        if (computed) return .{ .texts = long };
        const same = try s.arena.alloc(bool, items.len);
        for (short, same, 0..) |text, *is, i| is.* = for (items, short, 0..) |other, its, j| {
            if (i != j and std.ascii.eqlIgnoreCase(text, other.alias orelse its)) break true;
        } else false;
        for (short, long, same) |*text, all, is| if (is) {
            text.* = all;
        };
    }
    return .{ .texts = short, .short = !keyed and !computed };
}

/// What there is in an expression. The inside of a subquery and of an aggregate doesn't count.
const Parts = struct {
    aggregate: bool = false,
    window: bool = false,
    column: bool = false,

    fn of(node: *Node) !Parts {
        var parts: Parts = .{};
        try walk(node, &parts);
        return parts;
    }

    pub fn enter(p: *Parts, node: *Node) !Walk {
        switch (node.kind) {
            lp.LP_STMT_SELECT, lp.LP_COMPOUND_SELECT => return .skip,
            lp.LP_EXPR_COLUMN_REF, lp.LP_EXPR_STAR => p.column = true,
            lp.LP_EXPR_FUNCTION => if (node.u.function.over != null) {
                p.window = true;
                return .skip;
            } else if (bind.isAggregate(node)) {
                p.aggregate = true;
                return .skip;
            },
            else => {},
        }
        return .children;
    }

    fn isConstant(p: Parts) bool {
        return !p.aggregate and !p.window and !p.column;
    }
};

fn isCall(node: *const Node, name: []const u8) bool {
    return node.kind == lp.LP_EXPR_FUNCTION and std.ascii.eqlIgnoreCase(std.mem.span(node.u.function.name), name);
}

/// Whether it takes nothing but aggregates and numbers to `+ - * /`, `round`, `abs` and `nullif`.
fn isArithmetic(root: *Node) !bool {
    const Look = struct {
        only: bool = true,
        pub fn enter(l: *@This(), node: *Node) !Walk {
            const goes_on = switch (node.kind) {
                lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_LITERAL_FLOAT => true,
                lp.LP_EXPR_SUBQUERY => return .skip, // a number by then
                lp.LP_EXPR_UNARY_OP => node.u.unary.op == lp.LP_UOP_MINUS or node.u.unary.op == lp.LP_UOP_PLUS,
                lp.LP_EXPR_BINARY_OP => switch (node.u.binary.op) {
                    lp.LP_OP_ADD, lp.LP_OP_SUB, lp.LP_OP_MUL, lp.LP_OP_DIV => true,
                    else => false,
                },
                lp.LP_EXPR_FUNCTION => if (bind.isAggregate(node) and node.u.function.over == null)
                    return .skip
                else
                    isCall(node, "round") or isCall(node, "abs") or isCall(node, "nullif"),
                else => false,
            };
            if (goes_on) return .children;
            l.only = false;
            return .stop;
        }
    };
    var look: Look = .{};
    try walk(root, &look);
    return look.only;
}

/// Whether a key is the item at `at`, by its place, its alias or its expression.
fn isKey(s: Select, item: Select.Item, at: usize) !bool {
    for (s.keys) |key| {
        if (key.kind == lp.LP_EXPR_LITERAL_INT) {
            const place = std.fmt.parseInt(usize, std.mem.span(key.u.literal.value), 10) catch continue;
            if (place == at + 1) return true;
        } else if (try alike(s, key, item.node)) {
            return true;
        } else if (item.alias) |alias| {
            if (key.kind == lp.LP_EXPR_COLUMN_REF and key.u.column_ref.table == null and
                std.ascii.eqlIgnoreCase(std.mem.span(key.u.column_ref.column), alias)) return true;
        }
    }
    return false;
}

/// Whether HAVING computes more than arithmetic with aggregates before it compares.
fn computes(s: Select, having: *Node) !bool {
    const Look = struct {
        s: Select,
        found: bool = false,
        pub fn enter(l: *@This(), node: *Node) !Walk {
            switch (node.kind) {
                lp.LP_EXPR_BINARY_OP => switch (node.u.binary.op) {
                    lp.LP_OP_AND, lp.LP_OP_OR, lp.LP_OP_EQ, lp.LP_OP_NE, lp.LP_OP_LT => return .children,
                    lp.LP_OP_LE, lp.LP_OP_GT, lp.LP_OP_GE, lp.LP_OP_IS, lp.LP_OP_ISNOT => return .children,
                    else => {},
                },
                lp.LP_EXPR_UNARY_OP => if (node.u.unary.op == lp.LP_UOP_NOT) return .children,
                lp.LP_EXPR_BETWEEN, lp.LP_EXPR_IN => return .children,
                lp.LP_EXPR_COLUMN_REF, lp.LP_EXPR_SUBQUERY, lp.LP_EXPR_EXISTS => return .skip,
                else => {},
            }
            const parts: Parts = try .of(node);
            if (parts.isConstant() or (!parts.column and try isArithmetic(node))) return .skip;
            for (l.s.keys) |key| if (try alike(l.s, key, node)) return .skip;
            l.found = true;
            return .stop;
        }
    };
    var look: Look = .{ .s = s };
    try walk(having, &look);
    return look.found;
}

/// Whether two expressions mean the same, whichever of them names its tables.
fn alike(s: Select, x: *const Node, y: *const Node) !bool {
    const one = try tree.sense(s.memory, try plain(s, x, .no_tables));
    return std.mem.eql(u8, one, try tree.sense(s.memory, try plain(s, y, .no_tables)));
}

/// `node` without the frame that the parser gives every window that was written without one, and if asked without the
/// names of the tables. A name in front of the dot that is a group of the file's columns stays.
fn plain(s: Select, node: *const Node, with: enum { tables, no_tables }) !*Node {
    const Drop = struct {
        columns: ?[]const bind.Name,
        pub fn enter(d: *@This(), one: *Node) !Walk {
            if (one.kind == lp.LP_WINDOW_DEF and isUsual(one.u.window_def.frame)) one.u.window_def.frame = null;
            if (one.kind != lp.LP_EXPR_COLUMN_REF) return .children;
            const ref = &one.u.column_ref;
            if (ref.table == null or ref.schema != null) return .skip;
            for (d.columns orelse return .skip) |name| {
                if (name.there or name.path.len > 0) continue;
                if (!std.ascii.eqlIgnoreCase(name.table, std.mem.span(ref.table))) continue;
                if (!std.ascii.eqlIgnoreCase(name.column, std.mem.span(ref.column))) continue;
                ref.table = null;
                ref.quoted &= ~@as(@TypeOf(ref.quoted), lp.LP_QUOTED_TABLE);
                break;
            }
            return .skip;
        }

        fn isUsual(frame: ?*Node) bool {
            const f = (frame orelse return false).u.window_frame;
            return f.type == lp.LP_FRAME_RANGE and f.exclude == lp.LP_EXCLUDE_NONE and
                f.start != null and f.start.*.u.frame_bound.type == lp.LP_BOUND_UNBOUNDED_PRECEDING and
                f.end != null and f.end.*.u.frame_bound.type == lp.LP_BOUND_CURRENT_ROW;
        }
    };
    const copy = try tree.clone(s.memory, node);
    var drop: Drop = .{ .columns = if (with == .no_tables) s.columns else null };
    try walk(copy, &drop);
    return copy;
}
