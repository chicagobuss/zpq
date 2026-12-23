//! By what a statement can be told from others before anything is known of its tables: the names of functions and of
//! files, and the kinds of statements, joins and set operations in its text. `frontend/route.zig` asks for the forms
//! whose statements today's engine keeps.
//!
//! What takes the type of a column or an expression to find out is no form. Types can depend on what the files hold,
//! and that must not choose the engine.

const std = @import("std");
const lp = @import("liteparser_c");
const tree = @import("tree.zig");
const bind = @import("bind.zig");
const admission = @import("admit.zig");
const flags = @import("flags.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Node = tree.Node;

/// What is asked, as text or as flags, and how large a text may be.
pub const Statement = struct {
    query: union(enum) { sql: []const u8, flags: flags.FlagQuery },
    admit: ?admission.Admit = .{},
    /// Whether the inputs are CSV, for whoever says so. Otherwise it goes by their names.
    csv: ?bool = null,

    fn readsCsv(statement: Statement, path: []const u8) bool {
        if (statement.csv) |said| return said;
        for ([_][]const u8{ ".csv", ".tsv", ".txt" }) |end| if (std.ascii.endsWithIgnoreCase(path, end)) return true;
        return false;
    }
};

pub const Form = union(enum) {
    /// A call of the function with this name, wherever it stands.
    function: []const u8,
    update,
    /// UNION, INTERSECT or EXCEPT. UNION ALL is none of them.
    set_operation,
    /// CROSS, NATURAL or FULL.
    join_kind,
    /// `a LEFT JOIN (b JOIN c ON ...) ON ...`
    join_in_parentheses,
    /// A subquery with a column whose table, by the name before the dot, is none of the subquery's own.
    outer_table,
    /// An input that is CSV, or is called like one.
    csv_input,

    pub fn name(form: Form) []const u8 {
        return switch (form) {
            .function => |called| called,
            .update => "UPDATE",
            .set_operation => "A set operation other than UNION ALL",
            .join_kind => "A join other than INNER, LEFT and RIGHT",
            .join_in_parentheses => "A join in parentheses",
            .outer_table => "A subquery with a column of a table outside it",
            .csv_input => "CSV input",
        };
    }

    /// Whether it can be recognized, and the new engine still lacks it as far as that is known here.
    pub fn missing(form: Form) bool {
        return form != .function or bind.lacksFunction(form.function) or grouping.has(form.function);
    }

    fn is(form: Form, arena: std.mem.Allocator, statement: Statement, node: *Node) !bool {
        return switch (form) {
            .function => |called| node.kind == lp.LP_EXPR_FUNCTION and
                std.ascii.eqlIgnoreCase(called, std.mem.span(node.u.function.name)),
            .update => node.kind == lp.LP_STMT_UPDATE,
            .set_operation => node.kind == lp.LP_COMPOUND_SELECT and node.u.compound.op != lp.LP_COMPOUND_UNION_ALL,
            .join_kind => node.kind == lp.LP_JOIN_CLAUSE and
                node.u.join.join_type & (lp.LP_JOIN_CROSS | lp.LP_JOIN_NATURAL | lp.LP_JOIN_FULL) != 0,
            .join_in_parentheses => node.kind == lp.LP_FROM_SUBQUERY and
                node.u.from_subquery.select.*.kind == lp.LP_JOIN_CLAUSE,
            .outer_table => switch (node.kind) {
                lp.LP_EXPR_SUBQUERY, lp.LP_EXPR_EXISTS => namesOther(arena, node),
                lp.LP_EXPR_IN => node.u.in.select != null and try namesOther(arena, node.u.in.select),
                else => false,
            },
            .csv_input => node.kind == lp.LP_FROM_TABLE and switch (statement.query) {
                .sql => statement.readsCsv(std.mem.span(node.u.from_table.name)),
                // The one table stands for all inputs.
                .flags => |asked| for (asked.inputs) |path| {
                    if (statement.readsCsv(path)) break true;
                } else false,
            },
        };
    }
};

/// What is written like a call and is no function to the binder.
const grouping = std.StaticStringMapWithEql(void, std.static_string_map.eqlAsciiIgnoreCase)
    .initComptime(.{ .{"rollup"}, .{"cube"}, .{"grouping"}, .{"grouping_id"}, .{"columns"} });

/// The first form of `wanted` in a statement, null if it has none. Text that nobody uses counts too, such as a CTE that
/// is never read. What is no statement, or is refused by admission, ends here whatever engine it is for.
pub fn first(gpa: std.mem.Allocator, statement: Statement, wanted: []const Form, diag: ?*Diag) !?Form {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const memory = lp.arena_create(16 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(memory);
    const root = switch (statement.query) {
        .sql => |sql| try admission.parseOne(arena.allocator(), memory, sql, statement.admit),
        .flags => |asked| (try flags.build(arena.allocator(), memory, asked, diag)).node,
    };
    var look: struct {
        arena: std.mem.Allocator,
        statement: Statement,
        wanted: []const Form,
        found: ?Form = null,

        pub fn enter(l: *@This(), node: *Node) !tree.Walk {
            for (l.wanted) |form| if (try form.is(l.arena, l.statement, node)) {
                l.found = form;
                return .stop;
            };
            return .children;
        }
    } = .{ .arena = arena.allocator(), .statement = statement, .wanted = wanted };
    try tree.walk(root, &look);
    return look.found;
}

/// Whether a column in `subquery` has a name before its dot that no table in there goes by. That can also be a group of
/// a table inside, as in `SELECT g.x FROM t`: then today's engine gets a statement that the new one could run too.
fn namesOther(arena: std.mem.Allocator, subquery: *Node) !bool {
    var names: struct {
        arena: std.mem.Allocator,
        tables: std.ArrayList([]const u8) = .empty,
        used: std.ArrayList([]const u8) = .empty,

        pub fn enter(n: *@This(), node: *Node) !tree.Walk {
            switch (node.kind) {
                lp.LP_FROM_TABLE => {
                    const from = node.u.from_table;
                    const called = if (from.alias) |alias| std.mem.span(alias) else std.fs.path.stem(std.mem.span(from.name));
                    try n.tables.append(n.arena, called);
                },
                lp.LP_FROM_SUBQUERY => if (node.u.from_subquery.alias) |alias|
                    try n.tables.append(n.arena, try tree.unquoted(n.arena, alias)),
                lp.LP_EXPR_COLUMN_REF => if (node.u.column_ref.table) |table|
                    try n.used.append(n.arena, std.mem.span(table)),
                else => {},
            }
            return .children;
        }
    } = .{ .arena = arena };
    try tree.walk(subquery, &names);
    for (names.used.items) |used| {
        for (names.tables.items) |table| {
            if (std.ascii.eqlIgnoreCase(used, table)) break;
        } else return true;
    }
    return false;
}
