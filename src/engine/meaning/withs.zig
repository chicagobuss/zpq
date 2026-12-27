//! How often a query reads each table of a WITH: it reads those it names, and those that one of these names. Nobody
//! looks at the others, so nothing in them can be wrong, and their files aren't opened.

const std = @import("std");
const lp = @import("liteparser_c");
const tree = @import("tree.zig");

const Node = tree.Node;
const Walk = tree.Walk;

/// For each table of the WITH that stands before `select` in how many places it is read.
pub fn read(arena: std.mem.Allocator, select: *Node) ![]const u32 {
    const outside: Reader = .{ .arena = arena };
    return outside.query(select, withOf(select).?);
}

/// The parser hangs a WITH before several SELECTs on the first of them.
fn withOf(select: *Node) ?*Node {
    var first = select;
    while (first.kind == lp.LP_COMPOUND_SELECT) first = first.u.compound.left;
    return if (first.kind == lp.LP_STMT_SELECT and first.u.select.with != null) first.u.select.with else null;
}

/// The tables that a name can mean. An inner one hides one of the same name in `around`.
const Scope = struct { tables: []const *Node, times: []u32, around: ?*const Scope };

const Reader = struct {
    arena: std.mem.Allocator,
    /// The WITH whose tables `scope` has.
    with: ?*Node = null,
    scope: ?*const Scope = null,

    fn query(r: *const Reader, node: *Node, with: *Node) ![]const u32 {
        const tables = tree.list(with.u.with.ctes);
        const times = try r.arena.alloc(u32, tables.len);
        @memset(times, 0);
        const scope: Scope = .{ .tables = tables, .times = times, .around = r.scope };
        var inside: Reader = .{ .arena = r.arena, .with = with, .scope = &scope };
        try tree.walk(node, &inside);
        return times;
    }

    pub fn enter(r: *Reader, node: *Node) anyerror!Walk {
        switch (node.kind) {
            lp.LP_WITH => return .skip,
            lp.LP_STMT_SELECT, lp.LP_COMPOUND_SELECT => if (withOf(node)) |with| if (with != r.with) {
                _ = try r.query(node, with);
                return .skip;
            },
            lp.LP_FROM_TABLE => {
                const from = node.u.from_table;
                if (from.single_quoted == 0) try r.table(std.mem.span(from.name)); // else it is always a file
            },
            else => {},
        }
        return .children;
    }

    /// A table of a WITH sees only those before it.
    fn table(r: *const Reader, name: []const u8) !void {
        var scope = r.scope;
        while (scope) |one| : (scope = one.around) {
            var at = one.tables.len;
            while (at > 0) {
                at -= 1;
                const cte = one.tables[at].u.cte;
                if (!std.ascii.eqlIgnoreCase(try tree.unquoted(r.arena, cte.name), name)) continue;
                one.times[at] += 1;
                if (one.times[at] > 1) return;
                const before: Scope = .{ .tables = one.tables[0..at], .times = one.times[0..at], .around = one.around };
                var inside: Reader = .{ .arena = r.arena, .scope = &before };
                return tree.walk(cte.select, &inside);
            }
        }
    }
};
