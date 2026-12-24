//! Which tables of a WITH a query reads: those it names, and those that one of these names. Nobody looks at the others,
//! so nothing in them can be wrong, and their files aren't opened.

const std = @import("std");
const lp = @import("liteparser_c");
const tree = @import("tree.zig");

const Node = tree.Node;
const Walk = tree.Walk;

/// For each table of the WITH that stands before `select` whether it is read.
pub fn read(arena: std.mem.Allocator, select: *Node) ![]const bool {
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
const Scope = struct { tables: []const *Node, is_read: []bool, around: ?*const Scope };

const Reader = struct {
    arena: std.mem.Allocator,
    /// The WITH whose tables `scope` has.
    with: ?*Node = null,
    scope: ?*const Scope = null,

    fn query(r: *const Reader, node: *Node, with: *Node) ![]const bool {
        const tables = tree.list(with.u.with.ctes);
        const is_read = try r.arena.alloc(bool, tables.len);
        @memset(is_read, false);
        const scope: Scope = .{ .tables = tables, .is_read = is_read, .around = r.scope };
        var inside: Reader = .{ .arena = r.arena, .with = with, .scope = &scope };
        try tree.walk(node, &inside);
        return is_read;
    }

    pub fn enter(r: *Reader, node: *Node) anyerror!Walk {
        switch (node.kind) {
            lp.LP_WITH => return .skip,
            lp.LP_STMT_SELECT, lp.LP_COMPOUND_SELECT => if (withOf(node)) |with| if (with != r.with) {
                _ = try r.query(node, with);
                return .skip;
            },
            lp.LP_FROM_TABLE => try r.table(std.mem.span(node.u.from_table.name)),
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
                if (one.is_read[at]) return;
                one.is_read[at] = true;
                const before: Scope = .{ .tables = one.tables[0..at], .is_read = one.is_read[0..at], .around = one.around };
                var inside: Reader = .{ .arena = r.arena, .scope = &before };
                return tree.walk(cte.select, &inside);
            }
        }
    }
};
