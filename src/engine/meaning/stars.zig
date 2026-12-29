//! The columns that a SELECT list doesn't name one by one: `*`, `t.*`, `* EXCLUDE (a, b)` and COLUMNS(...).

const std = @import("std");
const lp = @import("liteparser_c");
const regex = @import("../../core/expr/regex.zig");
const sql_names = @import("../../core/expr/sql_names.zig");
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");
const Name = @import("bind.zig").Name;

const Node = tree.Node;
const list = tree.list;

/// What one star stands for among `names`.
pub const Star = struct {
    origin: ?usize,
    omitted: []const bool,

    pub fn of(arena: std.mem.Allocator, node: *Node, names: []const Name, diag: ?*Diag) !Star {
        for (list(node.u.star.changes)) |change| return unsupported(diag, std.mem.span(change.u.function.name));
        const origin = if (node.u.star.table) |table| try Name.find(names, .table, std.mem.span(table), diag) orelse {
            try noTable(arena, diag, std.mem.span(table), names);
            return error.ColumnsNoMatch;
        } else null;
        const exclude = list(node.u.star.exclude);
        const omitted = try arena.alloc(bool, if (exclude.len == 0) 0 else names.len);
        @memset(omitted, false);
        for (exclude) |one| {
            const ref = one.u.column_ref;
            const wanted = std.mem.span(ref.column);
            const from = if (ref.table) |table| try Name.find(names, .table, std.mem.span(table), diag) else origin;
            for (tree.Spelling.in_order) |spelling| {
                var found = false;
                for (names, omitted) |name, *skip| {
                    if (name.there or !spelling.same(name.top(), wanted)) continue;
                    if (ref.table != null and from == null) continue;
                    if (origin != null and name.origin != origin or from != null and name.origin != from) continue;
                    if (origin == null and name.using_hidden and ref.table == null) continue;
                    skip.* = true;
                    found = true;
                }
                if (found) break;
            } else {
                Diag.refuse(diag, "a column in the EXCLUDE list is not found: {s}", .{wanted});
                return error.ColumnsExcludeMissing;
            }
            // A USING column belongs to both tables, even if they spell it differently.
            if (origin == null and ref.table != null) for (names) |name| {
                if (!name.there and name.using_hidden and tree.Spelling.any_case.same(name.top(), wanted))
                    return unsupported(diag, "EXCLUDE of one table's column that USING joins");
            };
        }
        return .{ .origin = origin, .omitted = omitted };
    }

    pub fn has(star: Star, name: Name, slot: usize) bool {
        if (name.there or star.omitted.len > 0 and star.omitted[slot]) return false;
        return if (star.origin) |id| name.origin == id else !name.using_hidden;
    }
};

/// A SELECT list in which each item with a COLUMNS(...) is there once for every column that it stands for, with that
/// column in its place, and called like the column unless the item has a name.
pub fn written(
    arena: std.mem.Allocator,
    memory: tree.Memory,
    items: []const *Node,
    names: []const Name,
    diag: ?*Diag,
) ![]const *Node {
    var out: tree.Nodes = .empty;
    for (items) |item| {
        const call = (if (item.kind == lp.LP_RESULT_COLUMN) try find(item, diag) else null) orelse {
            try out.append(arena, item);
            continue;
        };
        const before = out.items.len;
        var pick: Pick = try .of(arena, call, names, diag);
        var last: ?Name = null;
        for (names, 0..) |name, slot| {
            if (!try pick.has(name, slot)) continue;
            // A group stands in the list as a whole.
            if (last) |one| if (one.isIn(name, 1)) continue;
            last = name;
            const copy = try tree.clone(memory, item);
            const place = (try find(copy, diag)).?;
            // Don't introduce a table qualifier that would itself be ambiguous.
            const table = Name.find(names, .table, name.table, null) catch null;
            place.kind = lp.LP_EXPR_COLUMN_REF;
            place.u = .{ .column_ref = .{
                .schema = null,
                .table = if (table != null) (try arena.dupeSentinel(u8, name.table, 0)).ptr else null,
                .column = (try arena.dupeSentinel(u8, name.top(), 0)).ptr,
                .quoted = lp.LP_QUOTED_COLUMN,
            } };
            if (copy.u.result_column.alias == null)
                copy.u.result_column.alias = (try tree.quoted(arena, name.top())).ptr;
            try out.append(arena, copy);
        }
        if (out.items.len > before) continue;
        Diag.refuse(diag, "no column matches COLUMNS(...)", .{});
        return error.ColumnsNoMatch;
    }
    return out.items;
}

pub fn isColumns(node: *const Node) bool {
    return node.kind == lp.LP_EXPR_FUNCTION and std.ascii.eqlIgnoreCase(std.mem.span(node.u.function.name), "columns");
}

/// For a COLUMNS(...) where there can't be one, or with something else in it.
pub fn refused(diag: ?*Diag) error{ColumnsNotSupported} {
    Diag.refuse(diag, "COLUMNS(...) is supported in the items of a SELECT list, once in each, " ++
        "with a regular expression or * [EXCLUDE (...)]", .{});
    return error.ColumnsNotSupported;
}

/// The columns that one COLUMNS(...) means.
const Pick = union(enum) {
    star: Star,
    like: struct { pattern: regex.Match, scratch: regex.Scratch },

    fn of(arena: std.mem.Allocator, call: *Node, names: []const Name, diag: ?*Diag) !Pick {
        const args = list(call.u.function.args);
        if (tree.unread(call.u.function, &.{ "name", "args" }) != null or args.len != 1) return refused(diag);
        return switch (args[0].kind) {
            lp.LP_EXPR_STAR => if (args[0].u.star.changes.count > 0)
                refused(diag)
            else
                .{ .star = try .of(arena, args[0], names, diag) },
            lp.LP_EXPR_LITERAL_STRING => .{ .like = .{
                .pattern = try .compile(arena, std.mem.span(args[0].u.literal.value), ""),
                .scratch = .init(arena),
            } },
            else => refused(diag),
        };
    }

    fn has(pick: *Pick, name: Name, slot: usize) !bool {
        switch (pick.*) {
            .star => |star| return star.has(name, slot),
            .like => |*like| return !name.there and !name.using_hidden and
                try like.pattern.apply(&like.scratch, name.top()),
        }
    }
};

/// The COLUMNS(...) in `item`, of which there may be one. Those in a subquery belong to its own list.
fn find(item: *Node, diag: ?*Diag) !?*Node {
    var look: struct {
        found: ?*Node = null,
        more: bool = false,

        pub fn enter(l: *@This(), node: *Node) !tree.Walk {
            if (node.kind == lp.LP_STMT_SELECT or node.kind == lp.LP_COMPOUND_SELECT) return .skip;
            if (!isColumns(node)) return .children;
            if (l.found == null) l.found = node else l.more = true;
            return .children;
        }
    } = .{};
    try tree.walk(item, &look);
    return if (look.more) refused(diag) else look.found;
}

fn unsupported(diag: ?*Diag, what: []const u8) error{UnsupportedQuery} {
    Diag.set(diag, "", .{ .unsupported = .of(what) });
    return error.UnsupportedQuery;
}

fn noTable(arena: std.mem.Allocator, diag: ?*Diag, missing: []const u8, names: []const Name) error{OutOfMemory}!void {
    var miss: std.ArrayList(u8) = .empty;
    try sql_names.writeName(arena, &miss, missing);
    var seen: [16][]const u8 = undefined;
    var count: usize = 0;
    for (names) |name| {
        if (name.there or name.table.len == 0) continue;
        const dup = for (seen[0..count]) |one| {
            if (std.mem.eql(u8, one, name.table)) break true;
        } else false;
        if (!dup and count < seen.len) {
            seen[count] = name.table;
            count += 1;
        }
    }
    if (count == 0) {
        Diag.refuse(diag, "`{s}.*` names no column", .{miss.items});
        return;
    }
    if (count == 1) {
        var one: std.ArrayList(u8) = .empty;
        try sql_names.writeName(arena, &one, seen[0]);
        Diag.refuse(diag, "`{s}.*` names no column; the table with columns here is `{s}`", .{ miss.items, one.items });
        return;
    }
    var list_buf: std.ArrayList(u8) = .empty;
    for (seen[0..count], 0..) |one, i| {
        if (i > 0) try list_buf.appendSlice(arena, ", ");
        try list_buf.append(arena, '`');
        try sql_names.writeName(arena, &list_buf, one);
        try list_buf.append(arena, '`');
    }
    Diag.refuse(diag, "`{s}.*` names no column; the tables with columns here are {s}", .{ miss.items, list_buf.items });
}
