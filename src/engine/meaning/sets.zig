//! ROLLUP, CUBE and GROUPING SETS: which groupings a GROUP BY asks for, read off the parser's tree.
//!
//! What stands in a GROUP BY side by side multiplies, so `GROUP BY a, ROLLUP (b, c)` is (a, b, c), (a, b) and (a). They
//! can stand in each other too: `GROUPING SETS (ROLLUP (a, b), c)` has the sets of both.
const std = @import("std");
const lp = @import("liteparser_c");
const limits = @import("../../core/limits.zig");
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");

const Node = tree.Node;
const list = tree.list;

/// A bit for each key.
pub const Set = u64;

pub const Asked = struct {
    /// As they are written, so some may be the same key.
    keys: []const *Node,
    sets: []const Set,
};

/// Null for a GROUP BY that is no more than a list of keys.
pub fn read(arena: std.mem.Allocator, by: []const *Node, diag: ?*Diag) !?Asked {
    for (by) |one| {
        if (kindOf(one) != null) break;
    } else return null;
    var reading: Reading = .{ .arena = arena, .diag = diag };
    var all: []const Set = &.{0};
    for (by) |one| all = try reading.times(all, try reading.element(one));
    return .{ .keys = reading.keys.items, .sets = all };
}

/// Whether it calls GROUPING, which says for each of its keys whether a row's set lacks it.
pub fn isGrouping(node: *const Node) bool {
    if (node.kind != lp.LP_EXPR_FUNCTION or node.u.function.over != null) return false;
    const name = std.mem.span(node.u.function.name);
    return std.ascii.eqlIgnoreCase(name, "GROUPING") or std.ascii.eqlIgnoreCase(name, "GROUPING_ID");
}

/// Where a key of a set stands among them. They are in the order of all keys.
pub fn slotIn(set: Set, key: usize) usize {
    return @popCount(set & (bitOf(key) - 1));
}

pub fn bitOf(key: usize) Set {
    return @as(Set, 1) << @intCast(key);
}

pub fn hasMoreKeys(_: void, x: Set, y: Set) bool {
    return @popCount(x) > @popCount(y);
}

const Kind = enum { rollup, cube, sets };

fn kindOf(node: *const Node) ?Kind {
    if (node.kind != lp.LP_EXPR_FUNCTION) return null;
    const name = std.mem.span(node.u.function.name);
    inline for (.{ "ROLLUP", "CUBE", "GROUPING SETS" }, .{ .rollup, .cube, .sets }) |one, kind| {
        if (std.ascii.eqlIgnoreCase(name, one)) return kind;
    }
    return null;
}

const Reading = struct {
    arena: std.mem.Allocator,
    diag: ?*Diag,
    keys: std.ArrayList(*Node) = .empty,

    fn element(r: *Reading, node: *Node) anyerror![]const Set {
        const kind = kindOf(node) orelse return r.arena.dupe(Set, &.{try r.unit(node)});
        const call = node.u.function;
        if (tree.unread(call, &.{ "name", "args" })) |what| {
            Diag.refuse(r.diag, "{s} in {s} is not supported", .{ what, std.mem.span(call.name) });
            return error.SqlParseError;
        }
        const args = list(call.args);
        // The grammar has no empty GROUPING SETS. The others look like calls to it.
        if (args.len == 0) {
            Diag.refuse(r.diag, "{s} needs at least one key", .{std.mem.span(call.name)});
            return error.SqlParseError;
        }
        var out: std.ArrayList(Set) = .empty;
        switch (kind) {
            .sets => for (args) |one| {
                try out.appendSlice(r.arena, try r.element(one));
                try r.few(out.items.len);
            },
            .rollup => {
                try r.few(args.len + 1);
                var set: Set = 0;
                try out.append(r.arena, set);
                for (args) |one| {
                    set |= try r.unit(one);
                    try out.append(r.arena, set);
                }
                std.mem.reverse(Set, out.items);
            },
            .cube => {
                try r.few(if (args.len < 64) @as(usize, 1) << @intCast(args.len) else std.math.maxInt(usize));
                const units = try r.arena.alloc(Set, args.len);
                for (units, args) |*own, one| own.* = try r.unit(one);
                var which = @as(u64, 1) << @intCast(args.len);
                while (which > 0) {
                    which -= 1;
                    var set: Set = 0;
                    for (units, 0..) |own, i| if (which >> @intCast(i) & 1 != 0) {
                        set |= own;
                    };
                    try out.append(r.arena, set);
                }
            },
        }
        return out.items;
    }

    /// A key, or several in parentheses that come and go together.
    fn unit(r: *Reading, node: *Node) !Set {
        if (kindOf(node) != null) {
            Diag.refuse(r.diag, "{s} can stand in GROUP BY and in GROUPING SETS, but not here", .{std.mem.span(node.u.function.name)});
            return error.GroupingSetsNesting;
        }
        const several = if (node.kind == lp.LP_EXPR_VECTOR) list(node.u.vector.values) else null;
        var set: Set = 0;
        for (several orelse &[_]*Node{node}) |key| {
            if (r.keys.items.len == @bitSizeOf(Set)) return r.tooMany();
            set |= bitOf(r.keys.items.len);
            try r.keys.append(r.arena, key);
        }
        return set;
    }

    fn times(r: *Reading, x: []const Set, y: []const Set) ![]const Set {
        try r.few(x.len *| y.len);
        const all = try r.arena.alloc(Set, x.len * y.len);
        for (x, 0..) |one, i| for (y, 0..) |other, j| {
            all[i * y.len + j] = one | other;
        };
        return all;
    }

    /// Each set is an arm of the plan.
    fn few(r: *Reading, sets: usize) !void {
        if (sets > limits.default.grouping_sets) return r.tooMany();
    }

    fn tooMany(r: *Reading) error{GroupingSetsTooMany} {
        const most = limits.default.grouping_sets;
        Diag.refuse(r.diag, "ROLLUP, CUBE and GROUPING SETS make at most {d} grouping sets of {d} keys", .{ most, @bitSizeOf(Set) });
        return error.GroupingSetsTooMany;
    }
};
