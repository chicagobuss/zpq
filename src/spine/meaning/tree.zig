//! The parser's tree, as the binder uses it: walked, copied, and with column references that are slots, not names.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");

pub const Node = lp.LpNode;
pub const Nodes = std.ArrayList(*Node);

/// The parser's memory. Its nodes, and everything the binder adds to a tree, live there.
pub const Memory = *lp.arena_t;

/// Marks a column reference as a slot. The parser sets only the low bits.
const slot_mark: c_uint = 1 << 16;

/// Make `node` a reference to column `slot` of the relation it is evaluated over.
pub fn setSlot(arena: std.mem.Allocator, node: *Node, slot: usize) !void {
    node.kind = lp.LP_EXPR_COLUMN_REF;
    node.u = .{ .column_ref = .{ .schema = null, .table = null, .column = try slotName(arena, slot), .quoted = slot_mark } };
}

pub fn slotOf(node: *const Node) ?usize {
    if (node.kind != lp.LP_EXPR_COLUMN_REF or node.u.column_ref.quoted != slot_mark) return null;
    return std.fmt.parseInt(usize, std.mem.span(node.u.column_ref.column)["slot".len..], 10) catch unreachable;
}

pub fn slotName(arena: std.mem.Allocator, slot: usize) ![:0]u8 {
    return std.fmt.allocPrintSentinel(arena, "slot{d}", .{slot}, 0);
}

pub fn clone(memory: Memory, node: *const Node) !*Node {
    return lp.lp_node_clone(memory, node) orelse error.OutOfMemory;
}

/// `x AND y`, or `y` alone.
pub fn both(memory: Memory, x: ?*Node, y: *Node) !*Node {
    const left = x orelse return y;
    const node: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
    node.u = .{ .binary = .{ .op = lp.LP_OP_AND, .left = left, .right = y, .escape = null } };
    return node;
}

/// `node` as SQL. Two expressions over the same slots mean the same if their texts are equal.
pub fn text(memory: Memory, node: *Node) ![]const u8 {
    return std.mem.span(lp.lp_ast_to_sql(node, memory) orelse return error.OutOfMemory);
}

/// `node` as SQL for a person to read, its slots called by the names in `fields`.
pub fn readable(arena: std.mem.Allocator, memory: Memory, node: *const Node, fields: c.Schema) ![]const u8 {
    const Names = struct {
        arena: std.mem.Allocator,
        fields: c.Schema,
        pub fn enter(n: *@This(), one: *Node) !Walk {
            const slot = slotOf(one) orelse return .children;
            one.u.column_ref.column = try n.arena.dupeSentinel(u8, n.fields[slot].name, 0);
            one.u.column_ref.quoted = 0;
            return .skip;
        }
    };
    const copy = try clone(memory, node);
    var names: Names = .{ .arena = arena, .fields = fields };
    try walk(copy, &names);
    return text(memory, copy);
}

/// The first part of a node that is set and that `read` doesn't name, in the words of SQL: `order_by` is ORDER BY.
pub fn unread(all: anytype, comptime read: []const []const u8) ?[]const u8 {
    inline for (comptime std.meta.fieldNames(@TypeOf(all))) |name| {
        const known = comptime for (read) |one| {
            if (std.mem.eql(u8, one, name)) break true;
        } else false;
        if (!known and isSet(@field(all, name))) return comptime inSql(name);
    }
    comptime for (read) |one| if (!@hasField(@TypeOf(all), one)) @compileError("no part is called " ++ one);
    return null;
}

fn isSet(part: anytype) bool {
    return switch (@typeInfo(@TypeOf(part))) {
        .int => part != 0,
        .pointer, .optional => part != null,
        else => part.count != 0, // a list
    };
}

fn inSql(comptime name: []const u8) []const u8 {
    var word: [name.len]u8 = undefined;
    for (name, &word) |letter, *out| out.* = if (letter == '_') ' ' else std.ascii.toUpper(letter);
    const whole = word;
    return &whole;
}

pub fn list(nodes: lp.LpNodeList) []const *Node {
    if (nodes.count == 0) return &.{};
    return @ptrCast(nodes.items[0..@intCast(nodes.count)]);
}

pub fn unquoted(name: [*:0]const u8) []const u8 {
    const all = std.mem.span(name);
    const quote = if (all.len < 2) return all else all[0];
    return if ((quote == '"' or quote == '\'' or quote == '`') and all[all.len - 1] == quote) all[1 .. all.len - 1] else all;
}

pub const Walk = enum { children, skip, stop };

/// Visit `root` and what lies under it, parents first. `visitor.enter` may replace the node it is given.
pub fn walk(root: *Node, visitor: anytype) !void {
    const Visitor = @TypeOf(visitor.*);
    const Visit = struct {
        inner: *Visitor,
        failed: ?anyerror = null,

        fn enter(v: [*c]lp.LpVisitor, node: [*c]Node) callconv(.c) c_int {
            const visit: *@This() = @ptrCast(@alignCast(v.*.user_data));
            const next = visit.inner.enter(@ptrCast(node)) catch |err| {
                visit.failed = err;
                return 2;
            };
            return switch (next) {
                .children => 0,
                .skip => 1,
                .stop => 2,
            };
        }
    };
    var visit: Visit = .{ .inner = visitor };
    var v: lp.LpVisitor = .{ .user_data = &visit, .enter = Visit.enter, .leave = null };
    const ended = lp.lp_ast_walk(root, &v);
    if (visit.failed) |err| return err;
    if (ended < 0) return error.OutOfMemory;
}
