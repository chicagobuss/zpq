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

/// Marks a column of a filter in flags whose name has an operator in it, and has that operator in the low bits.
const operator_mark: c_uint = 1 << 17;

/// Marks a column reference that is a name in one table, whatever other tables call their columns.
const table_mark: c_uint = 1 << 18;

/// Marks a join whose right side has each key once, or the query fails. The parser sets only the low bits.
const unique_mark: c_int = 1 << 16;

/// `left JOIN right ON on` that fails if two rows of `right` have the same keys. See `Join.unique`.
pub fn uniqueJoin(memory: Memory, keeps_left: bool, left: *Node, right: *Node, on: *Node) !*Node {
    const node: *Node = lp.lp_node_alloc(memory, lp.LP_JOIN_CLAUSE) orelse return error.OutOfMemory;
    const kind: c_int = if (keeps_left) lp.LP_JOIN_LEFT else lp.LP_JOIN_INNER;
    node.u.join = .{
        .left = left,
        .right = right,
        .join_type = kind | unique_mark,
        .on_expr = on,
        .using_columns = .{ .items = null, .count = 0, .capacity = 0 },
    };
    return node;
}

pub fn joinsUnique(node: *const Node) bool {
    return node.kind == lp.LP_JOIN_CLAUSE and node.u.join.join_type & unique_mark != 0;
}

/// Distinguishes scalar subquery slots from real input slots and grouped slots during binding.
pub const scalar_slot: usize = 1 << 22;

/// Make `node` a reference to column `slot` of the relation it is evaluated over.
pub fn setSlot(arena: std.mem.Allocator, node: *Node, slot: usize) !void {
    node.kind = lp.LP_EXPR_COLUMN_REF;
    node.u = .{ .column_ref = .{ .schema = null, .table = null, .column = try slotName(arena, slot), .quoted = slot_mark } };
}

/// A reference to a column by a name in one piece, as flags have it. It may be a path.
pub fn columnRef(memory: Memory, arena: std.mem.Allocator, name: []const u8) !*Node {
    const node: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
    const column = try arena.dupeSentinel(u8, name, 0);
    node.u = .{ .column_ref = .{ .schema = null, .table = null, .column = column.ptr, .quoted = 0 } };
    return node;
}

/// From here on `node`, a column reference, is a name in `table` alone.
pub fn giveTable(arena: std.mem.Allocator, node: *Node, table: []const u8) !void {
    node.u.column_ref.table = (try arena.dupeSentinel(u8, table, 0)).ptr;
    node.u.column_ref.quoted |= table_mark;
}

/// The table of `giveTable`.
pub fn onlyTable(node: *const Node) ?[]const u8 {
    const ref = node.u.column_ref;
    return if (ref.quoted & slot_mark == 0 and ref.quoted & table_mark != 0) std.mem.span(ref.table) else null;
}

/// The name as it would stand if that were the only table.
pub fn withoutTable(memory: Memory, node: *const Node) !*Node {
    const bare: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
    bare.u = node.u;
    bare.u.column_ref.table = null;
    bare.u.column_ref.quoted &= ~table_mark;
    return bare;
}

/// The column of a filter in flags whose name has `operator` in it: an expression, unless a column is called so.
pub fn columnOrExpression(memory: Memory, arena: std.mem.Allocator, name: []const u8, operator: u8) !*Node {
    const node = try columnRef(memory, arena, name);
    node.u.column_ref.quoted = operator_mark | operator;
    return node;
}

/// The operator of a `columnOrExpression`.
pub fn operatorIn(node: *const Node) ?u8 {
    const quoted_ = node.u.column_ref.quoted;
    return if (quoted_ & operator_mark != 0) @truncate(quoted_) else null;
}

pub fn slotOf(node: *const Node) ?usize {
    if (node.kind != lp.LP_EXPR_COLUMN_REF or node.u.column_ref.quoted != slot_mark) return null;
    return std.fmt.parseInt(usize, std.mem.span(node.u.column_ref.column)["slot".len..], 10) catch unreachable;
}

/// Which slot has this name, if it is one of `slotName`.
pub fn slotNamed(name: []const u8) ?usize {
    if (!std.mem.startsWith(u8, name, "slot")) return null;
    return std.fmt.parseInt(usize, name["slot".len..], 10) catch null;
}

pub fn slotName(arena: std.mem.Allocator, slot: usize) ![:0]u8 {
    return std.fmt.allocPrintSentinel(arena, "slot{d}", .{slot}, 0);
}

pub fn clone(memory: Memory, node: *const Node) !*Node {
    return lp.lp_node_clone(memory, node) orelse error.OutOfMemory;
}

/// `x AND y`, or `y` alone.
pub fn both(memory: Memory, x: ?*Node, y: *Node) !*Node {
    return pair(memory, lp.LP_OP_AND, x, y);
}

/// `x OR y`, or `y` alone.
pub fn either(memory: Memory, x: ?*Node, y: *Node) !*Node {
    return pair(memory, lp.LP_OP_OR, x, y);
}

fn pair(memory: Memory, op: lp.LpBinOp, x: ?*Node, y: *Node) !*Node {
    const left = x orelse return y;
    const node: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
    node.u = .{ .binary = .{ .op = op, .left = left, .right = y, .escape = null } };
    return node;
}

/// The operands of `op` in `node`, in order, however deep: `x`, `y` and `z` of `x AND (y AND z)`.
pub fn operands(arena: std.mem.Allocator, op: lp.LpBinOp, node: *Node) ![]const *Node {
    var out: std.ArrayList(*Node) = .empty;
    var stack: std.ArrayList(*Node) = .empty;
    try stack.append(arena, node);
    while (stack.pop()) |cur| {
        if (cur.kind == lp.LP_EXPR_BINARY_OP and cur.u.binary.op == op) {
            try stack.append(arena, cur.u.binary.right);
            try stack.append(arena, cur.u.binary.left);
        } else {
            try out.append(arena, cur);
        }
    }
    return out.items;
}

/// The conditions that all have to hold for `node` to hold, in order: `x` and `y` of `x AND y`, and `NOT x` and `NOT y` of
/// `NOT (x OR y)`. With NULLs it is the same.
pub fn conditions(arena: std.mem.Allocator, memory: Memory, node: *Node) ![]const *Node {
    const One = struct { node: *Node, negated: bool };
    var out: std.ArrayList(*Node) = .empty;
    var stack: std.ArrayList(One) = .empty;
    try stack.append(arena, .{ .node = node, .negated = false });
    while (stack.pop()) |one| {
        if (negatedBy(one.node)) |inner| if (isTruth(inner)) {
            try stack.append(arena, .{ .node = inner, .negated = !one.negated });
            continue;
        };
        const splits: lp.LpBinOp = if (one.negated) lp.LP_OP_OR else lp.LP_OP_AND;
        if (one.node.kind == lp.LP_EXPR_BINARY_OP and one.node.u.binary.op == splits) {
            try stack.append(arena, .{ .node = one.node.u.binary.right, .negated = one.negated });
            try stack.append(arena, .{ .node = one.node.u.binary.left, .negated = one.negated });
            continue;
        }
        if (!one.negated) {
            try out.append(arena, one.node);
            continue;
        }
        const not: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_UNARY_OP) orelse return error.OutOfMemory;
        not.u = .{ .unary = .{ .op = lp.LP_UOP_NOT, .operand = one.node } };
        try out.append(arena, not);
    }
    return out.items;
}

/// `x` of `NOT x`.
pub fn negatedBy(node: *Node) ?*Node {
    return if (node.kind == lp.LP_EXPR_UNARY_OP and node.u.unary.op == lp.LP_UOP_NOT) node.u.unary.operand else null;
}

/// Whether `node` is true, false or NULL whatever it is made of, so that two NOTs before it can go.
fn isTruth(node: *Node) bool {
    return switch (node.kind) {
        lp.LP_EXPR_EXISTS, lp.LP_EXPR_IN => true,
        lp.LP_EXPR_BINARY_OP => node.u.binary.op == lp.LP_OP_AND or node.u.binary.op == lp.LP_OP_OR,
        else => negatedBy(node) != null,
    };
}

/// Whether `node` only compares columns and constants, so that it can be asked of any row: no value makes it fail. What
/// isn't known here can fail. The types aren't known yet: two DECIMAL columns that only fit into more than 38 digits
/// together do fail, as they would as the key of a join.
pub fn neverFails(node: *Node) !bool {
    var look: struct {
        sure: bool = true,

        pub fn enter(l: *@This(), at: *Node) !Walk {
            l.sure = switch (at.kind) {
                lp.LP_EXPR_COLUMN_REF, lp.LP_EXPR_BETWEEN => true,
                lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_LITERAL_FLOAT, lp.LP_EXPR_LITERAL_STRING => true,
                lp.LP_EXPR_LITERAL_BOOL, lp.LP_EXPR_LITERAL_NULL => true,
                lp.LP_EXPR_IN => at.u.in.select == null,
                lp.LP_EXPR_UNARY_OP => at.u.unary.op == lp.LP_UOP_NOT,
                lp.LP_EXPR_BINARY_OP => switch (at.u.binary.op) {
                    lp.LP_OP_AND, lp.LP_OP_OR, lp.LP_OP_LIKE, lp.LP_OP_ILIKE => true,
                    lp.LP_OP_EQ, lp.LP_OP_NE, lp.LP_OP_LT, lp.LP_OP_LE, lp.LP_OP_GT, lp.LP_OP_GE => true,
                    lp.LP_OP_IS, lp.LP_OP_ISNOT => true,
                    else => false,
                },
                else => false,
            };
            return if (l.sure) .children else .stop;
        }
    } = .{};
    try walk(node, &look);
    return look.sure;
}

/// The column that `node` only asks of whether it has a value: `h` in `count(h)`, `h IS NULL` and `h IS NOT NULL`.
pub fn presenceOf(node: *const Node) ?*Node {
    const column: *Node = switch (node.kind) {
        lp.LP_EXPR_BINARY_OP => of: {
            const both_sides = node.u.binary;
            if (both_sides.op != lp.LP_OP_IS and both_sides.op != lp.LP_OP_ISNOT) return null;
            if (both_sides.right.*.kind != lp.LP_EXPR_LITERAL_NULL) return null;
            break :of both_sides.left;
        },
        lp.LP_EXPR_FUNCTION => of: {
            const call = node.u.function;
            if (!std.ascii.eqlIgnoreCase(std.mem.span(call.name), "count")) return null;
            if (call.distinct != 0 or call.args.count != 1) return null;
            break :of call.args.items[0];
        },
        else => return null,
    };
    return if (column.kind == lp.LP_EXPR_COLUMN_REF) column else null;
}

/// `node` as SQL, each name as it was written.
pub fn text(memory: Memory, node: *Node) ![]const u8 {
    return std.mem.span(lp.lp_ast_to_sql(node, memory) orelse return error.OutOfMemory);
}

/// `node` as SQL to compare it by. Two expressions over the same slots mean the same if these texts are equal: `ABS(x)`
/// is `abs(x)`, and a CAST to BIGINT is one to bigint. Letter case still tells texts and the names of columns apart.
pub fn sense(memory: Memory, node: *Node) ![]const u8 {
    return std.mem.span(lp.lp_ast_to_sql_one_case(node, memory) orelse return error.OutOfMemory);
}

/// `node` as SQL for a person to read, its slots called by the names in `fields` (and `scalars` for scalar slots).
pub fn readable(arena: std.mem.Allocator, memory: Memory, node: *const Node, fields: c.Schema, scalars: c.Schema) ![]const u8 {
    const Names = struct {
        arena: std.mem.Allocator,
        fields: c.Schema,
        scalars: c.Schema,
        pub fn enter(n: *@This(), one: *Node) !Walk {
            const slot = slotOf(one) orelse return .children;
            const label = if (slot >= scalar_slot) blk: {
                const idx = slot - scalar_slot;
                break :blk if (idx < n.scalars.len) n.scalars[idx].name else "scalar";
            } else n.fields[slot].name;
            one.u.column_ref.column = try n.arena.dupeSentinel(u8, label, 0);
            one.u.column_ref.quoted = 0;
            return .skip;
        }
    };
    const copy = try clone(memory, node);
    var names: Names = .{ .arena = arena, .fields = fields, .scalars = scalars };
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

/// How a name in a query is compared with the name of something. Whoever looks for a name asks for the exact spelling
/// first. Only if nothing has it does letter case not count.
pub const Spelling = enum {
    exact,
    any_case,

    pub const in_order = [_]Spelling{ .exact, .any_case };

    pub fn same(spelling: Spelling, x: []const u8, y: []const u8) bool {
        return switch (spelling) {
            .exact => std.mem.eql(u8, x, y),
            .any_case => std.ascii.eqlIgnoreCase(x, y),
        };
    }
};

/// The name that the parser keeps in its quotes: an alias in SELECT or of a subquery, a name in WITH, one in a list of
/// names. All other names it hands over without them.
pub fn unquoted(arena: std.mem.Allocator, name: [*:0]const u8) ![]const u8 {
    const all = std.mem.span(name);
    if (all.len < 2) return all;
    const close: u8 = switch (all[0]) {
        '"', '\'', '`' => all[0],
        '[' => ']',
        else => return all,
    };
    if (all[all.len - 1] != close) return all;
    const inner = all[1 .. all.len - 1];
    // A quote inside stands twice. In brackets nothing does.
    return if (close == ']') inner else std.mem.replaceOwned(u8, arena, inner, &.{ close, close }, &.{close});
}

/// `name` in quotes, as the parser keeps it.
pub fn quoted(arena: std.mem.Allocator, name: []const u8) ![:0]u8 {
    return std.fmt.allocPrintSentinel(arena, "\"{s}\"", .{try std.mem.replaceOwned(u8, arena, name, "\"", "\"\"")}, 0);
}

fn quotedSegmentLen(s: []const u8) ?usize {
    if (s.len == 0 or s[0] != '"') return null;
    var pos: usize = 1;
    while (pos < s.len) : (pos += 1) {
        if (s[pos] != '"') continue;
        if (pos + 1 < s.len and s[pos + 1] == '"') {
            pos += 1;
            continue;
        }
        return pos + 1;
    }
    return null;
}

pub fn isQuotedPath(name: []const u8) bool {
    var rest = name;
    while (true) {
        const n = quotedSegmentLen(rest) orelse return false;
        rest = rest[n..];
        if (rest.len == 0) return true;
        if (rest[0] != '.') return false;
        rest = rest[1..];
    }
}

/// A name as a flag has it, without the quotes around it. A path keeps them.
pub fn unquoteIdent(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    const trimmed = std.mem.trim(u8, name, " \t");
    if (trimmed.len < 2 or trimmed[0] != '"' or trimmed[trimmed.len - 1] != '"') return trimmed;
    if (!isQuotedPath(trimmed)) return trimmed[1 .. trimmed.len - 1];
    return if (isMultiSegmentQuotedPath(trimmed)) trimmed else (try quotedPathSegments(arena, trimmed))[0];
}

pub fn quotedPathSegments(arena: std.mem.Allocator, name: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var rest = name;
    while (true) {
        const n = quotedSegmentLen(rest).?;
        try out.append(arena, try std.mem.replaceOwned(u8, arena, rest[1 .. n - 1], "\"\"", "\""));
        rest = rest[n..];
        if (rest.len == 0) return out.toOwnedSlice(arena);
        rest = rest[1..];
    }
}

/// True when `name` is a quoted path with two or more segments (`"a"."b"`), not a single quoted identifier.
pub fn isMultiSegmentQuotedPath(name: []const u8) bool {
    const first = quotedSegmentLen(name) orelse return false;
    return first < name.len and isQuotedPath(name);
}

/// Whether a query of its own begins here, in whatever place: in parentheses, after EXISTS or after IN.
pub fn isQuery(node: *const Node) bool {
    return node.kind == lp.LP_STMT_SELECT or node.kind == lp.LP_COMPOUND_SELECT;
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
            const next = visit.inner.enter(node) catch |err| {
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

/// Every name in `root` that can be a column's, each part of a path by itself. A `*` stands for `starred`. Null if that
/// is null, or if it asks for columns in another way without their names.
pub fn mentioned(arena: std.mem.Allocator, root: *Node, starred: ?[]const []const u8) !?[]const []const u8 {
    const Names = struct {
        arena: std.mem.Allocator,
        found: std.ArrayList([]const u8) = .empty,
        starred: ?[]const []const u8,
        /// The star in `count(*)`, which reads no column.
        rows: ?*const Node = null,
        all: bool = false,

        pub fn enter(n: *@This(), node: *Node) !Walk {
            switch (node.kind) {
                lp.LP_EXPR_FUNCTION => {
                    const args = list(node.u.function.args);
                    if (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR) n.rows = args[0];
                    n.all = std.ascii.eqlIgnoreCase(std.mem.span(node.u.function.name), "columns");
                },
                lp.LP_EXPR_STAR => if (n.rows != @as(?*const Node, node)) {
                    for (n.starred orelse &.{}) |name| try n.found.appendSlice(n.arena, &.{
                        std.mem.trim(u8, name, " \t\r\n"),
                        try unquoteIdent(n.arena, std.mem.trim(u8, name, " \t\r\n")),
                    });
                    n.all = n.starred == null;
                },
                lp.LP_EXPR_COLUMN_REF => {
                    const ref = node.u.column_ref;
                    for ([_][*c]const u8{ ref.schema, ref.table, ref.column }) |part| if (part) |name| {
                        // The parser has taken the quotes off, so any that are left belong to the name. One that a flag
                        // gave may still have its own.
                        try n.found.appendSlice(n.arena, &.{ std.mem.span(name), try unquoted(n.arena, std.mem.span(name)) });
                    };
                },
                else => {},
            }
            return if (n.all) .stop else .children;
        }
    };
    var names: Names = .{ .arena = arena, .starred = starred };
    try walk(root, &names);
    return if (names.all) null else names.found.items;
}

/// Attach `--limit` as an `LP_LIMIT` node on `root` (or the final arm of a `UNION ALL` chain).
pub fn attachLimit(arena: std.mem.Allocator, mem: Memory, root: *Node, limit: usize) error{ OutOfMemory, LimitConflict }!void {
    var target = root;
    while (target.kind == lp.LP_COMPOUND_SELECT) {
        target = target.u.compound.right orelse return;
    }
    if (target.kind != lp.LP_STMT_SELECT) return;
    if (target.u.select.limit != null) return error.LimitConflict;
    const lim: *Node = lp.lp_node_alloc(mem, lp.LP_LIMIT) orelse return error.OutOfMemory;
    const count_node: *Node = lp.lp_node_alloc(mem, lp.LP_EXPR_LITERAL_INT) orelse return error.OutOfMemory;
    count_node.u = .{ .literal = .{ .value = (try std.fmt.allocPrintSentinel(arena, "{d}", .{limit}, 0)).ptr } };
    lim.u = .{ .limit = .{ .count = count_node, .offset = null } };
    target.u.select.limit = lim;
}
