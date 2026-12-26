//! How much stack reading a query's text takes. The parser doesn't recurse over the query, and no walk, copy or print of
//! its tree does, so a long chain or a deep nesting costs what a short query costs.
const std = @import("std");
const builtin = @import("builtin");
const stack_guard = @import("../stack_guard.zig");
const admit = @import("parse_admit.zig");

/// What a deep query may take beyond a short one: allocator and arena noise, not a frame a level.
const chain_slack: usize = 4 << 10;

fn quiet(_: []const u8) void {}

test "a parse needs a fixed stack whatever the query, within what the wrapper keeps" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const c = @import("liteparser_c");
    const Parse = struct {
        fn once(sql: [:0]const u8) void {
            const lp = c.arena_create(64 * 1024) orelse return;
            defer c.arena_destroy(lp);
            var msg: [*c]const u8 = null;
            _ = admit.parseAll(sql.ptr, lp, &msg, null, null, 0) catch {};
        }
        fn marks(out: *[2]?usize) void {
            const saved = admit.diagnostic_fn;
            admit.diagnostic_fn = quiet;
            defer admit.diagnostic_fn = saved;
            var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer arena.deinit();
            var text: std.ArrayList(u8) = .empty;
            text.appendSlice(arena.allocator(), "SELECT count(*) AS n FROM 't' WHERE ") catch return;
            for (0..300) |_| text.appendSlice(arena.allocator(), "NOT (") catch return;
            text.appendSlice(arena.allocator(), "i = 1") catch return;
            for (0..300) |_| text.append(arena.allocator(), ')') catch return;
            const deep = arena.allocator().dupeSentinel(u8, text.items, 0) catch return;
            once("SELECT 1");
            out[0] = stack_guard.highWater(once, .{"SELECT 1"});
            out[1] = stack_guard.highWater(once, .{deep});
        }
    };
    var marks: [2]?usize = .{ null, null };
    const t = try std.Thread.spawn(.{ .stack_size = 16 << 20 }, Parse.marks, .{&marks});
    t.join();
    for (marks) |m| try std.testing.expect(m.? < admit.parse_stack);
    try std.testing.expect(marks[1].? -| marks[0].? < chain_slack);
}

test "stack-safe C walks preserve traversal and clone deep expressions" {
    const c = @import("liteparser_c");
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    var query: std.ArrayList(u8) = .empty;
    defer query.deinit(std.testing.allocator);
    try query.appendSlice(std.testing.allocator, "SELECT 1");
    for (0..10_000) |_| try query.appendSlice(std.testing.allocator, " + 1");
    const sql = try std.testing.allocator.dupeSentinel(u8, query.items, 0);
    defer std.testing.allocator.free(sql);
    var msg: [*c]const u8 = null;
    const root = c.lp_parse(sql.ptr, lp, &msg) orelse return error.SqlParseError;
    const Visit = struct {
        enters: usize = 0,
        leaves: usize = 0,
        fn enter(v: [*c]c.LpVisitor, _: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.enters += 1;
            return 0;
        }
        fn leave(v: [*c]c.LpVisitor, _: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.leaves += 1;
            return 0;
        }
    };
    var visit: Visit = .{};
    var visitor: c.LpVisitor = .{ .user_data = &visit, .enter = Visit.enter, .leave = Visit.leave };
    try std.testing.expectEqual(@as(c_int, 0), c.lp_ast_walk(root, &visitor));
    try std.testing.expect(visit.enters > 20_000);
    try std.testing.expectEqual(visit.enters, visit.leaves);
    const clone = c.lp_node_clone(lp, root) orelse return error.OutOfMemory;
    try std.testing.expectEqual(@as(c_int, 1), c.lp_node_equal(root, clone));
    const result = c.lp_ast_to_sql(clone, lp) orelse return error.OutOfMemory;
    try std.testing.expectEqualStrings(query.items, std.mem.span(result));
}

test "stack visitor preserves order, skip and abort" {
    const c = @import("liteparser_c");
    const lp = c.arena_create(4096) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    var msg: [*c]const u8 = null;
    const root = c.lp_parse("SELECT 1 + 2", lp, &msg) orelse return error.SqlParseError;
    const Visit = struct {
        events: [16]i64 = undefined,
        len: usize = 0,
        mode: u8 = 0,
        fn enter(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.events[self.len] = @intCast(n.*.kind);
            self.len += 1;
            if (n.*.kind == c.LP_EXPR_BINARY_OP and self.mode != 0) return self.mode;
            return 0;
        }
        fn leave(v: [*c]c.LpVisitor, n: [*c]c.LpNode) callconv(.c) c_int {
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.events[self.len] = -1 - @as(i64, @intCast(n.*.kind));
            self.len += 1;
            return 0;
        }
    };
    var state: Visit = .{};
    var visitor: c.LpVisitor = .{ .user_data = &state, .enter = Visit.enter, .leave = Visit.leave };
    const select: i64 = c.LP_STMT_SELECT;
    const result: i64 = c.LP_RESULT_COLUMN;
    const binary: i64 = c.LP_EXPR_BINARY_OP;
    const literal: i64 = c.LP_EXPR_LITERAL_INT;
    try std.testing.expectEqual(@as(c_int, 0), c.lp_ast_walk(root, &visitor));
    try std.testing.expectEqualSlices(i64, &.{ select, result, binary, literal, -1 - literal, literal, -1 - literal, -1 - binary, -1 - result, -1 - select }, state.events[0..state.len]);
    state.len = 0;
    state.mode = 1;
    try std.testing.expectEqual(@as(c_int, 0), c.lp_ast_walk(root, &visitor));
    try std.testing.expectEqualSlices(i64, &.{ select, result, binary, -1 - binary, -1 - result, -1 - select }, state.events[0..state.len]);
    state.len = 0;
    state.mode = 2;
    try std.testing.expectEqual(@as(c_int, 0), c.lp_ast_walk(root, &visitor));
    try std.testing.expectEqualSlices(i64, &.{ select, result, binary }, state.events[0..state.len]);
}
