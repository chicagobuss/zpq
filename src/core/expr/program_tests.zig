//! The flat program against the bound tree: sharing, contexts, crossings, order, depth, the budget it draws from, and
//! the check that stops a query when the two disagree. Trees come from the SQL front end and the binders, as a worker
//! gets them.
//!
//! The sharing and isolation tests read node numbers and contexts off the program alone. None of them asks the property
//! checker, which compares what a program derives with what the tree says and has no opinion about which rows a use is
//! evaluated over.
const std = @import("std");
const builtin = @import("builtin");
const sql_names = @import("sql_names.zig");
const admit = @import("parse_admit.zig");
const testing = std.testing;

fn quiet(_: []const u8) void {}

// ---------------------------------------------------------------------------------------------------------------------
// D2: a node is shared only by uses evaluated over the same rows. Sharing and isolation, read off the program.

// ---------------------------------------------------------------------------------------------------------------------
// The check, and that it can be red

/// The text DuckDB gives `a + a + ... + a` of `terms` terms: every sum in parentheses, left to right.
fn chainName(a: std.mem.Allocator, terms: usize) ![]const u8 {
    var name: []const u8 = "a";
    for (1..terms) |_| name = try std.fmt.allocPrint(a, "({s} + a)", .{name});
    return name;
}

test "a default name is printed by a loop, and stops where it always stopped" {
    if (!builtin.link_libc) return error.SkipZigTest;
    const c = @import("liteparser_c");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const saved = admit.diagnostic_fn;
    admit.diagnostic_fn = quiet;
    defer admit.diagnostic_fn = saved;
    // 65 terms nest 64 sums, the deepest leaf at the limit; one more term is one level too many. Lowering refuses an
    // expression this deep (until the computed-expression cap goes), so the printer is asked about the parse itself.
    const Shape = struct { terms: usize, nameable: bool };
    for ([_]Shape{
        .{ .terms = 2, .nameable = true },
        .{ .terms = 65, .nameable = true },
        .{ .terms = 66, .nameable = false },
    }) |shape| {
        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(a, "SELECT a");
        for (1..shape.terms) |_| try sql.appendSlice(a, " + a");
        try sql.appendSlice(a, " FROM t");
        const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer c.arena_destroy(lp);
        var msg: [*c]const u8 = null;
        const text = try a.dupeSentinel(u8, sql.items, 0);
        // The text is this test's own, not a user's: nothing admits it, as at every other call that builds its own.
        const stmts = try admit.parseAll(text.ptr, lp, &msg, null, null, 0);
        const root: *c.LpNode = stmts.*.items[0].?;
        const item: *c.LpNode = root.*.u.select.result_columns.items[0].?;
        if (shape.nameable) {
            try testing.expectEqualStrings(try chainName(a, shape.terms), try sql_names.of(a, item));
        } else {
            try testing.expectError(error.Unnameable, sql_names.of(a, item));
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Memory: what the program draws from the query's budget, and what a failure leaves
