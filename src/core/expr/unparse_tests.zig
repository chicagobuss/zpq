//! The stage rules hand the planner a tree built from the user's own parse nodes (`planBoundSelect`), or print one with
//! liteparser's unparser and parse it again (`prepareForUnparse`, `lp_ast_to_sql`). Both must keep the query's meaning
//! and its output names.
const std = @import("std");
const c = @import("liteparser_c");
const sql_parser = @import("sql_parser.zig");
const testing = std.testing;

const Parsed = struct {
    lp: *c.arena_t,
    root: *c.LpNode,

    fn deinit(self: Parsed) void {
        c.arena_destroy(self.lp);
    }
};

fn parseIn(lp: *c.arena_t, sql: [:0]const u8) !?*c.LpNode {
    var msg: [*c]const u8 = null;
    const stmts = try sql_parser.parseAll(sql.ptr, lp, &msg, null);
    if (stmts == null or stmts.*.count != 1) return null;
    return stmts.*.items[0];
}

fn parse(sql: [:0]const u8) !Parsed {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    errdefer c.arena_destroy(lp);
    return .{ .lp = lp, .root = (try parseIn(lp, sql)) orelse return error.SqlParseError };
}

test "planBoundSelect plans a clone and leaves the rule's tree as it was" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const p = try parse("SELECT f.k AS n, f.v FROM 'dir/f.parquet' WHERE f.k > 1 AND NOT f.v = 2");
    defer p.deinit();
    const before = c.lp_node_clone(p.lp, p.root) orelse return error.OutOfMemory;
    const plan = try sql_parser.planBoundSelect(arena.allocator(), p.root, p.lp);
    try testing.expectEqualStrings("dir/f.parquet", plan.table_name);
    try testing.expect(plan.syntax != null);
    // Planning drops the `f.` qualifiers and pushes the NOT down: on the clone, not on the tree the rule holds.
    try testing.expectEqual(@as(c_int, 1), c.lp_node_equal(p.root, before));
}

/// An operator with holes for its operands. All that can stand in them unquoted is in parentheses here.
const forms = [_][]const u8{
    // One of each level first: these are put into each other three deep, the others two deep.
    "(@) OR (@)",              "(@) AND (@)",       "NOT (@)",                     "(@) = (@)",
    "(@) IS NULL",             "(@) IN (1, 2)",     "(@) BETWEEN (@) AND (@)",     "(@) < (@)",
    "(@) | (@)",               "(@) + (@)",         "(@) * (@)",                   "(@) || (@)",
    "(@) COLLATE bin",         "- (@)",             "(@) LIKE (@)",                "(@) IS (@)",
    "(@) <> (@)",              "(@) IS NOT (@)",    "(@) NOT LIKE (@)",            "(@) ILIKE (@)",
    "(@) LIKE (@) ESCAPE (@)", "(@) NOT IN (1, 2)", "(@) NOT BETWEEN (@) AND (@)", "(@) <= (@)",
    "(@) > (@)",               "(@) >= (@)",        "(@) & (@)",                   "(@) << (@)",
    "(@) >> (@)",              "(@) - (@)",         "(@) / (@)",                   "(@) % (@)",
    "(@) // (@)",              "(@) -> (@)",        "(@) ->> (@)",                 "~ (@)",
    "+ (@)",
};
const levels = 14;

/// `form` with `inner` in its hole number `at` and a column in each other one.
fn filled(a: std.mem.Allocator, form: []const u8, at: usize, inner: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var hole: usize = 0;
    for (form) |byte| if (byte != '@') try out.append(a, byte) else {
        if (hole == at) try out.appendSlice(a, inner) else try out.append(a, "xyz"[hole]);
        hole += 1;
    };
    return out.items;
}

/// Unparse the expression and parse that: the same tree. So no other tree has this text, and whoever takes two
/// expressions for the same by their texts is right.
fn expectOwnText(expr: []const u8, a: std.mem.Allocator) !void {
    const lp = c.arena_create(16 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    const root = try parseIn(lp, try std.fmt.allocPrintSentinel(a, "SELECT {s} AS e FROM t", .{expr}, 0)) orelse {
        std.debug.print("does not parse: {s}\n", .{expr});
        return error.TestUnexpectedResult;
    };
    const text = std.mem.span(c.lp_ast_to_sql(root, lp) orelse return error.OutOfMemory);
    const again = try parseIn(lp, text) orelse {
        std.debug.print("does not parse back: {s}\n  {s}\n", .{ expr, text });
        return error.TestUnexpectedResult;
    };
    if (c.lp_node_equal(root, again) == 1) return;
    std.debug.print("parses back as another tree: {s}\n  {s}\n", .{ expr, text });
    return error.TestUnexpectedResult;
}

test "an expression's text reads back as that expression, whatever stands in what" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for (forms, 0..) |outer, o| for (0..std.mem.count(u8, outer, "@")) |at| for (forms, 0..) |middle, m| {
        for (0..std.mem.count(u8, middle, "@")) |below| {
            defer _ = arena.reset(.retain_capacity);
            try expectOwnText(try filled(a, outer, at, try filled(a, middle, below, "a")), a);
            if (o >= levels or m >= levels) continue;
            for (forms[0..levels]) |inner| for (0..std.mem.count(u8, inner, "@")) |last| {
                try expectOwnText(try filled(a, outer, at, try filled(a, middle, below, try filled(a, inner, last, "a"))), a);
            };
        }
    };
}

test "an expression's text has the parentheses it needs, and those that a column's name has always had" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][2][]const u8{
        .{ "NOT (a IS NULL)", "NOT a IS NULL" },
        .{ "(NOT a) IS NULL", "(NOT a) IS NULL" },
        .{ "a IS (NOT b)", "a IS (NOT b)" },
        .{ "a = (NOT b)", "a = NOT b" },
        .{ "(a = 1) AND (NOT b)", "a = 1 AND NOT b" },
        .{ "NOT (a OR b)", "NOT (a OR b)" },
        .{ "(a OR b) IN (1, 2)", "(a OR b) IN (1, 2)" },
        .{ "(a + 1) IN (1, 2)", "a + 1 IN (1, 2)" },
        .{ "a = (b IN (1, 2))", "a = (b IN (1, 2))" },
        .{ "-(a IN (1, 2))", "-(a IN (1, 2))" },
        .{ "(a + 1) BETWEEN (b * 2) AND (-c)", "a + 1 BETWEEN b * 2 AND -c" },
        .{ "a BETWEEN (b = 1) AND c", "a BETWEEN b = 1 AND c" },
        .{ "a BETWEEN b AND (c = 1)", "a BETWEEN b AND (c = 1)" },
        .{ "(a BETWEEN 1 AND 2) AND b", "a BETWEEN 1 AND 2 AND b" },
        .{ "(a = b) < c", "(a = b) < c" },
        .{ "(a < b) = c", "a < b = c" },
        .{ "a | (b & c)", "a | (b & c)" },
        .{ "a - (b - c)", "a - (b - c)" },
        .{ "(a - b) - c", "a - b - c" },
        // The grammar could do without these.
        .{ "(a IS NULL) = b", "(a IS NULL) = b" },
        .{ "a = (b < c)", "a = (b < c)" },
        .{ "(a | b) & c", "(a | b) & c" },
        .{ "(a || b) -> c", "(a || b) -> c" },
    }) |case| {
        const p = try parse(try std.fmt.allocPrintSentinel(a, "SELECT {s} AS e FROM t", .{case[0]}, 0));
        defer p.deinit();
        const text = std.mem.span(c.lp_ast_to_sql(p.root, p.lp) orelse return error.OutOfMemory);
        try testing.expectEqualStrings(try std.fmt.allocPrint(a, "SELECT {s} AS e FROM t", .{case[1]}), text);
    }
}
