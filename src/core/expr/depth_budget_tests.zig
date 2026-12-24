//! The depth budget across the SQL front end and the binders. A statement the front end lowers goes to a worker as a
//! syntax tree and is bound there, so binding must admit everything lowering does, however the two count: a flat AND
//! beside an expression, a compound condition or a numeric NULLIF inside a CASE, all at the limit. Past the limit
//! lowering refuses. A CASE condition that holds a boolean string function of another CASE alternates between the two
//! trees in SQL itself, and that alternation is bounded too.
const std = @import("std");
const syntax = @import("syntax.zig");
const parser = @import("parser.zig");
const sql_parser = @import("sql_parser.zig");
const filter_parser = @import("../filter/parser.zig");
const schema = @import("../schema.zig");
const parser_tests = @import("parser_tests.zig");
const testing = std.testing;

fn quiet(_: []const u8) void {}

/// `name` joined with itself `n` times by `sep`.
fn repeat(a: std.mem.Allocator, name: []const u8, sep: []const u8, n: usize) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    for (0..n) |i| {
        if (i != 0) try out.appendSlice(a, sep);
        try out.appendSlice(a, name);
    }
    return out.items;
}

fn testFile(a: std.mem.Allocator) !schema.FileMetaData {
    return parser_tests.fakeFile(a, &.{ "a", "b", "s" }, &.{ .INT64, .INT64, .BYTE_ARRAY });
}

/// What a worker does with a plan the front end made: lower the statement, then bind its filter and select items.
fn lowerAndBind(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !void {
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const plan = (try sql_parser.parseSqlPlan(a, sql)).syntax.?;
    if (plan.filter) |f| _ = try filter_parser.bindSyntax(a, f, file, null);
    for (plan.select orelse &.{}) |item| _ = try parser.bindSyntax(a, item.expr, file, null);
}

test "a flat WHERE beside an expression at the depth limit lowers and binds" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const head = "SELECT count(*) AS n FROM 't' WHERE ";
    const limit = parser.MAX_EXPR_DEPTH;
    // The expression is `limit` terms, `limit - 1` for a call's argument one level lower; one more is refused by lowering.
    // Neither the AND nor the OR nor the OR over an AND is a grouping parenthesis, so none of them takes a level.
    for ([_]struct { lead: []const u8, name: []const u8, sep: []const u8, tail: []const u8, terms: usize }{
        .{ .lead = "a > 0 AND ", .name = "a", .sep = " + ", .tail = " > 0", .terms = limit },
        .{ .lead = "a > 0 OR ", .name = "a", .sep = " + ", .tail = " > 0", .terms = limit },
        .{ .lead = "a > 100 OR (b > 0 AND ", .name = "a", .sep = " + ", .tail = " > 0)", .terms = limit },
        .{ .lead = "a > 0 AND starts_with(", .name = "s", .sep = " || ", .tail = ", 's')", .terms = limit - 1 },
    }) |shape| {
        const within = try std.fmt.allocPrint(a, "{s}{s}{s}{s}", .{ head, shape.lead, try repeat(a, shape.name, shape.sep, shape.terms), shape.tail });
        try lowerAndBind(a, &file, within);
        const over = try std.fmt.allocPrint(a, "{s}{s}{s}{s}", .{ head, shape.lead, try repeat(a, shape.name, shape.sep, shape.terms + 1), shape.tail });
        try testing.expectError(error.ExpressionTooDeep, lowerAndBind(a, &file, over));
    }
}

test "a compound condition and a NULLIF in a CASE at the depth limit lower and bind" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // The CASE's value, `wrappers` levels down, and the most wrappers it takes before lowering or binding refuses it as
    // nesting; one more is refused. A CASE is two levels high, so under plain wrappers 30 is the last. A CASE that is
    // an argument of the condition of another is reached through a crossing, which the height of a tree does not
    // count: its own level is what lowering counts, 3 per cycle, and binding must admit all of it. `nullif(a, 1)` is a
    // CASE whose condition compares two expressions; `nullif(s, 'x')` one whose condition compares a column.
    const limit = parser.MAX_EXPR_DEPTH;
    for ([_]struct { lead: []const u8, value: []const u8, wrappers: usize }{
        .{ .lead = "a + (", .value = "CASE WHEN a > 1 AND a > 2 THEN 1 ELSE 0 END", .wrappers = limit - 2 },
        .{ .lead = "a + (", .value = "CASE WHEN a > 1 OR a > 2 THEN 1 ELSE 0 END", .wrappers = limit - 2 },
        .{ .lead = "a + (", .value = "nullif(a, 1)", .wrappers = limit - 2 },
        .{ .lead = "s || (", .value = "nullif(s, 'x')", .wrappers = limit - 2 },
        .{ .lead = "a + (", .value = "CASE WHEN starts_with(CASE WHEN a > 1 AND a > 2 THEN 's' ELSE 'b' END, 's') THEN 1 ELSE 0 END", .wrappers = limit - 4 },
        .{ .lead = "a + (", .value = "CASE WHEN starts_with(CASE WHEN a > 1 OR a > 2 THEN 's' ELSE 'b' END, 's') THEN 1 ELSE 0 END", .wrappers = limit - 4 },
        .{ .lead = "a + (", .value = "CASE WHEN starts_with(CAST(nullif(a, 1) AS VARCHAR), '2') THEN 1 ELSE 0 END", .wrappers = limit - 5 },
        .{ .lead = "a + (", .value = "CASE WHEN starts_with(nullif(s, 'x'), 's') THEN 1 ELSE 0 END", .wrappers = limit - 4 },
    }) |shape| {
        for ([_]usize{ shape.wrappers, shape.wrappers + 1 }) |wrappers| {
            var text: std.ArrayList(u8) = .empty;
            try text.appendSlice(a, "SELECT ");
            for (0..wrappers) |_| try text.appendSlice(a, shape.lead);
            try text.appendSlice(a, shape.value);
            for (0..wrappers) |_| try text.append(a, ')');
            try text.appendSlice(a, " AS v FROM 't'");
            if (wrappers == shape.wrappers) {
                try lowerAndBind(a, &file, text.items);
            } else {
                try testing.expectError(error.ExpressionTooDeep, lowerAndBind(a, &file, text.items));
            }
        }
    }
}

test "a CASE whose condition is a boolean string function of another CASE nests as deep as the limit allows" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // Each CASE is three levels below the last: its condition, the call, the call's argument.
    const max_cases = parser.MAX_EXPR_DEPTH / 3;
    for ([_]usize{ max_cases, max_cases + 1 }) |cases| {
        var value: []const u8 = "s";
        for (0..cases) |_| value = try std.fmt.allocPrint(a, "CASE WHEN starts_with({s}, 's') THEN 's' ELSE 'b' END", .{value});
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS v FROM 't'", .{value});
        if (cases == max_cases) {
            try lowerAndBind(a, &file, sql);
        } else {
            try testing.expectError(error.ExpressionTooDeep, lowerAndBind(a, &file, sql));
        }
    }
}

test "bind: a comparison's sides at the top of a filter are as deep as a bare expression" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // No crossing, so no extra level: a plan that is no CASE's condition binds its comparison as it binds the same
    // expression alone, at the limit and one past it.
    for (parser.MAX_EXPR_DEPTH - 2..parser.MAX_EXPR_DEPTH + 4) |n| {
        const items = try parser.parseSelectSyntax(a, try repeat(a, "a", " + ", n));
        const left = try a.create(syntax.Expr);
        left.* = items[0].expr;
        const zero = try a.create(syntax.Expr);
        zero.* = .{ .number = .{ .token = "0", .floating = false } };
        const bare: ?anyerror = if (parser.bindSyntax(a, left.*, &file, null)) |_| null else |err| err;
        const hosted: ?anyerror = if (filter_parser.bindSyntax(a, .{ .expr_compare = .{ .left = left, .op = .Gt, .right = zero } }, &file, null)) |_| null else |err| err;
        try testing.expectEqual(bare, hosted);
    }
}
