//! What the texts of `--select`, `--group-by` and `--aggregate` are read as. What they mean for a column is in
//! `engine/types_tests.zig`; a condition's text is in `core/filter/parser_tests.zig`.

const std = @import("std");
const syntax = @import("syntax.zig");
const parser = @import("parser.zig");
const filter_parser = @import("../filter/parser.zig");
const testing = std.testing;

fn shown(w: *std.Io.Writer, e: syntax.Expr) std.Io.Writer.Error!void {
    switch (e) {
        .number => |n| try w.print("{s}{s}", .{ n.token, if (n.floating) "f" else "" }),
        .string => |s| try w.print("[{s}]", .{s}),
        .bool_ => |b| try w.writeAll(if (b) "true" else "false"),
        .null_ => try w.writeAll("null"),
        .column => |name| try w.print("<{s}>", .{name}),
        .negate => |x| try around(w, "neg", x.*),
        .plus => |x| try around(w, "plus", x.*),
        .cast_text => |x| try around(w, "text", x.*),
        .binary => |x| {
            try w.writeByte('(');
            try shown(w, x.left.*);
            try w.print(" {s} ", .{@tagName(x.op)});
            try shown(w, x.right.*);
            try w.writeByte(')');
        },
        .call => |x| {
            try w.print("{s}(", .{x.name});
            for (x.args, 0..) |arg, i| {
                if (i > 0) try w.writeAll(", ");
                try shown(w, arg.*);
            }
            try w.writeByte(')');
        },
        .case_ => |x| {
            try w.writeAll("case");
            for (x.whens) |when| {
                // The condition's own form is the filter grammar's.
                try w.print(" {s}: ", .{@tagName(when.cond)});
                if (when.then) |then| try shown(w, then.*) else try w.writeAll("null");
            }
            if (x.else_) |other| {
                try w.writeAll(" else ");
                try shown(w, other.*);
            }
        },
    }
}

fn around(w: *std.Io.Writer, word: []const u8, x: syntax.Expr) !void {
    try w.print("{s}(", .{word});
    try shown(w, x);
    try w.writeByte(')');
}

const selected =
    \\a => <a>
    \\a, b AS x => <a> | <b> as x
    \\1 + 2 * 3 => (1 add (2 mul 3))
    \\(1 + 2) * 3 => ((1 add 2) mul 3)
    \\a - b - c => ((<a> sub <b>) sub <c>)
    \\a / b * c => ((<a> div <b>) mul <c>)
    \\a % 2 // 3 => ((<a> mod 2) intdiv 3)
    \\-a => neg(<a>)
    \\-5 => neg(5)
    \\- -a => neg(neg(<a>))
    \\+a => plus(<a>)
    \\-(a - 3) / 2 => (neg((<a> sub 3)) div 2)
    \\a || 'q' || b => ((<a> concat [q]) concat <b>)
    \\a + 1 || 'q' => ((<a> add 1) concat [q])
    \\1_000 + 1_000.5 => (1_000 add 1_000.5f)
    \\.5 * 2e0 => (.5f mul 2e0f)
    \\"a b" + 1 => (<a b> add 1)
    \\"a"."b" => <"a"."b">
    \\a.b.c => <a.b.c>
    \\true AND 1 => TrailingTokens
    \\TRUE => <TRUE>
    \\null => <null>
    \\coalesce(a, 0) => coalesce(<a>, 0)
    \\COALESCE(a, b, 0) AS n => COALESCE(<a>, <b>, 0) as n
    \\round(a, 2) => round(<a>, 2)
    \\upper(s) AS "UP ""x""" => upper(<s>) as UP "x"
    \\CASE WHEN a > 1 THEN 'x' ELSE 'y' END => case comparison: [x] else [y]
    \\case when a in (1, null) and b then a end => case and_: <a>
    \\CASE WHEN a = 1 THEN 1 WHEN b THEN 2 ELSE NULL END + 1 => (case comparison: 1 boolean: 2 add 1)
    \\CAST(a AS VARCHAR) => UnknownFunction
    \\CAST(a AS TEXT) AS t => UnknownFunction
    \\CAST(a AS INTEGER) => UnknownFunction
    \\CASE a WHEN 1 THEN 2 END => UnsupportedCase
    \\CASE ELSE 1 END => UnsupportedCase
    \\a AS => ExpectedIdentifier
    \\a AS 5 => ExpectedIdentifier
    \\a AS x y => TrailingTokens
    \\a b => TrailingTokens
    \\a + => UnexpectedEnd
    \\a, => UnexpectedEnd
    \\, a => UnexpectedChar
    \\(a => ExpectedRParen
    \\a) => TrailingTokens
    \\foo(a) => UnknownFunction
    \\coalesce() => coalesce()
    \\coalesce(a => ExpectedRParen
    \\2e => BadNumber
    \\2e+ => BadNumber
    \\12abc => BadNumber
    \\1__0 => BadNumber
    \\'open => UnterminatedString
    \\"open => UnterminatedString
    \\a ; b => UnexpectedChar
    \\a = 1 => UnexpectedChar
;

const aggregated =
    \\count(*) => count as count
    \\count(*) AS n, sum(a) => count as n | sum <a> as sum
    \\COUNT(*) as n => count as n
    \\count(a) => count <a> as count
    \\count(DISTINCT a) => count_distinct <a> as count
    \\count_distinct(a) => count_distinct <a> as count_distinct
    \\sum(DISTINCT a) => ExpectedRParen
    \\sum(a * 2 + 1) AS "s 1" => sum ((<a> mul 2) add 1) as s 1
    \\avg(a) => avg <a> as avg
    \\avg_state(a) AS s => avg state <a> as s
    \\bool_or(b), bool_and(b) => max of booleans <b> as bool_or | min of booleans <b> as bool_and
    \\min("a b") => min <a b> as min
    \\max(make_date(a)) AS d => max make_date(<a>) as d
    \\quantile_cont(a, 0.5) => quantile_cont <a> 0.5f as quantile_cont
    \\median(a) => quantile_cont <a> as median
    \\sum(a) FILTER (WHERE b > 3) AS v => sum <a> where comparison as v
    \\sum(a) filter (where b > 3 and c = 'x)') as v, count(*) FILTER (WHERE d) => sum <a> where and_ as v | count where boolean as count
    \\sum(a) FILTER (b > 3) => ExpectedWhere
    \\sum(a) FILTER (WHERE) => ExpectedWhere
    \\sum(*) => StarOnlyValidInCount
    \\sum() => UnexpectedChar
    \\sum(a, b) => ExpectedRParen
    \\foo(a) => UnknownAggFunc
    \\a => UnknownAggFunc
    \\5 => ExpectedAggFunc
    \\sum(a) AS => ExpectedIdentifier
    \\sum(a) x => TrailingTokens
    \\sum(a), => ExpectedAggFunc
    \\sum(a => ExpectedRParen
    \\    => EmptyAggregate
;

test "a text of expressions: levels, names and what ends it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var different: usize = 0;
    var lines = std.mem.splitScalar(u8, selected, '\n');
    while (lines.next()) |line| {
        const at = std.mem.lastIndexOf(u8, line, " => ").?;
        var out: std.Io.Writer.Allocating = .init(a);
        const w = &out.writer;
        if (parser.parseSelectSyntax(a, line[0..at])) |items| {
            for (items, 0..) |item, i| {
                if (i > 0) try w.writeAll(" | ");
                try shown(w, item.expr);
                if (item.alias) |alias| try w.print(" as {s}", .{alias});
            }
        } else |err| try w.writeAll(@errorName(err));
        different += try differs(line, at, out.written());
    }
    try testing.expectEqual(0, different);
}

test "a text of expressions nests as deep as is allowed, whatever nests" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { []const u8, []const u8, u32 }{
        .{ "(", ")", 1 },
        .{ "-", "", 1 },
        .{ "abs(", ")", 1 },
        .{ "coalesce(1, (", "))", 2 },
        .{ "CASE WHEN a = 1 THEN ", " END", 1 },
    }) |case| {
        const open, const close, const levels = case;
        errdefer std.debug.print("{s}\n", .{open});
        for ([_]u32{ parser.MAX_EXPR_DEPTH / levels - 1, parser.MAX_EXPR_DEPTH + 1, 5000 }, 0..) |times, i| {
            var text: std.Io.Writer.Allocating = .init(a);
            for (0..times) |_| try text.writer.writeAll(open);
            try text.writer.writeAll("a");
            for (0..times) |_| try text.writer.writeAll(close);
            if (i == 0) {
                _ = try parser.parseSelectSyntax(a, text.written());
            } else try testing.expectError(error.ExpressionTooDeep, parser.parseSelectSyntax(a, text.written()));
        }
    }
}

test "a text of aggregates: their names, arguments and FILTER" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var different: usize = 0;
    var lines = std.mem.splitScalar(u8, aggregated, '\n');
    while (lines.next()) |line| {
        const at = std.mem.lastIndexOf(u8, line, " => ").?;
        var out: std.Io.Writer.Allocating = .init(a);
        const w = &out.writer;
        if (parser.parseAggSyntax(a, line[0..at])) |calls| {
            for (calls, 0..) |call, i| {
                if (i > 0) try w.writeAll(" | ");
                try w.writeAll(@tagName(call.func));
                if (call.state) try w.writeAll(" state");
                if (call.boolean_only) try w.writeAll(" of booleans");
                for ([_]?syntax.Expr{ call.arg, call.arg2 }) |arg| {
                    const x = arg orelse break;
                    try w.writeByte(' ');
                    try shown(w, x);
                }
                if (call.where) |where| try w.print(" where {s}", .{@tagName(where)});
                try w.print(" as {s}", .{call.alias});
            }
        } else |err| try w.writeAll(@errorName(err));
        different += try differs(line, at, out.written());
    }
    try testing.expectEqual(0, different);
}

fn differs(line: []const u8, at: usize, got: []const u8) !usize {
    if (std.mem.eql(u8, line[at + 4 ..], got)) return 0;
    std.debug.print("{s} => {s}\n", .{ line[0..at], got });
    return 1;
}

test "a number is whole, an exact DECIMAL or a DOUBLE by how it is written, and nothing else is a number" {
    const Number = syntax.Number;
    for ([_]struct { []const u8, f64 }{
        .{ "1e10", 1e10 }, .{ "1E3", 1e3 },  .{ "1e-7", 1e-7 },  .{ "2.5e1", 25 },
        .{ "1.e2", 100 },  .{ "1e+2", 100 }, .{ "1e1_0", 1e10 }, .{ "1e400", std.math.inf(f64) },
    }) |c| try testing.expectEqual(c[1], (try Number.of(c[0], true)).double);
    for ([_]struct { []const u8, i128, u8, u8 }{
        .{ ".5", 5, 1, 1 }, .{ "1.", 1, 1, 0 }, .{ "1_0.5", 105, 3, 1 }, .{ "3.14", 314, 3, 2 }, .{ "0.00", 0, 3, 2 },
    }) |c| {
        const got = (try Number.of(c[0], true)).decimal;
        errdefer std.debug.print("{s}: {}\n", .{ c[0], got });
        try testing.expectEqual(c[1], got.unscaled);
        try testing.expectEqual(c[2], got.type.precision);
        try testing.expectEqual(c[3], got.type.scale);
    }
    // 38 digits are exact; more are a DOUBLE.
    const digits = "0.1234567890123456789012345678901234567";
    try testing.expect(try Number.of(digits, true) == .decimal);
    try testing.expect(try Number.of(digits ++ "89", true) == .double);
    try testing.expectEqual(9223372036854775808, (try Number.of("9223372036854775808", false)).whole);
    for ([_][]const u8{
        "",    "123",  ".",      "e5",   "1e",   "1e+",  "1.5.5", "-1.5", "+1",   "inf",
        "nan", "1.5x", "1__0.5", "1_.5", "1._5", "_1.5", "0x1p3", "..",   "1..5",
    }) |bad| try testing.expectError(error.BadNumber, Number.of(bad, true));
    try testing.expectError(error.BadNumber, Number.of("x", false));
}

test "fuzz: a text of expressions, aggregates or conditions is read or refused, never a panic" {
    try std.testing.fuzz({}, readAny, .{ .corpus = &.{
        "a + 1 AS x, s || 'z' AS t",
        "count(*) AS n, sum(b * 2) AS s, avg(c) FILTER (WHERE a > 3) AS v",
        "a, s AS k",
        "a > 5 AND s = 'x' OR c BETWEEN 1.5 AND 2 AND NOT f = true",
        "a IN (1, 2, 3) AND s NOT IN ('p', 'q') AND s LIKE 'ab%' AND b IS NOT NULL",
        "coalesce(a, 0) * -(b - 3) / 2",
    } });
}

fn readAny(_: void, smith: *std.testing.Smith) anyerror!void {
    var buf: [1024]u8 = undefined;
    const text = buf[0..smith.slice(&buf)];
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    _ = parser.parseSelectSyntax(a, text) catch {};
    _ = parser.parseAggSyntax(a, text) catch {};
    _ = filter_parser.parseSyntax(a, text) catch {};
}
