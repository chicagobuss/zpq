//! What a text condition (`--filter`, or a request's `filter`) is read as. What it means for a column is in
//! `engine/meaning/conditions_tests.zig`.

const std = @import("std");
const syntax = @import("../expr/syntax.zig");
const parser = @import("parser.zig");
const testing = std.testing;

fn shown(w: *std.Io.Writer, p: syntax.Predicate) std.Io.Writer.Error!void {
    switch (p) {
        .and_, .or_ => |terms| {
            try w.writeByte('(');
            for (terms, 0..) |term, i| {
                if (i > 0) try w.writeAll(if (p == .and_) " and " else " or ");
                try shown(w, term);
            }
            try w.writeByte(')');
        },
        .not_ => |inner| {
            try w.writeAll("not ");
            try shown(w, inner.*);
        },
        .comparison => |x| {
            try operand(w, x.operand);
            try w.print(" {s} [{s}]", .{ @tagName(x.op), x.value.flag });
        },
        .null_check => |x| try w.print("<{s}> {s}", .{ x.column, if (x.is_not) "is value" else "is null" }),
        .like => |x| try w.print("<{s}>{s}{s} like [{s}]", .{
            x.column, if (x.negate) " not" else "", if (x.fold) " folded" else "", x.pattern.flag,
        }),
        .in_list => |x| {
            try operand(w, x.operand);
            try w.writeAll(if (x.negate) " not in" else " in");
            for (x.values) |value| try w.print(" [{s}]", .{value.flag});
        },
        .between => |x| {
            try operand(w, x.operand);
            try w.print("{s} from [{s}] to [{s}]", .{ if (x.negate) " not" else "", x.low.flag, x.high.flag });
        },
        .boolean => |name| try w.print("<{s}>", .{name}),
        // A text condition has columns and constants only.
        .expr_compare, .expr_like, .expr_in, .expr_between, .expr_null_check => unreachable,
    }
}

fn operand(w: *std.Io.Writer, x: syntax.Operand) !void {
    try w.print("{s}<{s}>", .{ if (x.make_date) "make_date " else "", x.column });
}

const read_as =
    \\id=1 => <id> Eq [1]
    \\  id  =  -5   => <id> Eq [-5]
    \\id == 1 => <id> Eq [= 1]
    \\id != 1 => <id> NotEq [1]
    \\id <> 1 => <id> NotEq [1]
    \\id >= 1 => <id> GtEq [1]
    \\id<=1 => <id> LtEq [1]
    \\id > 1.5e3 => <id> Gt [1.5e3]
    \\status = 'active' => <status> Eq ['active']
    \\status = "active" => <status> Eq ["active"]
    \\status = 'it''s' => <status> Eq ['it''s']
    \\status = '' => <status> Eq ['']
    \\"id" = 5 => <"id"> Eq [5]
    \\"a OR b" = 1 => <"a OR b"> Eq [1]
    \\"say ""hi""" = 1 => <"say ""hi"""> Eq [1]
    \\a.b = 1 => <a.b> Eq [1]
    \\"a"."b" = 1 => <"a"."b"> Eq [1]
    \\make_date(d) = 19000 => make_date <d> Eq [19000]
    \\MAKE_DATE ( d ) IN (1, 2) => make_date <d> in [1] [2]
    \\make_day(d) = 1 => BadOperator
    \\status = 'x OR y AND z' OR status = 'a<b' => (<status> Eq ['x OR y AND z'] or <status> Eq ['a<b'])
    \\status IN ('a,b', 'c) OR (d') => <status> in ['a,b'] ['c) OR (d']
    \\id IN (1, 2, 3) => <id> in [1] [2] [3]
    \\id IN () => EmptyExpr
    \\id IN (1,) => BadValue
    \\id IN 1 => BadOperator
    \\id IN (1 => UnbalancedParentheses
    \\id NOT IN (NULL, 1) => <id> not in [NULL] [1]
    \\id between 1 and 5 and x = 2 => (<id> from [1] to [5] and <x> Eq [2])
    \\id NOT BETWEEN 2 AND 4 => not <id> from [2] to [4]
    \\NOT id BETWEEN 2 AND 4 => not <id> from [2] to [4]
    \\id BETWEEN 1 => BadOperator
    \\id BETWEEN 1 OR 2 => BadOperator
    \\id BETWEEN 'a AND b' AND 'c' => <id> from ['a AND b'] to ['c']
    \\s LIKE 'a%' => <s> like ['a%']
    \\s not like '%a' => <s> not like ['%a']
    \\s ILIKE 'A%' => BadOperator
    \\s NOT ILIKE 'A%' => BadOperator
    \\s LIKE NULL => <s> like [NULL]
    \\s LIKE 'a%' ESCAPE '!' => <s> like ['a%' ESCAPE '!']
    \\id IS NULL => <id> is null
    \\id is not null => <id> is value
    \\id IS NOT 5 => BadOperator
    \\id IS TRUE => BadOperator
    \\id = 1 OR id = 2 AND x = 3 => (<id> Eq [1] or (<id> Eq [2] and <x> Eq [3]))
    \\(id = 1 OR id = 2) AND x = 3 => ((<id> Eq [1] or <id> Eq [2]) and <x> Eq [3])
    \\id = 1 AND id = 2 AND id = 3 => (<id> Eq [1] and <id> Eq [2] and <id> Eq [3])
    \\id = 1 AND (id = 2 AND id = 3) => (<id> Eq [1] and (<id> Eq [2] and <id> Eq [3]))
    \\((id = 1)) => <id> Eq [1]
    \\NOT NOT id > 5 => <id> Gt [5]
    \\not (id = 2 and x = 3) => not (<id> Eq [2] and <x> Eq [3])
    \\NOT(id = 2) => not <id> Eq [2]
    \\id = 1 or not (id = 2 and id = 3) => (<id> Eq [1] or not (<id> Eq [2] and <id> Eq [3]))
    \\flag => <flag>
    \\NOT flag => not <flag>
    \\flag AND (id = 1 OR NOT "a b") => (<flag> and (<id> Eq [1] or not <"a b">))
    \\status = 'ab' || 'c' => <status> Eq ['ab' || 'c']
    \\status = 'a' 'b' => <status> Eq ['a' 'b']
    \\status = upper('abc') => <status> Eq [upper('abc')]
    \\id % 2 = 1 => <id % 2> Eq [1]
    \\id % 2 IN (1, 3) => <id % 2> in [1] [3]
    \\NOT (id%2 BETWEEN 0 AND 1) => not <id%2> from [0] to [1]
    \\id + 1 > 5 => <id + 1> Gt [5]
    \\score * 2 IS NULL => <score * 2> is null
    \\(id + 1) = 2 => BadOperator
    \\id => <id>
    \\android = 1 => <android> Eq [1]
    \\id = 1 AND => BadOperator
    \\AND id = 1 => BadOperator
    \\id = 1 id = 2 => <id> Eq [1 id = 2]
    \\id > 1 AND () => EmptyExpr
    \\(id > 1 OR id < 5 => UnbalancedParentheses
    \\id > 1) OR (id < 5 => UnbalancedParentheses
    \\status = 'O\'Reilly' AND id = 1 => UnterminatedString
    \\status = 'abc => UnterminatedString
    \\"status = 1 => UnterminatedString
    \\= 1 => BadOperator
    \\id = => BadOperator
    \\    => EmptyExpr
;

test "a text condition: groups, quotes and keywords" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var lines = std.mem.splitScalar(u8, read_as, '\n');
    var different: usize = 0;
    while (lines.next()) |line| {
        const at = std.mem.lastIndexOf(u8, line, " => ").?;
        var out: std.Io.Writer.Allocating = .init(a);
        if (parser.parseSyntax(a, line[0..at])) |p|
            try shown(&out.writer, p)
        else |err|
            try out.writer.writeAll(@errorName(err));
        if (std.mem.eql(u8, line[at + 4 ..], out.written())) continue;
        std.debug.print("{s} => {s}\n", .{ line[0..at], out.written() });
        different += 1;
    }
    try testing.expectEqual(0, different);
}

test "a text condition: groups nest as deep as is allowed, and long lists and chains stay flat" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var deep: std.ArrayList(u8) = .empty;
    try deep.appendNTimes(a, '(', parser.MAX_GROUP_DEPTH);
    try deep.appendSlice(a, "id > 1");
    try deep.appendNTimes(a, ')', parser.MAX_GROUP_DEPTH);
    try testing.expect(try parser.parseSyntax(a, deep.items) == .comparison);
    const deeper = try std.fmt.allocPrint(a, "NOT ({s})", .{deep.items});
    try testing.expectError(error.FilterTooDeep, parser.parseSyntax(a, deeper));

    const terms = 100_000;
    for ([_][]const u8{ " AND ", " OR " }) |word| {
        var text: std.ArrayList(u8) = .empty;
        for (0..terms) |i| try text.print(a, "{s}id > {d}", .{ if (i == 0) "" else word, i });
        const all = switch (try parser.parseSyntax(a, text.items)) {
            inline .and_, .or_ => |all| all,
            else => return error.TestUnexpectedResult,
        };
        try testing.expectEqual(terms, all.len);
        try testing.expectEqualStrings("99999", all[terms - 1].comparison.value.flag);
    }
    var list: std.ArrayList(u8) = .empty;
    for (0..terms) |i| try list.print(a, "{s}{d}", .{ if (i == 0) "id IN (" else ", ", i });
    try list.append(a, ')');
    const members = (try parser.parseSyntax(a, list.items)).in_list.values;
    try testing.expectEqual(terms, members.len);
    try testing.expectEqualStrings("99999", members[terms - 1].flag);
    // Two NOTs say nothing, however many there are.
    for ([_]usize{ terms, terms + 1 }) |n| {
        var nots: std.ArrayList(u8) = .empty;
        for (0..n) |_| try nots.appendSlice(a, "NOT ");
        try nots.appendSlice(a, "id > 5");
        const p = try parser.parseSyntax(a, nots.items);
        try testing.expectEqual(n % 2 == 1, p == .not_);
        try testing.expect((if (p == .not_) p.not_.* else p) == .comparison);
    }
}
