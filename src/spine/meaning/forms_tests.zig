//! What the walk over a statement recognizes, and that nothing but its text decides.

const std = @import("std");
const forms = @import("forms.zig");
const Form = forms.Form;
const t = std.testing;

fn expectFirst(want: ?Form, sql: []const u8, wanted: []const Form) !void {
    errdefer std.debug.print("{s}\n", .{sql});
    try t.expectEqualDeep(want, try forms.first(t.allocator, .{ .query = .{ .sql = sql } }, wanted, null));
}

const median: Form = .{ .function = "median" };

test "a form is found wherever it stands" {
    const one = [_]struct { Form, []const u8 }{
        .{ median, "SELECT median(x) AS m FROM 't'" },
        .{ median, "SELECT MEDIAN(x) + 1 AS m FROM 't'" },
        .{ median, "SELECT k FROM 't' GROUP BY k HAVING median(x) > 1" },
        .{ median, "SELECT k FROM 't' GROUP BY k ORDER BY median(x)" },
        .{ median, "SELECT a.k FROM 't' a JOIN (SELECT k, median(x) AS m FROM 'u' GROUP BY k) b ON a.k = b.k" },
        .{ median, "SELECT k FROM 't' WHERE x > (SELECT median(x) FROM 't')" },
        .{ median, "SELECT median(x) OVER (PARTITION BY k) AS m FROM 't'" },
        .{ median, "SELECT x FROM 't' UNION ALL SELECT median(x) FROM 't'" },
        // Nobody reads this one. It counts all the same: the text says median.
        .{ median, "WITH unused AS (SELECT median(x) AS m FROM 't') SELECT 1 AS one FROM 't'" },
        .{ .{ .function = "rollup" }, "SELECT k, count(*) AS n FROM 't' GROUP BY ROLLUP (k)" },
        .{ .update, "UPDATE 't' SET x = 1 WHERE k = 2" },
        .{ .set_operation, "SELECT x FROM 't' UNION SELECT x FROM 'u'" },
        .{ .set_operation, "SELECT x FROM 't' UNION ALL SELECT x FROM 'u' EXCEPT SELECT x FROM 'v'" },
        .{ .set_operation, "SELECT x FROM (SELECT x FROM 't' INTERSECT SELECT x FROM 'u') s" },
        .{ .join_kind, "SELECT a.x FROM 't' a CROSS JOIN 'u' b" },
        .{ .join_kind, "SELECT a.x FROM 't' a FULL OUTER JOIN 'u' b ON a.k = b.k" },
        .{ .join_kind, "SELECT x FROM 't' NATURAL JOIN 'u'" },
        .{ .join_in_parentheses, "SELECT a.x FROM 't' a LEFT JOIN ('u' b JOIN 'v' c ON b.k = c.k) ON a.k = b.k" },
        .{ .outer_table, "SELECT o.x FROM 't' o WHERE o.x < (SELECT avg(i.x) FROM 'u' i WHERE i.k = o.k)" },
        .{ .outer_table, "SELECT o.x FROM 't' o WHERE EXISTS (SELECT 1 FROM 'u' i WHERE i.k = o.k)" },
        .{ .outer_table, "SELECT o.x FROM 't' o WHERE o.k IN (SELECT i.k FROM 'u' i WHERE i.x = o.x)" },
        .{ .csv_input, "SELECT x FROM 'dir/t.csv'" },
        .{ .csv_input, "SELECT x FROM 'T.TSV' t" },
        .{ .csv_input, "SELECT a.x FROM 't.parquet' a JOIN (SELECT k FROM '*.txt') b ON a.k = b.k" },
    };
    for (one) |case| try expectFirst(case[0], case[1], &.{case[0]});
}

test "what only looks like a form is none" {
    const one = [_]struct { Form, []const u8 }{
        .{ median, "SELECT median FROM 't'" },
        .{ median, "SELECT 'median(x)' AS m, \"median(x)\" FROM 't' -- median(x)" },
        .{ median, "SELECT x AS median FROM 'median.parquet' median" },
        .{ .update, "SELECT update_id FROM 't'" },
        .{ .set_operation, "SELECT x FROM 't' UNION ALL SELECT x FROM 'u'" },
        .{ .join_kind, "SELECT a.x FROM 't' a, 'u' b WHERE a.k = b.k" },
        .{ .join_kind, "SELECT a.x FROM 't' a LEFT OUTER JOIN 'u' b ON a.k = b.k RIGHT JOIN 'v' c ON a.k = c.k" },
        .{ .join_in_parentheses, "SELECT a.x FROM 't' a LEFT JOIN (SELECT b.k FROM 'u' b JOIN 'v' c ON b.k = c.k) d ON a.k = d.k" },
        // The table inside goes by the same name as the one outside, so the column is its own.
        .{ .outer_table, "SELECT o.x FROM 't' o WHERE o.x < (SELECT avg(o.x) FROM 'u' o WHERE o.k = 1)" },
        .{ .outer_table, "SELECT x FROM 't' WHERE x < (SELECT avg(u.x) FROM 'dir/u.parquet')" },
        .{ .csv_input, "SELECT x AS \"a.csv\", 'b.csv' FROM 'csv.parquet' csv" },
        // Nothing in the text says whose column k is.
        .{ .outer_table, "SELECT o.x FROM 't' o WHERE o.x < (SELECT avg(i.x) FROM 'u' i WHERE i.j = k)" },
    };
    for (one) |case| try expectFirst(null, case[1], &.{case[0]});
    // Here `g` is a group with a field in it. The text can't tell, and today's engine runs that too.
    try expectFirst(.outer_table, "SELECT o.x FROM 't' o WHERE o.x < (SELECT avg(g.x) FROM 'u' i)", &.{.outer_table});
}

test "a statement with an exception goes there with all that is in it" {
    for ([_][]const u8{
        "SELECT median(x) AS m, var_samp(x) AS v FROM 't'",
        "SELECT var_samp(x) AS v, median(x) AS m FROM 't'",
    }) |sql| {
        try expectFirst(median, sql, &.{median});
        try expectFirst(null, sql, &.{.update});
    }
}

test "a text that is no statement ends here" {
    for ([_]struct { []const u8, anyerror }{
        .{ "SELEC median(x)", error.SqlParseError },
        .{ "SELECT median(x) FROM 't'; SELECT 1", error.MultipleStatements },
        .{ "", error.SqlParseError },
    }) |case|
        try t.expectError(
            case[1],
            forms.first(t.allocator, .{ .query = .{ .sql = case[0] }, .admit = .{ .report = quiet } }, &.{median}, null),
        );
}

test "flags are read like the SELECT they stand for" {
    const state: Form = .{ .function = "avg_state" };
    const asked: forms.Statement = .{ .query = .{ .flags = .{
        .inputs = &.{"t"},
        .group_by = "k",
        .aggregate = "count(*) AS n, avg_state(x) AS s",
    } } };
    try t.expectEqualDeep(state, (try forms.first(t.allocator, asked, &.{ median, state }, null)).?);
    try t.expectEqual(null, try forms.first(t.allocator, asked, &.{ median, .update }, null));
}

test "an input is CSV if one of them is called so, or if whoever asks says so" {
    const wanted = [_]Form{.csv_input};
    const Asked = @FieldType(forms.Statement, "query");
    const mixed: Asked = .{ .flags = .{ .inputs = &.{ "a.parquet", "b.csv" } } };
    const copied: Asked = .{ .flags = .{ .inputs = &.{ "a.parquet", "b" } } };
    const text: Asked = .{ .sql = "SELECT x FROM 'a.parquet'" };
    const named: Asked = .{ .sql = "SELECT x FROM 'a.csv'" };
    for ([_]struct { Asked, ?bool, bool }{
        .{ mixed, null, true },  .{ mixed, false, false }, .{ copied, null, false },
        .{ copied, true, true }, .{ text, null, false },   .{ text, true, true },
        .{ named, null, true },  .{ named, false, false },
    }) |case| {
        const found = try forms.first(t.allocator, .{ .query = case[0], .csv = case[1] }, &wanted, null);
        try t.expectEqualDeep(if (case[2]) @as(?Form, .csv_input) else null, found);
    }
}

test "an exception is a function that the new engine lacks, or a form that is no function" {
    for ([_][]const u8{ "median", "MEDIAN", "string_agg", "rollup" }) |name| try t.expect((Form{ .function = name }).missing());
    for ([_][]const u8{ "sum", "count", "no_such_function" }) |name| try t.expect(!(Form{ .function = name }).missing());
    try t.expect((@as(Form, .update)).missing());
}

fn quiet(_: []const u8) void {}
