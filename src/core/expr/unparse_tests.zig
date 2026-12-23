//! The stage rules hand the planner a tree built from the user's own parse nodes (`planBoundSelect`), or print one with
//! liteparser's unparser and parse it again (`prepareForUnparse`, `lp_ast_to_sql`). Both must keep the query's meaning
//! and its output names.
const std = @import("std");
const c = @import("liteparser_c");
const sql_parser = @import("sql_parser.zig");
const sql_cte = @import("sql_cte.zig");
const sql_windows = @import("sql_windows.zig");
const stage_plan = @import("stage_plan.zig");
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

/// `sql` as `stage_plan.analyze` reads it (`parserText`), prepared and unparsed.
fn unparsed(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    const text = (try sql_parser.parserText(a, sql)) orelse return error.UnsupportedSyntax;
    const p = try parse(text);
    defer p.deinit();
    try stage_plan.prepareForUnparse(a, p.lp, p.root, !std.mem.eql(u8, text, sql));
    return a.dupe(u8, std.mem.span(c.lp_ast_to_sql(p.root, p.lp) orelse return error.OutOfMemory));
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

test "a double-quoted alias unparses as the name it spells, never quoted twice" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expectEqualStrings(
        "SELECT k AS foo, v AS \"a\"\"b\", w AS \"Mixed Case\" FROM (SELECT k, v, w FROM 'f.parquet') AS \"s q\"",
        try unparsed(
            a,
            "SELECT k AS \"foo\", v AS \"a\"\"b\", w AS \"Mixed Case\" " ++
                "FROM (SELECT k, v, w FROM 'f.parquet') AS \"s q\"",
        ),
    );
    // A name needing no quotes is printed bare: sql_cte matches a quoted CTE name and a bare one alike.
    try testing.expectEqualStrings(
        "WITH T AS (SELECT 1 AS x) SELECT x FROM T",
        try unparsed(a, "WITH \"T\" AS (SELECT 1 AS x) SELECT x FROM \"T\""),
    );
}

test "a bracket, backtick or single-quoted SELECT alias unparses as the name it spells, as the baseline names it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    for ([_][2][:0]const u8{
        .{ "SELECT k AS [n] FROM 'f.parquet'", "SELECT k AS n FROM 'f.parquet'" },
        .{ "SELECT k AS `n` FROM 'f.parquet'", "SELECT k AS n FROM 'f.parquet'" },
        .{ "SELECT k AS 'n' FROM 'f.parquet'", "SELECT k AS n FROM 'f.parquet'" },
        .{ "SELECT k AS 'it''s' FROM 'f.parquet'", "SELECT k AS \"it's\" FROM 'f.parquet'" },
        .{ "SELECT n FROM (SELECT k AS [n] FROM 'f.parquet') s", "SELECT n FROM (SELECT k AS n FROM 'f.parquet') AS s" },
    }) |case| try testing.expectEqualStrings(case[1], try unparsed(arena.allocator(), case[0]));
    // Any other name in those delimiters is still declined: the rules read a CTE name or a derived table's alias as the
    // double-quoted form only.
    try testing.expectError(error.UnsupportedSyntax, unparsed(arena.allocator(), "WITH [c] AS (SELECT 1 AS x) SELECT x FROM [c]"));
    try testing.expectError(error.UnsupportedSyntax, unparsed(arena.allocator(), "SELECT x FROM (SELECT 1 AS x) AS `s`"));
}

/// One line of `unparse_parity.jsonl`: a query, and its unparse or the error it declines with. The stage-rewrite gate
/// runs each query and its unparse with rewrites off and requires the same answer, column names and types included.
const Parity = struct { sql: []const u8, unparsed: ?[]const u8 = null, declines: ?[]const u8 = null };

test "an unaliased item is pinned only to the name rewrites-off gives it, else the unparse declines" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var lines = std.mem.tokenizeScalar(u8, @embedFile("testdata/unparse_parity.jsonl"), '\n');
    var failed = false;
    while (lines.next()) |line| {
        const want = try std.json.parseFromSliceLeaky(Parity, a, line, .{});
        const got: Parity = if (unparsed(a, want.sql)) |text|
            .{ .sql = want.sql, .unparsed = text }
        else |err| switch (err) {
            error.SelectAliasRequired, error.UnsupportedSyntax => .{ .sql = want.sql, .declines = @errorName(err) },
            else => return err,
        };
        const same = if (want.unparsed) |u|
            got.unparsed != null and std.mem.eql(u8, u, got.unparsed.?)
        else if (want.declines) |d|
            got.declines != null and std.mem.eql(u8, d, got.declines.?)
        else
            false;
        if (!same) {
            failed = true;
            const now = std.json.fmt(got, .{ .emit_null_optional_fields = false });
            std.debug.print("unparse_parity.jsonl differs; now:\n{f}\n", .{now});
        }
    }
    try testing.expect(!failed);
}

test "a single-quoted FROM stays a file, never a CTE of the same name" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try unparsed(a, "WITH t AS (SELECT 1 AS x) SELECT * FROM 't'");
    try testing.expectEqualStrings("WITH t AS (SELECT 1 AS x) SELECT * FROM 't'", file);
    const cte = try unparsed(a, "WITH t AS (SELECT 1 AS x) SELECT * FROM t");
    try testing.expectEqualStrings("WITH t AS (SELECT 1 AS x) SELECT * FROM t", cte);
    // The CTE nothing reads is not staged; the one read by name is.
    try testing.expectEqual(@as(usize, 0), (try sql_cte.plan(a, file, "/scratch")).?.stages.len);
    try testing.expectEqual(@as(usize, 1), (try sql_cte.plan(a, cte, "/scratch")).?.stages.len);
    try testing.expectEqualStrings("SELECT * FROM 'it''s.parquet'", try unparsed(a, "SELECT * FROM 'it''s.parquet'"));
}

/// Parse `text`, prepare and unparse it, and parse that back: the same tree, which unparses to the same text.
fn roundTrip(a: std.mem.Allocator, query: []const u8, text: [:0]const u8, rewritten: bool) !enum { tripped, declined } {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    // `analyze` declines what does not parse, and so does every rule.
    const root = (try parseIn(lp, text)) orelse {
        std.debug.print("corpus query does not parse: {s}\n  {s}\n", .{ query, text });
        return error.TestUnexpectedResult;
    };
    stage_plan.prepareForUnparse(a, lp, root, rewritten) catch |err| switch (err) {
        error.UnsupportedSyntax, error.SelectAliasRequired => return .declined,
        else => return err,
    };
    const first = try a.dupeSentinel(u8, std.mem.span(c.lp_ast_to_sql(root, lp) orelse return error.OutOfMemory), 0);
    const again = (try parseIn(lp, first)) orelse {
        std.debug.print("unparse does not parse back:\n  {s}\n  {s}\n", .{ query, first });
        return error.TestUnexpectedResult;
    };
    // The reparse holds its aliases quoted as printed, and its pinned names as aliases now.
    try stage_plan.prepareForUnparse(a, lp, again, false);
    if (c.lp_node_equal(root, again) != 1) {
        std.debug.print("unparse parses back as another tree:\n  {s}\n  {s}\n", .{ query, first });
        return error.TestUnexpectedResult;
    }
    try testing.expectEqualStrings(first, std.mem.span(c.lp_ast_to_sql(again, lp) orelse return error.OutOfMemory));
    return .tripped;
}

test "every stage-rewrite query parses back from its unparse as the same tree, and unparses the same again" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var lines = std.mem.tokenizeScalar(u8, @embedFile("testdata/stage_rewrite_queries.jsonl"), '\n');
    var seen: usize = 0;
    var tripped: usize = 0;
    var declined: usize = 0;
    var folded: usize = 0;
    var qualify: usize = 0;
    while (lines.next()) |line| {
        seen += 1;
        const query = try std.json.parseFromSliceLeaky([]const u8, a, line, .{});
        // What `stage_plan.analyze` parses: the text after the literal fold and the grammar's rewrites, QUALIFY aside.
        const text = (try sql_parser.parserText(a, query)) orelse {
            folded += 1;
            continue;
        };
        // QUALIFY is not in the grammar: `analyze` parses the query without it, and the predicate alone.
        var pieces: [2][:0]const u8 = .{ text, "" };
        var n: usize = 1;
        const whole = sql_windows.clauses(text);
        if (whole.qualify) |q_at| {
            const q_end = whole.order orelse whole.tail orelse text.len;
            const predicate = std.mem.trim(u8, text[q_at + "qualify".len .. q_end], " \t\r\n;");
            pieces[0] = try std.fmt.allocPrintSentinel(a, "{s} {s}", .{ text[0..q_at], text[q_end..] }, 0);
            pieces[1] = try std.fmt.allocPrintSentinel(a, "SELECT {s} AS q FROM t", .{predicate}, 0);
            n = 2;
            qualify += 1;
        }
        const rewritten = !std.mem.eql(u8, text, query);
        for (pieces[0..n]) |piece| switch (try roundTrip(a, query, piece, rewritten)) {
            .tripped => tripped += 1,
            .declined => declined += 1,
        };
    }
    // The gate keeps the corpus in step with its cases; this only guards against an empty one. Every piece that is
    // parsed either round-trips or declines; most round-trip.
    try testing.expect(seen >= 200);
    try testing.expectEqual(seen - folded + qualify, tripped + declined);
    try testing.expect(tripped * 10 >= (tripped + declined) * 9);
}

test "unquoted TRUE/FALSE unparse unquoted; quoted or qualified keyword columns stay quoted columns" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][2][:0]const u8{
        .{
            "SELECT \"TRUE\", \"FALSE\", \"NULL\", \"CURRENT_DATE\", \"order\" FROM 'f.parquet' WHERE flag = true AND flag != false AND \"NULL\" IS NOT NULL",
            "SELECT \"TRUE\", \"FALSE\", \"NULL\", \"CURRENT_DATE\", \"order\" FROM 'f.parquet' WHERE flag = TRUE AND flag != FALSE AND \"NULL\" IS NOT NULL",
        },
        .{
            "SELECT t.true, t.false, \"T\".a FROM 'f.parquet' AS \"T\" WHERE \"T\".true = false",
            "SELECT t.\"true\", t.\"false\", \"T\".a FROM 'f.parquet' AS T WHERE \"T\".\"true\" = FALSE",
        },
    }) |case| {
        const out = try unparsed(a, case[0]);
        try testing.expectEqualStrings(case[1], out);
        // Round-trip: parsing the unparsed text keeps the exact same AST.
        const out_z = try a.dupeSentinel(u8, out, 0);
        try testing.expectEqual(.tripped, try roundTrip(a, out, out_z, false));
    }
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
