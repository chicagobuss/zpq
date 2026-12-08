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

/// `sql` prepared and unparsed.
fn unparsed(a: std.mem.Allocator, sql: [:0]const u8) ![]const u8 {
    const p = try parse(sql);
    defer p.deinit();
    try stage_plan.prepareForUnparse(a, p.lp, p.root);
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

test "a bracket, backtick or single-quoted alias declines, as the stage rules' alias reader does" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    for ([_][:0]const u8{
        "SELECT k AS [n] FROM 'f.parquet'",
        "SELECT k AS `n` FROM 'f.parquet'",
        "SELECT k AS 'n' FROM 'f.parquet'",
        "SELECT n FROM (SELECT k AS [n] FROM 'f.parquet') s",
    }) |sql| try testing.expectError(error.UnsupportedSyntax, unparsed(arena.allocator(), sql));
}

test "an unaliased outer item is pinned to the name the planner gives it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A row query names a computed item as DuckDB does; a column keeps its own name.
    try testing.expectEqualStrings(
        "SELECT k, k + 1 AS \"(k + 1)\", ABS(v) AS \"abs(v)\", * FROM (SELECT k, v FROM 'f.parquet') AS s",
        try unparsed(a, "SELECT k, k+1, ABS(v), * FROM (SELECT k, v FROM 'f.parquet') s"),
    );
    // An aggregate query names one by its printed text; only the outer SELECT is pinned.
    try testing.expectEqualStrings(
        "SELECT count(*) AS \"count(*)\", sum(v) + 1 AS \"sum(v) + 1\" FROM (SELECT v + 1 FROM 'f.parquet') AS s",
        try unparsed(a, "SELECT count(*), sum(v)+1 FROM (SELECT v+1 FROM 'f.parquet') s"),
    );
    // A window call is named by the user or refused, so it is not pinned.
    try testing.expectError(
        error.SelectAliasRequired,
        unparsed(a, "SELECT row_number() OVER (ORDER BY k) FROM (SELECT k FROM 'f.parquet') s"),
    );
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
fn roundTrip(a: std.mem.Allocator, query: []const u8, text: [:0]const u8) !enum { tripped, declined } {
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp);
    // `analyze` declines what does not parse, and so does every rule.
    const root = (try parseIn(lp, text)) orelse {
        std.debug.print("corpus query does not parse: {s}\n  {s}\n", .{ query, text });
        return error.TestUnexpectedResult;
    };
    stage_plan.prepareForUnparse(a, lp, root) catch |err| switch (err) {
        error.UnsupportedSyntax, error.SelectAliasRequired => return .declined,
        else => return err,
    };
    const first = try a.dupeSentinel(u8, std.mem.span(c.lp_ast_to_sql(root, lp) orelse return error.OutOfMemory), 0);
    const again = (try parseIn(lp, first)) orelse {
        std.debug.print("unparse does not parse back:\n  {s}\n  {s}\n", .{ query, first });
        return error.TestUnexpectedResult;
    };
    // The reparse holds its aliases quoted as printed, and its pinned names as aliases now.
    try stage_plan.prepareForUnparse(a, lp, again);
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
        for (pieces[0..n]) |piece| switch (try roundTrip(a, query, piece)) {
            .tripped => tripped += 1,
            .declined => declined += 1,
        };
    }
    std.debug.print("unparse corpus: {d} queries, {d} pieces round-tripped, {d} declined, {d} QUALIFY, {d} folded\n", .{
        seen, tripped, declined, qualify, folded,
    });
    try testing.expectEqual(@as(usize, 206), seen);
    try testing.expectEqual(@as(usize, 0), declined);
    try testing.expectEqual(seen + qualify, tripped);
}
