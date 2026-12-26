//! Query text admission shared by `core/expr/sql_parser.zig` and `spine/meaning/admit.zig`.
//!
//! Enforces thread stack headroom, C-arena parse memory budget, and expression nesting depth before anything walks
//! the parsed syntax tree.

const std = @import("std");
const build_options = @import("build_options");
const c = @import("liteparser_c");
const stack_guard = @import("../stack_guard.zig");
const ledger = @import("../ledger.zig");
const limits = @import("../limits.zig");
const remote_url = @import("../remote_url.zig");

pub threadlocal var diagnostic_fn: ?*const fn ([]const u8) void = null;

pub noinline fn diagnosticPrint(comptime fmt: []const u8, args: anytype) void {
    remote_url.redactPrintTo(diagnostic_fn, fmt, args);
}

/// Stack a parse must have left, beyond the guard's margin: the parser keeps its own stack on the heap and every walk
/// it makes is a loop, so what it takes is a fixed number of frames whatever the query (`stack_tests.zig` measures
/// it).
pub const parse_stack: usize = 64 << 10;

/// How the text of a query is admitted, beside the markers that say how to read it back: the depth its expressions may
/// reach and the memory its parse may hold. Passed by value from each entry point (not a threadlocal: libzpq's
/// `Runners` threads serve many requests), and given only for text a user wrote. A text zpq wrote itself, from a query
/// already admitted, takes none.
pub const Admit = struct {
    limits: limits.Limits = limits.default,
    /// The query's `max_memory`: what its text and its parse hold together. Null: the parse is not bounded, which only
    /// the two-argument convenience entries (`parseSqlPlan`, `parseSqlQuery`, `sql_windows.build`: tests) do. The CLI
    /// passes the query's `--max-memory`, or the available memory when it names none; the service and libzpq pass the
    /// request's budget; WASM passes the request's `max_memory`.
    max_memory: ?usize = null,
    /// What raises the depth limit where the query came from, which the refusal names.
    knob: Knob = .none,
    /// Optional diagnostic callback; when null, messages print to stderr directly.
    report: ?*const fn ([]const u8) void = null,

    pub const Knob = enum {
        /// No way to raise it: the WASM build, a test.
        none,
        /// `zpq query --max-expression-depth`.
        flag,
        /// `max_expression_depth` in libzpq's `zpq_open` options.
        option,
        /// The operator's `ZPQ_MAX_EXPRESSION_DEPTH`, for the service and the Lambda.
        setting,
    };
};

pub noinline fn emitRedacted(report: ?*const fn ([]const u8) void, comptime fmt: []const u8, args: anytype) void {
    var buffer: [8192]u8 = undefined;
    var shown: [8192]u8 = undefined;
    var fw: std.Io.Writer = .fixed(&buffer);
    fw.print(fmt, args) catch {};
    const text = remote_url.redactQueriesBuf(&shown, fw.buffered());
    if (report) |cb| cb(text) else std.debug.print("{s}", .{text});
}

fn emit(report: ?*const fn ([]const u8) void, comptime fmt: []const u8, args: anytype) void {
    emitRedacted(report, fmt, args);
}

/// The parser's memory comes and goes in blocks of its own. It can't handle a refusal, but it stops at the next
/// word once one of them was too much.
pub fn countBlock(ctx: ?*anyopaque, bytes: c.ptrdiff_t) callconv(.c) c_int {
    const charged: *ledger.Charged = @ptrCast(@alignCast(ctx.?));
    if (bytes > 0) return @intFromBool(!charged.count(@intCast(bytes)));
    charged.budget.release(@intCast(-bytes));
    return 0;
}

/// The one way into the C parser. A query that nests past the parser's own stack, or a parse on a thread with too
/// little stack left for it, is refused as `QueryTooDeep`, with a diagnostic that says which and what the limit is;
/// any other failure is null, with the parser's message in `error_msg`.
///
/// With `admit` (the text is a user's), a query whose expressions are deeper than `admit.limits.max_expression_depth`
/// is refused as `QueryTooDeep` too, and one whose text and parse hold more than `admit.max_memory` as
/// `ExceededMemoryBudget`, before anything reads the tree. The depth is measured after the parse, in one loop over the
/// tree, so what it admits costs no stack however long a chain is.
///
/// `forms`: 0, or `LP_ALL_FORMS` for a caller that refuses what it doesn't know in the tree. The others don't get the
/// forms listed there: their words are names, or a syntax error.
pub fn parseAll(
    sql: [*:0]const u8,
    lp_arena: *c.arena_t,
    error_msg: *[*c]const u8,
    admit: ?Admit,
    report: ?*const fn ([]const u8) void,
    forms: c_int,
) error{ QueryTooDeep, ExceededMemoryBudget, OutOfMemory }![*c]c.LpNodeList {
    if (comptime !build_options.enable_sql) unreachable;
    const out = report orelse if (admit) |a| a.report else null;
    // Where the thread's stack is unknown (WASI, a host's fiber), the parse's fixed need is not checked.
    if (stack_guard.stackLeft() != null) {
        const room = @frameAddress() -| stack_guard.Guard.start().floor;
        if (room < parse_stack) {
            emit(out, "sql: this thread has too little stack left to parse the query: {d} KiB may be used, and a parse needs {d} KiB\n", .{
                room / 1024, parse_stack / 1024,
            });
            return error.QueryTooDeep;
        }
    }
    if (admit) |a| if (a.max_memory) |budget| {
        // The parse draws from the budget as it builds the tree: the C arena counts the bytes it hands out and the
        // parser stops, between tokens, once they pass what is left. What the arena already holds counts first: a
        // second parse into one arena (a window query's QUALIFY, read after the query itself) draws on what the first
        // left, so two trees never hold twice the budget.
        const text = std.mem.len(sql);
        var held: usize = 0;
        c.arena_stats(lp_arena, &held, null, null);
        if (text + held >= budget) return error.ExceededMemoryBudget;
        c.arena_set_limit(lp_arena, budget - text - held);
    };
    var code: c_int = -1;
    const stmts = c.lp_parse_all_forms(sql, lp_arena, forms, error_msg, &code);
    if (stmts == null and code == c.LP_ERR_STACK_OVERFLOW) {
        emit(out, "sql: the query nests deeper than the parser reads: its stack holds {d} entries, and each level of\n" ++
            "  parentheses, calls, CASE or subqueries takes at least one\n", .{c.LP_PARSER_STACK_LIMIT});
        return error.QueryTooDeep;
    }
    if (stmts == null and code == c.LP_ERR_MEMORY_LIMIT) return error.ExceededMemoryBudget;
    if (stmts != null) if (admit) |a| try admitDepth(stmts, a, out);
    return stmts;
}

/// Refuses a parsed query whose expressions nest deeper than the limit, naming what raises it.
fn admitDepth(
    stmts: [*c]c.LpNodeList,
    admit: Admit,
    report: ?*const fn ([]const u8) void,
) error{ QueryTooDeep, OutOfMemory }!void {
    const list = stmts.*;
    var deepest: u64 = 0;
    for (0..@intCast(list.count)) |i| {
        const root = list.items[i] orelse continue;
        var levels: c_long = 0;
        if (c.lp_expr_depth(root, &levels) != 0) return error.OutOfMemory;
        deepest = @max(deepest, @as(u64, @intCast(levels)));
    }
    const depth = deepest + limits.Limits.expression_depth_offset;
    const limit = admit.limits.max_expression_depth;
    if (depth <= limit) return;
    const raise = switch (admit.knob) {
        .none => "",
        .flag => "; --max-expression-depth raises it",
        .option => "; the max_expression_depth option of zpq_open raises it",
        .setting => "; the operator's ZPQ_MAX_EXPRESSION_DEPTH setting raises it",
    };
    // DuckDB's own limit is the default's, and says so where it is still the one in force.
    const same = if (limit == limits.default.max_expression_depth) ", as DuckDB's is" else "";
    emit(
        report,
        "sql: the query's expressions are {d} levels deep and the limit is {d}{s}{s}\n",
        .{ depth, limit, same, raise },
    );
    return error.QueryTooDeep;
}

/// Past the comment that starts at `sql[at]`: `at` itself if none does, null if it is never closed.
pub fn commentEnd(sql: []const u8, at: usize) ?usize {
    const rest = sql[at..];
    if (std.mem.startsWith(u8, rest, "--")) return std.mem.indexOfScalarPos(u8, sql, at, '\n') orelse sql.len;
    if (!std.mem.startsWith(u8, rest, "/*")) return at;
    var depth: usize = 1;
    var i = at + 2;
    while (i + 1 < sql.len) {
        if (sql[i] == '/' and sql[i + 1] == '*') {
            depth += 1;
            i += 2;
        } else if (sql[i] == '*' and sql[i + 1] == '/') {
            depth -= 1;
            i += 2;
            if (depth == 0) return i;
        } else i += 1;
    }
    return null;
}

fn levelsOf(sql: [:0]const u8) !c_long {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const stmts = try parseAll(sql, lp_arena, &message, null, null, c.LP_ALL_FORMS);
    try std.testing.expect(stmts != null and stmts.*.count == 1);
    var levels: c_long = 0;
    try std.testing.expectEqual(@as(c_int, 0), c.lp_expr_depth(stmts.*.items[0], &levels));
    return levels;
}

fn chainSql(a: std.mem.Allocator, head: []const u8, link: []const u8, links: usize, tail: []const u8) ![:0]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, head);
    for (0..links) |_| try out.appendSlice(a, link);
    try out.appendSlice(a, tail);
    return out.toOwnedSliceSentinel(a, 0);
}

fn admitted(sql: [:0]const u8, admit: Admit, said: *std.ArrayList(u8)) !void {
    const Capture = struct {
        var out: ?*std.ArrayList(u8) = null;
        fn take(text: []const u8) void {
            out.?.appendSlice(std.testing.allocator, text) catch {};
        }
    };
    Capture.out = said;
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const stmts = try parseAll(sql, lp_arena, &message, admit, Capture.take, c.LP_ALL_FORMS);
    try std.testing.expect(stmts != null);
}

test "comments are skipped, nested block comments whole, and an open one is an error" {
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const cases = [_]struct { sql: [:0]const u8, plain: [:0]const u8 }{
        .{ .sql = "SELECT a /* x */ FROM t", .plain = "SELECT a FROM t" },
        .{ .sql = "SELECT a /* o /* i */ + 999 -- */ AS r FROM t", .plain = "SELECT a AS r FROM t" },
        .{ .sql = "SELECT a -- c /* d\nFROM t", .plain = "SELECT a\nFROM t" },
        .{ .sql = "SELECT '/* x */', \"--y\" FROM t", .plain = "SELECT '/* x */', \"--y\" FROM t" },
        .{ .sql = "SELECT a /*/ b */ + 1 FROM t", .plain = "SELECT a + 1 FROM t" },
    };
    for (cases) |case| {
        const got = try parseAll(case.sql, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        const want = try parseAll(case.plain, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(got != null and want != null);
        try std.testing.expect(c.lp_node_equal(got.*.items[0], want.*.items[0]) != 0);
    }
    for ([_][:0]const u8{ "SELECT a /* x FROM t", "SELECT a /* o /* i */ FROM t" }) |sql| {
        message = null;
        try std.testing.expect((try parseAll(sql, lp_arena, &message, null, null, c.LP_ALL_FORMS)) == null);
        try std.testing.expect(message != null);
    }
}

test "a query's depth counts expression nodes: a run of AND or OR once, a subquery six" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqual(@as(c_long, 1), try levelsOf("SELECT 1"));
    try std.testing.expectEqual(@as(c_long, 2), try levelsOf("SELECT 1 + 1"));
    try std.testing.expectEqual(@as(c_long, 1), try levelsOf("SELECT count(*)"));
    try std.testing.expectEqual(@as(c_long, 2), try levelsOf("SELECT sum(i)"));
    try std.testing.expectEqual(@as(c_long, 3), try levelsOf("SELECT ((1 + 1) + 1)"));
    try std.testing.expectEqual(
        @as(c_long, 994),
        try levelsOf(try chainSql(a, "SELECT 1", " + 1", 993, " AS x FROM t")),
    );
    try std.testing.expectEqual(
        @as(c_long, 994),
        try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i < 1", " + 1", 992, "")),
    );
    const terms = try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i = 1", " AND i = 1", 5_000, ""));
    try std.testing.expectEqual(@as(c_long, 3), terms);
    try std.testing.expectEqual(
        @as(c_long, 3),
        try levelsOf(try chainSql(a, "SELECT 1 FROM t WHERE i = 1", " OR i = 1", 5_000, "")),
    );
    try std.testing.expectEqual(
        @as(c_long, 4),
        try levelsOf("SELECT 1 FROM t WHERE i = 1 AND (i = 1 OR i = 2 OR i = 3)"),
    );
    try std.testing.expectEqual(
        @as(c_long, 5),
        try levelsOf("SELECT 1 FROM t WHERE i = 1 AND (i = 1 AND (i = 2 AND i = 3))"),
    );
    const plain = try levelsOf("SELECT 1 FROM t WHERE i < 1 + 1");
    try std.testing.expectEqual(@as(c_long, 3), plain);
    try std.testing.expectEqual(
        plain + 6,
        try levelsOf("SELECT 1 FROM t WHERE i IN (SELECT i FROM u WHERE i < 1 + 1)"),
    );
    try std.testing.expectEqual(
        plain + 6,
        try levelsOf("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE i < 1 + 1)"),
    );
    try std.testing.expectEqual(
        plain + 12,
        try levelsOf("SELECT 1 FROM t WHERE i IN (SELECT i FROM u WHERE i IN (SELECT i FROM v WHERE i < 1 + 1))"),
    );
    try std.testing.expectEqual(plain, try levelsOf("SELECT i FROM (SELECT i FROM t WHERE i < 1 + 1) d"));
    try std.testing.expectEqual(plain, try levelsOf("WITH c AS (SELECT i FROM t WHERE i < 1 + 1) SELECT i FROM c"));
    try std.testing.expectEqual(plain, try levelsOf("SELECT i FROM t UNION ALL SELECT i FROM t WHERE i < 1 + 1"));
}

test "the default limit admits a chain of 993 operators and refuses 994, in each clause, as DuckDB 2.0.1 does" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const Region = struct { name: []const u8, head: []const u8, link: []const u8, tail: []const u8, most: usize };
    const clauses = [_]Region{
        .{ .name = "select list", .head = "SELECT i", .link = " + i", .tail = " AS x FROM t", .most = 993 },
        .{ .name = "constants", .head = "SELECT 1", .link = " + 1", .tail = " AS x", .most = 993 },
        .{ .name = "concatenation", .head = "SELECT s", .link = " || s", .tail = " AS x FROM t", .most = 993 },
        .{ .name = "WHERE", .head = "SELECT 1 FROM t WHERE i < i", .link = " + i", .tail = "", .most = 992 },
        .{ .name = "GROUP BY", .head = "SELECT count(*) FROM t GROUP BY i", .link = " + i", .tail = "", .most = 993 },
        .{ .name = "ORDER BY", .head = "SELECT i FROM t ORDER BY i", .link = " + i", .tail = "", .most = 993 },
        .{
            .name = "ON",
            .head = "SELECT 1 FROM t a JOIN t b ON a.i = b.i + 1",
            .link = " + 1",
            .tail = "",
            .most = 991,
        },
        .{
            .name = "HAVING",
            .head = "SELECT i, count(*) FROM t GROUP BY i HAVING count(*) + 1",
            .link = " + 1",
            .tail = " > 0",
            .most = 991,
        },
    };
    for (clauses) |cl| {
        errdefer std.debug.print("clause {s}: its boundary is not {d} operators\n", .{ cl.name, cl.most });
        said.clearRetainingCapacity();
        try admitted(try chainSql(a, cl.head, cl.link, cl.most, cl.tail), .{}, &said);
        try std.testing.expectError(
            error.QueryTooDeep,
            admitted(try chainSql(a, cl.head, cl.link, cl.most + 1, cl.tail), .{}, &said),
        );
    }
}

test "the refusal names the query's depth, the limit and what raises it" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const sql = try chainSql(a, "SELECT 1", " + 1", 20_000, " AS x");
    const Case = struct { knob: Admit.Knob, limit: u32, text: []const u8 };
    const cases = [_]Case{
        .{
            .knob = .flag,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; " ++
                "--max-expression-depth raises it\n",
        },
        .{
            .knob = .option,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; the " ++
                "max_expression_depth option of zpq_open raises it\n",
        },
        .{
            .knob = .setting,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is; the " ++
                "operator's ZPQ_MAX_EXPRESSION_DEPTH setting raises it\n",
        },
        .{
            .knob = .none,
            .limit = 1000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 1000, as DuckDB's is\n",
        },
        .{
            .knob = .flag,
            .limit = 5000,
            .text = "sql: the query's expressions are 20007 levels deep and the limit is 5000; " ++
                "--max-expression-depth raises it\n",
        },
    };
    for (cases) |case| {
        said.clearRetainingCapacity();
        try std.testing.expectError(
            error.QueryTooDeep,
            admitted(sql, .{ .limits = .{ .max_expression_depth = case.limit }, .knob = case.knob }, &said),
        );
        try std.testing.expectEqualStrings(case.text, said.items);
    }
    said.clearRetainingCapacity();
    try admitted(sql, .{ .limits = .{ .max_expression_depth = 20_007 } }, &said);
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted(sql, .{ .limits = .{ .max_expression_depth = 20_006 } }, &said),
    );
    try admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 7 } }, &said);
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 6 } }, &said),
    );
    try std.testing.expectError(
        error.QueryTooDeep,
        admitted("SELECT 1", .{ .limits = .{ .max_expression_depth = 1 } }, &said),
    );
}

test "a text zpq wrote itself is not held to the limit, and a user's parse draws on the query's memory" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const sql = try chainSql(a, "SELECT 1", " + 1", 5_000, " AS x");
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    try std.testing.expect((try parseAll(sql, lp_arena, &message, null, null, c.LP_ALL_FORMS)) != null);
    errdefer std.debug.print("budget {d} of a text of {d}\n", .{ 64 << 20, sql.len });
    const deep: limits.Limits = .{ .max_expression_depth = 100_000 };
    try admitted(sql, .{ .limits = deep, .max_memory = 64 << 20 }, &said);
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = 64 << 10 }, &said),
    );
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = sql.len }, &said),
    );
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(sql, .{ .limits = deep, .max_memory = sql.len - 1 }, &said),
    );
    var long: std.ArrayList(u8) = .empty;
    try long.appendSlice(a, "SELECT 1");
    for (0..200_000) |_| try long.appendSlice(a, " + 1");
    try long.appendSlice(a, " AS x");
    const big = try a.dupeSentinel(u8, long.items, 0);
    const lp_small = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_small);
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        parseAll(big, lp_small, &message, .{ .limits = deep, .max_memory = big.len + (1 << 20) }, null, c.LP_ALL_FORMS),
    );
    var held: usize = 0;
    c.arena_stats(lp_small, &held, null, null);
    errdefer std.debug.print("the parse held {d} bytes under a limit of 1 MiB\n", .{held});
    try std.testing.expect(held < 4 << 20);
}

test "parseAll enforces admission before evaluation while leaving syntax errors to the parser message" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(std.testing.allocator);
    const Capture = struct {
        var out: ?*std.ArrayList(u8) = null;
        fn take(text: []const u8) void {
            out.?.appendSlice(std.testing.allocator, text) catch {};
        }
    };
    Capture.out = &said;
    const outer = try chainSql(a, "SELECT count(*) AS n FROM 't' WHERE id < 1", " + 1", 1_000, "");
    try std.testing.expectError(error.QueryTooDeep, admitted(outer, .{ .knob = .flag }, &said));
    try std.testing.expect(std.mem.indexOf(u8, said.items, "--max-expression-depth raises it") != null);
    try admitted(outer, .{ .limits = .{ .max_expression_depth = 2_000 } }, &said);
    try admitted("SELECT count(*) AS n FROM 't' WHERE id < 1 + 1", .{}, &said);
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        admitted(outer, .{ .limits = .{ .max_expression_depth = 2_000 }, .max_memory = 64 << 10 }, &said),
    );
    // Syntax errors return null with a parser message and emit no admission diagnostic.
    said.clearRetainingCapacity();
    for ([_][:0]const u8{ "SELEKT 1", "SELECT count(*) AS n FROM 't' WHERE" }) |bad| {
        const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer c.arena_destroy(lp_arena);
        var message: [*c]const u8 = null;
        try std.testing.expect((try parseAll(bad, lp_arena, &message, .{ .report = Capture.take }, null, c.LP_ALL_FORMS)) == null);
        try std.testing.expect(message != null);
    }
    try std.testing.expectEqual(@as(usize, 0), said.items.len);
}

test "parse_admit: emitRedacted prints what fits above 8 KiB and still scrubs inline SAS (P1-1)" {
    const Capture = struct {
        var bytes: [8192]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };

    const a = std.testing.allocator;
    const pad = try a.alloc(u8, 9000);
    defer a.free(pad);
    @memset(pad, 'x');

    // Over-8 KiB diagnostic is truncated to what fits rather than dropped.
    Capture.len = 0;
    emitRedacted(Capture.write, "sql parse error: near '{s}'\n", .{pad});
    try std.testing.expectEqual(@as(usize, 8192), Capture.len);
    try std.testing.expect(std.mem.startsWith(u8, Capture.bytes[0..Capture.len], "sql parse error: near 'xxxx"));

    // Over-8 KiB diagnostic with a signed URL still strips the comma-bearing SAS query.
    Capture.len = 0;
    const marker = "SAS_MARKER_DO_NOT_PRINT";
    emitRedacted(
        Capture.write,
        "sql parse error: near 'https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&spr=https,http&sig={s}' {s}\n",
        .{ marker, pad },
    );
    const out = Capture.bytes[0..Capture.len];
    try std.testing.expect(out.len > 4096);
    try std.testing.expect(std.mem.startsWith(u8, out, "sql parse error: near 'https://exampleaccount.blob.core.windows.net/c/a.parquet' xxx"));
    try std.testing.expect(std.mem.indexOf(u8, out, marker) == null);
}

test "the parser gives its later forms only to a caller who knows them" {
    const lp_arena = c.arena_create(16 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var message: [*c]const u8 = null;
    const clause = "SELECT a FROM t QUALIFY a > 1";
    try std.testing.expect((try parseAll(clause, lp_arena, &message, null, null, 0)) == null);
    const read = try parseAll(clause, lp_arena, &message, null, null, c.LP_ALL_FORMS);
    try std.testing.expect(read.*.items[0].*.u.select.qualify != null);
    for ([_][:0]const u8{
        "SELECT * EXCLUDE (a) FROM t",
        "SELECT COLUMNS(* EXCLUDE a REPLACE (b + 1 AS b) RENAME (b AS c)), t.* REPLACE (1 AS a) FROM t",
        "SELECT a FROM t OFFSET 2",
        "SELECT a FROM t ORDER BY a OFFSET 2 LIMIT 1",
        "SELECT DISTINCT ON (a) a, b FROM t",
        "(SELECT a FROM t) UNION ALL (SELECT a FROM t)",
        "SELECT a FROM ((SELECT a FROM t) UNION ALL SELECT a FROM t)",
        "SELECT a FROM t EXCEPT ALL SELECT a FROM t",
        "SELECT a FROM t UNION ALL BY NAME SELECT a FROM t",
        "SELECT x.a FROM t, LATERAL (SELECT t.a) x",
        "SELECT count(*) FROM t GROUP BY GROUPING SETS (a, ())",
        "SELECT sum(a,) FROM t",
        "SELECT count(*) FROM t GROUP BY ROLLUP ((a, b,))",
    }) |form| {
        errdefer std.debug.print("{s}\n", .{form});
        try std.testing.expect((try parseAll(form, lp_arena, &message, null, null, 0)) == null);
        const known = try parseAll(form, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(known != null);
        const root = known.*.items[0];
        const printed = c.lp_ast_to_sql(root, lp_arena) orelse return error.OutOfMemory;
        const again = try parseAll(printed, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(again != null and c.lp_node_equal(root, again.*.items[0]) != 0);
        try std.testing.expect(c.lp_node_equal(root, c.lp_node_clone(lp_arena, root)) != 0);
    }
    for ([_][:0]const u8{
        "SELECT qualify FROM t WHERE qualify > 1 GROUP BY qualify ORDER BY qualify DESC",
        "SELECT qualify.a, a qualify FROM t qualify",
        "SELECT a FROM t AS qualify JOIN u ON qualify.a = u.a",
        "SELECT offset, offset - 1 FROM t offset WHERE offset + 1 > 2 ORDER BY a, offset DESC LIMIT 1",
        "SELECT ALL offset - 1, substring(b FOR offset + 1) FROM t",
        "SELECT a * exclude, lateral, name, grouping sets FROM lateral",
        "SELECT (a), ((b)), (SELECT max(a) FROM t) FROM ((SELECT a FROM t) x JOIN u ON ((x.a) = (u.a)))",
    }) |names| {
        errdefer std.debug.print("{s}\n", .{names});
        const old = try parseAll(names, lp_arena, &message, null, null, 0);
        const new = try parseAll(names, lp_arena, &message, null, null, c.LP_ALL_FORMS);
        try std.testing.expect(old != null and new != null);
        try std.testing.expect(c.lp_node_equal(old.*.items[0], new.*.items[0]) != 0);
    }
}
