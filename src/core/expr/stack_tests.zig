//! The differential stack test: how much stack a query's read takes as its chain grows longer or its nesting deeper,
//! measured on the stack the thread actually has. Each shape is read at two sizes on one thread, from a stack painted
//! from its measured low bound, and the two high-water marks are compared: a chain must cost no more stack at 10,000
//! links than at 1,000, and a level of nesting no more than a ceiling for the build mode. Neither number depends on the
//! thread's size, its TLS, the frames above the read or what else is linked, so a cached thread stack or an unrelated
//! change cannot move it; and it never asserts what a stack of some size admits.
//!
//! A mark means something only if the read took the route under test. So each shape also pins how its reads end (an
//! answer, or the refusal by name) and, where the plan shows it, how much of the query reached the plan and in what
//! form: every link of an OR chain in one flat list, a constant chain folded to its exact value, a QUALIFY chain
//! written as a chain, one stage a level. That is the matrix of STACK-SAFETY-070 §3.2, read at the planner entries;
//! `engine/stage_tests.zig` reads the staging walks beside them.
//!
//! Every mark is taken through the entry points with the depth limit raised as far as it goes (`raised`), so what is
//! measured is the walks, not the limit's refusal; a second test reads the chains that the limit counts at 10,000 and
//! 100,000 links, where `--max-expression-depth` lets a query go, and holds the stack they take to the same bound; a
//! third reads every shape at the default limit, to show which the limit counts. `ZPQ_STACK_REPORT=1` prints every
//! shape's numbers, so a receipt can be taken from a clean tree.
const std = @import("std");
const builtin = @import("builtin");
const stack_guard = @import("../stack_guard.zig");
const sql_parser = @import("sql_parser.zig");
const Kind = enum { chain, nesting };

/// What reads a shape's text: the one-SELECT parse, the CTE planner, the set-operation splitter, the window planner,
/// the join binder's two entries (`tables` for the FROM list, `plan` for the conditions), or the binder through its
/// subqueries (`subq`, which needs a table's footer).
const Via = enum { plan, cte, split, window, tables, join, subq };

/// How a shape's reads end, at both of its sizes.
const Expect = union(enum) { answers, refuses: anyerror };

/// What a read that answered must show of the walk under test: how many links or levels of the query reached the plan,
/// and, for the chains the window planner writes, that they were written as chains.
const Route = enum {
    /// Nothing is asserted of the plan.
    unchecked,
    /// The filter is one flat OR / AND list, or an IN list, holding every link.
    or_terms,
    and_terms,
    in_values,
    /// The filter is one comparison with the chain folded to its exact value.
    folded,
    /// One stage a level.
    stages,
    /// The splitter's branches, of a chain (a branch more than its links) and of parenthesized groups (two more).
    branches,
    group_branches,
    /// The window planner's QUALIFY predicate and select items, flat.
    qualify_or,
    qualify_and,
    items_flat,
    /// The join binder's conjuncts of an ON, of a WHERE beside an IN, and the branches of an OR on the build.
    on_conjuncts,
    where_conjuncts,
    or_branches,
};

const Shape = struct {
    name: []const u8,
    kind: Kind,
    head: []const u8,
    /// A chain's link, or a nesting level's opening.
    link: []const u8,
    /// Between a nesting's openings and its closings.
    core: []const u8 = "",
    /// A nesting level's closing.
    close: []const u8 = "",
    tail: []const u8 = "",
    /// The two sizes read; a nesting the parser's stack refuses by 400 levels is read at fewer.
    sizes: ?[2]usize = null,
    /// How its reads end at both sizes. A refusal is by a later walk than the parse: that leaves the walk under test
    /// measured, and which walk refused is what is pinned.
    expect: Expect = .answers,
    /// How a nesting ends between 50 levels and the depth the parser refuses, where that is not how it ends at its
    /// sizes (a lowering's 32-level cap, for a nesting read at 8 and 28 levels).
    plateau: ?Expect = null,
    /// What the plan must show of a read that answered.
    route: Route = .unchecked,
    /// The depth limit counts the shape: at the default limit it is refused as `QueryTooDeep`.
    counted: bool = false,
    /// Levels of nesting a link opens.
    levels: usize = 1,
    /// A level is a turn through several of the binder's walks, so it may take up to `wide_ceiling`, not
    /// `nesting_ceiling`.
    wide: bool = false,
    /// Which walk reads it.
    via: Via = .plan,
    /// Refused as `QueryTooDeep` by a depth counter of its own, past 1,000 levels.
    bounded: bool = false,
    /// Writes the text of `n` links itself, where each link names the last.
    gen: ?*const fn (std.mem.Allocator, usize) std.mem.Allocator.Error![]u8 = null,
    /// A chain `--max-expression-depth` lets grow past 1,000 links (one that adds to the depth, and the flat runs that
    /// do not), read again at `deep_sizes`.
    deep: bool = false,

    fn at(self: Shape) [2]usize {
        return self.sizes orelse switch (self.kind) {
            .chain => .{ 1_000, 10_000 },
            .nesting => .{ 200, 400 },
        };
    }
};

const where = "SELECT count(*) AS n FROM 't' WHERE ";

const too_deep: Expect = .{ .refuses = error.ExpressionTooDeep };

// The first shapes keep their places: other tests in this file read them by index.
const shapes = [_]Shape{
    .{ .name = "IN list", .kind = .chain, .head = where ++ "i IN (0", .link = ", 1", .tail = ")", .route = .in_values },
    .{
        .name = "CASE arms",
        .kind = .chain,
        .head = "SELECT CASE",
        .link = " WHEN i = 1 THEN 1",
        .tail = " ELSE 0 END AS x FROM 't'",
    },
    .{ .name = "call arguments", .kind = .chain, .head = where ++ "coalesce(i", .link = ", 1", .tail = ") > 0" },
    .{ .name = "select list", .kind = .chain, .head = "SELECT i AS c0", .link = ", i + 1", .tail = " FROM 't'" },
    .{ .name = "parentheses", .kind = .nesting, .head = where, .link = "(", .core = "i = 1", .close = ")" },
    .{ .name = "NOT", .kind = .nesting, .head = where, .link = "NOT (", .core = "i = 1", .close = ")" },
    .{
        .name = "OR group",
        .kind = .nesting,
        .head = where,
        .link = "i = 1 OR (",
        .core = "i = 1",
        .close = ")",
        .sizes = .{ 150, 300 },
        .route = .or_terms,
    },
    .{
        .name = "AND group",
        .kind = .nesting,
        .head = where,
        .link = "i > 0 AND (",
        .core = "i = 1",
        .close = ")",
        .sizes = .{ 150, 300 },
        .route = .and_terms,
    },
    .{ .name = "constant group", .kind = .nesting, .head = where ++ "i < ", .link = "-(", .core = "1", .close = ")" },
    .{
        .name = "call",
        .kind = .nesting,
        .expect = too_deep,
        .head = where,
        .link = "abs(",
        .core = "i",
        .close = ")",
        .tail = " > 0",
        .sizes = .{ 150, 300 },
    },
    // Within the lowering's 32-level caps, so the expression and filter lowering recurse at every level too.
    .{
        .name = "lowered call",
        .kind = .nesting,
        .plateau = too_deep,
        .head = "SELECT ",
        .link = "abs(",
        .core = "i",
        .close = ")",
        .tail = " AS x FROM 't'",
        .sizes = .{ 8, 28 },
    },
    .{
        .name = "lowered AND/OR",
        .kind = .nesting,
        .plateau = .{ .refuses = error.FilterTooDeep },
        .head = where,
        .link = "i = 1 OR (i > 0 AND (",
        .core = "i = 1",
        .close = "))",
        .sizes = .{ 4, 14 },
        .levels = 2,
    },
    // The text rewrites, the CTE planner and the set-operation splitter recurse on nesting, behind a counter.
    .{
        .name = "POSITION",
        .kind = .nesting,
        .expect = too_deep,
        .bounded = true,
        .head = where,
        .link = "position('a' IN ",
        .core = "s",
        .close = ")",
        .tail = " > 0",
        .sizes = .{ 100, 200 },
    },
    .{
        .name = "TRY_CAST",
        .kind = .nesting,
        .expect = too_deep,
        .bounded = true,
        .head = where,
        .link = "TRY_CAST(",
        .core = "i",
        .close = " AS BIGINT)",
        .tail = " > 0",
        .sizes = .{ 100, 200 },
    },
    .{
        .name = "derived tables",
        .kind = .nesting,
        .bounded = true,
        .via = .cte,
        .route = .stages,
        .head = "SELECT i FROM ",
        .link = "(SELECT i FROM ",
        .core = "'t'",
        .close = ")",
    },
    .{
        .name = "CTE chain",
        .kind = .nesting,
        .bounded = true,
        .via = .cte,
        .route = .stages,
        .gen = cteChain,
        .head = "",
        .link = "",
    },
    .{
        .name = "set operation groups",
        .kind = .nesting,
        .bounded = true,
        .via = .split,
        .route = .group_branches,
        .head = "SELECT 3 UNION ",
        .link = "(",
        .core = "SELECT 1",
        .close = " UNION SELECT 3)",
    },
    .{
        .name = "OR chain",
        .kind = .chain,
        .deep = true,
        .route = .or_terms,
        .head = where ++ "i = 1",
        .link = " OR i = 1",
    },
    .{
        .name = "AND chain",
        .kind = .chain,
        .deep = true,
        .route = .and_terms,
        .head = where ++ "i > 0",
        .link = " AND i > 0",
    },
    // The chain is folded to its value: a link of 1 adds 1 to the first term's 1.
    .{
        .name = "constant sum",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .route = .folded,
        .head = where ++ "i < 1",
        .link = " + 1",
    },
    .{
        .name = "constant sum before GROUP BY ALL keys",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .expect = too_deep,
        .head = "SELECT 1",
        .link = " + 1",
        .tail = " AS k, i, count(*) AS n FROM 't' GROUP BY ALL",
    },
    .{
        .name = "column sum",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .expect = too_deep,
        .head = where ++ "i < 1",
        .link = " + i",
    },
    .{
        .name = "IS NOT NULL chain",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .expect = .{ .refuses = error.ExpressionInPredicate },
        .head = where ++ "i",
        .link = " IS NOT NULL",
    },
    .{
        .name = "COLLATE chain",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .expect = .{ .refuses = error.UnexpectedChar },
        .head = where ++ "s",
        .link = " COLLATE nocase",
        .tail = " = 'a'",
    },
    .{
        .name = "concat chain",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .expect = .{ .refuses = error.BadValue },
        .head = where ++ "s = 'a'",
        .link = " || 'a'",
    },
    // Operands that nest off the chain, through analysis and lowering.
    .{
        .name = "sum operand",
        .kind = .nesting,
        .expect = too_deep,
        .head = "SELECT ",
        .link = "i + (",
        .core = "i",
        .close = ")",
        .tail = " AS x FROM 't'",
        .sizes = .{ 150, 300 },
    },
    // The window planner: a chain of one operator is written as a chain, and what is nested is bounded.
    .{
        .name = "QUALIFY OR chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .route = .qualify_or,
        .head = qualify ++ "r = 1",
        .link = " OR r = 1",
    },
    .{
        .name = "QUALIFY AND chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .route = .qualify_and,
        .head = qualify ++ "r > 0",
        .link = " AND r > 0",
    },
    .{
        .name = "window sum chain",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .via = .window,
        .route = .items_flat,
        .head = "SELECT sum(i) OVER ()",
        .link = " + 1",
        .tail = " AS s FROM 't'",
    },
    .{
        .name = "window concat chain",
        .kind = .chain,
        .deep = true,
        .counted = true,
        .via = .window,
        .route = .items_flat,
        .head = "SELECT min(s) OVER ()",
        .link = " || 'a'",
        .tail = " AS s FROM 't'",
    },
    .{
        .name = "window sum operands",
        .kind = .nesting,
        .via = .window,
        .head = "SELECT ",
        .link = "sum(i) OVER () + (",
        .core = "sum(i) OVER ()",
        .close = ")",
        .tail = " AS s FROM 't'",
        .sizes = .{ 100, 200 },
    },
    // The join binder: a FROM list refused past 64 tables, a long ON, and an IN deep in a long WHERE.
    .{
        .name = "JOIN list",
        .kind = .chain,
        .via = .tables,
        .expect = .{ .refuses = error.JoinTooManyTables },
        .head = "SELECT count(*) AS n FROM 'f.parquet' f",
        .link = " JOIN 'd.parquet' d ON f.fk = d.pk",
    },
    .{
        .name = "ON conjuncts",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .route = .on_conjuncts,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f JOIN 'd.parquet' d ON f.fk = d.pk",
        .link = " AND d.w > 1",
    },
    .{
        .name = "WHERE conjuncts before an IN",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .route = .where_conjuncts,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f WHERE ",
        .link = "f.amt > 1 AND ",
        .tail = "f.fk IN (SELECT pk FROM 'd.parquet')",
    },
    .{
        .name = "OR branches",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .route = .or_branches,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f, 'd.parquet' d WHERE f.fk = d.pk AND (d.w > 1",
        .link = " OR d.w > 1",
        .tail = ")",
    },
    // STACK-SAFETY-070 §3.2 groups 7 and 8, which the shapes above lacked: a long UNION ALL, the other casts and
    // subqueries that nest, and the binder's own turn through nested subqueries.
    .{
        .name = "UNION ALL branches",
        .kind = .chain,
        .deep = true,
        .via = .split,
        .route = .branches,
        .sizes = .{ 250, 2_500 },
        .head = "SELECT 1",
        .link = " UNION ALL SELECT 1",
    },
    .{
        .name = "CAST",
        .kind = .nesting,
        .expect = too_deep,
        .head = where,
        .link = "CAST(",
        .core = "i",
        .close = " AS BIGINT)",
        .tail = " > 0",
        .sizes = .{ 150, 300 },
    },
    .{
        .name = "parenthesized subquery",
        .kind = .nesting,
        .bounded = true,
        .via = .cte,
        .head = "",
        .link = "(",
        .core = "SELECT i FROM 't'",
        .close = ")",
    },
    .{
        .name = "nested IN subquery",
        .kind = .nesting,
        .wide = true,
        .bounded = true,
        .via = .subq,
        .head = "SELECT count(*) AS n FROM '" ++ nested_path ++ "' WHERE ",
        .link = "id IN (SELECT id FROM '" ++ nested_path ++ "' WHERE ",
        .core = "id > 0",
        .close = ")",
        .sizes = .{ 50, 100 },
    },
};

const qualify = "SELECT i, rank() OVER (ORDER BY i) AS r FROM 't' QUALIFY ";

/// A chain's stack may grow by this much from its smaller size to its larger: allocator and arena noise, not a frame a
/// link.
const chain_slack: usize = 4 << 10;
/// `WITH c0 AS (...), c1 AS (SELECT i FROM c0), ... SELECT i FROM c<n-1>`: each CTE reads the last, so the planner
/// reads the query's CTE from inside the one before it, `n` levels deep.
fn cteChain(a: std.mem.Allocator, n: usize) std.mem.Allocator.Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "WITH c0 AS (SELECT i FROM 't')");
    for (1..n) |k| try out.print(a, ", c{d} AS (SELECT i FROM c{d})", .{ k, k - 1 });
    try out.print(a, " SELECT i FROM c{d}", .{n - 1});
    return out.toOwnedSlice(a);
}

fn text(a: std.mem.Allocator, shape: Shape, n: usize) ![]u8 {
    if (shape.gen) |gen| return gen(a, n);
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, shape.head);
    for (0..n) |_| try out.appendSlice(a, shape.link);
    try out.appendSlice(a, shape.core);
    for (0..n) |_| try out.appendSlice(a, shape.close);
    try out.appendSlice(a, shape.tail);
    return out.toOwnedSlice(a);
}

/// The table every nested subquery names, and its footer, read once: the binder asks for a footer at each level, and
/// one real file stands for all of them.
const nested_path = "ci/fixtures/parquet/nullable_mix.parquet";

fn quiet(_: []const u8) void {}

test "a parse needs a fixed stack whatever the query, within what the wrapper keeps" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const c = @import("liteparser_c");
    const Parse = struct {
        fn once(sql: [:0]const u8) void {
            const lp = c.arena_create(64 * 1024) orelse return;
            defer c.arena_destroy(lp);
            var msg: [*c]const u8 = null;
            _ = sql_parser.parseAll(sql.ptr, lp, &msg, null) catch {};
        }
        fn marks(out: *[2]?usize) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const short = a.dupeSentinel(u8, "SELECT 1", 0) catch return;
            const deep = a.dupeSentinel(u8, text(a, shapes[5], 300) catch return, 0) catch return;
            once(short);
            out[0] = stack_guard.highWater(once, .{short});
            out[1] = stack_guard.highWater(once, .{deep});
        }
    };
    var marks: [2]?usize = .{ null, null };
    const t = try std.Thread.spawn(.{ .stack_size = 16 << 20 }, Parse.marks, .{&marks});
    t.join();
    for (marks) |m| try std.testing.expect(m.? < sql_parser.parse_stack);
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
