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
const limits = @import("../limits.zig");
const metadata = @import("../parquet/metadata.zig");
const schema = @import("../schema.zig");
const stack_guard = @import("../stack_guard.zig");
const sql_parser = @import("sql_parser.zig");
const sql_cte = @import("sql_cte.zig");
const sql_setops = @import("sql_setops.zig");
const sql_join = @import("sql_join.zig");
const sql_windows = @import("sql_windows.zig");

const Kind = enum { chain, nesting };

/// The limit raised as far as it goes, as `--max-expression-depth` raises it: only chains get longer.
const raised: sql_parser.Admit = .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } };
/// The limit as a user meets it: DuckDB's 1000.
const standard: sql_parser.Admit = .{};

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

/// A level of nesting may take this much stack: every walk a level passes through (parse, analysis, lowering, the
/// constant fold), together, in this build mode.
const nesting_ceiling: usize = if (builtin.mode == .debug) 16 << 10 else 2 << 10;
/// What a level of `wide` nesting may take: a nested subquery is a turn through `resolveJoin`, `resolveBuild` and
/// `peelSemis`, 4.7 KiB in a safe optimized build and 12.4 KiB in Debug on x86_64. The parser's stack ends the nesting
/// at 124 levels, so the most it can hold is a little over half a MiB in an optimized build, against the 4 MiB libzpq
/// keeps for a request it runs on the caller's thread. This catches a frame several times that, not a few bytes.
const wide_ceiling: usize = if (builtin.mode == .debug) 32 << 10 else 8 << 10;
/// A chain's stack may grow by this much from its smaller size to its larger: allocator and arena noise, not a frame a
/// link.
const chain_slack: usize = 4 << 10;
/// The sizes `deep` chains are read at, through the raised limit.
const deep_sizes: [2]usize = .{ 10_000, 100_000 };
/// Every shape flagged `deep` is read: a rename that dropped one from the list would otherwise pass for nothing.
const deep_count = 16;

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

/// What the join binder knows of its tables: `f` holds `fk` and `amt`, `d` holds `pk`, `grp` and `w`.
const Cols = struct {
    const of = [_][]const []const u8{ &.{ "fk", "amt" }, &.{ "pk", "grp", "w" } };
    fn has(_: *const anyopaque, table: usize, name: []const u8) bool {
        for (of[table]) |col| if (std.mem.eql(u8, col, name)) return true;
        return false;
    }
};

/// The table every nested subquery names, and its footer, read once: the binder asks for a footer at each level, and
/// one real file stands for all of them.
const nested_path = "ci/fixtures/parquet/nullable_mix.parquet";

const Footer = struct {
    var meta: ?*const schema.FileMetaData = null;
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    var unused: u8 = 0;

    fn ready() !void {
        if (meta != null) return;
        const a = arena.allocator();
        const bytes = try metadata.readFileSlice(nested_path, a);
        const opened = try a.create(schema.FileMetaData);
        opened.* = try metadata.open(a, bytes);
        meta = opened;
    }

    fn of(_: *const anyopaque, _: []const u8) anyerror!*const schema.FileMetaData {
        return meta.?;
    }

    fn schemas() sql_parser.Schemas {
        return .{ .ctx = &unused, .footer = of };
    }
};

/// What a read that answered shows of the walk under test.
const Facts = struct {
    /// Links or levels the plan shows it read.
    reached: usize = 0,
    /// Written as a chain where it must be: no parentheses.
    flat: bool = true,
};

fn planFacts(route: Route, p: sql_parser.ParsedQuery) Facts {
    const f = (p.syntax orelse return .{}).filter orelse return .{};
    return .{ .reached = switch (route) {
        .or_terms => if (f == .or_) f.or_.len -| 1 else 0,
        .and_terms => if (f == .and_) f.and_.len -| 1 else 0,
        .in_values => if (f == .in_list) f.in_list.values.len -| 1 else 0,
        .folded => if (f == .comparison) (std.fmt.parseInt(usize, f.comparison.value.text(), 10) catch 0) -| 1 else 0,
        else => 0,
    } };
}

fn windowFacts(shape: Shape, p: anytype) Facts {
    const written = if (shape.route == .items_flat) p.final_items else p.final_where;
    const token = switch (shape.route) {
        .qualify_or => " OR ",
        .qualify_and => " AND ",
        else => shape.link,
    };
    return .{ .reached = std.mem.count(u8, written, token), .flat = std.mem.indexOfScalar(u8, written, '(') == null };
}

fn joinFacts(route: Route, p: sql_join.Plan) Facts {
    return .{ .reached = switch (route) {
        .on_conjuncts => std.mem.count(u8, p.build_where orelse "", "w > 1"),
        .where_conjuncts => if (p.kind == .semi) std.mem.count(u8, p.probe_sql, "amt > 1") else 0,
        .or_branches => std.mem.count(u8, p.build_where orelse "", " OR "),
        else => 0,
    } };
}

/// Reads one query as the CLI's planner does, admitted as `admit` says where the entry takes it; a refusal by name is a
/// read too.
fn readWith(shape: Shape, a: std.mem.Allocator, sql: []const u8, admit: sql_parser.Admit) !Facts {
    switch (shape.via) {
        .plan => return planFacts(shape.route, try sql_parser.parseSqlPlanWith(a, sql, admit)),
        .cte => {
            const plan = (try sql_cte.plan(a, sql, "d")) orelse return .{};
            return .{ .reached = plan.stages.len };
        },
        .split => {
            const compound = (try sql_setops.split(a, sql)) orelse return .{};
            return .{ .reached = compound.leaves.len -| (if (shape.route == .group_branches) @as(usize, 2) else 1) };
        },
        .window => {
            var why: sql_windows.Refusal = .{};
            const text_z = try a.dupeSentinel(u8, sql, 0);
            return windowFacts(shape, try sql_windows.buildWith(a, text_z, &why, &.{"i"}, admit));
        },
        .tables => {
            const paths = (try sql_join.tablesAdmit(a, try a.dupeSentinel(u8, sql, 0), admit)) orelse return .{};
            return .{ .reached = paths.len -| 1 };
        },
        .join => {
            const t: sql_join.Tables = .{
                .paths = &.{ "f.parquet", "d.parquet" },
                .has = Cols.has,
                .rows = &.{ 1000, 100 },
                .ctx = undefined,
            };
            return joinFacts(shape.route, try sql_join.plan(a, try a.dupeSentinel(u8, sql, 0), t));
        },
        .subq => {
            const plan = try sql_parser.parseSqlJoinPlanRoot(a, sql, Footer.schemas(), null, admit);
            return .{ .reached = if (plan != null) 1 else 0 };
        },
    }
}

fn read(shape: Shape, sql: []const u8, admit: sql_parser.Admit, outcome: *?anyerror, facts: *Facts) void {
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    if (readWith(shape, arena.allocator(), sql, admit)) |f| {
        outcome.* = null;
        facts.* = f;
    } else |err| outcome.* = err;
}

fn quiet(_: []const u8) void {}

/// Whether a read got past the parse: an answer, or a refusal by a later walk.
fn readPastParse(outcome: ?anyerror) bool {
    const err = outcome orelse return true;
    return err != error.QueryTooDeep and err != error.SqlParseError;
}

fn tooDeep(outcome: ?anyerror) bool {
    const err = outcome orelse return false;
    return err == error.QueryTooDeep;
}

/// Whether a read ended as `expect` says.
fn ended(expect: Expect, outcome: ?anyerror) bool {
    return switch (expect) {
        .answers => outcome == null,
        .refuses => |want| if (outcome) |got| got == want else false,
    };
}

fn describe(outcome: ?anyerror) []const u8 {
    return if (outcome) |e| @errorName(e) else "answered";
}

const Marks = struct {
    shape: Shape,
    sizes: [2]usize,
    marks: [2]?usize = .{ null, null },
    outcomes: [2]?anyerror = .{ null, null },
    facts: [2]Facts = .{ .{}, .{} },
    failure: ?anyerror = null,

    fn run(self: *Marks) void {
        const saved = sql_parser.diagnostic_fn;
        sql_parser.diagnostic_fn = quiet;
        defer sql_parser.diagnostic_fn = saved;
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const small = text(arena.allocator(), self.shape, self.sizes[0]) catch |err| return self.fail(err);
        const large = text(arena.allocator(), self.shape, self.sizes[1]) catch |err| return self.fail(err);
        // Once first, so what a first read does once per thread is in neither mark.
        var warm: ?anyerror = null;
        var warm_facts: Facts = .{};
        read(self.shape, small, raised, &warm, &warm_facts);
        self.marks[0] = stack_guard.highWater(read, .{ self.shape, small, raised, &self.outcomes[0], &self.facts[0] });
        self.marks[1] = stack_guard.highWater(read, .{ self.shape, large, raised, &self.outcomes[1], &self.facts[1] });
    }

    fn fail(self: *Marks, err: anyerror) void {
        self.failure = err;
    }
};

/// Reads `shape` at `sizes` on a thread of its own and judges the stack it took and the route it took; false when it
/// fails.
fn measured(shape: Shape, sizes: [2]usize) !bool {
    var m: Marks = .{ .shape = shape, .sizes = sizes };
    // The thread's size only has to hold the read: nothing asserted depends on it.
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Marks.run, .{&m});
    t.join();
    if (m.failure) |err| return err;
    const lo = m.marks[0] orelse return error.TestUnexpectedResult;
    const hi = m.marks[1] orelse return error.TestUnexpectedResult;
    const grew = hi -| lo;
    const per = grew / ((sizes[1] - sizes[0]) * shape.levels);
    // Both sizes end as the shape says, and a refusal by the parse itself reads nothing after it, so it measures
    // nothing.
    var route = true;
    if (shape.route != .unchecked and shape.expect == .answers) {
        for (m.facts, sizes) |f, n| {
            if (f.reached != n or !f.flat) route = false;
        }
    }
    const same = ended(shape.expect, m.outcomes[0]) and ended(shape.expect, m.outcomes[1]) and
        readPastParse(m.outcomes[0]) and route;
    const ok = same and switch (shape.kind) {
        .chain => grew < chain_slack,
        .nesting => per < if (shape.wide) wide_ceiling else nesting_ceiling,
    };
    const report = std.c.getenv("ZPQ_STACK_REPORT") != null;
    if (!ok or report) std.debug.print(
        "stack: {s} {s} at {d} and {d}: {d} and {d} bytes, {d} a {s}{s}; {s}, {s}; reached {d} and {d}{s}\n",
        .{
            shape.name,                 @tagName(shape.kind),
            sizes[0],                   sizes[1],
            lo,                         hi,
            per,                        if (shape.kind == .chain) "link" else "level",
            if (ok) "" else " (FAILS)", describe(m.outcomes[0]),
            describe(m.outcomes[1]),    m.facts[0].reached,
            m.facts[1].reached,         if (route) "" else " (ROUTE)",
        },
    );
    return ok;
}

fn canMeasure() bool {
    return builtin.link_libc and (builtin.os.tag == .linux or builtin.os.tag.isDarwin());
}

test "the stack a query's read takes does not grow with its chains, and grows by at most a bounded frame a level" {
    if (!canMeasure()) return error.SkipZigTest;
    try Footer.ready();
    var failed = false;
    for (shapes) |shape| {
        if (!try measured(shape, shape.at())) failed = true;
    }
    if (failed) return error.TestUnexpectedResult;
}

test "at the raised limit, the stack a chain takes at 100,000 links is the stack it takes at 10,000" {
    if (!canMeasure()) return error.SkipZigTest;
    try Footer.ready();
    var failed = false;
    var counted: usize = 0;
    for (shapes) |shape| {
        if (!shape.deep) continue;
        counted += 1;
        if (!try measured(shape, deep_sizes)) failed = true;
    }
    try std.testing.expectEqual(@as(usize, deep_count), counted);
    if (failed) return error.TestUnexpectedResult;
}

test "at the default limit, the chains it counts are refused by name, and the other shapes are read as at the raised" {
    if (!canMeasure()) return error.SkipZigTest;
    try Footer.ready();
    const Standard = struct {
        failed: usize = 0,

        fn run(self: *@This()) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            for (shapes) |shape| {
                // Only the entries that admit a text have a limit to meet.
                if (shape.via == .cte or shape.via == .split or shape.via == .join) continue;
                var sizes: [4]usize = undefined;
                const n = if (shape.deep) blk: {
                    sizes = .{ shape.at()[0], shape.at()[1], deep_sizes[0], deep_sizes[1] };
                    break :blk sizes.len;
                } else blk: {
                    sizes[0..2].* = shape.at();
                    break :blk 2;
                };
                for (sizes[0..n]) |size| {
                    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
                    defer arena.deinit();
                    const sql = text(arena.allocator(), shape, size) catch return;
                    var outcome: ?anyerror = null;
                    var facts: Facts = .{};
                    read(shape, sql, standard, &outcome, &facts);
                    const right = if (shape.counted) tooDeep(outcome) else ended(shape.expect, outcome);
                    if (!right) {
                        std.debug.print("stack: {s} at {d}, default limit: {s} (counted: {})\n", .{
                            shape.name, size, describe(outcome), shape.counted,
                        });
                        self.failed += 1;
                    }
                }
            }
        }
    };
    var standard_run: Standard = .{};
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Standard.run, .{&standard_run});
    t.join();
    try std.testing.expectEqual(@as(usize, 0), standard_run.failed);
}

test "a join of 64 tables is read and one of 65 is refused as JoinTooManyTables, at any length past it" {
    if (!canMeasure()) return error.SkipZigTest;
    const Join = struct {
        outcomes: [4]?anyerror = @splat(null),
        tables: [4]usize = @splat(0),
        fn run(self: *@This()) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            const shape = for (shapes) |s| {
                if (std.mem.eql(u8, s.name, "JOIN list")) break s;
            } else unreachable;
            // A table and its joins: 64 tables is 63 joins.
            for ([_]usize{ 63, 64, 100, 5_000 }, 0..) |links, i| {
                var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
                defer arena.deinit();
                const sql = text(arena.allocator(), shape, links) catch return;
                var facts: Facts = .{};
                read(shape, sql, raised, &self.outcomes[i], &facts);
                self.tables[i] = facts.reached + 1;
            }
        }
    };
    try std.testing.expectEqual(@as(usize, 64), limits.default.join_tables);
    var join: Join = .{};
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Join.run, .{&join});
    t.join();
    try std.testing.expect(join.outcomes[0] == null);
    try std.testing.expectEqual(@as(usize, 64), join.tables[0]);
    for (join.outcomes[1..]) |outcome| try std.testing.expect(outcome != null and outcome.? == error.JoinTooManyTables);
}

/// The smallest size between `ok` (read without the refusal) and `refused` that `shape` is refused as `QueryTooDeep`
/// at, by bisection; what a receipt reports of where each nesting turns.
fn firstRefused(shape: Shape, ok: usize, refused: usize) usize {
    var lo = ok;
    var hi = refused;
    while (hi - lo > 1) {
        const mid = lo + (hi - lo) / 2;
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const sql = text(arena.allocator(), shape, mid) catch return 0;
        var outcome: ?anyerror = null;
        var facts: Facts = .{};
        read(shape, sql, raised, &outcome, &facts);
        if (tooDeep(outcome)) hi = mid else lo = mid;
    }
    return hi;
}

/// The sizes a nesting is stepped through: one level, then 50 to 1,050 in steps of 50.
const steps = blk: {
    var s: [22]usize = undefined;
    s[0] = 1;
    for (1..s.len) |i| s[i] = 50 * i;
    break :blk s;
};

test "nesting stepped from 1 to 1,050 levels answers at 1, settles, and turns to QueryTooDeep once, whatever reads it" {
    if (!canMeasure()) return error.SkipZigTest;
    try Footer.ready();
    const Stepped = struct {
        failed: usize = 0,

        fn run(self: *@This()) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            const report = std.c.getenv("ZPQ_STACK_REPORT") != null;
            for (shapes) |shape| {
                if (shape.kind != .nesting) continue;
                var outcomes: [steps.len]?anyerror = undefined;
                for (steps, &outcomes) |n, *outcome| {
                    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
                    defer arena.deinit();
                    const sql = text(arena.allocator(), shape, n) catch return;
                    var facts: Facts = .{};
                    read(shape, sql, raised, outcome, &facts);
                }
                // The first size at which the refusal by name comes, and from it on every size has it.
                const turn = for (outcomes, 0..) |o, i| {
                    if (tooDeep(o)) break i;
                } else steps.len;
                var right = turn > 1 and turn < steps.len and outcomes[0] == null;
                // Below the turn, the shape's own outcome (its plateau) at every step from 50.
                const plateau = shape.plateau orelse shape.expect;
                for (outcomes[1..@min(turn, steps.len)]) |o| right = right and ended(plateau, o);
                for (outcomes[@min(turn, steps.len)..]) |o| right = right and tooDeep(o);
                if (report or !right) {
                    std.debug.print("stack: {s}, stepped: {s} at 1; turns to QueryTooDeep at {d}", .{
                        shape.name, describe(outcomes[0]), if (turn < steps.len) steps[turn] else 0,
                    });
                    if (turn > 1) std.debug.print("; {s} from 50 to {d}", .{ describe(outcomes[1]), steps[turn - 1] });
                    if (report and turn > 1 and turn < steps.len) {
                        std.debug.print("; first refused at {d}", .{firstRefused(shape, steps[turn - 1], steps[turn])});
                    }
                    std.debug.print("{s}\n", .{if (right) "" else " (FAILS)"});
                }
                if (!right) self.failed += 1;
            }
        }
    };
    var stepped: Stepped = .{};
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Stepped.run, .{&stepped});
    t.join();
    try std.testing.expectEqual(@as(usize, 0), stepped.failed);
}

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

test "a parse with too little stack left is refused as QueryTooDeep, and one past the parser's stack too" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const Low = struct {
        /// Uses the stack down to `left` bytes, as measured, then parses there.
        fn descend(left: usize, out: *?anyerror) void {
            var pad: [4096]u8 = undefined;
            @memset(&pad, 1);
            std.mem.doNotOptimizeAway(&pad);
            if ((stack_guard.stackLeft() orelse 0) > left) return @call(.never_inline, descend, .{ left, out });
            const sql = sql_parser.parseSqlPlan(std.heap.page_allocator, "SELECT count(*) AS n FROM 't' WHERE i = 1");
            out.* = if (sql) |_| null else |err| err;
        }
        fn run(out: *?anyerror) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            descend(160 << 10, out);
        }
    };
    var out: ?anyerror = null;
    const t = try std.Thread.spawn(.{ .stack_size = 4 << 20 }, Low.run, .{&out});
    t.join();
    try std.testing.expectEqual(@as(?anyerror, error.QueryTooDeep), out);

    // Nesting past the parser's stack names the same refusal.
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const deep = try text(arena.allocator(), shapes[4], 1_100);
    try std.testing.expectError(error.QueryTooDeep, sql_parser.parseSqlPlan(arena.allocator(), deep));
    // The join binder's look at the tables refuses it too, rather than leave the next parser to read it again.
    const deep_z = try arena.allocator().dupeSentinel(u8, deep, 0);
    try std.testing.expectError(error.QueryTooDeep, @import("sql_join.zig").tables(arena.allocator(), deep_z));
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

test "a chain of 998 CTEs, DuckDB's own longest, plans on the stack the thread has, and a longer one is refused by name" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A Debug build's frames are several times a release build's: it may refuse a long chain, by name.
    if (sql_cte.plan(a, try cteChain(a, 998), "d")) |plan| {
        try std.testing.expectEqual(@as(usize, 998), plan.?.stages.len);
    } else |err| {
        try std.testing.expect(builtin.mode == .debug);
        try std.testing.expectEqual(error.QueryTooDeep, err);
        std.debug.print("stack: the 998-link CTE chain is refused by name in this Debug build\n", .{});
    }
    try std.testing.expectError(error.QueryTooDeep, sql_cte.plan(a, try cteChain(a, 1_001), "d"));
}

test "nesting past the parser's depth is refused by name, whatever reads it" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    try Footer.ready();
    const Refuse = struct {
        failed: ?[]const u8 = null,

        fn run(self: *@This()) void {
            const saved = sql_parser.diagnostic_fn;
            sql_parser.diagnostic_fn = quiet;
            defer sql_parser.diagnostic_fn = saved;
            for (shapes) |shape| {
                if (!shape.bounded) continue;
                var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
                defer arena.deinit();
                const small = text(arena.allocator(), shape, shape.at()[0]) catch return self.fail(shape);
                const large = text(arena.allocator(), shape, 1_100) catch return self.fail(shape);
                var shallow: ?anyerror = null;
                var deep: ?anyerror = null;
                var facts: Facts = .{};
                read(shape, small, raised, &shallow, &facts);
                read(shape, large, raised, &deep, &facts);
                if (tooDeep(shallow) or !tooDeep(deep)) return self.fail(shape);
            }
        }

        fn fail(self: *@This(), shape: Shape) void {
            self.failed = shape.name;
        }
    };
    // On a thread with room for the deepest of them, so the counter, not the stack, is what refuses.
    var refuse: Refuse = .{};
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Refuse.run, .{&refuse});
    t.join();
    if (refuse.failed) |name| {
        std.debug.print("stack: {s} is refused at its small size, or not refused at 1,100 levels\n", .{name});
        return error.TestUnexpectedResult;
    }
}
