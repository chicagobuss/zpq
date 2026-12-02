//! The differential stack test: how much stack a query's read takes as its chain grows longer or its nesting deeper,
//! measured on the stack the thread actually has. Each shape is read at two sizes on one thread, from a stack painted
//! from its measured low bound, and the two high-water marks are compared: a chain must cost no more stack at 10,000
//! links than at 1,000, and a level of nesting no more than a ceiling for the build mode. Neither number depends on the
//! thread's size, its TLS, the frames above the read or what else is linked, so a cached thread stack or an unrelated
//! change cannot move it; and it never asserts what a stack of some size admits.
//!
//! Every read goes through the entry points with the depth limit raised as far as it goes (`raised`), so what is
//! measured is the walks, not the limit's refusal; a second test reads the chains that the limit counts at 10,000 and
//! 100,000 links, where `--max-expression-depth` lets a query go, and holds the stack they take to the same bound.
//! `ZPQ_STACK_REPORT=1` prints every shape's numbers, so a receipt can be taken from a clean tree.
const std = @import("std");
const builtin = @import("builtin");
const stack_guard = @import("../stack_guard.zig");
const sql_parser = @import("sql_parser.zig");
const sql_cte = @import("sql_cte.zig");
const sql_setops = @import("sql_setops.zig");
const sql_join = @import("sql_join.zig");
const sql_windows = @import("sql_windows.zig");

const Kind = enum { chain, nesting };

/// The limit raised past anything a test reads, as `--max-expression-depth` raises it: only chains get longer.
const raised: sql_parser.Admit = .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } };

/// What reads a shape's text: the one-SELECT parse, the CTE planner, the set-operation splitter, the window planner, or
/// the join binder's two entries (`tables` for the FROM list, `plan` for the conditions).
const Via = enum { plan, cte, split, window, tables, join };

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
    /// Both sizes must answer, not only agree: a refusal by a later walk would leave the one under test unmeasured.
    answers: bool = false,
    /// Levels of nesting a link opens.
    levels: usize = 1,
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

const shapes = [_]Shape{
    .{ .name = "IN list", .kind = .chain, .head = where ++ "i IN (0", .link = ", 1", .tail = ")" },
    .{ .name = "CASE arms", .kind = .chain, .head = "SELECT CASE", .link = " WHEN i = 1 THEN 1", .tail = " ELSE 0 END AS x FROM 't'" },
    .{ .name = "call arguments", .kind = .chain, .head = where ++ "coalesce(i", .link = ", 1", .tail = ") > 0" },
    .{ .name = "select list", .kind = .chain, .head = "SELECT i AS c0", .link = ", i + 1", .tail = " FROM 't'" },
    .{ .name = "parentheses", .kind = .nesting, .head = where, .link = "(", .core = "i = 1", .close = ")" },
    .{ .name = "NOT", .kind = .nesting, .head = where, .link = "NOT (", .core = "i = 1", .close = ")" },
    .{ .name = "OR group", .kind = .nesting, .head = where, .link = "i = 1 OR (", .core = "i = 1", .close = ")", .sizes = .{ 150, 300 } },
    .{ .name = "AND group", .kind = .nesting, .head = where, .link = "i > 0 AND (", .core = "i = 1", .close = ")", .sizes = .{ 150, 300 } },
    .{ .name = "constant group", .kind = .nesting, .head = where ++ "i < ", .link = "-(", .core = "1", .close = ")" },
    .{ .name = "call", .kind = .nesting, .head = where, .link = "abs(", .core = "i", .close = ")", .tail = " > 0", .sizes = .{ 150, 300 } },
    // Within the lowering's 32-level caps, so the expression and filter lowering recurse at every level too.
    .{ .name = "lowered call", .kind = .nesting, .head = "SELECT ", .link = "abs(", .core = "i", .close = ")", .tail = " AS x FROM 't'", .sizes = .{ 8, 28 } },
    .{ .name = "lowered AND/OR", .kind = .nesting, .head = where, .link = "i = 1 OR (i > 0 AND (", .core = "i = 1", .close = "))", .sizes = .{ 4, 14 }, .levels = 2 },
    // The text rewrites, the CTE planner and the set-operation splitter recurse on nesting, behind a counter.
    .{ .name = "POSITION", .kind = .nesting, .bounded = true, .head = where, .link = "position('a' IN ", .core = "s", .close = ")", .tail = " > 0", .sizes = .{ 100, 200 } },
    .{ .name = "TRY_CAST", .kind = .nesting, .bounded = true, .head = where, .link = "TRY_CAST(", .core = "i", .close = " AS BIGINT)", .tail = " > 0", .sizes = .{ 100, 200 } },
    .{ .name = "derived tables", .kind = .nesting, .bounded = true, .via = .cte, .head = "SELECT i FROM ", .link = "(SELECT i FROM ", .core = "'t'", .close = ")" },
    .{ .name = "CTE chain", .kind = .nesting, .bounded = true, .via = .cte, .gen = cteChain, .head = "", .link = "" },
    .{ .name = "set operation groups", .kind = .nesting, .bounded = true, .via = .split, .head = "SELECT 3 UNION ", .link = "(", .core = "SELECT 1", .close = " UNION SELECT 3)" },
    .{ .name = "OR chain", .kind = .chain, .deep = true, .head = where ++ "i = 1", .link = " OR i = 1" },
    .{ .name = "AND chain", .kind = .chain, .deep = true, .head = where ++ "i > 0", .link = " AND i > 0" },
    .{
        .name = "constant sum",
        .kind = .chain,
        .deep = true,
        .head = where ++ "i < 1",
        .link = " + 1",
        .answers = true,
    },
    .{
        .name = "constant sum before GROUP BY ALL keys",
        .kind = .chain,
        .deep = true,
        .head = "SELECT 1",
        .link = " + 1",
        .tail = " AS k, i, count(*) AS n FROM 't' GROUP BY ALL",
    },
    .{ .name = "column sum", .kind = .chain, .deep = true, .head = where ++ "i < 1", .link = " + i" },
    .{ .name = "IS NOT NULL chain", .kind = .chain, .deep = true, .head = where ++ "i", .link = " IS NOT NULL" },
    .{
        .name = "COLLATE chain",
        .kind = .chain,
        .deep = true,
        .head = where ++ "s",
        .link = " COLLATE nocase",
        .tail = " = 'a'",
    },
    .{ .name = "concat chain", .kind = .chain, .deep = true, .head = where ++ "s = 'a'", .link = " || 'a'" },
    // Operands that nest off the chain, through analysis and lowering.
    .{ .name = "sum operand", .kind = .nesting, .head = "SELECT ", .link = "i + (", .core = "i", .close = ")", .tail = " AS x FROM 't'", .sizes = .{ 150, 300 } },
    // The window planner: a chain of one operator is written as a chain, and what is nested is bounded.
    .{
        .name = "QUALIFY OR chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .answers = true,
        .head = qualify ++ "r = 1",
        .link = " OR r = 1",
    },
    .{
        .name = "QUALIFY AND chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .answers = true,
        .head = qualify ++ "r > 0",
        .link = " AND r > 0",
    },
    .{
        .name = "window sum chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .answers = true,
        .head = "SELECT sum(i) OVER ()",
        .link = " + 1",
        .tail = " AS s FROM 't'",
    },
    .{
        .name = "window concat chain",
        .kind = .chain,
        .deep = true,
        .via = .window,
        .answers = true,
        .head = "SELECT min(s) OVER ()",
        .link = " || 'a'",
        .tail = " AS s FROM 't'",
    },
    .{ .name = "window sum operands", .kind = .nesting, .via = .window, .answers = true, .head = "SELECT ", .link = "sum(i) OVER () + (", .core = "sum(i) OVER ()", .close = ")", .tail = " AS s FROM 't'", .sizes = .{ 100, 200 } },
    // The join binder: a FROM list refused past 64 tables, a long ON, and an IN deep in a long WHERE.
    .{ .name = "JOIN list", .kind = .chain, .via = .tables, .head = "SELECT count(*) AS n FROM 'f.parquet' f", .link = " JOIN 'd.parquet' d ON f.fk = d.pk" },
    .{
        .name = "ON conjuncts",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .answers = true,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f JOIN 'd.parquet' d ON f.fk = d.pk",
        .link = " AND d.w > 1",
    },
    .{
        .name = "WHERE conjuncts before an IN",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .answers = true,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f WHERE ",
        .link = "f.amt > 1 AND ",
        .tail = "f.fk IN (SELECT pk FROM 'd.parquet')",
    },
    .{
        .name = "OR branches",
        .kind = .chain,
        .deep = true,
        .via = .join,
        .answers = true,
        .head = "SELECT count(*) AS n FROM 'f.parquet' f, 'd.parquet' d WHERE f.fk = d.pk AND (d.w > 1",
        .link = " OR d.w > 1",
        .tail = ")",
    },
};

const qualify = "SELECT i, rank() OVER (ORDER BY i) AS r FROM 't' QUALIFY ";

/// A level of nesting may take this much stack: every walk a level passes through (parse, analysis, lowering, the
/// constant fold), together, in this build mode.
const nesting_ceiling: usize = if (builtin.mode == .debug) 16 << 10 else 2 << 10;
/// A chain's stack may grow by this much from its smaller size to its larger: allocator and arena noise, not a frame a
/// link.
const chain_slack: usize = 4 << 10;
/// The sizes `deep` chains are read at, through the raised limit.
const deep_sizes: [2]usize = .{ 10_000, 100_000 };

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

/// Reads one query as the CLI's planner does; a refusal by name is a read too.
fn read(via: Via, sql: []const u8, outcome: *?anyerror) void {
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    outcome.* = if (readWith(via, a, sql)) |_| null else |err| err;
}

fn readWith(via: Via, a: std.mem.Allocator, sql: []const u8) !void {
    switch (via) {
        .plan => _ = try sql_parser.parseSqlPlanWith(a, sql, raised),
        .cte => _ = try sql_cte.plan(a, sql, "d"),
        .split => _ = try sql_setops.split(a, sql),
        .window => {
            var why: sql_windows.Refusal = .{};
            _ = try sql_windows.buildWith(a, try a.dupeSentinel(u8, sql, 0), &why, &.{"i"}, raised);
        },
        .tables => _ = try sql_join.tablesAdmit(a, try a.dupeSentinel(u8, sql, 0), raised),
        .join => {
            const t: sql_join.Tables = .{ .paths = &.{ "f.parquet", "d.parquet" }, .has = Cols.has, .rows = &.{ 1000, 100 }, .ctx = undefined };
            _ = try sql_join.plan(a, try a.dupeSentinel(u8, sql, 0), t);
        },
    }
}

fn quiet(_: []const u8) void {}

/// Whether a read got past the parse: an answer, or a refusal by a later walk.
fn readPastParse(outcome: ?anyerror) bool {
    const err = outcome orelse return true;
    return err != error.QueryTooDeep and err != error.SqlParseError;
}

/// Whether two reads ended the same way. Not `==` on the optionals: Zig 0.17.1's self-hosted x86_64 backend compares a
/// `?anyerror` pair by bytes it never wrote, in Debug builds.
fn sameOutcome(a: ?anyerror, b: ?anyerror) bool {
    const x = a orelse return b == null;
    const y = b orelse return false;
    return x == y;
}

fn tooDeep(outcome: ?anyerror) bool {
    const err = outcome orelse return false;
    return err == error.QueryTooDeep;
}

const Marks = struct {
    shape: Shape,
    sizes: [2]usize,
    marks: [2]?usize = .{ null, null },
    outcomes: [2]?anyerror = .{ null, null },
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
        read(self.shape.via, small, &warm);
        self.marks[0] = stack_guard.highWater(read, .{ self.shape.via, small, &self.outcomes[0] });
        self.marks[1] = stack_guard.highWater(read, .{ self.shape.via, large, &self.outcomes[1] });
    }

    fn fail(self: *Marks, err: anyerror) void {
        self.failure = err;
    }
};

/// Reads `shape` at `sizes` on a thread of its own and judges the stack it took; false when it fails.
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
    // Both sizes take one path, or the marks compare two different reads; and a refusal by the parse itself
    // reads nothing after it, so it measures nothing.
    const same = sameOutcome(m.outcomes[0], m.outcomes[1]) and readPastParse(m.outcomes[0]) and
        (!shape.answers or m.outcomes[0] == null);
    const ok = same and switch (shape.kind) {
        .chain => grew < chain_slack,
        .nesting => per < nesting_ceiling,
    };
    const report = std.c.getenv("ZPQ_STACK_REPORT") != null;
    if (!ok or report) std.debug.print("stack: {s} {s} at {d} and {d}: {d} and {d} bytes, {d} a {s}{s}; {s}, {s}\n", .{
        shape.name,                                           @tagName(shape.kind),
        sizes[0],                                             sizes[1],
        lo,                                                   hi,
        per,                                                  if (shape.kind == .chain) "link" else "level",
        if (ok) "" else " (FAILS)",                           if (m.outcomes[0]) |e| @errorName(e) else "answered",
        if (m.outcomes[1]) |e| @errorName(e) else "answered",
    });
    return ok;
}

test "the stack a query's read takes does not grow with its chains, and grows by at most a bounded frame a level" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    var failed = false;
    for (shapes) |shape| {
        if (!try measured(shape, shape.at())) failed = true;
    }
    if (failed) return error.TestUnexpectedResult;
}

test "at the raised limit, the stack a chain takes at 100,000 links is the stack it takes at 10,000" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    var failed = false;
    var counted: usize = 0;
    for (shapes) |shape| {
        if (!shape.deep) continue;
        counted += 1;
        if (!try measured(shape, deep_sizes)) failed = true;
    }
    // Every shape flagged is read: a rename that dropped one from the list would otherwise pass for nothing.
    try std.testing.expectEqual(@as(usize, 15), counted);
    if (failed) return error.TestUnexpectedResult;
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
                read(shape.via, small, &shallow);
                read(shape.via, large, &deep);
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
