//! The differential stack test: how much stack a query's read takes as its chain grows longer or its nesting deeper,
//! measured on the stack the thread actually has. Each shape is read at two sizes on one thread, from a stack painted
//! from its measured low bound, and the two high-water marks are compared: a chain must cost no more stack at 10,000
//! links than at 1,000, and a level of nesting no more than a ceiling for the build mode. Neither number depends on
//! the thread's size, its TLS, the frames above the read or what else is linked, so a cached thread stack or an
//! unrelated change cannot move it; and it never asserts what a stack of some size admits.
const std = @import("std");
const builtin = @import("builtin");
const stack_guard = @import("../stack_guard.zig");
const sql_parser = @import("sql_parser.zig");

const Kind = enum { chain, nesting };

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
    /// A chain some walk still recurses on, link by link: it must still grow, and joins the others once it stops.
    pending: bool = false,
    /// Levels of nesting a link opens.
    levels: usize = 1,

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
    // Until the chain walks loop (the C visitor, clone, equality and unparser; the constant fold).
    .{ .name = "OR chain", .kind = .chain, .head = where ++ "i = 1", .link = " OR i = 1", .pending = true },
    .{ .name = "AND chain", .kind = .chain, .head = where ++ "i > 0", .link = " AND i > 0", .pending = true },
    .{ .name = "constant sum", .kind = .chain, .head = where ++ "i < 1", .link = " + 1", .pending = true },
    .{ .name = "column sum", .kind = .chain, .head = where ++ "i < 1", .link = " + i", .pending = true },
    .{ .name = "COLLATE chain", .kind = .chain, .head = where ++ "s", .link = " COLLATE nocase", .tail = " = 'a'", .pending = true },
    .{ .name = "concat chain", .kind = .chain, .head = where ++ "s = 'a'", .link = " || 'a'", .pending = true },
};

/// A level of nesting may take this much stack: every walk a level passes through (parse, analysis, lowering, the
/// constant fold), together, in this build mode.
const nesting_ceiling: usize = if (builtin.mode == .debug) 16 << 10 else 2 << 10;
/// A chain's stack may grow by this much from 1,000 links to 10,000: allocator and arena noise, not a frame a link.
const chain_slack: usize = 4 << 10;

fn text(a: std.mem.Allocator, shape: Shape, n: usize) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, shape.head);
    for (0..n) |_| try out.appendSlice(a, shape.link);
    try out.appendSlice(a, shape.core);
    for (0..n) |_| try out.appendSlice(a, shape.close);
    try out.appendSlice(a, shape.tail);
    return out.toOwnedSlice(a);
}

/// Reads one query as the CLI's planner does; a refusal by name is a read too.
fn read(sql: []const u8, outcome: *?anyerror) void {
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    outcome.* = null;
    _ = sql_parser.parseSqlPlan(arena.allocator(), sql) catch |err| {
        outcome.* = err;
    };
}

fn quiet(_: []const u8) void {}

/// Whether a read got past the parse: an answer, or a refusal by a later walk.
fn readPastParse(outcome: ?anyerror) bool {
    const err = outcome orelse return true;
    return err != error.QueryTooDeep and err != error.SqlParseError;
}

const Marks = struct {
    shape: Shape,
    marks: [2]?usize = .{ null, null },
    outcomes: [2]?anyerror = .{ null, null },
    failure: ?anyerror = null,

    fn run(self: *Marks) void {
        const saved = sql_parser.diagnostic_fn;
        sql_parser.diagnostic_fn = quiet;
        defer sql_parser.diagnostic_fn = saved;
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const sizes = self.shape.at();
        const small = text(arena.allocator(), self.shape, sizes[0]) catch |err| return self.fail(err);
        const large = text(arena.allocator(), self.shape, sizes[1]) catch |err| return self.fail(err);
        // Once first, so what a first read does once per thread is in neither mark.
        var warm: ?anyerror = null;
        read(small, &warm);
        self.marks[0] = stack_guard.highWater(read, .{ small, &self.outcomes[0] });
        self.marks[1] = stack_guard.highWater(read, .{ large, &self.outcomes[1] });
    }

    fn fail(self: *Marks, err: anyerror) void {
        self.failure = err;
    }
};

test "the stack a query's read takes does not grow with its chains, and grows by at most a bounded frame a level" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    var failed = false;
    for (shapes) |shape| {
        var m: Marks = .{ .shape = shape };
        // The thread's size only has to hold the read: nothing asserted depends on it.
        const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Marks.run, .{&m});
        t.join();
        if (m.failure) |err| return err;
        const sizes = shape.at();
        const lo = m.marks[0] orelse return error.TestUnexpectedResult;
        const hi = m.marks[1] orelse return error.TestUnexpectedResult;
        const grew = hi -| lo;
        const per = grew / ((sizes[1] - sizes[0]) * shape.levels);
        // Both sizes take one path, or the marks compare two different reads; and a refusal by the parse itself
        // reads nothing after it, so it measures nothing.
        const same = m.outcomes[0] == m.outcomes[1] and readPastParse(m.outcomes[0]);
        const ok = same and switch (shape.kind) {
            .chain => (grew < chain_slack) != shape.pending,
            .nesting => per < nesting_ceiling,
        };
        if (!ok or stack_report) std.debug.print("stack: {s} {s} at {d} and {d}: {d} and {d} bytes, {d} a {s}{s}; {s}, {s}\n", .{
            shape.name,                                                 @tagName(shape.kind),
            sizes[0],                                                   sizes[1],
            lo,                                                         hi,
            per,                                                        if (shape.kind == .chain) "link" else "level",
            if (ok) "" else if (shape.pending) " (pending: it no longer grows; assert it)" else " (FAILS)",
            if (m.outcomes[0]) |e| @errorName(e) else "answered",      if (m.outcomes[1]) |e| @errorName(e) else "answered",
        });
        if (!ok) failed = true;
    }
    if (failed) return error.TestUnexpectedResult;
}

/// Prints every shape's numbers, not only a failing one's.
const stack_report = false;

test "a parse needs a fixed stack whatever the query, within what the wrapper keeps" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const c = @import("liteparser_c");
    const Parse = struct {
        fn once(sql: [:0]const u8) void {
            const lp = c.arena_create(64 * 1024) orelse return;
            defer c.arena_destroy(lp);
            var msg: [*c]const u8 = null;
            _ = sql_parser.parseAll(sql.ptr, lp, &msg) catch {};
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
