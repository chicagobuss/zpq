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
