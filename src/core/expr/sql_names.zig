//! The name DuckDB gives a select item that has no alias: the expression printed back, every binary operation in
//! parentheses (`(n + 1)`), a function's name lower-cased, a window call with the OVER clause DuckDB prints
//! (`sum(v) OVER (ORDER BY v)`), and any name that is a keyword in double quotes (`"year"(d)`). Only the forms whose
//! printing is known exactly are named; for the rest the caller asks for an alias.
const std = @import("std");
const ast = @import("ast.zig");
const limits = @import("../limits.zig");
const c = @import("liteparser_c");
const keywords = @import("duck_keywords.zig");

pub const Error = error{ OutOfMemory, Unnameable };

const max_depth = limits.default.name_print_depth;

/// A piece of the name still to be written: a node, with how deep it sits, or text that follows the nodes before it.
const Work = union(enum) {
    node: struct { node: *const c.LpNode, depth: u32 },
    text: []const u8,
    owned_text: []u8,
};

/// The name of the select item `node`, or `error.Unnameable` where it is not printed exactly. The printing is a loop
/// over a stack of work, so a name's length never nests the stack: the limit on how deep a printed expression may
/// sit (`limits.name_print_depth`) is DuckDB's habit of not naming what it nests so far, not ours.
pub fn of(allocator: std.mem.Allocator, node: *const c.LpNode) Error![]u8 {
    return named(allocator, node, false);
}

/// `of` for an item of a join, which may read its columns by their tables: `(a.price + 1)`.
pub fn ofJoin(allocator: std.mem.Allocator, node: *const c.LpNode) Error![]u8 {
    return named(allocator, node, true);
}

fn named(allocator: std.mem.Allocator, node: *const c.LpNode, tables: bool) Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var work: std.ArrayList(Work) = .empty;
    defer {
        for (work.items) |item| if (item == .owned_text) allocator.free(item.owned_text);
        work.deinit(allocator);
    }
    try work.append(allocator, .{ .node = .{ .node = node, .depth = 0 } });
    while (work.pop()) |item| switch (item) {
        .text => |text| try out.appendSlice(allocator, text),
        .owned_text => |text| {
            defer allocator.free(text);
            try out.appendSlice(allocator, text);
        },
        .node => |n| try print(allocator, &out, &work, n.node, n.depth, tables),
    };
    return out.toOwnedSlice(allocator);
}

/// Write `text` after whatever the work above it writes.
fn after(allocator: std.mem.Allocator, work: *std.ArrayList(Work), text: []const u8) Error!void {
    try work.append(allocator, .{ .text = text });
}

fn afterOwned(allocator: std.mem.Allocator, work: *std.ArrayList(Work), text: []u8) Error!void {
    errdefer allocator.free(text);
    try work.append(allocator, .{ .owned_text = text });
}

/// Write `node` after what is pushed above it.
fn then(allocator: std.mem.Allocator, work: *std.ArrayList(Work), node: *const c.LpNode, depth: u32) Error!void {
    try work.append(allocator, .{ .node = .{ .node = node, .depth = depth } });
}

/// Write what `node` prints before its operands; its operands and what follows them are pushed on `work`, last first.
fn print(
    allocator: std.mem.Allocator,
    out: *std.ArrayList(u8),
    work: *std.ArrayList(Work),
    node: *const c.LpNode,
    depth: u32,
    tables: bool,
) Error!void {
    if (depth > max_depth) return error.Unnameable;
    switch (node.kind) {
        c.LP_RESULT_COLUMN => {
            try then(allocator, work, node.u.result_column.expr orelse return error.Unnameable, depth);
        },
        c.LP_EXPR_COLUMN_REF => {
            const ref = node.u.column_ref;
            // Only a join's items keep the qualifiers they were written with.
            if (ref.schema != null or (ref.table != null and !tables)) return error.Unnameable;
            if (ref.table) |table| {
                try writeName(allocator, out, std.mem.span(table));
                try out.append(allocator, '.');
            }
            const name = std.mem.span(ref.column orelse return error.Unnameable);
            if (std.mem.indexOfScalar(u8, name, '.') != null) return error.Unnameable;
            try writeName(allocator, out, name);
        },
        c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => try number(allocator, out, node, false),
        c.LP_EXPR_LITERAL_STRING => {
            const text = std.mem.span(node.u.literal.value);
            try out.append(allocator, '\'');
            for (text) |ch| {
                if (ch == '\'') try out.append(allocator, '\'');
                try out.append(allocator, ch);
            }
            try out.append(allocator, '\'');
        },
        c.LP_EXPR_LITERAL_NULL => try out.appendSlice(allocator, "NULL"),
        c.LP_EXPR_UNARY_OP => {
            const operand = node.u.unary.operand orelse return error.Unnameable;
            // A sign on a sign is folded into the number by DuckDB's parser, which this does not follow.
            if (operand.*.kind == c.LP_EXPR_UNARY_OP) return error.Unnameable;
            switch (node.u.unary.op) {
                // A sign next to a number is part of it, as DuckDB's parser reads it.
                c.LP_UOP_MINUS => if (operand.*.kind == c.LP_EXPR_LITERAL_INT or operand.*.kind == c.LP_EXPR_LITERAL_FLOAT) {
                    try number(allocator, out, operand, true);
                } else {
                    try out.appendSlice(allocator, "(-(");
                    try after(allocator, work, "))");
                    try then(allocator, work, operand, depth + 1);
                },
                c.LP_UOP_PLUS => {
                    try out.appendSlice(allocator, "(+(");
                    try after(allocator, work, "))");
                    try then(allocator, work, operand, depth + 1);
                },
                else => return error.Unnameable,
            }
        },
        c.LP_EXPR_BINARY_OP => {
            const b = node.u.binary;
            if (b.escape != null) return error.Unnameable;
            const op: []const u8 = switch (b.op) {
                c.LP_OP_ADD => "+",
                c.LP_OP_SUB => "-",
                c.LP_OP_MUL => "*",
                c.LP_OP_DIV => "/",
                c.LP_OP_MOD => "%",
                c.LP_OP_CONCAT => "||",
                else => return error.Unnameable,
            };
            const left = b.left orelse return error.Unnameable;
            const right = b.right orelse return error.Unnameable;
            try out.append(allocator, '(');
            try after(allocator, work, ")");
            try then(allocator, work, right, depth + 1);
            try after(allocator, work, " ");
            try after(allocator, work, op);
            try after(allocator, work, " ");
            try then(allocator, work, left, depth + 1);
        },
        c.LP_EXPR_FUNCTION => {
            const f = node.u.function;
            if (f.filter != null or f.distinct != 0 or f.is_ctime_kw != 0 or f.keyword_form != 0 or f.order_by.count != 0)
                return error.Unnameable;
            const written = std.mem.span(f.name);
            for (written) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_') return error.Unnameable;
            if (written.len == 0) return error.Unnameable;
            var lower: [64]u8 = undefined;
            if (written.len > lower.len) return error.Unnameable;
            const name = std.ascii.lowerString(&lower, written);
            // DuckDB reads these as the one operation, which it prints in capitals and never quotes.
            if (f.over == null and (std.mem.eql(u8, name, "coalesce") or std.mem.eql(u8, name, "ifnull"))) {
                try out.appendSlice(allocator, "COALESCE");
            } else if (f.over == null and !plainCall(name)) {
                return error.Unnameable;
            } else if (f.over != null and !windowCall(name) and !plainCall(name)) {
                return error.Unnameable;
            } else try writeName(allocator, out, name);
            try out.append(allocator, '(');
            // `count(*)` over a window is `count()`. A star anywhere else stays unnamed, as it was.
            const star = f.args.count == 1 and starArg(f.args.items[0]);
            if (star and (f.over == null or !std.mem.eql(u8, name, "count"))) return error.Unnameable;
            // The OVER clause is written after the closing parenthesis, so it is pushed first. Then the parenthesis,
            // then the arguments, last first.
            if (f.over) |ov| try after(allocator, work, try overClause(allocator, ov));
            try after(allocator, work, ")");
            if (!star) {
                const is_dist = ast.Distance.parse(name) != null;
                var i: usize = @intCast(f.args.count);
                while (i > 0) {
                    i -= 1;
                    const arg: *const c.LpNode = f.args.items[i] orelse return error.Unnameable;
                    if (f.over != null and arg.kind == c.LP_EXPR_STAR) return error.Unnameable;
                    if (is_dist and arg.kind == c.LP_EXPR_COLUMN_REF and
                        (arg.u.column_ref.quoted & c.LP_QUOTED_BRACKET) != 0) return error.Unnameable;
                    try then(allocator, work, arg, depth + 1);
                    if (i > 0) try after(allocator, work, ", ");
                }
            }
        },
        c.LP_EXPR_CAST => {
            // A TRY_CAST is named `TRY_CAST(...)`, which no caller of this builds.
            if (node.u.cast.is_try != 0) return error.Unnameable;
            const written = std.mem.span(node.u.cast.type_name orelse return error.Unnameable);
            try out.appendSlice(allocator, "CAST(");
            try after(allocator, work, ")");
            switch (try castTarget(allocator, written)) {
                .fixed => |name| try after(allocator, work, name),
                .as_written => try after(allocator, work, written),
                .allocated => |name| try afterOwned(allocator, work, name),
                .unknown => return error.Unnameable,
            }
            try after(allocator, work, " AS ");
            try then(allocator, work, node.u.cast.expr orelse return error.Unnameable, depth + 1);
        },
        else => return error.Unnameable,
    }
}

/// A number as it was written, behind a minus where `negated`: a token of digits, one point and an exponent.
fn number(allocator: std.mem.Allocator, out: *std.ArrayList(u8), node: *const c.LpNode, negated: bool) Error!void {
    const token = std.mem.span(node.u.literal.value);
    if (token.len == 0) return error.Unnameable;
    for (token) |ch| if (!std.ascii.isDigit(ch) and ch != '.' and ch != 'e' and ch != 'E' and ch != '+' and ch != '-')
        return error.Unnameable;
    if (token[0] == '-' or token[0] == '+') return error.Unnameable;
    if (negated) try out.append(allocator, '-');
    try out.appendSlice(allocator, token);
}

/// `name` as DuckDB writes a name: bare unless it is empty, starts with a digit, holds anything but letters, digits and
/// underscores, or is a keyword, and then in double quotes with any inside doubled.
pub fn writeName(allocator: std.mem.Allocator, out: *std.ArrayList(u8), name: []const u8) error{OutOfMemory}!void {
    var quote = name.len == 0 or std.ascii.isDigit(name[0]) or keywords.isKeyword(name);
    for (name) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_') {
        quote = true;
    };
    if (!quote) return out.appendSlice(allocator, name);
    try out.append(allocator, '"');
    for (name) |ch| {
        if (ch == '"') try out.append(allocator, '"');
        try out.append(allocator, ch);
    }
    try out.append(allocator, '"');
}

/// The functions DuckDB prints as `name(args)` from the name as written: those zpq has, checked against DuckDB's
/// own names. A function it parses into another form (`EXTRACT`, `POSITION`) is rewritten before this sees it.
fn plainCall(name: []const u8) bool {
    return known.has(name) or ast.Distance.parse(name) != null;
}

/// A window function the planner accepts. Named only with an OVER clause, so a plain `sum(v)` keeps the name it had.
fn windowCall(name: []const u8) bool {
    return windows.has(name);
}

fn starArg(node: ?*const c.LpNode) bool {
    const n = node orelse return false;
    return n.kind == c.LP_EXPR_STAR;
}

/// ` OVER (...)` as DuckDB prints it. The default frame (RANGE, unbounded preceding to the current row) is left out.
/// A frame, exclude or named window whose spelling is not that one stays unnamed.
fn overClause(allocator: std.mem.Allocator, node: *const c.LpNode) Error![]const u8 {
    if (node.kind != c.LP_WINDOW_DEF) return error.Unnameable;
    const wd = node.u.window_def;
    if (wd.name != null or wd.base_name != null) return error.Unnameable;
    var clause: std.ArrayList(u8) = .empty;
    errdefer clause.deinit(allocator);
    try clause.appendSlice(allocator, " OVER (");
    if (wd.partition_by.count > 0) {
        try clause.appendSlice(allocator, "PARTITION BY ");
        try writeExprs(allocator, &clause, &wd.partition_by);
    }
    if (wd.order_by.count > 0) {
        if (wd.partition_by.count > 0) try clause.append(allocator, ' ');
        try clause.appendSlice(allocator, "ORDER BY ");
        for (0..@intCast(wd.order_by.count)) |i| {
            if (i > 0) try clause.appendSlice(allocator, ", ");
            const term: *const c.LpNode = wd.order_by.items[i] orelse return error.Unnameable;
            if (term.kind != c.LP_ORDER_TERM) return error.Unnameable;
            const ord = term.u.order_term;
            const text = try of(allocator, ord.expr orelse return error.Unnameable);
            defer allocator.free(text);
            try clause.appendSlice(allocator, text);
            switch (ord.direction) {
                c.LP_SORT_ASC => try clause.appendSlice(allocator, " ASC"),
                c.LP_SORT_DESC => try clause.appendSlice(allocator, " DESC"),
                else => {},
            }
            switch (ord.nulls) {
                c.LP_SORT_ASC => try clause.appendSlice(allocator, " NULLS FIRST"),
                c.LP_SORT_DESC => try clause.appendSlice(allocator, " NULLS LAST"),
                else => {},
            }
        }
    }
    if (wd.frame) |fr| if (try frameClause(allocator, fr)) |frame| {
        defer allocator.free(frame);
        try clause.append(allocator, ' ');
        try clause.appendSlice(allocator, frame);
    };
    try clause.append(allocator, ')');
    return clause.toOwnedSlice(allocator);
}

fn writeExprs(allocator: std.mem.Allocator, out: *std.ArrayList(u8), list: *const c.LpNodeList) Error!void {
    for (0..@intCast(list.count)) |i| {
        if (i > 0) try out.appendSlice(allocator, ", ");
        const item: *const c.LpNode = list.items[i] orelse return error.Unnameable;
        const text = try of(allocator, item);
        defer allocator.free(text);
        try out.appendSlice(allocator, text);
    }
}

fn frameClause(allocator: std.mem.Allocator, node: *const c.LpNode) Error!?[]u8 {
    if (node.kind != c.LP_WINDOW_FRAME) return error.Unnameable;
    const frame = node.u.window_frame;
    if (frame.exclude != c.LP_EXCLUDE_NONE and frame.exclude != c.LP_EXCLUDE_NO_OTHERS) return error.Unnameable;
    if (frame.type != c.LP_FRAME_ROWS and frame.type != c.LP_FRAME_RANGE) return error.Unnameable;
    const start = boundKind(frame.start) orelse return error.Unnameable;
    const end = boundKind(frame.end) orelse return error.Unnameable;
    if (frame.type == c.LP_FRAME_RANGE and start == c.LP_BOUND_UNBOUNDED_PRECEDING and end == c.LP_BOUND_CURRENT_ROW)
        return null;
    var text: std.ArrayList(u8) = .empty;
    errdefer text.deinit(allocator);
    try text.appendSlice(allocator, if (frame.type == c.LP_FRAME_ROWS) "ROWS BETWEEN " else "RANGE BETWEEN ");
    try appendBound(allocator, &text, frame.start.?);
    try text.appendSlice(allocator, " AND ");
    try appendBound(allocator, &text, frame.end.?);
    return try text.toOwnedSlice(allocator);
}

fn boundKind(node: ?*const c.LpNode) ?c_uint {
    const n = node orelse return null;
    if (n.kind != c.LP_FRAME_BOUND) return null;
    return n.u.frame_bound.type;
}

fn appendBound(allocator: std.mem.Allocator, out: *std.ArrayList(u8), node: *const c.LpNode) Error!void {
    if (node.kind != c.LP_FRAME_BOUND) return error.Unnameable;
    const bound = node.u.frame_bound;
    switch (bound.type) {
        c.LP_BOUND_CURRENT_ROW => try out.appendSlice(allocator, "CURRENT ROW"),
        c.LP_BOUND_UNBOUNDED_PRECEDING => try out.appendSlice(allocator, "UNBOUNDED PRECEDING"),
        c.LP_BOUND_UNBOUNDED_FOLLOWING => try out.appendSlice(allocator, "UNBOUNDED FOLLOWING"),
        c.LP_BOUND_PRECEDING, c.LP_BOUND_FOLLOWING => {
            const by: *const c.LpNode = bound.expr orelse return error.Unnameable;
            // DuckDB prints an INTERVAL as the casts it makes of it. Here it stays as it is written.
            const is_interval = by.kind == c.LP_EXPR_INTERVAL;
            const text = try of(allocator, if (is_interval) by.u.interval.amount orelse return error.Unnameable else by);
            defer allocator.free(text);
            if (is_interval) try out.appendSlice(allocator, "INTERVAL ");
            try out.appendSlice(allocator, text);
            if (is_interval) if (by.u.interval.unit) |unit| try out.print(allocator, " {s}", .{std.mem.span(unit)});
            try out.appendSlice(allocator, if (bound.type == c.LP_BOUND_PRECEDING) " PRECEDING" else " FOLLOWING");
        },
        else => return error.Unnameable,
    }
}

const windows = std.StaticStringMap(void).initComptime(.{
    .{"row_number"}, .{"rank"}, .{"dense_rank"},  .{"percent_rank"}, .{"cume_dist"}, .{"ntile"},
    .{"lag"},        .{"lead"}, .{"first_value"}, .{"last_value"},   .{"nth_value"}, .{"sum"},
    .{"count"},      .{"avg"},  .{"min"},         .{"max"},
});

const known = std.StaticStringMap(void).initComptime(.{
    .{"abs"},         .{"acos"},      .{"array_length"}, .{"ascii"},      .{"asin"},      .{"atan"},      .{"atan2"},          .{"cbrt"},           .{"ceil"},           .{"ceiling"},
    .{"chr"},         .{"concat"},    .{"concat_ws"},    .{"contains"},   .{"cosh"},      .{"date_diff"}, .{"date_part"},      .{"date_trunc"},     .{"datediff"},       .{"datepart"},
    .{"day"},         .{"dayname"},   .{"dayofmonth"},   .{"dayofweek"},  .{"dayofyear"}, .{"decode"},    .{"degrees"},        .{"ends_with"},      .{"epoch"},          .{"epoch_ms"},
    .{"epoch_ns"},    .{"epoch_us"},  .{"floor"},        .{"greatest"},   .{"hour"},      .{"instr"},     .{"isnan"},          .{"isodow"},         .{"last_day"},       .{"lcase"},
    .{"least"},       .{"left"},      .{"len"},          .{"length"},     .{"lower"},     .{"lpad"},      .{"ltrim"},          .{"make_date"},      .{"minute"},         .{"mod"},
    .{"month"},       .{"monthname"}, .{"nullif"},       .{"prefix"},     .{"quarter"},   .{"radians"},   .{"regexp_extract"}, .{"regexp_matches"}, .{"regexp_replace"}, .{"repeat"},
    .{"replace"},     .{"right"},     .{"round"},        .{"rpad"},       .{"rtrim"},     .{"second"},    .{"sign"},           .{"sinh"},           .{"split_part"},     .{"sqrt"},
    .{"starts_with"}, .{"strftime"},  .{"strlen"},       .{"strpos"},     .{"substr"},    .{"substring"}, .{"suffix"},         .{"tanh"},           .{"trim"},           .{"trunc"},
    .{"ucase"},       .{"upper"},     .{"week"},         .{"weekofyear"}, .{"year"},
});

const Spelling = union(enum) {
    /// DuckDB's own spelling of a type its grammar has a word for.
    fixed: []const u8,
    /// A type it prints as it was written: `double`, `date`, `tinyint`, `text` and `string` keep the case they were typed in.
    as_written,
    /// Canonical DuckDB spelling allocated in `allocator` (e.g. `DECIMAL(15, 4)`).
    allocated: []u8,
    /// A size or precision, or a type with no known printing.
    unknown,
};

fn castTarget(allocator: std.mem.Allocator, written: []const u8) Error!Spelling {
    const fixed = [_]struct { []const u8, []const u8 }{
        .{ "bigint", "BIGINT" }, .{ "integer", "INTEGER" }, .{ "int", "INTEGER" },     .{ "smallint", "SMALLINT" },
        .{ "float", "FLOAT" },   .{ "real", "FLOAT" },      .{ "varchar", "VARCHAR" }, .{ "timestamp", "TIMESTAMP" },
    };
    for (fixed) |entry| if (std.ascii.eqlIgnoreCase(written, entry[0])) return .{ .fixed = entry[1] };
    const as_typed = [_][]const u8{ "double", "date", "tinyint", "text", "string" };
    for (as_typed) |name| if (std.ascii.eqlIgnoreCase(written, name)) return .as_written;
    const open = std.mem.indexOfScalar(u8, written, '(') orelse written.len;
    const base = std.mem.trim(u8, written[0..open], " \t");
    if (!std.ascii.eqlIgnoreCase(base, "decimal") and !std.ascii.eqlIgnoreCase(base, "numeric") and !std.ascii.eqlIgnoreCase(base, "dec")) {
        return .unknown;
    }
    if (open == written.len) return .{ .fixed = "DECIMAL" };
    const close = std.mem.lastIndexOfScalar(u8, written, ')') orelse return .unknown;
    if (close <= open + 1 or std.mem.trim(u8, written[close + 1 ..], " \t").len != 0) return .unknown;
    var parts = std.mem.splitScalar(u8, written[open + 1 .. close], ',');
    const p = std.fmt.parseInt(u8, std.mem.trim(u8, parts.next() orelse return .unknown, " \t"), 10) catch return .unknown;
    if (p == 0 or p > 38) return .unknown;
    if (parts.next()) |s_txt| {
        const s = std.fmt.parseInt(u8, std.mem.trim(u8, s_txt, " \t"), 10) catch return .unknown;
        if (s > p or parts.next() != null) return .unknown;
        return .{ .allocated = try std.fmt.allocPrint(allocator, "DECIMAL({d}, {d})", .{ p, s }) };
    }
    return .{ .allocated = try std.fmt.allocPrint(allocator, "DECIMAL({d})", .{p}) };
}

fn parseTestSelectExpr(sql: [:0]const u8) Error!?struct {
    arena: *c.arena_t,
    expr: *const c.LpNode,
    fn deinit(self: @This()) void {
        c.arena_destroy(self.arena);
    }
} {
    const arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    errdefer c.arena_destroy(arena);
    var msg: [*c]const u8 = null;
    var code: c_int = 0;
    const stmts = c.lp_parse_all_forms(sql.ptr, arena, c.LP_ALL_FORMS, &msg, &code);
    if (stmts == null or stmts.*.count != 1) {
        c.arena_destroy(arena);
        return null;
    }
    const root = stmts.*.items[0] orelse {
        c.arena_destroy(arena);
        return null;
    };
    const rc = root.*.u.select.result_columns.items[0];
    return .{ .arena = arena, .expr = rc.*.u.result_column.expr };
}

test "DECIMAL cast names match DuckDB spelling with no leaks" {
    const t = std.testing;
    const cases = [_]struct { [:0]const u8, []const u8 }{
        .{ "SELECT cast(a AS decimal(15,4)) FROM t", "CAST(a AS DECIMAL(15, 4))" },
        .{ "SELECT cast(a AS decimal(15, 4)) / cast(b AS numeric(10,2)) * 100 FROM t", "((CAST(a AS DECIMAL(15, 4)) / CAST(b AS DECIMAL(10, 2))) * 100)" },
        .{ "SELECT cast(a AS dec(15)) FROM t", "CAST(a AS DECIMAL(15))" },
        .{ "SELECT cast(a AS decimal) FROM t", "CAST(a AS DECIMAL)" },
    };
    for (cases) |case| {
        const p = (try parseTestSelectExpr(case[0])) orelse return error.TestUnexpectedResult;
        defer p.deinit();
        const got = try ofJoin(t.allocator, p.expr);
        defer t.allocator.free(got);
        try t.expectEqualStrings(case[1], got);
    }
}

test "trig and hyperbolic function names match DuckDB spelling" {
    const t = std.testing;
    const cases = [_]struct { [:0]const u8, []const u8 }{
        .{ "SELECT asin(x) FROM t", "asin(x)" },
        .{ "SELECT acos(x) FROM t", "acos(x)" },
        .{ "SELECT atan(x) FROM t", "atan(x)" },
        .{ "SELECT cosh(x) FROM t", "cosh(x)" },
        .{ "SELECT tanh(x) FROM t", "tanh(x)" },
    };
    for (cases) |case| {
        const p = (try parseTestSelectExpr(case[0])) orelse return error.TestUnexpectedResult;
        defer p.deinit();
        const got = try of(t.allocator, p.expr);
        defer t.allocator.free(got);
        try t.expectEqualStrings(case[1], got);
    }
}
