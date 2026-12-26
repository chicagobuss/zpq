//! Filter expression parser.
//!
//! Grammar (keywords case-insensitive):
//!
//!   expr        := disjunction
//!   disjunction := conjunction ( OR conjunction )*
//!   conjunction := negation ( AND negation )*
//!   negation    := NOT negation | "(" disjunction ")" | leaf
//!   leaf        := identifier OP value | identifier [NOT] IN (v, ...) | identifier [NOT] BETWEEN x AND y
//!                | identifier [NOT] LIKE pattern | identifier IS [NOT] NULL
//!   OP          := "!=" | "<>" | "<=" | ">=" | "=" | "<" | ">"
//!
//! Structure is found by scanning, never by plain substring search: quoted spans ('...' and "...", a doubled quote
//! escaping itself) and parenthesized groups are stepped over, so a keyword or operator inside a string literal, a
//! quoted identifier or an IN list is never mistaken for one. A chain of any length parses in a loop; only grouping
//! parentheses recurse, and they nest at most `MAX_GROUP_DEPTH` deep, which bounds every recursive walk of the tree.

const std = @import("std");
const syntax = @import("../expr/syntax.zig");
const Operator = @import("ast.zig").Operator;
const Diag = @import("../diag.zig").Diag;
const limits = @import("../limits.zig");

pub const Error = error{
    EmptyExpr,
    BadOperator,
    BadValue,
    /// A parenthesis outside a quoted span without its partner.
    UnbalancedParentheses,
    /// Grouping parentheses nest deeper than `MAX_GROUP_DEPTH`.
    FilterTooDeep,
    /// A quote opens a string literal or quoted name that never closes.
    UnterminatedString,
} || std.mem.Allocator.Error;

/// How deep grouping parentheses may nest. Each level adds at most an OR and an AND node, and evaluation clones the
/// row selection once per OR level, so this caps the tree height every walker (evaluation, pruning, negation,
/// membership) recurses through and the selections live at once. `limits.Limits.filter_group_depth` has the reason.
pub const MAX_GROUP_DEPTH: u32 = limits.default.filter_group_depth;

pub fn parseSyntax(arena: std.mem.Allocator, expr: []const u8) Error!syntax.Predicate {
    return parseSyntaxIn(arena, expr, null, 0);
}

pub fn parseSyntaxWithDiag(arena: std.mem.Allocator, expr: []const u8, diag: ?*Diag) Error!syntax.Predicate {
    return parseSyntaxIn(arena, expr, diag, 0);
}

/// `parseSyntax` for a condition that sits inside an expression `depth` levels deep (a CASE's WHEN): its groups continue
/// that expression's count, so one budget spans the crossing. The tree borrows its texts from `expr`.
pub fn parseSyntaxIn(arena: std.mem.Allocator, expr: []const u8, diag: ?*Diag, depth: u32) Error!syntax.Predicate {
    const trimmed = trimSpace(expr);
    if (trimmed.len == 0) return error.EmptyExpr;
    return parseDisjunction(arena, trimmed, diag, depth);
}

fn joined(conjunction: bool, terms: []const syntax.Predicate) syntax.Predicate {
    if (terms.len == 1) return terms[0];
    return if (conjunction) .{ .and_ = terms } else .{ .or_ = terms };
}

fn negated(arena: std.mem.Allocator, inner: syntax.Predicate) Error!syntax.Predicate {
    const out = try arena.create(syntax.Predicate);
    out.* = inner;
    return .{ .not_ = out };
}

fn parseOperand(text: []const u8) Error!syntax.Operand {
    const open = std.mem.indexOfScalar(u8, text, '(') orelse return .{ .column = text };
    if (!std.ascii.eqlIgnoreCase(trimSpace(text[0..open]), "make_date")) return error.BadOperator;
    const arg = (try groupBody(text[open..])) orelse return error.BadOperator;
    return .{ .column = arg, .make_date = true };
}

fn trimSpace(s: []const u8) []const u8 {
    return std.mem.trim(u8, s, " \t\r\n");
}

fn isSpace(c: u8) bool {
    return c == ' ' or c == '\t' or c == '\r' or c == '\n';
}

fn isWordByte(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// The index just past the quoted span opening at `src[i]`. A doubled quote inside escapes itself, as SQL writes
/// `'O''Reilly'`. An unterminated quote is an error: read as an ordinary byte, it would let the rest of a mistyped
/// literal (`'O\'Reilly' AND ...`) split as structure.
fn skipQuoted(src: []const u8, i: usize) Error!usize {
    const q = src[i];
    var j = i + 1;
    while (j < src.len) : (j += 1) {
        if (src[j] != q) continue;
        if (j + 1 < src.len and src[j + 1] == q) {
            j += 1;
            continue;
        }
        return j + 1;
    }
    return error.UnterminatedString;
}

/// A word of the outermost level: letters, digits and `_`, with whitespace, a parenthesis or an end on both sides.
const Word = struct { start: usize, end: usize };

/// Walks the outermost level of `src`, stepping over quoted spans and parenthesized groups.
const Cursor = struct {
    src: []const u8,
    i: usize = 0,
    depth: u32 = 0,

    fn boundary(self: *const Cursor, at: usize) bool {
        return at >= self.src.len or isSpace(self.src[at]) or self.src[at] == '(' or self.src[at] == ')';
    }

    fn nextWord(self: *Cursor) Error!?Word {
        const src = self.src;
        while (self.i < src.len) {
            const c = src[self.i];
            switch (c) {
                '\'', '"' => self.i = try skipQuoted(src, self.i),
                '(' => {
                    self.depth += 1;
                    self.i += 1;
                },
                ')' => {
                    if (self.depth == 0) return error.UnbalancedParentheses;
                    self.depth -= 1;
                    self.i += 1;
                },
                else => {
                    const starts = self.depth == 0 and isWordByte(c) and (self.i == 0 or self.boundary(self.i - 1));
                    if (!starts) {
                        self.i += 1;
                        continue;
                    }
                    const start = self.i;
                    while (self.i < src.len and isWordByte(src[self.i])) self.i += 1;
                    if (self.boundary(self.i)) return .{ .start = start, .end = self.i };
                },
            }
        }
        if (self.depth != 0) return error.UnbalancedParentheses;
        return null;
    }

    /// The next outermost-level position of `needle`, compared case-insensitively.
    fn find(self: *Cursor, needle: []const u8) Error!?usize {
        const src = self.src;
        while (self.i < src.len) {
            const c = src[self.i];
            if (self.depth == 0 and self.i + needle.len <= src.len and
                std.ascii.eqlIgnoreCase(src[self.i .. self.i + needle.len], needle))
            {
                const at = self.i;
                self.i += needle.len;
                return at;
            }
            switch (c) {
                '\'', '"' => self.i = try skipQuoted(src, self.i),
                '(' => {
                    self.depth += 1;
                    self.i += 1;
                },
                ')' => {
                    if (self.depth == 0) return error.UnbalancedParentheses;
                    self.depth -= 1;
                    self.i += 1;
                },
                else => self.i += 1,
            }
        }
        return null;
    }
};

/// The first outermost-level position of `needle` in `src` (case-insensitive), or null.
fn topLevelIndexOf(src: []const u8, needle: []const u8) Error!?usize {
    var cur: Cursor = .{ .src = src };
    return cur.find(needle);
}

fn isKeyword(src: []const u8, w: Word, kw: []const u8) bool {
    return std.ascii.eqlIgnoreCase(src[w.start..w.end], kw);
}

/// Split at every outermost ` OR ` into one flat OR node: a loop, not recursion, so a chain of any length costs no
/// stack.
fn parseDisjunction(
    arena: std.mem.Allocator,
    expr: []const u8,
    diag: ?*Diag,
    depth: u32,
) Error!syntax.Predicate {
    var terms: std.ArrayList(syntax.Predicate) = .empty;
    var cur: Cursor = .{ .src = expr };
    var start: usize = 0;
    while (try cur.nextWord()) |w| {
        if (!isKeyword(expr, w, "OR")) continue;
        try terms.append(arena, try parseConjunction(arena, trimSpace(expr[start..w.start]), diag, depth));
        start = w.end;
    }
    try terms.append(arena, try parseConjunction(arena, trimSpace(expr[start..]), diag, depth));
    return joined(false, terms.items);
}

/// Split at every outermost ` AND ` that does not pair with a `BETWEEN`: the next AND after each BETWEEN belongs to
/// its bounds.
fn parseConjunction(
    arena: std.mem.Allocator,
    expr: []const u8,
    diag: ?*Diag,
    depth: u32,
) Error!syntax.Predicate {
    var terms: std.ArrayList(syntax.Predicate) = .empty;
    var cur: Cursor = .{ .src = expr };
    var start: usize = 0;
    var bounds_pending: usize = 0;
    while (try cur.nextWord()) |w| {
        if (isKeyword(expr, w, "BETWEEN")) {
            bounds_pending += 1;
        } else if (isKeyword(expr, w, "AND")) {
            if (bounds_pending > 0) {
                bounds_pending -= 1;
                continue;
            }
            try terms.append(arena, try parseNegation(arena, trimSpace(expr[start..w.start]), diag, depth));
            start = w.end;
        }
    }
    try terms.append(arena, try parseNegation(arena, trimSpace(expr[start..]), diag, depth));
    // A BETWEEN's two bounds join the chain they sit in.
    return joined(true, terms.items);
}

/// A run of leading NOTs, then a parenthesized group or a leaf. The run is counted, not recursed into: only its
/// parity matters, and `NOT NOT ... x` must not cost a stack frame per NOT.
fn parseNegation(
    arena: std.mem.Allocator,
    expr: []const u8,
    diag: ?*Diag,
    depth: u32,
) Error!syntax.Predicate {
    var odd = false;
    var body = expr;
    while (body.len > 3 and std.ascii.eqlIgnoreCase(body[0..3], "NOT") and (isSpace(body[3]) or body[3] == '(')) {
        body = trimSpace(body[3..]);
        odd = !odd;
    }
    if (body.len == 0) return error.BadOperator;
    const inner = if (try groupBody(body)) |group| blk: {
        if (depth + 1 > MAX_GROUP_DEPTH) return error.FilterTooDeep;
        break :blk try parseDisjunction(arena, group, diag, depth + 1);
    } else try parseLeafBody(arena, body, diag);
    return if (odd) negated(arena, inner) else inner;
}

/// The inside of `term` when the whole of it is one parenthesized group, else null.
fn groupBody(term: []const u8) Error!?[]const u8 {
    if (term[0] != '(') return null;
    var cur: Cursor = .{ .src = term, .i = 1, .depth = 1 };
    while (cur.i < term.len) {
        switch (term[cur.i]) {
            '\'', '"' => cur.i = try skipQuoted(term, cur.i),
            '(' => {
                cur.depth += 1;
                cur.i += 1;
            },
            ')' => {
                cur.depth -= 1;
                if (cur.depth == 0) {
                    if (cur.i + 1 != term.len) return null;
                    const inner = trimSpace(term[1..cur.i]);
                    if (inner.len == 0) return error.EmptyExpr;
                    return inner;
                }
                cur.i += 1;
            },
            else => cur.i += 1,
        }
    }
    return error.UnbalancedParentheses;
}

/// An arithmetic operator or blank in `name` outside a quoted span, which no unquoted column name holds: `%` if there
/// is one, else the first.
pub fn operatorOutsideQuotes(name: []const u8) Error!?u8 {
    var first: ?u8 = null;
    var i: usize = 0;
    while (i < name.len) : (i += 1) switch (name[i]) {
        '\'', '"' => i = try skipQuoted(name, i) - 1,
        '%' => return '%',
        '+', '-', '*', '/', ' ', '\t' => |c| if (first == null) {
            first = c;
        },
        else => {},
    };
    return first;
}

fn parseLeafBody(
    arena: std.mem.Allocator,
    expr: []const u8,
    diag: ?*Diag,
) Error!syntax.Predicate {
    // `col IS NULL` / `col IS NOT NULL` — a def-level predicate, no value.
    // Checked before IN/BETWEEN/comparison since it has no binary operator.
    if (try tryParseNullCheck(expr, diag)) |nc| return nc;

    // `col LIKE 'pat'` / `col NOT LIKE 'pat'` — SQL wildcard match.
    // " NOT LIKE " must be checked first (it contains " LIKE ").
    if (try topLevelIndexOf(expr, " NOT LIKE ")) |i| {
        return parseLike(expr[0..i], expr[i + " NOT LIKE ".len ..], true);
    }
    if (try topLevelIndexOf(expr, " LIKE ")) |i| {
        return parseLike(expr[0..i], expr[i + " LIKE ".len ..], false);
    }

    if (try findInClause(expr)) |inc| {
        return parseInList(arena, expr, inc);
    }
    // BETWEEN runs before operator detection — `col BETWEEN x AND y` has no
    // binary op the comparison-finder would recognize. `col NOT BETWEEN x AND y` is its negation.
    if (try topLevelIndexOf(expr, " NOT BETWEEN ")) |i| {
        return negated(arena, try parseBetween(expr, i, " NOT BETWEEN ".len));
    }
    if (try topLevelIndexOf(expr, " BETWEEN ")) |i| {
        return parseBetween(expr, i, " BETWEEN ".len);
    }
    return parseComparisonLeaf(arena, expr) catch |err| {
        if (err == error.BadOperator and diag != null) {
            var cur: Cursor = .{ .src = expr };
            while (cur.nextWord() catch null) |w| if (w.start > 0 and isKeyword(expr, w, "ILIKE")) {
                Diag.refuse(diag, "--filter does not support ILIKE. For an ASCII pattern, use ILIKE in a SQL WHERE clause with -q", .{});
                break;
            };
        }
        return err;
    };
}

/// Recognise a trailing ` IS NULL` / ` IS NOT NULL` (case-insensitive).
/// Returns null when the expression isn't a null check (so the caller
/// falls through to the comparison path). A lone ` IS ` that isn't one
/// of the two valid forms is a clear error, not a silent fallthrough.
fn tryParseNullCheck(expr: []const u8, diag: ?*Diag) Error!?syntax.Predicate {
    const not_null = " IS NOT NULL";
    const null_ = " IS NULL";
    var col_part: []const u8 = undefined;
    var is_not: bool = undefined;
    if (expr.len >= not_null.len and std.ascii.eqlIgnoreCase(expr[expr.len - not_null.len ..], not_null)) {
        col_part = expr[0 .. expr.len - not_null.len];
        is_not = true;
    } else if (expr.len >= null_.len and std.ascii.eqlIgnoreCase(expr[expr.len - null_.len ..], null_)) {
        col_part = expr[0 .. expr.len - null_.len];
        is_not = false;
    } else if (try topLevelIndexOf(expr, " IS ")) |_| {
        if (diag) |d| d.detail = .is_operand;
        return error.BadOperator;
    } else {
        return null;
    }
    const col_name = trimSpace(col_part);
    if (col_name.len == 0) return error.BadOperator;
    return .{ .null_check = .{ .column = col_name, .is_not = is_not } };
}

fn parseLike(col_part: []const u8, pat_part: []const u8, negate: bool) Error!syntax.Predicate {
    const col_name = trimSpace(col_part);
    if (col_name.len == 0) return error.BadOperator;
    const pattern: syntax.Literal = .{ .flag = trimSpace(pat_part) };
    return .{ .like = .{ .column = col_name, .pattern = pattern, .negate = negate, .fold = false } };
}

const InClause = struct { col_end: usize, vals_start: usize, negated: bool };

fn findInClause(expr: []const u8) Error!?InClause {
    if (try topLevelIndexOf(expr, " NOT IN ")) |i|
        return .{ .col_end = i, .vals_start = i + " NOT IN ".len, .negated = true };
    if (try topLevelIndexOf(expr, " IN ")) |i|
        return .{ .col_end = i, .vals_start = i + " IN ".len, .negated = false };
    return null;
}

fn parseInList(arena: std.mem.Allocator, expr: []const u8, inc: InClause) Error!syntax.Predicate {
    const col_name = trimSpace(expr[0..inc.col_end]);
    const list = trimSpace(expr[inc.vals_start..]);
    if (col_name.len == 0 or list.len == 0) return error.BadOperator;
    // A parenthesized list, split at its outermost commas: a comma inside a quoted value is part of the value.
    const vals = (try groupBody(list)) orelse return error.BadOperator;

    const operand = try parseOperand(col_name);
    var items: std.ArrayList(syntax.Literal) = .empty;
    var cur: Cursor = .{ .src = vals };
    var start: usize = 0;
    while (true) {
        const comma = try cur.find(",");
        const value = trimSpace(vals[start .. comma orelse vals.len]);
        if (value.len == 0) return error.BadValue;
        try items.append(arena, .{ .flag = value });
        start = (comma orelse break) + 1;
    }
    return .{ .in_list = .{ .operand = operand, .values = items.items, .negate = inc.negated } };
}

fn isNullLiteral(v: []const u8) bool {
    return std.ascii.eqlIgnoreCase(v, "NULL");
}

/// Parse `col BETWEEN x AND y` (the keyword at `between_at`, `kw_len` long) into the conjunction
/// `(col >= x AND col <= y)`. SQL semantics: BETWEEN is inclusive on both sides.
fn parseBetween(expr: []const u8, between_at: usize, kw_len: usize) Error!syntax.Predicate {
    const after_between = between_at + kw_len;
    const and_at = (try topLevelIndexOf(expr[after_between..], " AND ")) orelse return error.BadOperator;

    const col_name = trimSpace(expr[0..between_at]);
    const x_str = trimSpace(expr[after_between .. after_between + and_at]);
    const y_str = trimSpace(expr[after_between + and_at + " AND ".len ..]);
    if (col_name.len == 0 or x_str.len == 0 or y_str.len == 0) return error.BadOperator;

    return .{ .between = .{
        .operand = try parseOperand(col_name),
        .low = .{ .flag = x_str },
        .high = .{ .flag = y_str },
        .negate = false,
    } };
}

fn parseComparisonLeaf(arena: std.mem.Allocator, expr: []const u8) Error!syntax.Predicate {
    const found = (try findComparison(expr)) orelse return bareBoolean(arena, expr);
    const col_name = trimSpace(expr[0..found.at]);
    const val_str = trimSpace(expr[found.at + found.len ..]);
    if (col_name.len == 0 or val_str.len == 0) return error.BadOperator;
    return .{ .comparison = .{
        .operand = try parseOperand(col_name),
        .op = found.op,
        .value = .{ .flag = val_str },
    } };
}

/// A raw `--filter` leaf with no comparison operator (`b`, `"b"`, `t.b`, `true`, `false`): recognize bare boolean
/// literals by spelling here only.
fn bareBoolean(arena: std.mem.Allocator, expr: []const u8) Error!syntax.Predicate {
    if (expr.len == 0) return error.BadOperator;
    const lone = if (expr[0] == '"')
        try skipQuoted(expr, 0) == expr.len
    else for (expr) |c| {
        if (!isWordByte(c) and c != '.') break false;
    } else true;
    if (!lone or isNullLiteral(expr)) return error.BadOperator;
    if (std.ascii.eqlIgnoreCase(expr, "true") or std.ascii.eqlIgnoreCase(expr, "false")) {
        const op: Operator = if (std.ascii.eqlIgnoreCase(expr, "true")) .Eq else .NotEq;
        const one: syntax.Expr = .{ .number = .{ .token = "1", .floating = false } };
        const sides = try arena.dupe(syntax.Expr, &.{ one, one });
        return .{ .expr_compare = .{
            .left = &sides[0],
            .op = op,
            .right = &sides[1],
        } };
    }
    return .{ .boolean = expr };
}

const Comparison = struct { op: Operator, at: usize, len: usize };

/// The first outermost-level comparison operator in `expr`, the two-byte ones taking precedence at a position.
fn findComparison(expr: []const u8) Error!?Comparison {
    var i: usize = 0;
    var depth: u32 = 0;
    while (i < expr.len) {
        const c = expr[i];
        switch (c) {
            '\'', '"' => {
                i = try skipQuoted(expr, i);
                continue;
            },
            '(' => depth += 1,
            ')' => {
                if (depth == 0) return error.UnbalancedParentheses;
                depth -= 1;
            },
            '!', '<', '>', '=' => if (depth == 0) {
                const next: u8 = if (i + 1 < expr.len) expr[i + 1] else 0;
                const two: ?Operator = switch (c) {
                    '!' => if (next == '=') .NotEq else null,
                    '<' => if (next == '=') .LtEq else if (next == '>') .NotEq else null,
                    '>' => if (next == '=') .GtEq else null,
                    else => null,
                };
                if (two) |op| return .{ .op = op, .at = i, .len = 2 };
                const one: ?Operator = switch (c) {
                    '=' => .Eq,
                    '<' => .Lt,
                    '>' => .Gt,
                    else => null,
                };
                if (one) |op| return .{ .op = op, .at = i, .len = 1 };
            },
            else => {},
        }
        i += 1;
    }
    return null;
}
