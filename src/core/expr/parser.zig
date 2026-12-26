//! Expression parser. Recursive descent over a tiny tokenizer.
//!
//! Grammar:
//!
//!   select      := select_item ( "," select_item )*
//!   select_item := expr ( "AS" IDENT )?
//!   expr        := term ( ("+" | "-") term )*
//!   term        := factor ( ("*" | "/") factor )*
//!   factor      := "-" factor | NUMBER | IDENT | IDENT "(" args ")" | "(" expr ")"
//!
//! Unary minus folds numeric literals at parse time; non-literal operands become `0 - expr`.
//!
//! `AS` is case-insensitive (`as` works too). What a name or a call means is the binder's to say.

const std = @import("std");
const digitsEnd = @import("number_text.zig").digitsEnd;
const Op = @import("ast.zig").Op;
const syntax = @import("syntax.zig");
const agg = @import("agg.zig");
const filter_parser = @import("../filter/parser.zig");
const limits = @import("../limits.zig");
const Diag = @import("../diag.zig").Diag;

pub const Error = error{
    EmptyExpr,
    EmptyAggregate,
    UnexpectedChar,
    UnexpectedEnd,
    BadNumber,
    UnterminatedString,
    UnknownFunction,
    UnknownAggFunc,
    BadAggArg,
    ExpectedLParen,
    ExpectedRParen,
    ExpectedIdentifier,
    ExpectedWhere,
    ExpectedAggFunc,
    StarOnlyValidInCount,
    TrailingTokens,
    ExpressionTooDeep,
    /// A CASE that is not the searched one (`CASE x WHEN 1 ...`).
    UnsupportedCase,
} || filter_parser.Error;

const TokenKind = enum {
    number_int,
    number_float,
    string,
    ident,
    plus,
    minus,
    star,
    slash,
    /// `//`, integer division; `%`, the remainder.
    slash_slash,
    percent,
    /// `||` — SQL string concatenation.
    pipe_pipe,
    lparen,
    rparen,
    comma,
    eof,
};

const Token = struct {
    kind: TokenKind,
    /// Lexeme bytes for ident/number tokens; empty for punctuation.
    text: []const u8,
};

/// Bounds AST height and the parser's own recursion alike: `lex.depth` catches paren/unary-minus/call nesting before
/// any node exists, while the tree-height checks bound memory — the evaluator materializes a full intermediate column
/// per AST node in each row group a worker holds in flight, so peak cost is O(workers x depth x rows_per_row_group).
/// `max_memory` is unenforced on this path, so this cap is the only thing bounding the pathological case. The count
/// continues across a CASE's condition and a comparison's sides (`limits.Limits.expression_depth`).
pub const MAX_EXPR_DEPTH: u32 = limits.default.expression_depth;

const Lexer = struct {
    src: []const u8,
    pos: usize = 0,
    /// Lives on the Lexer because it is already threaded through every parse function.
    depth: u32 = 0,
    /// Receives what a failure was about. On the Lexer for the same reason.
    diag: ?*Diag = null,

    fn peek(self: *Lexer) Error!Token {
        const save = self.pos;
        const t = try self.next();
        self.pos = save;
        return t;
    }

    fn next(self: *Lexer) Error!Token {
        while (self.pos < self.src.len and isSpace(self.src[self.pos])) self.pos += 1;
        if (self.pos >= self.src.len) return .{ .kind = .eof, .text = "" };
        const c = self.src[self.pos];
        switch (c) {
            '+' => {
                self.pos += 1;
                return .{ .kind = .plus, .text = "" };
            },
            '-' => {
                self.pos += 1;
                return .{ .kind = .minus, .text = "" };
            },
            '*' => {
                self.pos += 1;
                return .{ .kind = .star, .text = "" };
            },
            '/' => {
                if (self.pos + 1 < self.src.len and self.src[self.pos + 1] == '/') {
                    self.pos += 2;
                    return .{ .kind = .slash_slash, .text = "" };
                }
                self.pos += 1;
                return .{ .kind = .slash, .text = "" };
            },
            '(' => {
                self.pos += 1;
                return .{ .kind = .lparen, .text = "" };
            },
            ')' => {
                self.pos += 1;
                return .{ .kind = .rparen, .text = "" };
            },
            ',' => {
                self.pos += 1;
                return .{ .kind = .comma, .text = "" };
            },
            '%' => {
                self.pos += 1;
                return .{ .kind = .percent, .text = "" };
            },
            '|' => {
                if (self.pos + 1 < self.src.len and self.src[self.pos + 1] == '|') {
                    self.pos += 2;
                    return .{ .kind = .pipe_pipe, .text = "" };
                }
                return error.UnexpectedChar;
            },
            '\'' => {
                // Single-quoted string literal. No escapes in v1; a
                // literal like `'it\'s'` would need either `''` doubling
                // or `\'` escapes. Future work.
                self.pos += 1;
                const start = self.pos;
                while (self.pos < self.src.len and self.src[self.pos] != '\'') self.pos += 1;
                if (self.pos >= self.src.len) return error.UnterminatedString;
                const text = self.src[start..self.pos];
                self.pos += 1; // consume closing quote
                return .{ .kind = .string, .text = text };
            },
            '"' => {
                // Double-quoted identifier (SQL-standard): `"id"`, `"my col"`,
                // a column named like a keyword. The quotes are syntax; the
                // text is the column name, emitted as a plain ident token so
                // resolution treats it identically to a bare identifier. A
                // quoted path (`"a"."b"`, or a doubled quote) keeps its quotes:
                // resolveColumn binds it by segments.
                const start = self.pos;
                while (true) {
                    self.pos += 1;
                    while (self.pos < self.src.len and self.src[self.pos] != '"') self.pos += 1;
                    if (self.pos >= self.src.len) return error.UnterminatedString;
                    self.pos += 1; // consume closing quote
                    if (self.pos < self.src.len and self.src[self.pos] == '"') continue; // doubled quote
                    if (self.pos + 1 < self.src.len and self.src[self.pos] == '.' and self.src[self.pos + 1] == '"') {
                        self.pos += 1;
                        continue;
                    }
                    break;
                }
                return .{ .kind = .ident, .text = @import("../parquet/metadata.zig").unquoteIdent(self.src[start..self.pos]) };
            },
            else => {},
        }
        if (isDigit(c) or (c == '.' and self.pos + 1 < self.src.len and isDigit(self.src[self.pos + 1]))) {
            const start = self.pos;
            var saw_dot = false;
            self.pos = digitsEnd(self.src, self.pos);
            if (self.pos < self.src.len and self.src[self.pos] == '.') {
                saw_dot = true;
                self.pos = digitsEnd(self.src, self.pos + 1);
            }
            // An exponent is `e`, an optional sign and digits, as the SQL lexer writes one; an `e` without them is a
            // name character after the number (`1else`), refused below.
            var saw_exp = false;
            if (self.pos < self.src.len and (self.src[self.pos] == 'e' or self.src[self.pos] == 'E')) {
                var at = self.pos + 1;
                if (at < self.src.len and (self.src[at] == '+' or self.src[at] == '-')) at += 1;
                if (at < self.src.len and isDigit(self.src[at])) {
                    self.pos = digitsEnd(self.src, at);
                    saw_exp = true;
                }
            }
            // A name character right after a number makes the whole token no number (`1e5AS`, `12abc`), as the SQL
            // lexer has it.
            if (self.pos < self.src.len and (isIdentCont(self.src[self.pos]) or self.src[self.pos] >= 0x80)) return error.BadNumber;
            return .{
                .kind = if (saw_dot or saw_exp) .number_float else .number_int,
                .text = self.src[start..self.pos],
            };
        }
        if (isIdentStart(c)) {
            const start = self.pos;
            while (self.pos < self.src.len and isIdentCont(self.src[self.pos])) self.pos += 1;
            // A dotted path (`r.key`) names a nested leaf: one identifier.
            while (self.pos + 1 < self.src.len and self.src[self.pos] == '.' and isIdentStart(self.src[self.pos + 1])) {
                self.pos += 1;
                while (self.pos < self.src.len and isIdentCont(self.src[self.pos])) self.pos += 1;
            }
            return .{ .kind = .ident, .text = self.src[start..self.pos] };
        }
        return error.UnexpectedChar;
    }
};

fn isSpace(c: u8) bool {
    return c == ' ' or c == '\t' or c == '\r' or c == '\n';
}

fn isDigit(c: u8) bool {
    return c >= '0' and c <= '9';
}

fn isIdentStart(c: u8) bool {
    return (c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or c == '_';
}

fn isIdentCont(c: u8) bool {
    return isIdentStart(c) or isDigit(c);
}

/// An output name as written after AS: a double-quoted one is its text, a doubled quote inside it one quote
/// (`"a""b"` names `a"b`). The lexer keeps such a name quoted, as a column reference it is a quoted path.
fn aliasName(arena: std.mem.Allocator, text: []const u8) Error![]const u8 {
    if (text.len < 2 or text[0] != '"' or text[text.len - 1] != '"') return text;
    var i: usize = 1;
    while (i < text.len - 1) : (i += 1) if (text[i] == '"') {
        // A quote inside one quoted name comes doubled; anything else (`"a"."b"`) is no single quoted name.
        if (i + 1 >= text.len - 1 or text[i + 1] != '"') return text;
        i += 1;
    };
    return std.mem.replaceOwned(u8, arena, text[1 .. text.len - 1], "\"\"", "\"");
}

fn binaryNode(arena: std.mem.Allocator, op: Op, left: syntax.Expr, right: syntax.Expr) Error!syntax.Expr {
    const l = try arena.create(syntax.Expr);
    l.* = left;
    const r = try arena.create(syntax.Expr);
    r.* = right;
    return .{ .binary = .{ .op = op, .left = l, .right = r } };
}

pub fn unaryNode(arena: std.mem.Allocator, inner: syntax.Expr) Error!syntax.Expr {
    const p = try arena.create(syntax.Expr);
    p.* = inner;
    return .{ .negate = p };
}

pub fn plusNode(arena: std.mem.Allocator, inner: syntax.Expr) Error!syntax.Expr {
    const p = try arena.create(syntax.Expr);
    p.* = inner;
    return .{ .plus = p };
}

pub const ParseFailure = struct {
    err: Error,
    diag: Diag = .{},
};

pub const SelectSyntaxPrefix = struct {
    items: []syntax.SelectItem,
    tail_err: ?ParseFailure = null,
};

pub const AggSyntaxPrefix = struct {
    calls: []syntax.Aggregate,
    tail_err: ?ParseFailure = null,
};

pub fn parseSelectSyntax(arena: std.mem.Allocator, src: []const u8) Error![]syntax.SelectItem {
    const read = try parseSelectSyntaxPrefix(arena, src);
    return if (read.tail_err) |failure| failure.err else read.items;
}

/// Parse comma-separated GROUP BY / select items without binding, retaining the
/// valid leading items and recording the first syntax error and diagnostic so
/// callers bind the prefix before reporting the trailing syntax error.
pub fn parseSelectSyntaxPrefix(arena: std.mem.Allocator, src: []const u8) error{OutOfMemory}!SelectSyntaxPrefix {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return .{ .items = &.{}, .tail_err = .{ .err = error.EmptyExpr } };
    var items: std.ArrayList(syntax.SelectItem) = .empty;
    var lex: Lexer = .{ .src = trimmed };
    while (true) {
        var item_diag: Diag = .{};
        lex.diag = &item_diag;
        const item_start = lex.pos;
        const e = parseExpr(arena, &lex) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
        };
        const expr_end = lex.pos;
        var alias: ?[]const u8 = null;
        const after = lex.peek() catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
        };
        if (after.kind == .ident and asciiEqIgnoreCase(after.text, "AS")) {
            _ = lex.next() catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
            };
            const id = lex.next() catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
            };
            if (id.kind != .ident) return .{ .items = items.items, .tail_err = .{ .err = error.ExpectedIdentifier, .diag = item_diag } };
            alias = aliasName(arena, id.text) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
            };
        }
        try items.append(arena, .{
            .expr = e,
            .alias = alias,
            .display = std.mem.trim(u8, lex.src[item_start..expr_end], " \t\r\n"),
        });
        const sep = lex.next() catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .items = items.items, .tail_err = .{ .err = err, .diag = item_diag } };
        };
        switch (sep.kind) {
            .eof => break,
            .comma => continue,
            else => return .{ .items = items.items, .tail_err = .{ .err = error.TrailingTokens, .diag = item_diag } },
        }
    }
    return .{ .items = items.items };
}

pub fn parseAggSyntax(arena: std.mem.Allocator, src: []const u8) Error![]syntax.Aggregate {
    const read = try parseAggSyntaxPrefix(arena, src);
    return if (read.tail_err) |failure| failure.err else read.calls;
}

/// Parse comma-separated aggregate calls without binding, retaining the valid
/// leading calls and recording the first syntax error and diagnostic so
/// `sum(missing), bogus(k)` binds `sum(missing)` before reporting `bogus`.
pub fn parseAggSyntaxPrefix(arena: std.mem.Allocator, src: []const u8) error{OutOfMemory}!AggSyntaxPrefix {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return .{ .calls = &.{}, .tail_err = .{ .err = error.EmptyAggregate } };
    var calls: std.ArrayList(syntax.Aggregate) = .empty;
    var lex: Lexer = .{ .src = trimmed };
    while (true) {
        var item_diag: Diag = .{};
        lex.diag = &item_diag;
        const call = parseAggCall(arena, &lex) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .calls = calls.items, .tail_err = .{ .err = err, .diag = item_diag } };
        };
        try calls.append(arena, call);
        const sep = lex.next() catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .calls = calls.items, .tail_err = .{ .err = err, .diag = item_diag } };
        };
        switch (sep.kind) {
            .eof => break,
            .comma => continue,
            else => return .{ .calls = calls.items, .tail_err = .{ .err = error.TrailingTokens, .diag = item_diag } },
        }
    }
    return .{ .calls = calls.items };
}

fn parseExpr(arena: std.mem.Allocator, lex: *Lexer) Error!syntax.Expr {
    var left = try parseTerm(arena, lex);
    while (true) {
        const tk = try lex.peek();
        const op: Op = switch (tk.kind) {
            .plus => .add,
            .minus => .sub,
            // SQL `||` binds at the same precedence as `+`/`-`. Strings
            // and numerics live in disjoint type lanes — the eval layer
            // surfaces TypeMismatch if a user mixes them.
            .pipe_pipe => .concat,
            else => return left,
        };
        _ = try lex.next();
        const right = try parseTerm(arena, lex);
        left = try binaryNode(arena, op, left, right);
    }
}

fn parseTerm(arena: std.mem.Allocator, lex: *Lexer) Error!syntax.Expr {
    var left = try parseFactor(arena, lex);
    while (true) {
        const tk = try lex.peek();
        const op: Op = switch (tk.kind) {
            .star => .mul,
            .slash => .div,
            .slash_slash => .intdiv,
            .percent => .mod,
            else => return left,
        };
        _ = try lex.next();
        const right = try parseFactor(arena, lex);
        left = try binaryNode(arena, op, left, right);
    }
}

fn parseFactor(arena: std.mem.Allocator, lex: *Lexer) Error!syntax.Expr {
    const tk = try lex.next();
    switch (tk.kind) {
        .minus => {
            // Self-recursive, so it needs the parse-recursion guard parens get: `- - - x` overflows the parser's own
            // stack before any node exists to measure.
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseFactor(arena, lex);
            lex.depth -= 1;
            return unaryNode(arena, inner);
        },
        .plus => {
            // A unary plus parses as a unary minus does, under the same recursion guard.
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseFactor(arena, lex);
            lex.depth -= 1;
            return plusNode(arena, inner);
        },
        .number_int => return .{ .number = .{ .token = tk.text, .floating = false } },
        .number_float => return .{ .number = .{ .token = tk.text, .floating = true } },
        .string => return .{ .string = tk.text },
        .ident => {
            // IDENT followed by `(` is a function call; otherwise it's
            // a column reference. Function names are matched
            // case-insensitively against `ast.Func`.
            const after = try lex.peek();
            if (after.kind == .lparen) {
                _ = try lex.next(); // consume '('
                return parseCall(arena, lex, tk.text);
            }
            if (asciiEqIgnoreCase(tk.text, "CASE")) return parseCase(arena, lex);
            return .{ .column = tk.text };
        },
        .lparen => {
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseExpr(arena, lex);
            lex.depth -= 1;
            const close = try lex.next();
            if (close.kind != .rparen) return error.ExpectedRParen;
            return inner;
        },
        .eof => return error.UnexpectedEnd,
        else => return error.UnexpectedChar,
    }
}

/// Parse a function call body: `arg1, arg2, ... )`. The opening `(`
/// has already been consumed.
fn parseCall(
    arena: std.mem.Allocator,
    lex: *Lexer,
    name: []const u8,
) Error!syntax.Expr {
    if (syntax.resolveFunc(name) == null) return error.UnknownFunction;

    var args: std.ArrayList(*const syntax.Expr) = .empty;
    // Empty arg list: `func()`.
    const first = try lex.peek();
    if (first.kind == .rparen) {
        _ = try lex.next();
    } else {
        while (true) {
            const arg = try arena.create(syntax.Expr);
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            arg.* = try parseExpr(arena, lex);
            lex.depth -= 1;
            try args.append(arena, arg);
            const sep = try lex.next();
            switch (sep.kind) {
                .comma => continue,
                .rparen => break,
                else => return error.ExpectedRParen,
            }
        }
    }

    return .{ .call = .{ .name = name, .args = args.items } };
}

/// A searched `CASE WHEN cond THEN value ... [ELSE value] END`, `CASE` already read. Each condition is a predicate
/// in the filter grammar (its text runs to the THEN that closes it); each value an expression or NULL.
fn parseCase(arena: std.mem.Allocator, lex: *Lexer) Error!syntax.Expr {
    lex.depth += 1;
    defer lex.depth -= 1;
    if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    var whens: std.ArrayList(syntax.Expr.When) = .empty;
    var first = try lex.next();
    if (first.kind != .ident or !asciiEqIgnoreCase(first.text, "WHEN")) return error.UnsupportedCase;
    var else_: ?*syntax.Expr = null;
    while (true) {
        const cond_start = lex.pos;
        const then_at = (try findThen(lex.src, cond_start)) orelse return error.UnsupportedCase;
        const cond = try filter_parser.parseSyntaxIn(arena, lex.src[cond_start..then_at], lex.diag, lex.depth);
        lex.pos = then_at + "THEN".len;
        try whens.append(arena, .{ .cond = cond, .then = try caseValue(arena, lex) });
        first = try lex.next();
        if (first.kind != .ident) return error.UnsupportedCase;
        if (asciiEqIgnoreCase(first.text, "WHEN")) continue;
        if (asciiEqIgnoreCase(first.text, "ELSE")) {
            else_ = try caseValue(arena, lex);
            first = try lex.next();
        }
        if (first.kind != .ident or !asciiEqIgnoreCase(first.text, "END")) return error.UnsupportedCase;
        break;
    }
    return .{ .case_ = .{ .whens = whens.items, .else_ = else_ } };
}

/// A CASE branch value: NULL (null), or an expression.
fn caseValue(arena: std.mem.Allocator, lex: *Lexer) Error!?*syntax.Expr {
    const tk = try lex.peek();
    if (tk.kind == .ident and asciiEqIgnoreCase(tk.text, "NULL")) {
        _ = try lex.next();
        return null;
    }
    const v = try arena.create(syntax.Expr);
    v.* = try parseExpr(arena, lex);
    return v;
}

/// Where the THEN closing a WHEN condition that starts at `from` sits: the first outermost-level word THEN, quoted
/// spans and parentheses stepped over, and a nested CASE's own THENs skipped until its END.
fn findThen(src: []const u8, from: usize) Error!?usize {
    var i = from;
    var parens: usize = 0;
    var cases: usize = 0;
    while (i < src.len) {
        const c = src[i];
        if (c == '\'' or c == '"') {
            i += 1;
            while (i < src.len) : (i += 1) {
                if (src[i] != c) continue;
                if (i + 1 < src.len and src[i + 1] == c) i += 1 else break;
            }
            if (i >= src.len) return error.UnterminatedString;
            i += 1;
            continue;
        }
        if (c == '(') parens += 1;
        if (c == ')') parens -|= 1;
        if (parens == 0 and isIdentStart(c) and (i == 0 or !isIdentCont(src[i - 1]))) {
            const start = i;
            while (i < src.len and isIdentCont(src[i])) i += 1;
            const word = src[start..i];
            if (asciiEqIgnoreCase(word, "CASE")) cases += 1;
            if (asciiEqIgnoreCase(word, "END")) cases -|= 1;
            if (cases == 0 and asciiEqIgnoreCase(word, "THEN")) return start;
            continue;
        }
        i += 1;
    }
    return null;
}

pub const resolveFunc = syntax.resolveFunc;

fn asciiEqIgnoreCase(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| {
        const xl = if (x >= 'A' and x <= 'Z') x + 32 else x;
        const yl = if (y >= 'A' and y <= 'Z') y + 32 else y;
        if (xl != yl) return false;
    }
    return true;
}

// ============================================================
// Aggregate parser — `--aggregate "sum(cost) FILTER (WHERE foo = 'bar') AS x, ..."`
// ============================================================

fn parseAggCall(
    arena: std.mem.Allocator,
    lex: *Lexer,
) Error!syntax.Aggregate {
    // 1. Function name (sum, count, min, max, avg, avg_state).
    const name_tok = try lex.next();
    if (name_tok.kind != .ident) return error.ExpectedAggFunc;
    const call_start = @intFromPtr(name_tok.text.ptr) - @intFromPtr(lex.src.ptr);
    const state = asciiEqIgnoreCase(name_tok.text, "avg_state");
    const boolean_only = isBooleanAggName(name_tok.text);
    var func: agg.AggFunc = if (state) .avg else resolveAggFunc(name_tok.text) orelse return error.UnknownAggFunc;

    // 2. Open paren.
    const lp = try lex.next();
    if (lp.kind != .lparen) return error.ExpectedLParen;

    // 3. Argument: `*` only valid for count; otherwise a regular expression.
    var arg: ?syntax.Expr = null;
    var second: ?syntax.Expr = null;
    const peek = try lex.peek();
    if (peek.kind == .star) {
        if (func != .count) return error.StarOnlyValidInCount;
        _ = try lex.next();
    } else {
        if (func == .count and peek.kind == .ident and asciiEqIgnoreCase(peek.text, "DISTINCT")) {
            _ = try lex.next();
            func = .count_distinct;
        }
        lex.depth += 1;
        if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
        arg = try parseExpr(arena, lex);
        lex.depth -= 1;
        const takes = aggSecond(name_tok.text);
        const next = try lex.peek();
        if (takes == .required or (takes == .optional and next.kind == .comma)) {
            const comma = try lex.next();
            if (comma.kind != .comma) return error.BadAggArg;
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            second = try parseExpr(arena, lex);
            lex.depth -= 1;
        }
    }

    const rp = try lex.next();
    if (rp.kind != .rparen) return error.ExpectedRParen;

    // 4. Optional FILTER (WHERE pred). The predicate is parsed by the
    //    `filter` parser (same syntax as `--filter`). We delimit the
    //    body by paren-depth scanning over the source string, then
    //    strip the leading WHERE keyword.
    var where: ?syntax.Predicate = null;
    const after_call = try lex.peek();
    if (after_call.kind == .ident and asciiEqIgnoreCase(after_call.text, "FILTER")) {
        _ = try lex.next();
        const lp2 = try lex.next();
        if (lp2.kind != .lparen) return error.ExpectedLParen;

        // The matching closing paren, stepping over quoted spans (a doubled quote escaping itself), so a parenthesis
        // inside a string literal or quoted name neither opens nor closes the body.
        const body_start = lex.pos;
        var depth: usize = 1;
        var i = body_start;
        while (i < lex.src.len) : (i += 1) {
            switch (lex.src[i]) {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if (depth == 0) break;
                },
                '\'', '"' => |q| {
                    i += 1;
                    while (i < lex.src.len) : (i += 1) {
                        if (lex.src[i] != q) continue;
                        if (i + 1 < lex.src.len and lex.src[i + 1] == q) i += 1 else break;
                    }
                },
                else => {},
            }
        }
        if (depth != 0) return error.ExpectedRParen;
        const body = std.mem.trim(u8, lex.src[body_start..i], " \t\r\n");
        lex.pos = i + 1; // skip closing `)`

        if (body.len < 6 or !asciiEqIgnoreCase(body[0..5], "WHERE")) return error.ExpectedWhere;
        const pred_str = std.mem.trim(u8, body[5..], " \t\r\n");
        where = try filter_parser.parseSyntaxWithDiag(arena, pred_str, lex.diag);
    }

    // 5. Optional AS alias. Default = function name (sum / count / ...), with the call's text kept for when that
    //    name is not unique (see `default_name`).
    var alias: []const u8 = name_tok.text;
    var default_name: ?[]const u8 = std.mem.trim(u8, lex.src[call_start..lex.pos], " \t\r\n");
    const after_filter = try lex.peek();
    if (after_filter.kind == .ident and asciiEqIgnoreCase(after_filter.text, "AS")) {
        _ = try lex.next();
        const alias_tok = try lex.next();
        if (alias_tok.kind != .ident) return error.ExpectedIdentifier;
        alias = try aliasName(arena, alias_tok.text);
        default_name = null;
    }

    return .{
        .func = func,
        .arg = arg,
        .arg2 = second,
        .where = where,
        .alias = alias,
        .default_name = default_name,
        .state = state,
        .boolean_only = boolean_only,
    };
}

/// `bool_or(b)` and `bool_and(b)` over a BOOLEAN are `max(b)` and `min(b)`: the largest of false and true is true, and an
/// all-NULL group is NULL, as DuckDB's.
pub fn isBooleanAggName(name: []const u8) bool {
    return asciiEqIgnoreCase(name, "bool_or") or asciiEqIgnoreCase(name, "bool_and");
}

/// The aggregate functions SQL names (the ones `resolveAggFunc` knows but `count_distinct`, which SQL spells
/// `count(DISTINCT x)`, and `avg_state`, which is added here): the one list the SQL front end reads.
pub fn isSqlAggName(name: []const u8) bool {
    return !asciiEqIgnoreCase(name, "count_distinct") and (resolveAggFunc(name) != null or asciiEqIgnoreCase(name, "avg_state"));
}

/// Whether an aggregate takes a second argument after the first: `quantile_cont` needs it, `string_agg` may.
pub const Second = enum { none, required, optional };

pub fn aggSecond(name: []const u8) Second {
    if (asciiEqIgnoreCase(name, "quantile_cont") or resolveArgName(name) != null) return .required;
    if (isStringAggName(name)) return .optional;
    return .none;
}

fn resolveArgName(name: []const u8) ?agg.AggFunc {
    if (asciiEqIgnoreCase(name, "arg_max") or asciiEqIgnoreCase(name, "argmax") or asciiEqIgnoreCase(name, "max_by")) return .arg_max;
    if (asciiEqIgnoreCase(name, "arg_min") or asciiEqIgnoreCase(name, "argmin") or asciiEqIgnoreCase(name, "min_by")) return .arg_min;
    return null;
}

pub fn isStringAggName(name: []const u8) bool {
    return asciiEqIgnoreCase(name, "string_agg") or asciiEqIgnoreCase(name, "group_concat") or asciiEqIgnoreCase(name, "listagg");
}

pub fn resolveAggFunc(name: []const u8) ?agg.AggFunc {
    if (asciiEqIgnoreCase(name, "bool_or")) return .max;
    if (asciiEqIgnoreCase(name, "bool_and")) return .min;
    if (asciiEqIgnoreCase(name, "count")) return .count;
    if (asciiEqIgnoreCase(name, "count_distinct")) return .count_distinct;
    if (asciiEqIgnoreCase(name, "sum")) return .sum;
    if (asciiEqIgnoreCase(name, "min")) return .min;
    if (asciiEqIgnoreCase(name, "max")) return .max;
    if (asciiEqIgnoreCase(name, "avg")) return .avg;
    if (asciiEqIgnoreCase(name, "var_samp") or asciiEqIgnoreCase(name, "variance")) return .var_samp;
    if (asciiEqIgnoreCase(name, "var_pop")) return .var_pop;
    if (asciiEqIgnoreCase(name, "stddev_samp") or asciiEqIgnoreCase(name, "stddev")) return .stddev_samp;
    if (asciiEqIgnoreCase(name, "stddev_pop")) return .stddev_pop;
    if (asciiEqIgnoreCase(name, "approx_count_distinct")) return .approx_count_distinct;
    if (asciiEqIgnoreCase(name, "median") or asciiEqIgnoreCase(name, "quantile_cont")) return .quantile_cont;
    if (isStringAggName(name)) return .string_agg;
    if (resolveArgName(name)) |f| return f;
    return null;
}
