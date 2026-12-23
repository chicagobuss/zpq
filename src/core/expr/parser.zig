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
//! `AS` is case-insensitive (`as` works too).
//! Identifiers reference column names; resolution to `(col_idx,
//! physical_type)` happens here so the AST is fully typed.

const std = @import("std");
const digitsEnd = @import("number_text.zig").digitsEnd;
const ast = @import("ast.zig");
const syntax = @import("syntax.zig");
const agg = @import("agg.zig");
const schema = @import("../schema.zig");
const types = @import("../types.zig");
const metadata = @import("../parquet/metadata.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_parser = @import("../filter/parser.zig");
const limits = @import("../limits.zig");
const regex = @import("regex.zig");
const calendar = @import("calendar.zig");
const hll = @import("aggregate/hll.zig");
const diag_mod = @import("../diag.zig");
const Diag = diag_mod.Diag;
const sql_literals = @import("sql_literals.zig");
const rules_mod = @import("../rules.zig");
const resolver_mod = @import("../resolver.zig");
pub const Rules = rules_mod.Rules;
const Resolver = resolver_mod.Resolver;
const SingleTableResolver = resolver_mod.SingleTableResolver;

pub const Error = error{
    EmptyExpr,
    EmptyAggregate,
    UnexpectedChar,
    /// `%`, which zpq does not have.
    ModuloNotSupported,
    /// A STRUCT, LIST or MAP column named where a value is wanted (`SELECT st`): its leaves are the values.
    NestedColumnSelected,
    UnexpectedEnd,
    BadNumber,
    UnknownColumn,
    /// A bare name with no top-level match names leaves in several groups.
    AmbiguousColumn,
    UnsupportedColumnType,
    UnterminatedString,
    TypeMismatch,
    UnknownFunction,
    UnknownAggFunc,
    WrongArity,
    BadAggArg,
    ExpectedLParen,
    ExpectedRParen,
    ExpectedIdentifier,
    ExpectedWhere,
    ExpectedAggFunc,
    StarOnlyValidInCount,
    TrailingTokens,
    ExpressionTooDeep,
    UnsupportedAggType,
    /// A UINT64 column used as an operand. Expressions compute in i64, where values >= 2^63 have no representation,
    /// so arithmetic and functions over such a column are refused rather than answered wrongly.
    Unsigned64Operand,
    /// A product's scale would pass 38 digits, which no DECIMAL holds.
    DecimalScaleTooLarge,
    /// A DECIMAL column whose declared precision/scale no DECIMAL can have (precision 1..38, scale 0..precision).
    InvalidDecimalType,
    /// A GROUP BY term names an aggregate (by a SELECT alias or position).
    AggregateInGroupBy,
    /// A CASE zpq does not evaluate: the simple form (`CASE x WHEN 1 ...`), branches of types with no common one, or
    /// every branch NULL.
    UnsupportedCase,
    /// A `date_trunc`/`date_part` part zpq does not have, or one the function does not take.
    UnsupportedDatePart,
    /// An INTERVAL literal outside a supported temporal expression.
    IntervalNotSupported,
} || std.mem.Allocator.Error || filter_parser.Error || regex.Error;

/// A bare UINT64 reference is fine on its own (selected, grouped by, aggregated); as an operand it is not.
fn rejectUnsigned64Operand(e: ast.Expr) Error!void {
    if (e == .col_ref and e.col_ref.unsigned_64) return error.Unsigned64Operand;
}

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
                return .{ .kind = .ident, .text = metadata.unquoteIdent(self.src[start..self.pos]) };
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

/// Parse a comma-separated list of `expr [AS alias]` items.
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

fn ExprNode(comptime bound: bool) type {
    return if (bound) ast.Expr else syntax.Expr;
}
fn AggNode(comptime bound: bool) type {
    return if (bound) agg.AggCall else syntax.Aggregate;
}
fn SelectNode(comptime bound: bool) type {
    return if (bound) ast.SelectItem else syntax.SelectItem;
}
fn PredicateNode(comptime bound: bool) type {
    return if (bound) filter_ast.Filter else syntax.Predicate;
}

fn syntaxArgs(arena: std.mem.Allocator, args: []const *syntax.Expr) Error![]const *const syntax.Expr {
    const out = try arena.alloc(*const syntax.Expr, args.len);
    for (out, args) |*o, a| o.* = a;
    return out;
}

fn binaryNode(comptime bound: bool, arena: std.mem.Allocator, file: *const schema.FileMetaData, diag: ?*Diag, op: ast.Op, left: ExprNode(bound), right: ExprNode(bound)) Error!ExprNode(bound) {
    if (bound) return bindBinop(arena, file, diag, op, left, right);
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

pub fn parseSelect(arena: std.mem.Allocator, src: []const u8, file: *const schema.FileMetaData, diag: ?*Diag) Error![]ast.SelectItem {
    return parseSelectOf(true, arena, src, file, diag);
}

pub const ParseFailure = struct {
    err: Error,
    diag: Diag = .{},
};

pub const SelectSyntaxPrefix = struct {
    items: []const syntax.SelectItem,
    tail_err: ?ParseFailure = null,
};

pub const AggSyntaxPrefix = struct {
    calls: []const syntax.Aggregate,
    tail_err: ?ParseFailure = null,
};

pub fn parseSelectSyntax(arena: std.mem.Allocator, src: []const u8) Error![]syntax.SelectItem {
    return parseSelectOf(false, arena, src, undefined, null);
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
        const e = parseExpr(false, arena, &lex, undefined) catch |err| {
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

pub fn parseAggList(arena: std.mem.Allocator, src: []const u8, file: *const schema.FileMetaData, diag: ?*Diag) Error![]agg.AggCall {
    return parseAggListOf(true, arena, src, file, diag);
}

pub fn parseAggSyntax(arena: std.mem.Allocator, src: []const u8) Error![]syntax.Aggregate {
    return parseAggListOf(false, arena, src, undefined, null);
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
        const call = parseAggCall(false, arena, &lex, undefined) catch |err| {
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

/// The syntax tree's depth is checked even when it arrived over a structured request.
pub fn bindSyntax(arena: std.mem.Allocator, node: syntax.Expr, file: *const schema.FileMetaData, diag: ?*Diag) Error!ast.Expr {
    const r = SingleTableResolver.init(file);
    return bindSyntaxWith(arena, node, r.resolver(), Rules.sql, diag);
}

pub fn bindSyntaxWithRules(arena: std.mem.Allocator, node: syntax.Expr, file: *const schema.FileMetaData, rules: Rules, diag: ?*Diag) Error!ast.Expr {
    const r = SingleTableResolver.init(file);
    return bindSyntaxWith(arena, node, r.resolver(), rules, diag);
}

pub fn bindSyntaxWith(arena: std.mem.Allocator, node: syntax.Expr, resolver: Resolver, rules: Rules, diag: ?*Diag) Error!ast.Expr {
    return bindSyntaxAtWith(arena, node, resolver, rules, diag, 0);
}

/// `bindSyntax` for an expression that starts at `level`, counted from the top of the tree it hangs in (a comparison's
/// side): the budget carries across.
pub fn bindSyntaxIn(arena: std.mem.Allocator, node: syntax.Expr, file: *const schema.FileMetaData, diag: ?*Diag, level: u32) Error!ast.Expr {
    const r = SingleTableResolver.init(file);
    return bindSyntaxInWith(arena, node, r.resolver(), Rules.sql, diag, level);
}

pub fn bindSyntaxInWith(arena: std.mem.Allocator, node: syntax.Expr, resolver: Resolver, rules: Rules, diag: ?*Diag, level: u32) Error!ast.Expr {
    return bindSyntaxAtWith(arena, node, resolver, rules, diag, level);
}

fn bindSyntaxAtWith(arena: std.mem.Allocator, node: syntax.Expr, resolver: Resolver, rules: Rules, diag: ?*Diag, depth: u32) Error!ast.Expr {
    const file = resolver.meta;
    if (depth > rules.limits.recursion) return error.ExpressionTooDeep;
    return switch (node) {
        .column => |name| bindColumnWith(arena, resolver, name, diag),
        .number => |n| bindSyntaxNumber(n.token, n.floating),
        .string => |value| .{ .literal = .{ .str = value } },
        .bool_ => |v| .{ .literal = .{ .bool_ = v } },
        .null_ => .{ .literal = .null_ },
        .negate => |inner| bindNegate(arena, file, diag, try bindSyntaxAtWith(arena, inner.*, resolver, rules, diag, depth + 1)),
        .plus => |inner| blk: {
            var cur = inner.*;
            while (cur == .plus) cur = cur.plus.*;
            break :blk bindPlus(try bindSyntaxAtWith(arena, cur, resolver, rules, diag, depth));
        },
        // `.neg` is the binder's own form of unary negation (`bindNegate`), not an operator a frontend writes; a plan that
        // carries it as a binary one is refused here, whichever wire version brought it.
        .binary => |b| blk: {
            if (b.op == .neg) return error.BadOperator;
            break :blk bindBinop(arena, file, diag, b.op, try bindSyntaxAtWith(arena, b.left.*, resolver, rules, diag, depth + 1), try bindSyntaxAtWith(arena, b.right.*, resolver, rules, diag, depth + 1));
        },
        .call => |c| blk: {
            if (std.mem.eql(u8, c.name, "interval$")) return error.IntervalNotSupported;
            const func = resolveFunc(c.name) orelse {
                if (diag != null) for (c.args) |arg| {
                    const e = bindSyntaxAtWith(arena, arg.*, resolver, rules, null, depth + 1) catch continue;
                    if (!e.isInt96()) continue;
                    const d = noteMismatch(diag) orelse break;
                    d.what.append(c.name);
                    d.what.append("(INT96");
                    if ((asciiEqIgnoreCase(c.name, "CAST") or asciiEqIgnoreCase(c.name, "TRY_CAST")) and
                        c.args.len == 2 and c.args[1].* == .string)
                    {
                        d.what.append(" AS ");
                        d.what.append(c.args[1].string);
                    }
                    d.what.append(")");
                    break;
                };
                return error.UnknownFunction;
            };
            const args = try arena.alloc(*ast.Expr, c.args.len);
            for (c.args, args) |arg, *out| {
                out.* = try arena.create(ast.Expr);
                out.*.* = try bindSyntaxAtWith(arena, arg.*, resolver, rules, diag, depth + 1);
            }
            break :blk bindNamedCall(arena, file, diag, c.name, func, args);
        },
        .cast_text => |inner| blk: {
            const args = try arena.alloc(*ast.Expr, 1);
            args[0] = try arena.create(ast.Expr);
            args[0].* = try bindSyntaxAtWith(arena, inner.*, resolver, rules, diag, depth + 1);
            break :blk bindCall(arena, file, .cast_text, args) catch |err| noteCall(err, diag, file, "CAST", .cast_text, args);
        },
        .case_ => |c| blk: {
            const whens = try arena.alloc(ast.Case.When, c.whens.len);
            for (c.whens, whens) |w, *out| out.* = .{ .cond = try filter_parser.bindSyntaxInWith(arena, w.cond, resolver, rules, diag, depth), .then = try bindNullableSyntaxWith(arena, w.then, resolver, rules, diag, depth + 1) };
            break :blk bindCase(arena, file, diag, whens, try bindNullableSyntaxWith(arena, c.else_, resolver, rules, diag, depth + 1));
        },
    };
}

fn bindSyntaxNumber(token: []const u8, floating: bool) Error!ast.Expr {
    // Wire values are literal tokens, not an alternate route for signs or expressions. A float token is whatever the
    // SQL lexer writes as one (`1e10`, `1e-7`, `.5`, `1.`), which the filter parser takes alike.
    if (floating) return if (isFloatToken(token)) bindNumber(token, true) else error.BadNumber;
    var lex: Lexer = .{ .src = token };
    const number = try lex.next();
    if (number.kind != .number_int) return error.BadNumber;
    if ((try lex.next()).kind != .eof) return error.TrailingTokens;
    return bindNumber(number.text, false);
}

fn bindNullableSyntaxWith(arena: std.mem.Allocator, node: ?*const syntax.Expr, resolver: Resolver, rules: Rules, diag: ?*Diag, depth: u32) Error!?*ast.Expr {
    const n = node orelse return null;
    const out = try arena.create(ast.Expr);
    out.* = try bindSyntaxAtWith(arena, n.*, resolver, rules, diag, depth);
    return out;
}

/// `approx_count_distinct` hashes a column's values at the width DuckDB's type for it has, so the column must be one
/// whose type zpq reproduces (`hll.kindOf`): refused by name otherwise.
fn checkSketchColumn(func: agg.AggFunc, arg: ?ast.Expr, file: ?*const schema.FileMetaData) Error!void {
    if (func != .approx_count_distinct) return;
    const f = file orelse return error.UnsupportedAggType;
    if (hll.kindOf(f, arg orelse return error.BadAggArg) == null) return error.UnsupportedAggType;
}

pub fn bindAggSyntax(arena: std.mem.Allocator, node: syntax.Aggregate, file: *const schema.FileMetaData, diag: ?*Diag) Error!agg.AggCall {
    const r = SingleTableResolver.init(file);
    return bindAggSyntaxWith(arena, node, r.resolver(), Rules.wire, diag);
}

pub fn bindAggSyntaxWith(arena: std.mem.Allocator, node: syntax.Aggregate, resolver: Resolver, rules: Rules, diag: ?*Diag) Error!agg.AggCall {
    const file = resolver.meta;
    const arg = if (node.arg) |arg| try bindSyntaxWith(arena, arg, resolver, rules, diag) else null;
    const where = if (node.where) |f| try filter_parser.bindSyntaxWith(arena, f, resolver, rules, diag) else null;
    if (arg == null and node.func != .count) return error.StarOnlyValidInCount;
    if (node.state and node.func != .avg) return error.BadAggArg;
    const refuse_temporal = switch (rules.temporalAgg(node.func)) {
        .refuse => true,
        .raw_ticks => false,
        .from_call => node.sql_temporals,
    };
    if (refuse_temporal and arg != null and arg.?.temporal() != null)
        return noteAggError(error.UnsupportedAggType, diag, file, node.func, arg, null);
    checkSketchColumn(node.func, arg, file) catch |err| return noteAggError(err, diag, file, node.func, arg, null);
    const second = if (node.arg2) |a| try bindSyntaxWith(arena, a, resolver, rules, diag) else null;
    return bindAggregate(node.func, arg, second, where, node.alias, node.default_name, node.state, node.boolean_only) catch |err|
        noteAggError(err, diag, file, node.func, arg, second);
}

/// `bool_and`/`bool_or` (`min`/`max` of a BOOLEAN) over another type, the one type mismatch an aggregate's binding has.
fn noteAggError(err: Error, diag: ?*Diag, file: ?*const schema.FileMetaData, func: agg.AggFunc, arg: ?ast.Expr, second: ?ast.Expr) Error {
    if (err == error.UnsupportedAggType and ((arg != null and arg.?.isInterval()) or (second != null and second.?.isInterval()))) {
        const d = noteMismatch(diag) orelse return error.TypeMismatch;
        d.what.append(@tagName(func));
        d.what.append("(");
        if (arg) |a| appendType(&d.what, file, a);
        if (second) |s| {
            d.what.append(", ");
            appendType(&d.what, file, s);
        }
        d.what.append(")");
        d.hint = interval_hint;
        return error.TypeMismatch;
    }
    if (err == error.UnsupportedAggType and arg != null and (arg.?.isInt96() or
        ((func == .sum or func == .avg) and arg.?.temporal() != null)))
    {
        const d = noteMismatch(diag) orelse return error.TypeMismatch;
        d.what.append(@tagName(func));
        d.what.append("(");
        appendType(&d.what, file, arg.?);
        d.what.append(")");
        return error.TypeMismatch;
    }
    if (err != error.TypeMismatch) return err;
    const d = noteMismatch(diag) orelse return err;
    d.what.append(if (func == .min) "bool_and(" else "bool_or(");
    if (arg) |a| appendType(&d.what, file, a);
    d.what.append(")");
    d.hint = "bool_and and bool_or take a BOOLEAN";
    return err;
}

fn parseSelectOf(
    comptime bound: bool,
    arena: std.mem.Allocator,
    src: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error![]SelectNode(bound) {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return error.EmptyExpr;

    var items: std.ArrayList(SelectNode(bound)) = .empty;
    var lex: Lexer = .{ .src = trimmed, .diag = diag };

    while (true) {
        const item_start = lex.pos;
        const e = try parseExpr(bound, arena, &lex, file);
        const expr_end = lex.pos;
        var alias: ?[]const u8 = null;
        const after = try lex.peek();
        if (after.kind == .ident and asciiEqIgnoreCase(after.text, "AS")) {
            _ = try lex.next();
            const id = try lex.next();
            if (id.kind != .ident) return error.ExpectedIdentifier;
            alias = try aliasName(arena, id.text);
        }
        var item: SelectNode(bound) = .{ .expr = e, .alias = alias };
        if (!bound) item.display = std.mem.trim(u8, lex.src[item_start..expr_end], " \t\r\n");
        try items.append(arena, item);

        const sep = try lex.next();
        switch (sep.kind) {
            .eof => break,
            .comma => continue,
            else => return error.TrailingTokens,
        }
    }
    return items.items;
}

pub fn parseGroupBy(
    arena: std.mem.Allocator,
    src: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error![]ast.SelectItem {
    return parseGroupByOf(arena, src, file, diag, &.{});
}

/// `parseGroupBy` for a SQL GROUP BY over `select`: a bare name no column has, but a SELECT item's alias gives
/// (case-insensitively), is that item's expression, as DuckDB binds `SELECT URL AS Dst ... GROUP BY Dst`. A column of
/// the name wins over the alias. An alias of an aggregate cannot be a key.
pub fn parseGroupByOf(
    arena: std.mem.Allocator,
    src: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
    select: []const ast.SelectColumn,
) Error![]ast.SelectItem {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return error.EmptyExpr;

    var items: std.ArrayList(ast.SelectItem) = .empty;
    var lex: Lexer = .{ .src = trimmed, .diag = diag };

    while (true) {
        const e = if (try aliasKey(arena, &lex, file, select)) |aliased| aliased else try parseExpr(true, arena, &lex, file);
        var alias: ?[]const u8 = null;
        const after = try lex.peek();
        if (after.kind == .ident and asciiEqIgnoreCase(after.text, "AS")) {
            _ = try lex.next();
            const id = try lex.next();
            if (id.kind != .ident) return error.ExpectedIdentifier;
            alias = try aliasName(arena, id.text);
        }
        try items.append(arena, .{ .expr = e, .alias = alias });

        const sep = try lex.next();
        switch (sep.kind) {
            .eof => break,
            .comma => continue,
            else => return error.TrailingTokens,
        }
    }
    return items.items;
}

/// The SELECT item a GROUP BY term at `lex` names by its alias, consumed: a lone undotted name, no column's, that
/// ends the term. Null (and `lex` untouched) for any other term.
fn aliasKey(arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData, select: []const ast.SelectColumn) Error!?ast.Expr {
    if (select.len == 0) return null;
    const save = lex.pos;
    const tok = try lex.next();
    const end = try lex.peek();
    lex.pos = save;
    if (tok.kind != .ident or std.mem.indexOfScalar(u8, tok.text, '.') != null) return null;
    if (end.kind != .comma and end.kind != .eof) return null;
    if (metadata.resolveColumn(file, tok.text)) |_| return null else |err| if (err != error.UnknownColumn) return null;
    for (select) |item| {
        const alias = item.alias orelse continue;
        // The alias as decoded: `x` names no alias `" x "`, which differs from it by its spaces.
        if (!asciiEqIgnoreCase(alias, tok.text)) continue;
        if (item.role == .agg or item.role == .derived) return error.AggregateInGroupBy;
        _ = try lex.next();
        return item.bound_expr orelse try parseExprOnly(arena, item.expr, file, lex.diag);
    }
    return null;
}

/// Parse a single expression. Convenience for callers that already
/// know they only have one (e.g. tests).
pub fn parseExprOnly(
    arena: std.mem.Allocator,
    src: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!ast.Expr {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return error.EmptyExpr;
    var lex: Lexer = .{ .src = trimmed, .diag = diag };
    const e = try parseExpr(true, arena, &lex, file);
    const tail = try lex.next();
    if (tail.kind != .eof) return error.TrailingTokens;
    return e;
}

fn parseExpr(comptime bound: bool, arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData) Error!ExprNode(bound) {
    var left = try parseTerm(bound, arena, lex, file);
    while (true) {
        const tk = try lex.peek();
        const op: ast.Op = switch (tk.kind) {
            .plus => .add,
            .minus => .sub,
            // SQL `||` binds at the same precedence as `+`/`-`. Strings
            // and numerics live in disjoint type lanes — the eval layer
            // surfaces TypeMismatch if a user mixes them.
            .pipe_pipe => .concat,
            else => return left,
        };
        _ = try lex.next();
        const right = try parseTerm(bound, arena, lex, file);
        left = try binaryNode(bound, arena, file, lex.diag, op, left, right);
    }
}

fn parseTerm(comptime bound: bool, arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData) Error!ExprNode(bound) {
    var left = try parseFactor(bound, arena, lex, file);
    while (true) {
        const tk = try lex.peek();
        const op: ast.Op = switch (tk.kind) {
            .star => .mul,
            .slash => .div,
            .slash_slash => .intdiv,
            .percent => .mod,
            else => return left,
        };
        _ = try lex.next();
        const right = try parseFactor(bound, arena, lex, file);
        left = try binaryNode(bound, arena, file, lex.diag, op, left, right);
    }
}

fn parseFactor(comptime bound: bool, arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData) Error!ExprNode(bound) {
    const tk = try lex.next();
    switch (tk.kind) {
        .minus => {
            // Unary minus: parse the next factor and negate. Folds
            // numeric literals at parse time so `-5` lands as a single
            // literal node; non-literal sub-exprs become `0 - expr`.
            //
            // Self-recursive, so it needs the parse-recursion guard parens get: `- - - x` overflows the parser's own
            // stack before any node exists to measure.
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseFactor(bound, arena, lex, file);
            lex.depth -= 1;
            return if (bound) bindNegate(arena, file, lex.diag, inner) else unaryNode(arena, inner);
        },
        .plus => {
            // A unary plus parses as a unary minus does, under the same recursion guard.
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseFactor(bound, arena, lex, file);
            lex.depth -= 1;
            return if (bound) bindPlus(inner) else plusNode(arena, inner);
        },
        .number_int => return if (bound) bindNumber(tk.text, false) else .{ .number = .{ .token = tk.text, .floating = false } },
        .number_float => return if (bound) bindNumber(tk.text, true) else .{ .number = .{ .token = tk.text, .floating = true } },
        .string => {
            return if (bound) .{ .literal = .{ .str = tk.text } } else .{ .string = tk.text };
        },
        .ident => {
            // IDENT followed by `(` is a function call; otherwise it's
            // a column reference. Function names are matched
            // case-insensitively against `ast.Func`.
            const after = try lex.peek();
            if (after.kind == .lparen) {
                _ = try lex.next(); // consume '('
                return parseCall(bound, arena, lex, file, tk.text);
            }
            if (asciiEqIgnoreCase(tk.text, "CASE")) return parseCase(bound, arena, lex, file);
            return if (bound) bindColumn(arena, file, tk.text, lex.diag) else .{ .column = tk.text };
        },
        .lparen => {
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            const inner = try parseExpr(bound, arena, lex, file);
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
/// has already been consumed. Resolves the function by name
/// (case-insensitive) and validates arity + arg types.
fn parseCall(
    comptime bound: bool,
    arena: std.mem.Allocator,
    lex: *Lexer,
    file: *const schema.FileMetaData,
    name: []const u8,
) Error!ExprNode(bound) {
    const func = resolveFunc(name) orelse return error.UnknownFunction;

    var args: std.ArrayList(*ExprNode(bound)) = .empty;
    // Empty arg list: `func()`.
    const first = try lex.peek();
    if (first.kind == .rparen) {
        _ = try lex.next();
    } else {
        while (true) {
            const arg = try arena.create(ExprNode(bound));
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            arg.* = try parseExpr(bound, arena, lex, file);
            lex.depth -= 1;
            if (bound and !(func == .cast_dec and args.items.len == 0)) try rejectUnsigned64Operand(arg.*);
            try args.append(arena, arg);
            const sep = try lex.next();
            switch (sep.kind) {
                .comma => continue,
                .rparen => break,
                else => return error.ExpectedRParen,
            }
        }
    }

    return if (bound) bindNamedCall(arena, file, lex.diag, name, func, args.items) else .{ .call = .{ .name = name, .args = try syntaxArgs(arena, args.items) } };
}

/// The unit a DATE, TIME or TIMESTAMP column's integers count; INT96 decodes to nanoseconds.
fn columnTemporal(elem: *const schema.SchemaElement) ?ast.Temporal {
    if (elem.type == .INT96) return .ts_ns;
    return switch (elem.effectiveLogicalType() orelse return null) {
        .DATE => .date,
        .TIMESTAMP => |ts| switch (ts.unit) {
            .MILLIS => .ts_ms,
            .MICROS => .ts_us,
            .NANOS => .ts_ns,
        },
        .TIME => |t| switch (t.unit) {
            .MILLIS => .time_ms,
            .MICROS => .time_us,
            .NANOS => .time_ns,
        },
        else => null,
    };
}

/// Whether a BYTE_ARRAY column holds unannotated/binary bytes (BLOB, BSON, etc.) rather than UTF-8 text.
const BytesInfo = struct { bytes: ast.BytesKind, fixed_len: ?i32 };

const BytesMix = struct {
    any: bool = false,
    any_uuid: bool = false,
    any_non_uuid: bool = false,
    any_binary: bool = false,
    all_fixed: bool = true,
    fixed_len: ?i32 = null,

    fn add(self: *BytesMix, e: ast.Expr) void {
        if (isNullLiteral(e) or e.typeOf() != .str) return;
        self.any = true;
        const k = e.bytesKind();
        if (k == .uuid) {
            self.any_uuid = true;
            self.all_fixed = false;
        } else {
            self.any_non_uuid = true;
            if (k == .blob or k == .fixed) self.any_binary = true;
            if (k == .fixed) {
                const len = e.fixedLen();
                if (len == null) {
                    self.all_fixed = false;
                } else if (self.fixed_len) |prev| {
                    if (prev != len.?) self.all_fixed = false;
                } else {
                    self.fixed_len = len;
                }
            } else {
                self.all_fixed = false;
            }
        }
    }

    fn resolve(self: BytesMix) Error!BytesInfo {
        if (!self.any) return .{ .bytes = .text, .fixed_len = null };
        if (self.any_uuid) {
            if (self.any_non_uuid) return error.TypeMismatch;
            return .{ .bytes = .uuid, .fixed_len = null };
        }
        if (self.all_fixed and self.fixed_len != null) return .{ .bytes = .fixed, .fixed_len = self.fixed_len };
        if (self.any_binary) return .{ .bytes = .blob, .fixed_len = null };
        return .{ .bytes = .text, .fixed_len = null };
    }
};

fn columnBytes(elem: *const schema.SchemaElement) BytesInfo {
    if (schema.isFloat16(elem.*) or decimal_mod.kindFromSchema(elem) != null) return .{ .bytes = .text, .fixed_len = null };
    if (elem.type == .FIXED_LEN_BYTE_ARRAY) {
        if (elem.converted_type == .INTERVAL) return .{ .bytes = .interval, .fixed_len = null };
        if (elem.logical_type != null and elem.logical_type.? == .UUID) return .{ .bytes = .uuid, .fixed_len = null };
        return .{ .bytes = .fixed, .fixed_len = elem.type_length };
    }
    if (elem.type != .BYTE_ARRAY) return .{ .bytes = .text, .fixed_len = null };
    if (elem.logical_type) |lt| switch (lt) {
        .STRING, .ENUM, .JSON => return .{ .bytes = .text, .fixed_len = null },
        else => return .{ .bytes = .blob, .fixed_len = null },
    };
    if (elem.converted_type) |ct| switch (ct) {
        .UTF8, .ENUM, .JSON => return .{ .bytes = .text, .fixed_len = null },
        else => return .{ .bytes = .blob, .fixed_len = null },
    };
    return .{ .bytes = .blob, .fixed_len = null };
}

/// Whether a TIME or TIMESTAMP column is UTC-adjusted, which DuckDB types `WITH TIME ZONE`.
fn columnUtc(elem: *const schema.SchemaElement) bool {
    if (elem.type == .INT96) return false;
    return switch (elem.effectiveLogicalType() orelse return false) {
        inline .TIME, .TIMESTAMP => |t| t.isAdjustedToUTC,
        else => false,
    };
}

/// Whether DuckDB types `e` INTEGER or narrower, as `make_date` takes it: such a column (not BIGINT or UINTEGER), a
/// literal in range, and `+`, `-`, `*`, CASE and coalesce over those, whose results `make_date` range-checks.
fn integerArgument(e: ast.Expr, file: ?*const schema.FileMetaData) bool {
    if (e.typeOf() != .i64 or e.temporal() != null or e.isBoolean()) return false;
    return switch (e) {
        .literal => |l| l == .i64 and std.math.cast(i32, l.i64) != null,
        .col_ref => |c| blk: {
            if (c.int_type) |t| break :blk switch (t) {
                .i8, .i16, .i32, .u8, .u16 => true,
                else => false,
            };
            const f = file orelse break :blk false;
            const elem = metadata.leafSchemaElement(f, c.col_idx) orelse break :blk false;
            break :blk filter_parser.integerDays(&elem);
        },
        .binop => |b| b.op != .div and integerArgument(b.left.*, file) and integerArgument(b.right.*, file),
        .case_ => |c| for (0..c.whens.len + 1) |i| {
            const v = (if (i < c.whens.len) c.whens[i].then else c.else_) orelse continue;
            if (!integerArgument(v.*, file)) break false;
        } else true,
        .call => |c| c.func == .coalesce and for (c.args) |arg| {
            if (!integerArgument(arg.*, file)) break false;
        } else true,
    };
}

/// A searched `CASE WHEN cond THEN value ... [ELSE value] END`, `CASE` already read. Each condition is a predicate
/// in the filter grammar, bound by the filter parser (its text runs to the THEN that closes it); each value an
/// expression or NULL. The result type is the branches' common one.
fn parseCase(comptime bound: bool, arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData) Error!ExprNode(bound) {
    lex.depth += 1;
    defer lex.depth -= 1;
    if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    var whens: std.ArrayList(if (bound) ast.Case.When else syntax.Expr.When) = .empty;
    var first = try lex.next();
    if (first.kind != .ident or !asciiEqIgnoreCase(first.text, "WHEN")) return error.UnsupportedCase;
    var else_: ?*ExprNode(bound) = null;
    while (true) {
        const cond_start = lex.pos;
        const then_at = (try findThen(lex.src, cond_start)) orelse return error.UnsupportedCase;
        const cond = try filter_parser.parseIn(bound, arena, lex.src[cond_start..then_at], file, lex.diag, lex.depth);
        lex.pos = then_at + "THEN".len;
        try whens.append(arena, .{ .cond = cond, .then = try caseValue(bound, arena, lex, file) });
        first = try lex.next();
        if (first.kind != .ident) return error.UnsupportedCase;
        if (asciiEqIgnoreCase(first.text, "WHEN")) continue;
        if (asciiEqIgnoreCase(first.text, "ELSE")) {
            else_ = try caseValue(bound, arena, lex, file);
            first = try lex.next();
        }
        if (first.kind != .ident or !asciiEqIgnoreCase(first.text, "END")) return error.UnsupportedCase;
        break;
    }
    return if (bound) bindCase(arena, file, lex.diag, whens.items, else_) else .{ .case_ = .{ .whens = whens.items, .else_ = else_ } };
}

/// A CASE branch value: NULL (null), or an expression.
fn caseValue(comptime bound: bool, arena: std.mem.Allocator, lex: *Lexer, file: *const schema.FileMetaData) Error!?*ExprNode(bound) {
    const tk = try lex.peek();
    if (tk.kind == .ident and asciiEqIgnoreCase(tk.text, "NULL")) {
        _ = try lex.next();
        return null;
    }
    const v = try arena.create(ExprNode(bound));
    v.* = try parseExpr(bound, arena, lex, file);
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

pub fn resolveFunc(name: []const u8) ?ast.Func {
    if (asciiEqIgnoreCase(name, "coalesce")) return .coalesce;
    if (asciiEqIgnoreCase(name, "strlen")) return .strlen;
    if (asciiEqIgnoreCase(name, "decode")) return .decode;
    if (asciiEqIgnoreCase(name, "make_date")) return .make_date;
    if (asciiEqIgnoreCase(name, "epoch_ms")) return .epoch_ms;
    if (asciiEqIgnoreCase(name, "epoch")) return .epoch;
    if (asciiEqIgnoreCase(name, "epoch_us")) return .to_epoch_us;
    if (asciiEqIgnoreCase(name, "epoch_ns")) return .to_epoch_ns;
    if (asciiEqIgnoreCase(name, "date_trunc")) return .date_trunc;
    if (asciiEqIgnoreCase(name, "date_part") or asciiEqIgnoreCase(name, "datepart")) return .date_part;
    if (asciiEqIgnoreCase(name, "regexp_replace")) return .regexp_replace;
    if (asciiEqIgnoreCase(name, "abs")) return .abs;
    if (asciiEqIgnoreCase(name, "length")) return .length;
    if (asciiEqIgnoreCase(name, "substring") or asciiEqIgnoreCase(name, "substr")) return .substring;
    if (asciiEqIgnoreCase(name, "left")) return .left;
    if (asciiEqIgnoreCase(name, "right")) return .right;
    if (asciiEqIgnoreCase(name, "upper") or asciiEqIgnoreCase(name, "ucase")) return .upper;
    if (asciiEqIgnoreCase(name, "lower") or asciiEqIgnoreCase(name, "lcase")) return .lower;
    if (asciiEqIgnoreCase(name, "trim")) return .trim;
    if (asciiEqIgnoreCase(name, "ltrim")) return .ltrim;
    if (asciiEqIgnoreCase(name, "rtrim")) return .rtrim;
    if (asciiEqIgnoreCase(name, "replace")) return .replace;
    if (asciiEqIgnoreCase(name, "lpad")) return .lpad;
    if (asciiEqIgnoreCase(name, "rpad")) return .rpad;
    if (asciiEqIgnoreCase(name, "split_part")) return .split_part;
    if (asciiEqIgnoreCase(name, "strftime")) return .strftime;
    if (asciiEqIgnoreCase(name, "date_diff") or asciiEqIgnoreCase(name, "datediff")) return .date_diff;
    if (asciiEqIgnoreCase(name, "regexp_extract")) return .regexp_extract;
    if (asciiEqIgnoreCase(name, "floor")) return .floor;
    if (asciiEqIgnoreCase(name, "ceil") or asciiEqIgnoreCase(name, "ceiling")) return .ceil;
    if (asciiEqIgnoreCase(name, "sqrt")) return .sqrt;
    if (ast.StrTest.parse(name) != null) return .str_test;
    if (asciiEqIgnoreCase(name, "regexp_matches")) return .regexp_matches;
    if (asciiEqIgnoreCase(name, "dayname") or asciiEqIgnoreCase(name, "monthname")) return .date_name;
    if (asciiEqIgnoreCase(name, "last_day")) return .last_day;
    if (asciiEqIgnoreCase(name, "strpos") or asciiEqIgnoreCase(name, "instr")) return .strpos;
    if (asciiEqIgnoreCase(name, "concat_ws")) return .concat_ws;
    if (asciiEqIgnoreCase(name, "ascii")) return .ascii;
    if (asciiEqIgnoreCase(name, "chr")) return .chr;
    if (asciiEqIgnoreCase(name, "repeat")) return .repeat;
    if (asciiEqIgnoreCase(name, "sign")) return .sign;
    if (asciiEqIgnoreCase(name, "trunc")) return .trunc;
    if (ast.MathFn.parse(name) != null) return .math;
    if (asciiEqIgnoreCase(name, "round")) return .round;
    if (asciiEqIgnoreCase(name, "least")) return .least;
    if (asciiEqIgnoreCase(name, "greatest")) return .greatest;
    // The names `CAST` and `TRY_CAST` lower to; `$` is no part of a name a query can write unquoted.
    const cast_name = if (isTryCast(name)) name[4..] else name;
    if (asciiEqIgnoreCase(cast_name, "cast$tinyint")) return .cast_i8;
    if (asciiEqIgnoreCase(cast_name, "cast$smallint")) return .cast_i16;
    if (asciiEqIgnoreCase(cast_name, "cast$integer")) return .cast_i32;
    if (asciiEqIgnoreCase(cast_name, "cast$bigint")) return .cast_i64;
    if (asciiEqIgnoreCase(cast_name, "cast$double")) return .cast_double;
    if (asciiEqIgnoreCase(cast_name, "cast$decimal")) return .cast_dec;
    if (asciiEqIgnoreCase(cast_name, "cast$varchar")) return .cast_text;
    if (asciiEqIgnoreCase(cast_name, "cast$date")) return .cast_date;
    if (asciiEqIgnoreCase(cast_name, "cast$timestamp")) return .cast_timestamp;
    if (asciiEqIgnoreCase(cast_name, "cast$boolean")) return .cast_bool;
    return null;
}

fn isNullLiteral(e: ast.Expr) bool {
    return e == .literal and e.literal == .null_;
}

/// Validate arity + argument types per function and return the result
/// type. coalesce requires ≥2 args, all promotable to a common type.
fn isIntLiteral(e: ast.Expr) bool {
    return e == .literal and e.literal == .i64;
}

/// A number a function may take: not text, not a date or time, not a BOOLEAN.
fn plainNumber(e: ast.Expr) bool {
    return e.typeOf() != .str and e.temporal() == null and !e.isBoolean();
}

fn isStrLiteral(e: ast.Expr) bool {
    return e == .literal and e.literal == .str;
}

/// The kind of time DuckDB keeps apart from the rest: UTC-adjusted microseconds (TIMESTAMP WITH TIME ZONE), nanoseconds
/// (TIMESTAMP_NS) and UTC-adjusted nanoseconds (TIMESTAMPTZ_NS). Null for a DATE, a TIMESTAMP and a TIMESTAMP_MS.
fn separateClock(e: ast.Expr) ?u2 {
    const t = e.instant() orelse return null;
    if (t == .ts_ns) return if (e.isUtc()) 3 else 2;
    return if (e.isUtc() and t != .date) 1 else null;
}

fn resolveCallType(func: ast.Func, args: []const *ast.Expr, file: ?*const schema.FileMetaData) Error!ast.Type {
    switch (func) {
        .widen_timestamp_ns, .store_timestamp_ns => unreachable,
        .coalesce => {
            if (args.len < 2) return error.WrongArity;
            // Reduce arg types via Type.promote — every cross-lane
            // mix is rejected. Result type is the common lane.
            var t = args[0].typeOf();
            for (args[1..]) |a| {
                t = ast.Type.promote(t, a.typeOf()) orelse return error.TypeMismatch;
            }
            // Dates and times of different units, or UTC-adjusted and not, are different SQL types; DuckDB converts
            // them to a common one and zpq would otherwise answer the ticks of incompatible clocks, so they are refused.
            for (args[1..]) |a| {
                if (a.temporal() != args[0].temporal() or a.isUtc() != args[0].isUtc() or
                    a.isInt96() != args[0].isInt96()) return error.TypeMismatch;
            }
            if (t == .str) {
                var bm: BytesMix = .{};
                for (args) |a| bm.add(a.*);
                _ = try bm.resolve();
            }
            return t;
        },
        .decode => {
            if (args.len != 1) return error.WrongArity;
            if (isNullLiteral(args[0].*)) return .str;
            if (args[0].typeOf() != .str or !args[0].isBinary()) return error.TypeMismatch;
            return .str;
        },
        .strlen => {
            if (args.len != 1) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            return .i64;
        },
        .make_date => {
            // `make_date(year, month, day)` takes any integers (BIGINT), `make_date(days)` an INTEGER's range.
            if (args.len == 3) {
                for (args) |a| if (a.typeOf() != .i64 or a.temporal() != null or a.isBoolean()) return error.TypeMismatch;
                return .i64;
            }
            if (args.len != 1) return error.WrongArity;
            if (!integerArgument(args[0].*, file)) return error.TypeMismatch;
            return .i64;
        },
        // DuckDB reads INT96 as TIMESTAMP for formatting, even though we keep its nanoseconds.
        .strftime => {
            if (args.len != 2) return error.WrongArity;
            const t = args[0].instant() orelse return error.TypeMismatch;
            if ((t == .ts_ns and !args[0].isInt96()) or !isStrLiteral(args[1].*)) return error.TypeMismatch;
            return .str;
        },
        .date_diff => {
            if (args.len != 3) return error.WrongArity;
            if (!isStrLiteral(args[0].*)) return error.TypeMismatch;
            if (ast.DiffPart.parse(args[0].literal.str) == null) return error.UnsupportedDatePart;
            if (args[1].instant() == null or args[2].instant() == null) return error.TypeMismatch;
            // DuckDB keeps three clocks apart, each accepting itself, a DATE, a TIMESTAMP and a TIMESTAMP_MS but no other:
            // UTC-adjusted microseconds, nanoseconds, and UTC-adjusted nanoseconds. The last it counts in nanoseconds
            // (the day between one nanosecond before the epoch and its DATE is 0), which zpq's microseconds do not.
            if (separateClock(args[1].*)) |ka| if (separateClock(args[2].*)) |kb| if (ka != kb) return error.TypeMismatch;
            if (args[1].temporal() == .ts_ns and args[1].isUtc() or args[2].temporal() == .ts_ns and args[2].isUtc())
                return error.TypeMismatch;
            return .i64;
        },
        .epoch_ms, .make_timestamp => {
            if (args.len != 1) return error.WrongArity;
            const a = args[0];
            if (a.typeOf() != .i64 or a.temporal() != null or a.isBoolean()) return error.TypeMismatch;
            return .i64;
        },
        .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns => {
            if (args.len != 1) return error.WrongArity;
            const t = args[0].instant() orelse return error.TypeMismatch;
            // DuckDB has no epoch of a TIMESTAMPTZ_NS (UTC-adjusted nanoseconds).
            if (t == .ts_ns and args[0].isUtc()) return error.TypeMismatch;
            return if (func == .epoch) .f64 else .i64;
        },
        .date_trunc, .date_part => {
            if (args.len != 2) return error.WrongArity;
            if (args[0].* != .literal or args[0].literal != .str) return error.TypeMismatch;
            const part = ast.DatePart.parse(args[0].literal.str) orelse return error.UnsupportedDatePart;
            if (args[1].instant() == null) return error.TypeMismatch;
            if (part == .nanosecond and args[1].temporal() != .ts_ns) return error.UnsupportedDatePart;
            // DuckDB has no date_trunc or date_part of a TIMESTAMPTZ_NS (UTC-adjusted nanoseconds).
            if (args[1].temporal() == .ts_ns and args[1].isUtc()) return error.TypeMismatch;
            if (func == .date_trunc and switch (part) {
                .nanosecond, .dow, .isodow, .doy => true,
                else => false,
            }) return error.UnsupportedDatePart;
            return .i64;
        },
        .regexp_replace => {
            if (args.len != 3 and args.len != 4) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            // The pattern, replacement and options compile once, so they must be constants (DuckDB also takes them
            // per row).
            for (args[1..]) |a| if (a.* != .literal or a.literal != .str) return error.TypeMismatch;
            return .str;
        },
        // A number's magnitude, in its own type. A date or a boolean is no number here (its SQL abs is another type's).
        .abs => {
            if (args.len != 1) return error.WrongArity;
            const a = args[0];
            if (a.typeOf() == .str or a.temporal() != null or a.isBoolean()) return error.TypeMismatch;
            return a.typeOf();
        },
        .length => {
            if (args.len != 1) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            return .i64;
        },
        // The text, then constants: they are read once for the call, DuckDB reads them per row.
        .substring => {
            if (args.len != 2 and args.len != 3) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            for (args[1..]) |a| if (!isIntLiteral(a.*)) return error.TypeMismatch;
            return .str;
        },
        .left, .right => {
            if (args.len != 2) return error.WrongArity;
            if (args[0].typeOf() != .str or !isIntLiteral(args[1].*)) return error.TypeMismatch;
            return .str;
        },
        .upper, .lower, .trim, .ltrim, .rtrim => {
            if (args.len != 1) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            return .str;
        },
        .replace => {
            if (args.len != 3) return error.WrongArity;
            if (args[0].typeOf() != .str or !isStrLiteral(args[1].*) or !isStrLiteral(args[2].*)) return error.TypeMismatch;
            return .str;
        },
        .lpad, .rpad => {
            if (args.len != 3) return error.WrongArity;
            if (args[0].typeOf() != .str or !isIntLiteral(args[1].*) or !isStrLiteral(args[2].*)) return error.TypeMismatch;
            return .str;
        },
        .split_part => {
            if (args.len != 3) return error.WrongArity;
            if (args[0].typeOf() != .str or !isStrLiteral(args[1].*) or !isIntLiteral(args[2].*)) return error.TypeMismatch;
            return .str;
        },
        // The group is a number 0 to 9 (DuckDB's bound), the options a text; the form with a list of group names, and a
        // pattern or group that is not a constant, are not here.
        .regexp_extract => {
            if (args.len < 2 or args.len > 4) return error.WrongArity;
            if (args[0].typeOf() != .str or !isStrLiteral(args[1].*)) return error.TypeMismatch;
            if (args.len >= 3) {
                if (!isIntLiteral(args[2].*)) return error.TypeMismatch;
                const g = args[2].literal.i64;
                if (g < 0 or g > 9) return error.TypeMismatch;
            }
            if (args.len == 4 and !isStrLiteral(args[3].*)) return error.TypeMismatch;
            return .str;
        },
        .floor, .ceil => {
            if (args.len != 1) return error.WrongArity;
            if (!plainNumber(args[0].*)) return error.TypeMismatch;
            return if (args[0].isDecimal()) .dec else .f64;
        },
        .sqrt => {
            if (args.len != 1) return error.WrongArity;
            if (!plainNumber(args[0].*)) return error.TypeMismatch;
            return .f64;
        },
        .math => {
            if (args.len == 0) return error.WrongArity;
            for (args) |a| if (!plainNumber(a.*)) return error.TypeMismatch;
            return .f64;
        },
        .date_name, .last_day => {
            if (args.len != 1) return error.WrongArity;
            const t = args[0].instant() orelse return error.TypeMismatch;
            if (t == .ts_ns and args[0].isUtc()) return error.TypeMismatch;
            return if (func == .date_name) .str else .i64;
        },
        .ascii => {
            if (args.len != 1) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            return .i64;
        },
        .chr => {
            if (args.len != 1) return error.WrongArity;
            // DuckDB's `chr` takes an INTEGER: a BIGINT argument is no function it has.
            const t = intTypeOf(file, args[0].*) orelse return error.TypeMismatch;
            if (args[0].typeOf() != .i64 or args[0].temporal() != null or args[0].isBoolean()) return error.TypeMismatch;
            switch (t) {
                .i8, .i16, .i32, .u8, .u16 => {},
                else => return error.TypeMismatch,
            }
            return .str;
        },
        .repeat => {
            if (args.len != 2) return error.WrongArity;
            if (args[0].typeOf() != .str or !isIntLiteral(args[1].*)) return error.TypeMismatch;
            return .str;
        },
        .strpos => {
            if (args.len != 2) return error.WrongArity;
            if ((args[0].typeOf() != .str and !isNullLiteral(args[0].*)) or
                (!isStrLiteral(args[1].*) and !isNullLiteral(args[1].*))) return error.TypeMismatch;
            return .i64;
        },
        .concat_ws => {
            if (args.len < 2) return error.WrongArity;
            if (!isStrLiteral(args[0].*)) return error.TypeMismatch;
            for (args[1..]) |a| if (a.typeOf() != .str) return error.TypeMismatch;
            return .str;
        },
        .str_test => {
            if (args.len != 2) return error.WrongArity;
            if ((args[0].typeOf() != .str and !isNullLiteral(args[0].*)) or
                (!isStrLiteral(args[1].*) and !isNullLiteral(args[1].*))) return error.TypeMismatch;
            return .i64;
        },
        .regexp_matches => {
            if (args.len != 2 and args.len != 3) return error.WrongArity;
            if (args[0].typeOf() != .str) return error.TypeMismatch;
            for (args[1..]) |a| if (!isStrLiteral(a.*)) return error.TypeMismatch;
            return .i64;
        },
        .sign => {
            if (args.len != 1) return error.WrongArity;
            if (!plainNumber(args[0].*)) return error.TypeMismatch;
            return .i64;
        },
        .trunc => {
            if (args.len != 1) return error.WrongArity;
            if (!plainNumber(args[0].*)) return error.TypeMismatch;
            return args[0].typeOf();
        },
        // The digits are a constant, as DuckDB's DECIMAL form needs; an integer rounds to tens and up only in its own
        // type, which zpq does not resolve for an expression, so it is refused there.
        .round => {
            if (args.len != 1 and args.len != 2) return error.WrongArity;
            if (!plainNumber(args[0].*)) return error.TypeMismatch;
            if (args.len == 2) {
                if (!isIntLiteral(args[1].*)) return error.TypeMismatch;
                const d = args[1].literal.i64;
                if (d < std.math.minInt(i32) or d > std.math.maxInt(i32)) return error.TypeMismatch;
                if ((args[0].typeOf() == .i64 or args[0].isInt128()) and d < 0) return error.TypeMismatch;
            }
            return args[0].typeOf();
        },
        .least, .greatest => {
            if (args.len < 2) return error.WrongArity;
            var t = args[0].typeOf();
            for (args) |a| {
                // Times of one unit and zone order by their counts; bytes/text order bytewise. INT96 has a lane of its own.
                if (if (a.temporal()) |unit|
                    a.isInt96() or unit != args[0].temporal() or a.isUtc() != args[0].isUtc()
                else if (a.typeOf() == .str)
                    args[0].typeOf() != .str
                else
                    !plainNumber(a.*) or args[0].temporal() != null or args[0].typeOf() == .str) return error.TypeMismatch;
                t = ast.Type.promote(t, a.typeOf()) orelse return error.TypeMismatch;
            }
            if (t == .str) {
                var bm: BytesMix = .{};
                for (args) |a| bm.add(a.*);
                _ = try bm.resolve();
            }
            return t;
        },
        // A number, or a text read as one, to a number: the value is the only argument, and a DECIMAL's precision and scale
        // follow it.
        .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double => {
            if (args.len != 1) return error.WrongArity;
            const a = args[0];
            if (a.temporal() != null or a.isBoolean()) return error.TypeMismatch;
            return if (func == .cast_double) .f64 else .i64;
        },
        // A DATE or TIMESTAMP to the other (or itself), or a NULL literal to either.
        .cast_date, .cast_timestamp => {
            if (args.len != 1) return error.WrongArity;
            if (isNullLiteral(args[0].*)) return .i64;
            if (args[0].instant() == null) return error.TypeMismatch;
            // A TIMESTAMPTZ_NS (UTC-adjusted nanoseconds) casts to a DATE but not to a TIMESTAMP.
            if (func == .cast_timestamp and args[0].temporal() == .ts_ns and args[0].isUtc()) return error.TypeMismatch;
            return .i64;
        },
        .cast_bool => {
            if (args.len != 1) return error.WrongArity;
            if (!args[0].isBoolean() and !isNullLiteral(args[0].*)) return error.TypeMismatch;
            return .i64;
        },
        .cast_dec => {
            if (args.len != 3) return error.WrongArity;
            const a = args[0];
            if (a.typeOf() == .str or a.temporal() != null or a.isBoolean()) return error.TypeMismatch;
            if (!isIntLiteral(args[1].*) or !isIntLiteral(args[2].*)) return error.TypeMismatch;
            const p = args[1].literal.i64;
            const sc = args[2].literal.i64;
            if (p < 1 or p > ast.Dec.max_precision or sc < 0 or sc > p) return error.TypeMismatch;
            return .dec;
        },
        // Text as it is; a number, BOOLEAN, DECIMAL, DATE or TIMESTAMP as DuckDB prints it.
        .cast_text => {
            if (args.len != 1) return error.WrongArity;
            // DuckDB computes with a FLOAT in single precision and prints it by its own digits; zpq computes a DOUBLE, so
            // only the bare column is printed that way.
            if (args[0].* != .col_ref and args[0].involvesFloat()) return error.TypeMismatch;
            return .str;
        },
    }
}

pub fn makeBinop(arena: std.mem.Allocator, op: ast.Op, l: ast.Expr, r: ast.Expr) Error!ast.Expr {
    return makeBinopIn(arena, null, op, l, r);
}

/// `makeBinop` with the file the operands' columns belong to, which proves the SQL integer type a `%` or `//` checks its
/// overflow in.
pub fn makeBinopIn(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, op: ast.Op, l: ast.Expr, r: ast.Expr) Error!ast.Expr {
    try rejectUnsigned64Operand(l);
    try rejectUnsigned64Operand(r);
    if (l.isInterval() or r.isInterval()) return error.TypeMismatch;
    var result_type = ast.Type.promote(l.typeOf(), r.typeOf()) orelse return error.TypeMismatch;
    // Op/type compatibility first: `concat` is string-only, arithmetic ops numeric-only. A `||` over DECIMAL operands
    // must stop here, before the DECIMAL result spec below.
    if (op == .concat and (result_type != .str or l.isUuid() or r.isUuid())) return error.TypeMismatch;
    if (op != .concat and result_type == .str) return error.TypeMismatch;
    // DuckDB has no remainder or integer division of a date, a time or a BOOLEAN.
    if ((op == .mod or op == .intdiv) and (l.temporal() != null or r.temporal() != null or l.isBoolean() or r.isBoolean()))
        return error.TypeMismatch;
    if (!temporalArithmetic(op, l, r)) return error.TypeMismatch;
    const any_dec = l.isDecimal() or r.isDecimal();
    const int128_arith = result_type == .dec and !any_dec;
    // DuckDB's `/` divides in DOUBLE whatever the operands (7 / 2 is 3.5), exact division having no closed result
    // scale; `//` is an integer division only between integers, and `/` with a zero-divisor error between the rest.
    // A remainder of DECIMALs is a DECIMAL unless it needs more than 38 digits, then a DOUBLE.
    switch (op) {
        .div => result_type = .f64,
        .intdiv => if (result_type != .i64 and !int128_arith) {
            result_type = .f64;
        },
        .mod => if (result_type == .dec and any_dec and ast.Dec.mod(l.decSpec().?, r.decSpec().?) == null) {
            result_type = .f64;
        },
        .add, .sub, .mul, .concat, .neg => {},
    }
    const dec: ?ast.Dec = if (result_type != .dec or !any_dec) null else switch (op) {
        .add, .sub => ast.Dec.addSub(l.decSpec().?, r.decSpec().?),
        .mul => try ast.Dec.mul(l.decSpec().?, r.decSpec().?),
        .mod => ast.Dec.mod(l.decSpec().?, r.decSpec().?).?,
        .div, .intdiv, .concat, .neg => unreachable, // `.div` and `.intdiv` became f64, `.concat` returned above, and `.neg` is built by `negate`
    };
    // The SQL type DuckDB resolves for two integers, which `+ - *` overflow in and `%` and `//` fault on at its minimum.
    const int: ?ast.IntType = if (result_type == .dec and !any_dec and op != .concat and op != .div)
        .i128
    else if (result_type == .i64 and op != .concat and op != .div)
        arithInt(file, l, r)
    else
        null;

    // Tree height, not parser recursion: `a + 1 + 1 + ...` parses in a loop but still grows the left spine, which the
    // evaluator does recurse over. Checking as we build rejects a runaway chain before the whole AST is allocated.
    const depth = 1 + @max(l.depth(), r.depth());
    if (depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;

    const lp = try arena.create(ast.Expr);
    const rp = try arena.create(ast.Expr);
    lp.* = l;
    rp.* = r;
    return .{ .binop = .{
        .op = op,
        .left = lp,
        .right = rp,
        .result_type = result_type,
        .depth = depth,
        .dec = dec,
        .int = int,
        .bytes = if (result_type == .str and (l.isBinary() or r.isBinary())) .blob else .text,
    } };
}

/// Whether `l op r` is arithmetic zpq computes when either side is a time. DuckDB's `DATE - DATE` is the BIGINT number
/// of days, the two integers' own difference (an infinite DATE's too). `DATE + INTEGER`, `INTEGER + DATE` and
/// `DATE - INTEGER` keep the day count they always gave. Any other difference of times is an INTERVAL in DuckDB, which
/// zpq has no type for, and the rest DuckDB refuses; computing them on the stored integers would mix units (a DATE's
/// days with a TIMESTAMP's microseconds), so they are refused here too.
fn temporalArithmetic(op: ast.Op, l: ast.Expr, r: ast.Expr) bool {
    const lt = l.temporal();
    const rt = r.temporal();
    if (lt == null and rt == null) return true;
    if (lt != null and rt != null) return op == .sub and lt.? == .date and rt.? == .date;
    const days = if (lt == .date) r else if (rt == .date) l else return false;
    if (days.typeOf() != .i64 or days.isBoolean()) return false;
    return op == .add or (op == .sub and lt == .date);
}

/// `makeBinopIn`, a type mismatch named in `diag` by the operator over its operands' types.
fn bindBinop(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, diag: ?*Diag, op: ast.Op, l: ast.Expr, r: ast.Expr) Error!ast.Expr {
    return makeBinopIn(arena, file, op, l, r) catch |err| {
        if (err != error.TypeMismatch) return err;
        const d = noteMismatch(diag) orelse return err;
        appendType(&d.what, file, l);
        d.what.append(switch (op) {
            .add => " + ",
            .sub => " - ",
            .mul => " * ",
            .div => " / ",
            .intdiv => " // ",
            .mod => " % ",
            .concat => " || ",
            .neg => " - ",
        });
        appendType(&d.what, file, r);
        d.hint = binopHint(op, l, r);
        return err;
    };
}

/// DuckDB's unary `+` is the number itself, and no function of a string, a date or a timestamp.
fn bindPlus(inner: ast.Expr) Error!ast.Expr {
    if (inner.temporal() != null or inner.isBoolean()) return error.TypeMismatch;
    switch (inner) {
        .literal => |lit| if (lit == .str) return error.TypeMismatch,
        else => {
            try rejectUnsigned64Operand(inner);
            if ((ast.Type.promote(.i64, inner.typeOf()) orelse return error.TypeMismatch) == .str) return error.TypeMismatch;
        },
    }
    return inner;
}

/// `negateIn`, a type mismatch named in `diag`. DuckDB has no `-` of a DATE or TIMESTAMP, and zpq's would negate the
/// stored integer.
fn bindNegate(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, diag: ?*Diag, inner: ast.Expr) Error!ast.Expr {
    const e = if (inner.temporal() != null) error.TypeMismatch else negateIn(arena, file, inner);
    return e catch |err| {
        if (err != error.TypeMismatch) return err;
        const d = noteMismatch(diag) orelse return err;
        d.what.set("-");
        appendType(&d.what, file, inner);
        d.hint = if (inner.isInterval())
            interval_hint
        else if (inner.temporal() != null and inner.temporal().?.isTimeOfDay())
            time_hint
        else
            temporal_hint;
        return err;
    };
}

/// The type mismatch `diag` names, set up empty; null without a `diag` or when it already describes the query's first
/// failure, which ends it.
fn noteMismatch(diag: ?*Diag) ?*@FieldType(diag_mod.Detail, "type_mismatch") {
    const d = diag orelse return null;
    if (d.detail != .none) return null;
    d.detail = .{ .type_mismatch = .{ .what = .{} } };
    return &d.detail.type_mismatch;
}

/// `err` from binding the call `name(args)`; a type mismatch is named in `diag` by the function over its arguments'
/// types, a text constant shown as itself.
pub fn noteCall(err: Error, diag: ?*Diag, file: ?*const schema.FileMetaData, name: []const u8, func: ast.Func, args: []const *ast.Expr) Error {
    if (err != error.TypeMismatch and !(err == error.UnsupportedDatePart and
        for (args) |a| {
            if (a.isInt96()) break true;
        } else false)) return err;
    const d = noteMismatch(diag) orelse return err;
    const cast_target: ?[]const u8 = switch (func) {
        .cast_date => "DATE",
        .cast_timestamp => "TIMESTAMP",
        .cast_bool => "BOOLEAN",
        .cast_text => "VARCHAR",
        .cast_i8 => "TINYINT",
        .cast_i16 => "SMALLINT",
        .cast_i32 => "INTEGER",
        .cast_i64 => "BIGINT",
        .cast_double => "DOUBLE",
        .cast_dec => "DECIMAL",
        else => null,
    };
    if (cast_target) |target| {
        d.what.append(if (isTryCast(name)) "TRY_CAST(" else "CAST(");
        if (args.len > 0) appendType(&d.what, file, args[0].*);
        d.what.append(" AS ");
        d.what.append(target);
        d.what.append(")");
    } else {
        d.what.append(name);
        d.what.append("(");
        for (args, 0..) |a, i| {
            if (i > 0) d.what.append(", ");
            appendType(&d.what, file, a.*);
        }
        d.what.append(")");
    }
    d.hint = if (err == error.UnsupportedDatePart) "unsupported date part" else callHint(func, args);
    return err;
}

/// The SQL type DuckDB gives `e`, as far as zpq knows it (an integer whose width zpq cannot prove is a BIGINT, the lane
/// it computes in); a text constant is shown as itself.
fn appendType(t: *diag_mod.Text, file: ?*const schema.FileMetaData, e: ast.Expr) void {
    if (e == .literal and e.literal == .str) {
        t.append("'");
        t.append(e.literal.str);
        t.append("'");
        return;
    }
    if (e.isInt96()) return t.append("INT96");
    if (e.temporal()) |unit| {
        t.append(switch (unit) {
            .date => "DATE",
            .ts_ms => "TIMESTAMP_MS",
            .ts_us => "TIMESTAMP",
            .ts_ns => "TIMESTAMP_NS",
            .time_ms, .time_us => "TIME",
            .time_ns => "TIME_NS",
        });
        if (e.isUtc()) t.append(" WITH TIME ZONE");
        return;
    }
    if (e.isBoolean()) return t.append("BOOLEAN");
    switch (e.typeOf()) {
        .str => t.append(switch (e.bytesKind()) {
            .uuid => "UUID",
            .interval => "INTERVAL",
            .blob, .fixed => "BLOB",
            .text => "VARCHAR",
        }),
        .f64 => t.append(if (e.float32() == .exact) "FLOAT" else "DOUBLE"),
        .dec => {
            if (e.isInt128()) return t.append("HUGEINT");
            var buf: [24]u8 = undefined;
            const spec = e.decSpec().?;
            t.append(std.fmt.bufPrint(&buf, "DECIMAL({d},{d})", .{ spec.precision, spec.scale }) catch "DECIMAL");
        },
        .i64 => t.append(switch (intTypeOf(file, e) orelse .i64) {
            .i8 => "TINYINT",
            .i16 => "SMALLINT",
            .i32 => "INTEGER",
            .i64 => "BIGINT",
            .i128 => "HUGEINT",
            .u8 => "UTINYINT",
            .u16 => "USMALLINT",
            .u32 => "UINTEGER",
            .u64 => "UBIGINT",
        }),
    }
}

const temporal_hint = "a DATE takes only - DATE (whole days) and + or - an integer; a\n" ++
    "  TIMESTAMP takes no arithmetic: use date_diff, date_trunc or date_part";

const time_hint = "a TIME takes no arithmetic; compare it with its text (`t > '12:00:00'`)";

const interval_hint = "INTERVAL values can only be selected, counted, or checked for NULL";

fn binopHint(op: ast.Op, l: ast.Expr, r: ast.Expr) []const u8 {
    if (l.isInterval() or r.isInterval()) return interval_hint;
    if (op == .concat) return "|| joins text; cast the other side with CAST(x AS VARCHAR)";
    const lt = l.temporal();
    const rt = r.temporal();
    for ([_]?ast.Temporal{ lt, rt }) |t| if (t != null and t.?.isTimeOfDay()) return time_hint;
    if (lt != null and rt != null and op == .sub) return if (lt == .date or rt == .date)
        "DuckDB gives an INTERVAL, which zpq does not compute; cast both to\n" ++
            "  DATE for whole days, or use date_diff('unit', start, end)"
    else
        "DuckDB gives an INTERVAL, which zpq does not compute; use\n" ++
            "  date_diff('unit', start, end)";
    if (lt != null or rt != null) return temporal_hint;
    return "";
}

const untyped_time_hint = "a constant time is typed: write DATE '2024-01-01' or\n" ++
    "  TIMESTAMP '2024-01-01 10:00:00', not the bare text";

fn callHint(func: ast.Func, args: []const *ast.Expr) []const u8 {
    for (args) |a| if (a.isInterval()) return interval_hint;
    for (args) |a| if (a.isUuid()) return switch (func) {
        .coalesce, .least, .greatest => "UUID does not mix with another type; use CAST(u AS VARCHAR)",
        else => "does not take UUID; use CAST(u AS VARCHAR)",
    };
    switch (func) {
        .cast_date, .cast_timestamp => if (args.len == 1 and isStrLiteral(args[0].*))
            return "the text is not a valid date or timestamp (YYYY-MM-DD [HH:MM:SS])"
        else
            return "only a DATE, a TIMESTAMP or a constant text casts to DATE or TIMESTAMP",
        // The part comes first and the times after it; the other functions take the time first.
        .date_diff, .date_trunc, .date_part => {
            for (args[@min(1, args.len)..]) |a| if (isStrLiteral(a.*)) return untyped_time_hint;
            return "";
        },
        .strftime, .epoch, .epoch_ms, .to_epoch_ms, .to_epoch_us, .to_epoch_ns, .date_name, .last_day => {
            return if (args.len > 0 and isStrLiteral(args[0].*)) untyped_time_hint else "";
        },
        else => return "",
    }
}

/// A WHERE comparison of two expressions whose types do not compare (text with a number, a DATE with a TIMESTAMP):
/// named in `diag` by the comparison over the sides' types.
pub fn noteCompare(diag: ?*Diag, file: ?*const schema.FileMetaData, op: filter_ast.Operator, l: ast.Expr, r: ast.Expr) error{TypeMismatch} {
    const d = noteMismatch(diag) orelse return error.TypeMismatch;
    const lt = ast.Comparand.of(l);
    const rt = ast.Comparand.of(r);
    appendType(&d.what, file, l);
    d.what.append(switch (op) {
        .Eq => " = ",
        .NotEq => " <> ",
        .Lt => " < ",
        .LtEq => " <= ",
        .Gt => " > ",
        .GtEq => " >= ",
    });
    appendType(&d.what, file, r);
    const any_tod = (l.temporal() != null and l.temporal().?.isTimeOfDay()) or
        (r.temporal() != null and r.temporal().?.isTimeOfDay());
    if (lt == .interval or rt == .interval)
        d.hint = interval_hint
    else if (lt == .uuid or rt == .uuid)
        d.hint = "a UUID compares only with another UUID or a UUID string literal (`u = '00000000-0000-0000-0000-000000000000'`)"
    else if (lt.isTime() and rt.isTime())
        d.hint = if (any_tod)
            "a TIME compares only with another TIME or a time literal (`t > '12:00:00'`)"
        else
            "times compare only in one unit; cast both sides to DATE or both to TIMESTAMP"
    else if (lt.isTime() or rt.isTime())
        d.hint = ast.Comparand.hint;
    return error.TypeMismatch;
}

/// `CAST('..' AS DATE | TIMESTAMP)` of a constant text, which `DATE '..'` and `TIMESTAMP '..'` fold to: the value as
/// `make_date(days)` or `make_timestamp(us)` of it, so it is a DATE or TIMESTAMP wherever a column's would be. Null
/// for any other call. A text that is no date or timestamp is a type mismatch for `CAST`; for `TRY_CAST` (`lenient`) it
/// is NULL of the type, the same call marked lenient over a placeholder 0, which evaluates to NULL in every row.
fn temporalConstant(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, func: ast.Func, args: []const *ast.Expr, lenient: bool) Error!?ast.Expr {
    if ((func != .cast_date and func != .cast_timestamp) or args.len != 1 or !isStrLiteral(args[0].*)) return null;
    const is_date = func == .cast_date;
    // `parseMoment` keeps a TIMESTAMP within TIMESTAMP's range, so its microseconds fit an i64.
    const parsed: ?sql_literals.Moment = sql_literals.parseMoment(args[0].literal.str, is_date) catch
        if (lenient) null else return error.TypeMismatch;
    const value = try arena.alloc(ast.Expr, 1);
    value[0] = .{ .literal = .{ .i64 = if (parsed) |m| (if (is_date) m.days else m.days * std.time.us_per_day + m.micros) else 0 } };
    const one = try arena.alloc(*ast.Expr, 1);
    one[0] = &value[0];
    var e = try bindCall(arena, file, if (is_date) .make_date else .make_timestamp, one);
    e.call.lenient = parsed == null;
    return e;
}

/// Whether `t` is a float literal as SQL writes one: digits with at most one `.` (and a digit on one side of it), then
/// an optional exponent of digits with a sign, and a point or an exponent at all: digits alone are an integer token.
fn isFloatToken(t: []const u8) bool {
    var i = digitsEnd(t, 0);
    var mantissa = i;
    var float = false;
    if (i < t.len and t[i] == '.') {
        float = true;
        const after = digitsEnd(t, i + 1);
        mantissa += after - (i + 1);
        i = after;
    }
    if (mantissa == 0) return false;
    if (i < t.len and (t[i] == 'e' or t[i] == 'E')) {
        float = true;
        i += 1;
        if (i < t.len and (t[i] == '+' or t[i] == '-')) i += 1;
        const first = i;
        i = digitsEnd(t, i);
        if (i == first) return false;
    }
    return float and i == t.len;
}

/// `text` (digits with one `.`) as the exact DECIMAL SQL gives it: every digit counts toward the precision and those
/// after the point are the scale, so `0.05` is DECIMAL(3,2). Past 38 digits it stays DOUBLE, as DuckDB has it. Anything
/// but digits and the point is no number: `BadNumber`.
fn decimalLiteral(text: []const u8, f: f64) Error!?ast.DecLit {
    var unscaled: i128 = 0;
    var digits: u8 = 0;
    var scale: u8 = 0;
    var after_point = false;
    for (text) |c| {
        if (c == '.') {
            after_point = true;
            continue;
        }
        if (c == '_') continue; // `isFloatToken` has seen to where one may be
        if (!isDigit(c)) return error.BadNumber;
        if (digits == ast.Dec.max_precision) return null;
        unscaled = unscaled * 10 + (c - '0');
        digits += 1;
        if (after_point) scale += 1;
    }
    return .{ .unscaled = unscaled, .spec = .{ .precision = @max(digits, 1), .scale = scale }, .f = f };
}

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

/// Parse a comma-separated list of aggregate calls.
fn parseAggListOf(
    comptime bound: bool,
    arena: std.mem.Allocator,
    src: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error![]AggNode(bound) {
    const trimmed = std.mem.trim(u8, src, " \t\r\n");
    if (trimmed.len == 0) return error.EmptyAggregate;
    var lex: Lexer = .{ .src = trimmed, .diag = diag };
    var items: std.ArrayList(AggNode(bound)) = .empty;
    while (true) {
        const call = try parseAggCall(bound, arena, &lex, file);
        try items.append(arena, call);
        const sep = try lex.next();
        switch (sep.kind) {
            .eof => break,
            .comma => continue,
            else => return error.TrailingTokens,
        }
    }
    return items.items;
}

fn parseAggCall(
    comptime bound: bool,
    arena: std.mem.Allocator,
    lex: *Lexer,
    file: *const schema.FileMetaData,
) Error!AggNode(bound) {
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
    var arg: ?ExprNode(bound) = null;
    var second: ?ExprNode(bound) = null;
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
        arg = try parseExpr(bound, arena, lex, file);
        lex.depth -= 1;
        const takes = aggSecond(name_tok.text);
        const next = try lex.peek();
        if (takes == .required or (takes == .optional and next.kind == .comma)) {
            const comma = try lex.next();
            if (comma.kind != .comma) return error.BadAggArg;
            lex.depth += 1;
            if (lex.depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            second = try parseExpr(bound, arena, lex, file);
            lex.depth -= 1;
        }
    }

    const rp = try lex.next();
    if (rp.kind != .rparen) return error.ExpectedRParen;

    // 4. Optional FILTER (WHERE pred). The predicate is parsed by the
    //    `filter` parser (same syntax as `--filter`). We delimit the
    //    body by paren-depth scanning over the source string, then
    //    strip the leading WHERE keyword.
    var where: ?PredicateNode(bound) = null;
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
        where = if (bound) try filter_parser.parse(arena, pred_str, file, lex.diag) else try filter_parser.parseSyntaxWithDiag(arena, pred_str, lex.diag);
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

    return if (bound) blk: {
        checkSketchColumn(func, arg, file) catch |err| return noteAggError(err, lex.diag, file, func, arg, null);
        break :blk bindAggregate(func, arg, second, where, alias, default_name, state, boolean_only) catch |err|
            noteAggError(err, lex.diag, file, func, arg, second);
    } else .{ .func = func, .arg = arg, .arg2 = second, .where = where, .alias = alias, .default_name = default_name, .state = state, .boolean_only = boolean_only };
}

/// `sum(x + c)`, `sum(c + x)` or `sum(x - c)` as `x` and `c`, for `sum(x) + c·count(x)`: one pass over `x` instead of
/// a column of `x + c` per call. Only where `x + c` cannot overflow a row's 64 bits, so no query that errors today
/// answers: `x` a column of at most 32 bits, `|c|` at most 2^62.
fn sumOffset(arg: ast.Expr) ?struct { col: *ast.Expr, offset: i64 } {
    if (arg != .binop) return null;
    const b = arg.binop;
    if (b.op != .add and b.op != .sub) return null;
    const col, const lit = if (b.left.* == .col_ref) .{ b.left, b.right.* } else if (b.op == .add) .{ b.right, b.left.* } else return null;
    if (col.* != .col_ref or col.col_ref.physical_type != .INT32 or col.col_ref.expr_type != .i64) return null;
    if (lit != .literal or lit.literal != .i64) return null;
    const c = lit.literal.i64;
    if (@abs(c) > 1 << 62) return null;
    return .{ .col = col, .offset = if (b.op == .add) c else -c };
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

/// Shared semantic builders: SQL and structured syntax bind without recreating fragment text.
pub fn bindColumn(arena: std.mem.Allocator, file: *const schema.FileMetaData, name: []const u8, diag: ?*Diag) Error!ast.Expr {
    const r = SingleTableResolver.init(file);
    return bindColumnWith(arena, r.resolver(), name, diag);
}

fn bindColumnWith(arena: std.mem.Allocator, resolver: Resolver, name: []const u8, diag: ?*Diag) Error!ast.Expr {
    const file = resolver.meta;
    const resolved = resolver.resolveName(name, diag) catch |err| {
        if (err == error.AmbiguousColumn) Diag.set(diag, name, .{ .ambiguous_column = .{
            .parser = .expression,
            .hint = if (file) |f| metadata.ambiguityHint(f, name) else "",
        } });
        // A group by that name: say so, and name a leaf to select instead.
        if (err == error.UnknownColumn) {
            if (file) |f| {
                const leaves = metadata.resolveProjection(arena, f, name) catch &.{};
                if (leaves.len > 0) {
                    const path = (try metadata.leafPathSegments(arena, f, leaves[0])) orelse return error.UnknownColumn;
                    const example = try std.mem.join(arena, ".", path);
                    Diag.set(diag, name, .{ .nested_selected = .{
                        .example = .of(example),
                        .repeated = f.settledLevels(path).max_rep > 0,
                    } });
                    return error.NestedColumnSelected;
                }
            }
            if (diag) |d| d.unknown.set(name);
            return error.UnknownColumn;
        }
        return switch (err) {
            error.AmbiguousColumn => error.AmbiguousColumn,
            else => error.UnknownColumn,
        };
    };
    if (resolved.field) |field| return bindFieldColRef(resolved.slot, field, if (resolved.elem) |e| e.type else null);
    const col_idx = resolved.slot;
    const elem = resolved.elem orelse return error.UnsupportedColumnType;
    const phys = elem.type orelse return error.UnsupportedColumnType;
    // DECIMAL columns are exact: expressions and aggregates read the unscaled integers the consumer decodes
    // beside the f64 view (see core/parquet/decimal.zig `decodeColumnExact`).
    var dec: ?ast.Dec = null;
    if (decimal_mod.exactKind(&elem)) |k| {
        if (!ast.Dec.valid(k.precision, k.scale)) return error.InvalidDecimalType;
        dec = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) };
    }
    const expr_type: ast.Type = if (dec != null) .dec else if (schema.isFloat16(elem)) .f64 else switch (phys) {
        .INT32, .INT64 => .i64,
        .FLOAT, .DOUBLE => .f64,
        .BYTE_ARRAY => .str,
        // BOOLEAN aggregates/expressions treat the column as 0/1
        // (false/true), matching SQL: count(flag), sum(flag)=#true,
        // min/max(flag)=0/1. Widened to i64 in colRefForAgg.
        .BOOLEAN => .i64,
        // INT96 decodes to i64 epoch-nanoseconds (legacy timestamp).
        .INT96 => .i64,
        // FIXED_LEN_BYTE_ARRAY (non-decimal) decodes to raw bytes,
        // same runtime lane as BYTE_ARRAY.
        .FIXED_LEN_BYTE_ARRAY => .str,
    };
    return .{
        .col_ref = .{
            .col_idx = col_idx,
            .physical_type = phys,
            .expr_type = expr_type,
            // INT64-physical unsigned: the agg fold reads the i64 lane as u64 (≤32-bit unsigned already
            // zero-extends at decode).
            .unsigned_64 = phys == .INT64 and schema.isUnsignedInt64(elem),
            .unsigned_32 = phys == .INT32 and schema.isUnsignedIntTo32(elem),
            .int_type = ast.IntType.ofElement(elem),
            .dec = dec,
            .temporal = columnTemporal(&elem),
            .utc = columnUtc(&elem),
            .bytes = if (expr_type == .str) columnBytes(&elem).bytes else .text,
            .fixed_len = if (expr_type == .str) columnBytes(&elem).fixed_len else null,
            .nullable = resolved.nullable,
        },
    };
}

fn bindFieldColRef(col_idx: usize, field: types.Field, elem_phys: ?schema.Type) Error!ast.Expr {
    var cr: ast.ColRef = .{
        .col_idx = col_idx,
        .physical_type = .INT64,
        .expr_type = .i64,
        .nullable = field.nullable,
    };
    switch (field.meaning) {
        .boolean => {
            cr.physical_type = .BOOLEAN;
            cr.expr_type = .i64;
        },
        .int => |i| {
            cr.int_type = ast.IntType.ofMeaning(field.meaning);
            if (i.bits > 64) {
                cr.physical_type = .INT64;
                cr.expr_type = .dec;
            } else {
                cr.physical_type = if (i.bits <= 32) .INT32 else .INT64;
                cr.expr_type = .i64;
                cr.unsigned_32 = i.bits <= 32 and !i.signed;
                cr.unsigned_64 = i.bits == 64 and !i.signed;
            }
        },
        .float => |fl| {
            cr.expr_type = .f64;
            cr.physical_type = switch (fl) {
                .f16 => .FIXED_LEN_BYTE_ARRAY,
                .f32 => .FLOAT,
                .f64 => .DOUBLE,
            };
        },
        .decimal => |d| {
            if (!ast.Dec.valid(d.precision, d.scale)) return error.InvalidDecimalType;
            cr.expr_type = .dec;
            cr.dec = .{ .precision = d.precision, .scale = @intCast(d.scale) };
            cr.physical_type = elem_phys orelse cr.dec.?.physical();
        },
        .text, .json => {
            cr.physical_type = .BYTE_ARRAY;
            cr.expr_type = .str;
            cr.bytes = .text;
        },
        .binary => |b| {
            cr.expr_type = .str;
            if (b.fixed_len) |len| {
                cr.physical_type = .FIXED_LEN_BYTE_ARRAY;
                cr.bytes = .fixed;
                cr.fixed_len = @intCast(len);
            } else {
                cr.physical_type = .BYTE_ARRAY;
                cr.bytes = .blob;
            }
        },
        .uuid => {
            cr.physical_type = .FIXED_LEN_BYTE_ARRAY;
            cr.expr_type = .str;
            cr.bytes = .uuid;
        },
        .interval => {
            cr.physical_type = .FIXED_LEN_BYTE_ARRAY;
            cr.expr_type = .str;
            cr.bytes = .interval;
        },
        .date => {
            cr.physical_type = .INT32;
            cr.expr_type = .i64;
            cr.temporal = .date;
        },
        .time => |cl| {
            cr.physical_type = if (cl.unit == .millis) .INT32 else .INT64;
            cr.expr_type = .i64;
            cr.temporal = switch (cl.unit) {
                .millis => .time_ms,
                .micros => .time_us,
                .nanos => .time_ns,
            };
            cr.utc = cl.utc;
        },
        .timestamp => |cl| {
            cr.physical_type = .INT64;
            cr.expr_type = .i64;
            cr.temporal = switch (cl.unit) {
                .millis => .ts_ms,
                .micros => .ts_us,
                .nanos => .ts_ns,
            };
            cr.utc = cl.utc;
        },
        .int96 => {
            cr.physical_type = .INT96;
            cr.expr_type = .dec;
            cr.dec = .{ .precision = 38, .scale = 0 };
            cr.temporal = .ts_ns;
        },
        .null_only => {
            cr.physical_type = elem_phys orelse .INT32;
            cr.expr_type = .i64;
        },
    }
    return .{ .col_ref = cr };
}

/// `negate` with the file that proves the SQL integer type the negation overflows in (`-(-128)` of a TINYINT).
pub fn negateIn(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, inner: ast.Expr) Error!ast.Expr {
    var e = try negate(arena, inner);
    if (e == .binop and e.binop.result_type == .i64) e.binop.int = arithInt(file, .{ .literal = .{ .i64 = 0 } }, inner);
    return e;
}

pub fn negate(arena: std.mem.Allocator, inner: ast.Expr) Error!ast.Expr {
    switch (inner) {
        .literal => |lit| switch (lit) {
            .i64 => |v| return if (v == std.math.minInt(i64))
                .{ .literal = .{ .i128 = -@as(i128, v) } }
            else
                .{ .literal = .{ .i64 = -v } },
            .i128 => |v| {
                if (v == -@as(i128, std.math.minInt(i64))) return .{ .literal = .{ .i64 = std.math.minInt(i64) } };
                if (v == std.math.minInt(i128)) return error.BadNumber;
                return .{ .literal = .{ .i128 = -v } };
            },
            .f64 => |v| return .{ .literal = .{ .f64 = -v } },
            .dec => |d| return .{ .literal = .{
                .dec = .{ .unscaled = -d.unscaled, .spec = d.spec, .f = -d.f },
            } },
            .str, .bool_ => return error.TypeMismatch,
            .null_ => return inner,
        },
        else => {
            try rejectUnsigned64Operand(inner);
            const lp = try arena.create(ast.Expr);
            const result_type = ast.Type.promote(.i64, inner.typeOf()) orelse return error.TypeMismatch;
            if (result_type == .str) return error.TypeMismatch;
            lp.* = .{ .literal = .{ .i64 = 0 } };
            const rp = try arena.create(ast.Expr);
            rp.* = inner;
            const depth = 1 + inner.depth();
            if (depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            // Negation can't grow a value, so a DECIMAL keeps its operand's type (as SQL engines type `-x`).
            // A DOUBLE flips its sign bit (a zero and a NaN too, as DuckDB's `-x`); an integer or a DECIMAL is `0 - x`.
            return .{ .binop = .{
                .op = if (result_type == .f64) .neg else .sub,
                .left = lp,
                .right = rp,
                .result_type = result_type,
                .depth = depth,
                .dec = if (inner.isDecimal()) inner.decSpec() else null,
                .int = if (inner.isInt128()) .i128 else null,
            } };
        },
    }
}

pub fn bindNumber(text: []const u8, floating: bool) Error!ast.Expr {
    if (!floating) {
        if (std.fmt.parseInt(i64, text, 10)) |v| return .{ .literal = .{ .i64 = v } } else |err| switch (err) {
            error.Overflow => {
                const v = std.fmt.parseInt(i128, text, 10) catch return error.BadNumber;
                return .{ .literal = .{ .i128 = v } };
            },
            else => return error.BadNumber,
        }
    }
    if (!isFloatToken(text)) return error.BadNumber;
    const value = std.fmt.parseFloat(f64, text) catch return error.BadNumber;
    // An exponent makes a DOUBLE, as DuckDB has it; without one the digits are an exact DECIMAL.
    if (std.mem.indexOfAny(u8, text, "eE") == null) if (try decimalLiteral(text, value)) |d| return .{ .literal = .{ .dec = d } };
    return .{ .literal = .{ .f64 = value } };
}

/// The type two branches of one result share: the same type, or the wider of two signed ones, as DuckDB's common type.
/// Mixed signedness is no type this proves.
fn commonInt(a: ?ast.IntType, b: ?ast.IntType) ?ast.IntType {
    const x = a orelse return null;
    const y = b orelse return null;
    if (x == y) return x;
    const signed = @backingInt(ast.IntType.i128);
    if (@backingInt(x) > signed or @backingInt(y) > signed) return null;
    return if (@backingInt(x) > @backingInt(y)) x else y;
}

/// The integer type of the values one result draws from several expressions (`coalesce`, `least`, a CASE's branches).
/// A literal takes the type of the others when its value fits it, as DuckDB resolves `coalesce(tinyint_col, 0)`; the
/// others join by `commonInt`, and a literal that does not fit widens them.
const IntBranches = struct {
    file: ?*const schema.FileMetaData,
    ty: ?ast.IntType = null,
    typed: bool = false,
    lit_min: i128 = std.math.maxInt(i128),
    lit_max: i128 = std.math.minInt(i128),
    failed: bool = false,

    fn add(self: *IntBranches, e: ast.Expr) void {
        switch (e) {
            .literal => |l| switch (l) {
                .i64 => |v| {
                    self.lit_min = @min(self.lit_min, v);
                    self.lit_max = @max(self.lit_max, v);
                },
                .i128 => |v| {
                    self.lit_min = @min(self.lit_min, v);
                    self.lit_max = @max(self.lit_max, v);
                },
                // A NULL branch has no type of its own.
                .null_ => {},
                else => self.failed = true,
            },
            else => {
                const t = intTypeOf(self.file, e);
                self.ty = if (self.typed) commonInt(self.ty, t) else t;
                self.typed = true;
                if (self.ty == null) self.failed = true;
            },
        }
    }

    fn result(self: IntBranches) ?ast.IntType {
        if (self.failed) return null;
        if (self.lit_min > self.lit_max) return self.ty;
        if (!self.typed) return commonInt(ast.IntType.ofValue(self.lit_min), ast.IntType.ofValue(self.lit_max));
        var t = self.ty.?;
        if (!t.holds(self.lit_min)) t = commonInt(t, ast.IntType.ofValue(self.lit_min)) orelse return null;
        if (!t.holds(self.lit_max)) t = commonInt(t, ast.IntType.ofValue(self.lit_max)) orelse return null;
        return t;
    }
};

/// The SQL integer type of `l op r` for `+ - * % //` as DuckDB resolves it (`ast.IntType.combine`), or null where an
/// operand's cannot be proved. A literal takes the other operand's type when it fits (`tinyint_col + 0` is a TINYINT).
fn arithInt(file: ?*const schema.FileMetaData, l: ast.Expr, r: ast.Expr) ?ast.IntType {
    // `DATE - DATE` is a BIGINT (`temporalArithmetic` lets no other operator join two DATEs).
    if (l.temporal() == .date and r.temporal() == .date) return .i64;
    const lit_l: ?i128 = if (l == .literal and l.literal == .i64) l.literal.i64 else if (l == .literal and l.literal == .i128) l.literal.i128 else null;
    const lit_r: ?i128 = if (r == .literal and r.literal == .i64) r.literal.i64 else if (r == .literal and r.literal == .i128) r.literal.i128 else null;
    if (lit_l == null or lit_r == null) {
        if (lit_r) |v| {
            const t = intTypeOf(file, l) orelse return null;
            return if (t.holds(v)) t else ast.IntType.combine(t, ast.IntType.ofValue(v));
        }
        if (lit_l) |v| {
            const t = intTypeOf(file, r) orelse return null;
            return if (t.holds(v)) t else ast.IntType.combine(ast.IntType.ofValue(v), t);
        }
    }
    return ast.IntType.combine(intTypeOf(file, l) orelse return null, intTypeOf(file, r) orelse return null);
}

/// The SQL integer type of an integer-valued expression as DuckDB resolves it, or null where zpq cannot prove it. Row
/// arithmetic runs in i64 whatever the operands' widths, so the type is not in the values: it comes from the columns'
/// schema elements, the casts' targets and the literals' magnitudes, joined by DuckDB's rules.
pub fn intTypeOf(file: ?*const schema.FileMetaData, e: ast.Expr) ?ast.IntType {
    switch (e) {
        .literal => |l| return switch (l) {
            .i64 => |v| ast.IntType.ofValue(v),
            .i128 => .i128,
            else => null,
        },
        .col_ref => |c| {
            if (c.int_type) |t| return t;
            const f = file orelse return null;
            const elem = metadata.leafSchemaElement(f, c.col_idx) orelse return null;
            return ast.IntType.ofElement(elem);
        },
        .binop => |b| {
            if (b.op == .div or b.op == .concat) return null;
            if (b.int) |t| return t;
            return arithInt(file, b.left.*, b.right.*);
        },
        .call => |c| switch (c.func) {
            .abs, .cast_i8, .cast_i16, .cast_i32, .cast_i64, .sign, .ascii => return c.int,
            .trunc => return intTypeOf(file, c.args[0].*),
            .strlen, .length, .date_part, .date_diff, .to_epoch_ms, .to_epoch_us, .to_epoch_ns, .strpos => return .i64,
            .round => return intTypeOf(file, c.args[0].*),
            .coalesce, .least, .greatest => {
                if (c.int == .i128) return .i128;
                var br: IntBranches = .{ .file = file };
                for (c.args) |a| br.add(a.*);
                return br.result();
            },
            else => return null,
        },
        .case_ => |c| {
            if (c.int == .i128) return .i128;
            // A NULL branch has no type of its own.
            var br: IntBranches = .{ .file = file };
            for (c.whens) |w| if (w.then) |v| br.add(v.*);
            if (c.else_) |v| br.add(v.*);
            return br.result();
        },
    }
}

/// `bindCall` of the function `name` spells; a `TRY_CAST` (`try_cast$integer`...) is the cast, lenient.
fn bindNamedCall(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, diag: ?*Diag, name: []const u8, func_named: ast.Func, args_named: []const *ast.Expr) Error!ast.Expr {
    if (temporalConstant(arena, file, func_named, args_named, isTryCast(name)) catch |err|
        return noteCall(err, diag, file, name, func_named, args_named)) |c| return c;
    var func = func_named;
    var args = args_named;
    // `epoch_ms` of a time counts milliseconds (of an integer it makes the TIMESTAMP); `date_part('epoch', t)` is `epoch(t)`.
    if (func == .epoch_ms and args.len == 1 and args[0].instant() != null) func = .to_epoch_ms;
    if (func == .date_part and args.len == 2 and args[0].* == .literal and args[0].literal == .str and
        asciiEqIgnoreCase(args[0].literal.str, "epoch"))
    {
        func = .epoch;
        args = args[1..];
    }
    const math: ?ast.MathFn = if (func == .math) ast.MathFn.parse(name) else null;
    if (math) |m| if (args.len != m.arity()) return error.WrongArity;
    if (func == .coalesce or func == .least or func == .greatest) {
        if (args.len < 2) return noteCall(error.WrongArity, diag, file, name, func_named, args_named);
        // A NULL argument is never the answer, and has no type of its own to join the others': read the rest.
        const kept = try arena.alloc(*ast.Expr, args.len);
        var n: usize = 0;
        for (args) |a| {
            if (a.* == .literal and a.literal == .null_) continue;
            kept[n] = a;
            n += 1;
        }
        if (n == 0) return args[0].*;
        if (n == 1) {
            try rejectUnsigned64Operand(kept[0].*);
            if (kept[0].isInterval()) return noteCall(error.TypeMismatch, diag, file, name, func_named, args_named);
            if (func != .coalesce and (kept[0].isInt96() or (kept[0].temporal() == null and kept[0].typeOf() != .str and !plainNumber(kept[0].*))))
                return noteCall(error.TypeMismatch, diag, file, name, func_named, args_named);
            return kept[0].*;
        }
        if (n < args.len) args = kept[0..n];
    }
    if (func == .coalesce and for (args) |a| {
        if (a.isInt96()) break true;
    } else false) {
        for (args) |a| if (a.instant() == null or a.isUtc())
            return noteCall(error.TypeMismatch, diag, file, name, func, args);
        // Each argument converts only on the rows reached by COALESCE.
        for (args) |a| a.* = try exactTimestamp(arena, a.*, .widen_timestamp_ns);
    }
    if (func == .coalesce or func == .least or func == .greatest) {
        var common: CommonTime = .{};
        for (args) |a| common.add(a.*);
        if (common.micros()) for (args) |a| {
            a.* = try timeInUnit(arena, a.*, .time_us);
        };
    }
    // Named as written: `date_part('epoch', x)` keeps its first argument.
    var e = bindCall(arena, file, func, args) catch |err| return noteCall(err, diag, file, name, func_named, args_named);
    if (isTryCast(name)) e.call.lenient = true;
    e.call.math = math;
    if (func == .str_test) {
        const st = ast.StrTest.parse(name);
        if (st == .contains and args.len == 2 and isNullLiteral(args[0].*) and isNullLiteral(args[1].*))
            return noteCall(error.TypeMismatch, diag, file, name, func_named, args_named);
        e.call.str_test = st;
    }
    if (func == .date_name) e.call.part = if (asciiEqIgnoreCase(name, "dayname")) .dow else .month;
    return e;
}

pub fn isTryCast(name: []const u8) bool {
    return name.len > 9 and asciiEqIgnoreCase(name[0..9], "try_cast$");
}

pub fn bindCall(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, func: ast.Func, args: []const *ast.Expr) Error!ast.Expr {
    // A DECIMAL cast reads a UINT64 column whole: its i128 lane holds every value.
    for (args, 0..) |arg, i| if (!(func == .cast_dec and i == 0)) try rejectUnsigned64Operand(arg.*);
    for (args) |a| if (a.isInterval()) return error.TypeMismatch;
    const result_type = try resolveCallType(func, args, file);
    // A UUID is not text: only CAST(u AS VARCHAR), coalesce, least and greatest accept it.
    switch (func) {
        .cast_text, .coalesce, .least, .greatest => {},
        else => for (args) |a| if (a.isUuid()) return error.TypeMismatch,
    }
    const call_bytes: BytesInfo = if (result_type != .str)
        .{ .bytes = .text, .fixed_len = null }
    else switch (func) {
        .cast_text, .decode, .strftime, .date_name, .chr => .{ .bytes = .text, .fixed_len = null },
        .coalesce, .least, .greatest => blk: {
            var bm: BytesMix = .{};
            for (args) |a| bm.add(a.*);
            break :blk try bm.resolve();
        },
        else => for (args) |a| {
            if (a.isBinary()) break .{ .bytes = .blob, .fixed_len = null };
        } else .{ .bytes = .text, .fixed_len = null },
    };
    const any_dec_arg = for (args) |a| {
        if (a.isDecimal() or a.isInt96()) break true;
    } else false;
    var dec: ?ast.Dec = null;
    var call_i128 = false;
    if (func == .cast_dec) {
        dec = .{ .precision = @intCast(args[1].literal.i64), .scale = @intCast(args[2].literal.i64) };
    } else if (result_type == .dec and !any_dec_arg) {
        call_i128 = true;
    } else if ((func == .floor or func == .ceil or func == .trunc) and result_type == .dec) {
        dec = .{ .precision = args[0].decSpec().?.precision, .scale = 0 };
    } else if (func == .round and result_type == .dec) {
        dec = ast.roundedDec(args[0].decSpec().?, if (args.len == 2) @intCast(args[1].literal.i64) else 0);
    } else if (result_type == .dec) {
        dec = args[0].decSpec().?;
        for (args[1..]) |a| dec = ast.Dec.common(dec.?, a.decSpec().?);
    }
    // `abs` overflows at its argument's SQL type, which the i64 lane has lost: refused where zpq cannot prove it.
    const abs_int: ?ast.IntType = if (func == .abs and args[0].typeOf() == .i64)
        intTypeOf(file, args[0].*) orelse return error.TypeMismatch
    else if (func == .abs and args[0].isInt128())
        .i128
    else
        null;
    var deepest: u32 = 0;
    for (args) |a| deepest = @max(deepest, a.depth());
    const depth = 1 + deepest;
    if (depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    return .{
        .call = .{
            .func = func,
            .args = args,
            .result_type = result_type,
            .depth = depth,
            .dec = dec,
            .temporal = switch (func) {
                .make_date, .cast_date, .last_day => .date,
                .widen_timestamp_ns, .store_timestamp_ns => unreachable,
                .epoch_ms, .make_timestamp, .date_trunc, .cast_timestamp => .ts_us,
                // Values of one unit (and one time zone) keep it; `resolveCallType` refuses a mix.
                .coalesce, .least, .greatest => args[0].temporal(),
                .strlen, .decode, .date_part, .regexp_replace, .cast_text, .abs => null,
                .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns => null,
                .length, .substring, .left, .right, .upper, .lower, .trim, .ltrim, .rtrim, .replace, .lpad, .rpad => null,
                .split_part, .regexp_extract, .date_diff, .strftime => null,
                .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_bool => null,
                .floor, .ceil, .sqrt, .round, .math, .sign, .trunc, .str_test, .regexp_matches => null,
                .date_name, .strpos, .concat_ws, .ascii, .chr, .repeat => null,
            },
            // A truncated or coalesced TIMESTAMP is as UTC-adjusted as its argument, DuckDB's TIMESTAMP WITH TIME ZONE;
            // every cast and `epoch_ms` give a plain TIMESTAMP.
            .utc = switch (func) {
                .date_trunc => args[1].isUtc(),
                .coalesce, .least, .greatest => args[0].isUtc(),
                else => false,
            },
            .bytes = call_bytes.bytes,
            .fixed_len = call_bytes.fixed_len,
            .int = switch (func) {
                .abs => abs_int,
                .cast_i8 => .i8,
                .cast_i16 => .i16,
                .cast_i32 => .i32,
                .cast_i64 => .i64,
                .sign => .i8,
                .ascii => .i32,
                else => if (call_i128) .i128 else null,
            },
            .part = switch (func) {
                .date_trunc, .date_part => ast.DatePart.parse(args[0].literal.str) orelse unreachable,
                else => null,
            },
            .diff = if (func == .date_diff) ast.DiffPart.parse(args[0].literal.str) else null,
            .replace = if (func == .regexp_replace) blk: {
                const r = try arena.create(regex.Replace);
                const a = args;
                r.* = try .compile(arena, a[1].literal.str, a[2].literal.str, if (a.len > 3) a[3].literal.str else "");
                break :blk r;
            } else null,
            .format = if (func == .strftime) blk: {
                const f = try arena.create(calendar.Format);
                f.* = calendar.Format.compile(arena, args[1].literal.str, args[0].isUtc()) catch |err| return switch (err) {
                    error.OutOfMemory => error.OutOfMemory,
                    error.InvalidFormat => error.TypeMismatch,
                };
                break :blk f;
            } else null,
            .match = if (func == .regexp_matches) blk: {
                const m = try arena.create(regex.Match);
                m.* = try .compile(arena, args[1].literal.str, if (args.len == 3) args[2].literal.str else "");
                break :blk m;
            } else null,
            .extract = if (func == .regexp_extract) blk: {
                const r = try arena.create(regex.Extract);
                const group: u32 = if (args.len >= 3) @intCast(args[2].literal.i64) else 0;
                r.* = try .compile(arena, args[1].literal.str, group, if (args.len == 4) args[3].literal.str else "");
                break :blk r;
            } else null,
        },
    };
}

/// Widen another temporal branch to INT96's exact lane, or narrow an INT96 result at a storage boundary.
pub fn exactTimestamp(arena: std.mem.Allocator, e: ast.Expr, func: ast.Func) Error!ast.Expr {
    if (func == .widen_timestamp_ns and e.isInt96()) return e;
    const args = try arena.alloc(*ast.Expr, 1);
    args[0] = try arena.create(ast.Expr);
    args[0].* = e;
    if (e.depth() >= MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    const wide = func == .widen_timestamp_ns;
    return .{ .call = .{
        .func = func,
        .args = args,
        .depth = e.depth() + 1,
        .temporal = .ts_ns,
        .result_type = if (wide) .dec else .i64,
        .dec = if (wide) .{ .precision = 38, .scale = 0 } else null,
    } };
}

/// Whether values that meet in one type are TIMEs in milliseconds and in microseconds, which DuckDB both types TIME.
/// Its TIME_NS is another type and mixes with neither.
const CommonTime = struct {
    ms: bool = false,
    us: bool = false,

    fn add(self: *CommonTime, e: ast.Expr) void {
        if (e.temporal() == .time_ms) self.ms = true;
        if (e.temporal() == .time_us) self.us = true;
    }

    fn micros(self: CommonTime) bool {
        return self.ms and self.us;
    }
};

/// A TIME widened exactly to a finer TIME unit (`time_ms` -> `time_us`/`time_ns`, `time_us` -> `time_ns`);
/// anything already at `target` (or not a TIME) as it is.
pub fn timeInUnit(arena: std.mem.Allocator, e: ast.Expr, target: ast.Temporal) Error!ast.Expr {
    const unit = e.temporal() orelse return e;
    if (!unit.isTimeOfDay() or unit == target) return e;
    if (e.depth() >= MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    const args = try arena.alloc(*ast.Expr, 1);
    args[0] = try arena.create(ast.Expr);
    args[0].* = e;
    // The cast multiplies the count alike for a TIMESTAMP_MS and a TIME.
    return .{ .call = .{
        .func = .cast_timestamp,
        .args = args,
        .depth = e.depth() + 1,
        .temporal = target,
        .utc = e.isUtc(),
        .result_type = .i64,
    } };
}

pub fn asTimestamp(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, e: ast.Expr) Error!ast.Expr {
    if (e.temporal() == .ts_us) return e;
    const args = try arena.alloc(*ast.Expr, 1);
    args[0] = try arena.create(ast.Expr);
    args[0].* = e;
    return bindCall(arena, file, .cast_timestamp, args);
}

pub fn bindCase(arena: std.mem.Allocator, file: ?*const schema.FileMetaData, diag: ?*Diag, whens: []const ast.Case.When, else_: ?*ast.Expr) Error!ast.Expr {
    // The common type of the non-NULL branches: strings with strings, numbers promoted; a DECIMAL result holds every
    // branch's digits (`Dec.common`), integers widened as SQL widens them.
    var result: ?ast.Type = null;
    var dec: ?ast.Dec = null;
    var any_dec = false;
    var deepest: u32 = 0;
    const Branches = struct {
        whens: []const ast.Case.When,
        else_: ?*ast.Expr,
        fn at(self: @This(), i: usize) ?*ast.Expr {
            return if (i < self.whens.len) self.whens[i].then else self.else_;
        }
    };
    const branches: Branches = .{ .whens = whens, .else_ = else_ };
    const has_int96 = for (0..whens.len + 1) |i| {
        if (branches.at(i)) |v| if (v.isInt96()) break true;
    } else false;
    // DATE (midnight) and milliseconds both widen exactly to a microsecond TIMESTAMP.
    const common_us = for (0..whens.len + 1) |i| {
        if (branches.at(i)) |v| if (v.temporal() == .ts_us and !v.isUtc()) break true;
    } else false;
    var common_time: CommonTime = .{};
    for (0..whens.len + 1) |i| if (branches.at(i)) |v| if (!isNullLiteral(v.*)) common_time.add(v.*);
    var first: ?*ast.Expr = null;
    var bm: BytesMix = .{};
    for (0..whens.len + 1) |i| {
        const v = branches.at(i) orelse continue;
        if (isNullLiteral(v.*)) continue;
        if (v.isInterval()) {
            if (noteMismatch(diag)) |d| {
                d.what.append("CASE with INTERVAL");
                d.hint = interval_hint;
            }
            return error.TypeMismatch;
        }
        bm.add(v.*);
        if (common_time.micros()) v.* = try timeInUnit(arena, v.*, .time_us);
        if (has_int96) {
            if (v.instant() == null or v.isUtc()) {
                if (noteMismatch(diag)) |d| {
                    d.what.append("CASE mixes INT96 and ");
                    appendType(&d.what, file, v.*);
                }
                return error.TypeMismatch;
            }
            v.* = try exactTimestamp(arena, v.*, .widen_timestamp_ns);
        } else if (common_us and !v.isUtc() and (v.temporal() == .date or v.temporal() == .ts_ms)) {
            v.* = try asTimestamp(arena, file, v.*);
        }
        if (first) |f| {
            if (f.temporal() != v.temporal() or f.isUtc() != v.isUtc()) {
                if (noteMismatch(diag)) |d| d.what.append("CASE branches have different temporal types");
                return error.TypeMismatch;
            }
        } else first = v;
        deepest = @max(deepest, v.depth());
        try rejectUnsigned64Operand(v.*);
        const t = v.typeOf();
        result = if (result) |r| ast.Type.promote(r, t) orelse return error.UnsupportedCase else t;
        if (v.isDecimal() or v.isInt96()) any_dec = true;
        if (v.decSpec()) |spec| dec = if (dec) |d| ast.Dec.common(d, spec) else spec;
    }
    const result_type = result orelse return error.UnsupportedCase;
    const case_bytes: BytesInfo = if (result_type == .str)
        bm.resolve() catch |err| {
            if (noteMismatch(diag)) |d| {
                d.what.append("CASE mixes UUID with another type");
                d.hint = "use CAST(u AS VARCHAR)";
            }
            return err;
        }
    else
        .{ .bytes = .text, .fixed_len = null };
    const depth = 1 + deepest;
    if (depth > MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    return .{ .case_ = .{
        .whens = whens,
        .else_ = else_,
        .temporal = first.?.temporal(),
        .utc = first.?.isUtc(),
        .bytes = case_bytes.bytes,
        .fixed_len = case_bytes.fixed_len,
        .result_type = result_type,
        .depth = depth,
        .dec = if (result_type == .dec and any_dec) dec else null,
        .int = if (result_type == .dec and !any_dec) .i128 else null,
    } };
}

pub fn bindAggregate(
    func: agg.AggFunc,
    original_arg: ?ast.Expr,
    second: ?ast.Expr,
    where: ?filter_ast.Filter,
    alias: []const u8,
    default_name: ?[]const u8,
    state: bool,
    boolean_only: bool,
) Error!agg.AggCall {
    var arg = original_arg;
    var filter = where;
    if (boolean_only) if (arg == null or !arg.?.isBoolean()) return error.TypeMismatch;
    // `agg(CASE WHEN c THEN x [ELSE NULL] END)` -> `agg(x) FILTER (WHERE c)` for sum/avg/min/max/count
    // when `x` is a plain column or a non-null literal. Expressions in `x` stay inside `CASE` so false/NULL
    // conditions keep protecting them from evaluation errors.
    if (!state and filter == null) switch (func) {
        .sum, .avg, .min, .max, .count => if (arg) |a| if (a == .case_ and a.case_.whens.len == 1 and a.case_.else_ == null) {
            if (a.case_.whens[0].then) |then| switch (then.*) {
                .col_ref => {
                    arg = then.*;
                    filter = a.case_.whens[0].cond;
                },
                .literal => |lit| if (lit != .null_) {
                    arg = if (func == .count) null else then.*;
                    filter = a.case_.whens[0].cond;
                },
                else => {},
            };
        },
        else => {},
    };
    // `make_date` over a column it takes is the identity on that column's values, each of them an INTEGER, and it
    // keeps their order. So `min`/`max` of it fold the column itself, through its encoded and statistics paths, and
    // answer as a DATE.
    var as_date = false;
    if (func == .min or func == .max) if (arg) |a| if (a == .call and a.call.func == .make_date and
        a.call.args.len == 1 and a.call.args[0].* == .col_ref)
    {
        arg = a.call.args[0].*;
        as_date = true;
    };

    // 6. Resolve result shape from func + arg type.
    const result = try agg.resolveResult(func, arg);
    var q: f64 = 0.5;
    if (func == .quantile_cont) if (second) |s| {
        q = literalNumber(s) orelse return error.UnsupportedAggType;
        if (!(q >= 0 and q <= 1)) return error.UnsupportedAggType;
    };
    var arg2: ?ast.Expr = null;
    if (func == .arg_max or func == .arg_min) {
        const s = second orelse return error.BadAggArg;
        // What it orders by: an integer, date or time, a DECIMAL, a DOUBLE or text. Not a BOOLEAN or INTERVAL.
        if (s.isBoolean() or s.isInterval()) return error.UnsupportedAggType;
        arg2 = s;
    }
    var sep: []const u8 = ",";
    if (func == .string_agg) if (second) |s| {
        if (s != .literal or s.literal != .str) return error.UnsupportedAggType;
        sep = s.literal.str;
    };
    const shifted = if (func != .sum) null else if (arg) |a| sumOffset(a) else null;

    return .{
        .func = func,
        .arg = if (shifted) |s| s.col.* else arg,
        .where = filter,
        .alias = alias,
        .default_name = default_name,
        .result = result,
        .offset = if (shifted) |s| s.offset else 0,
        .state = state,
        .as_date = as_date,
        .q = q,
        .sep = sep,
        .arg2 = arg2,
    };
}

/// A constant number as a double: an integer, a decimal or a double literal. Null for anything else.
fn literalNumber(e: ast.Expr) ?f64 {
    if (e != .literal) return null;
    return switch (e.literal) {
        .i64 => |v| @floatFromInt(v),
        .i128 => |v| @floatFromInt(v),
        .f64 => |v| v,
        .dec => |d| d.f,
        .str, .bool_, .null_ => null,
    };
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const test_fixtures = @import("../parquet/test_fixtures.zig");
