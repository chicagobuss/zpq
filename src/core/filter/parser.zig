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
const ast = @import("ast.zig");
const syntax = @import("../expr/syntax.zig");
const in_set = @import("in_set.zig");
const schema = @import("../schema.zig");
const types = @import("../types.zig");
const expr_ast = @import("../expr/ast.zig");
const metadata = @import("../parquet/metadata.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const diag_mod = @import("../diag.zig");
const Diag = diag_mod.Diag;
const limits = @import("../limits.zig");
const digitsEnd = @import("../expr/number_text.zig").digitsEnd;
const text_cast = @import("../expr/text_cast.zig");
const regex = @import("../expr/regex.zig");
const rules_mod = @import("../rules.zig");
const resolver_mod = @import("../resolver.zig");
const Limits = limits.Limits;
const Rules = rules_mod.Rules;
const Resolver = resolver_mod.Resolver;
const SingleTableResolver = resolver_mod.SingleTableResolver;

pub const Error = error{
    EmptyExpr,
    UnknownColumn,
    /// A bare name with no top-level match names leaves in several groups.
    AmbiguousColumn,
    BadOperator,
    BadValue,
    UnsupportedType,
    /// A parenthesis outside a quoted span without its partner.
    UnbalancedParentheses,
    /// Grouping parentheses nest deeper than `MAX_GROUP_DEPTH`.
    FilterTooDeep,
    /// A quote opens a string literal or quoted name that never closes.
    UnterminatedString,
    /// The column is repeated (in a LIST or MAP, or a legacy REPEATED field): a row holds a list of its values.
    NestedFilterNotSupported,
    /// `%`, an operator zpq does not have, where a column was expected (`x % 2 = 1`).
    ModuloNotSupported,
    /// Arithmetic where a predicate compares a column (`x + 1 > 5`): the left side must be a column.
    ExpressionInPredicate,
    /// ILIKE with a pattern that has a character past ASCII: folding it takes Unicode case mapping zpq has not got.
    IlikePatternNotAscii,
    /// A typed DATE, TIMESTAMP or DECIMAL literal against a column of another kind (`DATE '2024-01-01'` against text):
    /// DuckDB casts the column, not the literal, and zpq has no such cast.
    TypedLiteralColumn,
    /// A typed DATE or TIMESTAMP literal that does not convert to the column's timestamp type (a TIMESTAMP past
    /// TIMESTAMP_NS's years, a DATE past TIMESTAMP's): DuckDB's cast fails, so there is no threshold to compare.
    TemporalOutOfRange,
    /// A side of a comparison of expressions computes in FLOAT (`f + i`, `round(f)`): DuckDB rounds each step to FLOAT,
    /// and zpq computes in DOUBLE.
    FloatArithmeticComparison,
    /// The two sides of a comparison of expressions are of kinds that do not compare: a string against a number,
    /// or times in two units (a DATE against a TIMESTAMP, a time against a plain number).
    TypeMismatch,
    // What binding a comparison's expressions can refuse (`expr/parser.zig`, whose own set includes this one).
    UnknownFunction,
    WrongArity,
    UnsupportedColumnType,
    ExpressionTooDeep,
    Unsigned64Operand,
    DecimalScaleTooLarge,
    InvalidDecimalType,
    UnsupportedCase,
    UnsupportedDatePart,
    IntervalNotSupported,
    BadNumber,
    NestedColumnSelected,
} || std.mem.Allocator.Error || regex.Error;

/// Map an expression-binding error into this set. Only text-parser and aggregate-only tags fall back to
/// `UnsupportedType`; the `else => |e| e` arm makes Zig verify at compile time that every remaining tag of
/// `expr/parser.Error` is present in `Error`, so a renamed tag fails to compile instead of falling through.
fn intoError(err: @import("../expr/parser.zig").Error) Error {
    return switch (err) {
        error.EmptyExpr,
        error.EmptyAggregate,
        error.UnexpectedChar,
        error.UnexpectedEnd,
        error.UnknownAggFunc,
        error.BadAggArg,
        error.ExpectedLParen,
        error.ExpectedRParen,
        error.ExpectedIdentifier,
        error.ExpectedWhere,
        error.ExpectedAggFunc,
        error.StarOnlyValidInCount,
        error.TrailingTokens,
        error.UnsupportedAggType,
        error.AggregateInGroupBy,
        => error.UnsupportedType,
        else => |e| e,
    };
}

/// `left op right`, each side bound as an expression: kinds that compare (`ast.ExprCompare`), and times only against
/// times in the same unit. The sides hang one level below the group this predicate, `depth` bind levels deep, is in.
fn bindExprCompare(arena: std.mem.Allocator, left: syntax.Expr, op: ast.Operator, right: syntax.Expr, file: *const schema.FileMetaData, diag: ?*Diag, depth: u32) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return bindExprCompareWith(arena, left, op, right, r.resolver(), Rules.sql, diag, depth);
}

fn bindExprCompareWith(arena: std.mem.Allocator, left: syntax.Expr, op: ast.Operator, right: syntax.Expr, resolver: Resolver, rules: Rules, diag: ?*Diag, depth: u32) Error!ast.Filter {
    const expr_parser = @import("../expr/parser.zig");
    const sides = try arena.alloc(expr_ast.Expr, 2);
    const level = Limits.groupLevel(depth) + 1;
    sides[0] = expr_parser.bindSyntaxInWith(arena, left, resolver, rules, diag, level) catch |err| return intoError(err);
    sides[1] = expr_parser.bindSyntaxInWith(arena, right, resolver, rules, diag, level) catch |err| return intoError(err);
    // Bind both sides for name errors first. A bare NULL compares as UNKNOWN even against text or dates.
    if (left == .null_ or right == .null_) return unknown;
    // A computed UUID against a quoted UUID literal (`coalesce(u1, u2) = '00000000-...'`), matching the column path.
    for (sides, 0..) |side, i| {
        if (!side.isUuid()) continue;
        const other = sides[1 - i];
        if (other != .literal or other.literal != .str) continue;
        const bytes = try arena.create([16]u8);
        bytes.* = parseUuid(other.literal.str) orelse return error.BadValue;
        sides[1 - i] = .{ .literal = .{ .str = bytes } };
        return .{ .expr = .{ .op = op, .left = &sides[0], .right = &sides[1] } };
    }
    // A computed TIME against a quoted time-of-day string (`coalesce(m, u) = '01:02:03'`), matching the column path.
    for (sides, 0..) |side, i| {
        const unit = side.temporal() orelse continue;
        if (!unit.isTimeOfDay()) continue;
        const other = sides[1 - i];
        if (other != .literal or other.literal != .str) continue;
        const lit = try parseTimeOfDayNs(other.literal.str);
        const ns: i64 = @intCast(lit.ns);
        const ns_per_tick: i64 = switch (unit) {
            .time_ms => 1_000_000,
            .time_us => 1_000,
            .time_ns => 1,
            else => unreachable,
        };
        if (!lit.sub_ns) {
            if (@mod(ns, ns_per_tick) != 0) {
                sides[i] = expr_parser.timeInUnit(arena, sides[i], .time_ns) catch |err| return intoError(err);
                sides[1 - i] = .{ .literal = .{ .i64 = ns } };
            } else {
                sides[1 - i] = .{ .literal = .{ .i64 = @divExact(ns, ns_per_tick) } };
            }
            return .{ .expr = .{ .op = op, .left = &sides[0], .right = &sides[1] } };
        }
        sides[i] = expr_parser.timeInUnit(arena, sides[i], .time_ns) catch |err| return intoError(err);
        const eff_op = if (i == 0) op else switch (op) {
            .Eq, .NotEq => op,
            .Lt => .Gt,
            .LtEq => .GtEq,
            .Gt => .Lt,
            .GtEq => .LtEq,
        };
        switch (eff_op) {
            .Eq => {
                sides[1 - i] = sides[i];
                return .{ .expr = .{ .op = .Lt, .left = &sides[0], .right = &sides[1] } };
            },
            .NotEq => {
                sides[1 - i] = sides[i];
                return .{ .expr = .{ .op = .GtEq, .left = &sides[0], .right = &sides[1] } };
            },
            .Lt, .LtEq => {
                sides[1 - i] = .{ .literal = .{ .i64 = ns } };
                return .{ .expr = .{ .op = if (i == 0) .LtEq else .GtEq, .left = &sides[0], .right = &sides[1] } };
            },
            .Gt, .GtEq => {
                sides[1 - i] = .{ .literal = .{ .i64 = ns } };
                return .{ .expr = .{ .op = if (i == 0) .Gt else .Lt, .left = &sides[0], .right = &sides[1] } };
            },
        }
    }
    if (expr_ast.Type.promote(sides[0].typeOf(), sides[1].typeOf()) == null)
        return expr_parser.noteCompare(diag, resolver.meta, op, sides[0], sides[1]);
    // DuckDB rounds FLOAT arithmetic to FLOAT at every step; zpq's DOUBLE lane would compare other values.
    for (sides) |e| if (e.float32() == .computed) return error.FloatArithmeticComparison;
    // A DATE literal against a computed TIMESTAMP means midnight, just as on the column-literal path.
    for (sides, 0..) |*side, i| {
        if (sides[1 - i].isInt96() and side.instant() != null and !side.isUtc()) {
            side.* = expr_parser.exactTimestamp(arena, side.*, .widen_timestamp_ns) catch |err| return intoError(err);
        }
        if (side.* == .call and side.call.func == .make_date and side.call.args.len == 1 and
            side.call.args[0].* == .literal and sides[1 - i].temporal() == .ts_us and !sides[1 - i].isUtc())
            side.* = expr_parser.asTimestamp(arena, resolver.meta, side.*) catch |err| return intoError(err);
    }
    // Exact widening when two TIMEs meet at different units: ms -> us, or ms/us -> ns (never ns -> us).
    if (sides[0].temporal()) |t0| if (sides[1].temporal()) |t1| {
        if (t0.isTimeOfDay() and t1.isTimeOfDay() and t0 != t1) {
            const target = expr_ast.Temporal.finerTime(t0, t1);
            for (sides) |*side| side.* = expr_parser.timeInUnit(arena, side.*, target) catch |err| return intoError(err);
        }
    };
    if (!areUuidBytes(op, sides) and !expr_ast.Comparand.of(sides[0]).comparable(.of(sides[1])))
        return expr_parser.noteCompare(diag, resolver.meta, op, sides[0], sides[1]);
    return .{ .expr = .{ .op = op, .left = &sides[0], .right = &sides[1] } };
}

/// Whether these are a UUID and a BLOB that are only asked to be equal. Some writers store the same 16 bytes without the
/// type UUID. Bytes of any other length equal none.
fn areUuidBytes(op: ast.Operator, sides: []const expr_ast.Expr) bool {
    if (op != .Eq and op != .NotEq) return false;
    return (sides[0].isUuid() and sides[1].isBinary()) or (sides[0].isBinary() and sides[1].isUuid());
}

/// How deep grouping parentheses may nest. Each level adds at most an OR and an AND node, and evaluation clones the
/// row selection once per OR level, so this caps the tree height every walker (evaluation, pruning, negation,
/// membership) recurses through and the selections live at once. `limits.Limits.filter_group_depth` has the reason.
pub const MAX_GROUP_DEPTH: u32 = limits.default.filter_group_depth;

/// Parse a filter expression against the file's schema.
///
/// The returned Filter holds slices borrowed from `expr` for string
/// values; caller must keep `expr` alive for as long as the Filter.
/// Composite nodes are arena-allocated; caller-provided arena owns
/// their storage. `diag` receives what a failure was about.
pub fn parse(
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!ast.Filter {
    return parseIn(true, arena, expr, file, diag, 0);
}

/// `parse`, or `parseSyntax` when `bound` is false, for a condition that sits inside an expression `depth` levels
/// deep (a CASE's WHEN): its groups continue that expression's count, so one budget spans the crossing.
pub fn parseIn(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
    depth: u32,
) Error!FilterNode(bound) {
    const trimmed = trimSpace(expr);
    if (trimmed.len == 0) return error.EmptyExpr;
    return parseDisjunction(bound, arena, trimmed, file, diag, depth);
}

fn FilterNode(comptime bound: bool) type {
    return if (bound) ast.Filter else syntax.Predicate;
}

fn joinSyntax(comptime bound: bool, arena: std.mem.Allocator, conjunction: bool, terms: []const FilterNode(bound)) Error!FilterNode(bound) {
    if (bound) return ast.join(arena, conjunction, terms);
    if (terms.len == 1) return terms[0];
    return if (conjunction) .{ .and_ = terms } else .{ .or_ = terms };
}

fn negateSyntax(arena: std.mem.Allocator, inner: syntax.Predicate) Error!syntax.Predicate {
    const out = try arena.create(syntax.Predicate);
    out.* = inner;
    return .{ .not_ = out };
}

fn parseOperandSyntax(text: []const u8) Error!syntax.Operand {
    const open = std.mem.indexOfScalar(u8, text, '(') orelse return .{ .column = text };
    if (!std.ascii.eqlIgnoreCase(trimSpace(text[0..open]), "make_date")) return error.BadOperator;
    const arg = (try groupBody(text[open..])) orelse return error.BadOperator;
    return .{ .column = arg, .make_date = true };
}

pub fn parseSyntax(arena: std.mem.Allocator, expr: []const u8) Error!syntax.Predicate {
    return parseIn(false, arena, expr, undefined, null, 0);
}

pub fn parseSyntaxWithDiag(arena: std.mem.Allocator, expr: []const u8, diag: ?*Diag) Error!syntax.Predicate {
    return parseIn(false, arena, expr, undefined, diag, 0);
}

pub fn bindSyntax(arena: std.mem.Allocator, node: syntax.Predicate, file: *const schema.FileMetaData, diag: ?*Diag) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return bindSyntaxWith(arena, node, r.resolver(), Rules.sql, diag);
}

pub fn bindSyntaxWithRules(arena: std.mem.Allocator, node: syntax.Predicate, file: *const schema.FileMetaData, rules: Rules, diag: ?*Diag) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return bindSyntaxWith(arena, node, r.resolver(), rules, diag);
}

pub fn bindSyntaxWith(arena: std.mem.Allocator, node: syntax.Predicate, resolver: Resolver, rules: Rules, diag: ?*Diag) Error!ast.Filter {
    return bindSyntaxAtWith(arena, node, resolver, rules, diag, 0);
}

/// `bindSyntax` for a predicate in an expression `outer` levels deep (a CASE's WHEN): the budget carries across, in
/// this tree's units (`Limits.bind_levels_per_group` per level). The condition starts at its CASE's own level, so a
/// flat AND, OR or NOT in a CASE at the limit still has the levels of its group, as in lowering; what its comparisons
/// hold starts a level below that (`bindExprCompare`), which is what makes a CASE nested in its own condition deeper.
pub fn bindSyntaxIn(arena: std.mem.Allocator, node: syntax.Predicate, file: *const schema.FileMetaData, diag: ?*Diag, outer: u32) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return bindSyntaxInWith(arena, node, r.resolver(), Rules.sql, diag, outer);
}

pub fn bindSyntaxInWith(arena: std.mem.Allocator, node: syntax.Predicate, resolver: Resolver, rules: Rules, diag: ?*Diag, outer: u32) Error!ast.Filter {
    return bindSyntaxAtWith(arena, node, resolver, rules, diag, outer * Limits.bind_levels_per_group);
}

fn predReadsColumn(p: syntax.Predicate) bool {
    return switch (p) {
        .and_, .or_ => |terms| for (terms) |t| {
            if (predReadsColumn(t)) break true;
        } else false,
        .not_ => |inner| predReadsColumn(inner.*),
        .comparison => true,
        .null_check => true,
        .like => true,
        .in_list => true,
        .between => true,
        .boolean => true,
        .expr_compare => |x| exprReadsColumn(x.left.*) or exprReadsColumn(x.right.*),
        .expr_like => |l| exprReadsColumn(l.expr.*),
        .expr_in => |list| exprReadsColumn(list.expr.*),
        .expr_null_check => |n| exprReadsColumn(n.expr.*),
    };
}

fn exprReadsColumn(e: syntax.Expr) bool {
    return switch (e) {
        .column => true,
        .number, .string, .bool_, .null_ => false,
        .negate, .plus, .cast_text => |inner| exprReadsColumn(inner.*),
        .binary => |b| exprReadsColumn(b.left.*) or exprReadsColumn(b.right.*),
        .call => |c| for (c.args) |a| {
            if (exprReadsColumn(a.*)) break true;
        } else false,
        .case_ => |c| blk: {
            for (c.whens) |w| {
                if (predReadsColumn(w.cond)) break :blk true;
                if (w.then) |t| if (exprReadsColumn(t.*)) break :blk true;
            }
            if (c.else_) |el| if (exprReadsColumn(el.*)) break :blk true;
            break :blk false;
        },
    };
}

fn bindSyntaxAtWith(arena: std.mem.Allocator, node: syntax.Predicate, resolver: Resolver, rules: Rules, diag: ?*Diag, depth: u32) Error!ast.Filter {
    // Each source grouping level can produce AND, OR and NOT wrappers.
    if (depth > rules.limits.filter_group * Limits.bind_levels_per_group) return error.FilterTooDeep;
    const surface = rules.filterSurface();
    return switch (node) {
        .and_, .or_ => |terms| blk: {
            if (terms.len == 0) return error.BadOperator;
            const children = try arena.alloc(ast.Filter, terms.len);
            for (terms, children) |term, *out| out.* = try bindSyntaxAtWith(arena, term, resolver, rules, diag, depth + 1);
            break :blk ast.join(arena, node == .and_, children);
        },
        .not_ => |inner| negateFilter(arena, try bindSyntaxAtWith(arena, inner.*, resolver, rules, diag, depth + 1)),
        .comparison => |c| blk: {
            const operand = try bindOperandWith(resolver, c.operand.column, c.operand.make_date, diag);
            break :blk bindSyntaxComparisonWith(arena, resolver, c.operand.column, operand, c.op, c.value, rules, diag, depth);
        },
        .null_check => |n| .{ .null_check = .{ .col_idx = (try resolveColWith(resolver, n.column, diag)).slot, .is_not = n.is_not } },
        .like => |l| blk: {
            if (l.fold and !surface.ilike) return error.BadOperator;
            break :blk bindSyntaxLikeWith(arena, l, resolver, rules, diag);
        },
        .boolean => |name| bindBooleanColumnWith(arena, name, resolver, diag),
        .in_list => |list| blk: {
            if (list.values.len == 0) return error.BadValue;
            const operand = try bindOperandWith(resolver, list.operand.column, list.operand.make_date, diag);
            var leaves: std.ArrayList(ast.Filter) = .empty;
            var has_null = false;
            const op: ast.Operator = if (list.negate) .NotEq else .Eq;
            const int_cast = !operand.make_date and operand.isString() and anySqlInt(list.values);
            for (list.values) |value| {
                if (isNullSyntaxLiteral(value)) {
                    has_null = true;
                } else {
                    const leaf = if (int_cast)
                        try bindStringInMemberWith(arena, resolver, list.operand.column, operand, op, value, rules, diag, depth)
                    else
                        try bindSyntaxComparisonWith(arena, resolver, list.operand.column, operand, op, value, rules, diag, depth);
                    try leaves.append(arena, leaf);
                }
            }
            break :blk bindIn(arena, operand.col_idx, list.negate, leaves.items, has_null);
        },
        .expr_compare => |x| blk: {
            if (!surface.col_vs_col and exprReadsColumn(x.right.*)) return error.BadValue;
            break :blk bindExprCompareWith(arena, x.left.*, x.op, x.right.*, resolver, rules, diag, depth);
        },
        .expr_like => |l| blk: {
            if (!surface.expr_like or (l.fold and !surface.ilike)) return if (l.fold and !surface.ilike) error.BadOperator else error.BadValue;
            break :blk bindSyntaxExprLike(arena, l, resolver, rules, diag, depth);
        },
        .expr_in => |list| blk: {
            if (!surface.expr_in) return error.BadValue;
            break :blk bindSyntaxExprIn(arena, list, resolver, rules, diag, depth);
        },
        .expr_null_check => |n| blk: {
            if (!surface.expr_null_check) return error.BadValue;
            break :blk bindSyntaxExprNullCheck(arena, n, resolver, rules, diag, depth);
        },
        .between => |b| blk: {
            const operand = try bindOperandWith(resolver, b.operand.column, b.operand.make_date, diag);
            const lo = try bindSyntaxComparisonWith(arena, resolver, b.operand.column, operand, .GtEq, b.low, rules, diag, depth);
            const hi = try bindSyntaxComparisonWith(arena, resolver, b.operand.column, operand, .LtEq, b.high, rules, diag, depth);
            const inner = try ast.join(arena, true, &.{ lo, hi });
            break :blk if (b.negate) negateFilter(arena, inner) else inner;
        },
    };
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
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
    depth: u32,
) Error!FilterNode(bound) {
    var terms: std.ArrayList(FilterNode(bound)) = .empty;
    var cur: Cursor = .{ .src = expr };
    var start: usize = 0;
    while (try cur.nextWord()) |w| {
        if (!isKeyword(expr, w, "OR")) continue;
        try terms.append(arena, try parseConjunction(bound, arena, trimSpace(expr[start..w.start]), file, diag, depth));
        start = w.end;
    }
    try terms.append(arena, try parseConjunction(bound, arena, trimSpace(expr[start..]), file, diag, depth));
    return joinSyntax(bound, arena, false, terms.items);
}

/// Split at every outermost ` AND ` that does not pair with a `BETWEEN`: the next AND after each BETWEEN belongs to
/// its bounds.
fn parseConjunction(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
    depth: u32,
) Error!FilterNode(bound) {
    var terms: std.ArrayList(FilterNode(bound)) = .empty;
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
            try terms.append(arena, try parseNegation(bound, arena, trimSpace(expr[start..w.start]), file, diag, depth));
            start = w.end;
        }
    }
    try terms.append(arena, try parseNegation(bound, arena, trimSpace(expr[start..]), file, diag, depth));
    // A BETWEEN's two bounds join the chain they sit in.
    return joinSyntax(bound, arena, true, terms.items);
}

/// A run of leading NOTs, then a parenthesized group or a leaf. The run is counted, not recursed into: only its
/// parity matters, and `NOT NOT ... x` must not cost a stack frame per NOT. NOT is structural (operator flip on
/// leaves, De Morgan on composites), never a complement of the rows that passed, so a row whose operand is NULL
/// (UNKNOWN) fails both `p` and `NOT p`.
fn parseNegation(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
    depth: u32,
) Error!FilterNode(bound) {
    var negated = false;
    var body = expr;
    while (body.len > 3 and std.ascii.eqlIgnoreCase(body[0..3], "NOT") and (isSpace(body[3]) or body[3] == '(')) {
        body = trimSpace(body[3..]);
        negated = !negated;
    }
    if (body.len == 0) return error.BadOperator;
    const inner = if (try groupBody(body)) |group| blk: {
        if (depth + 1 > MAX_GROUP_DEPTH) return error.FilterTooDeep;
        break :blk try parseDisjunction(bound, arena, group, file, diag, depth + 1);
    } else try parseLeafBody(bound, arena, body, file, diag);
    return if (!negated) inner else if (bound) negateFilter(arena, inner) else negateSyntax(arena, inner);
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

/// Resolve a (possibly double-quoted) column name to its leaf index. See
/// `metadata.resolveColumn` for how bare and dotted names bind.
/// A repeated column is refused here, before statistics could answer for it without the decode that refuses it.
pub fn resolveCol(file: *const schema.FileMetaData, name: []const u8, diag: ?*Diag) Error!usize {
    const r = SingleTableResolver.init(file);
    return (try resolveColWith(r.resolver(), name, diag)).slot;
}

fn resolveColWith(resolver: Resolver, name: []const u8, diag: ?*Diag) Error!resolver_mod.ResolvedColumn {
    const ident = metadata.unquoteIdent(name);
    const resolved = resolver.resolveName(ident, diag) catch |err| {
        if (err == error.AmbiguousColumn) Diag.set(diag, ident, .{ .ambiguous_column = .{
            .parser = .filter,
            .hint = if (resolver.meta) |m| metadata.ambiguityHint(m, ident) else "",
        } });
        // No column by that name: an operator outside quotes says what it is instead.
        if (err == error.UnknownColumn) if (try operatorOutsideQuotes(name)) |op| {
            Diag.setColumn(diag, name);
            return if (op == '%') error.ModuloNotSupported else error.ExpressionInPredicate;
        };
        if (err == error.UnknownColumn) if (diag) |d| d.unknown.set(ident);
        return switch (err) {
            error.UnknownColumn => error.UnknownColumn,
            error.AmbiguousColumn => error.AmbiguousColumn,
            else => error.UnknownColumn,
        };
    };
    if (resolved.repeated) {
        Diag.setColumn(diag, ident);
        return error.NestedFilterNotSupported;
    }
    return resolved;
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
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!FilterNode(bound) {
    // `col IS NULL` / `col IS NOT NULL` — a def-level predicate, no value.
    // Checked before IN/BETWEEN/comparison since it has no binary operator.
    if (try tryParseNullCheck(bound, expr, file, diag)) |nc| return nc;

    // `col LIKE 'pat'` / `col NOT LIKE 'pat'` — SQL wildcard match.
    // " NOT LIKE " must be checked first (it contains " LIKE ").
    if (try topLevelIndexOf(expr, " NOT LIKE ")) |i| {
        return parseLike(bound, arena, expr[0..i], expr[i + " NOT LIKE ".len ..], true, false, file, diag);
    }
    if (try topLevelIndexOf(expr, " LIKE ")) |i| {
        return parseLike(bound, arena, expr[0..i], expr[i + " LIKE ".len ..], false, false, file, diag);
    }

    // `col [NOT] IN (v1, v2, ...)` → OR-of-equalities (or AND-of-inequalities
    // for NOT IN), reusing the typed leaf builder per value.
    if (try findInClause(expr)) |inc| {
        return parseInList(bound, arena, expr, inc, file, diag);
    }
    // BETWEEN runs before operator detection — `col BETWEEN x AND y` has no
    // binary op the comparison-finder would recognize. `col NOT BETWEEN x AND y` is its negation.
    if (try topLevelIndexOf(expr, " NOT BETWEEN ")) |i| {
        const inner = try parseBetween(bound, arena, expr, i, " NOT BETWEEN ".len, file, diag);
        return if (bound) negateFilter(arena, inner) else negateSyntax(arena, inner);
    }
    if (try topLevelIndexOf(expr, " BETWEEN ")) |i| {
        return parseBetween(bound, arena, expr, i, " BETWEEN ".len, file, diag);
    }
    return parseComparisonLeaf(bound, arena, expr, file, diag);
}

/// Recognise a trailing ` IS NULL` / ` IS NOT NULL` (case-insensitive).
/// Returns null when the expression isn't a null check (so the caller
/// falls through to the comparison path). A lone ` IS ` that isn't one
/// of the two valid forms is a clear error, not a silent fallthrough.
fn tryParseNullCheck(comptime bound: bool, expr: []const u8, file: *const schema.FileMetaData, diag: ?*Diag) Error!?FilterNode(bound) {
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
    if (!bound) return .{ .null_check = .{ .column = col_name, .is_not = is_not } };
    const col_idx = try resolveCol(file, col_name, diag);
    return ast.Filter{ .null_check = .{ .col_idx = col_idx, .is_not = is_not } };
}

/// Build a `LIKE` / `NOT LIKE` leaf. The pattern is classified once
/// (DuckDB's trick) so prefix/suffix/contains/exact patterns dodge the
/// general matcher. LIKE is text-only — non-string columns are a clear
/// error rather than a confusing type mismatch later.
fn parseLike(
    comptime bound: bool,
    arena: std.mem.Allocator,
    col_part: []const u8,
    pat_part: []const u8,
    negate: bool,
    fold: bool,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!FilterNode(bound) {
    const col_name = trimSpace(col_part);
    if (col_name.len == 0) return error.BadOperator;
    if (!bound) return .{ .like = .{
        .column = col_name,
        .pattern = .{ .flag = trimSpace(pat_part) },
        .negate = negate,
        .fold = fold,
    } };
    const col_idx = try resolveCol(file, col_name, diag);
    const elem = metadata.leafSchemaElement(file, col_idx) orelse return error.UnknownColumn;
    if (elem.type != .BYTE_ARRAY) {
        const type_name = if (elem.logical_type != null and elem.logical_type.? == .UUID)
            "UUID"
        else if (isIntervalColumn(&elem))
            "INTERVAL"
        else
            @tagName(elem.type orelse .BYTE_ARRAY);
        Diag.set(diag, col_name, .{ .like_non_string = .{ .type_name = type_name } });
        return error.UnsupportedType;
    }
    // `s LIKE NULL` is UNKNOWN for every row, as `s = NULL` is: the bare word is the NULL literal, not the text 'NULL'.
    if (isNullLiteral(trimSpace(pat_part))) return unknown;
    const pattern = try stringValue(arena, file, col_name, trimSpace(pat_part), diag);
    if (fold) {
        // ILIKE folds ASCII letters; a pattern with any other character would need Unicode case mapping.
        const lowered = try arena.alloc(u8, pattern.len);
        for (pattern, lowered) |ch, *out| {
            if (ch >= 0x80) {
                Diag.setColumn(diag, metadata.unquoteIdent(col_name));
                return error.IlikePatternNotAscii;
            }
            out.* = std.ascii.toLower(ch);
        }
        return ast.Filter{ .like = .{ .col_idx = col_idx, .kind = .general, .operand = lowered, .negate = negate, .fold = true } };
    }
    const c = classifyLike(pattern);
    return ast.Filter{ .like = .{ .col_idx = col_idx, .kind = c.kind, .operand = c.operand, .negate = negate } };
}

/// Classify a LIKE pattern into a fast kind + its literal operand, or
/// `.general` (raw pattern) when `_` or interior `%` are present.
fn classifyLike(pat: []const u8) struct { kind: ast.LikeKind, operand: []const u8 } {
    const has_pct = std.mem.indexOfScalar(u8, pat, '%') != null;
    const has_us = std.mem.indexOfScalar(u8, pat, '_') != null;
    if (!has_pct and !has_us) return .{ .kind = .exact, .operand = pat };
    if (!has_us) {
        // prefix `abc%`: trailing % is the only %, doesn't lead with %.
        if (pat.len >= 1 and pat[pat.len - 1] == '%' and pat[0] != '%' and
            std.mem.indexOfScalar(u8, pat[0 .. pat.len - 1], '%') == null)
            return .{ .kind = .prefix, .operand = pat[0 .. pat.len - 1] };
        // suffix `%abc`: leading % is the only %.
        if (pat.len >= 1 and pat[0] == '%' and
            std.mem.indexOfScalar(u8, pat[1..], '%') == null)
            return .{ .kind = .suffix, .operand = pat[1..] };
        // contains `%abc%`: % at both ends, none between.
        if (pat.len >= 2 and pat[0] == '%' and pat[pat.len - 1] == '%' and
            std.mem.indexOfScalar(u8, pat[1 .. pat.len - 1], '%') == null)
            return .{ .kind = .contains, .operand = pat[1 .. pat.len - 1] };
    }
    return .{ .kind = .general, .operand = pat };
}

const InClause = struct { col_end: usize, vals_start: usize, negated: bool };

fn findInClause(expr: []const u8) Error!?InClause {
    if (try topLevelIndexOf(expr, " NOT IN ")) |i|
        return .{ .col_end = i, .vals_start = i + " NOT IN ".len, .negated = true };
    if (try topLevelIndexOf(expr, " IN ")) |i|
        return .{ .col_end = i, .vals_start = i + " IN ".len, .negated = false };
    return null;
}

fn parseInList(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    inc: InClause,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!FilterNode(bound) {
    const col_name = trimSpace(expr[0..inc.col_end]);
    const list = trimSpace(expr[inc.vals_start..]);
    if (col_name.len == 0 or list.len == 0) return error.BadOperator;
    // A parenthesized list, split at its outermost commas: a comma inside a quoted value is part of the value.
    const vals = (try groupBody(list)) orelse return error.BadOperator;

    const operand = if (bound) try resolveOperand(file, col_name, diag) else try parseOperandSyntax(col_name);
    const Item = if (bound) ast.Filter else syntax.Literal;
    var items: std.ArrayList(Item) = .empty;
    var null_member = false;
    var cur: Cursor = .{ .src = vals };
    var start: usize = 0;
    while (true) {
        const comma = try cur.find(",");
        const value = trimSpace(vals[start .. comma orelse vals.len]);
        if (value.len == 0) return error.BadValue;
        if (bound) {
            if (isNullLiteral(value)) null_member = true else {
                const op: ast.Operator = if (inc.negated) .NotEq else .Eq;
                try items.append(arena, try buildOperandComparison(arena, file, operand, op, value, diag));
            }
        } else try items.append(arena, .{ .flag = value });
        start = (comma orelse break) + 1;
    }
    if (bound) return bindIn(arena, operand.col_idx, inc.negated, items.items, null_member);
    return .{ .in_list = .{ .operand = operand, .values = items.items, .negate = inc.negated } };
}

fn isNullLiteral(v: []const u8) bool {
    return std.ascii.eqlIgnoreCase(v, "NULL");
}

/// `x op NULL`: UNKNOWN for every row, which neither it nor its negation passes.
pub const unknown: ast.Filter = .{ .or_filter = .{ .children = &.{}, .null_member = true } };

/// The literals of an IN list bound for one-pass evaluation; null when its leaves are of a type the set doesn't hold
/// (boolean) or one of them isn't a plain `=` (`!=` for NOT IN) or a constant, which then evaluate leaf by leaf.
pub fn bindIn(arena: std.mem.Allocator, col_idx: usize, negated: bool, leaves: []const ast.Filter, null_member: bool) Error!ast.Filter {
    // One node for the whole list, however long: OR of `= v` (AND of `!= v`), with its set bound beside the leaves.
    if (leaves.len == 1 and !null_member) return leaves[0];
    const c: ast.Composite = .{
        .children = leaves,
        .in_set = if (leaves.len > 1) try bindInSet(arena, col_idx, negated, leaves) else null,
        .null_member = null_member,
    };
    return if (negated) .{ .and_filter = c } else .{ .or_filter = c };
}

pub fn bindInSet(
    arena: std.mem.Allocator,
    col_idx: usize,
    negated: bool,
    leaves: []const ast.Filter,
) Error!?*const in_set.InSet {
    const want: ast.Operator = if (negated) .NotEq else .Eq;
    const probe: in_set.InSet.Probe = switch (leaves[0]) {
        inline .int32, .int64, .uint64, .float, .double, .string => |_, tag| blk: {
            const T = @FieldType(@FieldType(ast.Filter, @tagName(tag)), "value");
            var values: std.ArrayList(T) = .empty;
            for (leaves) |l| {
                if (std.meta.activeTag(l) != tag) return null;
                const leaf = @field(l, @tagName(tag));
                if (leaf.op == want) {
                    try values.append(arena, leaf.value);
                    continue;
                }
                // A literal no stored value can equal binds to a constant leaf: one that matches nothing adds no
                // member to IN, one that matches every present row adds none to NOT IN. Anything else stays leaves.
                const constant = constantLeaf(T, leaf) orelse return null;
                if (constant != negated) return null;
            }
            if (values.items.len == 0) return null;
            break :blk switch (tag) {
                .int32 => .{ .i32 = try .init(arena, values.items) },
                .int64 => .{ .i64 = try .init(arena, values.items) },
                .uint64 => .{ .u64 = try .init(arena, values.items) },
                .float => .{ .f32 = try .init(arena, values.items) },
                .double => .{ .f64 = try .init(arena, values.items) },
                .string => .{ .string = try .init(arena, values.items) },
                else => unreachable,
            };
        },
        else => return null,
    };
    const set = try arena.create(in_set.InSet);
    set.* = .{ .col_idx = col_idx, .negated = negated, .probe = probe };
    return set;
}

/// What the binder's constant leaves always answer for a present row: true for `exactLeaf`'s `<= maxInt`,
/// `buildUnsignedLeaf`'s `>= 0` and `floatLeaf`'s `>= -inf`, false for their negations; null for any other leaf.
fn constantLeaf(comptime T: type, leaf: ast.Leaf(T)) ?bool {
    switch (@typeInfo(T)) {
        .int => |info| if (info.signedness == .unsigned) {
            if (leaf.value != 0) return null;
            return switch (leaf.op) {
                .GtEq => true,
                .Lt => false,
                else => null,
            };
        } else {
            if (leaf.value != std.math.maxInt(T)) return null;
            return switch (leaf.op) {
                .LtEq => true,
                .Gt => false,
                else => null,
            };
        },
        .float => {
            if (leaf.value != -std.math.inf(T)) return null;
            return switch (leaf.op) {
                .GtEq => true,
                .Lt => false,
                else => null,
            };
        },
        else => return null,
    }
}

/// Negate a filter subtree: flip leaf operators, De Morgan on composites.
/// NULL handling matches zpq's "nulls don't pass" convention either way
/// (both `NOT (x > 5)` and `x <= 5` exclude null rows).
pub fn negateFilter(arena: std.mem.Allocator, f: ast.Filter) Error!ast.Filter {
    return switch (f) {
        // Negating keeps the value, so a stored literal stays one (`NOT x != 5` is `x = 5`).
        inline .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean => |l, tag| blk: {
            var out = l;
            out.op = l.op.negate();
            break :blk @unionInit(ast.Filter, @tagName(tag), out);
        },
        // NOT (x IS NULL) == x IS NOT NULL, and vice-versa.
        .null_check => |nc| .{ .null_check = .{ .col_idx = nc.col_idx, .is_not = !nc.is_not } },
        // NOT (x LIKE p) == x NOT LIKE p — flip the negate flag.
        .like => |m| .{ .like = .{ .col_idx = m.col_idx, .kind = m.kind, .operand = m.operand, .negate = !m.negate, .fold = m.fold } },
        // An anti join is not a negated lookup's rows (NULL keys): no binder negates one.
        .lookup => error.UnsupportedType,
        // NULL on either side keeps the row out both ways, as for a leaf.
        .expr => |e| .{ .expr = .{ .op = e.op.negate(), .left = e.left, .right = e.right } },
        .expr_like => |m| .{ .expr_like = .{ .expr = m.expr, .kind = m.kind, .operand = m.operand, .negate = !m.negate, .fold = m.fold } },
        .expr_in => |e| .{ .expr_in = try e.negate(arena) },
        .expr_null_check => |m| .{ .expr_null_check = .{ .expr = m.expr, .is_not = !m.is_not } },
        // De Morgan, a node at a time: the tree is at most a few levels deep (see `ast.Composite`).
        .and_filter, .or_filter => |c| blk: {
            const children = try arena.alloc(ast.Filter, c.children.len);
            for (c.children, children) |child, *n| n.* = try negateFilter(arena, child);
            const flipped: ast.Composite = .{
                .children = children,
                .in_set = if (c.in_set) |s| try s.negate(arena) else null,
                .null_member = c.null_member,
            };
            break :blk if (f == .and_filter) .{ .or_filter = flipped } else .{ .and_filter = flipped };
        },
    };
}

/// Parse `col BETWEEN x AND y` (the keyword at `between_at`, `kw_len` long) into the conjunction
/// `(col >= x AND col <= y)`. SQL semantics: BETWEEN is inclusive on both sides.
fn parseBetween(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    between_at: usize,
    kw_len: usize,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!FilterNode(bound) {
    const after_between = between_at + kw_len;
    const and_at = (try topLevelIndexOf(expr[after_between..], " AND ")) orelse return error.BadOperator;

    const col_name = trimSpace(expr[0..between_at]);
    const x_str = trimSpace(expr[after_between .. after_between + and_at]);
    const y_str = trimSpace(expr[after_between + and_at + " AND ".len ..]);
    if (col_name.len == 0 or x_str.len == 0 or y_str.len == 0) return error.BadOperator;

    if (!bound) return .{ .between = .{
        .operand = try parseOperandSyntax(col_name),
        .low = .{ .flag = x_str },
        .high = .{ .flag = y_str },
        .negate = false,
    } };
    const operand = try resolveOperand(file, col_name, diag);

    // Bounds bind exactly like `>=`/`<=` would. Binding on the bare physical type instead turned DECIMAL(FLBA)
    // bounds into byte-string leaves (silently wrong) and rejected DATE/TIMESTAMP literals. A NULL bound is the
    // UNKNOWN `x >= NULL` is, so `x NOT BETWEEN NULL AND 5` still keeps the rows past 5.
    return ast.join(arena, true, &.{
        if (isNullLiteral(x_str)) unknown else try buildOperandComparison(arena, file, operand, .GtEq, x_str, diag),
        if (isNullLiteral(y_str)) unknown else try buildOperandComparison(arena, file, operand, .LtEq, y_str, diag),
    });
}

fn parseComparisonLeaf(
    comptime bound: bool,
    arena: std.mem.Allocator,
    expr: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!FilterNode(bound) {
    const found = (try findComparison(expr)) orelse return bareBoolean(bound, arena, expr, file, diag);
    const op = found.op;
    const found_at = found.at;
    const found_len = found.len;

    const col_name = trimSpace(expr[0..found_at]);
    const val_str = trimSpace(expr[found_at + found_len ..]);
    if (col_name.len == 0 or val_str.len == 0) return error.BadOperator;
    if (!bound) return .{ .comparison = .{
        .operand = try parseOperandSyntax(col_name),
        .op = op,
        .value = .{ .flag = val_str },
    } };
    if (isNullLiteral(val_str)) {
        _ = try resolveOperand(file, col_name, diag);
        return unknown;
    }
    return buildOperandComparison(arena, file, try resolveOperand(file, col_name, diag), op, val_str, diag);
}

/// A comparison's column side: a column, or `make_date(c)` over an integer column. That is the DATE its integer
/// counts, the same number, so the leaf compares (and statistics prune) the stored days themselves.
pub const Operand = struct {
    col_idx: usize,
    elem: ?schema.SchemaElement = null,
    field: ?types.Field = null,
    make_date: bool,

    fn colName(self: *const Operand) []const u8 {
        if (self.field) |f| return f.name;
        return self.elem.?.name;
    }

    fn isUnsigned(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .int and !f.meaning.int.signed;
        return schema.isUnsignedInt(self.elem.?);
    }

    fn isInt96(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .int96;
        return self.elem.?.type == .INT96;
    }

    fn isInt128(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .int and f.meaning.int.bits > 64;
        return false;
    }

    fn isFloat32(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .float and f.meaning.float == .f32;
        return self.elem.?.type == .FLOAT;
    }

    fn isFloat16(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .float and f.meaning.float == .f16;
        return schema.isFloat16(self.elem.?);
    }

    fn isInterval(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .interval;
        return isIntervalColumn(&self.elem.?);
    }

    fn isUuid(self: *const Operand) bool {
        if (self.field) |f| return f.meaning == .uuid;
        const e = &self.elem.?;
        return e.logical_type != null and e.logical_type.? == .UUID and e.type == .FIXED_LEN_BYTE_ARRAY;
    }

    fn isString(self: *const Operand) bool {
        if (self.field) |f| return switch (f.meaning) {
            .text, .json, .binary => true,
            else => false,
        };
        return isStringColumn(&self.elem.?);
    }

    fn decimalKind(self: *const Operand) ?struct { precision: u8, scale: u8 } {
        if (self.field) |f| return switch (f.meaning) {
            .decimal => |d| .{ .precision = d.precision, .scale = @intCast(d.scale) },
            else => null,
        };
        const k = decimal_mod.kindFromSchema(&self.elem.?) orelse return null;
        return .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) };
    }

    fn temporal(self: *const Operand) ?TemporalKind {
        if (self.field) |f| return temporalKindOfMeaning(f.meaning);
        return temporalKind(&self.elem.?);
    }

    fn comparand(self: *const Operand) expr_ast.Comparand {
        if (self.make_date) return .date;
        if (self.field) |f| return expr_ast.Comparand.ofMeaning(f.meaning);
        return expr_ast.Comparand.ofElement(&self.elem.?);
    }

    fn columnClass(self: *const Operand) rules_mod.ColumnClass {
        if (self.make_date) return .temporal;
        if (self.field) |f| return columnClassOfMeaning(f.meaning);
        return columnClassOf(&self.elem.?, false);
    }

    fn roundsAsDouble(self: *const Operand, number: f64) bool {
        if (self.field) |f| return switch (f.meaning) {
            .decimal => |d| blk: {
                const units = @abs(number) * std.math.pow(f64, 10, @floatFromInt(d.scale));
                break :blk d.precision > 15 and units >= 1e15;
            },
            .boolean => true,
            .int => std.math.isFinite(number) and @abs(number) >= 9007199254740992.0,
            else => false,
        };
        return roundsAsDoubleElem(&self.elem.?, number);
    }

    fn primitiveType(self: *const Operand) ?schema.Type {
        if (self.field) |f| return switch (f.meaning) {
            .boolean => .BOOLEAN,
            .int => |i| if (i.bits <= 32) .INT32 else .INT64,
            .float => |fl| switch (fl) {
                .f32 => .FLOAT,
                .f16, .f64 => .DOUBLE,
            },
            .text, .json => .BYTE_ARRAY,
            .binary => |b| if (b.fixed_len != null) .FIXED_LEN_BYTE_ARRAY else .BYTE_ARRAY,
            .null_only => .INT32,
            else => null,
        };
        return self.elem.?.type;
    }
};

fn temporalKindOfMeaning(m: types.Meaning) ?TemporalKind {
    return switch (m) {
        .date => .{ .literal = .date_time, .ns_per_tick = ns_per_day, .lane = .int32 },
        .int96 => .{ .literal = .date_time, .ns_per_tick = 1, .lane = .int64 },
        .timestamp => |t| .{
            .literal = .date_time,
            .ns_per_tick = switch (t.unit) {
                .millis => 1_000_000,
                .micros => 1_000,
                .nanos => 1,
            },
            .lane = .int64,
        },
        .time => |t| .{
            .literal = .time_of_day,
            .ns_per_tick = switch (t.unit) {
                .millis => 1_000_000,
                .micros => 1_000,
                .nanos => 1,
            },
            .lane = if (t.unit == .millis) .int32 else .int64,
        },
        else => null,
    };
}

fn columnClassOfMeaning(m: types.Meaning) rules_mod.ColumnClass {
    return switch (m) {
        .interval => .interval,
        .decimal => .decimal,
        .float => |f| switch (f) {
            .f16 => .float16,
            .f32 => .float32,
            .f64 => .float64,
        },
        .uuid => .uuid,
        .date, .time, .timestamp, .int96 => .temporal,
        .int, .null_only => .integer,
        .boolean => .boolean,
        .text, .json, .binary => .varchar,
    };
}

fn integerDaysOfMeaning(m: types.Meaning) bool {
    return switch (m) {
        .int => |i| if (i.signed) i.bits <= 32 else i.bits <= 16,
        else => false,
    };
}

pub fn resolveOperand(file: *const schema.FileMetaData, text: []const u8, diag: ?*Diag) Error!Operand {
    const operand = try parseOperandSyntax(text);
    return bindOperand(file, operand.column, operand.make_date, diag);
}

/// Bind a structured column operand through the same repeated/type guards as fragment predicates.
pub fn bindOperand(file: *const schema.FileMetaData, name: []const u8, make_date: bool, diag: ?*Diag) Error!Operand {
    const r = SingleTableResolver.init(file);
    return bindOperandWith(r.resolver(), name, make_date, diag);
}

fn bindOperandWith(resolver: Resolver, name: []const u8, make_date: bool, diag: ?*Diag) Error!Operand {
    const resolved = try resolveColWith(resolver, name, diag);
    if (make_date) {
        const ok = if (resolved.field) |f| integerDaysOfMeaning(f.meaning) else integerDays(&resolved.elem.?);
        if (!ok) {
            Diag.setColumn(diag, metadata.unquoteIdent(name));
            return error.UnsupportedType;
        }
    }
    return .{ .col_idx = resolved.slot, .elem = resolved.elem, .field = resolved.field, .make_date = make_date };
}

/// An INT32 column DuckDB's `make_date(INTEGER)` takes: plain, or an integer annotation it casts to INTEGER (signed
/// up to 32 bits, unsigned up to 16), never a DATE, TIME or DECIMAL.
pub fn integerDays(elem: *const schema.SchemaElement) bool {
    if (elem.type != .INT32) return false;
    const lt = elem.effectiveLogicalType() orelse return true;
    return lt == .INTEGER and lt.INTEGER.bitWidth <= @as(i8, if (lt.INTEGER.isSigned) 32 else 16);
}

/// A literal the SQL front end typed (`DATE '1998-09-02'`, `TIMESTAMP '1998-09-02 10:00:00'`, `DECIMAL '0.06'`): the
/// kind and the text between its quotes, already canonical (microsecond timestamps, decimals at their scale).
pub const TypedLiteral = struct { kind: enum { date, timestamp, decimal }, text: []const u8 };

pub fn typedLiteral(val_str: []const u8) ?TypedLiteral {
    inline for (.{ .{ "DATE ", .date }, .{ "TIMESTAMP ", .timestamp }, .{ "DECIMAL ", .decimal } }) |t| {
        if (val_str.len > t[0].len + 1 and std.mem.startsWith(u8, val_str, t[0]) and val_str[t[0].len] == '\'' and
            val_str[val_str.len - 1] == '\'')
            return .{ .kind = t[1], .text = val_str[t[0].len + 1 .. val_str.len - 1] };
    }
    return null;
}

/// A typed literal compares in its own type, as DuckDB casts the narrower side up: a DATE column against a TIMESTAMP
/// keeps the time of day (the untyped string would drop it), a DATE literal against a TIMESTAMP column is midnight.
/// Against a column of no such kind (text, a boolean, a number for a date) there is no cast to make, so it refuses.
fn buildTypedLiteralComparisonWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    operand: Operand,
    op: ast.Operator,
    t: TypedLiteral,
    diag: ?*Diag,
) Error!ast.Filter {
    const col_name = operand.colName();
    const refuse = struct {
        fn go(d: ?*Diag, name: []const u8) Error {
            Diag.setColumn(d, name);
            return error.TypedLiteralColumn;
        }
    }.go;
    if (operand.make_date) {
        if (t.kind == .decimal) return refuse(diag, col_name);
        const lit = try parseDateTimeNs(t.text);
        const lane: Lane = if (operand.isUnsigned()) .uint64 else .int32;
        const inexact = lit.sub_ns or @mod(lit.ns, ns_per_day) != 0;
        return markStored(bindExact(operand.col_idx, op, lane, @divFloor(lit.ns, ns_per_day), inexact));
    }
    if (t.kind == .decimal) {
        const numeric = operand.decimalKind() != null or operand.isFloat16() or operand.isInt128() or
            (operand.temporal() == null and switch (operand.primitiveType() orelse .BYTE_ARRAY) {
                .INT32, .INT64, .FLOAT, .DOUBLE => true,
                else => false,
            });
        if (!numeric) return refuse(diag, col_name);
        // `n < CAST(24.0 AS DECIMAL(5,1))`: a whole number written with a scale is that integer for an integer column.
        const whole = if (operand.decimalKind() == null and std.mem.indexOfScalar(u8, t.text, '.') != null)
            wholeNumberText(t.text)
        else
            t.text;
        return buildTypedComparisonWith(arena, resolver, operand, op, whole, diag);
    }
    const tk = operand.temporal() orelse return refuse(diag, col_name);
    if (tk.literal != .date_time) return refuse(diag, col_name);
    if (operand.isInt96()) return .{ .decimal = try int96Leaf(operand.col_idx, op, t.text) };
    const lit = try parseDateTimeNs(t.text);
    if (!convertsToColumn(lit.ns, t.kind == .date, tk.ns_per_tick)) {
        Diag.setColumn(diag, col_name);
        return error.TemporalOutOfRange;
    }
    const inexact = lit.sub_ns or @mod(lit.ns, tk.ns_per_tick) != 0;
    return markStored(bindExact(operand.col_idx, op, tk.lane, @divFloor(lit.ns, tk.ns_per_tick), inexact));
}

/// Whether a typed literal (`ns` since the epoch) converts to a timestamp column's type, which DuckDB does before it
/// compares: a DATE to TIMESTAMP (microseconds in an i64) and either to TIMESTAMP_NS (nanoseconds in one). A TIMESTAMP
/// literal's own range was checked where it was folded, and a DATE column compares dates as they are.
fn convertsToColumn(ns: i128, date_literal: bool, ns_per_tick: i128) bool {
    if (ns_per_tick == ns_per_day) return true;
    const limit: i128 = std.math.maxInt(i64);
    if (ns_per_tick == 1 and (ns <= -limit or ns >= limit)) return false;
    const us = @divFloor(ns, 1000);
    return !date_literal or (us > -limit and us < limit);
}

/// `24.00` as `24`, `-7.0` as `-7`; a value with a nonzero fraction, or no point, is returned as it is.
fn wholeNumberText(text: []const u8) []const u8 {
    const dot = std.mem.indexOfScalar(u8, text, '.') orelse return text;
    for (text[dot + 1 ..]) |ch| if (ch != '0') return text;
    return text[0..dot];
}

pub fn buildOperandComparison(
    arena: std.mem.Allocator,
    file: *const schema.FileMetaData,
    operand: Operand,
    op: ast.Operator,
    val_str: []const u8,
    diag: ?*Diag,
) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return buildOperandComparisonWith(arena, r.resolver(), operand, op, val_str, diag);
}

fn buildOperandComparisonWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    operand: Operand,
    op: ast.Operator,
    val_str: []const u8,
    diag: ?*Diag,
) Error!ast.Filter {
    if (typedLiteral(val_str)) |t| return buildTypedLiteralComparisonWith(arena, resolver, operand, op, t, diag);
    if (!operand.make_date)
        return buildTypedComparisonWith(arena, resolver, operand, op, val_str, diag);
    // DuckDB casts the literal to the DATE's type, so a time of day is dropped, not compared: `make_date(x) =
    // '2013-07-01 12:00'` holds on that day.
    const lit = try parseDateTimeNs(stripStringQuotes(val_str));
    const lane: Lane = if (operand.isUnsigned()) .uint64 else .int32;
    return markStored(bindExact(operand.col_idx, op, lane, @divFloor(lit.ns, ns_per_day), false));
}

/// Bind a resolved BOOLEAN column predicate (`syntax.Predicate.boolean`) without re-parsing its name as a literal.
fn bindBooleanColumnWith(
    arena: std.mem.Allocator,
    name: []const u8,
    resolver: Resolver,
    diag: ?*Diag,
) Error!ast.Filter {
    const resolved = try resolveColWith(resolver, name, diag);
    const is_bool = if (resolved.field) |f| f.meaning == .boolean else resolved.elem.?.type == .BOOLEAN;
    if (!is_bool) {
        const type_name = if (resolved.field) |f|
            @tagName(f.meaning)
        else if (isIntervalColumn(&resolved.elem.?))
            "INTERVAL"
        else
            @tagName(resolved.elem.?.type orelse .BOOLEAN);
        Diag.set(diag, metadata.unquoteIdent(name), .{ .bare_non_boolean = .{ .type_name = type_name } });
        return error.BadOperator;
    }
    const operand: Operand = .{ .col_idx = resolved.slot, .elem = resolved.elem, .field = resolved.field, .make_date = false };
    return buildTypedComparisonWith(arena, resolver, operand, .Eq, "true", diag);
}

fn bindBooleanColumn(
    arena: std.mem.Allocator,
    name: []const u8,
    file: *const schema.FileMetaData,
    diag: ?*Diag,
) Error!ast.Filter {
    const r = SingleTableResolver.init(file);
    return bindBooleanColumnWith(arena, name, r.resolver(), diag);
}

/// A raw `--filter` leaf with no comparison operator (`b`, `"b"`, `t.b`, `true`, `false`): recognize bare boolean
/// literals by spelling here only, never on already-resolved SQL column names (`bindBooleanColumn`).
fn bareBoolean(comptime bound: bool, arena: std.mem.Allocator, expr: []const u8, file: *const schema.FileMetaData, diag: ?*Diag) Error!FilterNode(bound) {
    if (expr.len == 0) return error.BadOperator;
    const lone = if (expr[0] == '"')
        try skipQuoted(expr, 0) == expr.len
    else for (expr) |c| {
        if (!isWordByte(c) and c != '.') break false;
    } else true;
    if (!lone or isNullLiteral(expr)) return error.BadOperator;
    if (std.ascii.eqlIgnoreCase(expr, "true") or std.ascii.eqlIgnoreCase(expr, "false")) {
        const op: ast.Operator = if (std.ascii.eqlIgnoreCase(expr, "true")) .Eq else .NotEq;
        const one: syntax.Expr = .{ .number = .{ .token = "1", .floating = false } };
        if (!bound) {
            const sides = try arena.alloc(syntax.Expr, 2);
            sides[0] = one;
            sides[1] = one;
            return .{ .expr_compare = .{ .left = &sides[0], .op = op, .right = &sides[1] } };
        }
        return bindExprCompare(arena, one, op, one, file, diag, 0);
    }
    if (!bound) return .{ .boolean = expr };
    return bindBooleanColumn(arena, expr, file, diag);
}

const Comparison = struct { op: ast.Operator, at: usize, len: usize };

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
                const two: ?ast.Operator = switch (c) {
                    '!' => if (next == '=') .NotEq else null,
                    '<' => if (next == '=') .LtEq else if (next == '>') .NotEq else null,
                    '>' => if (next == '=') .GtEq else null,
                    else => null,
                };
                if (two) |op| return .{ .op = op, .at = i, .len = 2 };
                const one: ?ast.Operator = switch (c) {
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

/// Build a single typed comparison leaf, honoring DECIMAL columns (the
/// exact unscaled lane) and DATE/TIMESTAMP columns (SQL-style literals
/// → stored epoch ints). Shared by the comparison path and the IN-list
/// expansion so both get identical type handling.
fn buildTypedComparisonWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    operand: Operand,
    op: ast.Operator,
    val_str: []const u8,
    diag: ?*Diag,
) Error!ast.Filter {
    const col_idx = operand.col_idx;
    // Every leaf that compares a stored value is marked `stored` here and nowhere else, so what membership pruning
    // hashes (filter/membership.zig) can never drift from what evaluation compares.
    // Exact epoch nanoseconds (`decimal.exactKind`), so a literal before 1677 or after 2262 compares as written.
    if (operand.isInt96()) return .{ .decimal = try int96Leaf(col_idx, op, val_str) };
    if (operand.isInt128()) return .{ .decimal = try integerLeaf(i128, col_idx, op, val_str) };
    if (operand.decimalKind()) |k| {
        // Compared on the unscaled integers: through f64, values past 2^53 matched their neighbours.
        const lit = try scaledLiteral(val_str, k.scale);
        return .{ .decimal = ast.exactLeaf(i128, col_idx, op, lit.floor, lit.inexact) };
    }
    if (operand.isUnsigned()) return markStored(try buildUnsignedLeaf(col_idx, op, val_str));
    if (operand.temporal()) |tk| {
        const leaf = try buildTemporalLeaf(col_idx, op, val_str, tk);
        // INT96 decodes to nanoseconds; every other temporal lane holds the stored ticks.
        return if (operand.isInt96()) leaf else markStored(leaf);
    }
    // FLOAT16 decodes into the f64 lane; leave `stored` unset so membership pruning never hashes f64 bytes against FLBA(2).
    if (operand.isFloat16()) return buildLeafFilter(col_idx, op, val_str, .DOUBLE);
    // INTERVAL values are 12-byte (months, days, millis) tuples; raw-byte comparisons disagree with SQL.
    if (operand.isInterval()) return refuseIntervalCompare(diag, operand.colName());
    // A UUID is stored as its 16 bytes; the literal is its text. Compared as text, it never matched.
    if (operand.isUuid()) {
        const bytes = try arena.create([16]u8);
        bytes.* = parseUuid(stripStringQuotes(val_str)) orelse return error.BadValue;
        return markStored(.{ .string = .{ .col_idx = col_idx, .op = op, .value = bytes } });
    }
    const ptype = operand.primitiveType() orelse return error.UnsupportedType;
    if (ptype == .BYTE_ARRAY or ptype == .FIXED_LEN_BYTE_ARRAY) {
        const value = try stringValueWith(arena, resolver, operand.colName(), val_str, diag);
        return markStored(.{ .string = .{ .col_idx = col_idx, .op = op, .value = value } });
    }
    return markStored(try buildLeafFilter(col_idx, op, val_str, ptype));
}

/// The 16 bytes of a UUID written as 32 hex digits, either bare or hyphenated 8-4-4-4-12.
fn parseUuid(text: []const u8) ?[16]u8 {
    var hex: [32]u8 = undefined;
    switch (text.len) {
        32 => @memcpy(&hex, text),
        36 => {
            var n: usize = 0;
            for (text, 0..) |c, i| {
                const dash = i == 8 or i == 13 or i == 18 or i == 23;
                if (dash != (c == '-')) return null;
                if (dash) continue;
                hex[n] = c;
                n += 1;
            }
        },
        else => return null,
    }
    var out: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&out, &hex) catch return null;
    return out;
}

fn markStored(f: ast.Filter) ast.Filter {
    var out = f;
    switch (out) {
        inline .int32, .int64, .uint64, .float, .double, .string, .boolean => |*l| l.stored = true,
        else => {},
    }
    return out;
}

/// Unsigned columns compare as u64. They hold only 0..2^64-1, so a literal outside that range has a constant answer
/// for every non-null row (`u > -1` holds, `u = -1` never does); fold it into a leaf that is always true (`>= 0`) or
/// always false (`< 0`) so evaluation and pruning need no out-of-range case.
fn buildUnsignedLeaf(col_idx: usize, op: ast.Operator, val_str: []const u8) Error!ast.Filter {
    const lit = try integerLiteral(val_str, true);
    // A fraction lies between two integers, so no value equals it, and `>` / `<=` the integer below it say the rest.
    if (lit.inexact and (op == .Eq or op == .NotEq))
        return .{ .uint64 = .{ .col_idx = col_idx, .op = if (op == .NotEq) .GtEq else .Lt, .value = 0 } };
    const o: ast.Operator = if (!lit.inexact) op else switch (op) {
        .Gt, .GtEq => .Gt,
        else => .LtEq,
    };
    const v = lit.floor;
    if (std.math.cast(u64, v)) |in_range| return .{ .uint64 = .{ .col_idx = col_idx, .op = o, .value = in_range } };
    const below = v < 0;
    const holds = switch (o) {
        .Eq => false,
        .NotEq => true,
        .Lt, .LtEq => !below,
        .Gt, .GtEq => below,
    };
    return .{ .uint64 = .{ .col_idx = col_idx, .op = if (holds) .GtEq else .Lt, .value = 0 } };
}

/// An integer column's literal: whole digits or a decimal fraction, read exactly (`scaledLiteral`, which reads `1_000`
/// as `parseInt` did). An exponent makes a DOUBLE, and DuckDB compares the column as one: an INT32 converts exactly, and
/// so does a wider column up to 2^53, so the literal read as the double it is (its floor and whether a fraction fell)
/// answers alike. Past 2^53 a wide column's conversion rounds, which an exact comparison does not do: refused.
fn integerLiteral(text: []const u8, wide: bool) Error!ScaledLiteral {
    if (std.mem.indexOfAny(u8, text, "eE") == null) return scaledLiteral(text, 0);
    const d = std.fmt.parseFloat(f64, text) catch return error.BadValue;
    // A literal past the double range is infinity, as DuckDB reads `1e400`: every value is below it (or above `-1e400`),
    // whatever the column's width, as past 10^40 below.
    if (!std.math.isFinite(d)) return .{ .floor = if (d < 0) -pow10Wide(40) else pow10Wide(40), .inexact = false };
    if (wide and @abs(d) >= 9007199254740992.0) return error.BadValue;
    const fl = @floor(d);
    // As `scaledLiteral` has a magnitude no DECIMAL holds (and a float converts to an i128 where it is one).
    if (@abs(fl) >= 1e38) return .{ .floor = if (fl < 0) -pow10Wide(40) else pow10Wide(40), .inexact = false };
    const whole: i128 = @intFromFloat(fl);
    return .{ .floor = whole, .inexact = fl != d };
}

/// A comparison of an integer column of type `T` with a literal that is exact or has a fraction, or lies past `T`'s
/// range: the integer comparison with the same answer for every stored value (`ast.exactLeaf`), as DuckDB compares the
/// column with the DECIMAL the literal is.
fn integerLeaf(comptime T: type, col_idx: usize, op: ast.Operator, val_str: []const u8) Error!ast.Leaf(T) {
    const lit = try integerLiteral(val_str, @bitSizeOf(T) > 32);
    return ast.exactLeaf(T, col_idx, op, lit.floor, lit.inexact);
}

/// A column whose INT32/INT64(/INT96) storage carries a temporal logical type. `ns_per_tick` is the stored unit
/// (a whole day for DATE); `lane` is the leaf type its values decode to.
const TemporalKind = struct {
    literal: enum { date_time, time_of_day },
    ns_per_tick: i128,
    lane: Lane,
};
/// `.uint64` is the lane an unsigned column's leaves compare in (`buildUnsignedLeaf`).
const Lane = enum { int32, int64, uint64 };

const ns_per_s: i128 = 1_000_000_000;
const ns_per_day: i128 = 86_400 * ns_per_s;

fn unitNs(unit: schema.TimeUnit) i128 {
    return switch (unit) {
        .MILLIS => 1_000_000,
        .MICROS => 1_000,
        .NANOS => 1,
    };
}

fn temporalKind(elem: *const schema.SchemaElement) ?TemporalKind {
    const date: TemporalKind = .{ .literal = .date_time, .ns_per_tick = ns_per_day, .lane = .int32 };
    // INT96 is a legacy Spark/Impala timestamp — the consumer decodes it to
    // i64 epoch-nanoseconds, so filter literals parse as nanos regardless of
    // any (usually absent) logical type.
    if (elem.type == .INT96) return .{ .literal = .date_time, .ns_per_tick = 1, .lane = .int64 };
    if (elem.logical_type) |lt| switch (lt) {
        .DATE => return date,
        .TIMESTAMP => |ts| return .{ .literal = .date_time, .ns_per_tick = unitNs(ts.unit), .lane = .int64 },
        .TIME => |t| return .{
            .literal = .time_of_day,
            .ns_per_tick = unitNs(t.unit),
            .lane = if (elem.type == .INT32) .int32 else .int64,
        },
        else => {},
    };
    if (elem.converted_type) |ct| switch (ct) {
        .DATE => return date,
        .TIMESTAMP_MILLIS => return .{ .literal = .date_time, .ns_per_tick = 1_000_000, .lane = .int64 },
        .TIMESTAMP_MICROS => return .{ .literal = .date_time, .ns_per_tick = 1_000, .lane = .int64 },
        .TIME_MILLIS => return .{ .literal = .time_of_day, .ns_per_tick = 1_000_000, .lane = .int32 },
        .TIME_MICROS => return .{ .literal = .time_of_day, .ns_per_tick = 1_000, .lane = .int64 },
        else => {},
    };
    return null;
}

fn buildTemporalLeaf(col_idx: usize, op: ast.Operator, val_str_raw: []const u8, tk: TemporalKind) Error!ast.Filter {
    const val_str = stripStringQuotes(val_str_raw);
    // Bare integer = raw ticks in the column's unit (back-compat).
    if (std.fmt.parseInt(i64, val_str, 10)) |ticks| {
        return bindExact(col_idx, op, tk.lane, ticks, false);
    } else |_| {}
    const lit = switch (tk.literal) {
        .date_time => try parseDateTimeNs(val_str),
        .time_of_day => try parseTimeOfDayNs(val_str),
    };
    // A DATE takes the literal as a DATE, as DuckDB casts an untyped string to the column's type: its time of day is
    // dropped, not compared (`d = '2024-01-01 12:00:00'` holds on that day), as for `make_date`.
    if (tk.ns_per_tick == ns_per_day) return bindExact(col_idx, op, tk.lane, @divFloor(lit.ns, ns_per_day), false);
    const inexact = lit.sub_ns or @mod(lit.ns, tk.ns_per_tick) != 0;
    return bindExact(col_idx, op, tk.lane, @divFloor(lit.ns, tk.ns_per_tick), inexact);
}

/// An INT96 leaf: a bare integer is nanoseconds since the epoch, as the column reads; anything else a date-time.
fn int96Leaf(col_idx: usize, op: ast.Operator, val_str_raw: []const u8) Error!ast.Leaf(i128) {
    const val_str = stripStringQuotes(val_str_raw);
    if (std.fmt.parseInt(i128, val_str, 10)) |ns| return ast.exactLeaf(i128, col_idx, op, ns, false) else |_| {}
    const lit = try parseDateTimeNs(val_str);
    return ast.exactLeaf(i128, col_idx, op, lit.ns, lit.sub_ns);
}

fn bindExact(col_idx: usize, op: ast.Operator, lane: Lane, floor: i128, inexact: bool) ast.Filter {
    return switch (lane) {
        .int32 => .{ .int32 = ast.exactLeaf(i32, col_idx, op, floor, inexact) },
        .int64 => .{ .int64 = ast.exactLeaf(i64, col_idx, op, floor, inexact) },
        .uint64 => .{ .uint64 = ast.exactLeaf(u64, col_idx, op, floor, inexact) },
    };
}

const ScaledLiteral = struct { floor: i256, inexact: bool };

/// A decimal literal (`-12.50`, `7`, `1.5e3`) times 10^`scale`: its floor and whether that dropped a fraction. A
/// magnitude no DECIMAL holds (past 10^40) stands as ±10^40, which compares with every stored value as it would.
fn scaledLiteral(text: []const u8, scale: i32) Error!ScaledLiteral {
    var s = text;
    const neg = s.len > 0 and s[0] == '-';
    if (s.len > 0 and (s[0] == '-' or s[0] == '+')) s = s[1..];
    var exp: i64 = 0;
    if (std.mem.indexOfAny(u8, s, "eE")) |e| {
        exp = std.fmt.parseInt(i32, s[e + 1 ..], 10) catch return error.BadValue;
        s = s[0..e];
    }
    const dot = std.mem.indexOfScalar(u8, s, '.');
    const int_part = if (dot) |d| s[0..d] else s;
    const frac_part = if (dot) |d| s[d + 1 ..] else "";
    if (digitsEnd(int_part, 0) != int_part.len or digitsEnd(frac_part, 0) != frac_part.len) return error.BadValue;
    var mant: i256 = 0;
    var digits: i64 = 0;
    var any_digit = false;
    var frac_digits: i64 = 0;
    for ([_][]const u8{ int_part, frac_part }, 0..) |part, pi| for (part) |c| {
        // A `_` between digits separates them, as the integer and float lanes read it; `digitsEnd` says where one may be.
        if (c == '_') continue;
        if (c < '0' or c > '9') return error.BadValue;
        any_digit = true;
        frac_digits += @intCast(pi);
        if (mant == 0 and c == '0') continue;
        digits += 1;
        if (digits > 76) return error.BadValue;
        mant = mant * 10 + (c - '0');
    };
    if (!any_digit) return error.BadValue;
    if (mant == 0) return .{ .floor = 0, .inexact = false };
    const shift = exp + scale - frac_digits;
    const huge = pow10Wide(40);
    var q: i256 = undefined;
    var r: i256 = 0;
    if (shift >= 0) {
        q = if (digits + shift > 40) huge else mant * pow10Wide(@intCast(shift));
    } else if (-shift > digits) {
        q = 0;
        r = mant;
    } else {
        const p = pow10Wide(@intCast(-shift));
        q = @divTrunc(mant, p);
        r = @rem(mant, p);
    }
    return .{ .floor = if (neg) -q - @intFromBool(r != 0) else q, .inexact = r != 0 };
}

fn pow10Wide(n: u32) i256 {
    var p: i256 = 1;
    for (0..n) |_| p *= 10;
    return p;
}

/// A literal as whole nanoseconds; `sub_ns` means a nonzero fraction digit past the ninth put it strictly between
/// `ns` and `ns + 1`.
pub const ExactNs = struct { ns: i128, sub_ns: bool };

/// Days since 1970-01-01 for a proleptic-Gregorian (y, m, d). Howard
/// Hinnant's days_from_civil — std has no civil-date conversion, and we
/// need bit-exact epoch days to match DuckDB/Spark-written DATE columns.
pub fn daysFromCivil(y_in: i64, m: i64, d: i64) i64 {
    const y = y_in - @as(i64, @intFromBool(m <= 2));
    const era = @divFloor(if (y >= 0) y else y - 399, 400);
    const yoe = y - era * 400; // [0, 399]
    const mp = @mod(m + 9, 12); // Mar=0 .. Feb=11
    const doy = @divTrunc(153 * mp + 2, 5) + d - 1; // [0, 365]
    const doe = yoe * 365 + @divTrunc(yoe, 4) - @divTrunc(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

/// Unsigned decimal of 1..`max_len` digits. Stricter than parseInt: no sign, no `_`, and the length cap keeps
/// every later product far from overflow.
fn parseDigits(s: []const u8, max_len: usize) Error!i64 {
    if (s.len == 0 or s.len > max_len) return error.BadValue;
    var v: i64 = 0;
    for (s) |c| {
        if (c < '0' or c > '9') return error.BadValue;
        v = v * 10 + (c - '0');
    }
    return v;
}

fn parseDateDays(s: []const u8) Error!i64 {
    var it = std.mem.splitScalar(u8, s, '-');
    const y = try parseDigits(it.next() orelse return error.BadValue, 6);
    const mo = try parseDigits(it.next() orelse return error.BadValue, 2);
    const d = try parseDigits(it.next() orelse return error.BadValue, 2);
    if (it.next() != null) return error.BadValue; // trailing junk
    if (mo < 1 or mo > 12 or d < 1) return error.BadValue;
    const leap = @mod(y, 4) == 0 and (@mod(y, 100) != 0 or @mod(y, 400) == 0);
    const month_days = [12]i64{ 31, if (leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    if (d > month_days[@intCast(mo - 1)]) return error.BadValue;
    return daysFromCivil(y, mo, d);
}

/// `YYYY-MM-DD[( |T)HH:MM:SS[.fraction]]` → nanoseconds since the epoch; no time part means midnight.
pub fn parseDateTimeNs(s: []const u8) Error!ExactNs {
    const sep = std.mem.indexOfAny(u8, s, " T");
    const days = try parseDateDays(if (sep) |i| s[0..i] else s);
    const tod: ExactNs = if (sep) |i| try parseTimeOfDayNs(s[i + 1 ..]) else .{ .ns = 0, .sub_ns = false };
    return .{ .ns = days * ns_per_day + tod.ns, .sub_ns = tod.sub_ns };
}

/// `HH:MM:SS[.fraction]` → nanoseconds since midnight. Fraction digits past nanoseconds are kept as `sub_ns` rather
/// than dropped: truncating them is what moved literals across stored values.
fn parseTimeOfDayNs(s: []const u8) Error!ExactNs {
    const dot = std.mem.indexOfScalar(u8, s, '.');
    var it = std.mem.splitScalar(u8, if (dot) |d| s[0..d] else s, ':');
    const hh = try parseDigits(it.next() orelse return error.BadValue, 2);
    const mm = try parseDigits(it.next() orelse return error.BadValue, 2);
    const ss = try parseDigits(it.next() orelse return error.BadValue, 2);
    if (it.next() != null or hh > 23 or mm > 59 or ss > 59) return error.BadValue;
    var frac_ns: i64 = 0;
    var sub_ns = false;
    if (dot) |d| {
        const fr = s[d + 1 ..];
        if (fr.len == 0) return error.BadValue;
        for (fr, 0..) |c, i| {
            if (c < '0' or c > '9') return error.BadValue;
            if (i < 9) frac_ns = frac_ns * 10 + (c - '0') else if (c != '0') sub_ns = true;
        }
        for (@min(fr.len, 9)..9) |_| frac_ns *= 10;
    }
    return .{ .ns = ((hh * 60 + mm) * 60 + ss) * ns_per_s + frac_ns, .sub_ns = sub_ns };
}

fn buildLeafFilter(col_idx: usize, op: ast.Operator, val_str: []const u8, parquet_type: schema.Type) Error!ast.Filter {
    return switch (parquet_type) {
        .INT32 => .{ .int32 = try integerLeaf(i32, col_idx, op, val_str) },
        .INT64 => .{ .int64 = try integerLeaf(i64, col_idx, op, val_str) },
        .FLOAT => .{ .float = try floatLeaf(col_idx, op, val_str, false) },
        .DOUBLE => .{ .double = .{
            .col_idx = col_idx,
            .op = op,
            .value = std.fmt.parseFloat(f64, val_str) catch return error.BadValue,
        } },
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => .{ .string = .{
            .col_idx = col_idx,
            .op = op,
            .value = stripStringQuotes(val_str),
        } },
        .BOOLEAN => .{
            .boolean = .{
                .col_idx = col_idx,
                .op = op,
                // Any letter case: SQL prints the literal as TRUE.
                .value = if (std.ascii.eqlIgnoreCase(val_str, "true") or std.mem.eql(u8, val_str, "1"))
                    true
                else if (std.ascii.eqlIgnoreCase(val_str, "false") or std.mem.eql(u8, val_str, "0"))
                    false
                else
                    return error.BadValue,
            },
        },
        .INT96 => return error.UnsupportedType,
    };
}

/// Whether SQL reads a number as a DOUBLE: one with an exponent, or with a point and more digits than a DECIMAL has.
/// Any other is an integer or DECIMAL. Digits alone past an integer's range are a DOUBLE too, which no column type can
/// tell from the exact number: it is past them all.
pub fn isDoubleNumber(text: []const u8) bool {
    var digits: usize = 0;
    var point = false;
    for (text) |ch| switch (ch) {
        '0'...'9' => digits += 1,
        '.' => point = true,
        'e', 'E' => return digits > 0,
        '+', '-', '_' => {},
        else => return false,
    };
    return point and digits > 38;
}

/// The leaf of a FLOAT column against a number, which compares as the FLOAT it rounds to. A SQL DOUBLE (`double`)
/// compares as it is, so one that no FLOAT equals lies strictly between two neighbours, and each comparison with it is
/// one with a neighbour: `f < v` is `f <= below`, `f > v` is `f >= above`, `=` matches nothing (`f < -inf`) and `!=`
/// every present row (`f >= -inf`). So does a number past FLOAT's range, which rounding would make an infinity. Each
/// negates into its complement, so NOT stays exact.
fn floatLeaf(col_idx: usize, op: ast.Operator, val_str: []const u8, double: bool) Error!ast.Leaf(f32) {
    const rounded = std.fmt.parseFloat(f32, val_str) catch return error.BadValue;
    const wide = std.fmt.parseFloat(f64, val_str) catch return error.BadValue;
    const inf = std.math.inf(f32);
    const past = std.math.isInf(rounded) and !std.math.isInf(wide);
    if (rounded == wide or std.math.isNan(wide) or !(past or double))
        return .{ .col_idx = col_idx, .op = op, .value = rounded };
    const below = if (rounded < wide) rounded else std.math.nextAfter(f32, rounded, -inf);
    return switch (op) {
        .Eq => .{ .col_idx = col_idx, .op = .Lt, .value = -inf },
        .NotEq => .{ .col_idx = col_idx, .op = .GtEq, .value = -inf },
        .Lt, .LtEq => .{ .col_idx = col_idx, .op = .LtEq, .value = below },
        .Gt, .GtEq => .{ .col_idx = col_idx, .op = .GtEq, .value = std.math.nextAfter(f32, below, inf) },
    };
}

/// Strip one matching pair of surrounding quotes from a string literal so
/// the SQL-style `name = 'row42'` compares against `row42`, not `'row42'`.
/// Bare/unquoted literals pass through unchanged (back-compat with the
/// original syntax). Without this, quoted string filters silently matched
/// nothing — found by the duckdb cross-impl smoke, 2026-06-13.
/// A string literal's value: `stripStringQuotes`, with a doubled quote inside a quoted literal read as one quote, as
/// SQL writes `'it''s'`. Borrows `s` unless there is a doubled quote to undo.
fn unquoteLiteral(arena: std.mem.Allocator, s: []const u8) Error![]const u8 {
    const inner = stripStringQuotes(s);
    if (inner.len == s.len) return s;
    const q = s[0];
    const doubled = [2]u8{ q, q };
    if (std.mem.indexOf(u8, inner, &doubled) == null) return inner;
    const out = try arena.alloc(u8, inner.len);
    var n: usize = 0;
    var i: usize = 0;
    while (i < inner.len) : (i += 1) {
        out[n] = inner[i];
        n += 1;
        if (inner[i] == q and i + 1 < inner.len and inner[i + 1] == q) i += 1;
    }
    return out[0..n];
}

fn isIntervalColumn(elem: *const schema.SchemaElement) bool {
    return elem.type == .FIXED_LEN_BYTE_ARRAY and elem.converted_type == .INTERVAL;
}

fn refuseIntervalCompare(diag: ?*Diag, col: []const u8) Error {
    Diag.set(diag, col, .{ .type_mismatch = .{
        .what = diag_mod.Text.of("INTERVAL comparison"),
        .hint = "INTERVAL values can only be selected, counted, or checked for NULL",
    } });
    return error.TypeMismatch;
}

fn isStringColumn(elem: *const schema.SchemaElement) bool {
    if (decimal_mod.kindFromSchema(elem) != null or schema.isFloat16(elem.*)) return false;
    if (isIntervalColumn(elem)) return false;
    if (elem.logical_type != null and elem.logical_type.? == .UUID and elem.type == .FIXED_LEN_BYTE_ARRAY) return false;
    return elem.type == .BYTE_ARRAY or elem.type == .FIXED_LEN_BYTE_ARRAY;
}

fn isNullSyntaxLiteral(lit: syntax.Literal) bool {
    return switch (lit) {
        .sql_null => true,
        .flag => |s| isNullLiteral(s),
        else => false,
    };
}

fn anySqlInt(values: []const syntax.Literal) bool {
    for (values) |v| if (v == .sql_int) return true;
    return false;
}

fn refuseStringLiteral(diag: ?*Diag, col: []const u8, kind: enum { number, boolean }) Error {
    Diag.set(diag, col, .{ .type_mismatch = switch (kind) {
        .number => .{
            .what = diag_mod.Text.of("VARCHAR compared with a number"),
            .hint = "quote the number to compare as text (e.g. '2'), or CAST the column to a number",
        },
        .boolean => .{
            .what = diag_mod.Text.of("VARCHAR compared with a boolean"),
            .hint = "quote the value to compare as text (e.g. 'true')",
        },
    } });
    return error.TypeMismatch;
}

fn refuseTimeAgainstNumber(diag: ?*Diag, col: []const u8, kind: expr_ast.Comparand) Error {
    var what = diag_mod.Text.of(kind.name());
    what.append(" compared with a number");
    Diag.set(diag, col, .{ .type_mismatch = .{ .what = what, .hint = expr_ast.Comparand.hint } });
    return error.TypeMismatch;
}

/// Whether a column's values may round on the way to DOUBLE, where DuckDB compares them with the DOUBLE `number`: an
/// exact comparison with it would answer otherwise, so the expression's is the one to make, which skips no row group.
/// Only a number as large as the values that round can tell: from 15 digits on in a DECIMAL's own units, and from 2^53
/// on in a 64-bit integer.
fn roundsAsDoubleElem(elem: *const schema.SchemaElement, number: f64) bool {
    if (decimal_mod.kindFromSchema(elem)) |k| {
        const units = @abs(number) * std.math.pow(f64, 10, @floatFromInt(k.scale));
        return k.precision > 15 and units >= 1e15;
    }
    // A BOOLEAN's leaf takes only TRUE and FALSE.
    if (elem.type == .BOOLEAN) return true;
    if (elem.type != .INT64 and elem.type != .INT32) return false;
    return std.math.isFinite(number) and @abs(number) >= 9007199254740992.0;
}

/// The constant that `text`, a number behind its sign, is in an expression.
pub fn numberExpr(arena: std.mem.Allocator, text: []const u8) error{OutOfMemory}!syntax.Expr {
    const minus = text[0] == '-';
    const value = try arena.create(syntax.Expr);
    const digits = text[@intFromBool(minus or text[0] == '+')..];
    value.* = .{ .number = .{ .token = digits, .floating = std.mem.indexOfAny(u8, digits, ".eE") != null } };
    return if (minus) .{ .negate = value } else value.*;
}

fn compareOpOf(op: ast.Operator) rules_mod.CompareOp {
    return switch (op) {
        .Eq => .eq,
        .NotEq => .ne,
        .Lt, .LtEq, .Gt, .GtEq => .ord,
    };
}

fn literalKindOf(lit: syntax.Literal) rules_mod.LiteralKind {
    return switch (lit) {
        .flag => |s| if (isNullLiteral(s)) .sql_null else .flag_token,
        .sql_string => .sql_string,
        .sql_int => .sql_int,
        .sql_number => .sql_number,
        .sql_bool => .sql_bool,
        .sql_null => .sql_null,
        .sql_typed => .sql_typed,
    };
}

fn columnClassOf(elem: *const schema.SchemaElement, make_date: bool) rules_mod.ColumnClass {
    if (make_date) return .temporal;
    if (isIntervalColumn(elem)) return .interval;
    if (decimal_mod.kindFromSchema(elem) != null) return .decimal;
    if (schema.isFloat16(elem.*)) return .float16;
    if (elem.logical_type != null and elem.logical_type.? == .UUID and elem.type == .FIXED_LEN_BYTE_ARRAY) return .uuid;
    if (temporalKind(elem) != null) return .temporal;
    return switch (elem.type orelse .BYTE_ARRAY) {
        .INT32, .INT64 => .integer,
        .FLOAT => .float32,
        .DOUBLE => .float64,
        .BOOLEAN => .boolean,
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => .varchar,
        .INT96 => .temporal,
    };
}

/// Bind a structured comparison leaf by consulting the exhaustive `Rules.compare` table rather than branching on
/// dialect flags in callers.
fn bindSyntaxComparisonWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    col_name: []const u8,
    operand: Operand,
    op: ast.Operator,
    lit: syntax.Literal,
    rules: Rules,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    const kind = operand.comparand();
    const action = rules.compare(compareOpOf(op), literalKindOf(lit), operand.columnClass());
    return switch (action) {
        .always_unknown => unknown,
        .refuse => |why| switch (why) {
            .interval_compare => refuseIntervalCompare(diag, operand.colName()),
            .varchar_vs_number => refuseStringLiteral(diag, operand.colName(), .number),
            .varchar_vs_bool => refuseStringLiteral(diag, operand.colName(), .boolean),
            .temporal_vs_number => refuseTimeAgainstNumber(diag, operand.colName(), kind),
            .typed_literal_column => blk: {
                Diag.setColumn(diag, operand.colName());
                break :blk error.TypedLiteralColumn;
            },
        },
        .cast_varchar_to_i64 => blk: {
            const v = std.fmt.parseInt(i64, lit.text(), 10) catch return error.BadValue;
            break :blk bindStringIntCast(arena, resolver, rules, col_name, op, .{ .int = v }, diag, depth);
        },
        .float_keep_double => blk: {
            const text = lit.text();
            const double = isDoubleNumber(text);
            if (operand.isFloat32())
                break :blk markStored(.{ .float = try floatLeaf(operand.col_idx, op, text, double) });
            const d = std.fmt.parseFloat(f64, text) catch return error.BadValue;
            // FLOAT16 reads as FLOAT, in the DOUBLE lane.
            if (kind == .float) break :blk .{ .double = .{
                .col_idx = operand.col_idx,
                .op = op,
                .value = if (double) d else std.fmt.parseFloat(f32, text) catch return error.BadValue,
            } };
            if (double) {
                if (operand.roundsAsDouble(d)) {
                    const value = try numberExpr(arena, text);
                    break :blk bindExprCompareWith(arena, .{ .column = col_name }, op, value, resolver, rules, diag, depth);
                }
                // The digits that the DOUBLE has, not those written past them.
                const shortest = if (std.math.isFinite(d)) try std.fmt.allocPrint(arena, "{e}", .{d}) else text;
                break :blk buildOperandComparisonWith(arena, resolver, operand, op, shortest, diag);
            }
            break :blk buildOperandComparisonWith(arena, resolver, operand, op, text, diag);
        },
        .float_round_f32 => blk: {
            const text = lit.text();
            if (text.len == 0) return error.BadValue;
            if (operand.isFloat32())
                break :blk markStored(.{ .float = try floatLeaf(operand.col_idx, op, text, false) });
            break :blk buildOperandComparisonWith(arena, resolver, operand, op, text, diag);
        },
        .temporal_raw_ticks => blk: {
            const text = lit.text();
            if (text.len == 0) return error.BadValue;
            break :blk buildOperandComparisonWith(arena, resolver, operand, op, text, diag);
        },
        .temporal_string_strict => blk: {
            const text = lit.text();
            if (text.len == 0) return error.BadValue;
            if (std.fmt.parseInt(i128, stripStringQuotes(text), 10)) |_| return error.BadValue else |_| {}
            break :blk buildOperandComparisonWith(arena, resolver, operand, op, text, diag);
        },
        .compare_as_column => blk: {
            const text = lit.text();
            if (text.len == 0) return error.BadValue;
            break :blk buildOperandComparisonWith(arena, resolver, operand, op, text, diag);
        },
    };
}

fn bindSyntaxLikeWith(
    arena: std.mem.Allocator,
    l: @FieldType(syntax.Predicate, "like"),
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
) Error!ast.Filter {
    const col_name = trimSpace(l.column);
    if (col_name.len == 0) return error.BadOperator;
    const resolved = try resolveColWith(resolver, col_name, diag);
    const is_byte_array = if (resolved.field) |f| switch (f.meaning) {
        .text => true,
        .binary => |b| b.fixed_len == null,
        else => false,
    } else resolved.elem.?.type == .BYTE_ARRAY;
    const field_name = if (resolved.field) |f| f.name else resolved.elem.?.name;
    if (!is_byte_array) {
        const type_name = if (resolved.field) |f| switch (f.meaning) {
            .uuid => "UUID",
            .interval => "INTERVAL",
            else => @tagName(f.meaning),
        } else if (resolved.elem.?.logical_type != null and resolved.elem.?.logical_type.? == .UUID)
            "UUID"
        else if (isIntervalColumn(&resolved.elem.?))
            "INTERVAL"
        else
            @tagName(resolved.elem.?.type orelse .BYTE_ARRAY);
        Diag.set(diag, col_name, .{ .like_non_string = .{ .type_name = type_name } });
        return error.UnsupportedType;
    }
    return switch (rules.compare(.ord, literalKindOf(l.pattern), .varchar)) {
        .always_unknown => unknown,
        .refuse => |why| switch (why) {
            .varchar_vs_number => refuseStringLiteral(diag, field_name, .number),
            .varchar_vs_bool => refuseStringLiteral(diag, field_name, .boolean),
            else => error.BadValue,
        },
        else => blk: {
            const pat_trimmed = trimSpace(l.pattern.text());
            if (isNullLiteral(pat_trimmed)) break :blk unknown;
            const pattern = try stringValueWith(arena, resolver, col_name, pat_trimmed, diag);
            if (l.fold) {
                const lowered = try arena.alloc(u8, pattern.len);
                for (pattern, lowered) |ch, *out| {
                    if (ch >= 0x80) {
                        Diag.setColumn(diag, metadata.unquoteIdent(col_name));
                        return error.IlikePatternNotAscii;
                    }
                    out.* = std.ascii.toLower(ch);
                }
                break :blk ast.Filter{ .like = .{ .col_idx = resolved.slot, .kind = .general, .operand = lowered, .negate = l.negate, .fold = true } };
            }
            const c = classifyLike(pattern);
            break :blk ast.Filter{ .like = .{ .col_idx = resolved.slot, .kind = c.kind, .operand = c.operand, .negate = l.negate } };
        },
    };
}

fn bindSyntaxExprNullCheck(
    arena: std.mem.Allocator,
    n: @FieldType(syntax.Predicate, "expr_null_check"),
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    const expr_parser = @import("../expr/parser.zig");
    const level = Limits.groupLevel(depth) + 1;
    const e = try arena.create(expr_ast.Expr);
    e.* = expr_parser.bindSyntaxInWith(arena, n.expr.*, resolver, rules, diag, level) catch |err| return intoError(err);
    return .{ .expr_null_check = .{ .expr = e, .is_not = n.is_not } };
}

fn bindSyntaxExprLike(
    arena: std.mem.Allocator,
    l: @FieldType(syntax.Predicate, "expr_like"),
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    const expr_parser = @import("../expr/parser.zig");
    const level = Limits.groupLevel(depth) + 1;
    const e = try arena.create(expr_ast.Expr);
    e.* = expr_parser.bindSyntaxInWith(arena, l.expr.*, resolver, rules, diag, level) catch |err| return intoError(err);
    if (l.expr.* != .null_ and e.typeOf() != .str) {
        Diag.set(diag, "LIKE", .{ .like_non_string = .{ .type_name = @tagName(e.typeOf()) } });
        return error.UnsupportedType;
    }
    const pattern = switch (l.pattern) {
        .sql_null => return unknown,
        .sql_int, .sql_number => return refuseStringLiteral(diag, "LIKE", .number),
        .sql_bool => return refuseStringLiteral(diag, "LIKE", .boolean),
        .flag, .sql_string, .sql_typed => |s| try stringValueWith(arena, resolver, "LIKE", s, diag),
    };
    if (l.expr.* == .null_) return unknown;
    if (l.fold) {
        const lowered = try arena.alloc(u8, pattern.len);
        for (pattern, lowered) |ch, *out| {
            if (ch >= 0x80) {
                Diag.setColumn(diag, "LIKE");
                return error.IlikePatternNotAscii;
            }
            out.* = std.ascii.toLower(ch);
        }
        return .{ .expr_like = .{ .expr = e, .kind = .general, .operand = lowered, .negate = l.negate, .fold = true } };
    }
    const c = classifyLike(pattern);
    return .{ .expr_like = .{ .expr = e, .kind = c.kind, .operand = c.operand, .negate = l.negate } };
}

fn bindSyntaxExprIn(
    arena: std.mem.Allocator,
    list: @FieldType(syntax.Predicate, "expr_in"),
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    if (list.values.len == 0) return error.BadValue;
    const expr_parser = @import("../expr/parser.zig");
    const eval = @import("eval.zig");
    const level = Limits.groupLevel(depth) + 1;
    const lhs = try arena.create(expr_ast.Expr);
    lhs.* = expr_parser.bindSyntaxInWith(arena, list.expr.*, resolver, rules, diag, level) catch |err| return intoError(err);
    const op: ast.Operator = if (list.negate) .NotEq else .Eq;

    const bound = try arena.alloc(expr_ast.Expr, list.values.len);
    const is_null = try arena.alloc(bool, list.values.len);
    var null_member = false;
    var non_null_count: usize = 0;
    var can_set = list.expr.* != .null_ and !lhs.isInt96();
    var by_pair = false;
    if (list.expr.* != .null_ and lhs.float32() == .computed) return error.FloatArithmeticComparison;
    for (list.values, bound, is_null) |val, *bm, *nul| {
        bm.* = expr_parser.bindSyntaxInWith(arena, val, resolver, rules, diag, level) catch |err| return intoError(err);
        if (list.expr.* == .null_ or val == .null_) {
            nul.* = true;
            if (val == .null_) null_member = true;
            continue;
        }
        nul.* = false;
        // A quoted UUID or time of day is read in the other side's type, a pair at a time (`bindExprCompare`).
        if (readsQuoted(lhs.*) or readsQuoted(bm.*)) {
            by_pair = true;
            continue;
        }
        if (expr_ast.Type.promote(lhs.typeOf(), bm.typeOf()) == null)
            return expr_parser.noteCompare(diag, resolver.meta, op, lhs.*, bm.*);
        if (bm.float32() == .computed) return error.FloatArithmeticComparison;
        if (bm.isInt96() and lhs.temporal() != null and !lhs.isUtc()) {
            can_set = false;
        } else if (bm.* == .call and bm.call.func == .make_date and bm.call.args.len == 1 and
            bm.call.args[0].* == .literal and lhs.temporal() == .ts_us and !lhs.isUtc())
        {
            bm.* = expr_parser.asTimestamp(arena, resolver.meta, bm.*) catch |err| return intoError(err);
        } else if (lhs.* == .call and lhs.call.func == .make_date and lhs.call.args.len == 1 and
            lhs.call.args[0].* == .literal and bm.temporal() == .ts_us and !bm.isUtc())
        {
            can_set = false;
        }
        if (!expr_ast.Comparand.of(lhs.*).comparable(.of(bm.*)))
            return expr_parser.noteCompare(diag, resolver.meta, op, lhs.*, bm.*);
        non_null_count += 1;
    }

    if (list.expr.* == .null_) return unknown;

    if (can_set and !by_pair) {
        if (non_null_count == 0 and null_member) {
            const node = try arena.create(ast.ExprIn);
            node.* = .{ .expr = lhs, .negated = list.negate, .null_member = true, .probe = .empty };
            return .{ .expr_in = node };
        }
        if (non_null_count > 0) {
            if (try buildExprInProbe(arena, eval, lhs.*, bound, is_null, &null_member)) |probe| {
                const node = try arena.create(ast.ExprIn);
                node.* = .{ .expr = lhs, .negated = list.negate, .null_member = null_member, .probe = probe };
                return .{ .expr_in = node };
            }
        }
    }

    var children: std.ArrayList(ast.Filter) = .empty;
    for (list.values, bound, is_null) |val, *bm, nul| {
        if (nul) {
            try children.append(arena, unknown);
        } else if (by_pair or lhs.isInt96() or bm.isInt96() or
            (lhs.* == .call and lhs.call.func == .make_date and bm.temporal() == .ts_us))
        {
            try children.append(arena, try bindExprCompareWith(arena, list.expr.*, op, val, resolver, rules, diag, depth));
        } else {
            try children.append(arena, .{ .expr = .{ .op = op, .left = lhs, .right = bm } });
        }
    }
    return ast.join(arena, list.negate, children.items);
}

fn readsQuoted(e: expr_ast.Expr) bool {
    return e.isUuid() or if (e.temporal()) |t| t.isTimeOfDay() else false;
}

fn buildExprInProbe(
    arena: std.mem.Allocator,
    comptime eval: type,
    lhs: expr_ast.Expr,
    bound: []const expr_ast.Expr,
    is_null: []const bool,
    null_member: *bool,
) Error!?ast.ExprIn.Probe {
    const Item = struct { val: eval.Value, side: eval.Side };
    var items: std.ArrayList(Item) = .empty;
    try items.ensureTotalCapacity(arena, bound.len);
    for (bound, is_null) |bm, nul| {
        if (nul) continue;
        switch (try eval.evalConst(arena, bm)) {
            .unsupported => return null,
            .null_ => null_member.* = true,
            .val => |v| items.appendAssumeCapacity(.{ .val = v, .side = eval.Side.of(bm) }),
        }
    }
    if (items.items.len == 0) return .empty;

    const ls = eval.Side.of(lhs);
    if (ls.lane == .str) {
        const strs = try arena.alloc([]const u8, items.items.len);
        for (items.items, strs) |it, *s| s.* = it.val.str;
        return .{ .string = try in_set.StrSet.init(arena, strs) };
    }

    var any_f64 = ls.lane == .f64;
    var all_f32 = ls.lane != .f64 or ls.float32;
    for (items.items) |it| {
        if (it.side.lane == .f64) {
            any_f64 = true;
            if (!it.side.float32) all_f32 = false;
        }
    }
    if (any_f64) {
        if (all_f32) {
            const vals = try arena.alloc(f32, items.items.len);
            for (items.items, vals) |it, *o| o.* = @floatCast(it.side.double(it.val));
            return .{ .f32 = try in_set.NumSet(f32).init(arena, vals) };
        }
        const vals = try arena.alloc(f64, items.items.len);
        for (items.items, vals) |it, *o| o.* = it.side.double(it.val);
        return .{ .f64 = try in_set.NumSet(f64).init(arena, vals) };
    }

    // Exact numeric comparison: `.i64` (signed/unsigned) or `.dec`.
    const ld = ls.dec orelse return null;
    var max_scale: u8 = ld.scale;
    for (items.items) |it| {
        const rd = it.side.dec orelse return null;
        if (rd.scale > max_scale) max_scale = rd.scale;
    }
    // Preserve `ComparisonValueOutOfRange` whenever rescaling any side to `max_scale` could exceed 38 digits.
    if (@as(u16, ld.precision) + (max_scale - ld.scale) > expr_ast.Dec.max_precision) return null;
    for (items.items) |it| {
        const rd = it.side.dec.?;
        if (@as(u16, rd.precision) + (max_scale - rd.scale) > expr_ast.Dec.max_precision) return null;
    }

    if (ls.lane == .dec) {
        var vals: std.ArrayList(i128) = .empty;
        for (items.items) |it| {
            const scaled = rescaleMemberExact(it.side.int(it.val), it.side.dec.?.scale, ld.scale) orelse continue;
            try vals.append(arena, scaled);
        }
        if (vals.items.len == 0) return .empty;
        return .{ .dec = try in_set.NumSet(i128).init(arena, vals.items) };
    }
    if (ls.unsigned) {
        var vals: std.ArrayList(u64) = .empty;
        for (items.items) |it| {
            const scaled = rescaleMemberExact(it.side.int(it.val), it.side.dec.?.scale, 0) orelse continue;
            const u = std.math.cast(u64, scaled) orelse continue;
            try vals.append(arena, u);
        }
        if (vals.items.len == 0) return .empty;
        return .{ .u64 = try in_set.NumSet(u64).init(arena, vals.items) };
    }
    var vals: std.ArrayList(i64) = .empty;
    for (items.items) |it| {
        const scaled = rescaleMemberExact(it.side.int(it.val), it.side.dec.?.scale, 0) orelse continue;
        const i = std.math.cast(i64, scaled) orelse continue;
        try vals.append(arena, i);
    }
    if (vals.items.len == 0) return .empty;
    return .{ .i64 = try in_set.NumSet(i64).init(arena, vals.items) };
}

fn rescaleMemberExact(v: i128, from_scale: u8, to_scale: u8) ?i128 {
    if (from_scale <= to_scale) {
        const factor = expr_ast.pow10(to_scale - from_scale);
        return std.math.mul(i128, v, factor) catch null;
    }
    const factor = expr_ast.pow10(from_scale - to_scale);
    if (@rem(v, factor) != 0) return null;
    return @divTrunc(v, factor);
}

const StringCastRhs = union(enum) { int: i64, text: []const u8 };

/// Bind a SQL equality or IN-list member comparing a VARCHAR column with a whole INT64 literal as
/// `CAST(col AS BIGINT) op rhs`, so string statistics, dictionary equality and Bloom filters never prune on text.
fn bindStringIntCast(
    arena: std.mem.Allocator,
    resolver: Resolver,
    rules: Rules,
    col_name: []const u8,
    op: ast.Operator,
    rhs: StringCastRhs,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    const ep = @import("../expr/parser.zig");
    const ea = @import("../expr/ast.zig");
    if (Limits.groupLevel(depth) + 2 > ep.MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
    const col = try arena.create(ea.Expr);
    col.* = ep.bindSyntaxInWith(arena, .{ .column = metadata.unquoteIdent(col_name) }, resolver, rules, diag, Limits.groupLevel(depth) + 1) catch |e| return intoError(e);
    const sides = try arena.alloc(ea.Expr, 2);
    const lhs_args = try arena.dupe(*ea.Expr, &.{col});
    sides[0] = ep.bindCall(arena, resolver.meta, .cast_i64, lhs_args) catch |e|
        return intoError(ep.noteCall(e, diag, resolver.meta, "cast$bigint", .cast_i64, lhs_args));
    sides[1] = switch (rhs) {
        .int => |v| .{ .literal = .{ .i64 = v } },
        .text => |t| blk: {
            const lit = try arena.create(ea.Expr);
            lit.* = .{ .literal = .{ .str = t } };
            const rhs_args = try arena.dupe(*ea.Expr, &.{lit});
            break :blk ep.bindCall(arena, resolver.meta, .cast_i64, rhs_args) catch |e| return intoError(e);
        },
    };
    return .{ .expr = .{ .op = op, .left = &sides[0], .right = &sides[1] } };
}

fn bindStringInMemberWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    col_name: []const u8,
    operand: Operand,
    op: ast.Operator,
    value: syntax.Literal,
    rules: Rules,
    diag: ?*Diag,
    depth: u32,
) Error!ast.Filter {
    const field_name = operand.colName();
    return switch (rules.inMemberOnVarchar(literalKindOf(value))) {
        .always_unknown => unknown,
        .cast_varchar_to_i64 => switch (value) {
            .sql_int => |s| blk: {
                const v = std.fmt.parseInt(i64, s, 10) catch return error.BadValue;
                break :blk bindStringIntCast(arena, resolver, rules, col_name, op, .{ .int = v }, diag, depth);
            },
            .sql_string, .flag => |s| blk: {
                if (s.len == 0) return error.BadValue;
                const text = try stringValueWith(arena, resolver, field_name, s, diag);
                const rhs: StringCastRhs = if (text_cast.parseInt(text)) |v| .{ .int = v } else .{ .text = text };
                break :blk bindStringIntCast(arena, resolver, rules, col_name, op, rhs, diag, depth);
            },
            else => error.BadValue,
        },
        .refuse => |why| switch (why) {
            .varchar_vs_number => refuseStringLiteral(diag, field_name, .number),
            .varchar_vs_bool => refuseStringLiteral(diag, field_name, .boolean),
            .typed_literal_column => blk: {
                Diag.setColumn(diag, field_name);
                break :blk error.TypedLiteralColumn;
            },
            else => error.BadValue,
        },
        else => blk: {
            const text = value.text();
            if (text.len == 0) return error.BadValue;
            break :blk buildTypedComparisonWith(arena, resolver, operand, op, text, diag);
        },
    };
}

/// The text a string column `col` is compared with: one quoted literal or, the flag form's back-compat, one bare
/// word. Anything else (`'a' || 'b'`, `upper('a')`, `'a%' ESCAPE '!'`) is an expression the grammar cannot evaluate,
/// and a word naming a column (`s = t`, `s = "t"`) is a column comparison: read as text, each matched incorrect rows.
fn stringValue(
    arena: std.mem.Allocator,
    file: *const schema.FileMetaData,
    col: []const u8,
    val_str: []const u8,
    diag: ?*Diag,
) Error![]const u8 {
    const r = SingleTableResolver.init(file);
    return stringValueWith(arena, r.resolver(), col, val_str, diag);
}

fn stringValueWith(
    arena: std.mem.Allocator,
    resolver: Resolver,
    col: []const u8,
    val_str: []const u8,
    diag: ?*Diag,
) Error![]const u8 {
    if (val_str.len == 0) return error.BadValue;
    const quoted = val_str[0] == '\'' or val_str[0] == '"';
    const one_token = if (quoted)
        try skipQuoted(val_str, 0) == val_str.len
    else for (val_str) |c| {
        if (isSpace(c) or c == '(' or c == ')' or c == '\'' or c == '"' or c == '|') break false;
    } else true;
    if (!one_token or (val_str[0] != '\'' and namesColumnWith(resolver, val_str))) {
        Diag.set(diag, col, .non_literal_value);
        return error.BadValue;
    }
    return unquoteLiteral(arena, val_str);
}

fn namesColumnWith(resolver: Resolver, word: []const u8) bool {
    _ = resolver.resolveName(metadata.unquoteIdent(word), null) catch |err| return err == error.AmbiguousColumn;
    return true;
}

fn stripStringQuotes(s: []const u8) []const u8 {
    if (s.len >= 2) {
        const q = s[0];
        if ((q == '\'' or q == '"') and s[s.len - 1] == q) {
            return s[1 .. s.len - 1];
        }
    }
    return s;
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const thrift = @import("../thrift.zig");
const test_fixtures = @import("../parquet/test_fixtures.zig");
