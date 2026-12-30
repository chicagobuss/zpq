//! A condition of a query, bound: the parser's `syntax.Predicate` into the `BoundFilter` that tiles are tested with.
//!
//! WHERE, HAVING, FILTER, ON, the WHENs of a CASE and the flags all come by here. A column beside a constant becomes a
//! comparison of its stored values, which also says what needn't be read. Anything else compares two expressions, bound
//! as SELECT binds them.

const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const syntax = @import("../../core/expr/syntax.zig");
const text_cast = @import("../../core/expr/text_cast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const constants = @import("../../core/filter/constants.zig");
const in_set = @import("../../core/filter/in_set.zig");
const Limits = @import("../../core/limits.zig").Limits;
const rules_mod = @import("../../core/rules.zig");
const diag_mod = @import("../../core/diag.zig");
const Diag = diag_mod.Diag;
const bound_expr = @import("bound_expr.zig");
const eval_arith = @import("eval_arith.zig");
const eval_table = @import("eval_table.zig");
const why = @import("why.zig");

const BindCtx = bound_expr.BindCtx;
const BoundExpr = bound_expr.BoundExpr;
const BoundFilter = bound_expr.BoundFilter;
const Comparand = ast.Comparand;
const Operator = filter_ast.Operator;

/// `x op NULL`: neither it nor its negation holds for any row.
const unknown: BoundFilter = .{ .or_filter = .{ .children = &.{}, .null_member = true } };

/// `depth` counts the ANDs, ORs and NOTs around `pred`: a group of the query's text can make all three
/// (`Limits.bind_levels_per_group`).
pub fn bind(ctx: BindCtx, pred: syntax.Predicate, depth: u32) anyerror!BoundFilter {
    if (depth > ctx.rules.limits.filter_group * Limits.bind_levels_per_group) return error.FilterTooDeep;
    const surface = ctx.rules.filterSurface();
    switch (pred) {
        .and_, .or_ => |terms| {
            if (terms.len == 0) return error.BadOperator;
            const children = try ctx.arena.alloc(BoundFilter, terms.len);
            for (terms, children) |term, *child| child.* = try bind(ctx, term, depth + 1);
            return join(ctx.arena, pred == .and_, children);
        },
        .not_ => |inner| return negate(ctx.arena, try bind(ctx, inner.*, depth + 1)),
        .comparison => |x| return compareConstant(ctx, try Column.of(ctx, x.operand), x.op, x.value, depth),
        .between => |b| {
            const column = try Column.of(ctx, b.operand);
            const low = try compareConstant(ctx, column, .GtEq, b.low, depth);
            const high = try compareConstant(ctx, column, .LtEq, b.high, depth);
            const both = try join(ctx.arena, true, &.{ low, high });
            return if (b.negate) negate(ctx.arena, both) else both;
        },
        .in_list => |list| return inConstants(ctx, list, depth),
        .boolean => |name| {
            const column = try Column.of(ctx, .{ .column = name });
            if (column.meaning != .boolean) {
                Diag.set(ctx.diag, column.name, .{ .bare_non_boolean = .{ .type_name = column.meaning.name() } });
                return error.BadOperator;
            }
            return .{ .boolean = .{ .col_idx = column.slot, .op = .Eq, .value = true, .stored = true } };
        },
        .null_check => |x| {
            const column = try Column.of(ctx, .{ .column = x.column });
            return .{ .null_check = .{ .col_idx = column.slot, .is_not = x.is_not } };
        },
        .like => |x| {
            if (x.fold and !surface.ilike) return error.BadOperator;
            return likeColumn(ctx, x);
        },
        .expr_compare => |x| {
            if (!surface.col_vs_col and readsColumn(x.right.*)) return error.BadValue;
            return compare(ctx, x.left.*, x.op, x.right.*, depth);
        },
        .expr_null_check => |x| {
            if (!surface.expr_null_check) return error.BadValue;
            return .{ .expr_null_check = .{ .expr = try side(ctx, x.expr.*, depth), .is_not = x.is_not } };
        },
        .expr_like => |x| {
            if (x.fold and !surface.ilike) return error.BadOperator;
            if (!surface.expr_like) return error.BadValue;
            return likeExpression(ctx, x, depth);
        },
        .expr_in => |list| {
            if (!surface.expr_in) return error.BadValue;
            return inExpressions(ctx, list, depth);
        },
        .expr_between => |b| {
            if (!surface.expr_in) return error.BadValue;
            return betweenExpressions(ctx, b, depth);
        },
    }
}

/// An AND or OR of `operands`; one of the same kind among them gives its own. An AND tests the cheapest first, so that
/// a dearer test runs on what the others left.
fn join(arena: std.mem.Allocator, conjunction: bool, operands: []const BoundFilter) error{OutOfMemory}!BoundFilter {
    if (operands.len == 1) return operands[0];
    var flat: std.ArrayList(BoundFilter) = .empty;
    for (operands) |one| {
        const same: ?BoundFilter.Composite = switch (one) {
            .and_filter => |x| if (conjunction) x else null,
            .or_filter => |x| if (!conjunction) x else null,
            else => null,
        };
        // The members of an IN list stay together.
        const parts = if (same) |x| (if (x.in_set == null and !x.null_member) x.children else null) else null;
        try flat.appendSlice(arena, parts orelse &.{one});
    }
    // Stable: tests that can fail are of one class, so the first of them still fails first.
    if (conjunction) std.sort.insertion(BoundFilter, flat.items, {}, struct {
        fn cheaper(_: void, a: BoundFilter, b: BoundFilter) bool {
            return @backingInt(cost(a)) < @backingInt(cost(b));
        }
    }.cheaper);
    const all: BoundFilter.Composite = .{ .children = try flat.toOwnedSlice(arena) };
    return if (conjunction) .{ .and_filter = all } else .{ .or_filter = all };
}

fn cost(f: BoundFilter) filter_ast.Cost {
    return switch (f) {
        .int32, .int64, .uint64, .float, .double, .decimal, .boolean, .null_check => .fixed,
        .string => |x| if (x.value.len == 0 and (x.op == .Eq or x.op == .NotEq)) .fixed else .string,
        .expr, .expr_like, .expr_in, .expr_null_check => .like_search,
        .like => |x| if (x.fold) .like_search else switch (x.kind) {
            .exact, .prefix, .suffix => .like_anchored,
            .contains, .parts, .general => .like_search,
        },
        .and_filter, .or_filter => |x| if (x.in_set != null) .string else dearest: {
            var most: filter_ast.Cost = .fixed;
            for (x.children) |child| {
                const one = cost(child);
                if (@backingInt(one) > @backingInt(most)) most = one;
            }
            break :dearest most;
        },
    };
}

/// NOT, moved down to the comparisons. A row that `f` is NULL for passes neither.
fn negate(arena: std.mem.Allocator, f: BoundFilter) error{OutOfMemory}!BoundFilter {
    var out = f;
    switch (out) {
        inline .int32,
        .int64,
        .uint64,
        .float,
        .double,
        .decimal,
        .string,
        .boolean,
        .expr,
        => |*x| x.op = x.op.negate(),
        .null_check => |*x| x.is_not = !x.is_not,
        .expr_null_check => |*x| x.is_not = !x.is_not,
        .like => |*x| x.negate = !x.negate,
        .expr_like => |*x| x.negate = !x.negate,
        .expr_in => |*x| {
            const list = try arena.create(BoundFilter.ExprIn);
            list.* = x.*.*;
            list.negated = !list.negated;
            x.* = list;
        },
        .and_filter, .or_filter => |x| {
            const children = try arena.alloc(BoundFilter, x.children.len);
            for (x.children, children) |child, *dst| dst.* = try negate(arena, child);
            const flipped: BoundFilter.Composite = .{
                .children = children,
                .in_set = if (x.in_set) |set| try set.negate(arena) else null,
                .null_member = x.null_member,
            };
            out = if (f == .and_filter) .{ .or_filter = flipped } else .{ .and_filter = flipped };
        },
    }
    return out;
}

// ------------------------------------------------------------
// A column beside a constant
// ------------------------------------------------------------

const Column = struct {
    slot: usize,
    /// Its own, for a `Diag`.
    name: []const u8,
    /// How an expression names it.
    written: []const u8,
    meaning: c.Meaning,
    /// `make_date(c)` of whole numbers: the DATE that each counts the days of, so its comparisons are theirs.
    make_date: bool,
    computed_float: bool = false,

    fn of(ctx: BindCtx, operand: syntax.Operand) !Column {
        const found = try ctx.sr.resolver().resolveName(operand.column, ctx.diag);
        const field = found.field.?;
        if (operand.make_date) {
            const days = switch (field.meaning) {
                .int => |int| int.bits <= @as(u16, if (int.signed) 32 else 16),
                else => false,
            };
            if (!days) {
                Diag.setColumn(ctx.diag, field.name);
                return error.UnsupportedType;
            }
        }
        return .{
            .slot = found.slot,
            .name = field.name,
            .written = operand.column,
            .meaning = field.meaning,
            .make_date = operand.make_date,
            .computed_float = field.computed_float == .scalar,
        };
    }

    fn class(x: Column) rules_mod.ColumnClass {
        if (x.make_date) return .temporal;
        return switch (x.meaning) {
            .interval, .float_list => .interval,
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

    fn isUnsigned(x: Column) bool {
        return x.meaning == .int and !x.meaning.int.signed;
    }

    /// Whether its values may round on the way to DOUBLE, where DuckDB compares them with the DOUBLE `number`: from 15
    /// digits on in a DECIMAL's own units, and from 2^53 on in an integer. An exact comparison would answer otherwise.
    fn roundsBeside(x: Column, number: f64) bool {
        return switch (x.meaning) {
            .decimal => |d| d.precision > 15 and @abs(number) * std.math.pow(f64, 10, @floatFromInt(d.scale)) >= 1e15,
            .int => std.math.isFinite(number) and @abs(number) >= 9007199254740992.0,
            // Its own comparison takes only TRUE and FALSE.
            .boolean => true,
            else => false,
        };
    }
};

fn compareConstant(
    ctx: BindCtx,
    column: Column,
    op: Operator,
    constant: syntax.Literal,
    depth: u32,
) anyerror!BoundFilter {
    const kind: rules_mod.CompareOp = switch (op) {
        .Eq => .eq,
        .NotEq => .ne,
        .Lt, .LtEq, .Gt, .GtEq => .ord,
    };
    const action = ctx.rules.compare(kind, kindOf(constant), column.class());
    switch (action) {
        .always_unknown => return unknown,
        .refuse => |reason| return refuse(ctx.diag, column, reason),
        else => {},
    }
    try checkFloatArithmetic(column.computed_float, false);
    switch (action) {
        .always_unknown, .refuse => unreachable,
        .cast_varchar_to_i64 => {
            const number = std.fmt.parseInt(i64, constant.text(), 10) catch return error.BadValue;
            return compareAsInteger(ctx, column, op, .{ .number = number }, depth);
        },
        .float_keep_double => {
            const text = constant.text();
            const double = constants.isDoubleNumber(text);
            if (column.meaning == .float and column.meaning.float != .f64)
                return compareFloat(column, op, text, double);
            if (!double) return compareStored(ctx, column, op, text);
            const number = std.fmt.parseFloat(f64, text) catch return error.BadValue;
            if (column.roundsBeside(number)) {
                const right = try constants.numberExpr(ctx.arena, text);
                return compare(ctx, .{ .column = column.written }, op, right, depth);
            }
            if (!std.math.isFinite(number)) return compareStored(ctx, column, op, text);
            // The digits that the DOUBLE has, not those written past them.
            return compareStored(ctx, column, op, try std.fmt.allocPrint(ctx.arena, "{e}", .{number}));
        },
        .float_round_f32 => {
            if (constant.text().len == 0) return error.BadValue;
            return compareFloat(column, op, constant.text(), false);
        },
        .temporal_string_strict => {
            // Only a flag says a time as the number that is stored.
            const text = constants.stripStringQuotes(constant.text());
            if (std.fmt.parseInt(i128, text, 10)) |_| return error.BadValue else |_| {}
            return compareStored(ctx, column, op, constant.text());
        },
        .temporal_raw_ticks, .compare_as_column => return compareStored(ctx, column, op, constant.text()),
    }
}

fn kindOf(constant: syntax.Literal) rules_mod.LiteralKind {
    return switch (constant) {
        .flag => |text| if (isNullWord(text)) .sql_null else .flag_token,
        .sql_string => .sql_string,
        .sql_int => .sql_int,
        .sql_number => .sql_number,
        .sql_bool => .sql_bool,
        .sql_null => .sql_null,
        .sql_typed => .sql_typed,
    };
}

fn isNullWord(text: []const u8) bool {
    return std.ascii.eqlIgnoreCase(text, "NULL");
}

fn refuse(diag: ?*Diag, column: Column, reason: rules_mod.Refusal) anyerror {
    var what: diag_mod.Text = .{};
    const hint: []const u8 = switch (reason) {
        .typed_literal_column => {
            Diag.setColumn(diag, column.name);
            return error.TypedLiteralColumn;
        },
        .interval_compare => hint: {
            const is_list = column.meaning == .float_list;
            what = .of(if (is_list) "list comparison" else "INTERVAL comparison");
            break :hint if (is_list) Comparand.list_hint else Comparand.interval_hint;
        },
        .varchar_vs_number => hint: {
            what = .of(column.meaning.name());
            what.append(" compared with a number");
            if (column.meaning == .binary) break :hint Comparand.blob_hint;
            break :hint "quote the number to compare as text (e.g. '2'), or CAST the column to a number";
        },
        .varchar_vs_bool => hint: {
            what = .of(column.meaning.name());
            what.append(" compared with a boolean");
            break :hint "quote the value to compare as text (e.g. 'true')";
        },
        .temporal_vs_number => hint: {
            const is: Comparand = if (column.make_date) .date else .ofMeaning(column.meaning);
            what = .of(is.name());
            what.append(" compared with a number");
            break :hint Comparand.hint;
        },
    };
    Diag.set(diag, column.name, .{ .type_mismatch = .{ .what = what, .hint = hint } });
    return error.TypeMismatch;
}

/// A FLOAT beside a number. A FLOAT16 reads as a FLOAT too, but its tiles hold DOUBLEs, and no Bloom filter knows
/// those.
fn compareFloat(column: Column, op: Operator, text: []const u8, double: bool) !BoundFilter {
    if (column.meaning.float == .f32) {
        var leaf = try constants.floatLeaf(column.slot, op, text, double);
        leaf.stored = true;
        return .{ .float = leaf };
    }
    const number: f64 = if (double)
        std.fmt.parseFloat(f64, text) catch return error.BadValue
    else
        std.fmt.parseFloat(f32, text) catch return error.BadValue;
    return .{ .double = .{ .col_idx = column.slot, .op = op, .value = number } };
}

/// `column` beside a constant of its own type, written as `text`.
fn compareStored(ctx: BindCtx, column: Column, op: Operator, text: []const u8) anyerror!BoundFilter {
    if (text.len == 0) return error.BadValue;
    if (constants.typedLiteral(text)) |typed| return compareTyped(ctx, column, op, typed);
    if (column.make_date) {
        // DuckDB casts the text to the DATE's type, so a time of day is dropped, not compared.
        const at = try constants.parseDateTimeNs(constants.stripStringQuotes(text));
        return compareTicks(column, op, @divFloor(at.ns, constants.ns_per_day), false);
    }
    const slot = column.slot;
    switch (column.meaning) {
        .int96 => return .{ .decimal = try constants.int96Leaf(slot, op, text) },
        .decimal => |d| {
            // On the unscaled integers: as DOUBLEs, values past 2^53 would match their neighbours.
            const number = try constants.scaledLiteral(text, @intCast(d.scale));
            return .{ .decimal = filter_ast.exactLeaf(i128, slot, op, number.floor, number.inexact) };
        },
        .int => |int| {
            if (int.bits > 64) return .{ .decimal = try constants.integerLeaf(i128, slot, op, text) };
            if (!int.signed) return stored(.{ .uint64 = try constants.unsignedLeaf(slot, op, text) });
            if (int.bits <= 32) return stored(.{ .int32 = try constants.integerLeaf(i32, slot, op, text) });
            return stored(.{ .int64 = try constants.integerLeaf(i64, slot, op, text) });
        },
        .null_only => return stored(.{ .int32 = try constants.integerLeaf(i32, slot, op, text) }),
        .date, .time, .timestamp => {
            const written = constants.stripStringQuotes(text);
            // A bare whole number is what the column stores.
            if (std.fmt.parseInt(i64, written, 10)) |ticks| return compareTicks(column, op, ticks, false) else |_| {}
            const at = if (column.meaning == .time)
                try constants.parseTimeOfDayNs(written)
            else
                try constants.parseDateTimeNs(written);
            const per_tick = nsPerTick(column.meaning);
            // A DATE takes the text as a DATE, as DuckDB does: its time of day is dropped, not compared.
            const between = column.meaning != .date and (at.sub_ns or @mod(at.ns, per_tick) != 0);
            return compareTicks(column, op, @divFloor(at.ns, per_tick), between);
        },
        .float => |f| {
            if (f == .f32) return compareFloat(column, op, text, false);
            const number = std.fmt.parseFloat(f64, text) catch return error.BadValue;
            // The bytes of a FLOAT16 aren't those of the DOUBLE in its tiles.
            return .{ .double = .{ .col_idx = slot, .op = op, .value = number, .stored = f == .f64 } };
        },
        .boolean => {
            const yes = std.ascii.eqlIgnoreCase(text, "true") or std.mem.eql(u8, text, "1");
            const no = std.ascii.eqlIgnoreCase(text, "false") or std.mem.eql(u8, text, "0");
            if (!yes and !no) return error.BadValue;
            return stored(.{ .boolean = .{ .col_idx = slot, .op = op, .value = yes } });
        },
        .uuid => {
            const bytes = constants.parseUuid(constants.stripStringQuotes(text)) orelse return error.BadValue;
            return stored(.{ .string = .{ .col_idx = slot, .op = op, .value = try ctx.arena.dupe(u8, &bytes) } });
        },
        .text, .json, .binary => {
            const value = try textOf(ctx, column.name, text);
            return stored(.{ .string = .{ .col_idx = slot, .op = op, .value = value } });
        },
        .interval, .float_list => return refuse(ctx.diag, column, .interval_compare),
    }
}

/// A DATE, TIMESTAMP or DECIMAL constant compares in its own type, as DuckDB casts the narrower side up: a DATE column
/// beside a TIMESTAMP keeps the time of day, a DATE beside a TIMESTAMP column is midnight. A column of no such kind is
/// refused: DuckDB casts that column, and zpq has no such cast.
fn compareTyped(ctx: BindCtx, column: Column, op: Operator, constant: constants.TypedLiteral) anyerror!BoundFilter {
    if (constant.kind == .decimal) {
        const number = !column.make_date and (column.meaning == .int or column.meaning == .float or
            column.meaning == .decimal or column.meaning == .null_only);
        if (!number) return refuse(ctx.diag, column, .typed_literal_column);
        if (column.meaning == .float and column.meaning.float != .f64) return compareFloat(column, op, constant.text, false);
        // A whole number written with a scale is that integer beside an integer.
        const whole = if (column.meaning == .decimal) constant.text else constants.wholeNumberText(constant.text);
        return compareStored(ctx, column, op, whole);
    }
    if (!column.make_date) switch (column.meaning) {
        .int96 => return .{ .decimal = try constants.int96Leaf(column.slot, op, constant.text) },
        .date, .timestamp => {},
        else => return refuse(ctx.diag, column, .typed_literal_column),
    };
    const at = try constants.parseDateTimeNs(constant.text);
    const per_tick = if (column.make_date) constants.ns_per_day else nsPerTick(column.meaning);
    if (!constants.convertsToColumn(at.ns, constant.kind == .date, per_tick)) {
        Diag.setColumn(ctx.diag, column.name);
        return error.TemporalOutOfRange;
    }
    return compareTicks(column, op, @divFloor(at.ns, per_tick), at.sub_ns or @mod(at.ns, per_tick) != 0);
}

fn nsPerTick(meaning: c.Meaning) i128 {
    return switch (meaning) {
        .date => constants.ns_per_day,
        .time, .timestamp => |clock| switch (clock.unit) {
            .millis => 1_000_000,
            .micros => 1_000,
            .nanos => 1,
        },
        else => unreachable,
    };
}

/// `column` beside `ticks` of its unit, or beside a time after those and before the next (`between`).
fn compareTicks(column: Column, op: Operator, ticks: i128, between: bool) BoundFilter {
    const slot = column.slot;
    if (column.isUnsigned()) return stored(.{ .uint64 = filter_ast.exactLeaf(u64, slot, op, ticks, between) });
    const narrow = column.make_date or switch (column.meaning) {
        .date => true,
        .time => |clock| clock.unit == .millis,
        else => false,
    };
    if (narrow) return stored(.{ .int32 = filter_ast.exactLeaf(i32, slot, op, ticks, between) });
    return stored(.{ .int64 = filter_ast.exactLeaf(i64, slot, op, ticks, between) });
}

/// `f` compares values as the file stores them, so that a dictionary or Bloom filter can be asked for them. It is said
/// here and in `compareFloat` alone: what is asked for can't be another value than what is compared.
fn stored(f: BoundFilter) BoundFilter {
    var out = f;
    switch (out) {
        inline .int32, .int64, .uint64, .float, .double, .string, .boolean => |*leaf| leaf.stored = true,
        else => unreachable,
    }
    return out;
}

/// The text that the column `name` is compared with. A flag may leave out the quotes; then it's one word, and none that
/// names a column, which would be another question.
fn textOf(ctx: BindCtx, name: []const u8, written: []const u8) ![]const u8 {
    if (written.len == 0) return error.BadValue;
    const quote = written[0];
    const quoted = quote == '\'' or quote == '"';
    const one = if (quoted) one: {
        var i: usize = 1;
        while (i < written.len) : (i += 1) {
            if (written[i] != quote) continue;
            if (i + 1 == written.len) break :one true;
            if (written[i + 1] != quote) break :one false;
            i += 1;
        }
        return error.UnterminatedString;
    } else std.mem.indexOfAny(u8, written, " \t\r\n()'\"|") == null;
    const text = try constants.unquoteLiteral(ctx.arena, written);
    const names_column = quote != '\'' and for (ctx.sr.fields) |field| {
        if (std.mem.eql(u8, field.name, text)) break true;
    } else false;
    if (!one or names_column) {
        Diag.set(ctx.diag, name, .non_literal_value);
        return error.BadValue;
    }
    return text;
}

/// A VARCHAR column beside a whole number, which DuckDB compares as `CAST(column AS BIGINT)`. No statistics of the text
/// say anything about that.
fn compareAsInteger(
    ctx: BindCtx,
    column: Column,
    op: Operator,
    with: union(enum) { number: i64, text: []const u8 },
    depth: u32,
) anyerror!BoundFilter {
    const left = try side(ctx, try bigint(ctx.arena, .{ .column = column.written }), depth);
    const right = switch (with) {
        .number => |number| try kept(ctx.arena, .{ .literal = .{
            .meaning = c.Meaning.int64,
            .val = .{ .int_const = number },
            .int_lit = number,
        } }),
        .text => |text| try side(ctx, try bigint(ctx.arena, .{ .string = text }), depth),
    };
    return .{ .expr = .{ .op = op, .left = left, .right = right } };
}

fn bigint(arena: std.mem.Allocator, x: syntax.Expr) !syntax.Expr {
    const arg = try arena.create(syntax.Expr);
    arg.* = x;
    return .{ .call = .{ .name = "cast$bigint", .args = try arena.dupe(*const syntax.Expr, &.{arg}) } };
}

fn inConstants(ctx: BindCtx, list: @FieldType(syntax.Predicate, "in_list"), depth: u32) anyerror!BoundFilter {
    if (list.values.len == 0) return error.BadValue;
    const column = try Column.of(ctx, list.operand);
    const op: Operator = if (list.negate) .NotEq else .Eq;
    const text = !column.make_date and column.class() == .varchar;
    // One whole number makes BIGINTs of all, as in DuckDB.
    const as_integers = text and for (list.values) |value| {
        if (value == .sql_int) break true;
    } else false;
    var members: std.ArrayList(BoundFilter) = .empty;
    var null_member = false;
    for (list.values) |value| {
        if (kindOf(value) == .sql_null) {
            null_member = true;
        } else try members.append(ctx.arena, if (as_integers)
            try compareMember(ctx, column, op, value, depth)
        else
            try compareConstant(ctx, column, op, value, depth));
    }
    if (members.items.len == 1 and !null_member) return members.items[0];
    // One test for the whole list, however long, with the set of its values beside it.
    const all: BoundFilter.Composite = .{
        .children = members.items,
        .in_set = if (members.items.len > 1) try setOf(ctx.arena, column.slot, list.negate, members.items) else null,
        .null_member = null_member,
    };
    return if (list.negate) .{ .and_filter = all } else .{ .or_filter = all };
}

/// A member of a list with a whole number in it, beside a VARCHAR column.
fn compareMember(ctx: BindCtx, column: Column, op: Operator, value: syntax.Literal, depth: u32) anyerror!BoundFilter {
    switch (ctx.rules.inMemberOnVarchar(kindOf(value))) {
        .always_unknown => return unknown,
        .refuse => |reason| return refuse(ctx.diag, column, reason),
        .cast_varchar_to_i64 => {
            if (value == .sql_int) return compareAsInteger(ctx, column, op, .{
                .number = std.fmt.parseInt(i64, value.sql_int, 10) catch return error.BadValue,
            }, depth);
            const text = try textOf(ctx, column.name, value.text());
            const number = text_cast.parseInt(text) orelse
                return compareAsInteger(ctx, column, op, .{ .text = text }, depth);
            return compareAsInteger(ctx, column, op, .{ .number = number }, depth);
        },
        else => return compareStored(ctx, column, op, value.text()),
    }
}

/// The values of an IN list, to look a row's up in one step. Null if no set holds their type, or a member isn't one
/// value: each is compared by itself then.
fn setOf(arena: std.mem.Allocator, slot: usize, negated: bool, members: []const BoundFilter) !?*const in_set.InSet {
    const equal: Operator = if (negated) .NotEq else .Eq;
    const probe: in_set.InSet.Probe = switch (members[0]) {
        inline .int32, .int64, .uint64, .float, .double, .string => |_, tag| probe: {
            const T = @FieldType(@FieldType(BoundFilter, @tagName(tag)), "value");
            var values: std.ArrayList(T) = .empty;
            for (members) |member| {
                if (member != tag) return null;
                const leaf = @field(member, @tagName(tag));
                if (leaf.op == equal) {
                    try values.append(arena, leaf.value);
                } else {
                    // A constant that no stored value equals adds nothing to the set.
                    const always = constants.constantLeaf(T, leaf) orelse return null;
                    if (always != negated) return null;
                }
            }
            if (values.items.len == 0) return null;
            break :probe switch (tag) {
                .int32 => .{ .i32 = try .init(arena, values.items) },
                .int64 => .{ .i64 = try .init(arena, values.items) },
                .uint64 => .{ .u64 = try .init(arena, values.items) },
                .float => .{ .f32 = try .init(arena, values.items) },
                .double => .{ .f64 = try .init(arena, values.items) },
                .string => .{ .string = try .init(arena, values.items) },
                else => comptime unreachable,
            };
        },
        else => return null,
    };
    const set = try arena.create(in_set.InSet);
    set.* = .{ .col_idx = slot, .negated = negated, .probe = probe };
    return set;
}

// ------------------------------------------------------------
// LIKE
// ------------------------------------------------------------

fn likeColumn(ctx: BindCtx, x: @FieldType(syntax.Predicate, "like")) anyerror!BoundFilter {
    const column = try Column.of(ctx, .{ .column = x.column });
    if (!column.meaning.allowsLike()) {
        Diag.set(ctx.diag, column.name, .{ .like_non_string = .{ .type_name = column.meaning.name() } });
        return error.UnsupportedType;
    }
    const pattern = try patternOf(ctx, column.name, x.pattern) orelse return unknown;
    const kind, const operand = try likeKind(ctx, column.name, pattern, x.fold);
    return .{ .like = .{
        .col_idx = column.slot,
        .kind = kind,
        .operand = operand,
        .negate = x.negate,
        .fold = x.fold,
    } };
}

fn likeExpression(ctx: BindCtx, x: @FieldType(syntax.Predicate, "expr_like"), depth: u32) anyerror!BoundFilter {
    const left = try side(ctx, x.expr.*, depth);
    if (x.expr.* != .null_ and !left.meaning().allowsLike()) {
        Diag.set(ctx.diag, "LIKE", .{ .like_non_string = .{ .type_name = left.meaning().name() } });
        return error.UnsupportedType;
    }
    const pattern = try patternOf(ctx, "LIKE", x.pattern) orelse return unknown;
    if (x.expr.* == .null_) return unknown;
    const kind, const operand = try likeKind(ctx, "LIKE", pattern, x.fold);
    return .{ .expr_like = .{ .expr = left, .kind = kind, .operand = operand, .negate = x.negate, .fold = x.fold } };
}

/// The text of a pattern; null for NULL.
fn patternOf(ctx: BindCtx, name: []const u8, pattern: syntax.Literal) anyerror!?[]const u8 {
    const column: Column = .{ .slot = 0, .name = name, .written = name, .meaning = .text, .make_date = false };
    return switch (ctx.rules.compare(.ord, kindOf(pattern), .varchar)) {
        .always_unknown => null,
        .refuse => |reason| refuse(ctx.diag, column, reason),
        else => try textOf(ctx, name, std.mem.trim(u8, pattern.text(), " \t\r\n")),
    };
}

fn likeKind(
    ctx: BindCtx,
    name: []const u8,
    pattern: []const u8,
    fold: bool,
) !struct { filter_ast.LikeKind, []const u8 } {
    if (!fold) {
        const of = filter_ast.classifyLike(pattern);
        return .{ of.kind, of.operand };
    }
    const lowered = try std.ascii.allocLowerString(ctx.arena, pattern);
    for (lowered) |ch| if (ch >= 0x80) {
        Diag.setColumn(ctx.diag, name);
        return error.IlikePatternNotAscii;
    };
    return .{ .general, lowered };
}

// ------------------------------------------------------------
// Two expressions
// ------------------------------------------------------------

/// What a comparison `depth` levels down compares. It hangs one level below the group that the comparison is in.
fn side(ctx: BindCtx, x: syntax.Expr, depth: u32) anyerror!*const BoundExpr {
    return kept(ctx.arena, try bound_expr.bindValue(ctx, x, Limits.groupLevel(depth) + 1));
}

fn kept(arena: std.mem.Allocator, x: BoundExpr) !*const BoundExpr {
    const out = try arena.create(BoundExpr);
    out.* = x;
    return out;
}

fn boolConst(x: syntax.Expr) ?bool {
    return switch (x) {
        .bool_ => |b| b,
        .number => |n| if (!n.floating and std.mem.eql(u8, n.token, "1"))
            true
        else if (!n.floating and std.mem.eql(u8, n.token, "0"))
            false
        else
            null,
        else => null,
    };
}

/// Lower `isnan(float_col)` (and `= true/false`) to the existing `col = nan` / `col != nan` leaf so it reuses SIMD
/// filter evaluation, sound NaN-aware row-group/page pruning, and remote/local NaN probing.
fn isnanColumn(ctx: BindCtx, left: syntax.Expr, op: Operator, right: syntax.Expr) anyerror!?BoundFilter {
    if (op != .Eq and op != .NotEq) return null;
    const truth = boolConst(right) orelse return null;
    if (left != .call or left.call.args.len != 1 or !std.ascii.eqlIgnoreCase(left.call.name, "isnan")) return null;
    if (left.call.args[0].* != .column) return null;
    const column = try Column.of(ctx, .{ .column = left.call.args[0].column });
    if (column.meaning != .float) return null;
    try checkFloatArithmetic(column.computed_float, false);
    return try compareStored(ctx, column, if ((op == .Eq) == truth) .Eq else .NotEq, "nan");
}

fn compare(ctx: BindCtx, left: syntax.Expr, op: Operator, right: syntax.Expr, depth: u32) anyerror!BoundFilter {
    if (try isnanColumn(ctx, left, op, right)) |f| return f;
    if (try isnanColumn(ctx, right, op.mirror(), left)) |f| return f;
    const l = try side(ctx, left, depth);
    const r = try side(ctx, right, depth);
    // A bare NULL compares with everything.
    if (left == .null_ or right == .null_) return unknown;
    return compareValues(ctx, l, op, r);
}

fn compareValues(ctx: BindCtx, left: *const BoundExpr, op: Operator, right: *const BoundExpr) anyerror!BoundFilter {
    return compareValuesIn(ctx, left, op, right, null);
}

fn compareValuesIn(
    ctx: BindCtx,
    left: *const BoundExpr,
    op: Operator,
    right: *const BoundExpr,
    mode: ?BoundFilter.FloatCmp,
) anyerror!BoundFilter {
    if (readsQuoted(left.meaning())) if (quotedText(right)) |text| return compareQuoted(ctx, left, op, text);
    if (readsQuoted(right.meaning())) if (quotedText(left)) |text| return compareQuoted(ctx, right, op.mirror(), text);
    // Said before the types of times are compared: a text beside a FLOAT is refused as such.
    if (isText(left) != isText(right) and left.meaning() != .null_only and right.meaning() != .null_only)
        return incomparable(ctx.diag, left, op, right);
    // DuckDB rounds FLOAT arithmetic to FLOAT at every step. In DOUBLE, other values would be compared.
    try checkFloatArithmetic(left.computesFloat(false), right.computesFloat(false));
    var sides = [2]*const BoundExpr{ left, right };
    // Both ways, once: a DATE is midnight beside a TIMESTAMP, and every time is nanoseconds beside an INT96.
    for (0..2) |i| sides[i] = try inTypeOf(ctx, sides[i], sides[1 - i].meaning());
    const l, const r = sides;
    // What is always NULL compares with everything.
    if (l.meaning() != .null_only and r.meaning() != .null_only and !areUuidBytes(op, l.meaning(), r.meaning()) and
        !Comparand.ofMeaning(l.meaning()).comparable(.ofMeaning(r.meaning()))) return incomparable(ctx.diag, l, op, r);
    return .{ .expr = .{ .op = op, .left = l, .right = r, .float_cmp = mode orelse floatCmpOf(&.{ l, r }) } };
}

/// Refuse a comparison, scalar comparison, or join/semi-join key when either side computed FLOAT arithmetic in DOUBLE
/// (where SQL rounds each step to FLOAT). One rule for conditions and join keys.
pub fn checkFloatArithmetic(left: bool, right: bool) error{FloatArithmeticComparison}!void {
    if (left or right) return error.FloatArithmeticComparison;
}

/// Whether these are a UUID and a BLOB that are only asked to be equal. Some writers store the same 16 bytes without the
/// type UUID. Bytes of any other length equal none.
fn areUuidBytes(op: Operator, left: c.Meaning, right: c.Meaning) bool {
    if (op != .Eq and op != .NotEq) return false;
    return (left == .uuid and right == .binary) or (left == .binary and right == .uuid);
}

/// The floating-point precision in which `values` compare: DOUBLE if any is DOUBLE, else FLOAT if any is FLOAT or
/// FLOAT16, else exact (`.none`). One rule for binary comparisons, IN lists, probes and BETWEEN.
fn floatCmpOf(values: []const *const BoundExpr) BoundFilter.FloatCmp {
    var mode: BoundFilter.FloatCmp = .none;
    for (values) |x| if (x.meaning() == .float) {
        if (x.meaning().float == .f64) return .f64;
        mode = .f32;
    };
    return mode;
}

/// `x` as it stands beside a value of type `other`, if a time has to change its type for that, else as it is.
fn inTypeOf(ctx: BindCtx, x: *const BoundExpr, other: c.Meaning) anyerror!*const BoundExpr {
    const own = x.meaning();
    const bound = switch (other) {
        .int96 => switch (own) {
            .date => eval_table.bindFunc(.widen_timestamp_ns, &.{x.operand()}),
            .timestamp => |clock| if (clock.utc)
                return x
            else
                eval_table.bindFunc(.widen_timestamp_ns, &.{x.operand()}),
            else => return x,
        },
        .timestamp => |clock| if (clock.unit == .micros and !clock.utc and isDateConstant(x))
            eval_table.bindCastTemporal(x.operand(), false, false)
        else
            return x,
        .time => |clock| if (own == .time and @backingInt(own.time.unit) < @backingInt(clock.unit))
            eval_table.bindWidenTime(x.operand(), clock.unit)
        else
            return x,
        else => return x,
    } orelse return error.TypeMismatch;
    return kept(ctx.arena, try bound_expr.callOf(ctx, bound, x.*));
}

fn isText(x: *const BoundExpr) bool {
    return x.meaning().lane() == .bytes;
}

fn isDateConstant(x: *const BoundExpr) bool {
    return x.meaning() == .date and switch (x.*) {
        .literal => true,
        .call => |call| call.args.len == 1 and call.args[0].* == .literal and eval_table.isMakeDate(call.bound),
        else => false,
    };
}

fn incomparable(diag: ?*Diag, left: *const BoundExpr, op: Operator, right: *const BoundExpr) error{TypeMismatch} {
    return why.incomparable(diag, op, unfit(left), unfit(right));
}

fn unfit(x: *const BoundExpr) why.Unfit {
    return .{ .meaning = x.meaning(), .text = quotedText(x) };
}

/// Whether a text beside it is read as a value of its type, whatever computes it.
fn readsQuoted(meaning: c.Meaning) bool {
    return meaning == .uuid or meaning == .time;
}

fn quotedText(x: *const BoundExpr) ?[]const u8 {
    if (x.* != .literal or x.literal.meaning != .text or x.literal.val != .bytes_const) return null;
    return x.literal.val.bytes_const;
}

/// A UUID or TIME beside a text that says one.
fn compareQuoted(ctx: BindCtx, left: *const BoundExpr, op: Operator, text: []const u8) anyerror!BoundFilter {
    if (left.meaning() == .uuid) {
        const bytes = constants.parseUuid(text) orelse return error.BadValue;
        const own = try ctx.arena.dupe(u8, &bytes);
        const uuid = try kept(ctx.arena, .{ .literal = .{ .meaning = .uuid, .val = .{ .bytes_const = own } } });
        return .{ .expr = .{ .op = op, .left = left, .right = uuid } };
    }
    const at = try constants.parseTimeOfDayNs(text);
    const ns: i64 = @intCast(at.ns);
    const clock = left.meaning().time;
    const per_tick: i64 = @intCast(nsPerTick(left.meaning()));
    if (!at.sub_ns and @mod(ns, per_tick) == 0) {
        const time = try timeOf(ctx.arena, @divExact(ns, per_tick), clock);
        return .{ .expr = .{ .op = op, .left = left, .right = time } };
    }
    // Finer than the column: both in nanoseconds.
    const nanos: c.Meaning = .{ .time = .{ .unit = .nanos, .utc = clock.utc } };
    const fine = try inTypeOf(ctx, left, nanos);
    const beside = try timeOf(ctx.arena, ns, nanos.time);
    if (!at.sub_ns) return .{ .expr = .{ .op = op, .left = fine, .right = beside } };
    // Between `ns` and the next: no time equals it, and what is after `ns` is after it.
    const o: Operator, const r = switch (op) {
        .Eq => .{ .Lt, fine },
        .NotEq => .{ .GtEq, fine },
        .Lt, .LtEq => .{ .LtEq, beside },
        .Gt, .GtEq => .{ .Gt, beside },
    };
    return .{ .expr = .{ .op = o, .left = fine, .right = r } };
}

fn timeOf(arena: std.mem.Allocator, ticks: i64, clock: @FieldType(c.Meaning, "time")) !*const BoundExpr {
    return kept(arena, .{ .literal = .{ .meaning = .{ .time = clock }, .val = .{ .int_const = ticks } } });
}

fn inExpressions(ctx: BindCtx, list: @FieldType(syntax.Predicate, "expr_in"), depth: u32) anyerror!BoundFilter {
    if (list.values.len == 0) return error.BadOperator;
    const x = try side(ctx, list.expr.*, depth);
    const op: Operator = if (list.negate) .NotEq else .Eq;
    try checkFloatArithmetic(x.computesFloat(false), false);
    const all = try ctx.arena.alloc(*const BoundExpr, 1 + list.values.len);
    all[0] = x;
    for (list.values, all[1..]) |value, *dst| dst.* = try side(ctx, value, depth);
    const mode = floatCmpOf(all);
    var members: std.ArrayList(BoundFilter) = .empty;
    var null_member = false;
    for (list.values, all[1..]) |value, member| {
        if (value == .null_) null_member = true;
        const never = value == .null_ or list.expr.* == .null_;
        try members.append(ctx.arena, if (never) unknown else try compareValuesIn(ctx, x, op, member, mode));
    }
    if (list.expr.* == .null_) return unknown;
    const all_const = members.items.len > 1 and for (list.values) |value| {
        if (readsColumn(value)) break false;
    } else true;
    if (all_const) if (try probeOf(ctx.arena, x, members.items, mode, &null_member)) |probe| {
        const in = try ctx.arena.create(BoundFilter.ExprIn);
        in.* = .{ .expr = x, .negated = list.negate, .null_member = null_member, .probe = probe };
        return .{ .expr_in = in };
    };
    return join(ctx.arena, list.negate, members.items);
}

fn betweenExpressions(ctx: BindCtx, b: @FieldType(syntax.Predicate, "expr_between"), depth: u32) anyerror!BoundFilter {
    const x = try side(ctx, b.expr.*, depth);
    const low = try side(ctx, b.low.*, depth);
    const high = try side(ctx, b.high.*, depth);
    try checkFloatArithmetic(x.computesFloat(false), false);
    if (b.expr.* == .null_) return unknown;
    const mode = floatCmpOf(&.{ x, low, high });
    const lo = if (b.low.* == .null_) unknown else try compareValuesIn(ctx, x, if (b.negate) .Lt else .GtEq, low, mode);
    const hi = if (b.high.* == .null_) unknown else try compareValuesIn(ctx, x, if (b.negate) .Gt else .LtEq, high, mode);
    return join(ctx.arena, !b.negate, &.{ lo, hi });
}

/// The values of `x IN (...)`, to look a row's up in one step, from its comparisons with `x`. Null if they aren't
/// compared in one type, or one of them fails (`1 // 0`): then each is compared by itself, and fails where it is
/// reached.
fn probeOf(
    arena: std.mem.Allocator,
    x: *const BoundExpr,
    members: []const BoundFilter,
    mode: BoundFilter.FloatCmp,
    null_member: *bool,
) error{OutOfMemory}!?filter_ast.Probe {
    if (readsQuoted(x.meaning()) or x.meaning() == .int96) return null;
    const Member = struct { value: eval_table.ScalarRow, of: *const BoundExpr };
    var found: std.ArrayList(Member) = .empty;
    for (members) |member| {
        if (member != .expr) continue;
        // One side had to change its type.
        if (member.expr.left != x) return null;
        const value = eval_arith.constantOf(arena, member.expr.right.*) catch |err|
            return if (err == error.OutOfMemory) error.OutOfMemory else null;
        if (value == .null_)
            null_member.* = true
        else
            try found.append(arena, .{ .value = value, .of = member.expr.right });
    }
    const meaning = x.meaning();
    if (found.items.len == 0 or meaning == .null_only) return .empty;
    if (meaning.lane() == .bytes) {
        const texts = try arena.alloc([]const u8, found.items.len);
        for (found.items, texts) |member, *text| text.* = member.value.bytes;
        return .{ .string = try .init(arena, texts) };
    }
    switch (mode) {
        .f32 => {
            const singles = try arena.alloc(f32, found.items.len);
            for (found.items, singles) |member, *single| {
                single.* = eval_arith.scalarAsFloat(member.value, member.of.meaning() == .decimal, scaleOf(member.of)) catch return null;
            }
            return .{ .f32 = try .init(arena, singles) };
        },
        .f64 => {
            const doubles = try arena.alloc(f64, found.items.len);
            for (found.items, doubles) |member, *double| {
                double.* = eval_arith.scalarAsDouble(member.value, member.of.meaning() == .decimal, scaleOf(member.of)) catch return null;
            }
            return .{ .f64 = try .init(arena, doubles) };
        },
        .none => {},
    }
    // Exactly, in the units of `x`. What isn't whole in those equals none of its values.
    var wide: std.ArrayList(i128) = .empty;
    for (found.items) |member| {
        const value: i128 = switch (member.value) {
            .boolean => |yes| @intFromBool(yes),
            .int => |int| int,
            .wide => |int| int,
            .null_, .double, .bytes => unreachable,
        };
        try wide.append(arena, rescaled(value, scaleOf(member.of), scaleOf(x)) orelse continue);
    }
    if (std.meta.eql(meaning, c.Meaning.uint64)) return narrowed(u64, "u64", arena, wide.items);
    if (meaning == .decimal or meaning.lane() == .wide) return narrowed(i128, "dec", arena, wide.items);
    return narrowed(i64, "i64", arena, wide.items);
}

fn scaleOf(x: *const BoundExpr) u8 {
    return if (x.meaning() == .decimal) @intCast(x.meaning().decimal.scale) else 0;
}

fn narrowed(
    comptime T: type,
    comptime lane: []const u8,
    arena: std.mem.Allocator,
    wide: []const i128,
) error{OutOfMemory}!?filter_ast.Probe {
    var values: std.ArrayList(T) = .empty;
    for (wide) |value| try values.append(arena, std.math.cast(T, value) orelse continue);
    if (values.items.len == 0) return .empty;
    return @unionInit(filter_ast.Probe, lane, try .init(arena, values.items));
}

fn rescaled(value: i128, from: u8, to: u8) ?i128 {
    if (from <= to) return std.math.mul(i128, value, ast.pow10(to - from)) catch null;
    const unit = ast.pow10(from - to);
    return if (@rem(value, unit) == 0) @divTrunc(value, unit) else null;
}

fn readsColumn(x: syntax.Expr) bool {
    return switch (x) {
        .column => true,
        .number, .string, .bool_, .null_ => false,
        .negate, .plus, .cast_text => |inner| readsColumn(inner.*),
        .binary => |b| readsColumn(b.left.*) or readsColumn(b.right.*),
        .call => |call| for (call.args) |arg| {
            if (readsColumn(arg.*)) break true;
        } else false,
        // Its WHENs are conditions of a query's text, which the flags have none of.
        .case_ => true,
    };
}
