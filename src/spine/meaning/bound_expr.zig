//! Minimal typed expression tree (`BoundExpr`) and direct native binder from `core/expr/syntax.zig`.
//!
//! Each migrated family binds directly from `syntax.Expr` into native `c.Meaning` + `eval_table.BoundRule`
//! (carrying exact lanes, narrow integer widths, native `.boolean`, native `.neg`, and inline rule `Ctx`).
//! Unmigrated subtrees bind once via `core/expr/parser.zig` into an opaque `.legacy` leaf evaluated behind
//! the single bridge adapter in `programs.zig`, shrinking with each family until `.legacy` is deleted.
const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const calendar = @import("../../core/expr/calendar.zig");
const regex = @import("../../core/expr/regex.zig");
const syntax = @import("../../core/expr/syntax.zig");
const expressions = @import("../../core/expr/parser.zig");
const filters = @import("../../core/filter/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const resolver_mod = @import("../../core/resolver.zig");
const Diag = @import("../../core/diag.zig").Diag;
const eval_table = @import("eval_table.zig");
const eval_tile = @import("eval_tile.zig");

const Operand = eval_table.Operand;
const Val = eval_table.Val;

pub const BoundExpr = union(enum) {
    literal: Literal,
    col: Col,
    call: Call,
    case_: Case,
    coalesce: Coalesce,
    least_greatest: LeastGreatest,
    concat_ws: ConcatWs,
    /// Opaque fallback to `core/expr` for unmigrated functions/casts/temporal/text.
    legacy: Legacy,

    pub const Literal = struct {
        meaning: c.Meaning,
        val: Val,
        int_lit: ?i128 = null,
        interval_lit: ?calendar.Interval = null,
        depth: u32 = 1,
    };

    pub const Col = struct {
        local: usize,
        meaning: c.Meaning,
        /// True when this slot reads an aggregate output directly above GROUP BY (or HAVING/QUALIFY over it).
        from_agg: bool = false,
    };

    pub const Call = struct {
        bound: eval_table.BoundRule,
        args: []const *const BoundExpr,
        depth: u32,
    };

    pub const When = struct {
        cond: filter_ast.Filter,
        bound_cond: ?BoundPred = null,
        then: ?*const BoundExpr,
    };

    pub const Case = struct {
        meaning: c.Meaning,
        whens: []const When,
        else_: ?*const BoundExpr,
        depth: u32,
    };

    pub const Coalesce = struct {
        meaning: c.Meaning,
        args: []const *const BoundExpr,
        depth: u32,
    };

    pub const LeastGreatest = struct {
        meaning: c.Meaning,
        is_greatest: bool,
        args: []const *const BoundExpr,
        depth: u32,
    };

    pub const ConcatWs = struct {
        meaning: c.Meaning,
        sep: []const u8,
        args: []const *const BoundExpr,
        depth: u32,
    };

    pub const Legacy = struct {
        expr: ast.Expr,
        meaning: c.Meaning,
    };

    /// Internal exact meaning of this expression (preserves `.null_only` and narrow integer widths).
    pub fn meaning(self: BoundExpr) c.Meaning {
        return switch (self) {
            .literal => |l| l.meaning,
            .col => |col| col.meaning,
            .call => |cl| cl.bound.meaning,
            .case_ => |cs| cs.meaning,
            .coalesce => |co| co.meaning,
            .least_greatest => |lg| lg.meaning,
            .concat_ws => |cw| cw.meaning,
            .legacy => |leg| leg.meaning,
        };
    }

    /// Top-level output field meaning exposed on `Program.field.meaning`, matching `ast.Expr.meaning()`
    /// (untyped `NULL` literal and `.int`-lane integers yield `BIGINT`; `uint64`/`int128` stay `.wide`).
    pub fn resultMeaning(self: BoundExpr) c.Meaning {
        const m = self.meaning();
        if (m == .null_only) return c.Meaning.int64;
        if (m == .int and m.lane() == .int) return c.Meaning.int64;
        return m;
    }

    /// What a sum with an INTERVAL adds or takes off.
    pub fn interval(self: BoundExpr) ?calendar.Interval {
        if (self != .call) return null;
        return for (self.call.args) |arg| {
            if (arg.* == .literal) if (arg.literal.interval_lit) |by| break by;
        } else null;
    }

    /// True iff this expression reads at least one aggregate output slot from the current query level.
    pub fn fromAgg(self: BoundExpr) bool {
        return switch (self) {
            .literal, .legacy => false,
            .col => |col| col.from_agg,
            .call => |cl| for (cl.args) |arg| {
                if (arg.fromAgg()) break true;
            } else false,
            .case_ => |cs| blk: {
                for (cs.whens) |w| if (w.then) |th| if (th.fromAgg()) break :blk true;
                if (cs.else_) |el| if (el.fromAgg()) break :blk true;
                break :blk false;
            },
            .coalesce => |co| for (co.args) |arg| {
                if (arg.fromAgg()) break true;
            } else false,
            .least_greatest => |lg| for (lg.args) |arg| {
                if (arg.fromAgg()) break true;
            } else false,
            .concat_ws => |cw| for (cw.args) |arg| {
                if (arg.fromAgg()) break true;
            } else false,
        };
    }

    pub fn operand(self: BoundExpr) Operand {
        return .{
            .meaning = self.meaning(),
            .int_lit = if (self == .literal) self.literal.int_lit else null,
            .interval_lit = if (self == .literal) self.literal.interval_lit else null,
            .from_agg = self.fromAgg(),
        };
    }

    /// Tree height, matching `ast.Expr.depth()` (leaves have height 1; each internal node adds 1).
    pub fn depth(self: BoundExpr) u32 {
        return switch (self) {
            .literal => |l| l.depth,
            .col => 1,
            .call => |cl| cl.depth,
            .case_ => |cs| cs.depth,
            .coalesce => |co| co.depth,
            .least_greatest => |lg| lg.depth,
            .concat_ws => |cw| cw.depth,
            .legacy => |leg| leg.expr.depth(),
        };
    }

    /// True iff this expression may evaluate to NULL given input column nullability `col_nullable`.
    pub fn mayBeNull(self: BoundExpr, col_nullable: []const bool) bool {
        return switch (self) {
            .literal => |l| l.val == .null_const,
            .col => |col| if (col.local < col_nullable.len) col_nullable[col.local] else true,
            .call => |cl| blk: {
                if (eval_table.mayProduceNull(cl.bound)) break :blk true;
                for (cl.args) |arg| if (arg.mayBeNull(col_nullable)) break :blk true;
                break :blk false;
            },
            .case_ => |cs| blk: {
                const e = cs.else_ orelse break :blk true;
                if (e.mayBeNull(col_nullable)) break :blk true;
                for (cs.whens) |w| {
                    const th = w.then orelse break :blk true;
                    if (th.mayBeNull(col_nullable)) break :blk true;
                }
                break :blk false;
            },
            .coalesce => |co| blk: {
                for (co.args) |arg| if (!arg.mayBeNull(col_nullable)) break :blk false;
                break :blk true;
            },
            .least_greatest => |lg| blk: {
                for (lg.args) |arg| if (!arg.mayBeNull(col_nullable)) break :blk false;
                break :blk true;
            },
            // It leaves out what is NULL, and its separator is a constant.
            .concat_ws => false,
            .legacy => |leg| leg.expr.mayBeNull(),
        };
    }

    /// True iff any non-cast sub-expression reads a `FLOAT` (`f32`) column (matching `ast.Expr.involvesFloat`).
    pub fn involvesFloat(self: BoundExpr) bool {
        return switch (self) {
            .literal => false,
            .col => |col| col.meaning == .float and col.meaning.float == .f32,
            .call => |cl| blk: {
                if (eval_table.isCastRule(cl.bound)) break :blk false;
                for (cl.args) |arg| if (arg.involvesFloat()) break :blk true;
                break :blk false;
            },
            .case_ => |cs| blk: {
                for (cs.whens) |w| if (w.then) |th| if (th.involvesFloat()) break :blk true;
                if (cs.else_) |el| if (el.involvesFloat()) break :blk true;
                break :blk false;
            },
            .coalesce => |co| for (co.args) |arg| {
                if (arg.involvesFloat()) break true;
            } else false,
            .least_greatest => |lg| for (lg.args) |arg| {
                if (arg.involvesFloat()) break true;
            } else false,
            .concat_ws => |cw| for (cw.args) |arg| {
                if (arg.involvesFloat()) break true;
            } else false,
            .legacy => |leg| leg.expr.involvesFloat(),
        };
    }

    /// True iff no `.legacy` fallback node or non-tile `CASE WHEN` filter exists anywhere in this tree.
    pub fn isNative(self: BoundExpr, read_meanings: []const c.Meaning) bool {
        return switch (self) {
            .literal, .col => true,
            .call => |cl| for (cl.args) |arg| {
                if (!arg.isNative(read_meanings)) break false;
            } else true,
            .case_ => |cs| blk: {
                for (cs.whens) |w| {
                    if (!eval_tile.canEvaluateFilter(w.cond, read_meanings)) break :blk false;
                    if (w.then) |th| if (!th.isNative(read_meanings)) break :blk false;
                }
                if (cs.else_) |el| if (!el.isNative(read_meanings)) break :blk false;
                break :blk true;
            },
            .coalesce => |co| for (co.args) |arg| {
                if (!arg.isNative(read_meanings)) break false;
            } else true,
            .least_greatest => |lg| for (lg.args) |arg| {
                if (!arg.isNative(read_meanings)) break false;
            } else true,
            .concat_ws => |cw| for (cw.args) |arg| {
                if (!arg.isNative(read_meanings)) break false;
            } else true,
            .legacy => false,
        };
    }
};

const BindCtx = struct {
    arena: std.mem.Allocator,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: expressions.Rules,
    diag: ?*Diag,
    post_agg: []const bool = &.{},

    fn legacy(self: BindCtx, syn: syntax.Expr, depth: u32) anyerror!BoundExpr {
        const bound = try expressions.bindSyntaxInWith(self.arena, syn, self.sr.resolver(), self.rules, self.diag, depth);
        var m = try bound.meaning();
        // Carry the binder's exact internal integer width across the legacy boundary so outer checked
        // arithmetic / CASE / COALESCE keep TINYINT/SMALLINT/INTEGER overflow checks intact.
        if (m == .int and m.lane() == .int) {
            if (expressions.intTypeOf(null, bound)) |it| {
                m = eval_table.meaningOfIntType(it);
            }
        }
        return .{ .legacy = .{ .expr = bound, .meaning = m } };
    }

    fn checkHeight(self: BindCtx, child_max: u32) error{ExpressionTooDeep}!u32 {
        const h = 1 + child_max;
        if (h > self.rules.limits.recursion) return error.ExpressionTooDeep;
        return h;
    }
};

pub const BoundPred = union(enum) {
    filter: filter_ast.Filter,
    and_: []const BoundPred,
    or_: []const BoundPred,
    cmp: Cmp,
    null_check: NullCheck,
    in_list: InList,
    like: Like,

    pub const CmpKind = enum { always_unknown, int_wide, decimal, float32, float64, boolean, bytes };
    pub const Cmp = struct { op: filter_ast.Operator, left: BoundExpr, right: BoundExpr, kind: CmpKind };
    pub const NullCheck = struct { expr: BoundExpr, is_not: bool };
    pub const InList = struct { expr: BoundExpr, values: []const BoundExpr, kinds: []const CmpKind, negate: bool };
    pub const Like = struct { expr: BoundExpr, kind: filter_ast.LikeKind, operand: []const u8, negate: bool, fold: bool, pattern_null: bool = false };
};

fn hasPostAgg(post_agg: []const bool) bool {
    for (post_agg) |f| if (f) return true;
    return false;
}

fn isPostAggFallbackErr(err: anyerror) bool {
    return err == error.Unsigned64Operand or err == error.TypeMismatch;
}

fn classifyCmp(lm: c.Meaning, rm: c.Meaning) ?BoundPred.CmpKind {
    if (lm == .null_only or rm == .null_only) return .always_unknown;
    if (lm == .boolean and rm == .boolean) return .boolean;
    if ((lm == .text and rm == .text) or (lm == .binary and rm == .binary)) return .bytes;
    const l_num = lm == .int or lm == .float or lm == .decimal;
    const r_num = rm == .int or rm == .float or rm == .decimal;
    if (l_num and r_num) {
        if (lm == .float or rm == .float) {
            const l_f32 = lm == .float and lm.float == .f32;
            const r_f32 = rm == .float and rm.float == .f32;
            if (l_f32 and r_f32) return .float32;
            return .float64;
        }
        if (lm == .decimal or rm == .decimal) return .decimal;
        return .int_wide;
    }
    if (lm == .date and rm == .date) return .int_wide;
    if (lm == .timestamp and rm == .timestamp and lm.timestamp.unit == rm.timestamp.unit and lm.timestamp.utc == rm.timestamp.utc) return .int_wide;
    if (lm == .time and rm == .time and lm.time.unit == rm.time.unit) return .int_wide;
    return null;
}

/// Bind `pred` using `core/filter` first, falling back per expression leaf to native `BoundExpr` when a post-aggregate
/// `UINT64` or `round(int, neg)` operand triggers `Unsigned64Operand` or `TypeMismatch`.
pub fn bindPredWith(
    arena: std.mem.Allocator,
    pred: syntax.Predicate,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: expressions.Rules,
    diag: ?*Diag,
    post_agg: []const bool,
) anyerror!BoundPred {
    const ctx: BindCtx = .{
        .arena = arena,
        .sr = sr,
        .read_meanings = read_meanings,
        .rules = rules,
        .diag = diag,
        .post_agg = post_agg,
    };
    return bindPredNode(ctx, pred, false, 0);
}

fn bindPredNode(ctx: BindCtx, pred: syntax.Predicate, negated: bool, depth: u32) anyerror!BoundPred {
    if (depth > ctx.rules.limits.recursion) return error.ExpressionTooDeep;
    switch (pred) {
        .not_ => |inner| return bindPredNode(ctx, inner.*, !negated, depth),
        .and_ => |terms| {
            const kids = try ctx.arena.alloc(BoundPred, terms.len);
            for (terms, kids) |t, *dst| dst.* = try bindPredNode(ctx, t, negated, depth);
            return if (negated) .{ .or_ = kids } else .{ .and_ = kids };
        },
        .or_ => |terms| {
            const kids = try ctx.arena.alloc(BoundPred, terms.len);
            for (terms, kids) |t, *dst| dst.* = try bindPredNode(ctx, t, negated, depth);
            return if (negated) .{ .and_ = kids } else .{ .or_ = kids };
        },
        else => {},
    }
    const leaf_syn: syntax.Predicate = if (negated) .{ .not_ = &pred } else pred;
    const saved_diag: ?Diag = if (ctx.diag) |d| d.* else null;
    if (filters.bindSyntaxInWith(ctx.arena, leaf_syn, ctx.sr.resolver(), ctx.rules, ctx.diag, depth)) |f| {
        return .{ .filter = f };
    } else |err| {
        const is_expr_leaf = switch (pred) {
            .expr_compare, .expr_null_check, .expr_in, .expr_like => true,
            else => false,
        };
        if (!is_expr_leaf or !isPostAggFallbackErr(err)) return err;
        if (ctx.diag) |d| d.* = saved_diag.?;
    }
    return switch (pred) {
        .expr_compare => |x| blk: {
            const l = try bindNode(ctx, x.left.*, depth + 1);
            const r = try bindNode(ctx, x.right.*, depth + 1);
            const op = if (negated) x.op.negate() else x.op;
            const kind = classifyCmp(l.meaning(), r.meaning()) orelse return error.TypeMismatch;
            break :blk .{ .cmp = .{ .op = op, .left = l, .right = r, .kind = kind } };
        },
        .expr_null_check => |nc| .{
            .null_check = .{
                .expr = try bindNode(ctx, nc.expr.*, depth + 1),
                .is_not = nc.is_not != negated,
            },
        },
        .expr_in => |il| blk: {
            const e = try bindNode(ctx, il.expr.*, depth + 1);
            const vals = try ctx.arena.alloc(BoundExpr, il.values.len);
            const kinds = try ctx.arena.alloc(BoundPred.CmpKind, il.values.len);
            for (il.values, vals, kinds) |v, *dv, *dk| {
                dv.* = try bindNode(ctx, v, depth + 1);
                dk.* = classifyCmp(e.meaning(), dv.meaning()) orelse return error.TypeMismatch;
            }
            break :blk .{ .in_list = .{ .expr = e, .values = vals, .kinds = kinds, .negate = il.negate != negated } };
        },
        .expr_like => |lk| blk: {
            const e = try bindNode(ctx, lk.expr.*, depth + 1);
            if (e.meaning() != .text and e.meaning() != .null_only) return error.UnsupportedType;
            const dummy_str: syntax.Expr = .{ .string = "''" };
            const dummy_pred: syntax.Predicate = .{ .expr_like = .{
                .expr = &dummy_str,
                .pattern = lk.pattern,
                .negate = lk.negate,
                .fold = lk.fold,
            } };
            const parsed = try filters.bindSyntaxInWith(ctx.arena, dummy_pred, ctx.sr.resolver(), ctx.rules, ctx.diag, depth);
            break :blk switch (parsed) {
                .expr_like => |bl| .{ .like = .{
                    .expr = e,
                    .kind = bl.kind,
                    .operand = bl.operand,
                    .negate = lk.negate != negated,
                    .fold = bl.fold,
                } },
                .or_filter => .{ .like = .{
                    .expr = e,
                    .kind = .general,
                    .operand = "",
                    .negate = lk.negate != negated,
                    .fold = lk.fold,
                    .pattern_null = true,
                } },
                else => unreachable,
            };
        },
        else => unreachable,
    };
}

/// Bind `syn` directly into a typed `BoundExpr`, falling back to `.legacy` only for unmigrated operators/functions.
pub fn bindSyntax(
    arena: std.mem.Allocator,
    syn: syntax.Expr,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: expressions.Rules,
    diag: ?*Diag,
) anyerror!BoundExpr {
    return bindSyntaxWith(arena, syn, sr, read_meanings, rules, diag, &.{});
}

pub fn bindSyntaxWith(
    arena: std.mem.Allocator,
    syn: syntax.Expr,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: expressions.Rules,
    diag: ?*Diag,
    post_agg: []const bool,
) anyerror!BoundExpr {
    const ctx: BindCtx = .{
        .arena = arena,
        .sr = sr,
        .read_meanings = read_meanings,
        .rules = rules,
        .diag = diag,
        .post_agg = post_agg,
    };
    const res = try bindNode(ctx, syn, 0);
    if (res == .literal and res.literal.interval_lit != null) return error.IntervalNotSupported;
    return res;
}

fn bindNode(ctx: BindCtx, syn: syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (depth > ctx.rules.limits.recursion) return error.ExpressionTooDeep;
    switch (syn) {
        .null_ => return .{ .literal = .{ .meaning = .null_only, .val = .null_const } },
        .bool_ => |b| return .{ .literal = .{ .meaning = .boolean, .val = .{ .bool_const = b } } },
        .string => |s| return .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = s } } },
        .number => |num| {
            const lit_expr = try expressions.bindNumber(num.token, num.floating);
            return literalFromAst(lit_expr.literal);
        },
        .column => |name| {
            const rc = try ctx.sr.resolver().resolveName(name, ctx.diag);
            if (rc.repeated) return error.NestedNotSupported;
            return .{ .col = .{
                .local = rc.slot,
                .meaning = ctx.read_meanings[rc.slot],
                .from_agg = rc.slot < ctx.post_agg.len and ctx.post_agg[rc.slot],
            } };
        },
        .plus => |inner| {
            var cur = inner.*;
            while (cur == .plus) cur = cur.plus.*;
            const child = try bindNode(ctx, cur, depth);
            const m = child.meaning();
            if (m == .null_only or m == .float or m == .decimal or (m == .int and (!isUnsigned64(m) or child.fromAgg()))) {
                return child;
            }
            return ctx.legacy(syn, depth);
        },
        .negate => |inner| {
            const child = try bindNode(ctx, inner.*, depth + 1);
            if (child == .literal) {
                if (negateLiteral(child.literal)) |folded| return folded;
            } else if (eval_table.bindUnary(.neg, child.operand())) |bound| {
                const h = try ctx.checkHeight(child.depth());
                const ptr = try ctx.arena.create(BoundExpr);
                ptr.* = child;
                const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
                return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
            }
            const bound = ctx.legacy(syn, depth); // It says why not.
            return switch (child.meaning()) {
                .date, .timestamp, .time, .int96, .boolean, .text, .binary, .uuid, .json => error.TypeMismatch,
                else => bound,
            };
        },
        .binary => |b| {
            if (b.op == .neg) return error.BadOperator;
            const lhs = try bindNode(ctx, b.left.*, depth + 1);
            const rhs = try bindNode(ctx, b.right.*, depth + 1);
            const lm = lhs.meaning();
            const rm = rhs.meaning();

            // Typed NULL propagation when either operand is a bare SQL NULL literal.
            // Only fold when the sibling cannot fault (`.literal`/`.col`); otherwise keep a `.call` node
            // so strict evaluation evaluates every child before NULL propagation.
            if (lm == .null_only or rm == .null_only) {
                if (b.op == .concat) return error.TypeMismatch;
                const other = if (lm == .null_only) rhs else lhs;
                const res_m = bindNullBinOp(b.op, lhs, rhs) orelse return ctx.legacy(syn, depth);
                const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
                if (other == .literal or other == .col) {
                    return .{ .literal = .{ .meaning = res_m, .val = .null_const, .depth = h } };
                }
                const l_op: Operand = if (lm == .null_only) .{ .meaning = c.Meaning.int32 } else decCompatOperand(lhs, rm == .decimal);
                const r_op: Operand = if (rm == .null_only) .{ .meaning = c.Meaning.int32 } else decCompatOperand(rhs, lm == .decimal);
                if (eval_table.bindBinOp(b.op, l_op, r_op)) |bound_rule| {
                    var br = bound_rule;
                    br.meaning = res_m;
                    const lp = try ctx.arena.create(BoundExpr);
                    const rp = try ctx.arena.create(BoundExpr);
                    lp.* = lhs;
                    rp.* = rhs;
                    const args = try ctx.arena.dupe(*const BoundExpr, &.{ lp, rp });
                    return .{ .call = .{ .bound = br, .args = args, .depth = h } };
                }
                return ctx.legacy(syn, depth);
            }

            // Preserve legacy `(INT + INT) + DECIMAL(9,2) -> DECIMAL(22,2)` typing until its dedicated visible-change commit.
            const l_op = decCompatOperand(lhs, rm == .decimal);
            const r_op = decCompatOperand(rhs, lm == .decimal);

            if (eval_table.bindBinOp(b.op, l_op, r_op)) |bound| {
                const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
                const lp = try ctx.arena.create(BoundExpr);
                const rp = try ctx.arena.create(BoundExpr);
                lp.* = lhs;
                rp.* = rhs;
                const args = try ctx.arena.dupe(*const BoundExpr, &.{ lp, rp });
                return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
            }
            return ctx.legacy(syn, depth);
        },
        .case_ => |cs| {
            const whens = try ctx.arena.alloc(BoundExpr.When, cs.whens.len);
            var branch_list: std.ArrayList(BoundExpr) = .empty;
            var deepest: u32 = 0;
            for (cs.whens, whens) |w, *dst| {
                var bound_cond: ?BoundPred = null;
                const saved_diag: ?Diag = if (ctx.diag) |d| d.* else null;
                const cond: filter_ast.Filter = filters.bindSyntaxInWith(ctx.arena, w.cond, ctx.sr.resolver(), ctx.rules, ctx.diag, depth) catch |err| blk: {
                    if (!hasPostAgg(ctx.post_agg) or !isPostAggFallbackErr(err)) return err;
                    if (ctx.diag) |d| d.* = saved_diag.?;
                    bound_cond = try bindPredNode(ctx, w.cond, false, depth);
                    break :blk .{ .or_filter = .{ .children = &.{} } };
                };
                const then_ptr: ?*const BoundExpr = if (w.then) |th| blk: {
                    const bound_th = try bindNode(ctx, th.*, depth + 1);
                    if (bound_th.meaning() != .null_only) deepest = @max(deepest, bound_th.depth());
                    try branch_list.append(ctx.arena, bound_th);
                    const p = try ctx.arena.create(BoundExpr);
                    p.* = bound_th;
                    break :blk p;
                } else null;
                dst.* = .{ .cond = cond, .bound_cond = bound_cond, .then = then_ptr };
            }
            const else_ptr: ?*const BoundExpr = if (cs.else_) |el| blk: {
                const bound_el = try bindNode(ctx, el.*, depth + 1);
                if (bound_el.meaning() != .null_only) deepest = @max(deepest, bound_el.depth());
                try branch_list.append(ctx.arena, bound_el);
                const p = try ctx.arena.create(BoundExpr);
                p.* = bound_el;
                break :blk p;
            } else null;

            const common = resolveCommonMeaning(branch_list.items, false) orelse return ctx.legacy(syn, depth);
            const h = try ctx.checkHeight(deepest);
            return .{ .case_ = .{ .meaning = common, .whens = whens, .else_ = else_ptr, .depth = h } };
        },
        .call => |call| {
            if (std.ascii.eqlIgnoreCase(call.name, "coalesce")) {
                return bindCoalesceOrExtreme(ctx, syn, call.args, .coalesce, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "least")) {
                return bindCoalesceOrExtreme(ctx, syn, call.args, .least, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "greatest")) {
                return bindCoalesceOrExtreme(ctx, syn, call.args, .greatest, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "abs")) {
                return bindNumericUnary(ctx, syn, .abs, call.args, .none, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "floor")) {
                return bindNumericUnary(ctx, syn, .floor, call.args, .none, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "ceil") or std.ascii.eqlIgnoreCase(call.name, "ceiling")) {
                return bindNumericUnary(ctx, syn, .ceil, call.args, .none, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "trunc")) {
                return bindTrunc(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "round")) {
                return bindRound(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "sqrt")) {
                return bindNumericUnary(ctx, syn, .sqrt, call.args, .none, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "sign")) {
                return bindNumericUnary(ctx, syn, .sign, call.args, .none, depth);
            }
            if (ast.MathFn.parse(call.name)) |mf| {
                if (mf.arity() == 1) {
                    return bindNumericUnary(ctx, syn, .math, call.args, .{ .math_fn = mf }, depth);
                }
                return bindAtan2(ctx, syn, call.args, depth);
            }
            if (parseCastTarget(call.name)) |ct| {
                return bindCastCall(ctx, syn, ct.kind, ct.lenient, call.args, depth);
            }
            if (std.mem.eql(u8, call.name, "interval$")) {
                return bindIntervalLiteral(ctx, call.args);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "make_date")) {
                return bindMakeDate(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "epoch_ms")) {
                return bindEpochMs(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "epoch")) {
                return bindEpoch(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "epoch_us")) {
                return bindToEpochCall(ctx, syn, .us, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "epoch_ns")) {
                return bindToEpochCall(ctx, syn, .ns, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "date_part") or std.ascii.eqlIgnoreCase(call.name, "datepart")) {
                return bindDatePartOrTrunc(ctx, syn, .date_part, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "date_trunc")) {
                return bindDatePartOrTrunc(ctx, syn, .date_trunc, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "date_diff") or std.ascii.eqlIgnoreCase(call.name, "datediff")) {
                return bindDateDiff(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "dayname")) {
                return bindDateName(ctx, syn, true, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "monthname")) {
                return bindDateName(ctx, syn, false, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "last_day")) {
                return bindLastDay(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "strftime")) {
                return bindStrftime(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "strlen")) {
                return bindSimpleUnary(ctx, syn, .strlen, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "length")) {
                return bindSimpleUnary(ctx, syn, .length, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "ascii")) {
                return bindSimpleUnary(ctx, syn, .ascii, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "chr")) {
                return bindSimpleUnary(ctx, syn, .chr, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "decode")) {
                return bindDecode(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "strpos") or std.ascii.eqlIgnoreCase(call.name, "instr")) {
                return bindStrpos(ctx, syn, call.args, depth);
            }
            if (ast.StrTest.parse(call.name)) |st| {
                return bindStrTest(ctx, syn, st, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "concat_ws")) {
                return bindConcatWs(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "substring") or std.ascii.eqlIgnoreCase(call.name, "substr")) {
                return bindSubstring(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "left")) {
                return bindTextInt1(ctx, syn, .left, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "right")) {
                return bindTextInt1(ctx, syn, .right, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "repeat")) {
                return bindTextInt1(ctx, syn, .repeat, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "upper") or std.ascii.eqlIgnoreCase(call.name, "ucase")) {
                return bindTextUnary(ctx, syn, .upper, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "lower") or std.ascii.eqlIgnoreCase(call.name, "lcase")) {
                return bindTextUnary(ctx, syn, .lower, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "trim")) {
                return bindTextUnary(ctx, syn, .trim, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "ltrim")) {
                return bindTextUnary(ctx, syn, .ltrim, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "rtrim")) {
                return bindTextUnary(ctx, syn, .rtrim, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "replace")) {
                return bindReplace(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "lpad")) {
                return bindPad(ctx, syn, true, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "rpad")) {
                return bindPad(ctx, syn, false, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "split_part")) {
                return bindSplitPart(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "regexp_replace")) {
                return bindRegexpReplace(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "regexp_extract")) {
                return bindRegexpExtract(ctx, syn, call.args, depth);
            }
            if (std.ascii.eqlIgnoreCase(call.name, "regexp_matches")) {
                return bindRegexpMatches(ctx, syn, call.args, depth);
            }
            return ctx.legacy(syn, depth);
        },
        .cast_text => |inner| return bindCastTextNode(ctx, syn, inner, false, depth),
    }
}

const CastKind = enum { i8, i16, i32, i64, double, dec, text, date, timestamp, bool_ };

fn parseCastTarget(name: []const u8) ?struct { kind: CastKind, lenient: bool } {
    const lenient = name.len > 4 and std.ascii.eqlIgnoreCase(name[0..4], "try_");
    const rest = if (lenient) name[4..] else name;
    if (std.ascii.eqlIgnoreCase(rest, "cast$tinyint")) return .{ .kind = .i8, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$smallint")) return .{ .kind = .i16, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$integer")) return .{ .kind = .i32, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$bigint")) return .{ .kind = .i64, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$double")) return .{ .kind = .double, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$decimal")) return .{ .kind = .dec, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$varchar")) return .{ .kind = .text, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$date")) return .{ .kind = .date, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$timestamp")) return .{ .kind = .timestamp, .lenient = lenient };
    if (std.ascii.eqlIgnoreCase(rest, "cast$boolean")) return .{ .kind = .bool_, .lenient = lenient };
    return null;
}

fn bindCastTextNode(
    ctx: BindCtx,
    syn: syntax.Expr,
    raw_arg: *const syntax.Expr,
    lenient: bool,
    depth: u32,
) anyerror!BoundExpr {
    const child = try bindNode(ctx, raw_arg.*, depth + 1);
    const h = try ctx.checkHeight(child.depth());
    if (child.meaning() == .null_only) {
        return .{ .literal = .{ .meaning = .text, .val = .null_const, .depth = h } };
    }
    const bare_col = child == .col;
    if (!bare_col and child.involvesFloat()) return ctx.legacy(syn, depth);
    if (eval_table.bindFuncWith(.cast_text, &.{child.operand()}, .{ .cast_text = .{ .lenient = lenient, .bare_col = bare_col } })) |bound| {
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = child;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindCastCall(
    ctx: BindCtx,
    syn: syntax.Expr,
    kind: CastKind,
    lenient: bool,
    raw_args: []const *const syntax.Expr,
    depth: u32,
) anyerror!BoundExpr {
    if (kind == .dec) {
        if (raw_args.len != 3) return ctx.legacy(syn, depth);
        const child = try bindNode(ctx, raw_args[0].*, depth + 1);
        const p_node = try bindNode(ctx, raw_args[1].*, depth + 1);
        const sc_node = try bindNode(ctx, raw_args[2].*, depth + 1);
        if (p_node != .literal or p_node.literal.int_lit == null) return ctx.legacy(syn, depth);
        if (sc_node != .literal or sc_node.literal.int_lit == null) return ctx.legacy(syn, depth);
        const p_i = p_node.literal.int_lit.?;
        const sc_i = sc_node.literal.int_lit.?;
        if (p_i < 1 or p_i > ast.Dec.max_precision or sc_i < 0 or sc_i > p_i) return ctx.legacy(syn, depth);
        const dec: ast.Dec = .{ .precision = @intCast(p_i), .scale = @intCast(sc_i) };
        const deepest = @max(child.depth(), @max(p_node.depth(), sc_node.depth()));
        const h = try ctx.checkHeight(deepest);
        if (child.meaning() == .null_only) {
            return .{ .literal = .{
                .meaning = .{ .decimal = .{ .precision = dec.precision, .scale = @intCast(dec.scale) } },
                .val = .null_const,
                .depth = h,
            } };
        }
        if (eval_table.bindFuncWith(.cast_dec, &.{child.operand()}, .{ .cast_dec = .{ .dec = dec, .lenient = lenient } })) |bound| {
            const ptr = try ctx.arena.create(BoundExpr);
            ptr.* = child;
            const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
            return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
        }
        return ctx.legacy(syn, depth);
    }

    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    if (kind == .text) return bindCastTextNode(ctx, syn, raw_args[0], lenient, depth);

    // String-literal temporal casts (`DATE '...'`, `TIMESTAMP '...'`, `TRY_CAST('...' AS DATE|TIMESTAMP)`).
    if ((kind == .date or kind == .timestamp) and raw_args[0].* == .string) {
        const h = try ctx.checkHeight(1);
        const is_date = kind == .date;
        const out_m: c.Meaning = if (is_date) .date else .{ .timestamp = .{ .unit = .micros, .utc = false } };
        if (parseTemporalLiteral(raw_args[0].string, is_date)) |ticks| {
            return .{ .literal = .{ .meaning = out_m, .val = .{ .int_const = ticks }, .depth = h } };
        }
        if (lenient) {
            return .{ .literal = .{ .meaning = out_m, .val = .null_const, .depth = h } };
        }
        return ctx.legacy(syn, depth);
    }

    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const h = try ctx.checkHeight(child.depth());

    if (child.meaning() == .null_only) {
        const null_m: c.Meaning = switch (kind) {
            .i8 => c.Meaning.int8,
            .i16 => c.Meaning.int16,
            .i32 => c.Meaning.int32,
            .i64 => c.Meaning.int64,
            .double => c.Meaning.float64,
            .date => .date,
            .timestamp => .{ .timestamp = .{ .unit = .micros, .utc = false } },
            .bool_ => .boolean,
            .dec, .text => unreachable,
        };
        return .{ .literal = .{ .meaning = null_m, .val = .null_const, .depth = h } };
    }

    const bound_opt: ?eval_table.BoundRule = switch (kind) {
        .i8 => eval_table.bindCastInt(child.operand(), .i8, lenient),
        .i16 => eval_table.bindCastInt(child.operand(), .i16, lenient),
        .i32 => eval_table.bindCastInt(child.operand(), .i32, lenient),
        .i64 => eval_table.bindCastInt(child.operand(), .i64, lenient),
        .double => eval_table.bindFuncWith(.cast_double, &.{child.operand()}, .{ .cast_double = .{ .lenient = lenient } }),
        .date => eval_table.bindCastTemporal(child.operand(), true, lenient),
        .timestamp => eval_table.bindCastTemporal(child.operand(), false, lenient),
        .bool_ => eval_table.bindFunc(.cast_bool, &.{child.operand()}),
        .dec, .text => unreachable,
    };

    if (bound_opt) |bound| {
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = child;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn parseTemporalLiteral(text: []const u8, is_date: bool) ?i64 {
    const lit = filters.parseDateTimeNs(std.mem.trim(u8, text, " \t")) catch return null;
    const m = calendar.momentFromNs(lit.ns, is_date) orelse return null;
    return if (is_date) m.days else m.days * std.time.us_per_day + m.micros;
}

fn bindIntervalLiteral(ctx: BindCtx, raw_args: []const *const syntax.Expr) anyerror!BoundExpr {
    _ = ctx;
    if (raw_args.len != 3) return error.IntervalNotSupported;
    var vals: [3]i64 = undefined;
    for (raw_args, &vals) |a, *dst| {
        if (a.* != .number or a.number.floating) return error.IntervalNotSupported;
        dst.* = std.fmt.parseInt(i64, a.number.token, 10) catch return error.IntervalNotSupported;
    }
    const months = std.math.cast(i32, vals[0]) orelse return error.IntervalNotSupported;
    const days = std.math.cast(i32, vals[1]) orelse return error.IntervalNotSupported;
    return .{ .literal = .{
        .meaning = .interval,
        .val = .{ .bytes_const = "" },
        .interval_lit = .{ .months = months, .days = days, .micros = vals[2] },
    } };
}

/// Mirror of `core/expr/parser.zig:integerArgument` for 1-arg `make_date(days)`:
/// accepts `i8`/`i16`/`i32`/`u8`/`u16` columns, `i32`-range literals, and arithmetic/CASE/COALESCE over them.
fn isIntegerArg(e: BoundExpr) bool {
    const m = e.meaning();
    if (m != .int or m.lane() != .int) return false;
    return switch (e) {
        .literal => |l| l.int_lit != null and std.math.cast(i32, l.int_lit.?) != null,
        .col => switch (m.int.bits) {
            8, 16 => true,
            32 => m.int.signed,
            else => false,
        },
        .call => |cl| {
            if (!eval_table.isBinArithRule(cl.bound)) return false;
            for (cl.args) |arg| if (!isIntegerArg(arg.*)) return false;
            return cl.args.len == 2;
        },
        .case_ => |cs| {
            for (cs.whens) |w| if (w.then) |th| if (th.meaning() != .null_only and !isIntegerArg(th.*)) return false;
            if (cs.else_) |el| if (el.meaning() != .null_only and !isIntegerArg(el.*)) return false;
            return true;
        },
        .coalesce => |co| {
            for (co.args) |arg| if (arg.meaning() != .null_only and !isIntegerArg(arg.*)) return false;
            return true;
        },
        .least_greatest, .concat_ws, .legacy => false,
    };
}

fn wrapCall1(ctx: BindCtx, bound: eval_table.BoundRule, child: BoundExpr, h: u32) anyerror!BoundExpr {
    const ptr = try ctx.arena.create(BoundExpr);
    ptr.* = child;
    const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
    return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
}

fn bindMakeDate(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len == 1) {
        const child = try bindNode(ctx, raw_args[0].*, depth + 1);
        if (!isIntegerArg(child)) return ctx.legacy(syn, depth);
        if (eval_table.bindFunc(.make_date, &.{child.operand()})) |bound| {
            const h = try ctx.checkHeight(child.depth());
            return wrapCall1(ctx, bound, child, h);
        }
        return ctx.legacy(syn, depth);
    }
    if (raw_args.len == 3) {
        const y = try bindNode(ctx, raw_args[0].*, depth + 1);
        const m = try bindNode(ctx, raw_args[1].*, depth + 1);
        const d = try bindNode(ctx, raw_args[2].*, depth + 1);
        const deepest = @max(y.depth(), @max(m.depth(), d.depth()));
        const h = try ctx.checkHeight(deepest);
        const args_arr = [_]BoundExpr{ y, m, d };
        var any_null = false;
        var all_cheap = true;
        for (args_arr) |a| {
            const am = a.meaning();
            if (am == .null_only) {
                any_null = true;
                continue;
            }
            if (am != .int or am.lane() != .int) return ctx.legacy(syn, depth);
            if (a != .literal and a != .col) all_cheap = false;
        }
        if (any_null and all_cheap) {
            return .{ .literal = .{ .meaning = .date, .val = .null_const, .depth = h } };
        }
        const ops = [_]Operand{
            if (y.meaning() == .null_only) .{ .meaning = c.Meaning.int64 } else y.operand(),
            if (m.meaning() == .null_only) .{ .meaning = c.Meaning.int64 } else m.operand(),
            if (d.meaning() == .null_only) .{ .meaning = c.Meaning.int64 } else d.operand(),
        };
        if (eval_table.bindFunc(.make_date, &ops)) |bound| {
            const yp = try ctx.arena.create(BoundExpr);
            const mp = try ctx.arena.create(BoundExpr);
            const dp = try ctx.arena.create(BoundExpr);
            yp.* = y;
            mp.* = m;
            dp.* = d;
            const args = try ctx.arena.dupe(*const BoundExpr, &.{ yp, mp, dp });
            return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
        }
        return ctx.legacy(syn, depth);
    }
    return ctx.legacy(syn, depth);
}

fn bindEpochMs(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const h = try ctx.checkHeight(child.depth());
    if (eval_table.bindToEpoch(child.operand(), .ms)) |bound| {
        return wrapCall1(ctx, bound, child, h);
    }
    if (eval_table.bindFunc(.epoch_ms, &.{child.operand()})) |bound| {
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindEpoch(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindFunc(.epoch, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindToEpochCall(ctx: BindCtx, syn: syntax.Expr, unit: calendar.EpochUnit, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindToEpoch(child.operand(), unit)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindDatePartOrTrunc(ctx: BindCtx, syn: syntax.Expr, func: ast.Func, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 or raw_args[0].* != .string) return ctx.legacy(syn, depth);
    const part_text = raw_args[0].string;
    if (func == .date_part and std.ascii.eqlIgnoreCase(part_text, "epoch")) {
        const child = try bindNode(ctx, raw_args[1].*, depth + 1);
        if (eval_table.bindFunc(.epoch, &.{child.operand()})) |bound| {
            const h = try ctx.checkHeight(@max(1, child.depth()));
            return wrapCall1(ctx, bound, child, h);
        }
        return ctx.legacy(syn, depth);
    }
    const part = ast.DatePart.parse(part_text) orelse return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[1].*, depth + 1);
    if (eval_table.bindFuncWith(func, &.{child.operand()}, .{ .date_part = part })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindDateDiff(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 or raw_args[0].* != .string) return ctx.legacy(syn, depth);
    const part = ast.DiffPart.parse(raw_args[0].string) orelse return ctx.legacy(syn, depth);
    const a = try bindNode(ctx, raw_args[1].*, depth + 1);
    const b = try bindNode(ctx, raw_args[2].*, depth + 1);
    if (eval_table.bindFuncWith(.date_diff, &.{ a.operand(), b.operand() }, .{ .diff_part = part })) |bound| {
        const h = try ctx.checkHeight(@max(1, @max(a.depth(), b.depth())));
        const ap = try ctx.arena.create(BoundExpr);
        const bp = try ctx.arena.create(BoundExpr);
        ap.* = a;
        bp.* = b;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ ap, bp });
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindDateName(ctx: BindCtx, syn: syntax.Expr, dow: bool, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindFuncWith(.date_name, &.{child.operand()}, .{ .date_name_dow = dow })) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindLastDay(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindFunc(.last_day, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindStrftime(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 or raw_args[1].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const cm = child.meaning();
    const ok = switch (cm) {
        .date, .int96 => true,
        .timestamp => |cl| cl.unit != .nanos,
        else => false,
    };
    if (!ok) return ctx.legacy(syn, depth);
    const utc = cm == .timestamp and cm.timestamp.utc;
    const fmt = calendar.Format.compile(ctx.arena, raw_args[1].string, utc) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidFormat => return error.TypeMismatch,
    };
    if (eval_table.bindFuncWith(.strftime, &.{child.operand()}, .{ .strftime = fmt })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn isTextOrBlobMeaning(m: c.Meaning) bool {
    return m == .text or m == .binary or m == .json;
}

fn parseIntLitArg(ctx: BindCtx, raw: *const syntax.Expr, depth: u32) anyerror!?i64 {
    const node = try bindNode(ctx, raw.*, depth + 1);
    if (node != .literal or node.literal.int_lit == null or node.meaning() != .int) return null;
    return std.math.cast(i64, node.literal.int_lit.?);
}

fn bindSimpleUnary(ctx: BindCtx, syn: syntax.Expr, func: ast.Func, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindFunc(func, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindDecode(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const h = try ctx.checkHeight(child.depth());
    if (child.meaning() == .null_only) {
        return .{ .literal = .{ .meaning = .text, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFunc(.decode, &.{child.operand()})) |bound| {
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindStrpos(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return ctx.legacy(syn, depth);
    const a0 = try bindNode(ctx, raw_args[0].*, depth + 1);
    const a0_null = a0.meaning() == .null_only;
    if (!a0_null and !isTextOrBlobMeaning(a0.meaning())) return ctx.legacy(syn, depth);
    if (raw_args[1].* == .null_) {
        const h = try ctx.checkHeight(@max(1, a0.depth()));
        return .{ .literal = .{ .meaning = c.Meaning.int64, .val = .null_const, .depth = h } };
    }
    if (raw_args[1].* != .string) return ctx.legacy(syn, depth);
    const h = try ctx.checkHeight(@max(1, a0.depth()));
    if (a0_null) {
        return .{ .literal = .{ .meaning = c.Meaning.int64, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFuncWith(.strpos, &.{a0.operand()}, .{ .str_lit = raw_args[1].string })) |bound| {
        return wrapCall1(ctx, bound, a0, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindStrTest(ctx: BindCtx, syn: syntax.Expr, st: ast.StrTest, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return ctx.legacy(syn, depth);
    const a0 = try bindNode(ctx, raw_args[0].*, depth + 1);
    const a0_null = a0.meaning() == .null_only;
    if (!a0_null and !isTextOrBlobMeaning(a0.meaning())) return ctx.legacy(syn, depth);
    const a1_null = raw_args[1].* == .null_;
    if (st == .contains and a0_null and a1_null) return error.TypeMismatch;
    if (!a1_null and raw_args[1].* != .string) return ctx.legacy(syn, depth);
    const h = try ctx.checkHeight(@max(1, a0.depth()));
    if (a0_null or a1_null) {
        return .{ .literal = .{ .meaning = .boolean, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFuncWith(.str_test, &.{a0.operand()}, .{ .str_test = .{ .kind = st, .needle = raw_args[1].string } })) |bound| {
        return wrapCall1(ctx, bound, a0, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindConcatWs(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len < 2 or raw_args[0].* != .string) return ctx.legacy(syn, depth);
    const sep = raw_args[0].string;
    const args = try ctx.arena.alloc(*const BoundExpr, raw_args.len - 1);
    var deepest: u32 = 1;
    var any_blob = false;
    for (raw_args[1..], args) |raw, *dst| {
        const b = try bindNode(ctx, raw.*, depth + 1);
        if (!isTextOrBlobMeaning(b.meaning())) return ctx.legacy(syn, depth);
        if (b.meaning() == .binary) any_blob = true;
        deepest = @max(deepest, b.depth());
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = b;
        dst.* = ptr;
    }
    const h = try ctx.checkHeight(deepest);
    return .{ .concat_ws = .{
        .meaning = if (any_blob) .{ .binary = .{} } else .text,
        .sep = sep,
        .args = args,
        .depth = h,
    } };
}

fn bindTextUnary(ctx: BindCtx, syn: syntax.Expr, tf: eval_table.TextFn, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindTextInt1(ctx: BindCtx, syn: syntax.Expr, kind: enum { left, right, repeat }, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const k = try parseIntLitArg(ctx, raw_args[1], depth) orelse return ctx.legacy(syn, depth);
    const tf: eval_table.TextFn = switch (kind) {
        .left => .{ .left = k },
        .right => .{ .right = k },
        .repeat => .{ .repeat = k },
    };
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindSubstring(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 and raw_args.len != 3) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const start = try parseIntLitArg(ctx, raw_args[1], depth) orelse return ctx.legacy(syn, depth);
    const len_opt: ?i64 = if (raw_args.len == 3)
        (try parseIntLitArg(ctx, raw_args[2], depth) orelse return ctx.legacy(syn, depth))
    else
        null;
    if (eval_table.bindTextFn(child.operand(), .{ .substring = .{ .start = start, .len = len_opt } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindReplace(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 or raw_args[1].* != .string or raw_args[2].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (eval_table.bindTextFn(child.operand(), .{ .replace = .{ .from = raw_args[1].string, .to = raw_args[2].string } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindPad(ctx: BindCtx, syn: syntax.Expr, is_left: bool, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 or raw_args[2].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const w = try parseIntLitArg(ctx, raw_args[1], depth) orelse return ctx.legacy(syn, depth);
    const tf: eval_table.TextFn = if (is_left)
        .{ .lpad = .{ .width = w, .pad = raw_args[2].string } }
    else
        .{ .rpad = .{ .width = w, .pad = raw_args[2].string } };
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindSplitPart(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 or raw_args[1].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const n = try parseIntLitArg(ctx, raw_args[2], depth) orelse return ctx.legacy(syn, depth);
    if (eval_table.bindTextFn(child.operand(), .{ .split_part = .{ .sep = raw_args[1].string, .n = n } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindRegexpReplace(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 and raw_args.len != 4) return ctx.legacy(syn, depth);
    if (raw_args[1].* != .string or raw_args[2].* != .string) return ctx.legacy(syn, depth);
    if (raw_args.len == 4 and raw_args[3].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (!isTextOrBlobMeaning(child.meaning())) return ctx.legacy(syn, depth);
    const re = try ctx.arena.create(regex.Replace);
    re.* = try .compile(ctx.arena, raw_args[1].string, raw_args[2].string, if (raw_args.len == 4) raw_args[3].string else "");
    if (eval_table.bindFuncWith(.regexp_replace, &.{child.operand()}, .{ .re_replace = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindRegexpExtract(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len < 2 or raw_args.len > 4 or raw_args[1].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (!isTextOrBlobMeaning(child.meaning())) return ctx.legacy(syn, depth);
    var group: u32 = 0;
    if (raw_args.len >= 3) {
        const g = try parseIntLitArg(ctx, raw_args[2], depth) orelse return ctx.legacy(syn, depth);
        if (g < 0 or g > 9) return ctx.legacy(syn, depth);
        group = @intCast(g);
    }
    if (raw_args.len == 4 and raw_args[3].* != .string) return ctx.legacy(syn, depth);
    const re = try ctx.arena.create(regex.Extract);
    re.* = try .compile(ctx.arena, raw_args[1].string, group, if (raw_args.len == 4) raw_args[3].string else "");
    if (eval_table.bindFuncWith(.regexp_extract, &.{child.operand()}, .{ .re_extract = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

fn bindRegexpMatches(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 and raw_args.len != 3) return ctx.legacy(syn, depth);
    if (raw_args[1].* != .string) return ctx.legacy(syn, depth);
    if (raw_args.len == 3 and raw_args[2].* != .string) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (!isTextOrBlobMeaning(child.meaning())) return ctx.legacy(syn, depth);
    const re = try ctx.arena.create(regex.Match);
    re.* = try .compile(ctx.arena, raw_args[1].string, if (raw_args.len == 3) raw_args[2].string else "");
    if (eval_table.bindFuncWith(.regexp_matches, &.{child.operand()}, .{ .re_match = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1(ctx, bound, child, h);
    }
    return ctx.legacy(syn, depth);
}

const MultiKind = enum { coalesce, least, greatest };

fn bindNumericUnary(
    ctx: BindCtx,
    syn: syntax.Expr,
    func: ast.Func,
    raw_args: []const *const syntax.Expr,
    extra: eval_table.CallExtra,
    depth: u32,
) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const cm = child.meaning();
    if (cm == .null_only) {
        const null_m: c.Meaning = switch (func) {
            .sign => c.Meaning.int8,
            .floor, .ceil, .sqrt, .math => c.Meaning.float64,
            else => return ctx.legacy(syn, depth),
        };
        const h = try ctx.checkHeight(child.depth());
        return .{ .literal = .{ .meaning = null_m, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFuncWith(func, &.{child.operand()}, extra)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = child;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindTrunc(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    if (child.meaning() == .null_only) {
        const h = try ctx.checkHeight(child.depth());
        return .{ .literal = .{ .meaning = c.Meaning.int64, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFuncWith(.trunc, &.{child.operand()}, .none)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = child;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindRound(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1 and raw_args.len != 2) return ctx.legacy(syn, depth);
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    var deepest = child.depth();
    var digits: i32 = 0;
    if (raw_args.len == 2) {
        const d_node = try bindNode(ctx, raw_args[1].*, depth + 1);
        deepest = @max(deepest, d_node.depth());
        if (d_node != .literal or d_node.literal.int_lit == null) return ctx.legacy(syn, depth);
        digits = std.math.cast(i32, d_node.literal.int_lit.?) orelse return ctx.legacy(syn, depth);
    }
    if (child.meaning() == .null_only) {
        if (digits < 0) return ctx.legacy(syn, depth);
        const h = try ctx.checkHeight(deepest);
        return .{ .literal = .{ .meaning = c.Meaning.int64, .val = .null_const, .depth = h } };
    }
    if (eval_table.bindFuncWith(.round, &.{child.operand()}, .{ .round_digits = digits })) |bound| {
        const h = try ctx.checkHeight(deepest);
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = child;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ptr});
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindAtan2(ctx: BindCtx, syn: syntax.Expr, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return ctx.legacy(syn, depth);
    const lhs = try bindNode(ctx, raw_args[0].*, depth + 1);
    const rhs = try bindNode(ctx, raw_args[1].*, depth + 1);
    const lm = lhs.meaning();
    const rm = rhs.meaning();
    const extra: eval_table.CallExtra = .{ .math_fn = .atan2 };
    if (lm == .null_only or rm == .null_only) {
        const other = if (lm == .null_only) rhs else lhs;
        const om = other.meaning();
        if (om != .null_only and (isUnsigned64(om) or (om != .int and om != .float and om != .decimal))) {
            return ctx.legacy(syn, depth);
        }
        const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
        if (other == .literal or other == .col) {
            return .{ .literal = .{ .meaning = c.Meaning.float64, .val = .null_const, .depth = h } };
        }
        const l_op: Operand = if (lm == .null_only) .{ .meaning = c.Meaning.float64 } else lhs.operand();
        const r_op: Operand = if (rm == .null_only) .{ .meaning = c.Meaning.float64 } else rhs.operand();
        if (eval_table.bindFuncWith(.math, &.{ l_op, r_op }, extra)) |bound| {
            const lp = try ctx.arena.create(BoundExpr);
            const rp = try ctx.arena.create(BoundExpr);
            lp.* = lhs;
            rp.* = rhs;
            const args = try ctx.arena.dupe(*const BoundExpr, &.{ lp, rp });
            return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
        }
        return ctx.legacy(syn, depth);
    }
    if (eval_table.bindFuncWith(.math, &.{ lhs.operand(), rhs.operand() }, extra)) |bound| {
        const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
        const lp = try ctx.arena.create(BoundExpr);
        const rp = try ctx.arena.create(BoundExpr);
        lp.* = lhs;
        rp.* = rhs;
        const args = try ctx.arena.dupe(*const BoundExpr, &.{ lp, rp });
        return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
    }
    return ctx.legacy(syn, depth);
}

fn bindCoalesceOrExtreme(
    ctx: BindCtx,
    syn: syntax.Expr,
    raw_args: []const *const syntax.Expr,
    kind: MultiKind,
    depth: u32,
) anyerror!BoundExpr {
    if (raw_args.len < 2) return ctx.legacy(syn, depth);
    var kept_ptrs: std.ArrayList(*const BoundExpr) = .empty;
    var kept_vals: std.ArrayList(BoundExpr) = .empty;
    var deepest: u32 = 0;
    for (raw_args) |raw| {
        const b = try bindNode(ctx, raw.*, depth + 1);
        deepest = @max(deepest, b.depth());
        if (b == .literal and b.literal.meaning == .null_only) continue;
        try kept_vals.append(ctx.arena, b);
        const p = try ctx.arena.create(BoundExpr);
        p.* = b;
        try kept_ptrs.append(ctx.arena, p);
    }
    if (kept_vals.items.len == 0) {
        return .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
    }
    if (kept_vals.items.len == 1) {
        const only = kept_vals.items[0];
        const m = only.meaning();
        if (m == .interval or isUnsigned64(m)) return ctx.legacy(syn, depth);
        if (kind != .coalesce and (m == .int96 or m == .boolean)) return ctx.legacy(syn, depth);
        return only;
    }
    const h = try ctx.checkHeight(deepest);
    const common = resolveCommonMeaning(kept_vals.items, kind != .coalesce) orelse return ctx.legacy(syn, depth);
    return switch (kind) {
        .coalesce => .{ .coalesce = .{ .meaning = common, .args = kept_ptrs.items, .depth = h } },
        .least => .{ .least_greatest = .{ .meaning = common, .is_greatest = false, .args = kept_ptrs.items, .depth = h } },
        .greatest => .{ .least_greatest = .{ .meaning = common, .is_greatest = true, .args = kept_ptrs.items, .depth = h } },
    };
}

fn literalFromAst(lit: ast.Literal) BoundExpr {
    return switch (lit) {
        .null_ => .{ .literal = .{ .meaning = .null_only, .val = .null_const } },
        .bool_ => |b| .{ .literal = .{ .meaning = .boolean, .val = .{ .bool_const = b } } },
        .str => |s| .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = s } } },
        .i64 => |v| .{ .literal = .{
            .meaning = if (std.math.cast(i32, v) != null) c.Meaning.int32 else c.Meaning.int64,
            .val = .{ .int_const = v },
            .int_lit = v,
        } },
        .i128 => |v| .{ .literal = .{
            .meaning = c.Meaning.int128,
            .val = .{ .wide_const = v },
            .int_lit = v,
        } },
        .f64 => |v| .{ .literal = .{
            .meaning = c.Meaning.float64,
            .val = .{ .double_const = v },
        } },
        .dec => |d| .{ .literal = .{
            .meaning = .{ .decimal = .{ .precision = d.spec.precision, .scale = @intCast(d.spec.scale) } },
            .val = if (d.spec.precision <= 18) .{ .int_const = @intCast(d.unscaled) } else .{ .wide_const = d.unscaled },
        } },
    };
}

fn negateLiteral(lit: BoundExpr.Literal) ?BoundExpr {
    switch (lit.meaning) {
        .int => if (isUnsigned64(lit.meaning)) return null,
        .decimal, .float, .null_only => {},
        else => return null,
    }
    return switch (lit.val) {
        .null_const => .{ .literal = lit },
        .int_const => |v| blk: {
            if (lit.meaning == .decimal) {
                break :blk .{ .literal = .{ .meaning = lit.meaning, .val = .{ .int_const = -v } } };
            }
            if (v == std.math.minInt(i64)) {
                const wide: i128 = -@as(i128, v);
                break :blk .{ .literal = .{ .meaning = c.Meaning.int128, .val = .{ .wide_const = wide }, .int_lit = wide } };
            }
            const nv = -v;
            break :blk .{ .literal = .{
                .meaning = if (std.math.cast(i32, nv) != null) c.Meaning.int32 else c.Meaning.int64,
                .val = .{ .int_const = nv },
                .int_lit = nv,
            } };
        },
        .wide_const => |v| blk: {
            if (lit.meaning == .decimal) {
                break :blk .{ .literal = .{ .meaning = lit.meaning, .val = .{ .wide_const = -v } } };
            }
            if (v == -@as(i128, std.math.minInt(i64))) {
                const nv: i64 = std.math.minInt(i64);
                break :blk .{ .literal = .{ .meaning = c.Meaning.int64, .val = .{ .int_const = nv }, .int_lit = nv } };
            }
            if (v == std.math.minInt(i128)) return null;
            const nv = -v;
            break :blk .{ .literal = .{ .meaning = c.Meaning.int128, .val = .{ .wide_const = nv }, .int_lit = nv } };
        },
        .double_const => |v| .{ .literal = .{ .meaning = c.Meaning.float64, .val = .{ .double_const = -v } } },
        .bool_const, .bytes_const, .column => null,
    };
}

fn isUnsigned64(m: c.Meaning) bool {
    return m == .int and m.int.bits == 64 and !m.int.signed;
}

fn decCompatOperand(e: BoundExpr, other_is_decimal: bool) Operand {
    if (other_is_decimal and e.meaning() == .int and e.meaning().lane() == .int and e != .col and e != .literal) {
        return .{ .meaning = c.Meaning.int64 };
    }
    return e.operand();
}

fn bindNullBinOp(op: ast.Op, lhs: BoundExpr, rhs: BoundExpr) ?c.Meaning {
    if (op == .concat) return null;
    const lm = lhs.meaning();
    const rm = rhs.meaning();
    const other = if (lm == .null_only) rm else lm;
    if (other == .null_only) {
        return if (op == .div) c.Meaning.float64 else c.Meaning.int64;
    }
    if (other == .date) {
        if (op == .add or (op == .sub and lm == .date)) return eval_table.date_arith_result_meaning;
        return null;
    }
    if (other != .int and other != .float and other != .decimal) return null;
    const other_expr = if (lm == .null_only) rhs else lhs;
    if (isUnsigned64(other)) {
        if (!other_expr.fromAgg()) return null;
        return switch (op) {
            .div => c.Meaning.float64,
            .add, .sub, .mul => c.Meaning.uint64,
            else => null,
        };
    }
    if (op == .div) return c.Meaning.float64;
    if (other == .float) return c.Meaning.float64;
    if (other == .decimal) {
        const d = other.decimal;
        const ds: ast.Dec = .{ .precision = d.precision, .scale = @intCast(d.scale) };
        const ns = ast.Dec.ofInt(10);
        const out_spec = switch (op) {
            .add, .sub => ast.Dec.addSub(ds, ns),
            .mul => ast.Dec.mul(ds, ns) catch return null,
            .intdiv => return c.Meaning.float64,
            .mod => ast.Dec.mod(ds, ns) orelse return c.Meaning.float64,
            else => return null,
        };
        return .{ .decimal = .{ .precision = out_spec.precision, .scale = @intCast(out_spec.scale) } };
    }
    return other;
}

fn decSpecForCommon(e: BoundExpr) ?ast.Dec {
    return switch (e.meaning()) {
        .decimal => |d| .{ .precision = d.precision, .scale = @intCast(d.scale) },
        .int => |i| blk: {
            if (i.bits == 64 and !i.signed) {
                break :blk if (e.fromAgg()) ast.Dec.ofInt(20) else null;
            }
            if (e != .col and e != .literal and i.bits <= 64) break :blk ast.Dec.ofInt(19);
            if (i.bits <= 32) break :blk ast.Dec.ofInt(10);
            if (i.bits == 64) break :blk ast.Dec.ofInt(19);
            if (i.bits == 128) break :blk ast.Dec.ofInt(38);
            break :blk null;
        },
        else => null,
    };
}

/// Resolve the common result `c.Meaning` across non-NULL branches of `CASE`, `COALESCE`, or `LEAST`/`GREATEST`.
/// Returns null if the combination is invalid or requires legacy temporal/INT96 promotion (caller falls back to `.legacy`).
fn resolveCommonMeaning(branches: []const BoundExpr, reject_bool: bool) ?c.Meaning {
    var has_any = false;
    var has_bool = false;
    var has_str = false;
    var has_num = false;
    var has_float = false;
    var all_f32 = true;
    var has_dec = false;
    var has_wide_int = false;
    var has_u64 = false;
    var first_temporal: ?c.Meaning = null;

    var has_uuid = false;
    var has_binary = false;
    var fixed_len: ?u32 = null;
    var all_same_fixed = true;

    for (branches) |b| {
        const m = b.meaning();
        if (m == .null_only) continue;
        has_any = true;
        if (m == .interval or m == .int96 or (isUnsigned64(m) and !b.fromAgg())) return null;
        switch (m) {
            .boolean => {
                if (reject_bool) return null;
                has_bool = true;
            },
            .text, .json => {
                has_str = true;
                all_same_fixed = false;
            },
            .binary => |bin| {
                has_str = true;
                has_binary = true;
                if (bin.fixed_len) |fl| {
                    if (fixed_len) |prev| {
                        if (prev != fl) all_same_fixed = false;
                    } else fixed_len = fl;
                } else all_same_fixed = false;
            },
            .uuid => {
                has_str = true;
                has_uuid = true;
            },
            .date, .time, .timestamp => {
                if (first_temporal) |ft| {
                    if (!ft.eql(m)) return null;
                } else first_temporal = m;
            },
            .int => |i| {
                has_num = true;
                all_f32 = false;
                if (i.bits == 64 and !i.signed) {
                    has_u64 = true;
                } else if (i.bits > 64) {
                    has_wide_int = true;
                }
            },
            .decimal => {
                has_num = true;
                has_dec = true;
                all_f32 = false;
            },
            .float => |fl| {
                if (fl == .f16) return null;
                has_num = true;
                has_float = true;
                if (fl != .f32) all_f32 = false;
            },
            .null_only, .int96, .interval => unreachable,
        }
    }

    if (!has_any) return null;
    const kinds: u8 = @as(u8, @intFromBool(has_bool)) +
        @intFromBool(has_str) +
        @intFromBool(has_num) +
        @intFromBool(first_temporal != null);
    if (kinds != 1) return null;

    if (has_bool) return .boolean;
    if (first_temporal) |ft| return ft;
    if (has_str) {
        if (has_uuid) {
            // UUID only mixes with UUID.
            for (branches) |b| {
                const m = b.meaning();
                if (m != .null_only and m != .uuid) return null;
            }
            return .uuid;
        }
        if (has_binary) {
            return .{ .binary = .{ .fixed_len = if (all_same_fixed) fixed_len else null } };
        }
        return .text;
    }

    // Numeric common type.
    if (has_float) {
        return if (all_f32) c.Meaning.float32 else c.Meaning.float64;
    }
    if (has_dec) {
        var acc: ?ast.Dec = null;
        for (branches) |b| {
            if (b.meaning() == .null_only) continue;
            const spec = decSpecForCommon(b) orelse return null;
            acc = if (acc) |a| ast.Dec.common(a, spec) else spec;
        }
        const final = acc orelse return null;
        return .{ .decimal = .{ .precision = final.precision, .scale = @intCast(final.scale) } };
    }
    if (has_wide_int) return c.Meaning.int128;
    if (has_u64) {
        var common_u: ast.IntType = .u64;
        for (branches) |b| {
            if (b.meaning() == .null_only) continue;
            if (b == .literal and b.literal.int_lit != null) {
                const v = b.literal.int_lit.?;
                if (!common_u.holds(v)) common_u = ast.IntType.combine(common_u, ast.IntType.ofValue(v));
            } else if (ast.IntType.ofMeaning(b.meaning())) |it| {
                common_u = ast.IntType.combine(common_u, it);
            } else return null;
        }
        return eval_table.meaningOfIntType(common_u);
    }

    // Narrow / 64-bit integer common type (same literal-fitting rule as `parser.zig:IntBranches`).
    var common_ty: ?ast.IntType = null;
    var has_typed = false;
    var lit_min: i128 = std.math.maxInt(i128);
    var lit_max: i128 = std.math.minInt(i128);
    var exact_ok = true;
    for (branches) |b| {
        if (b.meaning() == .null_only) continue;
        if (b == .literal and b.literal.int_lit != null) {
            const v = b.literal.int_lit.?;
            lit_min = @min(lit_min, v);
            lit_max = @max(lit_max, v);
        } else {
            const it = ast.IntType.ofMeaning(b.meaning()) orelse {
                exact_ok = false;
                continue;
            };
            common_ty = if (has_typed) commonSignedInt(common_ty, it) else it;
            has_typed = true;
            if (common_ty == null) exact_ok = false;
        }
    }
    if (exact_ok) {
        if (lit_min <= lit_max) {
            if (!has_typed) {
                common_ty = commonSignedInt(ast.IntType.ofValue(lit_min), ast.IntType.ofValue(lit_max));
            } else if (common_ty) |*ct| {
                if (!ct.holds(lit_min)) common_ty = commonSignedInt(ct.*, ast.IntType.ofValue(lit_min));
                if (common_ty) |ct2| if (!ct2.holds(lit_max)) {
                    common_ty = commonSignedInt(ct2, ast.IntType.ofValue(lit_max));
                };
            }
        }
        if (common_ty) |ct| return eval_table.meaningOfIntType(ct);
    }
    return c.Meaning.int64;
}

fn commonSignedInt(a: ?ast.IntType, b: ?ast.IntType) ?ast.IntType {
    const x = a orelse return null;
    const y = b orelse return null;
    if (x == y) return x;
    const signed_max = @backingInt(ast.IntType.i128);
    if (@backingInt(x) > signed_max or @backingInt(y) > signed_max) return null;
    return if (@backingInt(x) > @backingInt(y)) x else y;
}
