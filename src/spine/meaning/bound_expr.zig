//! Typed expression tree (`BoundExpr`), native tile filter tree (`BoundFilter`), and direct binder from
//! `core/expr/syntax.zig` (and `core/filter/ast.zig` filter leaves).
//!
//! Every expression and filter binds directly into native `c.Meaning` + `eval_table.BoundRule` with zero fallback
//! to `core/expr/eval.zig` or `core/filter/eval.zig`.
const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const calendar = @import("../../core/expr/calendar.zig");
const regex = @import("../../core/expr/regex.zig");
const syntax = @import("../../core/expr/syntax.zig");
const Rules = @import("../../core/rules.zig").Rules;
const filters = @import("../../core/filter/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const resolver_mod = @import("../../core/resolver.zig");
const Diag = @import("../../core/diag.zig").Diag;
const why = @import("why.zig");
const eval_table = @import("eval_table.zig");

const Operand = eval_table.Operand;
const Val = eval_table.Val;

/// Tile-native filter AST: identical to `core/filter/ast.Filter` for column/composite leaves, with every
/// expression leaf (`expr`, `expr_like`, `expr_in`, `expr_null_check`) bound into `*const BoundExpr`.
pub const BoundFilter = union(enum) {
    int32: filter_ast.Leaf(i32),
    int64: filter_ast.Leaf(i64),
    uint64: filter_ast.Leaf(u64),
    float: filter_ast.Leaf(f32),
    double: filter_ast.Leaf(f64),
    decimal: filter_ast.Leaf(i128),
    string: filter_ast.Leaf([]const u8),
    boolean: filter_ast.Leaf(bool),
    null_check: filter_ast.NullCheck,
    like: filter_ast.LikeMatch,
    and_filter: Composite,
    or_filter: Composite,
    expr: ExprCompare,
    expr_like: ExprLike,
    expr_in: *const ExprIn,
    expr_null_check: ExprNullCheck,

    pub const Composite = struct {
        children: []const BoundFilter,
        in_set: @FieldType(filter_ast.Composite, "in_set") = null,
        null_member: bool = false,

        pub fn neverTrue(self: Composite, conjunction: bool) bool {
            return self.null_member and (conjunction or self.children.len == 0);
        }
    };

    pub const ExprCompare = struct {
        op: filter_ast.Operator,
        left: *const BoundExpr,
        right: *const BoundExpr,
        float32: bool,
    };

    pub const ExprLike = struct {
        expr: *const BoundExpr,
        kind: filter_ast.LikeKind,
        operand: []const u8,
        negate: bool,
        fold: bool,
    };

    pub const ExprNullCheck = struct {
        expr: *const BoundExpr,
        is_not: bool,
    };

    pub const ExprIn = struct {
        expr: *const BoundExpr,
        negated: bool,
        null_member: bool,
        probe: filter_ast.ExprIn.Probe,
    };
};

pub const BoundExpr = union(enum) {
    literal: Literal,
    col: Col,
    call: Call,
    case_: Case,
    coalesce: Coalesce,
    least_greatest: LeastGreatest,
    concat_ws: ConcatWs,
    /// Evaluates every child on active rows (propagating deterministic errors) and then yields typed NULL.
    eval_and_null: EvalAndNull,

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
        cond: BoundFilter,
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

    pub const EvalAndNull = struct {
        meaning: c.Meaning,
        children: []const *const BoundExpr,
        depth: u32,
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
            .eval_and_null => |en| en.meaning,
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
            .literal => false,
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
            .eval_and_null => |en| for (en.children) |arg| {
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
            .eval_and_null => |en| en.depth,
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
            .eval_and_null => true,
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
            .eval_and_null => |en| for (en.children) |arg| {
                if (arg.involvesFloat()) break true;
            } else false,
        };
    }
};

const BindCtx = struct {
    arena: std.mem.Allocator,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: Rules,
    diag: ?*Diag,
    post_agg: []const bool = &.{},

    fn checkHeight(self: BindCtx, child_max: u32) error{ExpressionTooDeep}!u32 {
        const h = 1 + child_max;
        if (h > self.rules.limits.recursion) return error.ExpressionTooDeep;
        return h;
    }

    /// The values that `syn`, which is at `depth`, puts together.
    fn meetBelow(self: BindCtx, to: *std.ArrayList(why.Unfit), syn: syntax.Expr, depth: u32) !void {
        switch (syn) {
            .null_, .bool_, .string, .number, .column => {},
            .plus => |inner| {
                var signed = inner;
                while (signed.* == .plus) signed = signed.plus;
                try self.meet(to, signed, depth);
            },
            .negate, .cast_text => |inner| try self.meet(to, inner, depth + 1),
            .binary => |b| for ([_]*const syntax.Expr{ b.left, b.right }) |side| try self.meet(to, side, depth + 1),
            .call => |call| for (call.args) |arg| try self.meet(to, arg, depth + 1),
            .case_ => |cs| {
                for (cs.whens) |when| if (when.then) |then| try self.meet(to, then, depth + 1);
                if (cs.else_) |last| try self.meet(to, last, depth + 1);
            },
        }
    }

    fn meet(self: BindCtx, to: *std.ArrayList(why.Unfit), syn: *const syntax.Expr, depth: u32) !void {
        const bound = try bindNode(self, syn.*, depth);
        try to.append(self.arena, .{ .meaning = bound.meaning(), .text = if (syn.* == .string) syn.string else null });
    }
};

const bind_levels_per_group: u32 = 3;

fn hasPostAgg(post_agg: []const bool) bool {
    for (post_agg) |f| if (f) return true;
    return false;
}

fn isPostAggFallbackErr(err: anyerror) bool {
    return err == error.Unsigned64Operand or err == error.TypeMismatch;
}

/// Bind `pred` into a tile-native `BoundFilter` (supporting post-aggregate `UINT64` and `round(int, neg)` leaves
/// directly without a separate predicate representation).
pub fn bindPredicate(
    arena: std.mem.Allocator,
    pred: syntax.Predicate,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: Rules,
    diag: ?*Diag,
    post_agg: []const bool,
) anyerror!BoundFilter {
    const ctx: BindCtx = .{
        .arena = arena,
        .sr = sr,
        .read_meanings = read_meanings,
        .rules = rules,
        .diag = diag,
        .post_agg = post_agg,
    };
    return bindPredicateAt(ctx, pred, 0);
}

fn bindPredicateAt(ctx: BindCtx, pred: syntax.Predicate, depth: u32) anyerror!BoundFilter {
    if (depth > ctx.rules.limits.filter_group * bind_levels_per_group) return error.FilterTooDeep;
    if (!hasPostAgg(ctx.post_agg)) {
        const bound = try filters.bindSyntaxInWith(ctx.arena, pred, ctx.sr.resolver(), ctx.rules, ctx.diag, depth / bind_levels_per_group);
        return bindFilter(ctx.arena, bound, ctx.read_meanings);
    }
    switch (pred) {
        .and_, .or_ => |terms| {
            if (terms.len == 0) return error.BadOperator;
            const children = try ctx.arena.alloc(BoundFilter, terms.len);
            for (terms, children) |term, *dst| dst.* = try bindPredicateAt(ctx, term, depth + 1);
            return joinBoundFilter(ctx.arena, pred == .and_, children);
        },
        .not_ => |inner| return negateBoundFilter(ctx.arena, try bindPredicateAt(ctx, inner.*, depth + 1)),
        else => {},
    }
    const saved_diag: ?Diag = if (ctx.diag) |d| d.* else null;
    if (filters.bindSyntaxInWith(ctx.arena, pred, ctx.sr.resolver(), ctx.rules, ctx.diag, depth / bind_levels_per_group)) |bound| {
        return bindFilter(ctx.arena, bound, ctx.read_meanings);
    } else |err| {
        const is_expr_leaf = switch (pred) {
            .expr_compare, .expr_null_check, .expr_in, .expr_like => true,
            else => false,
        };
        if (!is_expr_leaf or !isPostAggFallbackErr(err)) return err;
        if (ctx.diag) |d| d.* = saved_diag.?;
    }
    const level = depth / bind_levels_per_group + 1;
    return switch (pred) {
        .expr_compare => |x| blk: {
            const l = try bindNode(ctx, x.left.*, level);
            const r = try bindNode(ctx, x.right.*, level);
            const is_f32 = if (x.left.* == .null_ or x.right.* == .null_) false else try checkExprCompare(ctx.diag, x.op, l, r);
            const lp = try ctx.arena.create(BoundExpr);
            const rp = try ctx.arena.create(BoundExpr);
            lp.* = l;
            rp.* = r;
            break :blk .{ .expr = .{ .op = x.op, .left = lp, .right = rp, .float32 = is_f32 } };
        },
        .expr_null_check => |nc| blk: {
            const ep = try ctx.arena.create(BoundExpr);
            ep.* = try bindNode(ctx, nc.expr.*, level);
            break :blk .{ .expr_null_check = .{ .expr = ep, .is_not = nc.is_not } };
        },
        .expr_in => |il| blk: {
            if (il.values.len == 0) return error.BadValue;
            const lhs = try bindNode(ctx, il.expr.*, level);
            const lp = try ctx.arena.create(BoundExpr);
            lp.* = lhs;
            const op: filter_ast.Operator = if (il.negate) .NotEq else .Eq;
            const children = try ctx.arena.alloc(BoundFilter, il.values.len);
            for (il.values, children) |val, *dst| {
                const bm = try bindNode(ctx, val, level);
                const is_f32 = if (il.expr.* == .null_ or val == .null_) false else try checkExprCompare(ctx.diag, op, lhs, bm);
                const rp = try ctx.arena.create(BoundExpr);
                rp.* = bm;
                dst.* = .{ .expr = .{ .op = op, .left = lp, .right = rp, .float32 = is_f32 } };
            }
            if (children.len == 1) break :blk children[0];
            const comp: BoundFilter.Composite = .{ .children = children };
            break :blk if (il.negate) .{ .and_filter = comp } else .{ .or_filter = comp };
        },
        .expr_like => |lk| blk: {
            const e = try bindNode(ctx, lk.expr.*, level);
            if (lk.expr.* != .null_ and e.meaning() != .text and e.meaning() != .null_only) return error.UnsupportedType;
            const dummy_str: syntax.Expr = .{ .string = "''" };
            const dummy_pred: syntax.Predicate = .{ .expr_like = .{
                .expr = &dummy_str,
                .pattern = lk.pattern,
                .negate = lk.negate,
                .fold = lk.fold,
            } };
            const parsed = try filters.bindSyntaxInWith(ctx.arena, dummy_pred, ctx.sr.resolver(), ctx.rules, ctx.diag, depth / bind_levels_per_group);
            const ep = try ctx.arena.create(BoundExpr);
            ep.* = e;
            if (lk.expr.* == .null_ or parsed == .or_filter) {
                const np = try ctx.arena.create(BoundExpr);
                np.* = .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
                break :blk .{ .expr = .{ .op = .Eq, .left = ep, .right = np, .float32 = false } };
            }
            break :blk switch (parsed) {
                .expr_like => |bl| .{ .expr_like = .{
                    .expr = ep,
                    .kind = bl.kind,
                    .operand = bl.operand,
                    .negate = bl.negate,
                    .fold = bl.fold,
                } },
                else => unreachable,
            };
        },
        else => unreachable,
    };
}

fn checkExprCompare(diag: ?*Diag, op: filter_ast.Operator, l: BoundExpr, r: BoundExpr) error{TypeMismatch}!bool {
    const lm = l.meaning();
    const rm = r.meaning();
    if (lm == .null_only or rm == .null_only) return false;
    if (lm == .boolean and rm == .boolean) return false;
    if ((lm == .text and rm == .text) or (lm == .binary and rm == .binary) or (lm == .uuid and rm == .uuid)) return false;
    // Only whether the bytes are the same. The parser has let nothing else through.
    if (op == .Eq or op == .NotEq) if ((lm == .uuid and rm == .binary) or (lm == .binary and rm == .uuid)) return false;
    const l_num = lm == .int or lm == .float or lm == .decimal;
    const r_num = rm == .int or rm == .float or rm == .decimal;
    if (l_num and r_num) {
        const l_f32 = lm == .float and lm.float == .f32;
        const r_f32 = rm == .float and rm.float == .f32;
        return l_f32 and r_f32;
    }
    if (lm == .date and rm == .date) return false;
    if (lm == .timestamp and rm == .timestamp and lm.timestamp.unit == rm.timestamp.unit and lm.timestamp.utc == rm.timestamp.utc) return false;
    if (lm == .time and rm == .time and lm.time.unit == rm.time.unit) return false;
    return why.incomparable(diag, op, lm, rm);
}

fn joinBoundFilter(arena: std.mem.Allocator, conjunction: bool, operands: []const BoundFilter) std.mem.Allocator.Error!BoundFilter {
    if (operands.len == 1) return operands[0];
    var flat: std.ArrayList(BoundFilter) = .empty;
    for (operands) |o| {
        const same: ?BoundFilter.Composite = switch (o) {
            .and_filter => |comp| if (conjunction and comp.in_set == null and !comp.null_member) comp else null,
            .or_filter => |comp| if (!conjunction and comp.in_set == null and !comp.null_member) comp else null,
            else => null,
        };
        if (same) |comp| try flat.appendSlice(arena, comp.children) else try flat.append(arena, o);
    }
    const comp: BoundFilter.Composite = .{ .children = try flat.toOwnedSlice(arena) };
    return if (conjunction) .{ .and_filter = comp } else .{ .or_filter = comp };
}

fn negateBoundFilter(arena: std.mem.Allocator, f: BoundFilter) anyerror!BoundFilter {
    return switch (f) {
        inline .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean => |l, tag| blk: {
            var out = l;
            out.op = l.op.negate();
            break :blk @unionInit(BoundFilter, @tagName(tag), out);
        },
        .null_check => |nc| .{ .null_check = .{ .col_idx = nc.col_idx, .is_not = !nc.is_not } },
        .like => |m| .{ .like = .{ .col_idx = m.col_idx, .kind = m.kind, .operand = m.operand, .negate = !m.negate, .fold = m.fold } },
        .expr => |e| .{ .expr = .{ .op = e.op.negate(), .left = e.left, .right = e.right, .float32 = e.float32 } },
        .expr_like => |m| .{ .expr_like = .{ .expr = m.expr, .kind = m.kind, .operand = m.operand, .negate = !m.negate, .fold = m.fold } },
        .expr_in => |e| blk: {
            const out = try arena.create(BoundFilter.ExprIn);
            out.* = .{
                .expr = e.expr,
                .negated = !e.negated,
                .null_member = e.null_member,
                .probe = e.probe,
            };
            break :blk .{ .expr_in = out };
        },
        .expr_null_check => |m| .{ .expr_null_check = .{ .expr = m.expr, .is_not = !m.is_not } },
        .and_filter, .or_filter => |comp| blk: {
            const children = try arena.alloc(BoundFilter, comp.children.len);
            for (comp.children, children) |child, *dst| dst.* = try negateBoundFilter(arena, child);
            const flipped: BoundFilter.Composite = .{
                .children = children,
                .in_set = if (comp.in_set) |s| try s.negate(arena) else null,
                .null_member = comp.null_member,
            };
            break :blk if (f == .and_filter) .{ .or_filter = flipped } else .{ .and_filter = flipped };
        },
    };
}

/// Bind `syn` directly into a typed `BoundExpr`.
pub fn bindSyntax(
    arena: std.mem.Allocator,
    syn: syntax.Expr,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: Rules,
    diag: ?*Diag,
) anyerror!BoundExpr {
    return bindSyntaxWith(arena, syn, sr, read_meanings, rules, diag, &.{});
}

pub fn bindSyntaxWith(
    arena: std.mem.Allocator,
    syn: syntax.Expr,
    sr: *const resolver_mod.SchemaResolver,
    read_meanings: []const c.Meaning,
    rules: Rules,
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
    if (isIntervalLit(res)) return noteTypes(ctx, syn, 0, error.IntervalNotSupported);
    return res;
}

/// Convert a `core/filter/ast.Filter` (from `core/filter/parser.zig`) into a tile-native `BoundFilter`.
pub fn bindFilter(
    arena: std.mem.Allocator,
    f: filter_ast.Filter,
    read_meanings: []const c.Meaning,
) anyerror!BoundFilter {
    return switch (f) {
        .int32 => |l| .{ .int32 = l },
        .int64 => |l| .{ .int64 = l },
        .uint64 => |l| .{ .uint64 = l },
        .float => |l| .{ .float = l },
        .double => |l| .{ .double = l },
        .decimal => |l| .{ .decimal = l },
        .string => |l| .{ .string = l },
        .boolean => |l| .{ .boolean = l },
        .null_check => |nc| .{ .null_check = nc },
        .like => |lk| .{ .like = lk },
        .and_filter => |comp| .{ .and_filter = try bindComposite(arena, comp, read_meanings) },
        .or_filter => |comp| .{ .or_filter = try bindComposite(arena, comp, read_meanings) },
        .expr => |ec| blk: {
            const lp = try arena.create(BoundExpr);
            const rp = try arena.create(BoundExpr);
            lp.* = try fromAstExpr(arena, ec.left.*, read_meanings);
            rp.* = try fromAstExpr(arena, ec.right.*, read_meanings);
            const l_lane = ec.left.typeOf();
            const r_lane = ec.right.typeOf();
            const l_f32 = ec.left.float32() != .none;
            const r_f32 = ec.right.float32() != .none;
            const is_f32 = (l_lane == .f64 or r_lane == .f64) and
                (l_lane != .f64 or l_f32) and
                (r_lane != .f64 or r_f32);
            break :blk .{ .expr = .{ .op = ec.op, .left = lp, .right = rp, .float32 = is_f32 } };
        },
        .expr_like => |el| blk: {
            const ep = try arena.create(BoundExpr);
            ep.* = try fromAstExpr(arena, el.expr.*, read_meanings);
            break :blk .{ .expr_like = .{
                .expr = ep,
                .kind = el.kind,
                .operand = el.operand,
                .negate = el.negate,
                .fold = el.fold,
            } };
        },
        .expr_null_check => |enc| blk: {
            const ep = try arena.create(BoundExpr);
            ep.* = try fromAstExpr(arena, enc.expr.*, read_meanings);
            break :blk .{ .expr_null_check = .{ .expr = ep, .is_not = enc.is_not } };
        },
        .expr_in => |ei| blk: {
            const ep = try arena.create(BoundExpr);
            ep.* = try fromAstExpr(arena, ei.expr.*, read_meanings);
            const out = try arena.create(BoundFilter.ExprIn);
            out.* = .{
                .expr = ep,
                .negated = ei.negated,
                .null_member = ei.null_member,
                .probe = ei.probe,
            };
            break :blk .{ .expr_in = out };
        },
        .lookup => error.UnsupportedType,
    };
}

fn bindComposite(
    arena: std.mem.Allocator,
    comp: filter_ast.Composite,
    read_meanings: []const c.Meaning,
) anyerror!BoundFilter.Composite {
    const children = try arena.alloc(BoundFilter, comp.children.len);
    for (comp.children, children) |child, *dst| {
        dst.* = try bindFilter(arena, child, read_meanings);
    }
    return .{
        .children = children,
        .in_set = comp.in_set,
        .null_member = comp.null_member,
    };
}

fn timeUnitOfTemporal(t: ast.Temporal) ?c.Meaning.TimeUnit {
    return switch (t) {
        .time_ms => .millis,
        .time_us => .micros,
        .time_ns => .nanos,
        else => null,
    };
}

fn meaningFromAstExpr(e: ast.Expr) !c.Meaning {
    var m = try e.meaning();
    if (m == .int and m.lane() == .int) {
        const it: ?ast.IntType = switch (e) {
            .binop => |b| b.int,
            .call => |cl| cl.int,
            .case_ => |cs| cs.int,
            else => null,
        };
        if (it) |narrow| m = eval_table.meaningOfIntType(narrow);
    }
    return m;
}

/// Convert an already-bound `core/expr/ast.Expr` (from `core/filter/parser.zig` filter leaves) into `BoundExpr`.
pub fn fromAstExpr(
    arena: std.mem.Allocator,
    e: ast.Expr,
    read_meanings: []const c.Meaning,
) anyerror!BoundExpr {
    switch (e) {
        .literal => |lit| return literalFromAst(lit),
        .col_ref => |cr| {
            if (cr.col_idx >= read_meanings.len) return error.UnknownColumn;
            return .{ .col = .{ .local = cr.col_idx, .meaning = read_meanings[cr.col_idx] } };
        },
        .binop => |b| {
            if (b.op == .neg) {
                const rhs = try fromAstExpr(arena, b.right.*, read_meanings);
                if (rhs == .literal) {
                    return negateLiteral(rhs.literal) orelse return error.TypeMismatch;
                }
                const bound = eval_table.bindUnary(.neg, rhs.operand()) orelse return error.TypeMismatch;
                const rp = try arena.create(BoundExpr);
                rp.* = rhs;
                return .{ .call = .{ .bound = bound, .args = try arena.dupe(*const BoundExpr, &.{rp}), .depth = b.depth } };
            }
            const lhs = try fromAstExpr(arena, b.left.*, read_meanings);
            const rhs = try fromAstExpr(arena, b.right.*, read_meanings);
            const lm = lhs.meaning();
            const rm = rhs.meaning();
            if (lm == .null_only or rm == .null_only) {
                const res_m = try meaningFromAstExpr(e);
                return makeEvalOrNull(arena, res_m, &.{ lhs, rhs }, b.depth);
            }
            const l_op = decCompatOperand(lhs, rm == .decimal);
            const r_op = decCompatOperand(rhs, lm == .decimal);
            const bound = eval_table.bindBinOp(b.op, l_op, r_op) orelse return error.TypeMismatch;
            const lp = try arena.create(BoundExpr);
            const rp = try arena.create(BoundExpr);
            lp.* = lhs;
            rp.* = rhs;
            return .{ .call = .{ .bound = bound, .args = try arena.dupe(*const BoundExpr, &.{ lp, rp }), .depth = b.depth } };
        },
        .case_ => |cs| return fromAstCase(arena, cs, read_meanings),
        .call => |call| return fromAstCall(arena, e, call, read_meanings),
    }
}

noinline fn fromAstCase(
    arena: std.mem.Allocator,
    cs: ast.Case,
    read_meanings: []const c.Meaning,
) anyerror!BoundExpr {
    const whens = try arena.alloc(BoundExpr.When, cs.whens.len);
    var branch_list: std.ArrayList(BoundExpr) = .empty;
    for (cs.whens, whens) |w, *dst| {
        const cond = try bindFilter(arena, w.cond, read_meanings);
        const then_ptr: ?*const BoundExpr = if (w.then) |th| blk: {
            const b_th = try fromAstExpr(arena, th.*, read_meanings);
            try branch_list.append(arena, b_th);
            const p = try arena.create(BoundExpr);
            p.* = b_th;
            break :blk p;
        } else null;
        dst.* = .{ .cond = cond, .then = then_ptr };
    }
    const else_ptr: ?*const BoundExpr = if (cs.else_) |el| blk: {
        const b_el = try fromAstExpr(arena, el.*, read_meanings);
        try branch_list.append(arena, b_el);
        const p = try arena.create(BoundExpr);
        p.* = b_el;
        break :blk p;
    } else null;
    const common = try resolveCommonMeaning(branch_list.items, false, true);
    return .{ .case_ = .{ .meaning = common, .whens = whens, .else_ = else_ptr, .depth = cs.depth } };
}

noinline fn fromAstCall(
    arena: std.mem.Allocator,
    e: ast.Expr,
    call: ast.Call,
    read_meanings: []const c.Meaning,
) anyerror!BoundExpr {
    switch (call.func) {
        .coalesce, .least, .greatest => {
            const args = try arena.alloc(*const BoundExpr, call.args.len);
            var vals: std.ArrayList(BoundExpr) = .empty;
            for (call.args, args) |raw, *dst| {
                const b_arg = try fromAstExpr(arena, raw.*, read_meanings);
                try vals.append(arena, b_arg);
                const p = try arena.create(BoundExpr);
                p.* = b_arg;
                dst.* = p;
            }
            const common = try resolveCommonMeaning(vals.items, call.func != .coalesce, false);
            return switch (call.func) {
                .coalesce => .{ .coalesce = .{ .meaning = common, .args = args, .depth = call.depth } },
                .least => .{ .least_greatest = .{ .meaning = common, .is_greatest = false, .args = args, .depth = call.depth } },
                .greatest => .{ .least_greatest = .{ .meaning = common, .is_greatest = true, .args = args, .depth = call.depth } },
                else => unreachable,
            };
        },
        .concat_ws => {
            const sep = call.args[0].literal.str;
            const args = try arena.alloc(*const BoundExpr, call.args.len - 1);
            for (call.args[1..], args) |raw, *dst| {
                const p = try arena.create(BoundExpr);
                p.* = try fromAstExpr(arena, raw.*, read_meanings);
                dst.* = p;
            }
            return .{ .concat_ws = .{
                .meaning = try meaningFromAstExpr(e),
                .sep = sep,
                .args = args,
                .depth = call.depth,
            } };
        },
        .make_timestamp => {
            const out_m: c.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } };
            if (call.lenient) {
                return .{ .literal = .{ .meaning = out_m, .val = .null_const, .depth = call.depth } };
            }
            return .{ .literal = .{ .meaning = out_m, .val = .{ .int_const = call.args[0].literal.i64 }, .depth = call.depth } };
        },
        .make_date => {
            if (call.args.len == 1) {
                if (call.lenient) {
                    return .{ .literal = .{ .meaning = .date, .val = .null_const, .depth = call.depth } };
                }
                const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
                if (a0.meaning() == .null_only) return makeEvalOrNull(arena, .date, &.{a0}, call.depth);
                const bound = eval_table.bindFunc(.make_date, &.{a0.operand()}) orelse return error.TypeMismatch;
                return wrapCall1Arena(arena, bound, a0, call.depth);
            }
            const y = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const m = try fromAstExpr(arena, call.args[1].*, read_meanings);
            const d = try fromAstExpr(arena, call.args[2].*, read_meanings);
            if (y.meaning() == .null_only or m.meaning() == .null_only or d.meaning() == .null_only) {
                return makeEvalOrNull(arena, .date, &.{ y, m, d }, call.depth);
            }
            const bound = eval_table.bindFunc(.make_date, &.{ y.operand(), m.operand(), d.operand() }) orelse return error.TypeMismatch;
            return wrapCallNArena(arena, bound, &.{ y, m, d }, call.depth);
        },
        .widen_timestamp_ns => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .int96) return a0;
            const bound = eval_table.bindFunc(.widen_timestamp_ns, &.{a0.operand()}) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .store_timestamp_ns => return error.UnsupportedType,
        .cast_date, .cast_timestamp => {
            const is_date = call.func == .cast_date;
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only) {
                const out_m: c.Meaning = if (is_date) .date else .{ .timestamp = .{ .unit = .micros, .utc = false } };
                return makeEvalOrNull(arena, out_m, &.{a0}, call.depth);
            }
            if (!is_date and a0.meaning() == .time) {
                const target = timeUnitOfTemporal(call.temporal orelse return error.TypeMismatch) orelse return error.TypeMismatch;
                const bound = eval_table.bindWidenTime(a0.operand(), target) orelse return error.TypeMismatch;
                return wrapCall1Arena(arena, bound, a0, call.depth);
            }
            const bound = eval_table.bindCastTemporal(a0.operand(), is_date, call.lenient) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .cast_i8, .cast_i16, .cast_i32, .cast_i64 => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const width: ast.IntType = switch (call.func) {
                .cast_i8 => .i8,
                .cast_i16 => .i16,
                .cast_i32 => .i32,
                .cast_i64 => .i64,
                else => unreachable,
            };
            if (a0.meaning() == .null_only) return makeEvalOrNull(arena, eval_table.meaningOfIntType(width), &.{a0}, call.depth);
            const bound = eval_table.bindCastInt(a0.operand(), width, call.lenient) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .cast_double => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only) return makeEvalOrNull(arena, c.Meaning.float64, &.{a0}, call.depth);
            const bound = eval_table.bindFuncWith(.cast_double, &.{a0.operand()}, .{ .cast_double = .{ .lenient = call.lenient } }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .cast_dec => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const dec = call.dec orelse return error.TypeMismatch;
            if (a0.meaning() == .null_only) {
                return makeEvalOrNull(arena, .{ .decimal = .{ .precision = dec.precision, .scale = @intCast(dec.scale) } }, &.{a0}, call.depth);
            }
            const bound = eval_table.bindFuncWith(.cast_dec, &.{a0.operand()}, .{ .cast_dec = .{ .dec = dec, .lenient = call.lenient } }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .cast_bool => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only) return makeEvalOrNull(arena, .boolean, &.{a0}, call.depth);
            const bound = eval_table.bindFunc(.cast_bool, &.{a0.operand()}) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .cast_text => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only) return makeEvalOrNull(arena, .text, &.{a0}, call.depth);
            const bound = eval_table.bindFuncWith(.cast_text, &.{a0.operand()}, .{ .cast_text = .{ .lenient = call.lenient, .bare_col = a0 == .col } }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .to_epoch_ms, .to_epoch_us, .to_epoch_ns => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const unit: calendar.EpochUnit = switch (call.func) {
                .to_epoch_ms => .ms,
                .to_epoch_us => .us,
                .to_epoch_ns => .ns,
                else => unreachable,
            };
            const bound = eval_table.bindToEpoch(a0.operand(), unit) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .date_part, .date_trunc => {
            const a1 = try fromAstExpr(arena, call.args[1].*, read_meanings);
            const bound = eval_table.bindFuncWith(call.func, &.{a1.operand()}, .{ .date_part = call.part.? }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a1, call.depth);
        },
        .date_diff => {
            const a1 = try fromAstExpr(arena, call.args[1].*, read_meanings);
            const a2 = try fromAstExpr(arena, call.args[2].*, read_meanings);
            const bound = eval_table.bindFuncWith(.date_diff, &.{ a1.operand(), a2.operand() }, .{ .diff_part = call.diff.? }) orelse return error.TypeMismatch;
            return wrapCallNArena(arena, bound, &.{ a1, a2 }, call.depth);
        },
        .date_name => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const bound = eval_table.bindFuncWith(.date_name, &.{a0.operand()}, .{ .date_name_dow = call.part == .dow }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .strftime => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const bound = eval_table.bindFuncWith(.strftime, &.{a0.operand()}, .{ .strftime = call.format.?.* }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .regexp_replace => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const bound = eval_table.bindFuncWith(.regexp_replace, &.{a0.operand()}, .{ .re_replace = call.replace.? }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .regexp_extract => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const bound = eval_table.bindFuncWith(.regexp_extract, &.{a0.operand()}, .{ .re_extract = call.extract.? }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .regexp_matches => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const bound = eval_table.bindFuncWith(.regexp_matches, &.{a0.operand()}, .{ .re_match = call.match.? }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .strpos => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only or (call.args[1].* == .literal and call.args[1].literal == .null_)) {
                return makeEvalOrNull(arena, c.Meaning.int64, &.{a0}, call.depth);
            }
            const bound = eval_table.bindFuncWith(.strpos, &.{a0.operand()}, .{ .str_lit = call.args[1].literal.str }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .str_test => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only or (call.args[1].* == .literal and call.args[1].literal == .null_)) {
                return makeEvalOrNull(arena, .boolean, &.{a0}, call.depth);
            }
            const bound = eval_table.bindFuncWith(.str_test, &.{a0.operand()}, .{ .str_test = .{ .kind = call.str_test.?, .needle = call.args[1].literal.str } }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .substring, .left, .right, .upper, .lower, .trim, .ltrim, .rtrim, .replace, .lpad, .rpad, .split_part, .repeat => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const tf: eval_table.TextFn = switch (call.func) {
                .substring => .{ .substring = .{
                    .start = call.args[1].literal.i64,
                    .len = if (call.args.len == 3) call.args[2].literal.i64 else null,
                } },
                .left => .{ .left = call.args[1].literal.i64 },
                .right => .{ .right = call.args[1].literal.i64 },
                .repeat => .{ .repeat = call.args[1].literal.i64 },
                .upper => .upper,
                .lower => .lower,
                .trim => .trim,
                .ltrim => .ltrim,
                .rtrim => .rtrim,
                .replace => .{ .replace = .{ .from = call.args[1].literal.str, .to = call.args[2].literal.str } },
                .lpad => .{ .lpad = .{ .width = call.args[1].literal.i64, .pad = call.args[2].literal.str } },
                .rpad => .{ .rpad = .{ .width = call.args[1].literal.i64, .pad = call.args[2].literal.str } },
                .split_part => .{ .split_part = .{ .sep = call.args[1].literal.str, .n = call.args[2].literal.i64 } },
                else => unreachable,
            };
            const bound = eval_table.bindTextFn(a0.operand(), tf) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .round => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const digits: i32 = if (call.args.len == 2) @intCast(call.args[1].literal.i64) else 0;
            if (a0.meaning() == .null_only) return makeEvalOrNull(arena, c.Meaning.int64, &.{a0}, call.depth);
            const bound = eval_table.bindFuncWith(.round, &.{a0.operand()}, .{ .round_digits = digits }) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
        .math => {
            const mf = call.math.?;
            if (call.args.len == 1) {
                const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
                if (a0.meaning() == .null_only) return makeEvalOrNull(arena, c.Meaning.float64, &.{a0}, call.depth);
                const bound = eval_table.bindFuncWith(.math, &.{a0.operand()}, .{ .math_fn = mf }) orelse return error.TypeMismatch;
                return wrapCall1Arena(arena, bound, a0, call.depth);
            }
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            const a1 = try fromAstExpr(arena, call.args[1].*, read_meanings);
            if (a0.meaning() == .null_only or a1.meaning() == .null_only) {
                return makeEvalOrNull(arena, c.Meaning.float64, &.{ a0, a1 }, call.depth);
            }
            const bound = eval_table.bindFuncWith(.math, &.{ a0.operand(), a1.operand() }, .{ .math_fn = mf }) orelse return error.TypeMismatch;
            return wrapCallNArena(arena, bound, &.{ a0, a1 }, call.depth);
        },
        .epoch_ms, .epoch, .last_day, .strlen, .length, .decode, .ascii, .chr, .abs, .floor, .ceil, .sqrt, .sign, .trunc => {
            const a0 = try fromAstExpr(arena, call.args[0].*, read_meanings);
            if (a0.meaning() == .null_only) {
                const out_m: c.Meaning = switch (call.func) {
                    .decode => .text,
                    .sign => c.Meaning.int8,
                    .trunc => c.Meaning.int64,
                    .floor, .ceil, .sqrt => c.Meaning.float64,
                    else => try meaningFromAstExpr(e),
                };
                return makeEvalOrNull(arena, out_m, &.{a0}, call.depth);
            }
            const bound = eval_table.bindFunc(call.func, &.{a0.operand()}) orelse return error.TypeMismatch;
            return wrapCall1Arena(arena, bound, a0, call.depth);
        },
    }
}

fn wrapCall1Arena(arena: std.mem.Allocator, bound: eval_table.BoundRule, child: BoundExpr, h: u32) anyerror!BoundExpr {
    const ptr = try arena.create(BoundExpr);
    ptr.* = child;
    const args = try arena.dupe(*const BoundExpr, &.{ptr});
    return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
}

fn wrapCallNArena(arena: std.mem.Allocator, bound: eval_table.BoundRule, items: []const BoundExpr, h: u32) anyerror!BoundExpr {
    const args = try arena.alloc(*const BoundExpr, items.len);
    for (items, args) |item, *dst| {
        const ptr = try arena.create(BoundExpr);
        ptr.* = item;
        dst.* = ptr;
    }
    return .{ .call = .{ .bound = bound, .args = args, .depth = h } };
}

/// If all `children` are cheap (`.literal` / `.col`), fold to a typed NULL literal; otherwise emit `.eval_and_null`
/// so non-trivial children still run on active rows and propagate deterministic row errors.
fn makeEvalOrNull(arena: std.mem.Allocator, out_m: c.Meaning, children: []const BoundExpr, h: u32) anyerror!BoundExpr {
    var keep: std.ArrayList(*const BoundExpr) = .empty;
    for (children) |ch| {
        if (ch == .literal or ch == .col) continue;
        const p = try arena.create(BoundExpr);
        p.* = ch;
        try keep.append(arena, p);
    }
    if (keep.items.len == 0) {
        return .{ .literal = .{ .meaning = out_m, .val = .null_const, .depth = h } };
    }
    return .{ .eval_and_null = .{ .meaning = out_m, .children = keep.items, .depth = h } };
}

fn rejectU64(m: c.Meaning) error{Unsigned64Operand}!void {
    if (isUnsigned64(m)) return error.Unsigned64Operand;
}

fn rejectNonAggU64(e: BoundExpr) error{Unsigned64Operand}!void {
    if (isUnsigned64(e.meaning()) and !e.fromAgg()) return error.Unsigned64Operand;
}

fn isIntervalLit(e: BoundExpr) bool {
    return e == .literal and e.literal.interval_lit != null;
}

/// `syn` and all below it. Of types that don't go together, `ctx.diag` names the innermost: that failure comes by here
/// first, and nothing is added to what is said already.
fn bindNode(ctx: BindCtx, syn: syntax.Expr, depth: u32) anyerror!BoundExpr {
    return bindOne(ctx, syn, depth) catch |err| switch (err) {
        error.TypeMismatch, error.IntervalNotSupported => noteTypes(ctx, syn, depth, err),
        else => err,
    };
}

/// Say in `ctx.diag` why `syn` failed with `err`: which types met there. To know them, what is below is bound again.
noinline fn noteTypes(ctx: BindCtx, syn: syntax.Expr, depth: u32, err: anyerror) anyerror {
    const d = ctx.diag orelse return err;
    if (d.detail != .none) return err;
    if (err == error.IntervalNotSupported) {
        Diag.refuse(d, "INTERVAL is supported only added to or subtracted from a DATE or TIMESTAMP", .{});
        return err;
    }
    var quiet = ctx;
    quiet.diag = null;
    var below: std.ArrayList(why.Unfit) = .empty;
    // If something else is wrong below, nothing is said of the types.
    quiet.meetBelow(&below, syn, depth) catch |other| return if (other == error.OutOfMemory) other else err;
    const met = below.items;
    switch (syn) {
        .null_, .bool_, .string, .number, .column => {},
        .plus => why.unfitSigned(d, "+", met[0]),
        .negate => why.unfitSigned(d, "-", met[0]),
        .cast_text => why.unfitCall(d, "cast$varchar", met),
        .binary => |b| why.unfitOperands(d, b.op, met[0], met[1]),
        .call => |call| why.unfitCall(d, call.name, met),
        .case_ => {
            var n: usize = 0;
            for (met) |one| if (one.meaning != .null_only) {
                met[n] = one;
                n += 1;
            };
            why.unfitBranches(d, met[0..n]);
        },
    }
    return err;
}

fn bindOne(ctx: BindCtx, syn: syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (depth > ctx.rules.limits.recursion) return error.ExpressionTooDeep;
    switch (syn) {
        .null_ => return .{ .literal = .{ .meaning = .null_only, .val = .null_const } },
        .bool_ => |b| return .{ .literal = .{ .meaning = .boolean, .val = .{ .bool_const = b } } },
        .string => |s| return .{ .literal = .{ .meaning = .text, .val = .{ .bytes_const = s } } },
        .number => |num| {
            const lit_expr = try syntax.bindNumber(num.token, num.floating);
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
            try rejectNonAggU64(child);
            if (m == .null_only or m == .float or m == .decimal or m == .int) return child;
            if (isIntervalLit(child)) return error.IntervalNotSupported;
            return error.TypeMismatch;
        },
        .negate => |inner| {
            const child = try bindNode(ctx, inner.*, depth + 1);
            try rejectNonAggU64(child);
            if (isIntervalLit(child)) return error.IntervalNotSupported;
            if (child == .literal) {
                if (negateLiteral(child.literal)) |folded| return folded;
                if (child.literal.val == .wide_const and child.literal.val.wide_const == std.math.minInt(i128)) {
                    return error.BadNumber;
                }
                return error.TypeMismatch;
            }
            if (eval_table.bindUnary(.neg, child.operand())) |bound| {
                const h = try ctx.checkHeight(child.depth());
                return wrapCall1Arena(ctx.arena, bound, child, h);
            }
            return error.TypeMismatch;
        },
        .binary => |b| {
            if (b.op == .neg) return error.BadOperator;
            const lhs = try bindNode(ctx, b.left.*, depth + 1);
            const rhs = try bindNode(ctx, b.right.*, depth + 1);
            const lm = lhs.meaning();
            const rm = rhs.meaning();
            if (b.op == .intdiv or b.op == .mod) {
                try rejectU64(lm);
                try rejectU64(rm);
            } else {
                try rejectNonAggU64(lhs);
                try rejectNonAggU64(rhs);
            }

            // Typed NULL propagation when either operand is a bare SQL NULL literal.
            if (lm == .null_only or rm == .null_only) {
                if (isIntervalLit(lhs) or isIntervalLit(rhs)) return error.IntervalNotSupported;
                const res_m = try bindNullBinOp(b.op, lhs, rhs);
                const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
                return makeEvalOrNull(ctx.arena, res_m, &.{ lhs, rhs }, h);
            }

            // Preserve legacy `(INT + INT) + DECIMAL(9,2) -> DECIMAL(22,2)` typing until its dedicated visible-change commit.
            const l_op = decCompatOperand(lhs, rm == .decimal);
            const r_op = decCompatOperand(rhs, lm == .decimal);

            if (eval_table.bindBinOp(b.op, l_op, r_op)) |bound| {
                const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
                return wrapCallNArena(ctx.arena, bound, &.{ lhs, rhs }, h);
            }
            if (isIntervalLit(lhs) or isIntervalLit(rhs)) return error.IntervalNotSupported;
            if (b.op == .mul and (lm == .decimal or rm == .decimal)) {
                if (decSpecOfOperand(l_op)) |ld| if (decSpecOfOperand(r_op)) |rd| {
                    _ = ast.Dec.mul(ld, rd) catch |err| return err;
                };
            }
            return error.TypeMismatch;
        },
        .case_ => |cs| return bindCase(ctx, cs, depth),
        .call => |call| return bindCall(ctx, call, depth),
        .cast_text => |inner| return bindCastTextNode(ctx, inner, false, depth),
    }
}

noinline fn bindCase(ctx: BindCtx, cs: @FieldType(syntax.Expr, "case_"), depth: u32) anyerror!BoundExpr {
    const whens = try ctx.arena.alloc(BoundExpr.When, cs.whens.len);
    const raw_thens = try ctx.arena.alloc(?BoundExpr, cs.whens.len);
    var raw_else: ?BoundExpr = null;
    for (cs.whens, whens, raw_thens) |w, *dst, *th_slot| {
        const cond = try bindPredicateAt(ctx, w.cond, depth * bind_levels_per_group);
        th_slot.* = if (w.then) |th| try bindNode(ctx, th.*, depth + 1) else null;
        dst.* = .{ .cond = cond, .then = null };
    }
    if (cs.else_) |el| raw_else = try bindNode(ctx, el.*, depth + 1);

    // Temporal promotion across non-NULL CASE branches (matching `core/expr/parser.zig:bindCase`).
    var has_int96 = false;
    var common_us = false;
    var has_time_ms = false;
    var has_time_us = false;
    for (raw_thens) |mb| if (mb) |b| noteBranchTemporal(b.meaning(), &has_int96, &common_us, &has_time_ms, &has_time_us);
    if (raw_else) |b| noteBranchTemporal(b.meaning(), &has_int96, &common_us, &has_time_ms, &has_time_us);

    const promote_time_us = has_time_ms and has_time_us;
    var branch_list: std.ArrayList(BoundExpr) = .empty;
    var deepest: u32 = 0;

    for (raw_thens, whens) |mb, *dst| {
        if (mb) |orig| {
            var b = orig;
            if (b.meaning() != .null_only) {
                try rejectNonAggU64(b);
                if (b.meaning() == .interval) return error.TypeMismatch;
                b = try promoteBranchTemporal(ctx, b, promote_time_us, has_int96, common_us);
                deepest = @max(deepest, b.depth());
            }
            try branch_list.append(ctx.arena, b);
            const p = try ctx.arena.create(BoundExpr);
            p.* = b;
            dst.then = p;
        }
    }
    const else_ptr: ?*const BoundExpr = if (raw_else) |orig| blk: {
        var b = orig;
        if (b.meaning() != .null_only) {
            try rejectNonAggU64(b);
            if (b.meaning() == .interval) return error.TypeMismatch;
            b = try promoteBranchTemporal(ctx, b, promote_time_us, has_int96, common_us);
            deepest = @max(deepest, b.depth());
        }
        try branch_list.append(ctx.arena, b);
        const p = try ctx.arena.create(BoundExpr);
        p.* = b;
        break :blk p;
    } else null;

    const common = try resolveCommonMeaning(branch_list.items, false, true);
    const h = try ctx.checkHeight(deepest);
    return .{ .case_ = .{ .meaning = common, .whens = whens, .else_ = else_ptr, .depth = h } };
}

noinline fn bindCall(ctx: BindCtx, call: @FieldType(syntax.Expr, "call"), depth: u32) anyerror!BoundExpr {
    if (std.ascii.eqlIgnoreCase(call.name, "coalesce")) {
        return bindCoalesceOrExtreme(ctx, call.args, .coalesce, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "least")) {
        return bindCoalesceOrExtreme(ctx, call.args, .least, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "greatest")) {
        return bindCoalesceOrExtreme(ctx, call.args, .greatest, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "abs")) {
        return bindNumericUnary(ctx, .abs, call.args, .none, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "floor")) {
        return bindNumericUnary(ctx, .floor, call.args, .none, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "ceil") or std.ascii.eqlIgnoreCase(call.name, "ceiling")) {
        return bindNumericUnary(ctx, .ceil, call.args, .none, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "trunc")) {
        return bindTrunc(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "round")) {
        return bindRound(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "sqrt")) {
        return bindNumericUnary(ctx, .sqrt, call.args, .none, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "sign")) {
        return bindNumericUnary(ctx, .sign, call.args, .none, depth);
    }
    if (ast.MathFn.parse(call.name)) |mf| {
        if (mf.arity() == 1) {
            return bindNumericUnary(ctx, .math, call.args, .{ .math_fn = mf }, depth);
        }
        return bindAtan2(ctx, call.args, depth);
    }
    if (parseCastTarget(call.name)) |ct| {
        return bindCastCall(ctx, ct.kind, ct.lenient, call.args, depth);
    }
    if (std.mem.eql(u8, call.name, "interval$")) {
        return bindIntervalLiteral(call.args);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "make_date")) {
        return bindMakeDate(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "epoch_ms")) {
        return bindEpochMs(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "epoch")) {
        return bindEpoch(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "epoch_us")) {
        return bindToEpochCall(ctx, .us, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "epoch_ns")) {
        return bindToEpochCall(ctx, .ns, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "date_part") or std.ascii.eqlIgnoreCase(call.name, "datepart")) {
        return bindDatePartOrTrunc(ctx, .date_part, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "date_trunc")) {
        return bindDatePartOrTrunc(ctx, .date_trunc, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "date_diff") or std.ascii.eqlIgnoreCase(call.name, "datediff")) {
        return bindDateDiff(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "dayname")) {
        return bindDateName(ctx, true, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "monthname")) {
        return bindDateName(ctx, false, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "last_day")) {
        return bindLastDay(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "strftime")) {
        return bindStrftime(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "strlen")) {
        return bindSimpleUnary(ctx, .strlen, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "length")) {
        return bindSimpleUnary(ctx, .length, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "ascii")) {
        return bindSimpleUnary(ctx, .ascii, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "chr")) {
        return bindSimpleUnary(ctx, .chr, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "decode")) {
        return bindDecode(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "strpos") or std.ascii.eqlIgnoreCase(call.name, "instr")) {
        return bindStrpos(ctx, call.args, depth);
    }
    if (ast.StrTest.parse(call.name)) |st| {
        return bindStrTest(ctx, st, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "concat")) {
        return bindConcat(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "concat_ws")) {
        return bindConcatWs(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "substring") or std.ascii.eqlIgnoreCase(call.name, "substr")) {
        return bindSubstring(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "left")) {
        return bindTextInt1(ctx, .left, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "right")) {
        return bindTextInt1(ctx, .right, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "repeat")) {
        return bindTextInt1(ctx, .repeat, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "upper") or std.ascii.eqlIgnoreCase(call.name, "ucase")) {
        return bindTextUnary(ctx, .upper, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "lower") or std.ascii.eqlIgnoreCase(call.name, "lcase")) {
        return bindTextUnary(ctx, .lower, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "trim")) {
        return bindTextUnary(ctx, .trim, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "ltrim")) {
        return bindTextUnary(ctx, .ltrim, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "rtrim")) {
        return bindTextUnary(ctx, .rtrim, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "replace")) {
        return bindReplace(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "lpad")) {
        return bindPad(ctx, true, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "rpad")) {
        return bindPad(ctx, false, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "split_part")) {
        return bindSplitPart(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "regexp_replace")) {
        return bindRegexpReplace(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "regexp_extract")) {
        return bindRegexpExtract(ctx, call.args, depth);
    }
    if (std.ascii.eqlIgnoreCase(call.name, "regexp_matches")) {
        return bindRegexpMatches(ctx, call.args, depth);
    }
    return error.UnknownFunction;
}

fn noteBranchTemporal(m: c.Meaning, has_int96: *bool, common_us: *bool, has_time_ms: *bool, has_time_us: *bool) void {
    switch (m) {
        .int96 => has_int96.* = true,
        .timestamp => |cl| if (cl.unit == .micros and !cl.utc) {
            common_us.* = true;
        },
        .time => |cl| switch (cl.unit) {
            .millis => has_time_ms.* = true,
            .micros => has_time_us.* = true,
            .nanos => {},
        },
        else => {},
    }
}

fn promoteBranchTemporal(
    ctx: BindCtx,
    orig: BoundExpr,
    promote_time_us: bool,
    has_int96: bool,
    common_us: bool,
) anyerror!BoundExpr {
    var b = orig;
    if (promote_time_us and b.meaning() == .time and b.meaning().time.unit == .millis) {
        const bound = eval_table.bindWidenTime(b.operand(), .micros) orelse return error.TypeMismatch;
        const h = try ctx.checkHeight(b.depth());
        b = try wrapCall1Arena(ctx.arena, bound, b, h);
    }
    if (has_int96) {
        const m = b.meaning();
        if (m == .int96) return b;
        const ok = switch (m) {
            .date => true,
            .timestamp => |cl| !cl.utc,
            else => false,
        };
        if (!ok) return error.TypeMismatch;
        const bound = eval_table.bindFunc(.widen_timestamp_ns, &.{b.operand()}) orelse return error.TypeMismatch;
        const h = try ctx.checkHeight(b.depth());
        return wrapCall1Arena(ctx.arena, bound, b, h);
    }
    if (common_us) {
        const m = b.meaning();
        const needs_us = switch (m) {
            .date => true,
            .timestamp => |cl| !cl.utc and cl.unit == .millis,
            else => false,
        };
        if (needs_us) {
            const bound = eval_table.bindCastTemporal(b.operand(), false, false) orelse return error.TypeMismatch;
            const h = try ctx.checkHeight(b.depth());
            return wrapCall1Arena(ctx.arena, bound, b, h);
        }
    }
    return b;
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
    raw_arg: *const syntax.Expr,
    lenient: bool,
    depth: u32,
) anyerror!BoundExpr {
    const child = try bindNode(ctx, raw_arg.*, depth + 1);
    try rejectU64(child.meaning());
    const h = try ctx.checkHeight(child.depth());
    if (child.meaning() == .null_only) {
        return makeEvalOrNull(ctx.arena, .text, &.{child}, h);
    }
    const bare_col = child == .col;
    if (!bare_col and child.involvesFloat()) return error.TypeMismatch;
    if (eval_table.bindFuncWith(.cast_text, &.{child.operand()}, .{ .cast_text = .{ .lenient = lenient, .bare_col = bare_col } })) |bound| {
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindCastCall(
    ctx: BindCtx,
    kind: CastKind,
    lenient: bool,
    raw_args: []const *const syntax.Expr,
    depth: u32,
) anyerror!BoundExpr {
    if (kind == .dec) {
        if (raw_args.len != 3) return error.WrongArity;
        const child = try bindNode(ctx, raw_args[0].*, depth + 1);
        const p_node = try bindNode(ctx, raw_args[1].*, depth + 1);
        const sc_node = try bindNode(ctx, raw_args[2].*, depth + 1);
        if (p_node != .literal or p_node.literal.int_lit == null) return error.TypeMismatch;
        if (sc_node != .literal or sc_node.literal.int_lit == null) return error.TypeMismatch;
        const p_i = p_node.literal.int_lit.?;
        const sc_i = sc_node.literal.int_lit.?;
        if (p_i < 1 or p_i > ast.Dec.max_precision or sc_i < 0 or sc_i > p_i) return error.TypeMismatch;
        const dec: ast.Dec = .{ .precision = @intCast(p_i), .scale = @intCast(sc_i) };
        const deepest = @max(child.depth(), @max(p_node.depth(), sc_node.depth()));
        const h = try ctx.checkHeight(deepest);
        if (child.meaning() == .null_only) {
            return makeEvalOrNull(ctx.arena, .{ .decimal = .{ .precision = dec.precision, .scale = @intCast(dec.scale) } }, &.{child}, h);
        }
        if (eval_table.bindFuncWith(.cast_dec, &.{child.operand()}, .{ .cast_dec = .{ .dec = dec, .lenient = lenient } })) |bound| {
            return wrapCall1Arena(ctx.arena, bound, child, h);
        }
        return error.TypeMismatch;
    }

    if (raw_args.len != 1) return error.WrongArity;
    if (kind == .text) return bindCastTextNode(ctx, raw_args[0], lenient, depth);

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
        return error.TypeMismatch;
    }

    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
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
        return makeEvalOrNull(ctx.arena, null_m, &.{child}, h);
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
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn parseTemporalLiteral(text: []const u8, is_date: bool) ?i64 {
    const lit = filters.parseDateTimeNs(std.mem.trim(u8, text, " \t")) catch return null;
    const m = calendar.momentFromNs(lit.ns, is_date) orelse return null;
    return if (is_date) m.days else m.days * std.time.us_per_day + m.micros;
}

fn bindIntervalLiteral(raw_args: []const *const syntax.Expr) anyerror!BoundExpr {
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
        .least_greatest, .concat_ws, .eval_and_null => false,
    };
}

fn bindMakeDate(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len == 1) {
        const child = try bindNode(ctx, raw_args[0].*, depth + 1);
        try rejectU64(child.meaning());
        if (!isIntegerArg(child)) return error.TypeMismatch;
        if (eval_table.bindFunc(.make_date, &.{child.operand()})) |bound| {
            const h = try ctx.checkHeight(child.depth());
            return wrapCall1Arena(ctx.arena, bound, child, h);
        }
        return error.TypeMismatch;
    }
    if (raw_args.len == 3) {
        const y = try bindNode(ctx, raw_args[0].*, depth + 1);
        const m = try bindNode(ctx, raw_args[1].*, depth + 1);
        const d = try bindNode(ctx, raw_args[2].*, depth + 1);
        const deepest = @max(y.depth(), @max(m.depth(), d.depth()));
        const h = try ctx.checkHeight(deepest);
        const args_arr = [_]BoundExpr{ y, m, d };
        var any_null = false;
        for (args_arr) |a| {
            const am = a.meaning();
            try rejectU64(am);
            if (am == .null_only) {
                any_null = true;
                continue;
            }
            if (am != .int or am.lane() != .int) return error.TypeMismatch;
        }
        if (any_null) return makeEvalOrNull(ctx.arena, .date, &args_arr, h);
        if (eval_table.bindFunc(.make_date, &.{ y.operand(), m.operand(), d.operand() })) |bound| {
            return wrapCallNArena(ctx.arena, bound, &args_arr, h);
        }
        return error.TypeMismatch;
    }
    return error.WrongArity;
}

fn bindEpochMs(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const h = try ctx.checkHeight(child.depth());
    if (eval_table.bindToEpoch(child.operand(), .ms)) |bound| {
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    if (eval_table.bindFunc(.epoch_ms, &.{child.operand()})) |bound| {
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindEpoch(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindFunc(.epoch, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindToEpochCall(ctx: BindCtx, unit: calendar.EpochUnit, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindToEpoch(child.operand(), unit)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindDatePartOrTrunc(ctx: BindCtx, func: ast.Func, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    if (raw_args[0].* != .string) return error.TypeMismatch;
    const part_text = raw_args[0].string;
    if (func == .date_part and std.ascii.eqlIgnoreCase(part_text, "epoch")) {
        const child = try bindNode(ctx, raw_args[1].*, depth + 1);
        try rejectU64(child.meaning());
        if (eval_table.bindFunc(.epoch, &.{child.operand()})) |bound| {
            const h = try ctx.checkHeight(@max(1, child.depth()));
            return wrapCall1Arena(ctx.arena, bound, child, h);
        }
        return error.TypeMismatch;
    }
    const part = ast.DatePart.parse(part_text) orelse return error.UnsupportedDatePart;
    const child = try bindNode(ctx, raw_args[1].*, depth + 1);
    const cm = child.meaning();
    try rejectU64(cm);
    const is_instant = cm == .date or cm == .timestamp or cm == .int96;
    if (!is_instant) return error.TypeMismatch;
    if (part == .nanosecond and cm != .int96 and !(cm == .timestamp and cm.timestamp.unit == .nanos)) {
        return error.UnsupportedDatePart;
    }
    if (cm == .timestamp and cm.timestamp.unit == .nanos and cm.timestamp.utc) return error.TypeMismatch;
    if (func == .date_trunc and switch (part) {
        .nanosecond, .dow, .isodow, .doy => true,
        else => false,
    }) return error.UnsupportedDatePart;
    if (eval_table.bindFuncWith(func, &.{child.operand()}, .{ .date_part = part })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindDateDiff(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3) return error.WrongArity;
    if (raw_args[0].* != .string) return error.TypeMismatch;
    const part = ast.DiffPart.parse(raw_args[0].string) orelse return error.UnsupportedDatePart;
    const a = try bindNode(ctx, raw_args[1].*, depth + 1);
    const b = try bindNode(ctx, raw_args[2].*, depth + 1);
    try rejectU64(a.meaning());
    try rejectU64(b.meaning());
    if (eval_table.bindFuncWith(.date_diff, &.{ a.operand(), b.operand() }, .{ .diff_part = part })) |bound| {
        const h = try ctx.checkHeight(@max(1, @max(a.depth(), b.depth())));
        return wrapCallNArena(ctx.arena, bound, &.{ a, b }, h);
    }
    return error.TypeMismatch;
}

fn bindDateName(ctx: BindCtx, dow: bool, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindFuncWith(.date_name, &.{child.operand()}, .{ .date_name_dow = dow })) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindLastDay(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindFunc(.last_day, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindStrftime(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    if (raw_args[1].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const cm = child.meaning();
    try rejectU64(cm);
    const ok = switch (cm) {
        .date, .int96 => true,
        .timestamp => |cl| cl.unit != .nanos,
        else => false,
    };
    if (!ok) return error.TypeMismatch;
    const utc = cm == .timestamp and cm.timestamp.utc;
    const fmt = calendar.Format.compile(ctx.arena, raw_args[1].string, utc) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidFormat => return error.TypeMismatch,
    };
    if (eval_table.bindFuncWith(.strftime, &.{child.operand()}, .{ .strftime = fmt })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn isTextOrBlobMeaning(m: c.Meaning) bool {
    return m == .text or m == .binary or m == .json;
}

fn parseIntLitArg(ctx: BindCtx, raw: *const syntax.Expr, depth: u32) anyerror!?i64 {
    const node = try bindNode(ctx, raw.*, depth + 1);
    if (node != .literal or node.literal.int_lit == null or node.meaning() != .int) return null;
    return std.math.cast(i64, node.literal.int_lit.?);
}

fn bindSimpleUnary(ctx: BindCtx, func: ast.Func, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindFunc(func, &.{child.operand()})) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindDecode(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const h = try ctx.checkHeight(child.depth());
    if (child.meaning() == .null_only) {
        return makeEvalOrNull(ctx.arena, .text, &.{child}, h);
    }
    if (eval_table.bindFunc(.decode, &.{child.operand()})) |bound| {
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindStrpos(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    const a0 = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(a0.meaning());
    const a0_null = a0.meaning() == .null_only;
    if (!a0_null and !isTextOrBlobMeaning(a0.meaning())) return error.TypeMismatch;
    if (raw_args[1].* == .null_) {
        const h = try ctx.checkHeight(@max(1, a0.depth()));
        return makeEvalOrNull(ctx.arena, c.Meaning.int64, &.{a0}, h);
    }
    if (raw_args[1].* != .string) return error.TypeMismatch;
    const h = try ctx.checkHeight(@max(1, a0.depth()));
    if (a0_null) return makeEvalOrNull(ctx.arena, c.Meaning.int64, &.{a0}, h);
    if (eval_table.bindFuncWith(.strpos, &.{a0.operand()}, .{ .str_lit = raw_args[1].string })) |bound| {
        return wrapCall1Arena(ctx.arena, bound, a0, h);
    }
    return error.TypeMismatch;
}

fn bindStrTest(ctx: BindCtx, st: ast.StrTest, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    const a0 = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(a0.meaning());
    const a0_null = a0.meaning() == .null_only;
    if (!a0_null and !isTextOrBlobMeaning(a0.meaning())) return error.TypeMismatch;
    const a1_null = raw_args[1].* == .null_;
    if (st == .contains and a0_null and a1_null) return error.TypeMismatch;
    if (!a1_null and raw_args[1].* != .string) return error.TypeMismatch;
    const h = try ctx.checkHeight(@max(1, a0.depth()));
    if (a0_null or a1_null) return makeEvalOrNull(ctx.arena, .boolean, &.{a0}, h);
    if (eval_table.bindFuncWith(.str_test, &.{a0.operand()}, .{ .str_test = .{ .kind = st, .needle = raw_args[1].string } })) |bound| {
        return wrapCall1Arena(ctx.arena, bound, a0, h);
    }
    return error.TypeMismatch;
}

fn bindConcat(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len == 0) return error.WrongArity;
    const args = try ctx.arena.alloc(*const BoundExpr, raw_args.len);
    var deepest: u32 = 1;
    var any_blob = false;
    for (raw_args, args) |raw, *dst| {
        const b = try bindNode(ctx, raw.*, depth + 1);
        try rejectU64(b.meaning());
        // `concat` accepts NULL literals and Parquet NULL-type columns (yielding ""), unlike `concat_ws`.
        if (!isTextOrBlobMeaning(b.meaning()) and b.meaning() != .null_only) {
            return error.TypeMismatch;
        }
        if (b.meaning() == .binary) any_blob = true;
        deepest = @max(deepest, b.depth());
        const ptr = try ctx.arena.create(BoundExpr);
        ptr.* = b;
        dst.* = ptr;
    }
    const h = try ctx.checkHeight(deepest);
    return .{ .concat_ws = .{
        .meaning = if (any_blob) .{ .binary = .{} } else .text,
        .sep = "",
        .args = args,
        .depth = h,
    } };
}

fn bindConcatWs(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len < 2) return error.WrongArity;
    if (raw_args[0].* != .string) return error.TypeMismatch;
    const sep = raw_args[0].string;
    const args = try ctx.arena.alloc(*const BoundExpr, raw_args.len - 1);
    var deepest: u32 = 1;
    var any_blob = false;
    for (raw_args[1..], args) |raw, *dst| {
        const b = try bindNode(ctx, raw.*, depth + 1);
        try rejectU64(b.meaning());
        if (!isTextOrBlobMeaning(b.meaning())) return error.TypeMismatch;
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

fn bindTextUnary(ctx: BindCtx, tf: eval_table.TextFn, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindTextInt1(ctx: BindCtx, kind: enum { left, right, repeat }, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const k = try parseIntLitArg(ctx, raw_args[1], depth) orelse return error.TypeMismatch;
    const tf: eval_table.TextFn = switch (kind) {
        .left => .{ .left = k },
        .right => .{ .right = k },
        .repeat => .{ .repeat = k },
    };
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindSubstring(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 and raw_args.len != 3) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const start = try parseIntLitArg(ctx, raw_args[1], depth) orelse return error.TypeMismatch;
    const len_opt: ?i64 = if (raw_args.len == 3)
        (try parseIntLitArg(ctx, raw_args[2], depth) orelse return error.TypeMismatch)
    else
        null;
    if (eval_table.bindTextFn(child.operand(), .{ .substring = .{ .start = start, .len = len_opt } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindReplace(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3) return error.WrongArity;
    if (raw_args[1].* != .string or raw_args[2].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (eval_table.bindTextFn(child.operand(), .{ .replace = .{ .from = raw_args[1].string, .to = raw_args[2].string } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindPad(ctx: BindCtx, is_left: bool, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3) return error.WrongArity;
    if (raw_args[2].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const w = try parseIntLitArg(ctx, raw_args[1], depth) orelse return error.TypeMismatch;
    const tf: eval_table.TextFn = if (is_left)
        .{ .lpad = .{ .width = w, .pad = raw_args[2].string } }
    else
        .{ .rpad = .{ .width = w, .pad = raw_args[2].string } };
    if (eval_table.bindTextFn(child.operand(), tf)) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindSplitPart(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3) return error.WrongArity;
    if (raw_args[1].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    const n = try parseIntLitArg(ctx, raw_args[2], depth) orelse return error.TypeMismatch;
    if (eval_table.bindTextFn(child.operand(), .{ .split_part = .{ .sep = raw_args[1].string, .n = n } })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindRegexpReplace(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 3 and raw_args.len != 4) return error.WrongArity;
    if (raw_args[1].* != .string or raw_args[2].* != .string) return error.TypeMismatch;
    if (raw_args.len == 4 and raw_args[3].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (!isTextOrBlobMeaning(child.meaning())) return error.TypeMismatch;
    const re = try ctx.arena.create(regex.Replace);
    re.* = try .compile(ctx.arena, raw_args[1].string, raw_args[2].string, if (raw_args.len == 4) raw_args[3].string else "");
    if (eval_table.bindFuncWith(.regexp_replace, &.{child.operand()}, .{ .re_replace = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindRegexpExtract(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len < 2 or raw_args.len > 4) return error.WrongArity;
    if (raw_args[1].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (!isTextOrBlobMeaning(child.meaning())) return error.TypeMismatch;
    var group: u32 = 0;
    if (raw_args.len >= 3) {
        const g = try parseIntLitArg(ctx, raw_args[2], depth) orelse return error.TypeMismatch;
        if (g < 0 or g > 9) return error.TypeMismatch;
        group = @intCast(g);
    }
    if (raw_args.len == 4 and raw_args[3].* != .string) return error.TypeMismatch;
    const re = try ctx.arena.create(regex.Extract);
    re.* = try .compile(ctx.arena, raw_args[1].string, group, if (raw_args.len == 4) raw_args[3].string else "");
    if (eval_table.bindFuncWith(.regexp_extract, &.{child.operand()}, .{ .re_extract = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindRegexpMatches(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2 and raw_args.len != 3) return error.WrongArity;
    if (raw_args[1].* != .string) return error.TypeMismatch;
    if (raw_args.len == 3 and raw_args[2].* != .string) return error.TypeMismatch;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (!isTextOrBlobMeaning(child.meaning())) return error.TypeMismatch;
    const re = try ctx.arena.create(regex.Match);
    re.* = try .compile(ctx.arena, raw_args[1].string, if (raw_args.len == 3) raw_args[2].string else "");
    if (eval_table.bindFuncWith(.regexp_matches, &.{child.operand()}, .{ .re_match = re })) |bound| {
        const h = try ctx.checkHeight(@max(1, child.depth()));
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

const MultiKind = enum { coalesce, least, greatest };

fn bindNumericUnary(
    ctx: BindCtx,
    func: ast.Func,
    raw_args: []const *const syntax.Expr,
    extra: eval_table.CallExtra,
    depth: u32,
) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    const cm = child.meaning();
    if (func == .abs) {
        try rejectNonAggU64(child);
    } else {
        try rejectU64(cm);
    }
    if (cm == .null_only) {
        const null_m: c.Meaning = switch (func) {
            .sign => c.Meaning.int8,
            .floor, .ceil, .sqrt, .math => c.Meaning.float64,
            else => return error.TypeMismatch,
        };
        const h = try ctx.checkHeight(child.depth());
        return makeEvalOrNull(ctx.arena, null_m, &.{child}, h);
    }
    if (eval_table.bindFuncWith(func, &.{child.operand()}, extra)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindTrunc(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectU64(child.meaning());
    if (child.meaning() == .null_only) {
        const h = try ctx.checkHeight(child.depth());
        return makeEvalOrNull(ctx.arena, c.Meaning.int64, &.{child}, h);
    }
    if (eval_table.bindFuncWith(.trunc, &.{child.operand()}, .none)) |bound| {
        const h = try ctx.checkHeight(child.depth());
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindRound(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 1 and raw_args.len != 2) return error.WrongArity;
    const child = try bindNode(ctx, raw_args[0].*, depth + 1);
    try rejectNonAggU64(child);
    var deepest = child.depth();
    var digits: i32 = 0;
    if (raw_args.len == 2) {
        const d_node = try bindNode(ctx, raw_args[1].*, depth + 1);
        deepest = @max(deepest, d_node.depth());
        if (d_node != .literal or d_node.literal.int_lit == null) return error.TypeMismatch;
        digits = std.math.cast(i32, d_node.literal.int_lit.?) orelse return error.TypeMismatch;
    }
    if (child.meaning() == .null_only) {
        if (digits < 0) return error.TypeMismatch;
        const h = try ctx.checkHeight(deepest);
        return makeEvalOrNull(ctx.arena, c.Meaning.int64, &.{child}, h);
    }
    if (eval_table.bindFuncWith(.round, &.{child.operand()}, .{ .round_digits = digits })) |bound| {
        const h = try ctx.checkHeight(deepest);
        return wrapCall1Arena(ctx.arena, bound, child, h);
    }
    return error.TypeMismatch;
}

fn bindAtan2(ctx: BindCtx, raw_args: []const *const syntax.Expr, depth: u32) anyerror!BoundExpr {
    if (raw_args.len != 2) return error.WrongArity;
    const lhs = try bindNode(ctx, raw_args[0].*, depth + 1);
    const rhs = try bindNode(ctx, raw_args[1].*, depth + 1);
    const lm = lhs.meaning();
    const rm = rhs.meaning();
    try rejectU64(lm);
    try rejectU64(rm);
    const extra: eval_table.CallExtra = .{ .math_fn = .atan2 };
    if (lm == .null_only or rm == .null_only) {
        const other = if (lm == .null_only) rhs else lhs;
        const om = other.meaning();
        if (om != .null_only and om != .int and om != .float and om != .decimal) {
            return error.TypeMismatch;
        }
        const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
        return makeEvalOrNull(ctx.arena, c.Meaning.float64, &.{ lhs, rhs }, h);
    }
    if (eval_table.bindFuncWith(.math, &.{ lhs.operand(), rhs.operand() }, extra)) |bound| {
        const h = try ctx.checkHeight(@max(lhs.depth(), rhs.depth()));
        return wrapCallNArena(ctx.arena, bound, &.{ lhs, rhs }, h);
    }
    return error.TypeMismatch;
}

fn bindCoalesceOrExtreme(
    ctx: BindCtx,
    raw_args: []const *const syntax.Expr,
    kind: MultiKind,
    depth: u32,
) anyerror!BoundExpr {
    if (raw_args.len < 2) return error.WrongArity;
    var kept_vals: std.ArrayList(BoundExpr) = .empty;
    var deepest: u32 = 0;
    for (raw_args) |raw| {
        const b = try bindNode(ctx, raw.*, depth + 1);
        deepest = @max(deepest, b.depth());
        if (b == .literal and b.literal.meaning == .null_only) continue;
        try kept_vals.append(ctx.arena, b);
    }
    if (kept_vals.items.len == 0) {
        return .{ .literal = .{ .meaning = .null_only, .val = .null_const } };
    }
    if (kept_vals.items.len == 1) {
        const only = kept_vals.items[0];
        const m = only.meaning();
        try rejectNonAggU64(only);
        if (m == .interval) return error.TypeMismatch;
        if (kind != .coalesce and (m == .int96 or m == .boolean)) return error.TypeMismatch;
        return only;
    }

    var has_int96 = false;
    var common_us = false;
    var has_time_ms = false;
    var has_time_us = false;
    for (kept_vals.items) |b| {
        try rejectNonAggU64(b);
        if (b.meaning() == .interval) return error.TypeMismatch;
        noteBranchTemporal(b.meaning(), &has_int96, &common_us, &has_time_ms, &has_time_us);
    }
    if (kind != .coalesce and has_int96) return error.TypeMismatch;

    const promote_time_us = has_time_ms and has_time_us;
    const kept_ptrs = try ctx.arena.alloc(*const BoundExpr, kept_vals.items.len);
    deepest = 0;
    for (kept_vals.items, kept_ptrs) |*slot, *dst| {
        slot.* = try promoteBranchTemporal(ctx, slot.*, promote_time_us, kind == .coalesce and has_int96, false);
        deepest = @max(deepest, slot.depth());
        const p = try ctx.arena.create(BoundExpr);
        p.* = slot.*;
        dst.* = p;
    }
    const h = try ctx.checkHeight(deepest);
    const common = try resolveCommonMeaning(kept_vals.items, kind != .coalesce, false);
    return switch (kind) {
        .coalesce => .{ .coalesce = .{ .meaning = common, .args = kept_ptrs, .depth = h } },
        .least => .{ .least_greatest = .{ .meaning = common, .is_greatest = false, .args = kept_ptrs, .depth = h } },
        .greatest => .{ .least_greatest = .{ .meaning = common, .is_greatest = true, .args = kept_ptrs, .depth = h } },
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

fn decSpecOfOperand(op: Operand) ?ast.Dec {
    return switch (op.meaning) {
        .decimal => |d| .{ .precision = d.precision, .scale = @intCast(d.scale) },
        .int => |i| if (i.bits <= 32) ast.Dec.ofInt(10) else if (i.bits == 64 and i.signed) ast.Dec.ofInt(19) else if (i.bits == 128) ast.Dec.ofInt(38) else null,
        else => null,
    };
}

fn bindNullBinOp(op: ast.Op, lhs: BoundExpr, rhs: BoundExpr) error{ TypeMismatch, DecimalScaleTooLarge, Unsigned64Operand }!c.Meaning {
    if (op == .concat) return error.TypeMismatch;
    const lm = lhs.meaning();
    const rm = rhs.meaning();
    const other = if (lm == .null_only) rm else lm;
    if (other == .null_only) {
        return if (op == .div) c.Meaning.float64 else c.Meaning.int64;
    }
    if (other == .date) {
        if (op == .add or (op == .sub and lm == .date)) return eval_table.date_arith_result_meaning;
        return error.TypeMismatch;
    }
    if (other != .int and other != .float and other != .decimal) return error.TypeMismatch;
    const other_expr = if (lm == .null_only) rhs else lhs;
    if (isUnsigned64(other)) {
        if (!other_expr.fromAgg()) return error.Unsigned64Operand;
        return switch (op) {
            .div => c.Meaning.float64,
            .add, .sub, .mul => c.Meaning.uint64,
            else => error.Unsigned64Operand,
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
            .mul => try ast.Dec.mul(ds, ns),
            .intdiv => return c.Meaning.float64,
            .mod => ast.Dec.mod(ds, ns) orelse return c.Meaning.float64,
            else => return error.TypeMismatch,
        };
        return .{ .decimal = .{ .precision = out_spec.precision, .scale = @intCast(out_spec.scale) } };
    }
    return other;
}

fn decSpecForCommon(e: BoundExpr) ?ast.Dec {
    return switch (e.meaning()) {
        .decimal => |d| .{ .precision = d.precision, .scale = @intCast(d.scale) },
        .boolean => ast.Dec.ofInt(1),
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
fn resolveCommonMeaning(
    branches: []const BoundExpr,
    reject_bool: bool,
    is_case: bool,
) error{ TypeMismatch, UnsupportedCase, Unsigned64Operand }!c.Meaning {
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
        try rejectNonAggU64(b);
        if (m == .interval) return error.TypeMismatch;
        switch (m) {
            .boolean => {
                if (reject_bool) return error.TypeMismatch;
                has_bool = true;
                all_f32 = false;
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
            .date, .time, .timestamp, .int96 => {
                if (first_temporal) |ft| {
                    if (!ft.eql(m)) return error.TypeMismatch;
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
                has_num = true;
                has_float = true;
                if (fl != .f32) all_f32 = false;
            },
            .null_only, .interval => unreachable,
        }
    }

    if (!has_any) return if (is_case) error.UnsupportedCase else error.TypeMismatch;
    // BOOLEAN promotes as 0/1 beside numeric branches (CASE and COALESCE; LEAST/GREATEST reject BOOLEAN above).
    const kinds: u8 = @as(u8, @intFromBool(has_bool or has_num)) +
        @intFromBool(has_str) +
        @intFromBool(first_temporal != null);
    if (kinds != 1) {
        if (first_temporal != null) return error.TypeMismatch;
        return if (is_case) error.UnsupportedCase else error.TypeMismatch;
    }

    if (has_bool and !has_num) return .boolean;
    if (first_temporal) |ft| return ft;
    if (has_str) {
        if (has_uuid) {
            for (branches) |b| {
                const m = b.meaning();
                if (m != .null_only and m != .uuid) return error.TypeMismatch;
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
            const spec = decSpecForCommon(b) orelse return error.TypeMismatch;
            acc = if (acc) |a| ast.Dec.common(a, spec) else spec;
        }
        const final = acc orelse return error.TypeMismatch;
        return .{ .decimal = .{ .precision = final.precision, .scale = @intCast(final.scale) } };
    }
    if (has_wide_int) return c.Meaning.int128;
    if (has_u64) {
        var common_u: ast.IntType = .u64;
        for (branches) |b| {
            if (b.meaning() == .null_only or b.meaning() == .boolean) continue;
            if (b == .literal and b.literal.int_lit != null) {
                const v = b.literal.int_lit.?;
                if (!common_u.holds(v)) common_u = ast.IntType.combine(common_u, ast.IntType.ofValue(v));
            } else if (ast.IntType.ofMeaning(b.meaning())) |it| {
                common_u = ast.IntType.combine(common_u, it);
            } else return error.TypeMismatch;
        }
        return eval_table.meaningOfIntType(common_u);
    }
    // Mixed BOOLEAN + integer branches ship as BIGINT (matching 0.6.4 and 22).
    if (has_bool) return c.Meaning.int64;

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
