//! The plan-time questions asked of a bound expression: which columns it reads, whether it is an exact or a
//! float-safe tree, what interval a tree of integer columns spans. A node bound with a program (`program.zig`) is
//! answered from the facts derived for it, once, when the program was built; a node without one is answered by walking
//! its tree, which is also the reference those facts are held to (`program_check.zig`).
//!
//! A question about a leaf (a column, a literal) needs no program: the walk below is one step.

const std = @import("std");
const ast = @import("ast.zig");
const filter_ast = @import("../filter/ast.zig");
const program = @import("program.zig");
pub const check = @import("program_check.zig");

const Expr = ast.Expr;

// ---------------------------------------------------------------------------------------------------------------------
// The program's answers

/// Whether `e` reads column `ci`.
pub fn mentions(e: Expr, ci: usize) bool {
    if (e.ref()) |r| {
        check.answered(.mentions);
        return r.program.mentions(r.node, ci);
    }
    check.fallback(e, .mentions);
    return tree.mentions(e, ci);
}

/// Set `set[c]` to `v` for each column `c` that `e` reads.
pub fn markSet(set: []bool, e: Expr, v: bool) void {
    if (e.ref()) |r| {
        check.answered(.mark_set);
        return r.program.markColumns(r.node, set, v);
    }
    check.fallback(e, .mark_set);
    tree.markSet(set, e, v);
}

/// An arithmetic tree over DECIMAL and integer leaves whose every operation is DECIMAL arithmetic.
pub fn exactTree(e: Expr) bool {
    if (e.ref()) |r| {
        check.answered(.exact_tree);
        return r.program.prop(.exact, r.node);
    }
    check.fallback(e, .exact_tree);
    return tree.exactTree(e);
}

/// An arithmetic tree over FLOAT and DOUBLE leaves whose every operation is DOUBLE arithmetic.
pub fn floatTreeSafe(e: Expr) bool {
    if (e.ref()) |r| {
        check.answered(.float_safe);
        return r.program.prop(.float_safe, r.node);
    }
    check.fallback(e, .float_safe);
    return tree.floatTreeSafe(e);
}

/// An arithmetic tree of DECIMAL columns and literals the exact tiles can fold: `+ - *` whose operand and result types
/// the tiles' proof follows (`exact_tiles.admits`).
pub fn tilesTree(e: Expr) bool {
    if (e.ref()) |r| {
        if (r.program.tree_plans) return tree.tilesTree(e);
        check.answered(.tiles_tree);
        return r.program.prop(.tiles, r.node);
    }
    check.fallback(e, .tiles_tree);
    return tree.tilesTree(e);
}

/// Whether evaluating `e` over flat decoded columns can never raise a data error.
pub fn cannotFail(e: Expr) bool {
    if (e.ref()) |r| {
        check.answered(.cannot_fail);
        return r.program.prop(.cannot_fail, r.node);
    }
    check.fallback(e, .cannot_fail);
    return tree.cannotFail(e);
}

/// Whether evaluating predicate `f` over flat decoded columns can never raise a data error.
pub fn filterCannotFail(f: filter_ast.Filter) bool {
    return switch (f) {
        .and_filter, .or_filter => |c| for (c.children) |child| {
            if (!filterCannotFail(child)) break false;
        } else true,
        .expr => |x| ast.Type.promote(x.left.typeOf(), x.right.typeOf()) != .dec and
            cannotFail(x.left.*) and cannotFail(x.right.*),
        .expr_like => |m| cannotFail(m.expr.*),
        .expr_in => |e| cannotFail(e.expr.*),
        .expr_null_check => |m| cannotFail(m.expr.*),
        .lookup => false,
        else => true,
    };
}

/// The program a plan of kind `walker` (`float_plan`, `exact_plan`, `exact_tiles`) is made from: the one `e` is tied
/// to. Null where the plan flattens the tree: `e` has no program, which is a gap the check counts, or the reference is
/// asked for (`Program.tree_plans`), which is not. A leaf is tied to nothing and a plan of one reads its tree.
pub fn planFrom(e: Expr, walker: check.Walker) ?*const ast.Ref {
    if (e.ref()) |r| {
        if (r.program.tree_plans) return null;
        check.answered(walker);
        return r;
    }
    check.fallback(e, walker);
    return null;
}

/// The interval `e` spans if it is a fault-free integer tree each of whose columns is a bare key of `keys`.
pub fn range(e: Expr, keys: []const Expr) ?program.Range {
    if (e.ref()) |r| {
        check.answered(.range);
        const rg = r.program.prop(.range, r.node) orelse return null;
        for (r.program.columns(r.node)) |ci| if (keyOf(ci, keys) == null) return null;
        return rg;
    }
    check.fallback(e, .range);
    return tree.range(e, keys);
}

/// The index in `keys` of the bare key holding the first column `e` reads, left to right.
pub fn firstKey(e: Expr, keys: []const Expr) ?usize {
    if (e.ref()) |r| {
        const first = r.program.prop(.first_col, r.node);
        return if (first == program.none) null else keyOf(first, keys);
    }
    check.fallback(e, .range);
    return tree.firstColumn(e, keys);
}

fn keyOf(ci: usize, keys: []const Expr) ?usize {
    for (keys, 0..) |k, i| if (k == .col_ref and k.col_ref.col_idx == ci) return i;
    return null;
}

/// The lone column `e` reads, if every column reference in `e` targets that column (excluding CASE).
pub fn singleColRef(e: Expr) ?ast.ColRef {
    var ref: ?ast.ColRef = null;
    return if (collectCol(e, &ref)) ref else null;
}

/// The one column `e` reads, in CASE conditions too; null when it reads none or several.
pub fn soleColumn(e: Expr) ?usize {
    var found: ?usize = null;
    return if (readsOnly(e, &found)) found else null;
}

fn readsOnly(e: Expr, found: *?usize) bool {
    return switch (e) {
        .literal => true,
        .col_ref => |c| sameColumn(found, c.col_idx),
        .binop => |b| readsOnly(b.left.*, found) and readsOnly(b.right.*, found),
        .call => |c| for (c.args) |a| {
            if (!readsOnly(a.*, found)) break false;
        } else true,
        .case_ => |c| for (c.whens) |w| {
            if (!filterReadsOnly(w.cond, found)) break false;
            if (w.then) |t| if (!readsOnly(t.*, found)) break false;
        } else if (c.else_) |x| readsOnly(x.*, found) else true,
    };
}

fn filterReadsOnly(f: filter_ast.Filter, found: *?usize) bool {
    return switch (f) {
        .and_filter, .or_filter => |c| for (c.children) |child| {
            if (!filterReadsOnly(child, found)) break false;
        } else true,
        .expr => |x| readsOnly(x.left.*, found) and readsOnly(x.right.*, found),
        .expr_like => |m| readsOnly(m.expr.*, found),
        .expr_in => |e| readsOnly(e.expr.*, found),
        .expr_null_check => |m| readsOnly(m.expr.*, found),
        .lookup => false,
        inline else => |leaf| sameColumn(found, leaf.col_idx),
    };
}

fn sameColumn(found: *?usize, ci: usize) bool {
    if (found.*) |first| return first == ci;
    found.* = ci;
    return true;
}

/// The lone column index `x` reads across both sides, if any (excluding CASE).
pub fn singleCompareCol(x: filter_ast.ExprCompare) ?usize {
    var ref: ?ast.ColRef = null;
    return if (collectCol(x.left.*, &ref) and collectCol(x.right.*, &ref))
        (if (ref) |c| c.col_idx else null)
    else
        null;
}

fn collectCol(e: Expr, ref: *?ast.ColRef) bool {
    return switch (e) {
        .literal => true,
        .col_ref => |c| if (ref.*) |p| p.col_idx == c.col_idx else blk: {
            ref.* = c;
            break :blk true;
        },
        .binop => |b| collectCol(b.left.*, ref) and collectCol(b.right.*, ref),
        .call => |c| for (c.args) |a| {
            if (!collectCol(a.*, ref)) break false;
        } else true,
        .case_ => false,
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// The tree's answers: the reference, and the answer for a node without a program
//
// These walk a tree and nothing else, with one exception that the check relies on not mattering: a CASE condition holds
// a predicate, and the predicate walkers of `filter/ast.zig` ask `plan_facts` about its expression sides, which answer
// from a program where the side is tied to one. The check runs before any tree is tied, so for it every walk here is
// the tree's own; afterwards they are the answer for whatever is not tied.

pub const tree = struct {
    pub fn mentions(e: Expr, ci: usize) bool {
        return switch (e) {
            .literal => false,
            .col_ref => |c| c.col_idx == ci,
            .binop => |b| tree.mentions(b.left.*, ci) or tree.mentions(b.right.*, ci),
            .call => |c| for (c.args) |arg| {
                if (tree.mentions(arg.*, ci)) break true;
            } else false,
            .case_ => |c| blk: {
                for (c.whens) |w| {
                    if (filter_ast.reads(w.cond, ci)) break :blk true;
                    if (w.then) |t| if (tree.mentions(t.*, ci)) break :blk true;
                }
                if (c.else_) |other| if (tree.mentions(other.*, ci)) break :blk true;
                break :blk false;
            },
        };
    }

    pub fn markSet(set: []bool, e: Expr, v: bool) void {
        switch (e) {
            .literal => {},
            .col_ref => |c| if (c.col_idx < set.len) {
                set[c.col_idx] = v;
            },
            .binop => |b| {
                tree.markSet(set, b.left.*, v);
                tree.markSet(set, b.right.*, v);
            },
            .call => |c| for (c.args) |a| tree.markSet(set, a.*, v),
            .case_ => |c| {
                for (c.whens) |w| {
                    filter_ast.markAllColumns(w.cond, set, v);
                    if (w.then) |t| tree.markSet(set, t.*, v);
                }
                if (c.else_) |other| tree.markSet(set, other.*, v);
            },
        }
    }

    pub fn exactTree(e: Expr) bool {
        return switch (e) {
            .literal => |l| l == .dec or l == .i64,
            .col_ref => |c| c.expr_type == .dec or c.expr_type == .i64,
            .binop => |b| b.result_type == .dec and tree.exactTree(b.left.*) and tree.exactTree(b.right.*),
            else => false,
        };
    }

    pub fn floatTreeSafe(e: Expr) bool {
        return switch (e) {
            .literal => |l| l != .str,
            .col_ref => |c| c.expr_type == .f64 and (c.physical_type == .FLOAT or c.physical_type == .DOUBLE),
            .binop => |b| b.result_type == .f64 and b.op != .concat and
                tree.floatTreeSafe(b.left.*) and tree.floatTreeSafe(b.right.*),
            .call, .case_ => false,
        };
    }

    pub fn tilesTree(e: Expr) bool {
        return switch (e) {
            .literal => |l| (l == .dec or l == .i64) and tilesLiteral(l),
            .col_ref => |c| c.expr_type == .dec and (c.physical_type == .INT32 or c.physical_type == .INT64) and
                !c.unsigned_32 and !c.unsigned_64,
            .binop => |b| blk: {
                if (b.result_type != .dec or b.dec == null) break :blk false;
                const spec = b.dec.?;
                const ls = b.left.decSpec() orelse break :blk false;
                const rs = b.right.decSpec() orelse break :blk false;
                switch (b.op) {
                    // Past 38 digits the common type caps and checks each operand on its own.
                    .add, .sub => if (@as(u16, @max(ls.precision - ls.scale, rs.precision - rs.scale)) +
                        @max(ls.scale, rs.scale) > ast.Dec.max_precision or
                        spec.scale < ls.scale or spec.scale < rs.scale or spec.scale - @min(ls.scale, rs.scale) > 18)
                        break :blk false,
                    .mul => if (@as(u16, ls.scale) + rs.scale != spec.scale) break :blk false,
                    else => break :blk false,
                }
                break :blk tree.tilesTree(b.left.*) and tree.tilesTree(b.right.*);
            },
            else => false,
        };
    }

    fn tilesLiteral(l: ast.Literal) bool {
        return switch (l) {
            .i64 => true,
            .dec => |d| std.math.cast(i64, d.unscaled) != null,
            else => false,
        };
    }

    pub fn cannotFail(e: Expr) bool {
        return switch (e) {
            .literal => true,
            .col_ref => |c| c.physical_type != .INT96 and !c.unsigned_64,
            .binop => |b| tree.cannotFail(b.left.*) and tree.cannotFail(b.right.*) and switch (b.result_type) {
                .f64 => b.op != .intdiv and b.op != .concat,
                .str => b.op == .concat,
                .i64 => if (tree.intRange(e)) |rg| program.intRangeFits(b.int, rg) else false,
                .dec => program.decBinSafe(b.op, b.dec, b.left.decSpec(), b.right.decSpec()),
            },
            .call => |c| blk: {
                for (c.args) |a| if (!tree.cannotFail(a.*)) break :blk false;
                const a0 = if (c.args.len > 0) c.args[0].typeOf() else null;
                const t0 = if (c.args.len > 0) c.args[0].temporal() else null;
                break :blk program.callCannotFail(c.func, c.lenient, c.result_type == .dec, a0, t0);
            },
            .case_ => |c| c.result_type != .dec and (if (c.else_) |o| tree.cannotFail(o.*) else true) and
                for (c.whens) |w| {
                    const bad_then = if (w.then) |t| !tree.cannotFail(t.*) else false;
                    if (!tree.filterCannotFail(w.cond) or bad_then) break false;
                } else true,
        };
    }

    pub fn filterCannotFail(f: filter_ast.Filter) bool {
        return switch (f) {
            .and_filter, .or_filter => |c| for (c.children) |child| {
                if (!tree.filterCannotFail(child)) break false;
            } else true,
            .expr => |x| ast.Type.promote(x.left.typeOf(), x.right.typeOf()) != .dec and
                tree.cannotFail(x.left.*) and tree.cannotFail(x.right.*),
            .expr_like => |m| tree.cannotFail(m.expr.*),
            .expr_in => |e| tree.cannotFail(e.expr.*),
            .expr_null_check => |m| tree.cannotFail(m.expr.*),
            .lookup => false,
            else => true,
        };
    }

    fn intRange(e: Expr) ?program.Range {
        return switch (e) {
            .literal => |l| if (l == .i64) .{ .lo = l.i64, .hi = l.i64 } else null,
            .col_ref => |c| if (c.expr_type != .i64 or c.unsigned_64) null else switch (c.physical_type) {
                .BOOLEAN => .{ .lo = 0, .hi = 1, .column = true },
                .INT32 => if (c.unsigned_32)
                    .{ .lo = 0, .hi = std.math.maxInt(u32), .column = true }
                else
                    .{ .lo = std.math.minInt(i32), .hi = std.math.maxInt(i32), .column = true },
                .INT64 => .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64), .column = true },
                else => null,
            },
            .binop => |b| blk: {
                const k: program.Kind = if (b.result_type == .i64) .i64 else .f64;
                break :blk program.binRange(b.op, k, tree.intRange(b.left.*), tree.intRange(b.right.*));
            },
            else => null,
        };
    }

    pub fn firstColumn(e: Expr, keys: []const Expr) ?usize {
        return switch (e) {
            .col_ref => |c| keyOf(c.col_idx, keys),
            .binop => |b| tree.firstColumn(b.left.*, keys) orelse tree.firstColumn(b.right.*, keys),
            else => null,
        };
    }

    pub fn range(e: Expr, keys: []const Expr) ?program.Range {
        return switch (e) {
            .literal => |l| if (l == .i64) .{ .lo = l.i64, .hi = l.i64 } else null,
            .col_ref => if (tree.firstColumn(e, keys) != null) tree.intRange(e) else null,
            .binop => |b| blk: {
                const k: program.Kind = if (b.result_type == .i64) .i64 else .f64;
                break :blk program.binRange(b.op, k, tree.range(b.left.*, keys), tree.range(b.right.*, keys));
            },
            else => null,
        };
    }
};
