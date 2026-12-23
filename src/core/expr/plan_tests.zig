//! The specialized plans made from the query's program beside the same plans made from its tree: `FloatPlan`,
//! `ExactPlan` and the exact tiles. Every comparison binds one set of trees twice, a copy tied to a program and a copy
//! with none, and holds the two plans to the same nodes, the same estimates and the same columns or the same
//! error. What a program may not change is which of two failing nodes a query reports, so the pins below put the faults where the
//! array's order and the tree's differ.
const std = @import("std");
const ast = @import("ast.zig");
const agg = @import("agg.zig");
const eval = @import("eval.zig");
const exact_tiles = @import("exact_tiles.zig");
const filter_eval = @import("../filter/eval.zig");
const memory = @import("../memory.zig");
const path_registry = @import("../path_registry.zig");
const plan_facts = @import("plan_facts.zig");
const program = @import("program.zig");
const schema = @import("../schema.zig");
const selection = @import("../filter/selection.zig");
const testing = std.testing;

const Batch = filter_eval.Batch;
const Column = Batch.Column;
const Sel = selection.SelectionVector;
const AggCall = agg.AggCall;
const Error = eval.Error;

// ---------------------------------------------------------------------------------------------------------------------
// Trees

fn node(a: std.mem.Allocator, e: ast.Expr) !*ast.Expr {
    const p = try a.create(ast.Expr);
    p.* = e;
    return p;
}

fn dcol(a: std.mem.Allocator, idx: usize, precision: u8, scale: u8, physical: schema.Type) !*ast.Expr {
    return node(a, .{ .col_ref = .{
        .col_idx = idx,
        .physical_type = physical,
        .expr_type = .dec,
        .dec = .{ .precision = precision, .scale = scale },
    } });
}

fn icol(a: std.mem.Allocator, idx: usize) !*ast.Expr {
    return node(a, .{ .col_ref = .{ .col_idx = idx, .physical_type = .INT64, .expr_type = .i64 } });
}

fn fcol(a: std.mem.Allocator, idx: usize, physical: schema.Type) !*ast.Expr {
    return node(a, .{ .col_ref = .{ .col_idx = idx, .physical_type = physical, .expr_type = .f64 } });
}

fn lit(a: std.mem.Allocator, v: i64) !*ast.Expr {
    return node(a, .{ .literal = .{ .i64 = v } });
}

fn flit(a: std.mem.Allocator, v: f64) !*ast.Expr {
    return node(a, .{ .literal = .{ .f64 = v } });
}

fn dlit(a: std.mem.Allocator, unscaled: i128, precision: u8, scale: u8) !*ast.Expr {
    return node(a, .{ .literal = .{ .dec = .{
        .unscaled = unscaled,
        .spec = .{ .precision = precision, .scale = scale },
        .f = @as(f64, @floatFromInt(unscaled)) / @as(f64, @floatFromInt(ast.pow10(scale))),
    } } });
}

/// A DECIMAL `+ - *` the way the binder types it, or with the result type `spec` where a test wants another.
fn dbin(a: std.mem.Allocator, op: ast.Op, l: *ast.Expr, r: *ast.Expr, spec: ?ast.Dec) !*ast.Expr {
    // Two integers make an integer, as the binder types it: a DECIMAL operation has a DECIMAL operand.
    if (l.typeOf() != .dec and r.typeOf() != .dec) return error.NotDecimal;
    const ls = l.decSpec().?;
    const rs = r.decSpec().?;
    const typed = spec orelse switch (op) {
        .add, .sub => ast.Dec.addSub(ls, rs),
        .mul => try ast.Dec.mul(ls, rs),
        else => return error.TestUnexpectedResult,
    };
    return node(a, .{ .binop = .{
        .op = op,
        .left = l,
        .right = r,
        .result_type = .dec,
        .depth = 1 + @max(l.depth(), r.depth()),
        .dec = typed,
    } });
}

fn fbin(a: std.mem.Allocator, op: ast.Op, l: *ast.Expr, r: *ast.Expr) !*ast.Expr {
    // As the binder types it: a division is always DOUBLE, anything else follows its operands.
    const result: ast.Type = if (op == .div or l.typeOf() == .f64 or r.typeOf() == .f64) .f64 else .i64;
    return node(a, .{ .binop = .{
        .op = op,
        .left = l,
        .right = r,
        .result_type = result,
        .depth = 1 + @max(l.depth(), r.depth()),
    } });
}

/// `e` as text, for a failing case of a random test to say which tree it was.
fn show(a: std.mem.Allocator, e: *const ast.Expr) ![]const u8 {
    return switch (e.*) {
        .literal => |l| switch (l) {
            .i64 => |v| std.fmt.allocPrint(a, "{d}", .{v}),
            .i128 => |v| std.fmt.allocPrint(a, "{d}", .{v}),
            .f64 => |v| std.fmt.allocPrint(a, "{d}f", .{v}),
            .dec => |d| std.fmt.allocPrint(a, "{d}d{d}", .{ d.unscaled, d.spec.scale }),
            .str => |v| std.fmt.allocPrint(a, "'{s}'", .{v}),
            .bool_ => |v| std.fmt.allocPrint(a, "{}", .{v}),
            .null_ => "NULL",
        },
        .col_ref => |c| std.fmt.allocPrint(a, "c{d}", .{c.col_idx}),
        .binop => |b| std.fmt.allocPrint(a, "({s} {s} {s})", .{
            try show(a, b.left),
            @tagName(b.op),
            try show(a, b.right),
        }),
        else => "?",
    };
}

/// `e` with no program: a tree already tied to one is left with it, so each program is built over its own copy.
fn clone(a: std.mem.Allocator, e: *const ast.Expr) !*ast.Expr {
    const out = try a.create(ast.Expr);
    out.* = e.*;
    switch (e.*) {
        .binop => |b| {
            var copy = b;
            copy.left = try clone(a, b.left);
            copy.right = try clone(a, b.right);
            copy.ref = null;
            out.* = .{ .binop = copy };
        },
        else => {},
    }
    return out;
}

fn callOf(e: *const ast.Expr, func: agg.AggFunc) AggCall {
    return .{
        .func = func,
        .arg = e.*,
        .result = switch (e.typeOf()) {
            .dec => .dec,
            .f64 => .f64,
            else => .i64,
        },
        .where = null,
        .alias = "s",
    };
}

/// One call per tree, the trees copied: those that are tied to a fresh program (`tree_plans` is the reference switch),
/// and those with none.
const Pair = struct {
    tied: []AggCall,
    plain: []AggCall,
    prog: *const program.Program,

    fn init(a: std.mem.Allocator, trees: []const *ast.Expr, tree_plans: bool) !Pair {
        const tied = try a.alloc(AggCall, trees.len);
        const plain = try a.alloc(AggCall, trees.len);
        for (trees, tied, plain) |t, *tc, *pc| {
            tc.* = callOf(try clone(a, t), .sum);
            pc.* = callOf(try clone(a, t), .sum);
        }
        const roots: program.AggregateRoots = .{ .calls = tied };
        var b = program.Builder.init(a, a, null, false);
        b.tree_plans = tree_plans;
        try roots.add(&b);
        const prog = try b.finish();
        b.attach(prog);
        return .{ .tied = tied, .plain = plain, .prog = prog };
    }
};

// ---------------------------------------------------------------------------------------------------------------------
// Columns

fn expectSameColumn(want: Column, got: Column) !void {
    try testing.expectEqual(std.meta.activeTag(want), std.meta.activeTag(got));
    switch (want) {
        inline .f64, .i64, .i128 => |w, tag| {
            const g = @field(got, @tagName(tag));
            try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(w.values), std.mem.sliceAsBytes(g.values));
            try testing.expectEqual(w.has_nulls, g.has_nulls);
            try testing.expectEqual(w.max_def, g.max_def);
            try testing.expectEqual(w.def_levels == null, g.def_levels == null);
            if (w.def_levels) |wd| try testing.expectEqualSlices(u32, wd, g.def_levels.?);
        },
        else => return error.TestUnexpectedResult,
    }
}

/// The two outcomes are one: the same column, or the same error.
fn expectSameOutcome(want: Error!Column, got: Error!Column) !void {
    if (want) |w| {
        const g = got catch |err| {
            std.debug.print("tree answered, program failed with {s}\n", .{@errorName(err)});
            return error.TestUnexpectedResult;
        };
        try expectSameColumn(w, g);
    } else |err| {
        if (got) |_| {
            std.debug.print("tree failed with {s}, program answered\n", .{@errorName(err)});
            return error.TestUnexpectedResult;
        } else |other| try testing.expectEqual(err, other);
    }
}

fn levels(a: std.mem.Allocator, rnd: std.Random, n: usize, null_share: u8) !?[]u32 {
    if (null_share == 0) return null;
    const d = try a.alloc(u32, n);
    for (d) |*x| x.* = @intFromBool(rnd.uintLessThan(u16, 256) >= null_share);
    return d;
}

fn flat(comptime tag: std.meta.Tag(Column), values: anytype, def: ?[]const u32) Column {
    const any = if (def) |d| std.mem.indexOfScalar(u32, d, 0) != null else false;
    return @unionInit(Column, @tagName(tag), .{
        .values = values,
        .def_levels = def,
        .max_def = if (def != null) 1 else 0,
        .has_nulls = any,
    });
}

// ---------------------------------------------------------------------------------------------------------------------
// FloatPlan

const float_lookup = [_]?usize{ 0, 1, 2 };

const FloatFixture = struct {
    cols: [3]Column,

    fn init(a: std.mem.Allocator, rnd: std.Random, n: usize, null_share: u8) !FloatFixture {
        const x = try a.alloc(f64, n);
        const y = try a.alloc(f32, n);
        const z = try a.alloc(f64, n);
        for (0..n) |i| {
            x[i] = switch (rnd.uintLessThan(u8, 16)) {
                0 => std.math.nan(f64),
                1 => std.math.inf(f64),
                2 => -0.0,
                else => (rnd.float(f64) - 0.5) * 1000,
            };
            y[i] = @floatCast((rnd.float(f64) - 0.5) * 100);
            z[i] = if (rnd.uintLessThan(u8, 8) == 0) 0 else rnd.float(f64) * 7;
        }
        return .{ .cols = .{
            flat(.f64, x, try levels(a, rnd, n, null_share)),
            flat(.f32, y, null),
            flat(.f64, z, try levels(a, rnd, n, null_share / 2)),
        } };
    }
};

fn randomFloat(a: std.mem.Allocator, rnd: std.Random, depth: u8) !*ast.Expr {
    if (depth == 0 or rnd.uintLessThan(u8, 4) == 0) return switch (rnd.uintLessThan(u8, 8)) {
        0 => flit(a, 2.5),
        1 => lit(a, 3),
        2 => fcol(a, 1, .FLOAT),
        3, 4 => fcol(a, 2, .DOUBLE),
        else => fcol(a, 0, .DOUBLE),
    };
    const ops = [_]ast.Op{ .add, .sub, .mul, .div, .mod };
    const l = try randomFloat(a, rnd, depth - 1);
    const r = try randomFloat(a, rnd, depth - 1);
    return fbin(a, ops[rnd.uintLessThan(usize, ops.len)], l, r);
}

fn expectFloatPlansAgree(a: std.mem.Allocator, trees: []const *ast.Expr, batch: *const Batch, tree_plans: bool) !void {
    const pair = try Pair.init(a, trees, tree_plans);
    var plain: eval.FloatPlan = .{};
    var tied: eval.FloatPlan = .{};
    const roots = try a.alloc(?usize, trees.len);
    var declined = false;
    for (pair.plain, pair.tied, roots) |*pc, *tc, *root| {
        root.* = try plain.add(a, batch, &float_lookup, &pc.arg.?);
        const other = try tied.add(a, batch, &float_lookup, &tc.arg.?);
        if (root.* != other) {
            std.debug.print("float roots differ: tree {?d}, program {?d}\n", .{ root.*, other });
            for (trees) |t| std.debug.print("  {s}\n", .{try show(a, t)});
        }
        try testing.expectEqual(root.*, other);
        // A caller abandons the plan at the first root it declines, and what is left of it is nobody's.
        if (root.* == null) {
            declined = true;
            break;
        }
    }
    if (declined) return;
    try testing.expectEqual(plain.nodes.items.len, tied.nodes.items.len);
    try testing.expectEqual(plain.liveBytesPerRow(), tied.liveBytesPerRow());
    try testing.expect(!plain.from_program);
    try testing.expectEqual(!tree_plans, tied.from_program);
    _ = path_registry.drain();
    const want = try plain.evaluate(a, batch, &float_lookup);
    try testing.expect(!path_registry.drain().has(.float_plan_program));
    const got = try tied.evaluate(a, batch, &float_lookup);
    try testing.expectEqual(!tree_plans, path_registry.drain().has(.float_plan_program));
    for (want, got) |w, g| try expectSameColumn(w, g);
}

test "a float plan from the program has the nodes, the estimate and the values of the tree's" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(4);
    const rnd = prng.random();
    var plans: usize = 0;
    for (0..300) |round| {
        const n: usize = 130 + round % 70;
        const fx = try FloatFixture.init(a, rnd, n, if (round % 3 == 0) 0 else 90);
        var sel = try Sel.init(a, n);
        for (0..n) |i| if (i % 5 == 0) sel.set(i, false);
        const batch: Batch = .{
            .cols = &fx.cols,
            .num_rows = n,
            .sel = if (round % 2 == 0) &sel else null,
        };
        const roots = try a.alloc(*ast.Expr, 2 + round % 3);
        // Roots built over one pool of subtrees, so the common ones are shared across roots.
        const pool = try a.alloc(*ast.Expr, 4);
        for (pool) |*p| p.* = try randomFloat(a, rnd, 2);
        for (roots) |*r| r.* = try fbin(a, .add, pool[rnd.uintLessThan(usize, pool.len)], try randomFloat(a, rnd, 2));
        try expectFloatPlansAgree(a, roots, &batch, false);
        // Asked for as the reference, the program is left alone and the plan is the tree's.
        try expectFloatPlansAgree(a, roots, &batch, true);
        plans += 1;
    }
    try testing.expectEqual(@as(usize, 300), plans);
}

test "a float plan declines what the tree's declines, and nodes are shared as the tree shares them" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(5);
    const fx = try FloatFixture.init(a, prng.random(), 100, 40);
    const batch: Batch = .{ .cols = &fx.cols, .num_rows = 100 };
    // A column the batch holds as another lane, an integer sub-expression mixed with DOUBLE now admits equally in both
    // tree and program plans, while a mismatched-lane column and a missing column still decline both plans.
    const x = try fcol(a, 0, .DOUBLE);
    const shared = try fbin(a, .add, x, try flit(a, 1));
    const declines = [_]*ast.Expr{
        try fbin(a, .add, x, try icol(a, 1)),
        try fbin(a, .add, x, try fcol(a, 2, .DOUBLE)),
    };
    // Column 2 is one this batch does not hold, as far as the lookup says.
    const lookups = [_][3]?usize{ float_lookup, .{ 0, 1, null } };
    for (declines, lookups) |d, lookup| {
        const pair = try Pair.init(a, &.{d}, false);
        var plain: eval.FloatPlan = .{};
        var tied: eval.FloatPlan = .{};
        try testing.expectEqual(@as(?usize, null), try plain.add(a, &batch, &lookup, &pair.plain[0].arg.?));
        try testing.expectEqual(@as(?usize, null), try tied.add(a, &batch, &lookup, &pair.tied[0].arg.?));
    }
    // Mixed DOUBLE + integer sub-expression admits identically in tree and program plans.
    {
        const mixed = try fbin(a, .add, x, try fbin(a, .add, try lit(a, 2), try lit(a, 3)));
        const mpair = try Pair.init(a, &.{mixed}, false);
        var plain: eval.FloatPlan = .{};
        var tied: eval.FloatPlan = .{};
        const want = try plain.add(a, &batch, &float_lookup, &mpair.plain[0].arg.?);
        try testing.expect(want != null);
        try testing.expectEqual(want, try tied.add(a, &batch, &float_lookup, &mpair.tied[0].arg.?));
    }
    // `x + 1` appears as a root and again under `(x + 1) * (x + 1)`: x, 1, x + 1 and the product are the four nodes
    // the tree's plan has, and the program's.
    const roots = [_]*ast.Expr{ shared, try fbin(a, .mul, shared, shared) };
    const pair = try Pair.init(a, &roots, false);
    var plain: eval.FloatPlan = .{};
    var tied: eval.FloatPlan = .{};
    for (pair.plain, pair.tied) |*pc, *tc| {
        const want = try plain.add(a, &batch, &float_lookup, &pc.arg.?);
        try testing.expectEqual(want, try tied.add(a, &batch, &float_lookup, &tc.arg.?));
    }
    try testing.expectEqual(@as(usize, 4), plain.nodes.items.len);
    try testing.expectEqual(@as(usize, 4), tied.nodes.items.len);
}

// ---------------------------------------------------------------------------------------------------------------------
// ExactPlan

/// Columns: 0 and 1 DECIMAL(18,2) and (9,4) as the decoder hands them over (a lane of 64 or 32 bits and its unscaled
/// values), 2 and 3 DECIMAL(30,0) in 128 bits, 4 an INTEGER column in its own lane, 5 a DECIMAL column that arrived
/// with no unscaled values.
const exact_lookup = [_]?usize{ 0, 1, 2, 3, 4, 5 };

const ExactFixture = struct {
    cols: [6]Column,

    fn init(a: std.mem.Allocator, rnd: std.Random, n: usize, big: u8, null_share: u8) !ExactFixture {
        const c0 = try a.alloc(i64, n);
        const c1 = try a.alloc(i32, n);
        const c2 = try a.alloc(i128, n);
        const c3 = try a.alloc(i128, n);
        const c4 = try a.alloc(i64, n);
        const c5 = try a.alloc(i64, n);
        for (0..n) |i| {
            const wide = rnd.uintLessThan(u8, 255) < big;
            c0[i] = if (wide)
                999_999_999_999_999_000 + rnd.intRangeAtMost(i64, 0, 900)
            else
                rnd.intRangeAtMost(i64, -5000, 5000);
            c1[i] = rnd.intRangeAtMost(i32, -9000, 9000);
            c2[i] = if (wide)
                std.math.pow(i128, 10, 20) + rnd.intRangeAtMost(i64, 0, 9)
            else
                rnd.intRangeAtMost(i64, -100, 100);
            c3[i] = if (wide) -std.math.pow(i128, 10, 20) else rnd.intRangeAtMost(i64, -100, 100);
            c4[i] = rnd.intRangeAtMost(i64, -50, 50);
            c5[i] = rnd.intRangeAtMost(i64, -50, 50);
        }
        var c0c = flat(.i64, c0, try levels(a, rnd, n, null_share));
        c0c.i64.unscaled = .{ .i64 = c0 };
        var c1c = flat(.i32, c1, null);
        c1c.i32.unscaled = .{ .i32 = c1 };
        var c4c = flat(.i64, c4, try levels(a, rnd, n, null_share / 2));
        c4c.i64.unscaled = null;
        return .{ .cols = .{
            c0c,
            c1c,
            flat(.i128, c2, null),
            flat(.i128, c3, try levels(a, rnd, n, null_share)),
            c4c,
            flat(.i64, c5, null),
        } };
    }
};

fn leafColumn(a: std.mem.Allocator, k: usize) !*ast.Expr {
    return switch (k) {
        0 => dcol(a, 0, 18, 2, .INT64),
        1 => dcol(a, 1, 9, 4, .INT32),
        2 => dcol(a, 2, 30, 0, .FIXED_LEN_BYTE_ARRAY),
        3 => dcol(a, 3, 30, 0, .FIXED_LEN_BYTE_ARRAY),
        4 => icol(a, 4),
        else => dcol(a, 5, 12, 3, .INT64),
    };
}

fn randomExact(a: std.mem.Allocator, rnd: std.Random, depth: u8) !*ast.Expr {
    if (depth == 0 or rnd.uintLessThan(u8, 4) == 0) return switch (rnd.uintLessThan(u8, 9)) {
        0 => lit(a, rnd.intRangeAtMost(i64, -3, 9)),
        1 => dlit(a, rnd.intRangeAtMost(i64, 1, 99), 4, 2),
        else => leafColumn(a, rnd.uintLessThan(usize, 5)),
    };
    const ops = [_]ast.Op{ .add, .sub, .mul };
    const l = try randomExact(a, rnd, depth - 1);
    var r = try randomExact(a, rnd, depth - 1);
    if (l.typeOf() != .dec and r.typeOf() != .dec) r = try leafColumn(a, 0);
    return dbin(a, ops[rnd.uintLessThan(usize, ops.len)], l, r, null) catch leafColumn(a, 0);
}

const Tally = struct { answered: usize = 0, failed: usize = 0 };

test "exact plan shares columns between tree and program roots" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cols = try faultColumns(a, 8);
    const batch: Batch = .{ .cols = &cols, .num_rows = 8 };
    const col = try leafColumn(a, 0);
    const roots = [_]*ast.Expr{
        try dbin(a, .add, col, try lit(a, 1), null),
        try dbin(a, .sub, col, try lit(a, 2), null),
    };
    const pair = try Pair.init(a, &roots, false);
    for ([_]bool{ false, true }) |program_first| {
        var mixed: eval.ExactPlan = .{};
        var plain: eval.ExactPlan = .{};
        var ids: [2]usize = undefined;
        var expected: [2]usize = undefined;
        for (0..2) |i| {
            const source = if ((i == 0) == program_first) &pair.tied[i] else &pair.plain[i];
            ids[i] = (try mixed.add(a, &batch, &exact_lookup, &source.arg.?)).?;
            expected[i] = (try plain.add(a, &batch, &exact_lookup, &pair.plain[i].arg.?)).?;
        }
        try testing.expectEqual(plain.nodes.items.len, mixed.nodes.items.len);
        for (0..2) |i| try expectSameOutcome(
            plain.evaluate(a, &batch, &exact_lookup, expected[i]),
            mixed.evaluate(a, &batch, &exact_lookup, ids[i]),
        );
    }
}

/// Binds `trees` twice and evaluates every root of each plan in `order`, each on a fresh plan: the same node count, and
/// per root the same column or the same error. `tally` counts which of the two the roots came to.
fn expectExactPlansAgree(
    a: std.mem.Allocator,
    trees: []const *ast.Expr,
    batch: *const Batch,
    order: []const usize,
    tree_plans: bool,
    tally: *Tally,
) !void {
    const pair = try Pair.init(a, trees, tree_plans);
    var plain: eval.ExactPlan = .{};
    var tied: eval.ExactPlan = .{};
    const roots = try a.alloc(usize, trees.len);
    for (pair.plain, pair.tied, roots) |*pc, *tc, *root| {
        const want = try plain.add(a, batch, &exact_lookup, &pc.arg.?);
        const got = try tied.add(a, batch, &exact_lookup, &tc.arg.?);
        if (want != got) {
            std.debug.print("exact roots differ: tree {?d}, program {?d}\n", .{ want, got });
            for (trees) |t| std.debug.print("  {s}\n", .{try show(a, t)});
        }
        try testing.expectEqual(want, got);
        root.* = want orelse return;
    }
    try testing.expectEqual(plain.nodes.items.len, tied.nodes.items.len);
    try testing.expectEqual(plain.liveBytesPerRow(), tied.liveBytesPerRow());
    try testing.expectEqual(!tree_plans, tied.from_program);
    for (order, 0..) |k, step| {
        _ = path_registry.drain();
        const want = plain.evaluate(a, batch, &exact_lookup, roots[k]);
        try testing.expect(!path_registry.drain().has(.exact_plan_program));
        const got = tied.evaluate(a, batch, &exact_lookup, roots[k]);
        // A root whose column an earlier root left is read from it and marks nothing: the first call must mark.
        const marked = path_registry.drain().has(.exact_plan_program);
        if (step == 0) try testing.expectEqual(!tree_plans, marked) else try testing.expect(!tree_plans or !marked);
        try expectSameOutcome(want, got);
        if (got) |_| tally.answered += 1 else |_| tally.failed += 1;
    }
}

test "an exact plan read from the program answers what the tree's does, root by root, in any order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(6);
    const rnd = prng.random();
    var tally: Tally = .{};
    for (0..400) |round| {
        const n: usize = 70 + round % 60;
        const fx = try ExactFixture.init(a, rnd, n, if (round % 4 == 0) 40 else 0, if (round % 3 == 0) 0 else 70);
        var sel = try Sel.init(a, n);
        for (0..n) |i| if (i % 4 == 1) sel.set(i, false);
        const batch: Batch = .{ .cols = &fx.cols, .num_rows = n, .sel = if (round % 2 == 0) &sel else null };
        const roots = try a.alloc(*ast.Expr, 2 + round % 3);
        const pool = try a.alloc(*ast.Expr, 3);
        for (pool) |*p| p.* = try randomExact(a, rnd, 2);
        for (roots) |*r| {
            const other = try randomExact(a, rnd, 2);
            r.* = dbin(a, .add, pool[rnd.uintLessThan(usize, pool.len)], other, null) catch
                try dbin(a, .add, try leafColumn(a, 0), other, null);
        }
        const forward = try a.alloc(usize, roots.len);
        const backward = try a.alloc(usize, roots.len);
        for (forward, backward, 0..) |*f, *b, i| {
            f.* = i;
            b.* = roots.len - 1 - i;
        }
        try expectExactPlansAgree(a, roots, &batch, forward, false, &tally);
        try expectExactPlansAgree(a, roots, &batch, backward, false, &tally);
        try expectExactPlansAgree(a, roots, &batch, forward, true, &tally);
    }
    // The comparison had both outcomes to compare.
    std.debug.print("exact plans: {d} roots answered alike, {d} failed alike\n", .{ tally.answered, tally.failed });
    try testing.expect(tally.answered > 400);
    try testing.expect(tally.failed > 20);
}

/// The columns a fault pin reads: a (30,0) and b (30,0) of 10^20, so `a * b` leaves 38 digits; `c` (18,2) with no
/// unscaled values, which no exact operand can be read from; and `x`, 10^37 at (38,0).
fn faultColumns(a: std.mem.Allocator, n: usize) ![6]Column {
    const big = try a.alloc(i128, n);
    @memset(big, std.math.pow(i128, 10, 20));
    const x = try a.alloc(i128, n);
    @memset(x, std.math.pow(i128, 10, 37));
    const c = try a.alloc(i64, n);
    @memset(c, 1);
    var readable = flat(.i64, c, null);
    readable.i64.unscaled = .{ .i64 = c };
    const no_unscaled = flat(.i64, c, null);
    return .{ readable, readable, flat(.i128, big, null), flat(.i128, big, null), no_unscaled, flat(.i128, x, null) };
}

test "a root reports the fault the tree reaches first, whichever root put a shared node in the array first" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cols = try faultColumns(a, 64);
    const batch: Batch = .{ .cols = &cols, .num_rows = 64 };
    const lookup = [_]?usize{ 0, 1, 2, 3, 4, 5 };
    const col_a = try dcol(a, 2, 30, 0, .FIXED_LEN_BYTE_ARRAY);
    const col_b = try dcol(a, 3, 30, 0, .FIXED_LEN_BYTE_ARRAY);
    const bad = try dcol(a, 4, 18, 2, .INT64);
    const product = try dbin(a, .mul, col_a, col_b, null);
    // Root 0 holds the product first. Root 1 reads the unreadable column before it, root 2 after it.
    const roots = [_]*ast.Expr{
        product,
        try dbin(a, .add, bad, product, null),
        try dbin(a, .add, product, bad, null),
    };
    const pair = try Pair.init(a, &roots, false);
    // The program's array puts the product before root 1's other operand: the order a walk of the array would take.
    const r1 = pair.tied[1].arg.?.binop.ref.?;
    try testing.expect(pair.prog.nodes[r1.node].b < pair.prog.nodes[r1.node].a);
    const expected = [_]Error{ error.DecimalOverflow, error.TypeMismatch, error.DecimalOverflow };
    for ([_][3]usize{ .{ 0, 1, 2 }, .{ 1, 2, 0 }, .{ 2, 1, 0 } }) |order| {
        for ([_][]AggCall{ pair.plain, pair.tied }) |calls| {
            var plan: eval.ExactPlan = .{};
            var ids: [3]usize = undefined;
            for (calls, &ids) |*c, *id| id.* = (try plan.add(a, &batch, &lookup, &c.arg.?)).?;
            for (order) |k| try testing.expectError(expected[k], plan.evaluate(a, &batch, &lookup, ids[k]));
        }
    }
}

test "an operand's rescale fails before the other operand's subtree is read, as in the tree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cols = try faultColumns(a, 64);
    const batch: Batch = .{ .cols = &cols, .num_rows = 64 };
    const lookup = [_]?usize{ 0, 1, 2, 3, 4, 5 };
    const x = try dcol(a, 5, 38, 0, .FIXED_LEN_BYTE_ARRAY);
    const bad = try dcol(a, 4, 10, 10, .INT64);
    // `x + bad * bad` at scale 20: x times 10^20 leaves 128 bits, which the left operand's rescale reports before the
    // right operand's column is looked at, and the right's own column is the one with no values.
    const root = try dbin(a, .add, x, try dbin(a, .mul, bad, bad, null), null);
    const pair = try Pair.init(a, &.{root}, false);
    for ([_][]AggCall{ pair.plain, pair.tied }) |calls| {
        var plan: eval.ExactPlan = .{};
        const id = (try plan.add(a, &batch, &lookup, &calls[0].arg.?)).?;
        try testing.expectError(error.DecimalOverflow, plan.evaluate(a, &batch, &lookup, id));
    }
    // With the left operand in range the right's column is what fails.
    const small = try dcol(a, 0, 18, 2, .INT64);
    const swapped = try dbin(a, .add, small, try dbin(a, .mul, bad, bad, null), null);
    const pair2 = try Pair.init(a, &.{swapped}, false);
    for ([_][]AggCall{ pair2.plain, pair2.tied }) |calls| {
        var plan: eval.ExactPlan = .{};
        const id = (try plan.add(a, &batch, &lookup, &calls[0].arg.?)).?;
        try testing.expectError(error.TypeMismatch, plan.evaluate(a, &batch, &lookup, id));
    }
}

test "a tree of thousands of operations is read and evaluated with no recursion" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(8);
    const n = 64;
    const fx = try ExactFixture.init(a, prng.random(), n, 0, 0);
    const ffx = try FloatFixture.init(a, prng.random(), n, 0);
    const terms = 6000;
    // `(((c + c) + c) + ...)`, built by a loop. Cloning it would recurse, so it is bound once.
    var dec_root = try dcol(a, 0, 18, 2, .INT64);
    var float_root = try fcol(a, 2, .DOUBLE);
    for (0..terms) |_| {
        dec_root = try dbin(a, .add, dec_root, try dcol(a, 1, 9, 4, .INT32), null);
        float_root = try fbin(a, .add, float_root, try fcol(a, 1, .FLOAT));
    }
    var calls = [_]AggCall{ callOf(dec_root, .sum), callOf(float_root, .sum) };
    const roots: program.AggregateRoots = .{ .calls = &calls };
    var b = program.Builder.init(a, a, null, false);
    try roots.add(&b);
    const prog = try b.finish();
    b.attach(prog);
    const batch: Batch = .{ .cols = &fx.cols, .num_rows = n };
    var exact: eval.ExactPlan = .{};
    const id = (try exact.add(a, &batch, &exact_lookup, &calls[0].arg.?)).?;
    try testing.expectEqual(@as(usize, terms + 2), exact.nodes.items.len);
    const col = try exact.evaluate(a, &batch, &exact_lookup, id);
    try testing.expectEqual(@as(usize, n), col.i128.values.len);
    const fbatch: Batch = .{ .cols = &ffx.cols, .num_rows = n };
    var float: eval.FloatPlan = .{};
    const fid = (try float.add(a, &fbatch, &float_lookup, &calls[1].arg.?)).?;
    try testing.expectEqual(@as(usize, terms + 2), float.nodes.items.len);
    const values = try float.evaluate(a, &fbatch, &float_lookup);
    try testing.expectEqual(@as(usize, n), values[fid].f64.values.len);
    // The walk of the root alone visited each node once and kept its stack to the tree's height.
    var seen = std.AutoHashMapUnmanaged(u32, void).empty;
    const stack = try a.alloc(program.Walk.Frame, program.Walk.frames(prog, calls[0].arg.?.binop.ref.?.node));
    var walk = program.Walk.init(prog, stack, calls[0].arg.?.binop.ref.?.node);
    const Done = struct {
        fn isSeen(s: *const std.AutoHashMapUnmanaged(u32, void), k: u32) bool {
            return s.contains(k);
        }
    };
    var visited: usize = 0;
    while (walk.next(&seen, Done.isSeen)) |k| {
        const nd = prog.nodes[k];
        if (nd.tag == .binop) {
            try testing.expect(seen.contains(nd.a) and seen.contains(nd.b));
        }
        try seen.put(a, k, {});
        visited += 1;
    }
    try testing.expectEqual(@as(usize, terms + 2), visited);
}

// ---------------------------------------------------------------------------------------------------------------------
// Allocation and the ledger

fn exactTrial(gpa: std.mem.Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    const s = scratch.allocator();
    const cols = try faultColumns(s, 64);
    const batch: Batch = .{ .cols = &cols, .num_rows = 64 };
    const lookup = [_]?usize{ 0, 1, 2, 3, 4, 5 };
    const c0 = try dcol(s, 0, 18, 2, .INT64);
    const root = try dbin(s, .add, try dbin(s, .mul, c0, c0, null), try dbin(s, .mul, c0, try lit(s, 3), null), null);
    const pair = try Pair.init(s, &.{root}, false);
    var plan: eval.ExactPlan = .{};
    // The plan's own arrays come from `gpa` directly, so a leak or a double free on any failing path is the test's.
    defer plan.deinit(gpa);
    const id = (try plan.add(gpa, &batch, &lookup, &pair.tied[0].arg.?)) orelse return error.TestUnexpectedResult;
    _ = try plan.evaluate(a, &batch, &lookup, id);
}

fn floatTrial(gpa: std.mem.Allocator) !void {
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    const s = scratch.allocator();
    var prng = std.Random.DefaultPrng.init(9);
    const fx = try FloatFixture.init(s, prng.random(), 64, 30);
    const batch: Batch = .{ .cols = &fx.cols, .num_rows = 64 };
    const x = try fcol(s, 0, .DOUBLE);
    const root = try fbin(s, .mul, try fbin(s, .add, x, try flit(s, 1)), try fbin(s, .add, x, try fcol(s, 1, .FLOAT)));
    const pair = try Pair.init(s, &.{root}, false);
    var plan: eval.FloatPlan = .{};
    defer plan.deinit(gpa);
    _ = (try plan.add(gpa, &batch, &float_lookup, &pair.tied[0].arg.?)) orelse return error.TestUnexpectedResult;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    _ = try plan.evaluate(arena.allocator(), &batch, &float_lookup);
}

test "a plan read from the program leaves nothing behind when an allocation fails" {
    try testing.checkAllAllocationFailures(testing.allocator, exactTrial, .{});
    try testing.checkAllAllocationFailures(testing.allocator, floatTrial, .{});
}

/// A ledger and the allocator that draws from it, over the leak-checking allocator.
const Ledger = struct {
    budget: memory.SharedBudget,
    charged: memory.Charged,

    fn init(limit: usize) Ledger {
        return .{ .budget = .{ .limit = limit }, .charged = undefined };
    }

    fn allocator(self: *Ledger) std.mem.Allocator {
        self.charged = .{ .child = testing.allocator, .budget = &self.budget };
        return self.charged.allocator();
    }

    fn used(self: *const Ledger) usize {
        return self.budget.used.load(.monotonic);
    }
};

/// One exact root planned and evaluated under `ledger`, the plan's arrays and every column drawn from it: the roots'
/// column when it answered, which the caller's arena gives back with the rest.
fn ledgerRun(ledger: *Ledger, batch: *const Batch, root: *ast.Expr) ![]u8 {
    var scratch = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch.deinit();
    const s = scratch.allocator();
    const pair = try Pair.init(s, &.{root}, false);
    const la = ledger.allocator();
    var plan: eval.ExactPlan = .{};
    defer plan.deinit(la);
    var arena = std.heap.ArenaAllocator.init(la);
    defer arena.deinit();
    const id = (try plan.add(la, batch, &exact_lookup, &pair.tied[0].arg.?)) orelse return error.TestUnexpectedResult;
    const col = try plan.evaluate(arena.allocator(), batch, &exact_lookup, id);
    // Copied out of the arena, which is about to go, so the answer can be compared.
    return switch (col) {
        inline .i64, .i128 => |c| try testing.allocator.dupe(u8, std.mem.sliceAsBytes(c.values)),
        else => error.TestUnexpectedResult,
    };
}

test "under a tight ledger a plan from the program answers or refuses as the ledger does, and holds nothing" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(10);
    const fx = try ExactFixture.init(a, prng.random(), 256, 0, 0);
    const batch: Batch = .{ .cols = &fx.cols, .num_rows = 256 };
    const c0 = try dcol(a, 0, 18, 2, .INT64);
    const c1 = try dcol(a, 1, 9, 4, .INT32);
    const root = try dbin(a, .add, try dbin(a, .mul, c0, c1, null), try dbin(a, .mul, c0, try lit(a, 7), null), null);

    var open: Ledger = .init(std.math.maxInt(usize));
    const want = try ledgerRun(&open, &batch, root);
    defer testing.allocator.free(want);
    try testing.expectEqual(@as(usize, 0), open.used());
    const peak = open.budget.peak.load(.monotonic);
    try testing.expect(peak > 256 * 8);

    // Zero and structurally impossible budgets (below one output column) must refuse via the ledger.
    for ([_]usize{ 0, want.len - 1 }) |impossible| {
        var ledger: Ledger = .init(impossible);
        if (ledgerRun(&ledger, &batch, root)) |got| {
            defer testing.allocator.free(got);
            return error.TestUnexpectedResult;
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expect(ledger.charged.refused.load(.monotonic));
            try testing.expectEqual(error.ExceededMemoryBudget, ledger.charged.refusal(err));
        }
        try testing.expectEqual(@as(usize, 0), ledger.used());
        try testing.expect(ledger.budget.peak.load(.monotonic) <= impossible);
    }

    // Sweep budgets below the open peak. Arena node growth depends on whether the backing allocator resizes in place
    // or allocates a fresh block, so a tighter run can legitimately answer at a lower peak than the open run. Either
    // outcome must obey the cap and release everything on return: answers must match the reference bytes, and refusals
    // must be ledger-originated out-of-memory.
    var refused: usize = 0;
    var limit: usize = 0;
    while (limit < peak) : (limit += @max(1, peak / 61)) {
        var ledger: Ledger = .init(limit);
        if (ledgerRun(&ledger, &batch, root)) |got| {
            defer testing.allocator.free(got);
            try testing.expectEqualSlices(u8, want, got);
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expect(ledger.charged.refused.load(.monotonic));
            try testing.expectEqual(error.ExceededMemoryBudget, ledger.charged.refusal(err));
            refused += 1;
        }
        try testing.expectEqual(@as(usize, 0), ledger.used());
        try testing.expect(ledger.budget.peak.load(.monotonic) <= limit);
    }
    try testing.expect(refused > 0);

    // An ample budget answers with the exact reference bytes, stays within cap, and retains nothing after.
    const ample = peak * 4;
    var enough: Ledger = .init(ample);
    const got = try ledgerRun(&enough, &batch, root);
    defer testing.allocator.free(got);
    try testing.expectEqualSlices(u8, want, got);
    try testing.expectEqual(@as(usize, 0), enough.used());
    try testing.expect(enough.budget.peak.load(.monotonic) <= ample);
}

// ---------------------------------------------------------------------------------------------------------------------
// The exact tiles

fn tilesColumns(a: std.mem.Allocator, n: usize) ![3]Column {
    const q = try a.alloc(i64, n);
    const p = try a.alloc(i64, n);
    const d = try a.alloc(i64, n);
    for (0..n) |i| {
        q[i] = @intCast(100 * (1 + i % 50));
        p[i] = @intCast(90_091 + (i * 7919) % 10_404_859);
        d[i] = @intCast(i % 11);
    }
    var qc = flat(.i64, q, null);
    qc.i64.unscaled = .{ .i64 = q };
    var pc = flat(.i64, p, null);
    pc.i64.unscaled = .{ .i64 = p };
    var dc = flat(.i64, d, null);
    dc.i64.unscaled = .{ .i64 = d };
    return .{ qc, pc, dc };
}

test "the exact tiles from the program have the nodes, the roots and the sums of the tree's" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n = 3000;
    const cols = try tilesColumns(a, n);
    const lookup = [_]?usize{ 0, 1, 2 };
    const q = try dcol(a, 0, 15, 2, .INT64);
    const p = try dcol(a, 1, 15, 2, .INT64);
    const d = try dcol(a, 2, 15, 2, .INT64);
    // Q1's trees: `1 - d` is DECIMAL(16,2) and each product adds scales.
    const one_d = try dbin(a, .sub, try lit(a, 1), d, .{ .precision = 16, .scale = 2 });
    const disc = try dbin(a, .mul, p, one_d, .{ .precision = 31, .scale = 4 });
    const one_t = try dbin(a, .add, try lit(a, 1), d, .{ .precision = 16, .scale = 2 });
    const charge = try dbin(a, .mul, disc, one_t, .{ .precision = 38, .scale = 6 });
    const trees = [_]*ast.Expr{ q, p, disc, charge };
    const pair = try Pair.init(a, &trees, false);
    // The first two are bare columns and stay with the tree; the others are tied.
    try testing.expect(pair.tied[0].arg.?.ref() == null and pair.tied[2].arg.?.ref() != null);
    const funcs = [_]agg.AggFunc{ .sum, .avg, .sum, .avg };
    for (pair.plain, pair.tied, funcs) |*pc, *tc, f| {
        pc.func = f;
        tc.func = f;
        if (f == .avg) {
            pc.result = .avg_dec;
            tc.result = .avg_dec;
        }
    }
    try testing.expect(exact_tiles.admits(pair.plain, &.{}));
    try testing.expect(exact_tiles.admits(pair.tied, &.{}));
    const plain = (try exact_tiles.ExactTiles.init(a, pair.plain, &.{}, lookup.len)).?;
    const tied = (try exact_tiles.ExactTiles.init(a, pair.tied, &.{}, lookup.len)).?;
    try testing.expect(!plain.from_program and tied.from_program);
    try testing.expectEqual(plain.nodes.len, tied.nodes.len);
    try testing.expectEqualSlices(usize, plain.root_list, tied.root_list);
    for (plain.nodes, tied.nodes) |x, y| {
        try testing.expect(std.meta.eql(x.kind, y.kind));
        try testing.expectEqual(x.limit, y.limit);
        try testing.expect(std.meta.eql(x.source, y.source));
    }
    // The sums, tile by tile, proven and forced wide, are the same bits.
    for ([_]?u64{ null, 0 }) |limit| {
        exact_tiles.forced_limit = limit;
        defer exact_tiles.forced_limit = null;
        var left = (try exact_tiles.ExactTiles.init(a, pair.plain, &.{}, lookup.len)).?;
        var right = (try exact_tiles.ExactTiles.init(a, pair.tied, &.{}, lookup.len)).?;
        var sel = try Sel.init(a, n);
        for (0..n) |i| if (i % 9 == 0) sel.set(i, false);
        _ = path_registry.drain();
        var off: usize = 0;
        while (off < n) : (off += 1024) {
            const len = @min(1024, n - off);
            const tile = try a.alloc(Column, cols.len);
            for (cols, tile) |c, *o| o.* = try c.sliceRows(off, len);
            const w = try sel.alignedWindow(off, len);
            try testing.expectEqual(
                exact_tiles.ExactTiles.Outcome.folded,
                try left.fold(a, a, tile, &lookup, &w, off, null),
            );
            try testing.expect(!path_registry.drain().has(.exact_tiles_program));
            try testing.expectEqual(
                exact_tiles.ExactTiles.Outcome.folded,
                try right.fold(a, a, tile, &lookup, &w, off, null),
            );
            try testing.expect(path_registry.drain().has(.exact_tiles_program));
        }
        for (left.sums, right.sums) |x, y| {
            try testing.expectEqual(x.n, y.n);
            try testing.expectEqual(x.get(), y.get());
        }
        try testing.expectEqualSlices(u64, left.counts, right.counts);
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The program's own facts

test "the program's tiles property is the tree's, for every operation and type a tree can have" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(11);
    const rnd = prng.random();
    var admitted: usize = 0;
    var refused: usize = 0;
    for (0..2000) |_| {
        const e = try randomTiles(a, rnd, 3);
        if (e.* != .binop) continue;
        var calls = [_]AggCall{callOf(e, .sum)};
        const roots: program.AggregateRoots = .{ .calls = &calls };
        var b = program.Builder.init(a, a, null, false);
        try roots.add(&b);
        const prog = try b.finish();
        b.attach(prog);
        const tied = calls[0].arg.?;
        // The tree's answer with its own walk, the program's from the property, and the one the planners ask.
        const want = plan_facts.tree.tilesTree(e.*);
        if (want != prog.prop(.tiles, tied.binop.ref.?.node)) {
            std.debug.print("tiles differ: tree {}, program {}\n  {s}\n", .{ want, !want, try show(a, e) });
        }
        try testing.expectEqual(want, prog.prop(.tiles, tied.binop.ref.?.node));
        try testing.expectEqual(want, plan_facts.tilesTree(tied));
        if (want) admitted += 1 else refused += 1;
    }
    std.debug.print("tiles: {d} admitted, {d} refused\n", .{ admitted, refused });
    try testing.expect(admitted > 100 and refused > 100);
}

fn randomTiles(a: std.mem.Allocator, rnd: std.Random, depth: u8) !*ast.Expr {
    if (depth == 0 or rnd.uintLessThan(u8, 4) == 0) {
        // Mostly the types the tiles take, with a share of each kind they refuse.
        const wide_type = rnd.uintLessThan(u8, 5) == 0;
        const precision: u8 = if (wide_type) rnd.intRangeAtMost(u8, 19, 38) else rnd.intRangeAtMost(u8, 2, 18);
        const widest: u8 = if (rnd.uintLessThan(u8, 4) == 0) 30 else 6;
        const scale: u8 = rnd.intRangeAtMost(u8, 0, @min(precision, widest));
        return switch (rnd.uintLessThan(u8, 14)) {
            0, 1 => lit(a, rnd.intRangeAtMost(i64, -50, 50)),
            2 => dlit(a, rnd.intRangeAtMost(i64, 1, 999), 5, 2),
            3 => if (rnd.uintLessThan(u8, 3) == 0) dlit(a, std.math.pow(i128, 10, 20), 25, 3) else dlit(a, 7, 3, 1),
            4 => if (rnd.uintLessThan(u8, 3) == 0) flit(a, 1.5) else leafColumn(a, 4),
            5 => dcol(a, 2, precision, scale, .FIXED_LEN_BYTE_ARRAY),
            6 => blk: {
                const c = try dcol(a, 0, precision, scale, .INT64);
                c.col_ref.unsigned_64 = rnd.uintLessThan(u8, 3) == 0;
                c.col_ref.unsigned_32 = rnd.uintLessThan(u8, 4) == 0;
                break :blk c;
            },
            else => dcol(a, 1, precision, scale, if (rnd.boolean()) .INT32 else .INT64),
        };
    }
    const l = try randomTiles(a, rnd, depth - 1);
    const r = try randomTiles(a, rnd, depth - 1);
    const lt = l.typeOf();
    const rt = r.typeOf();
    if (lt == .f64 or rt == .f64 or lt == .str or rt == .str) return fbin(a, .add, l, r);
    const ops = [_]ast.Op{ .add, .sub, .mul, .mul, .add, .mod };
    const op = ops[rnd.uintLessThan(usize, ops.len)];
    if (lt == .i64 and rt == .i64) return fbin(a, op, l, r);
    const ls = l.decSpec().?;
    const rs = r.decSpec().?;
    var spec: ast.Dec = switch (op) {
        .add, .sub => ast.Dec.addSub(ls, rs),
        .mul => ast.Dec.mul(ls, rs) catch return leafColumn(a, 0),
        else => ast.Dec.mod(ls, rs) orelse return leafColumn(a, 0),
    };
    // Sometimes a type the binder would not give: the property must say what the tree says of it.
    if (rnd.uintLessThan(u8, 8) == 0 and spec.scale < spec.precision) spec.scale += 1;
    if (rnd.uintLessThan(u8, 8) == 0 and spec.scale > 0) spec.scale -= 1;
    return node(a, .{ .binop = .{
        .op = op,
        .left = l,
        .right = r,
        .result_type = .dec,
        .depth = 1 + @max(l.depth(), r.depth()),
        .dec = spec,
    } });
}

// The nodes under each root come in the tree's order, whichever root put them in the array first, and each node once.
test "a walk of one root visits its nodes left before right and a shared node once, wherever the array holds it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const x = try fcol(a, 0, .DOUBLE);
    const y = try fcol(a, 1, .FLOAT);
    const z = try fcol(a, 2, .DOUBLE);
    const shared = try fbin(a, .mul, x, y);
    // Root 0 interns x * y; root 1 is `z + (x * y)`, whose first operand is not in the array until after it.
    const trees = [_]*ast.Expr{ shared, try fbin(a, .add, z, shared) };
    const pair = try Pair.init(a, &trees, false);
    const prog = pair.prog;
    const root = pair.tied[1].arg.?.binop.ref.?.node;
    const Seen = struct {
        set: std.AutoHashMapUnmanaged(u32, void) = .empty,
        fn done(self: *const @This(), k: u32) bool {
            return self.set.contains(k);
        }
    };
    var seen: Seen = .{};
    var order: std.ArrayList(u32) = .empty;
    const stack = try a.alloc(program.Walk.Frame, program.Walk.frames(prog, root));
    var walk = program.Walk.init(prog, stack, root);
    while (walk.next(&seen, Seen.done)) |k| {
        try seen.set.put(a, k, {});
        try order.append(a, k);
    }
    // z, then x, y and their product (which root 0 placed lower in the array than z), then the sum.
    try testing.expectEqual(@as(usize, 5), order.items.len);
    try testing.expectEqual(@as(usize, 2), prog.attrs[prog.nodes[order.items[0]].aux].col.col_idx);
    try testing.expectEqual(@as(usize, 0), prog.attrs[prog.nodes[order.items[1]].aux].col.col_idx);
    try testing.expectEqual(@as(usize, 1), prog.attrs[prog.nodes[order.items[2]].aux].col.col_idx);
    try testing.expectEqual(root, order.items[4]);
    // The array itself is the other order: the product sits below z.
    try testing.expect(order.items[3] < order.items[0]);
}
