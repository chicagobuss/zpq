//! The register evaluator against the tree evaluator it stands beside: the same trees, the same columns, nulls and
//! selections, in whole batches and in windows. A root answers what the tree answers, or fails with what the tree
//! fails with; where a fault is consumed, which of two wins, and what the evaluator holds on the query's ledger are
//! read off the results and the budget, never off a property checker.
const std = @import("std");
const ast = @import("ast.zig");
const agg = @import("agg.zig");
const agg_coded = @import("agg_coded.zig");
const eval = @import("eval.zig");
const filter_eval = @import("../filter/eval.zig");
const memory = @import("../memory.zig");
const path_registry = @import("../path_registry.zig");
const program = @import("program.zig");
const program_check = @import("program_check.zig");
const regs = @import("regs.zig");
const selection = @import("../filter/selection.zig");
const vec = @import("vec.zig");
const testing = std.testing;

const Batch = filter_eval.Batch;
const Error = eval.Error;
const Sel = selection.SelectionVector;

// ---------------------------------------------------------------------------------------------------------------------
// Columns

const col_a = 0; // INT64
const col_b = 1; // INT64
const col_c = 2; // INT32
const col_x = 3; // DOUBLE
const col_y = 4; // FLOAT
const col_f = 5; // BOOLEAN
const col_u = 6; // INT32 annotated unsigned
const col_d = 7; // INT64

const refs = [_]ast.ColRef{
    .{ .col_idx = col_a, .physical_type = .INT64, .expr_type = .i64 },
    .{ .col_idx = col_b, .physical_type = .INT64, .expr_type = .i64 },
    .{ .col_idx = col_c, .physical_type = .INT32, .expr_type = .i64 },
    .{ .col_idx = col_x, .physical_type = .DOUBLE, .expr_type = .f64 },
    .{ .col_idx = col_y, .physical_type = .FLOAT, .expr_type = .f64 },
    .{ .col_idx = col_f, .physical_type = .BOOLEAN, .expr_type = .i64 },
    .{ .col_idx = col_u, .physical_type = .INT32, .expr_type = .i64, .unsigned_32 = true },
    .{ .col_idx = col_d, .physical_type = .INT64, .expr_type = .i64 },
};
const lookup: [refs.len]?usize = .{ 0, 1, 2, 3, 4, 5, 6, 7 };

/// Eight columns of `n` rows. Values are small, so most arithmetic is quiet; `big` is the share of rows (in 1/256) that
/// hold a value near a lane's limit, and `zero` those that hold a zero. `null_cols` are OPTIONAL, `null_share` of whose
/// rows (in 1/256) are NULL.
const Fixture = struct {
    n: usize,
    a: []i64,
    b: []i64,
    c: []i32,
    x: []f64,
    y: []f32,
    f: []bool,
    u: []i32,
    d: []i64,
    defs: [refs.len]?[]u32 = @splat(null),
    cols: [refs.len]Batch.Column = undefined,

    fn init(
        arena: std.mem.Allocator,
        rnd: std.Random,
        n: usize,
        big: u8,
        zero: u8,
        null_cols: u8,
        null_share: u8,
    ) !*Fixture {
        const fx = try arena.create(Fixture);
        fx.* = .{
            .n = n,
            .a = try arena.alloc(i64, n),
            .b = try arena.alloc(i64, n),
            .c = try arena.alloc(i32, n),
            .x = try arena.alloc(f64, n),
            .y = try arena.alloc(f32, n),
            .f = try arena.alloc(bool, n),
            .u = try arena.alloc(i32, n),
            .d = try arena.alloc(i64, n),
        };
        for (0..n) |i| {
            fx.a[i] = pick64(rnd, big, zero);
            fx.b[i] = pick64(rnd, big, zero);
            fx.d[i] = pick64(rnd, big, zero);
            const scale: i64 = if (rnd.uintLessThan(u8, 255) < big) 7_000_000 else 1;
            fx.c[i] = @intCast(@as(i64, rnd.intRangeAtMost(i32, -300, 300)) * scale);
            fx.u[i] = if (rnd.uintLessThan(u8, 255) < big) -2 else rnd.intRangeAtMost(i32, 0, 1000);
            fx.x[i] = if (rnd.uintLessThan(u8, 255) < zero) 0 else (rnd.float(f64) - 0.5) * 1000;
            fx.y[i] = if (rnd.uintLessThan(u8, 255) < zero) 0 else @floatCast((rnd.float(f64) - 0.5) * 100);
            fx.f[i] = rnd.boolean();
        }
        for (0..refs.len) |k| {
            if (null_cols & (@as(u8, 1) << @intCast(k)) == 0) continue;
            const levels = try arena.alloc(u32, n);
            for (levels) |*l| l.* = @intFromBool(rnd.uintLessThan(u16, 256) >= null_share);
            fx.defs[k] = levels;
        }
        fx.cols = .{
            flat(.i64, fx.a, fx.defs[col_a]),
            flat(.i64, fx.b, fx.defs[col_b]),
            flat(.i32, fx.c, fx.defs[col_c]),
            flat(.f64, fx.x, fx.defs[col_x]),
            flat(.f32, fx.y, fx.defs[col_y]),
            flat(.boolean, fx.f, fx.defs[col_f]),
            flat(.i32, fx.u, fx.defs[col_u]),
            flat(.i64, fx.d, fx.defs[col_d]),
        };
        return fx;
    }

    fn batch(self: *const Fixture, window: ?usize) Batch {
        return .{ .cols = &self.cols, .num_rows = self.n, .expr_batch_rows = window };
    }
};

/// A flat column of `tag` over `values`, OPTIONAL when it has levels: one bit of them, NULL where a level is 0.
fn flat(comptime tag: std.meta.Tag(Batch.Column), values: anytype, levels: ?[]u32) Batch.Column {
    const any_null = if (levels) |l| std.mem.indexOfScalar(u32, l, 0) != null else false;
    return @unionInit(Batch.Column, @tagName(tag), .{
        .values = values,
        .def_levels = levels,
        .max_def = if (levels != null) 1 else 0,
        .has_nulls = any_null,
    });
}

fn choose(comptime T: type, items: []const T, at: usize) T {
    return items[at];
}

fn pick64(rnd: std.Random, big: u8, zero: u8) i64 {
    const r = rnd.uintLessThan(u8, 255);
    if (r < big) {
        const jitter = rnd.intRangeAtMost(i64, 0, 9);
        return if (rnd.boolean()) std.math.maxInt(i64) - jitter else (1 << 40) + jitter;
    }
    if (r < big +| zero) return 0;
    return rnd.intRangeAtMost(i64, -40, 40);
}

// ---------------------------------------------------------------------------------------------------------------------
// Trees and programs

fn colRef(a: std.mem.Allocator, k: usize) !*ast.Expr {
    const e = try a.create(ast.Expr);
    e.* = .{ .col_ref = refs[k] };
    return e;
}

fn litI(a: std.mem.Allocator, v: i64) !*ast.Expr {
    const e = try a.create(ast.Expr);
    e.* = .{ .literal = .{ .i64 = v } };
    return e;
}

fn litF(a: std.mem.Allocator, v: f64) !*ast.Expr {
    const e = try a.create(ast.Expr);
    e.* = .{ .literal = .{ .f64 = v } };
    return e;
}

/// An exact literal such as `0.5`, which DOUBLE arithmetic reads as its rounded double.
fn litD(a: std.mem.Allocator, unscaled: i128, scale: u8, f: f64) !*ast.Expr {
    const e = try a.create(ast.Expr);
    e.* = .{ .literal = .{ .dec = .{ .unscaled = unscaled, .spec = .{ .precision = 18, .scale = scale }, .f = f } } };
    return e;
}

fn typeOf(e: *const ast.Expr) ast.Type {
    return e.typeOf();
}

/// A binop the way the binder builds one: its result lane from its operands' and its operator, and the SQL integer type
/// where both operands have one.
fn bin(a: std.mem.Allocator, op: ast.Op, l: *ast.Expr, r: *ast.Expr, int: ?ast.IntType) !*ast.Expr {
    const promoted = ast.Type.promote(typeOf(l), typeOf(r)).?;
    const result: ast.Type = switch (op) {
        .div => .f64,
        .intdiv => if (promoted == .i64) .i64 else .f64,
        else => promoted,
    };
    const e = try a.create(ast.Expr);
    e.* = .{ .binop = .{
        .op = op,
        .left = l,
        .right = r,
        .result_type = result,
        .depth = 1 + @max(l.depth(), r.depth()),
        .int = if (result == .i64) int else null,
    } };
    return e;
}

/// Shorthands for the trees the tests build: INT64 sums and products, and a column read.
fn addI(a: std.mem.Allocator, l: *ast.Expr, r: *ast.Expr) !*ast.Expr {
    return bin(a, .add, l, r, .i64);
}

fn mulI(a: std.mem.Allocator, l: *ast.Expr, r: *ast.Expr) !*ast.Expr {
    return bin(a, .mul, l, r, .i64);
}

fn colE(a: std.mem.Allocator, k: usize) !*ast.Expr {
    return colRef(a, k);
}

/// One aggregate call over `e`, its program built and the tree tied to it. `forced` is the program's route.
const Tied = struct {
    call: agg.AggCall,
    prog: *const program.Program,

    fn expr(self: *const Tied) ast.Expr {
        return self.call.arg.?;
    }

    fn root(self: *const Tied) u32 {
        return self.call.arg.?.binop.ref.?.node;
    }
};

/// `e` with no program: a tree already tied to one is left with it, so every program is built over its own copy.
fn cloneExpr(a: std.mem.Allocator, e: ast.Expr) !ast.Expr {
    switch (e) {
        .binop => |b| {
            const l = try a.create(ast.Expr);
            l.* = try cloneExpr(a, b.left.*);
            const r = try a.create(ast.Expr);
            r.* = try cloneExpr(a, b.right.*);
            var copy = b;
            copy.left = l;
            copy.right = r;
            copy.ref = null;
            return .{ .binop = copy };
        },
        .call => |c| {
            const args = try a.alloc(*ast.Expr, c.args.len);
            for (c.args, args) |arg, *out| {
                out.* = try a.create(ast.Expr);
                out.*.* = try cloneExpr(a, arg.*);
            }
            var copy = c;
            copy.args = args;
            copy.ref = null;
            return .{ .call = copy };
        },
        else => return e,
    }
}

fn tie(a: std.mem.Allocator, e: ast.Expr, forced: bool) !*Tied {
    const t = try a.create(Tied);
    const calls = try a.alloc(agg.AggCall, 1);
    calls[0] = .{
        .func = .sum,
        .arg = try cloneExpr(a, e),
        .where = null,
        .alias = "s",
        .result = if (e.typeOf() == .f64) .f64 else .i64,
    };
    const roots: program_check.AggregateRoots = .{ .calls = calls };
    var b = program.Builder.init(a, a, null, false);
    b.registers = forced;
    try roots.add(&b);
    const prog = try b.finish();
    b.attach(prog);
    t.* = .{ .call = calls[0], .prog = prog };
    return t;
}

// ---------------------------------------------------------------------------------------------------------------------
// Comparing outcomes

fn validAt(col: Batch.Column, i: usize) bool {
    return switch (col) {
        inline else => |c| if (c.def_levels) |d| d[i] >= c.max_def else true,
    };
}

fn bitsAt(col: Batch.Column, i: usize) u64 {
    return switch (col) {
        .i64 => |c| @bitCast(c.values[i]),
        .f64 => |c| @bitCast(c.values[i]),
        else => unreachable,
    };
}

fn lenOf(col: Batch.Column) usize {
    return switch (col) {
        .i64 => |c| c.values.len,
        .f64 => |c| c.values.len,
        else => unreachable,
    };
}

fn hasNulls(col: Batch.Column) bool {
    return switch (col) {
        inline else => |c| c.has_nulls,
    };
}

/// The two columns hold the same rows: the same validity everywhere, zero under a NULL, and the same bits at every row
/// that is both present and wanted. A row nobody wants holds what its kernel left, which no consumer reads.
fn expectColumns(want: Batch.Column, got: Batch.Column, sel: ?*const Sel) !void {
    try testing.expectEqual(std.meta.activeTag(want), std.meta.activeTag(got));
    try testing.expectEqual(lenOf(want), lenOf(got));
    var any_null = false;
    for (0..lenOf(want)) |i| {
        try testing.expectEqual(validAt(want, i), validAt(got, i));
        if (!validAt(got, i)) {
            any_null = true;
            try testing.expectEqual(@as(u64, 0), bitsAt(got, i));
            continue;
        }
        if (sel) |s| if (!s.isActive(i)) continue;
        try testing.expectEqual(bitsAt(want, i), bitsAt(got, i));
    }
    try testing.expectEqual(any_null, hasNulls(got));
}

/// What the comparisons so far came to, so a test of many random cases can hold itself to covering both outcomes.
var seen_columns: usize = 0;
var seen_faults: usize = 0;
var seen_replays: u64 = 0;

/// Both evaluators answer the same: the same column, or the same error.
fn expectSame(tree: Error!Batch.Column, got: regs.Result, sel: ?*const Sel) !void {
    if (tree) |want| {
        switch (got) {
            .column => |c| {
                try expectColumns(want, c, sel);
                seen_columns += 1;
            },
            .fault => |f| {
                std.debug.print(
                    "tree answered, registers failed with {s} at node {d}\n",
                    .{ @errorName(f.err), f.node },
                );
                return error.TestUnexpectedResult;
            },
            .declined => |why| {
                std.debug.print("registers declined: {s}\n", .{@tagName(why)});
                return error.TestUnexpectedResult;
            },
        }
    } else |err| switch (got) {
        .fault => |f| {
            if (f.err != err) std.debug.print(
                "tree failed with {s}, registers with {s}\n",
                .{ @errorName(err), @errorName(f.err) },
            );
            try testing.expect(f.err == err);
            seen_faults += 1;
        },
        .column => {
            std.debug.print("tree failed with {s}, registers answered\n", .{@errorName(err)});
            return error.TestUnexpectedResult;
        },
        .declined => |why| {
            std.debug.print("registers declined: {s}\n", .{@tagName(why)});
            return error.TestUnexpectedResult;
        },
    }
}

/// `e` over `fx` by both evaluators, in windows of each size in `windows` (null: the host's), under `sel`.
fn compare(a: std.mem.Allocator, fx: *const Fixture, e: *ast.Expr, sel: ?*const Sel, windows: []const ?usize) !void {
    const t = try tie(a, e.*, true);
    for (windows) |w| {
        var batch = fx.batch(w);
        batch.sel = sel;
        const want = eval.evalExpr(a, &batch, &lookup, t.expr());
        const got = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
        expectSame(want, got, sel) catch |err| {
            std.debug.print("window {?d}, {d} rows\n", .{ w, fx.n });
            return err;
        };
    }
}

const window_sizes = [_]?usize{ 64, 128, 0, null };

// ---------------------------------------------------------------------------------------------------------------------
// Random trees

const Gen = struct {
    a: std.mem.Allocator,
    rnd: std.Random,
    pool: std.ArrayList(Typed) = .empty,

    const Typed = struct { e: *ast.Expr, int: ?ast.IntType };

    fn leaf(self: *Gen, lane: ast.Type) !Typed {
        const r = self.rnd.uintLessThan(u8, 10);
        if (lane == .i64) {
            if (r < 2) {
                const v = self.rnd.intRangeAtMost(i64, -3, 9);
                return .{ .e = try litI(self.a, v), .int = ast.IntType.ofValue(v) };
            }
            const k = choose(
                usize,
                &[_]usize{ col_a, col_b, col_c, col_f, col_u, col_d },
                self.rnd.uintLessThan(usize, 6),
            );
            const int: ast.IntType = switch (k) {
                col_c, col_u => .i32,
                col_f => .i32,
                else => .i64,
            };
            return .{ .e = try colRef(self.a, k), .int = int };
        }
        if (r < 2) return .{ .e = try litF(self.a, 2.5), .int = null };
        return .{ .e = try colRef(self.a, if (r < 7) col_x else col_y), .int = null };
    }

    fn gen(self: *Gen, lane: ast.Type, depth: u8) !Typed {
        if (depth == 0 or self.rnd.uintLessThan(u8, 5) == 0) return self.leaf(lane);
        if (self.pool.items.len > 0 and self.rnd.uintLessThan(u8, 6) == 0) {
            const p = self.pool.items[self.rnd.uintLessThan(usize, self.pool.items.len)];
            if (p.e.typeOf() == lane) return p;
        }
        var made: Typed = undefined;
        if (lane == .i64) {
            const op = choose(ast.Op, &[_]ast.Op{ .add, .sub, .mul, .mod, .intdiv }, self.rnd.uintLessThan(usize, 5));
            const l = try self.gen(.i64, depth - 1);
            const r = try self.gen(.i64, depth - 1);
            made = .{ .e = undefined, .int = ast.IntType.combine(l.int orelse .i64, r.int orelse .i64) };
            made.e = try bin(self.a, op, l.e, r.e, made.int);
        } else {
            const pick = self.rnd.uintLessThan(u8, 8);
            if (pick == 0) {
                // `-x` of a DOUBLE: a placeholder 0 on the left, as the binder builds it.
                const r = try self.gen(.f64, depth - 1);
                made = .{ .e = try bin(self.a, .neg, try litI(self.a, 0), r.e, null), .int = null };
            } else if (pick == 1) {
                // `/` is DOUBLE division whatever its operands.
                const l = try self.gen(if (self.rnd.boolean()) .i64 else .f64, depth - 1);
                const r = try self.gen(if (self.rnd.boolean()) .i64 else .f64, depth - 1);
                made = .{ .e = try bin(self.a, .div, l.e, r.e, null), .int = null };
            } else {
                const op = choose(
                    ast.Op,
                    &[_]ast.Op{ .add, .sub, .mul, .mod, .intdiv },
                    self.rnd.uintLessThan(usize, 5),
                );
                // At least one operand is a DOUBLE, which makes the result one.
                var l = try self.gen(.f64, depth - 1);
                // An exact literal such as 0.5 is a DOUBLE only beside a DOUBLE operand, which `l` is.
                var r = if (self.rnd.uintLessThan(u8, 4) == 0)
                    Typed{ .e = try litD(self.a, 5, 1, 0.5), .int = null }
                else
                    try self.gen(if (self.rnd.boolean()) .i64 else .f64, depth - 1);
                if (self.rnd.boolean()) std.mem.swap(Typed, &l, &r);
                made = .{ .e = try bin(self.a, op, l.e, r.e, null), .int = null };
            }
        }
        try self.pool.append(self.a, made);
        return made;
    }
};

fn randomSelection(a: std.mem.Allocator, rnd: std.Random, n: usize, keep: u8) !*Sel {
    const s = try a.create(Sel);
    s.* = try Sel.init(a, n);
    for (0..n) |i| s.set(i, rnd.uintLessThan(u16, 256) < keep);
    return s;
}

test "random trees: the register evaluator answers what the tree answers, or fails with what it fails with" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0xec3);
    const rnd = prng.random();
    var failures: usize = 0;
    var answered: usize = 0;
    seen_columns = 0;
    seen_faults = 0;
    regs.counters.reset();
    for (0..400) |round| {
        const n = choose(usize, &[_]usize{ 1, 63, 64, 65, 130, 257, 300 }, rnd.uintLessThan(usize, 7));
        // Some rounds are quiet, some hold values that overflow, some hold zero divisors, some NULLs.
        const big: u8 = choose(u8, &[_]u8{ 0, 0, 2, 12 }, rnd.uintLessThan(usize, 4));
        const zero: u8 = choose(u8, &[_]u8{ 0, 4, 30 }, rnd.uintLessThan(usize, 3));
        const null_cols: u8 = choose(
            u8,
            &[_]u8{ 0, 0, 0b0000_0011, 0b1111_1111, 0b0100_1001 },
            rnd.uintLessThan(usize, 5),
        );
        const null_share: u8 = choose(u8, &[_]u8{ 20, 120, 250 }, rnd.uintLessThan(usize, 3));
        const fx = try Fixture.init(a, rnd, n, big, zero, null_cols, null_share);
        var gen: Gen = .{ .a = a, .rnd = rnd };
        const lane: ast.Type = if (rnd.boolean()) .i64 else .f64;
        const root = try gen.gen(lane, 4);
        // Only a compound expression has a program, and so a register route.
        if (root.e.* != .binop) continue;
        const sel: ?*Sel = switch (rnd.uintLessThan(u8, 3)) {
            0 => null,
            1 => try randomSelection(a, rnd, n, 200),
            else => try randomSelection(a, rnd, n, 20),
        };
        compare(a, fx, root.e, sel, &window_sizes) catch |err| {
            std.debug.print("round {d}\n", .{round});
            failures += 1;
            return err;
        };
        answered += 1;
    }
    try testing.expectEqual(@as(usize, 0), failures);
    try testing.expect(answered > 300);
    // Both outcomes, in every window size, and a good share of the faults needed the replay to be the tree's.
    const windows = regs.counters.windows.load(.monotonic);
    const replays = regs.counters.replays.load(.monotonic);
    std.debug.print("random trees: {d} roots, {d} answered alike, {d} failed alike, {d} windows, {d} replays\n", .{
        answered, seen_columns, seen_faults, windows, replays,
    });
    try testing.expect(seen_columns > 500);
    try testing.expect(seen_faults > 200);
    try testing.expect(regs.counters.replays.load(.monotonic) > 20);
    try testing.expectEqual(@as(u64, 0), regs.counters.replay_clean.load(.monotonic));
}

// ---------------------------------------------------------------------------------------------------------------------
// Numeric parity, shapes the binder builds

test "arithmetic over INT32, INT64, BOOLEAN, FLOAT and DOUBLE columns and literals, whole and in windows" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(7);
    const fx = try Fixture.init(a, prng.random(), 300, 0, 0, 0, 0);
    // a * b + c, with c an INT32 the lane widens.
    try compare(
        a,
        fx,
        try addI(a, try mulI(a, try colE(a, col_a), try colE(a, col_b)), try colE(a, col_c)),
        null,
        &window_sizes,
    );
    // x * 0.5 + a: an exact literal in DOUBLE arithmetic, and an INT64 column converted to DOUBLE.
    try compare(
        a,
        fx,
        try bin(a, .add, try bin(a, .mul, try colE(a, col_x), try litD(a, 5, 1, 0.5), null), try colE(a, col_a), null),
        null,
        &window_sizes,
    );
    // (a + b) / 2: DOUBLE division of two integers.
    try compare(
        a,
        fx,
        try bin(a, .div, try bin(a, .add, try colRef(a, col_a), try colRef(a, col_b), .i64), try litI(a, 2), null),
        null,
        &window_sizes,
    );
    // -x, a FLOAT column, an unsigned 32-bit column and a BOOLEAN one.
    try compare(
        a,
        fx,
        try bin(a, .neg, try litI(a, 0), try bin(a, .mul, try colRef(a, col_x), try colRef(a, col_y), null), null),
        null,
        &window_sizes,
    );
    try compare(
        a,
        fx,
        try bin(a, .mul, try colRef(a, col_u), try bin(a, .add, try colRef(a, col_f), try litI(a, 3), .i32), .i32),
        null,
        &window_sizes,
    );
    // An integer divided and taken the remainder of, then summed with a DOUBLE.
    try compare(
        a,
        fx,
        try bin(
            a,
            .add,
            try bin(a, .mod, try colE(a, col_a), try litI(a, 7), .i64),
            try bin(a, .intdiv, try colE(a, col_x), try litF(a, 3), null),
            null,
        ),
        null,
        &window_sizes,
    );
}

test "an unsigned 32-bit column zero-extends in the integer lane and in the DOUBLE one" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(8);
    // Every `u` is 0..1000 or -2, whose bits are 4294967294 read as unsigned.
    const fx = try Fixture.init(a, prng.random(), 200, 40, 0, 0, 0);
    try compare(a, fx, try bin(a, .add, try colRef(a, col_u), try litI(a, 1), .i64), null, &window_sizes);
    try compare(a, fx, try bin(a, .mul, try colRef(a, col_u), try litF(a, 1.5), null), null, &window_sizes);
    const t = try tie(a, (try bin(a, .add, try colRef(a, col_u), try litI(a, 0), .i64)).*, true);
    var batch = fx.batch(null);
    const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    for (0..fx.n) |i| {
        const want: i64 = @as(u32, @bitCast(fx.u[i]));
        try testing.expectEqual(want, r.column.i64.values[i]);
    }
}

test "a narrow SQL integer type fails where it overflows, as the tree's checks do, and only on a consumed row" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(9);
    // `c` holds values up to 2.1e9 in places: past INTEGER only when multiplied.
    const fx = try Fixture.init(a, prng.random(), 200, 30, 0, 0, 0);
    for ([_]ast.Op{ .add, .sub, .mul, .mod, .intdiv }) |op| {
        const e = try bin(a, op, try colRef(a, col_c), try colRef(a, col_c), .i32);
        try compare(a, fx, e, null, &window_sizes);
        var only = try Sel.init(a, fx.n);
        only.clearRange(0, fx.n);
        only.set(3, true);
        try compare(a, fx, e, &only, &window_sizes);
    }
    // The same product as BIGINT cannot overflow the lane, and answers.
    try compare(a, fx, try bin(a, .mul, try colRef(a, col_c), try colRef(a, col_c), .i64), null, &window_sizes);
    // `-128 // -1` of a TINYINT overflows in its type, not in the lane.
    var tiny = try Fixture.init(a, prng.random(), 70, 0, 0, 0, 0);
    tiny.c[40] = -128;
    const ones = try a.alloc(i64, 70);
    @memset(ones, -1);
    tiny.cols[col_d] = .{ .i64 = .{ .values = ones } };
    try compare(a, tiny, try bin(a, .intdiv, try colRef(a, col_c), try colRef(a, col_d), .i8), null, &window_sizes);
}

// ---------------------------------------------------------------------------------------------------------------------
// NULLs and selections

test "NULL operands: the result is NULL there, nothing under it is read, and an all-NULL column is all NULL" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(10);
    const rnd = prng.random();
    // Zero divisors and near-limit values in many rows, and half of them NULL: a placeholder never fails the query.
    for ([_]u8{ 1, 128, 250, 255 }) |share| {
        const fx = try Fixture.init(a, rnd, 190, 20, 40, 0b1111_1111, share);
        for ([_]ast.Op{ .add, .mul, .intdiv, .mod }) |op| {
            try compare(a, fx, try bin(a, op, try colRef(a, col_a), try colRef(a, col_b), .i64), null, &window_sizes);
        }
        try compare(
            a,
            fx,
            try addI(
                a,
                try mulI(a, try colE(a, col_a), try colE(a, col_b)),
                try bin(a, .intdiv, try colE(a, col_d), try colE(a, col_b), .i64),
            ),
            null,
            &window_sizes,
        );
        try compare(a, fx, try bin(a, .div, try colRef(a, col_x), try colRef(a, col_y), null), null, &window_sizes);
    }
    // Every row NULL: every row invalid, no fault, though the placeholders are zero divisors.
    const fx = try Fixture.init(a, rnd, 130, 0, 255, 0b1111_1111, 255);
    for (fx.defs) |d| @memset(d.?, 0);
    const e = try bin(a, .intdiv, try colRef(a, col_a), try colRef(a, col_b), .i64);
    try compare(a, fx, e, null, &window_sizes);
    const t = try tie(a, e.*, true);
    var batch = fx.batch(64);
    const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    try testing.expect(r.column.i64.has_nulls);
    for (0..fx.n) |i| try testing.expect(!validAt(r.column, i));
}

test "an OPTIONAL column with no NULL answers with no levels, and --fast-levels' absent levels mean all present" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(11);
    const fx = try Fixture.init(a, prng.random(), 100, 0, 0, 0b11, 0);
    // Levels present, every row present.
    try testing.expect(fx.defs[col_a] != null);
    const e = try bin(a, .add, try colRef(a, col_a), try colRef(a, col_b), .i64);
    try compare(a, fx, e, null, &window_sizes);
    const t = try tie(a, e.*, true);
    var batch = fx.batch(null);
    const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    try testing.expect(!r.column.i64.has_nulls and r.column.i64.def_levels == null);
    // Absent levels with a nonzero `max_def`.
    fx.cols[col_a] = .{ .i64 = .{ .values = fx.a, .def_levels = null, .max_def = 1 } };
    try compare(a, fx, e, null, &window_sizes);
}

test "filtered and sparse selections: only wanted rows fail, and the first of them is the tree's error" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(12);
    const rnd = prng.random();
    for ([_]u8{ 0, 3, 40, 128, 255 }) |keep| {
        const fx = try Fixture.init(a, rnd, 257, 6, 6, 0b0101, 60);
        const sel = try randomSelection(a, rnd, fx.n, keep);
        const e = try bin(
            a,
            .add,
            try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
            try bin(a, .intdiv, try colRef(a, col_d), try colRef(a, col_c), .i64),
            .i64,
        );
        try compare(a, fx, e, sel, &window_sizes);
        try compare(a, fx, e, null, &window_sizes);
    }
}

test "consumed at the node: a fault is raised by the node that has it, whatever a parent does with a NULL" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(13);
    const fx = try Fixture.init(a, prng.random(), 100, 0, 0, 0b0010, 0);
    // `d // z` divides by zero at row 20, where the other operand of the sum above it is NULL: the divide still raises,
    // as the tree's does, because a node's fault does not look downstream.
    const z = try a.alloc(i64, 100);
    @memset(z, 1);
    z[20] = 0;
    fx.cols[col_c] = .{ .i32 = .{ .values = fx.c, .def_levels = blk: {
        const levels = try a.alloc(u32, 100);
        @memset(levels, 1);
        levels[20] = 0;
        break :blk levels;
    }, .max_def = 1, .has_nulls = true } };
    fx.cols[col_b] = .{ .i64 = .{ .values = z } };
    const e = try bin(
        a,
        .add,
        try bin(a, .intdiv, try colRef(a, col_d), try colRef(a, col_b), .i64),
        try colRef(a, col_c),
        .i64,
    );
    const t = try tie(a, e.*, true);
    var batch = fx.batch(64);
    try testing.expectError(error.DivisionByZero, eval.evalExpr(a, &batch, &lookup, t.expr()));
    try compare(a, fx, e, null, &window_sizes);
    // Unwanted: the same row is not the query's to fail on.
    var sel = try Sel.init(a, 100);
    sel.set(20, false);
    try compare(a, fx, e, &sel, &window_sizes);
    batch.sel = &sel;
    _ = try eval.evalExpr(a, &batch, &lookup, t.expr());
    // And a zero divisor in a NULL operand's own row is no fault at all.
    fx.cols[col_d] = .{ .i64 = .{ .values = fx.d, .def_levels = blk: {
        const levels = try a.alloc(u32, 100);
        @memset(levels, 1);
        levels[20] = 0;
        break :blk levels;
    }, .max_def = 1, .has_nulls = true } };
    try compare(a, fx, e, null, &window_sizes);
}

// ---------------------------------------------------------------------------------------------------------------------
// Which fault wins

/// `a * b + d` over `n` rows of small values.
fn competing(a: std.mem.Allocator, n: usize) !struct { fx: *Fixture, e: *ast.Expr } {
    var prng = std.Random.DefaultPrng.init(14);
    const fx = try Fixture.init(a, prng.random(), n, 0, 0, 0, 0);
    const e = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try colRef(a, col_d),
        .i64,
    );
    return .{ .fx = fx, .e = e };
}

test "competing errors in different windows: the lower node wins, as the tree's order has it, by replaying the batch" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try competing(a, 400);
    const fx = c.fx;
    // The sum overflows at row 10 (in the first window of 64), the product at row 300 (the fifth).
    fx.a[10] = 1;
    fx.b[10] = std.math.maxInt(i64) - 5;
    fx.d[10] = 100;
    fx.a[300] = 1 << 40;
    fx.b[300] = 1 << 40;
    const t = try tie(a, c.e.*, true);
    var batch = fx.batch(64);
    try testing.expectError(error.IntegerOverflowMul, eval.evalExpr(a, &batch, &lookup, t.expr()));

    regs.counters.reset();
    const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
    try testing.expectEqual(error.IntegerOverflowMul, r.fault.err);
    // The product's node is the lower of the two, and its first faulting row is 300.
    try testing.expectEqual(t.prog.nodes[t.root()].a, r.fault.node);
    try testing.expectEqual(@as(?u64, 300), r.fault.ordinal);
    try testing.expectEqual(@as(u64, 1), regs.counters.replays.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), regs.counters.replay_clean.load(.monotonic));

    // Without the product's fault the sum is the answer, and the ordinal is its row.
    fx.a[300] = 2;
    fx.b[300] = 2;
    const r2 = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
    try testing.expectEqual(error.IntegerOverflowAdd, r2.fault.err);
    try testing.expectEqual(t.root(), r2.fault.node);
    try testing.expectEqual(@as(?u64, 10), r2.fault.ordinal);
    try compare(a, fx, c.e, null, &window_sizes);
}

test "a fault in the first of two windows and none in the batch's order is still the tree's" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try competing(a, 400);
    // The same node faults at rows 70 and 5: the earlier row is the candidate whichever window finds it first.
    c.fx.d[70] = std.math.maxInt(i64);
    c.fx.a[70] = 1;
    c.fx.b[70] = 5;
    c.fx.d[5] = std.math.maxInt(i64);
    c.fx.a[5] = 1;
    c.fx.b[5] = 5;
    const t = try tie(a, c.e.*, true);
    var batch = c.fx.batch(64);
    const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
    try testing.expectEqual(@as(?u64, 5), r.fault.ordinal);
    try compare(a, c.fx, c.e, null, &window_sizes);
}

test "a fault the windows do not see still comes from the batch: a node past the windows' first fault is the tree's" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Three nodes in a row: (a*b) + (d*d) + (a*d). The windows reach the second window's multiply before the first's
    // sum.
    var prng = std.Random.DefaultPrng.init(15);
    const fx = try Fixture.init(a, prng.random(), 300, 0, 0, 0, 0);
    fx.a[200] = 1 << 40;
    fx.d[200] = 1 << 40;
    fx.a[3] = std.math.maxInt(i64) / 2 + 1;
    fx.b[3] = 1;
    fx.d[3] = 1;
    const left = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try bin(a, .mul, try colRef(a, col_d), try colRef(a, col_d), .i64),
        .i64,
    );
    const e = try bin(a, .add, left, try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_d), .i64), .i64);
    try compare(a, fx, e, null, &window_sizes);
}

// ---------------------------------------------------------------------------------------------------------------------
// Compacted windows

/// The rows `sel` keeps of every column, as `agg_coded.gatherSelected` gathers them under a sparse selection.
fn gather(a: std.mem.Allocator, fx: *const Fixture, sel: *const Sel, active: usize) ![refs.len]Batch.Column {
    var out: [refs.len]Batch.Column = undefined;
    for (&out, fx.cols) |*o, c| o.* = try agg_coded.gatherSelected(a, c, sel, active);
    return out;
}

test "a compacted window numbers its rows in the source's terms: the first fault is the same row dense or gathered" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(16);
    const rnd = prng.random();
    const fx = try Fixture.init(a, rnd, 400, 0, 0, 0, 0);
    // Wanted rows 3, 70, 71, 200, 399 of 400. Rows 5 and 71 overflow the product; only 71 is wanted.
    const sel = try Sel.init(a, 400);
    var keep = sel;
    keep.clearAll();
    const origin = [_]u32{ 3, 70, 71, 200, 399 };
    for (origin) |r| keep.set(r, true);
    fx.a[5] = 1 << 40;
    fx.b[5] = 1 << 40;
    fx.a[71] = 1 << 40;
    fx.b[71] = 1 << 40;
    const e = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try colRef(a, col_d),
        .i64,
    );
    const t = try tie(a, e.*, true);

    // Dense: every row computed, only the wanted ones consumed.
    var dense = fx.batch(64);
    dense.sel = &keep;
    const rd = try regs.run(
        a,
        t.prog,
        t.root(),
        .{ .batch = &dense, .lookup = &lookup, .base = 1000, .ordinal = true },
    );
    try testing.expectEqual(error.IntegerOverflowMul, rd.fault.err);
    try testing.expectEqual(@as(?u64, 1071), rd.fault.ordinal);

    // Gathered: five rows, all wanted, row 2 the faulting one, which came from source row 71.
    const cols = try gather(a, fx, &keep, origin.len);
    const compact: Batch = .{ .cols = &cols, .num_rows = origin.len, .expr_batch_rows = 64 };
    const rc = try regs.run(
        a,
        t.prog,
        t.root(),
        .{ .batch = &compact, .lookup = &lookup, .base = 1000, .origin = &origin, .ordinal = true },
    );
    try testing.expectEqual(error.IntegerOverflowMul, rc.fault.err);
    try testing.expectEqual(@as(?u64, 1071), rc.fault.ordinal);
    try testing.expectEqual(rd.fault.node, rc.fault.node);

    // And what they compute for the rows they share is the same.
    keep.set(71, false);
    var d2 = fx.batch(64);
    d2.sel = &keep;
    const tree = eval.evalExpr(a, &d2, &lookup, t.expr());
    const got = try regs.run(a, t.prog, t.root(), .{ .batch = &d2, .lookup = &lookup });
    try expectSame(tree, got, &keep);
    const cols2 = try gather(a, fx, &keep, origin.len - 1);
    const compact2: Batch = .{ .cols = &cols2, .num_rows = origin.len - 1, .expr_batch_rows = 64 };
    const g2 = try regs.run(a, t.prog, t.root(), .{ .batch = &compact2, .lookup = &lookup });
    for (origin[0..2], 0..) |r, k| try testing.expectEqual(got.column.i64.values[r], g2.column.i64.values[k]);
}

// ---------------------------------------------------------------------------------------------------------------------
// What stays on the tree

test "everything the register program has no instruction for is declined by name and answered by the tree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(17);
    const fx = try Fixture.init(a, prng.random(), 100, 0, 0, 0, 0);
    const base = try bin(a, .add, try colRef(a, col_a), try colRef(a, col_b), .i64);
    const t = try tie(a, base.*, true);
    var batch = fx.batch(null);
    regs.counters.reset();

    // A repeated (nested) column.
    var nested = fx.cols;
    nested[col_a] = .{ .i64 = .{ .values = fx.a, .max_rep = 1 } };
    var b2 = batch;
    b2.cols = &nested;
    try testing.expectEqual(
        regs.Reason.nested,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &b2, .lookup = &lookup })).declined,
    );
    // A dictionary-coded one.
    var coded = fx.cols;
    const zero_codes: [100]u32 = @splat(0);
    coded[col_a] = .{ .i64 = .{ .values = fx.a, .codes = &zero_codes, .dict = &[_]i64{1} } };
    b2.cols = &coded;
    try testing.expectEqual(
        regs.Reason.coded,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &b2, .lookup = &lookup })).declined,
    );
    // A column the batch does not hold, and one it holds as another type.
    const missing: [refs.len]?usize = .{ null, 1, 2, 3, 4, 5, 6, 7 };
    try testing.expectEqual(
        regs.Reason.column,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &missing })).declined,
    );
    var wrong = fx.cols;
    wrong[col_a] = .{ .f64 = .{ .values = fx.x } };
    b2.cols = &wrong;
    try testing.expectEqual(
        regs.Reason.column,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &b2, .lookup = &lookup })).declined,
    );
    // A selection that does not cover the batch, and a batch of no rows.
    const short = try Sel.init(a, 50);
    var b3 = batch;
    b3.sel = &short;
    try testing.expectEqual(
        regs.Reason.selection,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &b3, .lookup = &lookup })).declined,
    );
    var empty = batch;
    empty.num_rows = 0;
    try testing.expectEqual(
        regs.Reason.empty,
        (try regs.run(a, t.prog, t.root(), .{ .batch = &empty, .lookup = &lookup })).declined,
    );
    // An unsigned 64-bit column.
    const u64e = try bin(a, .add, blk: {
        const e = try a.create(ast.Expr);
        e.* = .{ .col_ref = .{ .col_idx = col_a, .physical_type = .INT64, .expr_type = .i64, .unsigned_64 = true } };
        break :blk e;
    }, try colRef(a, col_b), .i64);
    const tu = try tie(a, u64e.*, true);
    try testing.expectEqual(
        regs.Reason.unsigned_64,
        (try regs.run(a, tu.prog, tu.root(), .{ .batch = &batch, .lookup = &lookup })).declined,
    );
    // A call and a string concat are shapes the program has no instruction for; a DECIMAL column is another lane.
    const call_args = try a.alloc(*ast.Expr, 1);
    call_args[0] = try colRef(a, col_b);
    const call = try a.create(ast.Expr);
    call.* = .{ .call = .{ .func = .abs, .args = call_args, .result_type = .i64, .depth = 2 } };
    const tc = try tie(a, (try bin(a, .add, try colRef(a, col_a), call, .i64)).*, true);
    try testing.expectEqual(
        regs.Reason.shape,
        (try regs.run(a, tc.prog, tc.root(), .{ .batch = &batch, .lookup = &lookup })).declined,
    );
    const dec_ref = try a.create(ast.Expr);
    dec_ref.* = .{ .col_ref = .{
        .col_idx = col_a,
        .physical_type = .INT64,
        .expr_type = .dec,
        .dec = .{ .precision = 18, .scale = 2 },
    } };
    const dec_sum = try a.create(ast.Expr);
    dec_sum.* = .{ .binop = .{
        .op = .add,
        .left = dec_ref,
        .right = try litI(a, 1),
        .result_type = .dec,
        .depth = 2,
        .dec = .{ .precision = 19, .scale = 2 },
    } };
    const td = try tie(a, dec_sum.*, true);
    try testing.expectEqual(
        regs.Reason.shape,
        (try regs.run(a, td.prog, td.root(), .{ .batch = &batch, .lookup = &lookup })).declined,
    );

    // The one call the aggregate sites make counts each apart, answers from the tree, and marks no route. A coded
    // column that also holds its values is one the tree reads without help.
    regs.counters.reset();
    _ = path_registry.drain();
    b2.cols = &coded;
    const via = try regs.evalArgument(a, &b2, &lookup, t.expr());
    try testing.expectEqual(@as(u64, 0), regs.counters.ran.load(.monotonic));
    try testing.expectEqual(@as(u64, 1), regs.counters.declinedTotal());
    try testing.expectEqual(@as(u64, 1), regs.counters.declinedFor(.coded));
    try testing.expect(!path_registry.drain().has(.register_args));
    try expectColumns(try eval.evalExpr(a, &b2, &lookup, t.expr()), via, null);
}

test "an unforced program and a root that is not a binop never reach the register program" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(18);
    const fx = try Fixture.init(a, prng.random(), 100, 0, 0, 0, 0);
    const e = try bin(a, .add, try colRef(a, col_a), try colRef(a, col_b), .i64);
    const off = try tie(a, e.*, false);
    var batch = fx.batch(null);
    regs.counters.reset();
    _ = path_registry.drain();
    const col = try regs.evalArgument(a, &batch, &lookup, off.expr());
    try testing.expect(regs.forcedRoot(off.expr()) == null);
    try testing.expectEqual(@as(u64, 0), regs.counters.ran.load(.monotonic) + regs.counters.declinedTotal());
    try testing.expect(!path_registry.drain().has(.register_args));
    try expectColumns(try eval.evalExpr(a, &batch, &lookup, off.expr()), col, null);
    // A tree with no program at all.
    try testing.expect(regs.forcedRoot(e.*) == null);
    try testing.expect(regs.forcedRoot(.{ .col_ref = refs[0] }) == null);
}

test "a forced aggregate argument takes the register route, marks it, and counts it as coverage" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(19);
    const fx = try Fixture.init(a, prng.random(), 100, 0, 0, 0, 0);
    const e = try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64);
    const t = try tie(a, e.*, true);
    var batch = fx.batch(null);
    regs.counters.reset();
    _ = path_registry.drain();
    const got = try regs.evalArgument(a, &batch, &lookup, t.expr());
    try testing.expectEqual(@as(u64, 1), regs.counters.ran.load(.monotonic));
    try testing.expectEqual(@as(u64, 0), regs.counters.declinedTotal());
    try testing.expect(path_registry.drain().has(.register_args));
    try expectColumns(try eval.evalExpr(a, &batch, &lookup, t.expr()), got, null);
}

// ---------------------------------------------------------------------------------------------------------------------
// Registers and the ledger

/// `a + b + a + b + ...` of `terms` operands, left-deep as the parser builds a chain.
fn chain(a: std.mem.Allocator, terms: usize) !*ast.Expr {
    var e = try bin(a, .add, try colRef(a, col_a), try colRef(a, col_b), .i64);
    for (2..terms) |i| e = try bin(a, .add, e, try colRef(a, if (i % 2 == 0) col_a else col_b), .i64);
    return e;
}

test "registers follow the liveness of an expression, not its length" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(20);
    const fx = try Fixture.init(a, prng.random(), 4096, 0, 0, 0, 0);
    var batch = fx.batch(1024);
    var shapes: [3]regs.Shape = undefined;
    for ([_]usize{ 4, 100, 900 }, &shapes) |terms, *out| {
        const t = try tie(a, (try chain(a, terms)).*, true);
        out.* = (try regs.shape(a, t.prog, t.root(), &batch, &lookup)).shape;
        // One instruction per sum and one load per column, which for INT64 columns borrows the window.
        try testing.expectEqual(terms - 1 + 2, out.instrs);
    }
    // A sum reads the one before it: two registers hold the whole chain, however long.
    for (shapes) |s| {
        try testing.expectEqual(@as(u32, 2), s.regs);
        try testing.expectEqual(@as(u32, 0), s.bit_regs);
        try testing.expectEqual(@as(usize, 1024), s.window);
        try testing.expectEqual(shapes[0].block_bytes, s.block_bytes);
    }
    // And the answer is the tree's at every length, in windows.
    for ([_]usize{ 4, 100, 900 }) |terms| {
        const e = try chain(a, terms);
        try compare(a, fx, e, null, &.{ 1024, 64 });
    }
    // INT32 columns are written to a register each (widened), and a nullable one carries validity: still not the
    // length.
    var prng2 = std.Random.DefaultPrng.init(21);
    const nx = try Fixture.init(a, prng2.random(), 4096, 0, 0, 0b100, 40);
    var wide_regs: [2]u32 = undefined;
    for ([_]usize{ 10, 500 }, &wide_regs) |terms, *out| {
        var e = try bin(a, .add, try colRef(a, col_c), try colRef(a, col_a), .i64);
        for (2..terms) |i| e = try bin(a, .add, e, try colRef(a, if (i % 2 == 0) col_c else col_a), .i64);
        const t = try tie(a, e.*, true);
        var nb = nx.batch(1024);
        const s = (try regs.shape(a, t.prog, t.root(), &nb, &lookup)).shape;
        try testing.expect(s.bit_regs >= 1);
        out.* = s.regs;
    }
    try testing.expectEqual(wide_regs[0], wide_regs[1]);
}

/// A column the test frees: what a run keeps.
fn freeColumn(a: std.mem.Allocator, col: Batch.Column) void {
    switch (col) {
        inline .i64, .f64 => |c| {
            a.free(c.values);
            if (c.def_levels) |d| a.free(d);
        },
        else => unreachable,
    }
}

fn columnBytes(col: Batch.Column) usize {
    return switch (col) {
        inline .i64, .f64 => |c| c.values.len * 8 + (if (c.def_levels) |d| d.len * 4 else 0),
        else => unreachable,
    };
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

test "a run draws its plan, registers and output from the ledger, keeps only the column, and gives the rest back" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(22);
    const fx = try Fixture.init(a, prng.random(), 1000, 0, 0, 0b0001, 80);
    const e = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try colRef(a, col_d),
        .i64,
    );
    const t = try tie(a, e.*, true);
    var batch = fx.batch(128);
    const sh = (try regs.shape(a, t.prog, t.root(), &batch, &lookup)).shape;

    var ledger: Ledger = .init(std.math.maxInt(usize));
    const la = ledger.allocator();
    const r = try regs.run(la, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    // What stays is the column's own values and its levels: a column with NULLs holds both.
    try testing.expectEqual(columnBytes(r.column), ledger.used());
    try testing.expectEqual(@as(usize, 1000 * 8 + 1000 * 4), ledger.used());
    // At its peak it held the registers of a window besides.
    try testing.expect(ledger.budget.peak.load(.monotonic) >= ledger.used() + sh.block_bytes);
    freeColumn(la, r.column);
    try testing.expectEqual(@as(usize, 0), ledger.used());

    // A column with no NULL drops its levels, so what it keeps is the values.
    var clean_prng = std.Random.DefaultPrng.init(23);
    const clean = try Fixture.init(a, clean_prng.random(), 1000, 0, 0, 0b0001, 0);
    var cb = clean.batch(128);
    const rc = try regs.run(la, t.prog, t.root(), .{ .batch = &cb, .lookup = &lookup });
    try testing.expectEqual(@as(usize, 1000 * 8), ledger.used());
    freeColumn(la, rc.column);
    try testing.expectEqual(@as(usize, 0), ledger.used());
}

test "a tight budget refuses the run as the ledger's out-of-memory, at every limit, and holds nothing after" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(24);
    const fx = try Fixture.init(a, prng.random(), 700, 0, 0, 0b0011, 60);
    const e = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try colRef(a, col_d),
        .i64,
    );
    const t = try tie(a, e.*, true);
    var batch = fx.batch(128);

    var open: Ledger = .init(std.math.maxInt(usize));
    const first = try regs.run(open.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    const peak = open.budget.peak.load(.monotonic);
    freeColumn(open.charged.allocator(), first.column);
    try testing.expectEqual(@as(usize, 0), open.used());

    // Every limit under the peak refuses it, as the ledger's own out-of-memory with nothing held after; the peak, and
    // anything over it, answers and holds exactly the column.
    var refused: usize = 0;
    var limit: usize = 0;
    while (limit < peak) : (limit += @max(1, peak / 97)) {
        var ledger: Ledger = .init(limit);
        try testing.expectError(
            error.OutOfMemory,
            regs.run(ledger.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup }),
        );
        try testing.expect(ledger.charged.refused.load(.monotonic));
        try testing.expectEqual(@as(usize, 0), ledger.used());
        refused += 1;
    }
    try testing.expect(refused > 90);
    var under: Ledger = .init(peak - 1);
    try testing.expectError(
        error.OutOfMemory,
        regs.run(under.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup }),
    );
    try testing.expectEqual(@as(usize, 0), under.used());
    for ([_]usize{ peak, peak + 1, 2 * peak }) |enough| {
        var ledger: Ledger = .init(enough);
        const la = ledger.allocator();
        const ok = try regs.run(la, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
        try testing.expectEqual(columnBytes(ok.column), ledger.used());
        try testing.expect(ledger.budget.peak.load(.monotonic) <= enough);
        freeColumn(la, ok.column);
        try testing.expectEqual(@as(usize, 0), ledger.used());
    }
}

test "a failing allocation anywhere in a run, windowed or replayed, leaves nothing held" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(25);
    const fx = try Fixture.init(a, prng.random(), 300, 0, 0, 0b0101, 50);
    const e = try bin(
        a,
        .add,
        try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
        try bin(a, .div, try colRef(a, col_d), try colRef(a, col_c), null),
        null,
    );
    const t = try tie(a, e.*, true);
    // Clean data, and the same with a fault in the second window that needs the replay.
    for ([_]bool{ false, true }) |faulty| {
        if (faulty) {
            fx.a[200] = 1 << 40;
            fx.b[200] = 1 << 40;
        }
        var batch = fx.batch(64);
        var index: usize = 0;
        var successes: usize = 0;
        while (index < 80) : (index += 1) {
            var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = index });
            const fa = failing.allocator();
            if (regs.run(fa, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true })) |r| {
                successes += 1;
                switch (r) {
                    .column => |c| freeColumn(fa, c),
                    .fault => |f| try testing.expectEqual(error.IntegerOverflowMul, f.err),
                    .declined => return error.TestUnexpectedResult,
                }
            } else |err| try testing.expectEqual(error.OutOfMemory, err);
        }
        // Past its last allocation it answers.
        try testing.expect(successes > 0 and successes < 80);
    }
}

test "a replay draws the whole batch's registers, and a ledger that cannot hold them reports the memory, nothing held" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try competing(a, 4096);
    const fx = c.fx;
    const t = try tie(a, c.e.*, true);
    var batch = fx.batch(128);
    const sh = (try regs.shape(a, t.prog, t.root(), &batch, &lookup)).shape;

    // The windows alone: peak of a clean run.
    var clean: Ledger = .init(std.math.maxInt(usize));
    const ok = try regs.run(clean.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    freeColumn(clean.charged.allocator(), ok.column);
    const windowed_peak = clean.budget.peak.load(.monotonic);

    // A fault in the last window: the windows run, are given back, and the batch is replayed in one window.
    fx.a[4000] = 1 << 40;
    fx.b[4000] = 1 << 40;
    regs.counters.reset();
    var open: Ledger = .init(std.math.maxInt(usize));
    const r = try regs.run(open.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    try testing.expectEqual(error.IntegerOverflowMul, r.fault.err);
    try testing.expectEqual(@as(u64, 1), regs.counters.replays.load(.monotonic));
    try testing.expectEqual(@as(usize, 0), open.used());
    const replay_peak = open.budget.peak.load(.monotonic);
    // The whole batch's registers: more than a window's by the rows they hold.
    const replay_block = 8 * (@as(usize, sh.regs) * 4096 + 2 * 4096 + (@as(usize, sh.bit_regs) + 1) * 64);
    try testing.expect(replay_peak > windowed_peak);
    try testing.expect(replay_peak >= 4096 * 8 + replay_block);

    std.debug.print(
        "replay: windowed peak {d} B, replay peak {d} B; registers of one {d}-row window {d} B, of the batch {d} B\n",
        .{ windowed_peak, replay_peak, sh.window, sh.block_bytes, replay_block },
    );
    // Enough for the windows, not for the replay: the answer is the ledger's refusal, and nothing stays drawn.
    var tight: Ledger = .init(windowed_peak);
    try testing.expectError(
        error.OutOfMemory,
        regs.run(tight.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup }),
    );
    try testing.expect(tight.charged.refused.load(.monotonic));
    try testing.expectEqual(@as(usize, 0), tight.used());
    // Enough for the replay: the tree's error.
    var enough: Ledger = .init(replay_peak);
    const r2 = try regs.run(enough.allocator(), t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup });
    try testing.expectEqual(error.IntegerOverflowMul, r2.fault.err);
    try testing.expectEqual(@as(usize, 0), enough.used());
}

// ---------------------------------------------------------------------------------------------------------------------
// Through the aggregate's own input

const scalar = @import("aggregate/scalar.zig");
const Accumulator = @import("aggregate/accumulator.zig").Accumulator;

/// The one value `call` folds over `fx` under `sel`, as its answer column, and the paths noted on the way.
const Folded = struct { col: Batch.Column, took: bool };

fn fold(a: std.mem.Allocator, call: agg.AggCall, batch: *const Batch, sel: *const Sel) !Folded {
    _ = path_registry.drain();
    var state = Accumulator.init(call);
    try scalar.updateOne(a, a, &state, call, batch, &lookup, sel);
    const took = path_registry.drain().has(.register_args);
    const out = try scalar.finalize(a, call, state);
    return .{ .col = out[0].col, .took = took };
}

test "a forced aggregate argument folds as the tree's does, dense and sparse, with NULLs and a FILTER's selection" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(26);
    const rnd = prng.random();
    for ([_]u8{ 255, 128, 20, 3 }) |keep| {
        const fx = try Fixture.init(a, rnd, 2000, 0, 0, 0b0011, 40);
        const sel = try randomSelection(a, rnd, fx.n, keep);
        for ([_]agg.AggFunc{ .sum, .min, .max, .count }) |func| {
            const int_e = try bin(
                a,
                .add,
                try bin(a, .mul, try colRef(a, col_a), try colRef(a, col_b), .i64),
                try colRef(a, col_d),
                .i64,
            );
            const dbl_e = try bin(
                a,
                .add,
                try bin(a, .mul, try colRef(a, col_x), try litD(a, 5, 1, 0.5), null),
                try colRef(a, col_a),
                null,
            );
            for ([_]*ast.Expr{ int_e, dbl_e }) |e| {
                // DOUBLE sums add in block order, which the cases check.
                if (e.typeOf() == .f64 and func == .sum) continue;
                var forced = (try tie(a, e.*, true)).call;
                var plain = (try tie(a, e.*, false)).call;
                for ([_]*agg.AggCall{ &forced, &plain }) |call| {
                    call.func = func;
                    call.result = if (func == .count) .i64 else if (e.typeOf() == .f64) .f64 else .i64;
                }
                var batch = fx.batch(128);
                regs.counters.reset();
                const got = try fold(a, forced, &batch, sel);
                const want = try fold(a, plain, &batch, sel);
                try testing.expect(got.took);
                try testing.expect(!want.took);
                try testing.expectEqual(@as(u64, 0), regs.counters.declinedTotal());
                try testing.expectEqual(std.meta.activeTag(want.col), std.meta.activeTag(got.col));
                try testing.expectEqual(validAt(want.col, 0), validAt(got.col, 0));
                if (validAt(want.col, 0)) try testing.expectEqual(bitsAt(want.col, 0), bitsAt(got.col, 0));
            }
        }
    }
}

test "a forced argument that faults fails the fold with the tree's error, and a declined one folds on the tree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try competing(a, 600);
    c.fx.a[10] = 1;
    c.fx.b[10] = std.math.maxInt(i64) - 5;
    c.fx.d[10] = 100;
    c.fx.a[500] = 1 << 40;
    c.fx.b[500] = 1 << 40;
    const forced = try tie(a, c.e.*, true);
    const plain = try tie(a, c.e.*, false);
    const sel = try Sel.init(a, 600);
    var batch = c.fx.batch(64);
    try testing.expectError(error.IntegerOverflowMul, fold(a, plain.call, &batch, &sel));
    try testing.expectError(error.IntegerOverflowMul, fold(a, forced.call, &batch, &sel));
    // Only the sum faults when the product's row is not wanted.
    var keep = try Sel.init(a, 600);
    keep.set(500, false);
    try testing.expectError(error.IntegerOverflowAdd, fold(a, forced.call, &batch, &keep));
    try testing.expectError(error.IntegerOverflowAdd, fold(a, plain.call, &batch, &keep));

    // A coded column the tree materializes: declined by name, folded by the tree, no route marked.
    var coded = c.fx.cols;
    const codes = try a.alloc(u32, 600);
    @memset(codes, 0);
    const dict = [_]i64{3};
    coded[col_a] = .{ .i64 = .{ .values = &.{}, .codes = codes, .dict = &dict } };
    var cb = c.fx.batch(64);
    cb.cols = &coded;
    regs.counters.reset();
    keep.set(500, true);
    keep.set(10, false);
    keep.set(500, false);
    const out = try fold(a, forced.call, &cb, &keep);
    try testing.expect(!out.took);
    try testing.expectEqual(@as(u64, 1), regs.counters.declinedFor(.coded));
}

test "a program records the route that was asked for where it is built, and nothing else decides it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const e = try addI(a, try mulI(a, try colE(a, col_a), try colE(a, col_b)), try colE(a, col_d));
    for ([_]bool{ true, false }) |asked| {
        const calls = try a.alloc(agg.AggCall, 1);
        calls[0] = .{ .func = .sum, .arg = try cloneExpr(a, e.*), .where = null, .alias = "s", .result = .i64 };
        const roots: program_check.AggregateRoots = .{ .calls = calls };
        var budget: memory.SharedBudget = .{ .limit = 1 << 30 };
        const kept = try roots.attachWith(a, null, .{ .budget = &budget, .registers = asked });
        try testing.expect(kept > 0);
        const ref = calls[0].arg.?.binop.ref.?;
        try testing.expectEqual(asked, ref.program.registers);
        try testing.expectEqual(asked, regs.forcedRoot(calls[0].arg.?) != null);
        budget.release(kept);
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Several roots in one program

/// One program over several aggregate calls, as the engine builds one over a query's, and the trees tied to it.
fn tieCalls(a: std.mem.Allocator, calls: []agg.AggCall, forced: bool) !*const program.Program {
    const roots: program_check.AggregateRoots = .{ .calls = calls };
    var b = program.Builder.init(a, a, null, false);
    b.registers = forced;
    try roots.add(&b);
    const prog = try b.finish();
    b.attach(prog);
    return prog;
}

/// `exprs` as the arguments of as many sums in one program: their shared nodes are one node, at the place the first
/// root to use one registered it.
const TiedMany = struct {
    calls: []agg.AggCall,
    prog: *const program.Program,

    fn expr(self: *const TiedMany, i: usize) ast.Expr {
        return self.calls[i].arg.?;
    }

    fn root(self: *const TiedMany, i: usize) u32 {
        return self.calls[i].arg.?.binop.ref.?.node;
    }
};

fn tieMany(a: std.mem.Allocator, exprs: []const *ast.Expr, forced: bool) !*TiedMany {
    const calls = try a.alloc(agg.AggCall, exprs.len);
    for (exprs, calls, 0..) |e, *call, i| {
        call.* = .{
            .func = .sum,
            .arg = try cloneExpr(a, e.*),
            .where = null,
            .alias = "s",
            .result = if (e.typeOf() == .f64) .f64 else .i64,
        };
        _ = i;
    }
    const t = try a.create(TiedMany);
    t.* = .{ .calls = calls, .prog = try tieCalls(a, calls, forced) };
    return t;
}

test "a root runs in its own first-visit, left-before-right order, whatever another root put first in the program" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(30);
    const fx = try Fixture.init(a, prng.random(), 300, 0, 0, 0, 0);
    // Squares overflow at rows 5 and 200; `a - a` is zero in every row.
    fx.a[5] = 1 << 40;
    fx.a[200] = 1 << 40;
    // arg_max(n, a * a), sum((a // (a - a)) + (a * a)): the first call's second argument registers the product before
    // the second call's divide, so the product has the lower node index, and the tree still divides first.
    const calls = try a.alloc(agg.AggCall, 2);
    calls[0] = .{
        .func = .arg_max,
        .arg = (try colE(a, col_b)).*,
        .arg2 = (try mulI(a, try colE(a, col_a), try colE(a, col_a))).*,
        .where = null,
        .alias = "x",
        .result = .i64,
    };
    const zero = try bin(a, .sub, try colE(a, col_a), try colE(a, col_a), .i64);
    const divide = try bin(a, .intdiv, try colE(a, col_a), zero, .i64);
    calls[1] = .{
        .func = .sum,
        .arg = (try addI(a, divide, try mulI(a, try colE(a, col_a), try colE(a, col_a)))).*,
        .where = null,
        .alias = "y",
        .result = .i64,
    };
    const prog = try tieCalls(a, calls, true);
    const root = calls[1].arg.?.binop.ref.?.node;
    const product = calls[0].arg2.?.binop.ref.?.node;
    const left = prog.nodes[root].a;
    // The shape that matters: the shared product sits below the divide that the tree evaluates before it.
    try testing.expect(product < left);
    try testing.expectEqual(product, prog.nodes[root].b);

    for ([_]?usize{ 64, 0, null }) |window| {
        var batch = fx.batch(window);
        const want = eval.evalExpr(a, &batch, &lookup, calls[1].arg.?);
        try testing.expectError(error.DivisionByZero, want);
        const got = try regs.run(a, prog, root, .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
        try expectSame(want, got, null);
        // The divide is the node that failed, and its first row is the first.
        try testing.expectEqual(left, got.fault.node);
        try testing.expectEqual(@as(?u64, 0), got.fault.ordinal);
    }
}

test "roots that share nodes in different orders each answer as the tree answers, on the register route" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(31);
    const fx = try Fixture.init(a, prng.random(), 260, 0, 6, 0b0101, 40);
    const ab = try mulI(a, try colE(a, col_a), try colE(a, col_b));
    const exprs = [_]*ast.Expr{
        try addI(a, ab, try colE(a, col_c)),
        try bin(a, .sub, ab, try colE(a, col_c), .i64),
        try addI(a, try mulI(a, try colE(a, col_c), ab), ab),
        try bin(a, .add, try bin(a, .intdiv, try colE(a, col_d), try colE(a, col_c), .i64), ab, .i64),
    };
    const t = try tieMany(a, &exprs, true);
    // Four roots over three products: `a * b` is one node whichever root reaches it first.
    try testing.expectEqual(@as(usize, 2), countOp(t.prog, .mul));
    regs.counters.reset();
    for ([_]?usize{ 64, 128, 0, null }) |window| {
        var batch = fx.batch(window);
        for (0..exprs.len) |i| {
            const want = eval.evalExpr(a, &batch, &lookup, t.expr(i));
            const got = try regs.run(a, t.prog, t.root(i), .{ .batch = &batch, .lookup = &lookup });
            try expectSame(want, got, null);
        }
    }
    try testing.expectEqual(@as(u64, 0), regs.counters.replay_clean.load(.monotonic));
}

fn countOp(prog: *const program.Program, op: ast.Op) usize {
    var n: usize = 0;
    for (prog.nodes) |node| {
        if (node.tag == .binop and prog.attrs[node.aux].bin.op == op) n += 1;
    }
    return n;
}

test "random roots of one program, sharing nodes, answer or fail as the tree does, each in its own order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0xec33);
    const rnd = prng.random();
    seen_columns = 0;
    seen_faults = 0;
    var programs: usize = 0;
    for (0..300) |round| {
        const n = choose(usize, &[_]usize{ 63, 130, 257 }, rnd.uintLessThan(usize, 3));
        const big: u8 = choose(u8, &[_]u8{ 0, 2, 12 }, rnd.uintLessThan(usize, 3));
        const zero: u8 = choose(u8, &[_]u8{ 0, 4, 30 }, rnd.uintLessThan(usize, 3));
        const null_cols: u8 = choose(u8, &[_]u8{ 0, 0b0000_0011, 0b1111_1111 }, rnd.uintLessThan(usize, 3));
        const fx = try Fixture.init(a, rnd, n, big, zero, null_cols, 60);
        // One generator, one pool: the roots draw their subtrees from the same places, so they share them.
        var gen: Gen = .{ .a = a, .rnd = rnd };
        var roots: std.ArrayList(*ast.Expr) = .empty;
        for (0..2 + rnd.uintLessThan(usize, 3)) |_| {
            const lane: ast.Type = if (rnd.boolean()) .i64 else .f64;
            const e = (try gen.gen(lane, 3)).e;
            if (e.* == .binop) try roots.append(a, e);
        }
        if (roots.items.len < 2) continue;
        const t = try tieMany(a, roots.items, true);
        const sel: ?*Sel = if (rnd.boolean()) null else try randomSelection(a, rnd, n, 90);
        programs += 1;
        for ([_]?usize{ 64, 0 }) |window| {
            var batch = fx.batch(window);
            batch.sel = sel;
            for (0..roots.items.len) |i| {
                const want = eval.evalExpr(a, &batch, &lookup, t.expr(i));
                const got = try regs.run(a, t.prog, t.root(i), .{ .batch = &batch, .lookup = &lookup });
                expectSame(want, got, sel) catch |err| {
                    const at = .{ round, i, roots.items.len, window };
                    std.debug.print("round {d}, root {d} of {d}, window {?d}\n", at);
                    return err;
                };
            }
        }
    }
    std.debug.print("random roots: {d} programs, {d} answered alike, {d} failed alike\n", .{
        programs, seen_columns, seen_faults,
    });
    try testing.expect(programs > 150 and seen_columns > 300 and seen_faults > 100);
}

// ---------------------------------------------------------------------------------------------------------------------
// Which fault an ordinal belongs to

/// `c // d` as a narrow SQL integer: INTEGER (`int`), over INT32 and INT64 columns of `n` ordinary rows.
fn narrowDivision(a: std.mem.Allocator, n: usize, int: ast.IntType) !struct { fx: *Fixture, e: *ast.Expr } {
    var prng = std.Random.DefaultPrng.init(32);
    const fx = try Fixture.init(a, prng.random(), n, 0, 0, 0, 0);
    for (0..n) |i| {
        fx.c[i] = @intCast(i % 50 + 1);
        fx.d[i] = 1;
    }
    return .{ .fx = fx, .e = try bin(a, .intdiv, try colE(a, col_c), try colE(a, col_d), int) };
}

test "a fault's ordinal is the row of the fault that won, not of another phase of the same node" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const nd = try narrowDivision(a, 130, .i8);
    const fx = nd.fx;
    // A zero divisor at row 1, TINYINT's minimum over -1 at row 70. The type's overflow is checked over the whole batch
    // before the kernel finds the zero, so the overflow is the error and row 70 its row.
    fx.c[1] = 5;
    fx.d[1] = 0;
    fx.c[70] = -128;
    fx.d[70] = -1;
    const t = try tie(a, nd.e.*, true);
    for ([_]?usize{ 64, 0, null }) |window| {
        var batch = fx.batch(window);
        try testing.expectError(error.IntegerOverflowDiv, eval.evalExpr(a, &batch, &lookup, t.expr()));
        const src: regs.Source = .{ .batch = &batch, .lookup = &lookup, .ordinal = true, .base = 500 };
        const r = try regs.run(a, t.prog, t.root(), src);
        try testing.expectEqual(error.IntegerOverflowDiv, r.fault.err);
        try testing.expectEqual(@as(?u64, 570), r.fault.ordinal);
    }
    // With row 70 not selected the zero divisor is the only fault, and row 1 its row.
    var keep = try Sel.init(a, 130);
    keep.set(70, false);
    var batch = fx.batch(64);
    batch.sel = &keep;
    const only = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
    try testing.expectEqual(error.DivisionByZero, only.fault.err);
    try testing.expectEqual(@as(?u64, 1), only.fault.ordinal);

    // Compacted to the selected rows 1, 70 and 100 (source rows), the winner is still source row 70.
    fx.c[100] = 7;
    var rows = try Sel.init(a, 130);
    rows.clearAll();
    const origin = [_]u32{ 1, 70, 100 };
    for (origin) |row| rows.set(row, true);
    const cols = try gather(a, fx, &rows, origin.len);
    const compact: Batch = .{ .cols = &cols, .num_rows = origin.len, .expr_batch_rows = 64 };
    const c = try regs.run(a, t.prog, t.root(), .{
        .batch = &compact,
        .lookup = &lookup,
        .ordinal = true,
        .base = 1000,
        .origin = &origin,
    });
    try testing.expectEqual(error.IntegerOverflowDiv, c.fault.err);
    try testing.expectEqual(@as(?u64, 1070), c.fault.ordinal);
}

test "an ordinal does not mistake the type's range check for the lane's overflow that came first" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(33);
    const fx = try Fixture.init(a, prng.random(), 130, 0, 0, 0, 0);
    // SMALLINT `a + b`: 40000 at row 3 is past the type; the lane overflows at row 50. Both are IntegerOverflowAdd, the
    // lane's kernel runs first over the batch, and its row is the answer.
    for (0..130) |i| {
        fx.a[i] = @intCast(i % 20);
        fx.b[i] = 1;
    }
    fx.a[3] = 40000;
    fx.a[50] = std.math.maxInt(i64);
    const e = try bin(a, .add, try colE(a, col_a), try colE(a, col_b), .i16);
    const t = try tie(a, e.*, true);
    for ([_]?usize{ 64, 0, null }) |window| {
        var batch = fx.batch(window);
        try testing.expectError(error.IntegerOverflowAdd, eval.evalExpr(a, &batch, &lookup, t.expr()));
        const r = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
        try testing.expectEqual(error.IntegerOverflowAdd, r.fault.err);
        try testing.expectEqual(@as(?u64, 50), r.fault.ordinal);
    }
    // Without the lane's overflow the range check is the fault, at its own row.
    fx.a[50] = 5;
    var batch = fx.batch(64);
    const range = try regs.run(a, t.prog, t.root(), .{ .batch = &batch, .lookup = &lookup, .ordinal = true });
    try testing.expectEqual(error.IntegerOverflowAdd, range.fault.err);
    try testing.expectEqual(@as(?u64, 3), range.fault.ordinal);
}

test "an expression far deeper than the stack could recurse is walked with a frame each, and keeps two registers" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(34);
    const fx = try Fixture.init(a, prng.random(), 130, 0, 0, 0, 0);
    // `a + b + a + b + ...` of 50,000 terms, built in a loop and tied without a copy: a recursive walk of the tree,
    // here or in the program's builder, would overflow the thread's stack long before this.
    const terms = 50_000;
    const e = try chain(a, terms);
    const calls = try a.alloc(agg.AggCall, 1);
    calls[0] = .{ .func = .sum, .arg = e.*, .where = null, .alias = "s", .result = .i64 };
    const prog = try tieCalls(a, calls, true);
    const root = calls[0].arg.?.binop.ref.?.node;
    for ([_]?usize{ 64, 0 }) |window| {
        var batch = fx.batch(window);
        const sh = (try regs.shape(a, prog, root, &batch, &lookup)).shape;
        try testing.expectEqual(@as(u32, 2), sh.regs);
        try testing.expectEqual(terms - 1 + 2, sh.instrs);
        const r = try regs.run(a, prog, root, .{ .batch = &batch, .lookup = &lookup });
        for (0..fx.n) |i| try testing.expectEqual((terms / 2) * (fx.a[i] + fx.b[i]), r.column.i64.values[i]);
    }
}

test "a node a late root reads again is read from the register it was left in, after other nodes came and went" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(35);
    const fx = try Fixture.init(a, prng.random(), 200, 0, 0, 0b0011, 50);
    // `a * b` is read first by the left of a product, then by every later sibling, with new nodes between the reads.
    const ab = try mulI(a, try colE(a, col_a), try colE(a, col_b));
    const left = try addI(a, ab, try colE(a, col_c));
    const right = try addI(a, ab, try colE(a, col_d));
    const exprs = [_]*ast.Expr{
        try addI(a, try mulI(a, left, right), ab),
        try addI(a, ab, try mulI(a, right, left)),
        try mulI(a, try addI(a, left, ab), try addI(a, right, ab)),
    };
    const t = try tieMany(a, &exprs, true);
    regs.counters.reset();
    for ([_]?usize{ 64, 0 }) |window| {
        var batch = fx.batch(window);
        for (0..exprs.len) |i| {
            const want = eval.evalExpr(a, &batch, &lookup, t.expr(i));
            const got = try regs.run(a, t.prog, t.root(i), .{ .batch = &batch, .lookup = &lookup });
            try expectSame(want, got, null);
        }
    }
    try testing.expectEqual(@as(u64, 0), regs.counters.replay_clean.load(.monotonic));
}
