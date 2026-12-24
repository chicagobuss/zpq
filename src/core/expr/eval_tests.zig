const std = @import("std");
const ast = @import("ast.zig");
const filter_eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const regex = @import("regex.zig");
const Batch = filter_eval.Batch;
const ac = @import("eval.zig");
const Error = ac.Error;
const ExactPlan = ac.ExactPlan;
const FloatPlan = ac.FloatPlan;
const evalExpr = ac.evalExpr;
const testing = std.testing;
const evalGroupKeyExpr = ac.evalGroupKeyExpr;
const floatBatchRows = ac.floatBatchRows;
const applyScalarKernel = ac.applyScalarKernel;

test "float batch budgets follow L2 sharing and forced paths independently of the host" {
    const hw = @import("../hw.zig");
    defer hw.test_cpu = null;
    defer ac.forced_batch_rows = null;
    try std.testing.expectEqual(@as(usize, 128), floatBatchRows(100, 4096, 130));
    try std.testing.expectEqual(@as(usize, 0), floatBatchRows(100, 4096, 0));
    hw.test_cpu = .{ .l2 = .{ .bytes = 1 << 20, .max_sharing = 2 } };
    try std.testing.expectEqual(@as(usize, 3840), floatBatchRows(100, 4096, null));
    hw.test_cpu.?.l2.bytes = 1280 << 10;
    try std.testing.expectEqual(@as(usize, 4864), floatBatchRows(100, 4096, null));
    hw.test_cpu = .{ .l2 = .{ .bytes = hw.default_l2_bytes_per_worker, .max_sharing = 1 } };
    const default_rows = floatBatchRows(100, 4096, null);
    hw.test_cpu = .{};
    try std.testing.expectEqual(default_rows, floatBatchRows(100, 4096, null));
    hw.test_cpu = .{ .l2 = .{ .bytes = 1024, .max_sharing = 1 } };
    try std.testing.expectEqual(@as(usize, 0), floatBatchRows(100, 4096, null));
    for ([_]usize{ 2048, 4096, 8192, 16384 }) |rows| {
        ac.forced_batch_rows = rows;
        try std.testing.expectEqual(rows, floatBatchRows(100, 4096, null));
    }
    ac.forced_batch_rows = 0;
    try std.testing.expectEqual(@as(usize, 0), floatBatchRows(100, 4096, null));
}

fn col_i64(values: []const i64) Batch.Column {
    return .{ .i64 = .{ .values = values } };
}

test "tree evaluation stack and allocation baseline at supported depths" {
    const builtin = @import("builtin");
    if (!builtin.link_libc or (builtin.os.tag != .linux and !builtin.os.tag.isDarwin())) return error.SkipZigTest;
    const Probe = struct {
        buf: []u8,
        depth: usize = 0,
        key: bool = false,
        bytes: usize = 0,
        value: i64 = 0,
        failure: ?anyerror = null,
        marks: [4]?usize = @splat(null),
        allocations: [4]usize = @splat(0),

        fn eval(self: *@This()) void {
            const max_depth = @import("../limits.zig").default.expression_depth;
            var nodes: [max_depth]ast.Expr = undefined;
            nodes[0] = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
            for (1..self.depth) |i| nodes[i] = .{ .binop = .{
                .op = .add,
                .left = &nodes[i - 1],
                .right = &nodes[0],
                .result_type = .i64,
                .depth = @intCast(i + 1),
            } };
            const values: [64]i64 = @splat(1);
            const cols = [_]Batch.Column{col_i64(&values)};
            const batch: Batch = .{ .cols = &cols, .num_rows = values.len };
            var fixed = std.heap.FixedBufferAllocator.init(self.buf);
            const result = (if (self.key)
                evalGroupKeyExpr(fixed.allocator(), &batch, &.{0}, nodes[self.depth - 1])
            else
                evalExpr(fixed.allocator(), &batch, &.{0}, nodes[self.depth - 1])) catch |err| {
                self.failure = err;
                return;
            };
            self.bytes = fixed.end_index;
            self.value = result.i64.values[0];
        }

        fn run(self: *@This()) void {
            const max_depth = @import("../limits.zig").default.expression_depth;
            for ([_]bool{ false, true }, 0..) |key, k| {
                self.key = key;
                for ([_]usize{ 8, max_depth }, 0..) |depth, i| {
                    self.depth = depth;
                    self.marks[2 * k + i] = @import("../stack_guard.zig").highWater(eval, .{self});
                    self.allocations[2 * k + i] = self.bytes;
                    if (self.value != @as(i64, @intCast(depth))) self.failure = error.TestUnexpectedResult;
                }
            }
        }
    };
    const buf = try testing.allocator.alloc(u8, 1 << 20);
    defer testing.allocator.free(buf);
    var probe: Probe = .{ .buf = buf };
    const thread = try std.Thread.spawn(.{ .stack_size = 16 << 20 }, Probe.run, .{&probe});
    thread.join();
    if (probe.failure) |err| return err;
    for ([_][]const u8{ "value", "key" }, 0..) |name, i| {
        const small = probe.marks[2 * i] orelse return error.TestUnexpectedResult;
        const large = probe.marks[2 * i + 1] orelse return error.TestUnexpectedResult;
        std.debug.print("tree {s} 8/32 terms: stack {d}/{d}, scratch {d}/{d} bytes\n", .{
            name, small, large, probe.allocations[2 * i], probe.allocations[2 * i + 1],
        });
        try testing.expect(large > small);
        try testing.expect(probe.allocations[2 * i + 1] > probe.allocations[2 * i]);
    }
}

fn col_i32(values: []const i32) Batch.Column {
    return .{ .i32 = .{ .values = values } };
}

fn col_f64(values: []const f64) Batch.Column {
    return .{ .f64 = .{ .values = values } };
}

test "literal column expands to num_rows" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cols = [_]Batch.Column{};
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{};

    const e: ast.Expr = .{ .literal = .{ .i64 = 7 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 7, 7, 7, 7 }, out.i64.values);
}

test "col_ref reads i64 column" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 10, 20, 30 };
    const cols = [_]Batch.Column{col_i64(&xs)};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const e: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &xs, out.i64.values);
}

test "col_ref widens i32 to i64" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i32{ -1, 0, 1 };
    const cols = [_]Batch.Column{col_i32(&xs)};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const e: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ -1, 0, 1 }, out.i64.values);
}

test "binop add i64 + i64" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 1, 2, 3 };
    const ys = [_]i64{ 10, 20, 30 };
    const cols = [_]Batch.Column{ col_i64(&xs), col_i64(&ys) };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const e: ast.Expr = .{ .binop = .{ .op = .add, .left = lp, .right = rp, .result_type = .i64, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 11, 22, 33 }, out.i64.values);
}

test "binop mul with literal promotes correctly" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 1, 2, 3 };
    const cols = [_]Batch.Column{col_i64(&xs)};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .literal = .{ .i64 = 10 } };
    const e: ast.Expr = .{ .binop = .{ .op = .mul, .left = lp, .right = rp, .result_type = .i64, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 10, 20, 30 }, out.i64.values);
}

test "mixed-type binop promotes both sides to f64" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 1, 2, 3 };
    const ys = [_]f64{ 0.5, 0.5, 0.5 };
    const cols = [_]Batch.Column{ col_i64(&xs), col_f64(&ys) };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const e: ast.Expr = .{ .binop = .{ .op = .add, .left = lp, .right = rp, .result_type = .f64, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqual(@as(usize, 3), out.f64.values.len);
    try testing.expect(@abs(out.f64.values[0] - 1.5) < 1e-9);
    try testing.expect(@abs(out.f64.values[2] - 3.5) < 1e-9);
}

test "integer division truncates" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 7, 8, 9 };
    const ys = [_]i64{ 2, 2, 2 };
    const cols = [_]Batch.Column{ col_i64(&xs), col_i64(&ys) };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const e: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = lp, .right = rp, .result_type = .i64, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 3, 4, 4 }, out.i64.values);
}

/// `x op y` over two INT64 columns.
fn evalI64Binop(a: std.mem.Allocator, op: ast.Op, xs: []const i64, ys: []const i64) Error!Batch.Column {
    const cols = [_]Batch.Column{ col_i64(xs), col_i64(ys) };
    const batch: Batch = .{ .cols = &cols, .num_rows = xs.len };
    const lookup = [_]?usize{ 0, 1 };
    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const e: ast.Expr = .{ .binop = .{ .op = op, .left = lp, .right = rp, .result_type = .i64, .depth = 2 } };
    return evalExpr(a, &batch, &lookup, e);
}

test "% and // on integers take the sign of the dividend, truncate, and fault on a zero divisor or // of the minimum by -1" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const xs = [_]i64{ 7, -7, 7, -7, 0, 6 };
    const ys = [_]i64{ 3, 3, -3, -3, 5, 3 };
    const rem = try evalI64Binop(a, .mod, &xs, &ys);
    try testing.expectEqualSlices(i64, &.{ 1, -1, 1, -1, 0, 0 }, rem.i64.values);
    const quot = try evalI64Binop(a, .intdiv, &xs, &ys);
    try testing.expectEqualSlices(i64, &.{ 2, -2, -2, 2, 0, 2 }, quot.i64.values);
    for ([_]ast.Op{ .mod, .intdiv }) |op| {
        try testing.expectError(error.DivisionByZero, evalI64Binop(a, op, &.{ 1, 2 }, &.{ 1, 0 }));
    }
    try testing.expectError(error.IntegerOverflowDiv, evalI64Binop(a, .intdiv, &.{ std.math.minInt(i64), 1 }, &.{ -1, 1 }));
    // The remainder of the minimum by -1 is 0, in the kernel and the scalar path alike.
    const min_rem = try evalI64Binop(a, .mod, &.{ std.math.minInt(i64), 5, -7 }, &.{ -1, -1, -1 });
    try testing.expectEqualSlices(i64, &.{ 0, 0, 0 }, min_rem.i64.values);
    try testing.expectEqual(@as(i64, 0), try applyScalarKernel(i64, .mod, std.math.minInt(i64), -1));
    // The scalar kernel the NULL-aware path runs agrees, and a DOUBLE takes fmod and a `//` that is `/` but for zero.
    try testing.expectEqual(@as(i64, -1), try applyScalarKernel(i64, .mod, -7, 3));
    try testing.expectEqual(@as(f64, -1.5), try applyScalarKernel(f64, .mod, -7.5, 2));
    try testing.expectEqual(@as(f64, 5), try applyScalarKernel(f64, .mod, 5, std.math.inf(f64)));
    try testing.expect(std.math.isNan(try applyScalarKernel(f64, .mod, 5, 0)));
    try testing.expect(std.math.isNan(try applyScalarKernel(f64, .mod, std.math.inf(f64), 2)));
    try testing.expectEqual(@as(f64, 3.75), try applyScalarKernel(f64, .intdiv, 7.5, 2));
    try testing.expectEqual(std.math.inf(f64), try applyScalarKernel(f64, .div, 1, 0));
    try testing.expectError(error.DivisionByZero, applyScalarKernel(f64, .intdiv, 1, 0));
}

test "+ - * and % // of a narrow SQL integer type fail where the type overflows, not only the i64 lane" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lookup = [_]?usize{ 0, 1 };
    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 } };
    // Row 1 is always fine; row 0 leaves SMALLINT (for % and //, the minimum over -1).
    var only_row_1 = try selection.SelectionVector.init(a, 3);
    only_row_1.set(0, false);
    only_row_1.set(2, false);
    for ([_]struct { op: ast.Op, x: i64, y: i64, err: Error }{
        .{ .op = .add, .x = 32767, .y = 1, .err = error.IntegerOverflowAdd },
        .{ .op = .sub, .x = -32768, .y = 1, .err = error.IntegerOverflowSub },
        .{ .op = .mul, .x = 32767, .y = 2, .err = error.IntegerOverflowMul },
        .{ .op = .intdiv, .x = -32768, .y = -1, .err = error.IntegerOverflowDiv },
    }) |c| {
        const cols = [_]Batch.Column{ col_i64(&.{ c.x, 5, 7 }), col_i64(&.{ c.y, 5, 7 }) };
        const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
        const e: ast.Expr = .{ .binop = .{ .op = c.op, .left = lp, .right = rp, .result_type = .i64, .depth = 2, .int = .i16 } };
        try testing.expectError(c.err, evalExpr(a, &batch, &lookup, e));
        // Only a row the query consumes fails.
        var selected = batch;
        selected.sel = &only_row_1;
        _ = try evalExpr(a, &selected, &lookup, e);
        // As BIGINT the same values cannot overflow the lane (the minimum of i64 aside).
        var wide = e;
        wide.binop.int = .i64;
        _ = try evalExpr(a, &batch, &lookup, wide);
    }
    // % of the SMALLINT minimum by -1 is 0, which fits the type.
    const cols = [_]Batch.Column{ col_i64(&.{ -32768, 5, 7 }), col_i64(&.{ -1, 5, 7 }) };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const mod: ast.Expr = .{ .binop = .{ .op = .mod, .left = lp, .right = rp, .result_type = .i64, .depth = 2, .int = .i16 } };
    try testing.expectEqualSlices(i64, &.{ 0, 0, 0 }, (try evalExpr(a, &batch, &lookup, mod)).i64.values);
}

test "integer + - * / that overflow the i64 lane fail the query, in a vector or the tail after it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const max = std.math.maxInt(i64);
    const min = std.math.minInt(i64);
    // 37 rows: whole vectors and a tail. The overflowing row sits in a vector, then in the tail.
    for ([_]usize{ 3, 36 }) |at| {
        var xs: [37]i64 = @splat(5);
        var ys: [37]i64 = @splat(7);
        xs[at] = max;
        try testing.expectError(error.IntegerOverflowAdd, evalI64Binop(a, .add, &xs, &ys));
        try testing.expectError(error.IntegerOverflowMul, evalI64Binop(a, .mul, &xs, &ys));
        xs[at] = min;
        try testing.expectError(error.IntegerOverflowSub, evalI64Binop(a, .sub, &xs, &ys));
        ys[at] = -1;
        try testing.expectError(error.IntegerOverflowDiv, evalI64Binop(a, .intdiv, &xs, &ys));
    }
    // At the edges, exact: nothing wraps and nothing is refused that fits.
    const out = try evalI64Binop(a, .add, &.{ max - 1, min + 1, 0 }, &.{ 1, -1, max });
    try testing.expectEqualSlices(i64, &.{ max, min, max }, out.i64.values);
    const prod = try evalI64Binop(a, .mul, &.{ 3_037_000_499, -1, min }, &.{ 3_037_000_499, max, 1 });
    try testing.expectEqualSlices(i64, &.{ 9_223_372_030_926_249_001, -max, min }, prod.i64.values);
}

test "an integer fault in a null slot or an unselected row is not the query's; on a consumed row it is" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const max = std.math.maxInt(i64);
    // Row 1 is null with maxInt left in its values lane; row 3 is present and holds maxInt.
    const xs = [_]i64{ 1, max, 3, max };
    const defs = [_]u32{ 1, 0, 1, 1 };
    const zeros = [_]i64{ 2, 0, 2, 0 };
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = &xs, .def_levels = &defs, .max_def = 1, .has_nulls = true } },
        col_i64(&zeros),
    };
    const lookup = [_]?usize{ 0, 1 };
    const x = try a.create(ast.Expr);
    x.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const two = try a.create(ast.Expr);
    two.* = .{ .literal = .{ .i64 = 2 } };
    const z = try a.create(ast.Expr);
    z.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const times_two: ast.Expr = .{ .binop = .{ .op = .mul, .left = x, .right = two, .result_type = .i64, .depth = 2 } };
    const over_zero: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = x, .right = z, .result_type = .i64, .depth = 2 } };

    // Row 3 consumed: its overflow, and its zero divisor, fail the key. The null row's never would.
    const all: Batch = .{ .cols = &cols, .num_rows = 4 };
    try testing.expectError(error.IntegerOverflowMul, evalGroupKeyExpr(a, &all, &lookup, times_two));
    try testing.expectError(error.DivisionByZero, evalGroupKeyExpr(a, &all, &lookup, over_zero));
    // Row 3 outside the selection: only rows 0 and 2 count, and the null row stays null.
    var sel = try selection.SelectionVector.init(a, 4);
    sel.set(3, false);
    const kept = all.restrictedTo(&sel);
    const doubled = try evalGroupKeyExpr(a, &kept, &lookup, times_two);
    try testing.expectEqual(@as(i64, 2), doubled.i64.values[0]);
    try testing.expectEqual(@as(i64, 6), doubled.i64.values[2]);
    try testing.expectEqual(@as(u32, 0), doubled.i64.def_levels.?[1]);
    const halved = try evalGroupKeyExpr(a, &kept, &lookup, over_zero);
    try testing.expectEqual(@as(i64, 0), halved.i64.values[0]);
    // The same selection reaches the column kernel through evalExpr.
    const plain = [_]i64{ 1, 2, 3, max };
    const plain_cols = [_]Batch.Column{ col_i64(&plain), col_i64(&zeros) };
    const plain_batch: Batch = .{ .cols = &plain_cols, .num_rows = 4 };
    try testing.expectError(error.IntegerOverflowMul, evalExpr(a, &plain_batch, &lookup, times_two));
    try testing.expectError(error.DivisionByZero, evalExpr(a, &plain_batch, &lookup, over_zero));
    var row1_and_3_out = try selection.SelectionVector.init(a, 4);
    row1_and_3_out.set(1, false);
    row1_and_3_out.set(3, false);
    const narrowed = plain_batch.restrictedTo(&row1_and_3_out);
    try testing.expectEqual(@as(i64, 6), (try evalExpr(a, &narrowed, &lookup, times_two)).i64.values[2]);
    try testing.expectEqual(@as(i64, 1), (try evalExpr(a, &narrowed, &lookup, over_zero)).i64.values[2]);
}

test "integer division by zero errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 1, 2, 3 };
    const ys = [_]i64{ 1, 0, 1 };
    const cols = [_]Batch.Column{ col_i64(&xs), col_i64(&ys) };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const e: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = lp, .right = rp, .result_type = .i64, .depth = 2 } };

    try testing.expectError(error.DivisionByZero, evalExpr(a, &batch, &lookup, e));
}

test "OPTIONAL column with all rows present is accepted" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i64{ 10, 20, 30 };
    const dls = [_]u32{ 1, 1, 1 }; // all present
    const cols = [_]Batch.Column{.{ .i64 = .{ .values = &xs, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const e: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 10, 20, 30 }, out.i64.values);
}

test "string concat: column || literal" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_][]const u8{ "alpha", "beta", "gamma" };
    const cols = [_]Batch.Column{.{ .string = .{ .values = &xs } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .literal = .{ .str = "_x" } };
    const e: ast.Expr = .{ .binop = .{ .op = .concat, .left = lp, .right = rp, .result_type = .str, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqual(@as(usize, 3), out.string.values.len);
    try testing.expectEqualStrings("alpha_x", out.string.values[0]);
    try testing.expectEqualStrings("beta_x", out.string.values[1]);
    try testing.expectEqualStrings("gamma_x", out.string.values[2]);
}

test "string concat: column || column" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_][]const u8{ "Hello, ", "Goodbye, " };
    const ys = [_][]const u8{ "world", "world" };
    const cols = [_]Batch.Column{
        .{ .string = .{ .values = &xs } },
        .{ .string = .{ .values = &ys } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 2 };
    const lookup = [_]?usize{ 0, 1 };

    const lp = try a.create(ast.Expr);
    lp.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const rp = try a.create(ast.Expr);
    rp.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const e: ast.Expr = .{ .binop = .{ .op = .concat, .left = lp, .right = rp, .result_type = .str, .depth = 2 } };

    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualStrings("Hello, world", out.string.values[0]);
    try testing.expectEqualStrings("Goodbye, world", out.string.values[1]);
}

test "coalesce: i64 column with nulls + i64 default" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Column with nulls at indices 1 and 3.
    const xs = [_]i64{ 10, 0, 30, 0, 50 };
    const dls = [_]u32{ 1, 0, 1, 0, 1 };
    const cols = [_]Batch.Column{.{ .i64 = .{ .values = &xs, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 5 };
    const lookup = [_]?usize{0};

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .literal = .{ .i64 = -1 } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .i64, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 10, -1, 30, -1, 50 }, out.i64.values);
}

test "coalesce: i32 column widened to i64 with default" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_]i32{ 1, 0, 3 };
    const dls = [_]u32{ 1, 0, 1 };
    const cols = [_]Batch.Column{.{ .i32 = .{ .values = &xs, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .literal = .{ .i64 = 99 } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .i64, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 1, 99, 3 }, out.i64.values);
}

test "coalesce: string column with empty default" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const xs = [_][]const u8{ "alpha", "", "gamma" };
    const dls = [_]u32{ 1, 0, 1 };
    const cols = [_]Batch.Column{.{ .string = .{ .values = &xs, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .literal = .{ .str = "<missing>" } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .str, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualStrings("alpha", out.string.values[0]);
    try testing.expectEqualStrings("<missing>", out.string.values[1]);
    try testing.expectEqualStrings("gamma", out.string.values[2]);
}

test "coalesce: col + col (str) — b fills a's nulls" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // col_a has null at row 1; col_b has value at row 1.
    const a_vals = [_][]const u8{ "us-west-2", "", "us-east-1" };
    const a_dls = [_]u32{ 1, 0, 1 };
    const b_vals = [_][]const u8{ "eu-west-1", "ap-south-1", "us-east-2" };
    const b_dls = [_]u32{ 1, 1, 1 };
    const cols = [_]Batch.Column{
        .{ .string = .{ .values = &a_vals, .def_levels = &a_dls, .max_def = 1 } },
        .{ .string = .{ .values = &b_vals, .def_levels = &b_dls, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .str, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualStrings("us-west-2", out.string.values[0]);
    try testing.expectEqualStrings("ap-south-1", out.string.values[1]);
    try testing.expectEqualStrings("us-east-1", out.string.values[2]);
}

test "regression: coalesce: col + col (str) is NULL where both are" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const a_vals = [_][]const u8{ "alpha", "" };
    const a_dls = [_]u32{ 1, 0 };
    const b_vals = [_][]const u8{ "beta", "" };
    const b_dls = [_]u32{ 1, 0 };
    const cols = [_]Batch.Column{
        .{ .string = .{ .values = &a_vals, .def_levels = &a_dls, .max_def = 1 } },
        .{ .string = .{ .values = &b_vals, .def_levels = &b_dls, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 2 };
    const lookup = [_]?usize{ 0, 1 };

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .str, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualStrings("alpha", out.string.values[0]);
    try testing.expectEqualSlices(u32, &.{ 1, 0 }, out.string.def_levels.?);
    try testing.expectEqual(1, out.string.max_def);
}

test "coalesce: col + col (str) — REQUIRED col_a fast-paths to memcpy" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // col_a has no def_levels (REQUIRED). The kernel should never
    // look at col_b — verify by giving col_b nulls that would
    // otherwise leak through.
    const a_vals = [_][]const u8{ "x", "y", "z" };
    const b_vals = [_][]const u8{ "!", "!", "!" };
    const b_dls = [_]u32{ 0, 0, 0 };
    const cols = [_]Batch.Column{
        .{ .string = .{ .values = &a_vals } },
        .{ .string = .{ .values = &b_vals, .def_levels = &b_dls, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .str, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualStrings("x", out.string.values[0]);
    try testing.expectEqualStrings("y", out.string.values[1]);
    try testing.expectEqualStrings("z", out.string.values[2]);
}

test "coalesce: col + col (i64) — promotes i32+i64" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // a is i32 with a null; b is i64 all-present.
    const a_vals = [_]i32{ 10, 0, 30 };
    const a_dls = [_]u32{ 1, 0, 1 };
    const b_vals = [_]i64{ 100, 200, 300 };
    const cols = [_]Batch.Column{
        .{ .i32 = .{ .values = &a_vals, .def_levels = &a_dls, .max_def = 1 } },
        .{ .i64 = .{ .values = &b_vals } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .i64, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqualSlices(i64, &.{ 10, 200, 30 }, out.i64.values);
}

test "regression: coalesce: col + col (f64) is NULL where both are" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const a_vals = [_]f64{ 1.5, 0, 3.5 };
    const a_dls = [_]u32{ 1, 0, 1 };
    const b_vals = [_]f64{ 0, 0, 4.5 };
    const b_dls = [_]u32{ 0, 0, 1 };
    const cols = [_]Batch.Column{
        .{ .f64 = .{ .values = &a_vals, .def_levels = &a_dls, .max_def = 1 } },
        .{ .f64 = .{ .values = &b_vals, .def_levels = &b_dls, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };

    const arg0 = try a.create(ast.Expr);
    arg0.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const arg1 = try a.create(ast.Expr);
    arg1.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const args = try a.alloc(*ast.Expr, 2);
    args[0] = arg0;
    args[1] = arg1;

    const e: ast.Expr = .{ .call = .{ .func = .coalesce, .args = args, .result_type = .f64, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, e);
    try testing.expectEqual(1.5, out.f64.values[0]);
    try testing.expectEqual(3.5, out.f64.values[2]);
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1 }, out.f64.def_levels.?);
}

test "floor, ceil, sqrt and round of a DOUBLE column, and NaN below zero" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const vals = [_]f64{ 2.5, -2.5, 2.675, -1 };
    const cols = [_]Batch.Column{.{ .f64 = .{ .values = &vals } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{0};
    var col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var two: ast.Expr = .{ .literal = .{ .i64 = 2 } };
    const one_arg = [_]*ast.Expr{&col};
    const two_args = [_]*ast.Expr{ &col, &two };
    const floor = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .floor, .args = &one_arg, .result_type = .f64, .depth = 2 } });
    try testing.expectEqualSlices(f64, &.{ 2, -3, 2, -1 }, floor.f64.values);
    const ceil = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .ceil, .args = &one_arg, .result_type = .f64, .depth = 2 } });
    try testing.expectEqualSlices(f64, &.{ 3, -2, 3, -1 }, ceil.f64.values);
    const rounded = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .round, .args = &two_args, .result_type = .f64, .depth = 3 } });
    try testing.expectEqualSlices(f64, &.{ 2.5, -2.5, 2.67, -1 }, rounded.f64.values);
    const root = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .sqrt, .args = &one_arg, .result_type = .f64, .depth = 2 } });
    try testing.expect(std.math.isNan(root.f64.values[3]));
    try testing.expectEqual(@sqrt(@as(f64, 2.5)), root.f64.values[0]);
}

test "a cast to a narrower integer fails on a value that does not fit, in rows that are read and not NULL" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const vals = [_]i64{ 100, 1000, -128 };
    const dls = [_]u32{ 1, 0, 1 };
    const cols = [_]Batch.Column{.{ .i64 = .{ .values = &vals, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};
    var col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const args = [_]*ast.Expr{&col};
    // 1000 is NULL, so 100 and -128 fit a TINYINT; without the NULL it would not.
    const out = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .cast_i8, .args = &args, .result_type = .i64, .depth = 2, .int = .i8 } });
    try testing.expectEqualSlices(i64, &.{ 100, 0, -128 }, out.i64.values);
    const dense = [_]Batch.Column{.{ .i64 = .{ .values = &vals } }};
    const dense_batch: Batch = .{ .cols = &dense, .num_rows = 3 };
    try testing.expectError(error.ConversionOutOfRange, evalExpr(a, &dense_batch, &lookup, .{ .call = .{
        .func = .cast_i8,
        .args = &args,
        .result_type = .i64,
        .depth = 2,
        .int = .i8,
    } }));
}

test "coalesce: a DOUBLE column with a DECIMAL literal default is DOUBLE, as DuckDB types it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const vals = [_]f64{ 2.25, 0, 7 };
    const dls = [_]u32{ 1, 0, 1 };
    const cols = [_]Batch.Column{.{ .f64 = .{ .values = &vals, .def_levels = &dls, .max_def = 1 } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{0};
    var col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const dec_lit: ast.DecLit = .{ .unscaled = 15, .spec = .{ .precision = 2, .scale = 1 }, .f = 1.5 };
    var one_and_a_half: ast.Expr = .{ .literal = .{ .dec = dec_lit } };
    const args = [_]*ast.Expr{ &col, &one_and_a_half };
    const out = try evalExpr(a, &batch, &lookup, .{ .call = .{
        .func = .coalesce,
        .args = &args,
        .result_type = .f64,
        .depth = 2,
    } });
    try testing.expectEqualSlices(f64, &.{ 2.25, 1.5, 7 }, out.f64.values);
    try testing.expect(out.f64.def_levels == null);
}

test "regression: coalesce zero-extends UINT32 operands in the i64 and f64 lanes, with a literal or a column" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const big: i32 = @bitCast(@as(u32, 3_000_000_000));
    const u_vals = [_]i32{ big, 0, 0 };
    const u_dls = [_]u32{ 1, 0, 0 };
    const r_vals = [_]i32{ 0, big, 0 };
    const r_dls = [_]u32{ 0, 1, 0 };
    const cols = [_]Batch.Column{
        .{ .i32 = .{ .values = &u_vals, .def_levels = &u_dls, .max_def = 1 } },
        .{ .i32 = .{ .values = &r_vals, .def_levels = &r_dls, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 3 };
    const lookup = [_]?usize{ 0, 1 };
    var u: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64, .unsigned_32 = true } };
    var r: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64, .unsigned_32 = true } };
    var seven: ast.Expr = .{ .literal = .{ .i64 = 7 } };
    for ([_]ast.Type{ .i64, .f64 }) |lane| {
        const with_lit = [_]*ast.Expr{ &u, &seven };
        const lit_out = try evalExpr(a, &batch, &lookup, .{ .call = .{
            .func = .coalesce,
            .args = &with_lit,
            .result_type = lane,
            .depth = 2,
        } });
        const with_col = [_]*ast.Expr{ &u, &r };
        const col_out = try evalExpr(a, &batch, &lookup, .{ .call = .{
            .func = .coalesce,
            .args = &with_col,
            .result_type = lane,
            .depth = 2,
        } });
        switch (lane) {
            .i64 => {
                try testing.expectEqualSlices(i64, &.{ 3_000_000_000, 7, 7 }, lit_out.i64.values);
                try testing.expectEqualSlices(i64, &.{ 3_000_000_000, 3_000_000_000 }, col_out.i64.values[0..2]);
                try testing.expectEqualSlices(u32, &.{ 1, 1, 0 }, col_out.i64.def_levels.?);
            },
            else => {
                try testing.expectEqualSlices(f64, &.{ 3e9, 7, 7 }, lit_out.f64.values);
                try testing.expectEqualSlices(f64, &.{ 3e9, 3e9 }, col_out.f64.values[0..2]);
                try testing.expectEqualSlices(u32, &.{ 1, 1, 0 }, col_out.f64.def_levels.?);
            },
        }
    }
}

test "arithmetic over NULLs is NULL, and a NULL, unwanted or placeholder row never faults" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // x: NULL in row 2, whose placeholder would overflow `* 2` and divide by zero; y: NULL in row 0.
    const xs = [_]i64{ 1, 2, std.math.maxInt(i64), 4 };
    const x_def = [_]u32{ 1, 1, 0, 1 };
    const ys = [_]i64{ 0, 5, 0, 3 };
    const y_def = [_]u32{ 0, 1, 1, 1 };
    const strs = [_][]const u8{ "a", "b", "", "d" };
    const nested_rep = [_]u32{ 0, 1, 0, 0 };
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = &xs, .def_levels = &x_def, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = &ys, .def_levels = &y_def, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = &strs, .def_levels = &x_def, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = &xs, .max_rep = 1, .rep_levels = &nested_rep } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{ 0, 1, 2, 3 };
    var x: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64, .nullable = true } };
    var y: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64, .nullable = true } };
    var s_col: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .BYTE_ARRAY, .expr_type = .str, .nullable = true } };
    var nested: ast.Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .INT64, .expr_type = .i64 } };
    var two: ast.Expr = .{ .literal = .{ .i64 = 2 } };
    var half: ast.Expr = .{ .literal = .{ .f64 = 0.5 } };
    const bin = struct {
        fn of(op: ast.Op, l: *ast.Expr, r: *ast.Expr, t: ast.Type) ast.Expr {
            return .{ .binop = .{ .op = op, .left = l, .right = r, .result_type = t, .depth = 2 } };
        }
    }.of;

    // The column alone keeps its levels.
    const alone = try evalExpr(a, &batch, &lookup, x);
    try testing.expectEqualSlices(u32, &x_def, alone.i64.def_levels.?);

    const doubled = try evalExpr(a, &batch, &lookup, bin(.mul, &x, &two, .i64));
    try testing.expectEqualSlices(u32, &.{ 1, 1, 0, 1 }, doubled.i64.def_levels.?);
    try testing.expect(doubled.i64.has_nulls);
    try testing.expectEqual(@as(i64, 8), doubled.i64.values[3]);

    // NULL on either side; `x / y` divides by zero only in row 0, where y is NULL.
    const sum = try evalExpr(a, &batch, &lookup, bin(.add, &x, &y, .i64));
    try testing.expectEqualSlices(u32, &.{ 0, 1, 0, 1 }, sum.i64.def_levels.?);
    try testing.expectEqual(@as(i64, 7), sum.i64.values[1]);
    const quotient = try evalExpr(a, &batch, &lookup, bin(.intdiv, &x, &y, .i64));
    try testing.expectEqualSlices(u32, &.{ 0, 1, 0, 1 }, quotient.i64.def_levels.?);
    try testing.expectEqual(@as(i64, 1), quotient.i64.values[3]);

    // An integer side promoted to the float lane keeps its NULLs.
    const plus_half = try evalExpr(a, &batch, &lookup, bin(.add, &x, &half, .f64));
    try testing.expectEqualSlices(u32, &.{ 1, 1, 0, 1 }, plus_half.f64.def_levels.?);
    try testing.expectEqual(@as(f64, 4.5), plus_half.f64.values[3]);

    // String concatenation.
    const joined = try evalExpr(a, &batch, &lookup, bin(.concat, &s_col, &s_col, .str));
    try testing.expectEqualSlices(u32, &.{ 1, 1, 0, 1 }, joined.string.def_levels.?);
    try testing.expectEqualStrings("dd", joined.string.values[3]);

    // A wanted, present row still faults; one the selection drops does not.
    var y_plus: ast.Expr = bin(.add, &x, &y, .i64);
    var big: ast.Expr = .{ .literal = .{ .i64 = std.math.maxInt(i64) } };
    try testing.expectError(error.IntegerOverflowAdd, evalExpr(a, &batch, &lookup, bin(.add, &y_plus, &big, .i64)));
    var sel = try selection.SelectionVector.init(a, 4);
    sel.set(1, false);
    sel.set(3, false);
    const dropped = try evalExpr(a, &batch.restrictedTo(&sel), &lookup, bin(.add, &y_plus, &big, .i64));
    try testing.expectEqualSlices(u32, &.{ 0, 1, 0, 1 }, dropped.i64.def_levels.?);

    // An OPTIONAL column with no NULL row takes the vector kernels: no levels on the result.
    const no_nulls = [_]u32{ 1, 1, 1, 1 };
    const ones = [_]i64{ 1, 2, 3, 4 };
    const present = [_]Batch.Column{.{ .i64 = .{ .values = &ones, .def_levels = &no_nulls, .max_def = 1 } }};
    const full: Batch = .{ .cols = &present, .num_rows = 4 };
    const fast = try evalExpr(a, &full, &lookup, bin(.mul, &x, &two, .i64));
    try testing.expect(fast.i64.def_levels == null);
    try testing.expectEqualSlices(i64, &.{ 2, 4, 6, 8 }, fast.i64.values);

    // Elements of a list stay refused.
    try testing.expectError(error.NestedNotSupported, evalExpr(a, &batch, &lookup, bin(.mul, &nested, &two, .i64)));
}

test "group key: integer operands convert to the binop's float lane" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // i8 + 0.5 and v * 2: the integer side used to be read as raw f64 bits (2 → 1e-323).
    const ints = [_]i64{ 1, 2, 3, -1 };
    const dls = [_]u32{ 1, 1, 0, 1 };
    const dbls = [_]f64{ 1.0, 2.0, 3.0, -2.25 };
    const big = [_]i64{ @bitCast(@as(u64, 1 << 63)), 5, 0, 1 };
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = &ints, .def_levels = &dls, .max_def = 1, .has_nulls = true } },
        col_f64(&dbls),
        col_i64(&big),
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{ 0, 1, 2 };

    const int_col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const dbl_col: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const u64_col: ast.Expr = .{
        .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64, .unsigned_64 = true },
    };
    const half: ast.Expr = .{ .literal = .{ .f64 = 0.5 } };
    const two: ast.Expr = .{ .literal = .{ .i64 = 2 } };
    const one: ast.Expr = .{ .literal = .{ .i64 = 1 } };

    const Case = struct { op: ast.Op, l: ast.Expr, r: ast.Expr, want: []const f64 };
    const cases = [_]Case{
        .{ .op = .add, .l = int_col, .r = half, .want = &.{ 1.5, 2.5, 0, -0.5 } },
        .{ .op = .add, .l = half, .r = int_col, .want = &.{ 1.5, 2.5, 0, -0.5 } },
        .{ .op = .mul, .l = dbl_col, .r = two, .want = &.{ 2, 4, 6, -4.5 } },
        .{ .op = .div, .l = dbl_col, .r = two, .want = &.{ 0.5, 1, 1.5, -1.125 } },
        .{ .op = .mul, .l = int_col, .r = dbl_col, .want = &.{ 1, 4, 0, 2.25 } },
        // Unsigned 64-bit converts by value, not as a negative i64.
        .{ .op = .mul, .l = u64_col, .r = half, .want = &.{ 4611686018427387904.0, 2.5, 0, 0.5 } },
    };
    for (cases) |c| {
        const l = try a.create(ast.Expr);
        const r = try a.create(ast.Expr);
        l.* = c.l;
        r.* = c.r;
        const e: ast.Expr = .{ .binop = .{ .op = c.op, .left = l, .right = r, .result_type = .f64, .depth = 2 } };
        const out = try evalGroupKeyExpr(a, &batch, &lookup, e);
        for (c.want, out.f64.values, 0..) |w, g, i| {
            if (out.f64.def_levels) |d| if (d[i] == 0) continue; // null row
            try testing.expectEqual(w, g);
        }
    }

    // In the signed integer lane an unsigned value of 2^63 or more is rejected, not wrapped negative.
    const l = try a.create(ast.Expr);
    const r = try a.create(ast.Expr);
    l.* = u64_col;
    r.* = one;
    const e: ast.Expr = .{ .binop = .{ .op = .add, .left = l, .right = r, .result_type = .i64, .depth = 2 } };
    try testing.expectError(error.Unsigned64OutOfRange, evalGroupKeyExpr(a, &batch, &lookup, e));
}

test "select/agg expression: unsigned 64-bit operands convert by value or are rejected" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const big = [_]i64{ @bitCast(@as(u64, std.math.maxInt(u64))), 4 };
    const cols = [_]Batch.Column{col_i64(&big)};
    const batch: Batch = .{ .cols = &cols, .num_rows = 2 };
    const lookup = [_]?usize{0};
    const l = try a.create(ast.Expr);
    const r = try a.create(ast.Expr);
    l.* = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64, .unsigned_64 = true } };

    r.* = .{ .literal = .{ .f64 = 0.5 } };
    const half: ast.Expr = .{ .binop = .{ .op = .mul, .left = l, .right = r, .result_type = .f64, .depth = 2 } };
    const out = try evalExpr(a, &batch, &lookup, half);
    try testing.expectEqualSlices(f64, &.{ 9223372036854775807.5, 2 }, out.f64.values);

    r.* = .{ .literal = .{ .i64 = 0 } };
    const plus: ast.Expr = .{ .binop = .{ .op = .add, .left = l, .right = r, .result_type = .i64, .depth = 2 } };
    try testing.expectError(error.Unsigned64OutOfRange, evalExpr(a, &batch, &lookup, plus));
}

test "strlen counts bytes, keeps NULL rows NULL and reads dictionary codes per entry" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const strs = [_][]const u8{ "", "abc", "x", "héllo" };
    const def = [_]u32{ 1, 1, 0, 1 };
    const plain: Batch.Column = .{ .string = .{ .values = &strs, .def_levels = &def, .max_def = 1, .has_nulls = true } };
    const dict = [_][]const u8{ "ab", "héllo" };
    const codes = [_]u32{ 1, 0, 0, 1 };
    const coded: Batch.Column = .{ .string = .{ .values = &.{}, .codes = &codes, .dict = &dict } };
    const arg: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const args = [_]*const ast.Expr{&arg};
    const call: ast.Expr = .{ .call = .{ .func = .strlen, .args = @ptrCast(&args), .result_type = .i64, .depth = 2 } };
    const lookup = [_]?usize{0};

    const got = try evalExpr(a, &.{ .cols = &.{plain}, .num_rows = 4 }, &lookup, call);
    try std.testing.expectEqualSlices(i64, &.{ 0, 3, 1, 6 }, got.i64.values);
    try std.testing.expectEqualSlices(u32, &def, got.i64.def_levels.?);
    const via_codes = try evalExpr(a, &.{ .cols = &.{coded}, .num_rows = 4 }, &lookup, call);
    try std.testing.expectEqualSlices(i64, &.{ 6, 2, 2, 6 }, via_codes.i64.values);
}

test "coalesce over any arguments: first present value, each argument evaluated only where every earlier one is NULL" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // x NULL in row 1; y NULL in rows 0 and 1, 0 in row 2 (a divisor), REQUIRED neighbours elsewhere.
    const xs = [_]i64{ 3, 0, 5, 7 };
    const x_def = [_]u32{ 1, 0, 1, 1 };
    const ys = [_]i64{ 0, 0, 0, 2 };
    const y_def = [_]u32{ 0, 0, 1, 1 };
    const strs = [_][]const u8{ "a", "", "c", "d" };
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = &xs, .def_levels = &x_def, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = &ys, .def_levels = &y_def, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = &strs, .def_levels = &x_def, .max_def = 1, .has_nulls = true } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{ 0, 1, 2 };
    var x: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    var y: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    var s: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    var two: ast.Expr = .{ .literal = .{ .i64 = 2 } };
    var seven: ast.Expr = .{ .literal = .{ .i64 = 7 } };
    var hundred: ast.Expr = .{ .literal = .{ .i64 = 100 } };
    var na: ast.Expr = .{ .literal = .{ .str = "NA" } };
    var suffix: ast.Expr = .{ .literal = .{ .str = "!" } };
    var x2: ast.Expr = .{ .binop = .{ .op = .mul, .left = &x, .right = &two, .result_type = .i64, .depth = 2 } };
    var div: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &hundred, .right = &y, .result_type = .i64, .depth = 2 } };
    var cat: ast.Expr = .{ .binop = .{ .op = .concat, .left = &s, .right = &suffix, .result_type = .str, .depth = 2 } };
    const call = struct {
        fn of(args: []const *ast.Expr, t: ast.Type) ast.Expr {
            return .{ .call = .{ .func = .coalesce, .args = args, .result_type = t, .depth = 3 } };
        }
    }.of;

    // Arithmetic first, a column, then a literal: three arguments.
    const three = try evalExpr(a, &batch, &lookup, call(&.{ &x2, &y, &seven }, .i64));
    try testing.expectEqualSlices(i64, &.{ 6, 7, 10, 14 }, three.i64.values);
    try testing.expect(three.i64.def_levels == null);
    // `100 / y` divides by zero only in row 2, where `x * 2` already answered; rows 0 and 1 stay NULL there.
    const guarded = try evalExpr(a, &batch, &lookup, call(&.{ &x2, &div }, .i64));
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1, 1 }, guarded.i64.def_levels.?);
    try testing.expectEqualSlices(i64, &.{ 6, 0, 10, 14 }, guarded.i64.values);
    try testing.expectError(error.DivisionByZero, evalExpr(a, &batch, &lookup, call(&.{ &div, &x2 }, .i64)));
    // Strings, an expression first.
    const words = try evalExpr(a, &batch, &lookup, call(&.{ &cat, &na }, .str));
    try testing.expectEqualStrings("a!", words.string.values[0]);
    try testing.expectEqualStrings("NA", words.string.values[1]);
}

test "float DAG batches propagate independent FLOAT and DOUBLE nulls through shared trees" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n = 257;
    var xs: [n]f32 = undefined;
    var ys: [n]f64 = undefined;
    var xd: [n]u32 = undefined;
    var yd: [n]u32 = undefined;
    for (0..n) |i| {
        xs[i] = @as(f32, @floatFromInt(i % 13)) - 6;
        ys[i] = @as(f64, @floatFromInt(i % 17)) / 8;
        // An entirely null interior batch and independent null patterns at both sides of slice boundaries.
        xd[i] = @intFromBool(i % 11 != 0 and !(i >= 64 and i < 128));
        yd[i] = @intFromBool(i % 7 != 0);
    }
    const cols = [_]Batch.Column{
        .{ .f32 = .{ .values = &xs, .def_levels = &xd, .max_def = 1, .has_nulls = true } },
        .{ .f64 = .{ .values = &ys, .def_levels = &yd, .max_def = 1, .has_nulls = true } },
    };
    const lookup = [_]?usize{ 0, 1 };
    var x: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .FLOAT, .expr_type = .f64 } };
    var y: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var one: ast.Expr = .{ .literal = .{ .f64 = 1 } };
    var shared: ast.Expr = .{ .binop = .{
        .op = .sub,
        .left = &one,
        .right = &y,
        .result_type = .f64,
        .depth = 2,
    } };
    var product: ast.Expr = .{ .binop = .{
        .op = .mul,
        .left = &x,
        .right = &shared,
        .result_type = .f64,
        .depth = 3,
    } };
    const quotient: ast.Expr = .{ .binop = .{
        .op = .div,
        .left = &product,
        .right = &shared,
        .result_type = .f64,
        .depth = 4,
    } };
    var sel = try selection.SelectionVector.init(a, n);
    for (0..n) |i| if (i % 5 == 0) sel.set(i, false);
    const batch: Batch = .{ .cols = &cols, .num_rows = n, .sel = &sel };
    var plan: FloatPlan = .{};
    const roots = [_]usize{
        (try plan.add(a, &batch, &lookup, &product)).?,
        (try plan.add(a, &batch, &lookup, &quotient)).?,
    };
    const want = [_]Batch.Column{
        try evalGroupKeyExpr(a, &batch, &lookup, product),
        try evalGroupKeyExpr(a, &batch, &lookup, quotient),
    };
    var off: usize = 0;
    while (off < n) : (off += 64) {
        const count = @min(64, n - off);
        var sliced: [2]Batch.Column = undefined;
        for (cols, &sliced) |col, *out| out.* = try col.sliceRows(off, count);
        const mask = try sel.alignedWindow(off, count);
        const win: Batch = .{ .cols = &sliced, .num_rows = count, .sel = &mask };
        const got = try plan.evaluate(a, &win, &lookup);
        for (want, roots) |expected, root| for (0..count) |r| {
            const ni = got[root].nullInfo();
            const wi = expected.nullInfo();
            const present = ni.def_levels == null or ni.def_levels.?[r] == ni.max_def;
            const wanted = wi.def_levels == null or wi.def_levels.?[off + r] == wi.max_def;
            try std.testing.expectEqual(wanted, present);
            if (present and mask.isActive(r)) try std.testing.expectEqual(
                @as(u64, @bitCast(expected.f64.values[off + r])),
                @as(u64, @bitCast(got[root].f64.values[r])),
            );
        };
    }
}

test "exact DAG checks physical overflow and shares subexpressions without widening small roots" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, exactDagTrial, .{});
}

fn exactDagTrial(gpa: std.mem.Allocator) !void {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var xvals = [_]i64{ 10, 20, 30, 40 };
    var yvals = [_]i64{ 2, 3, 4, 5 };
    const defs = [_]u32{ 1, 1, 0, 1 };
    const cols = [_]Batch.Column{
        .{ .f64 = .{
            .values = &.{ 10, 20, 30, 40 },
            .unscaled = .{ .i64 = &xvals },
            .def_levels = &defs,
            .max_def = 1,
            .has_nulls = true,
        } },
        .{ .f64 = .{ .values = &.{ 2, 3, 4, 5 }, .unscaled = .{ .i64 = &yvals } } },
    };
    var sel = try selection.SelectionVector.init(a, 4);
    defer sel.deinit();
    const batch: Batch = .{ .cols = &cols, .num_rows = 4, .sel = &sel };
    const lookup = [_]?usize{ 0, 1 };
    var x: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .dec, .dec = .{
        .precision = 15,
        .scale = 0,
    } } };
    var y: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .dec, .dec = .{
        .precision = 15,
        .scale = 0,
    } } };
    var product: ast.Expr = .{ .binop = .{
        .op = .mul,
        .left = &x,
        .right = &y,
        .result_type = .dec,
        .dec = .{ .precision = 31, .scale = 0 },
        .depth = 2,
    } };
    const twice: ast.Expr = .{ .binop = .{
        .op = .add,
        .left = &product,
        .right = &product,
        .result_type = .dec,
        .dec = .{ .precision = 32, .scale = 0 },
        .depth = 3,
    } };
    var plan: ExactPlan = .{};
    const root = (try plan.add(a, &batch, &lookup, &product)).?;
    const top = (try plan.add(a, &batch, &lookup, &twice)).?;
    try std.testing.expectEqual(@as(usize, 4), plan.nodes.items.len);
    const narrow = try plan.evaluate(a, &batch, &lookup, root);
    try std.testing.expect(narrow == .i64);
    try std.testing.expectEqualSlices(i64, &.{ 20, 60, 0, 200 }, narrow.i64.values);
    const both = try plan.evaluate(a, &batch, &lookup, top);
    try std.testing.expectEqualSlices(i64, &.{ 40, 120, 0, 400 }, both.i64.values);
    try std.testing.expectEqual(
        @intFromPtr(narrow.i64.values.ptr),
        @intFromPtr((try plan.evaluate(a, &batch, &lookup, root)).i64.values.ptr),
    );
    // A checked physical overflow retries wide, preserving a logical DECIMAL(31,0) result.
    xvals[0] = 1 << 40;
    yvals[0] = 1 << 30;
    for (plan.nodes.items) |*node| node.value = null;
    const wide = try plan.evaluate(a, &batch, &lookup, root);
    try std.testing.expect(wide == .i128);
    try std.testing.expectEqual(@as(i128, 1) << 70, wide.i128.values[0]);
    const canonical = try evalExpr(a, &batch, &lookup, product);
    try std.testing.expectEqualDeep(canonical, wide);
    // Overflowing unselected and NULL rows cannot become new errors or force the wide fallback.
    sel.set(0, false);
    xvals[2] = std.math.maxInt(i64);
    yvals[2] = std.math.maxInt(i64);
    for (plan.nodes.items) |*node| node.value = null;
    try std.testing.expect((try plan.evaluate(a, &batch, &lookup, root)) == .i64);
    sel.set(0, true);
    xvals[0] = std.math.maxInt(i64);
    yvals[0] = std.math.maxInt(i64);
    for (plan.nodes.items) |*node| node.value = null;
    try std.testing.expectError(error.DecimalOverflow, plan.evaluate(a, &batch, &lookup, root));
    try std.testing.expectError(error.DecimalOverflow, evalExpr(a, &batch, &lookup, product));
}

test "date/time functions keep NULL rows NULL and fault only at rows the batch wants" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Milliseconds: 2013-07-31 19:59:59.123, 1969-12-31 23:59:59.999, and a NULL row holding a value no TIMESTAMP has.
    const ms = [_]i64{ 1375300799123, -1, std.math.maxInt(i64) };
    const def = [_]u32{ 1, 1, 0 };
    const nullable: Batch.Column = .{ .i64 = .{ .values = &ms, .def_levels = &def, .max_def = 1, .has_nulls = true } };
    const batch: Batch = .{ .cols = &.{nullable}, .num_rows = 3 };
    const lookup = [_]?usize{0};
    const col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const ts_args = [_]*const ast.Expr{&col};
    const ts: ast.Expr = .{ .call = .{
        .func = .epoch_ms,
        .args = @ptrCast(&ts_args),
        .result_type = .i64,
        .depth = 2,
        .temporal = .ts_us,
    } };
    const got = try evalExpr(a, &batch, &lookup, ts);
    try std.testing.expectEqualSlices(i64, &.{ 1375300799123000, -1000 }, got.i64.values[0..2]);
    try std.testing.expectEqualSlices(u32, &def, got.i64.def_levels.?);

    const minute: ast.Expr = .{ .literal = .{ .str = "minute" } };
    const part_args = [_]*const ast.Expr{ &minute, &ts };
    const part: ast.Expr = .{ .call = .{
        .func = .date_part,
        .args = @ptrCast(&part_args),
        .result_type = .i64,
        .depth = 3,
        .part = .minute,
    } };
    const parts = try evalGroupKeyExpr(a, &batch, &lookup, part);
    try std.testing.expectEqualSlices(i64, &.{ 59, 59 }, parts.i64.values[0..2]);
    var trunc = part;
    trunc.call.func = .date_trunc;
    trunc.call.temporal = .ts_us;
    const truncs = try evalExpr(a, &batch, &lookup, trunc);
    try std.testing.expectEqualSlices(i64, &.{ 1375300740000000, -60000000 }, truncs.i64.values[0..2]);

    // The same out-of-range value at a present row faults, unless the batch does not want that row.
    const present: Batch = .{ .cols = &.{col_i64(&ms)}, .num_rows = 3 };
    try std.testing.expectError(error.TimestampOutOfRange, evalExpr(a, &present, &lookup, ts));
    var sel = try selection.SelectionVector.init(a, 3);
    sel.set(2, false);
    _ = try evalExpr(a, &present.restrictedTo(&sel), &lookup, ts);

    // make_date takes an INTEGER's range; date_trunc of a DATE is a TIMESTAMP, as DuckDB has it.
    const days = [_]i64{ 15900, 1 << 31 };
    const day_batch: Batch = .{ .cols = &.{col_i64(&days)}, .num_rows = 2 };
    var date = ts;
    date.call.func = .make_date;
    date.call.temporal = .date;
    try std.testing.expectError(error.DateOutOfRange, evalExpr(a, &day_batch, &lookup, date));
    const month: ast.Expr = .{ .literal = .{ .str = "month" } };
    const month_args = [_]*const ast.Expr{ &month, &date };
    var by_month = trunc;
    by_month.call.args = @ptrCast(&month_args);
    by_month.call.part = .month;
    const first = try evalExpr(a, &.{ .cols = &.{col_i64(days[0..1])}, .num_rows = 1 }, &lookup, by_month);
    try std.testing.expectEqual(@as(i64, 15887 * 86_400_000_000), first.i64.values[0]);
}

test "regexp_replace replaces a coded column once per entry, and keeps NULL and unmatched rows as they are" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const r = try a.create(regex.Replace);
    r.* = try .compile(a, "^https?://(?:www\\.)?([^/]+)/.*$", "\\1", "");
    const arg: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str } };
    const pattern: ast.Expr = .{ .literal = .{ .str = "" } };
    const args = [_]*const ast.Expr{ &arg, &pattern, &pattern };
    const call: ast.Expr = .{ .call = .{
        .func = .regexp_replace,
        .args = @ptrCast(&args),
        .result_type = .str,
        .depth = 2,
        .replace = r,
    } };
    const lookup = [_]?usize{0};
    const strs = [_][]const u8{ "http://www.a.ru/x", "", "ftp://b/", "http://www.a.ru/x" };
    const def = [_]u32{ 1, 0, 1, 1 };
    const plain: Batch.Column = .{ .string = .{ .values = &strs, .def_levels = &def, .max_def = 1, .has_nulls = true } };
    const got = try evalExpr(a, &.{ .cols = &.{plain}, .num_rows = 4 }, &lookup, call);
    try std.testing.expectEqualStrings("a.ru", got.string.values[0]);
    try std.testing.expectEqualStrings("ftp://b/", got.string.values[2]);
    try std.testing.expectEqualStrings("a.ru", got.string.values[3]);
    try std.testing.expectEqualSlices(u32, &def, got.string.def_levels.?);
    const dict = [_][]const u8{ "https://c.ru/", "nope" };
    const codes = [_]u32{ 1, 0, 0 };
    const coded: Batch.Column = .{ .string = .{ .values = &.{}, .codes = &codes, .dict = &dict } };
    const via_codes = try evalExpr(a, &.{ .cols = &.{coded}, .num_rows = 3 }, &lookup, call);
    try std.testing.expectEqualStrings("nope", via_codes.string.values[0]);
    try std.testing.expectEqualStrings("c.ru", via_codes.string.values[1]);
    try std.testing.expectEqual(@as(?[]const u32, null), via_codes.string.codes);
    // Lengths alone carry no texts: an engine fault named as one, never an answer over empty strings.
    const lens = [_]u32{ 17, 0, 8, 17 };
    const lengths_only: Batch.Column = .{ .string = .{
        .values = &.{},
        .byte_lengths = &lens,
        .def_levels = &def,
        .max_def = 1,
        .has_nulls = true,
    } };
    try std.testing.expectError(
        error.LengthsOnlyColumn,
        evalExpr(a, &.{ .cols = &.{lengths_only}, .num_rows = 4 }, &lookup, call),
    );
}

fn evalPlanWindows(
    gpa: std.mem.Allocator,
    plan: *const FloatPlan,
    roots: []const usize,
    batch: *const Batch,
    lookup: []const ?usize,
    win_rows: usize,
    out_a: std.mem.Allocator,
) ac.Error![]Batch.Column {
    const RowGroupArena = @import("../row_group_arena.zig").RowGroupArena;
    var scratch = RowGroupArena.init(gpa);
    defer scratch.deinit();
    const win_cols = try out_a.alloc(Batch.Column, batch.cols.len);
    const results = try out_a.alloc(Batch.Column, roots.len);
    for (roots, results) |r, *res| {
        const lane = plan.nodeLane(r);
        res.* = if (lane == .i64)
            .{ .i64 = .{ .values = try out_a.alloc(i64, batch.num_rows) } }
        else
            .{ .f64 = .{ .values = try out_a.alloc(f64, batch.num_rows) } };
    }
    const defs = try out_a.alloc(?[]u32, roots.len);
    @memset(defs, null);

    var best_fault: ?FloatPlan.PlanFault = null;
    var off: usize = 0;
    while (off < batch.num_rows) {
        scratch.nextRowGroup();
        const len = @min(win_rows, batch.num_rows - off);
        for (batch.cols, win_cols) |col, *dst| dst.* = try col.sliceRows(off, len);
        var win_sel: selection.SelectionVector = undefined;
        const sel_ptr: ?*const selection.SelectionVector = if (batch.sel) |s| blk: {
            win_sel = s.alignedWindow(off, len) catch unreachable;
            break :blk &win_sel;
        } else null;
        const win: Batch = .{ .cols = win_cols, .num_rows = len, .sel = sel_ptr };
        const cols = switch (try plan.evaluateWindow(scratch.allocator(), &win, lookup, best_fault)) {
            .cols => |v| v,
            .fault => |f| {
                if (best_fault == null or f.earlierThan(best_fault.?)) best_fault = f;
                off += len;
                continue;
            },
        };
        for (roots, results, defs) |r, *res, *def| {
            const src = cols[r];
            if (src.nullInfo().def_levels) |sdl| {
                if (def.* == null) {
                    const dl = try out_a.alloc(u32, batch.num_rows);
                    @memset(dl[0..off], 1);
                    def.* = dl;
                }
                @memcpy(def.*.?[off..][0..len], sdl);
            } else if (def.*) |dl| {
                @memset(dl[off..][0..len], 1);
            }
            switch (res.*) {
                .i64 => |*c| @memcpy(@constCast(c.values)[off..][0..len], src.i64.values),
                .f64 => |*c| @memcpy(@constCast(c.values)[off..][0..len], src.f64.values),
                else => unreachable,
            }
        }
        off += len;
    }
    if (best_fault) |f| return f.err;
    for (results, defs) |*res, def| if (def) |dl| {
        const any = std.mem.indexOfScalar(u32, dl, 0) != null;
        switch (res.*) {
            .i64 => |*c| {
                c.def_levels = dl;
                c.max_def = 1;
                c.has_nulls = any;
            },
            .f64 => |*c| {
                c.def_levels = dl;
                c.max_def = 1;
                c.has_nulls = any;
            },
            else => unreachable,
        }
    };
    return results;
}

test "FloatPlan INT lanes: 17 overflow, div0, narrow-div, mod, competing-fault, selection and NULL parity cases" {
    const agg = @import("agg.zig");
    const program = @import("program.zig");
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const n = 4096;
    const win_rows = 64;
    const av = try a.alloc(i64, n);
    const bv = try a.alloc(i64, n);
    const dv = try a.alloc(i64, n);
    const mv = try a.alloc(i64, n);
    const n32v = try a.alloc(i32, n);
    const d32v = try a.alloc(i32, n);
    const nulv = try a.alloc(i64, n);
    const nul_def = try a.alloc(u32, n);
    const fv = try a.alloc(f64, n);
    @memset(av, 1);
    @memset(bv, 1);
    @memset(dv, 1);
    @memset(mv, 1);
    @memset(n32v, 1);
    @memset(d32v, 1);
    @memset(nulv, 1);
    @memset(nul_def, 1);
    for (fv, 0..) |*x, i| x.* = @floatFromInt(i % 13);

    var sel = try selection.SelectionVector.init(a, n);
    // Row 2 (Window 0): b*b overflows i64, nul is NULL (masks fault on nul * b).
    bv[2] = std.math.maxInt(i64);
    nul_def[2] = 0;
    // Row 10 (Window 0): unselected row holds div0 and overflow; must never fault under `sel`.
    sel.set(10, false);
    dv[10] = 0;
    av[10] = std.math.maxInt(i64);
    // Row 1900 (Window 29): d = 0 -> DivisionByZero on a // d and a % d.
    dv[1900] = 0;
    // Row 2500 (Window 39): m = minInt(i64) -> IntegerOverflowSub on m - 1, IntegerOverflowDiv on m // -1, 0 on m % -1.
    mv[2500] = std.math.minInt(i64);
    // Narrow i32 competing phases: Window 0 (row 5) has d32 = 0 (phase 1 Div0);
    // Window 30 (row 1950) has n32 = minInt(i32), d32 = -1 (phase 0 narrowMinOverflow -> IntegerOverflowDiv).
    d32v[5] = 0;
    n32v[1950] = std.math.minInt(i32);
    d32v[1950] = -1;

    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = av } },
        .{ .i64 = .{ .values = bv } },
        .{ .i64 = .{ .values = dv } },
        .{ .i64 = .{ .values = mv } },
        .{ .i32 = .{ .values = n32v } },
        .{ .i32 = .{ .values = d32v } },
        .{ .i64 = .{ .values = nulv, .def_levels = nul_def, .max_def = 1, .has_nulls = true } },
        .{ .f64 = .{ .values = fv } },
    };
    const lookup = [_]?usize{ 0, 1, 2, 3, 4, 5, 6, 7 };
    const full_batch: Batch = .{ .cols = &cols, .num_rows = n };
    const sel_batch: Batch = .{ .cols = &cols, .num_rows = n, .sel = &sel };

    const H = struct {
        fn expr(al: std.mem.Allocator, e: ast.Expr) !*ast.Expr {
            const p = try al.create(ast.Expr);
            p.* = e;
            return p;
        }
        fn col(al: std.mem.Allocator, idx: usize, pt: @import("../schema.zig").Type, et: ast.Type) !*ast.Expr {
            return expr(al, .{ .col_ref = .{ .col_idx = idx, .physical_type = pt, .expr_type = et } });
        }
        fn ilit(al: std.mem.Allocator, v: i64) !*ast.Expr {
            return expr(al, .{ .literal = .{ .i64 = v } });
        }
        fn flit(al: std.mem.Allocator, v: f64) !*ast.Expr {
            return expr(al, .{ .literal = .{ .f64 = v } });
        }
        fn ibin(al: std.mem.Allocator, op: ast.Op, l: *ast.Expr, r: *ast.Expr, int_ty: ?ast.IntType) !*ast.Expr {
            return expr(al, .{ .binop = .{
                .op = op,
                .left = l,
                .right = r,
                .result_type = .i64,
                .int = int_ty,
                .depth = 1 + @max(l.depth(), r.depth()),
            } });
        }
        fn fbin(al: std.mem.Allocator, op: ast.Op, l: *ast.Expr, r: *ast.Expr) !*ast.Expr {
            return expr(al, .{ .binop = .{
                .op = op,
                .left = l,
                .right = r,
                .result_type = .f64,
                .depth = 1 + @max(l.depth(), r.depth()),
            } });
        }
        fn clone(al: std.mem.Allocator, e: *const ast.Expr) !*ast.Expr {
            return switch (e.*) {
                .binop => |b| expr(al, .{ .binop = .{
                    .op = b.op,
                    .left = try clone(al, b.left),
                    .right = try clone(al, b.right),
                    .result_type = b.result_type,
                    .int = b.int,
                    .depth = b.depth,
                } }),
                else => expr(al, e.*),
            };
        }
    };

    const ca = try H.col(a, 0, .INT64, .i64);
    const cb = try H.col(a, 1, .INT64, .i64);
    const cd = try H.col(a, 2, .INT64, .i64);
    const cm = try H.col(a, 3, .INT64, .i64);
    const cn32 = try H.col(a, 4, .INT32, .i64);
    const cd32 = try H.col(a, 5, .INT32, .i64);
    const cnul = try H.col(a, 6, .INT64, .i64);
    const cf = try H.col(a, 7, .DOUBLE, .f64);
    const one = try H.ilit(a, 1);
    const neg_one = try H.ilit(a, -1);
    const two = try H.ilit(a, 2);
    const three = try H.ilit(a, 3);

    // Unsigned 64-bit column must still decline cleanly to the tree.
    var u64_col: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64, .unsigned_64 = true } };
    var u64_add: ast.Expr = .{ .binop = .{ .op = .add, .left = &u64_col, .right = one, .result_type = .i64, .depth = 2 } };
    var decl_plan: FloatPlan = .{};
    defer decl_plan.deinit(a);
    try std.testing.expectEqual(@as(?usize, null), try decl_plan.add(a, &full_batch, &lookup, &u64_add));

    const Case = struct {
        roots: []const *ast.Expr,
        use_sel: bool,
        want_err: ?ac.Error,
    };
    const a_div_d = try H.ibin(a, .intdiv, ca, cd, .i64);
    const b_mul_b = try H.ibin(a, .mul, cb, cb, .i64);
    const cases = [_]Case{
        // 1–5: i64 +, -, *, //, min//-1
        .{ .roots = &.{try H.ibin(a, .add, cb, cb, .i64)}, .use_sel = false, .want_err = error.IntegerOverflowAdd },
        .{ .roots = &.{try H.ibin(a, .sub, cm, one, .i64)}, .use_sel = false, .want_err = error.IntegerOverflowSub },
        .{ .roots = &.{b_mul_b}, .use_sel = false, .want_err = error.IntegerOverflowMul },
        .{ .roots = &.{a_div_d}, .use_sel = true, .want_err = error.DivisionByZero },
        .{ .roots = &.{try H.ibin(a, .intdiv, cm, neg_one, .i64)}, .use_sel = false, .want_err = error.IntegerOverflowDiv },
        // 6–7: % div0 and min%-1 == 0
        .{ .roots = &.{try H.ibin(a, .mod, ca, cd, .i64)}, .use_sel = true, .want_err = error.DivisionByZero },
        .{ .roots = &.{try H.ibin(a, .mod, cm, neg_one, .i64)}, .use_sel = false, .want_err = null },
        // 8–11: narrow i32 +, -, *, min//-1
        .{ .roots = &.{try H.ibin(a, .add, cn32, cn32, .i32)}, .use_sel = false, .want_err = error.IntegerOverflowAdd },
        .{ .roots = &.{try H.ibin(a, .sub, cn32, one, .i32)}, .use_sel = false, .want_err = error.IntegerOverflowSub },
        .{ .roots = &.{try H.ibin(a, .mul, cn32, cn32, .i32)}, .use_sel = false, .want_err = error.IntegerOverflowMul },
        .{ .roots = &.{try H.ibin(a, .intdiv, cn32, neg_one, .i32)}, .use_sel = false, .want_err = error.IntegerOverflowDiv },
        // 12–15: cross-window competing subtrees, competing phases on one node, and competing roots
        .{ .roots = &.{try H.ibin(a, .add, a_div_d, b_mul_b, .i64)}, .use_sel = true, .want_err = error.DivisionByZero },
        .{ .roots = &.{try H.ibin(a, .add, b_mul_b, a_div_d, .i64)}, .use_sel = true, .want_err = error.IntegerOverflowMul },
        .{ .roots = &.{try H.ibin(a, .intdiv, cn32, cd32, .i32)}, .use_sel = false, .want_err = error.IntegerOverflowDiv },
        .{ .roots = &.{ a_div_d, b_mul_b }, .use_sel = true, .want_err = error.DivisionByZero },
        // 16–18: unselected fault ignored, NULL-masked fault ignored, and mixed INT+DOUBLE multi-root values
        .{ .roots = &.{try H.ibin(a, .add, ca, one, .i64)}, .use_sel = true, .want_err = null },
        .{ .roots = &.{try H.ibin(a, .mul, cnul, cb, .i64)}, .use_sel = false, .want_err = null },
        .{
            .roots = &.{
                try H.fbin(a, .add, try H.fbin(a, .mul, cf, try H.flit(a, 2.5)), one),
                try H.ibin(a, .add, try H.ibin(a, .mul, ca, two, .i64), try H.ibin(a, .mul, cd32, three, .i64), .i64),
            },
            .use_sel = true,
            .want_err = null,
        },
    };

    for (cases) |tc| {
        const b = if (tc.use_sel) &sel_batch else &full_batch;
        // Reference: tree `evalExpr` in root order.
        var ref_err: ?ac.Error = null;
        const ref_cols = try a.alloc(Batch.Column, tc.roots.len);
        for (tc.roots, ref_cols) |r, *dst| {
            dst.* = evalExpr(a, b, &lookup, r.*) catch |err| {
                ref_err = err;
                break;
            };
        }
        try std.testing.expectEqual(tc.want_err, ref_err);

        // Candidate A: tree-flattened `FloatPlan`; Candidate B: `program.Program`-tied `FloatPlan`.
        const calls = try a.alloc(agg.AggCall, tc.roots.len);
        for (tc.roots, calls) |r, *call| {
            const shape: agg.ResultShape = if (r.typeOf() == .i64) .i64 else .f64;
            call.* = .{ .func = .sum, .arg = (try H.clone(a, r)).*, .result = shape, .alias = "x", .where = null };
        }
        var pb = program.Builder.init(a, a, null, false);
        try (program.AggregateRoots{ .calls = calls }).add(&pb);
        const prog = try pb.finish();
        pb.attach(prog);

        for ([_]bool{ false, true }) |from_prog| {
            var plan: FloatPlan = .{};
            defer plan.deinit(a);
            const plan_roots = try a.alloc(usize, tc.roots.len);
            for (tc.roots, calls, plan_roots) |tr, *call, *pr| {
                const expr_ptr: *const ast.Expr = if (from_prog) &call.arg.? else tr;
                pr.* = (try plan.add(a, b, &lookup, expr_ptr)).?;
            }
            try std.testing.expectEqual(from_prog, plan.from_program);

            if (evalPlanWindows(std.testing.allocator, &plan, plan_roots, b, &lookup, win_rows, a)) |got_cols| {
                try std.testing.expectEqual(@as(?ac.Error, null), ref_err);
                for (ref_cols, got_cols) |rc, gc| {
                    try std.testing.expectEqual(std.meta.activeTag(rc), std.meta.activeTag(gc));
                    const rdef = rc.nullInfo().def_levels;
                    const gdef = gc.nullInfo().def_levels;
                    for (0..n) |i| {
                        if (tc.use_sel and !sel.isActive(i)) continue;
                        const rnull = if (rdef) |dl| dl[i] < rc.nullInfo().max_def else false;
                        const gnull = if (gdef) |dl| dl[i] < gc.nullInfo().max_def else false;
                        try std.testing.expectEqual(rnull, gnull);
                        if (rnull) continue;
                        switch (rc) {
                            .i64 => |x| try std.testing.expectEqual(x.values[i], gc.i64.values[i]),
                            .f64 => |x| try std.testing.expectEqual(x.values[i], gc.f64.values[i]),
                            else => unreachable,
                        }
                    }
                }
            } else |got_err| {
                try std.testing.expectEqual(ref_err.?, got_err);
            }
        }
    }
}

test "FloatPlan INT lanes: O(1) fault ledger parity at limit = windowed_peak (zero full-batch replay)" {
    const agg = @import("agg.zig");
    const core_memory = @import("../memory.zig");
    const program = @import("program.zig");
    const RowGroupArena = @import("../row_group_arena.zig").RowGroupArena;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const n = 4096;
    const win_rows = 128;
    const av = try a.alloc(i64, n);
    const dv = try a.alloc(i64, n);
    const bv = try a.alloc(i64, n);
    @memset(av, 7);
    @memset(dv, 1);
    @memset(bv, 3);
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = av } },
        .{ .i64 = .{ .values = dv } },
        .{ .i64 = .{ .values = bv } },
    };
    const lookup = [_]?usize{ 0, 1, 2 };
    const batch: Batch = .{ .cols = &cols, .num_rows = n };

    // (a // d) + (b * b)
    var ca: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    var cd: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    var cb: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64 } };
    var left_div: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &ca, .right = &cd, .result_type = .i64, .depth = 2 } };
    var right_mul: ast.Expr = .{ .binop = .{ .op = .mul, .left = &cb, .right = &cb, .result_type = .i64, .depth = 2 } };
    var top: ast.Expr = .{ .binop = .{ .op = .add, .left = &left_div, .right = &right_mul, .result_type = .i64, .depth = 3 } };

    var calls = [_]agg.AggCall{.{ .func = .sum, .arg = top, .result = .i64, .alias = "x", .where = null }};
    var pb = program.Builder.init(a, a, null, false);
    try (program.AggregateRoots{ .calls = &calls }).add(&pb);
    const prog = try pb.finish();
    pb.attach(prog);

    const runBounded = struct {
        fn go(p: *const FloatPlan, b: *const Batch, lk: []const ?usize, limit: usize) !struct { fault: ?ac.Error, peak: usize, refused: bool } {
            var budget: core_memory.SharedBudget = .{ .limit = limit };
            var charged: core_memory.Charged = .{ .child = std.testing.allocator, .budget = &budget };
            {
                var scratch = RowGroupArena.init(charged.allocator());
                defer scratch.deinit();
                var win_cols: [3]Batch.Column = undefined;
                var best: ?FloatPlan.PlanFault = null;
                var off: usize = 0;
                while (off < b.num_rows) : (off += win_rows) {
                    scratch.nextRowGroup();
                    const len = @min(win_rows, b.num_rows - off);
                    for (b.cols, &win_cols) |col, *out| out.* = try col.sliceRows(off, len);
                    const win: Batch = .{ .cols = &win_cols, .num_rows = len };
                    switch (try p.evaluateWindow(scratch.allocator(), &win, lk, best)) {
                        .cols => {},
                        .fault => |f| if (best == null or f.earlierThan(best.?)) {
                            best = f;
                        },
                    }
                }
                return .{
                    .fault = if (best) |f| f.err else null,
                    .peak = budget.peak.load(.monotonic),
                    .refused = charged.refused.load(.monotonic),
                };
            }
        }
    }.go;

    for ([_]bool{ false, true }) |from_prog| {
        @memset(bv, 3);
        @memset(dv, 1);
        var plan: FloatPlan = .{};
        defer plan.deinit(a);
        const expr_ptr: *const ast.Expr = if (from_prog) &calls[0].arg.? else &top;
        _ = (try plan.add(a, &batch, &lookup, expr_ptr)).?;

        const clean = try runBounded(&plan, &batch, &lookup, std.math.maxInt(usize));
        try std.testing.expectEqual(@as(?ac.Error, null), clean.fault);

        // Window 0 (row 2) right-subtree mul overflow; Window 31 (row 4000) left-subtree div0.
        bv[2] = std.math.maxInt(i64);
        dv[4000] = 0;

        const open = try runBounded(&plan, &batch, &lookup, std.math.maxInt(usize));
        try std.testing.expectEqual(@as(?ac.Error, error.DivisionByZero), open.fault);
        try std.testing.expect(open.peak <= clean.peak);

        // Tight ledger capped at clean windowed_peak: exact DivisionByZero with zero ledger refusal.
        const tight = try runBounded(&plan, &batch, &lookup, clean.peak);
        try std.testing.expectEqual(@as(?ac.Error, error.DivisionByZero), tight.fault);
        try std.testing.expect(!tight.refused);
    }
}

test "FloatPlan folds int literal inside DOUBLE expression at plan time without extra column" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const fv = try a.alloc(f64, 64);
    for (fv, 0..) |*v, i| v.* = @floatFromInt(i);
    const cols = [_]Batch.Column{.{ .f64 = .{ .values = fv } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 64 };
    const lookup = [_]?usize{0};

    var cf: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var one: ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var top: ast.Expr = .{ .binop = .{ .op = .add, .left = &cf, .right = &one, .result_type = .f64, .depth = 2 } };

    var plan: FloatPlan = .{};
    defer plan.deinit(a);
    _ = (try plan.add(a, &batch, &lookup, &top)).?;
    const vals = try plan.evaluate(a, &batch, &lookup);
    // Node 1 is the int literal `1`, materialized directly as `.f64` (no extra widening allocation).
    try std.testing.expect(vals[1] == .f64);
    try std.testing.expectEqual(@as(f64, 1.0), vals[1].f64.values[0]);
    try std.testing.expectEqual(@as(f64, 10.0), vals[2].f64.values[9]);
}

test "FloatPlan handles dictionary-coded columns, CAST(AS BIGINT/DOUBLE), mixed i64/f64, NULLs, all-NULL dict, u32, and BIGINT > 2^53" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const n = 8;
    const codes = [_]u32{ 0, 1, 2, 0, 1, 2, 0, 1 };
    const dict_i32 = [_]i32{ 1920, -100, 0 };
    const dict_u32 = [_]i32{ @bitCast(@as(u32, 0xFFFF_FFFF)), 7, 0 };
    const dict_i64 = [_]i64{ (1 << 53) + 1, (1 << 53) + 3, -42 };
    const dict_f64 = [_]f64{ -0.0, std.math.nan(f64), 2.5 };
    const defs_some = [_]u32{ 1, 0, 1, 1, 1, 0, 1, 1 };
    const defs_none: [n]u32 = @splat(0);
    const cols = [_]Batch.Column{
        .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &dict_i32 } },
        .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &dict_u32, .def_levels = &defs_some, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = &.{}, .codes = &codes, .dict = &dict_i64 } },
        .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &.{}, .def_levels = &defs_none, .max_def = 1, .has_nulls = true } },
        .{ .f64 = .{ .values = &.{}, .codes = &codes, .dict = &dict_f64 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = n };
    const lookup = [_]?usize{ 0, 1, 2, 3, 4 };

    var c_i32: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    var c_u32: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64, .unsigned_32 = true } };
    var c_big: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64 } };
    var c_allnull: ast.Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .INT32, .expr_type = .i64 } };
    var c_f64: ast.Expr = .{ .col_ref = .{ .col_idx = 4, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var cast_big_i64: ast.Expr = .{ .call = .{ .func = .cast_i64, .args = &.{&c_i32}, .result_type = .i64, .int = .i64, .depth = 2 } };
    var cast_big_f64: ast.Expr = .{ .call = .{ .func = .cast_double, .args = &.{&c_big}, .result_type = .f64, .depth = 2 } };
    var mul_u32: ast.Expr = .{ .binop = .{ .op = .mul, .left = &cast_big_i64, .right = &c_u32, .result_type = .i64, .int = .i64, .depth = 3 } };
    var mul_f64: ast.Expr = .{ .binop = .{ .op = .mul, .left = &cast_big_f64, .right = &c_i32, .result_type = .f64, .depth = 3 } };
    var add_null: ast.Expr = .{ .binop = .{ .op = .add, .left = &c_allnull, .right = &c_i32, .result_type = .i64, .int = .i64, .depth = 2 } };
    var add_neg0: ast.Expr = .{ .binop = .{ .op = .add, .left = &c_f64, .right = &c_f64, .result_type = .f64, .depth = 2 } };

    var plan: FloatPlan = .{};
    defer plan.deinit(a);
    const r_u32 = (try plan.add(a, &batch, &lookup, &mul_u32)).?;
    const r_f64 = (try plan.add(a, &batch, &lookup, &mul_f64)).?;
    const r_null = (try plan.add(a, &batch, &lookup, &add_null)).?;
    const r_neg0 = (try plan.add(a, &batch, &lookup, &add_neg0)).?;
    const vals = try plan.evaluate(a, &batch, &lookup);

    // Row 0: 1920 * 0xFFFF_FFFF
    try std.testing.expectEqual(@as(i64, 1920 * @as(i64, 0xFFFF_FFFF)), vals[r_u32].i64.values[0]);
    try std.testing.expectEqual(@as(u32, 0), vals[r_u32].i64.def_levels.?[1]);
    // BIGINT > 2^53 rounded to DOUBLE identically to @floatFromInt
    try std.testing.expectEqual(@as(f64, @floatFromInt(dict_i64[0])) * 1920.0, vals[r_f64].f64.values[0]);
    try std.testing.expectEqual(@as(f64, @floatFromInt(dict_i64[1])) * -100.0, vals[r_f64].f64.values[1]);
    // All-NULL dict.len == 0 yields all-NULL output without OOB
    try std.testing.expect(vals[r_null].i64.has_nulls);
    for (vals[r_null].i64.def_levels.?) |d| try std.testing.expectEqual(@as(u32, 0), d);
    // -0.0 + -0.0 preserves negative zero; NaN stays NaN
    try std.testing.expectEqual(@as(u64, @bitCast(@as(f64, -0.0))), @as(u64, @bitCast(vals[r_neg0].f64.values[0])));
    try std.testing.expect(std.math.isNan(vals[r_neg0].f64.values[1]));

    // UINT64 column must be declined by FloatPlan.
    var c_u64: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .i64, .unsigned_64 = true } };
    var p_u64: FloatPlan = .{};
    defer p_u64.deinit(a);
    try std.testing.expect((try p_u64.add(a, &batch, &lookup, &c_u64)) == null);
}
