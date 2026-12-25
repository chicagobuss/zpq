//! SHAPES test suite for `eval_tile` and `eval_arith`: runs filters and arithmetic kernels over
//! every tile shape (`shapes.Ways`, 78 ways × 4 null/empty distributions) and checks both lane-exact
//! results, output tile legality (`shapes.check`), and that every fast path ran (`shapes.mark`).
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const rows = @import("../work/rows.zig");
const ast = @import("../../core/expr/ast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const eval_tile = @import("eval_tile.zig");
const eval_arith = @import("eval_arith.zig");
const bound_expr = @import("bound_expr.zig");

const A = std.mem.Allocator;
const t = std.testing;

const Example = enum { all_there, some_null, all_null, empty };

/// Build one plain tile with all 5 lanes (`int` x, `int` y, `wide` w, `double` d, `bytes` s, `boolean` b).
/// Values are chosen so arithmetic never overflows and divisors on kept+valid rows are non-zero,
/// letting `shapes.Ways` inject poisoned out-of-range/NaN/zero values onto dropped and NULL lanes.
fn buildPlain(a: A, which: Example, len: usize) !c.Tile {
    const words = (len + 63) / 64;
    const xs = try a.alloc(i64, len);
    const ys = try a.alloc(i64, len);
    const ws = try a.alloc(i128, len);
    const ds = try a.alloc(f64, len);
    const ss = try a.alloc(c.Text, len);
    const bs = try a.alloc(bool, len);
    const v_x = try a.alloc(u64, words);
    const v_y = try a.alloc(u64, words);
    const v_w = try a.alloc(u64, words);
    const v_d = try a.alloc(u64, words);
    const v_s = try a.alloc(u64, words);
    const v_b = try a.alloc(u64, words);
    for ([_][]u64{ v_x, v_y, v_w, v_d, v_s, v_b }) |v| @memset(v, 0);

    const f_pool = [_]f64{ -2.5, -0.0, 0.0, 1.5, 4.25, std.math.nan(f64), -std.math.inf(f64), std.math.inf(f64) };
    const s_pool = [_]c.Text{ "", "a", "alpha", "beta", "long_alpha_string", "gamma" };

    for (0..len) |i| {
        // Low cardinality for `x` (0..25) so dict.len <= kept hits unified dict subtree + single-code SIMD,
        // and higher cardinality for `y` (1..300) so small tiles hit sparse dict fallback (`dict.len > kept`).
        xs[i] = @intCast(i % 26);
        ys[i] = @intCast((i % 300) + 1); // always non-zero for division/mod
        ws[i] = @as(i128, @intCast(i % 40)) - 20;
        ds[i] = f_pool[i % f_pool.len];
        ss[i] = s_pool[i % s_pool.len];
        bs[i] = i % 2 == 0;
        if (which == .some_null) {
            if (i % 7 != 0) v_x[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (i % 5 != 1) v_y[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (i % 11 != 2) v_w[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (i % 9 != 3) v_d[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (i % 6 != 4) v_s[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (i % 8 != 5) v_b[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        }
    }
    const use_bits = which != .all_there and which != .empty;
    return .{
        .len = len,
        .columns = try a.dupe(c.Column, &.{
            .{ .valid = if (use_bits) v_x else &.{}, .data = .{ .int = xs } },
            .{ .valid = if (use_bits) v_y else &.{}, .data = .{ .int = ys } },
            .{ .valid = if (use_bits) v_w else &.{}, .data = .{ .wide = ws } },
            .{ .valid = if (use_bits) v_d else &.{}, .data = .{ .double = ds } },
            .{ .valid = if (use_bits) v_s else &.{}, .data = .{ .bytes = ss } },
            .{ .valid = if (use_bits) v_b else &.{}, .data = .{ .boolean = bs } },
        }),
    };
}

fn sameValue(a_val: ?rows.Value, b_val: ?rows.Value) bool {
    if (a_val == null and b_val == null) return true;
    if (a_val == null or b_val == null) return false;
    const x = a_val.?;
    const y = b_val.?;
    if (x == .double and y == .double) {
        if (std.math.isNan(x.double) and std.math.isNan(y.double)) return true;
        return @as(u64, @bitCast(x.double)) == @as(u64, @bitCast(y.double));
    }
    return x.equal(y);
}

fn scalarFilterHit(which_f: usize, plain: c.Tile, row: usize) bool {
    const xv = rows.value(plain.columns[0], row);
    const yv = rows.value(plain.columns[1], row);
    const dv = rows.value(plain.columns[3], row);
    const sv = rows.value(plain.columns[4], row);
    const bv = rows.value(plain.columns[5], row);
    return switch (which_f) {
        // 0: x = 2 (single code SIMD on dict, 64-wide vec on plain)
        0 => if (xv) |v| v.int == 2 else false,
        // 1: x >= 5 AND x < 15 (single-column dictionary subtree)
        1 => if (xv) |v| v.int >= 5 and v.int < 15 else false,
        // 2: y = 7 (high-cardinality dict -> sparse dict fallback on small cuts)
        2 => if (yv) |v| v.int == 7 else false,
        // 3: x IS NULL OR x = 2 (NULL boundary outside dict subtree)
        3 => xv == null or xv.?.int == 2,
        // 4: d < 1.5 (NaN / -0.0 / ±inf total order)
        4 => if (dv) |v| filter_ast.floatOp(.Lt, f64, v.double, 1.5) else false,
        // 5: s LIKE '%alpha%' AND b = true (multi-column AND + bytes LIKE + bool)
        5 => (if (sv) |v| std.mem.indexOf(u8, v.bytes, "alpha") != null else false) and
            (if (bv) |v| v.boolean else false),
        // 6: x + 1 > 10 (tile-native .expr comparison)
        6 => if (xv) |v| v.int + 1 > 10 else false,
        // 7: (x + y) IS NOT NULL
        7 => xv != null and yv != null,
        else => unreachable,
    };
}

fn scalarArithVal(which_e: usize, plain: c.Tile, row: usize) ?rows.Value {
    const xv = rows.value(plain.columns[0], row);
    const yv = rows.value(plain.columns[1], row);
    const wv = rows.value(plain.columns[2], row);
    const dv = rows.value(plain.columns[3], row);
    return switch (which_e) {
        // 0: x + 10 (checked vec on plain, lazy dict on dict)
        0 => if (xv) |x| .{ .int = x.int + 10 } else null,
        // 1: x + y (checked vec on plain+plain, gathered on dict+plain/dict+dict)
        1 => if (xv != null and yv != null) .{ .int = xv.?.int + yv.?.int } else null,
        // 2: x - 3 (narrow i32 checked vec + lazy dict)
        2 => if (xv) |x| .{ .int = x.int - 3 } else null,
        // 3: 100 // y (scalar division; y is non-zero on valid rows, poisoned on dropped/NULL)
        3 => if (yv) |y| .{ .int = @divTrunc(@as(i64, 100), y.int) } else null,
        // 4: d * 2.0 (infallible f64 pure vec + dict-values vec)
        4 => if (dv) |d| .{ .double = d.double * 2.0 } else null,
        // 5: x + d (int + f64 -> f64 pure vec)
        5 => if (xv != null and dv != null) .{ .double = @as(f64, @floatFromInt(xv.?.int)) + dv.?.double } else null,
        // 6: -d (unary f64 neg)
        6 => if (dv) |d| .{ .double = -d.double } else null,
        // 7: w + x (wide i128 scalar)
        7 => if (wv != null and xv != null) .{ .wide = wv.?.wide + xv.?.int } else null,
        else => unreachable,
    };
}

test "eval_shapes: eval_tile and eval_arith agree on every SHAPES tile and hit every fast path" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Clear fast-path trackers before the sweep.
    shapes.forget();

    const reads = [_]usize{ 0, 1, 2, 3, 4, 5 };
    const meanings = [_]c.Meaning{
        c.Meaning.int32,
        c.Meaning.int64,
        c.Meaning.int128,
        c.Meaning.float64,
        .text,
        .boolean,
    };

    // Build filter ASTs.
    const f_x_ge5: filter_ast.Filter = .{ .int32 = .{ .col_idx = 0, .op = .GtEq, .value = 5 } };
    const f_x_lt15: filter_ast.Filter = .{ .int32 = .{ .col_idx = 0, .op = .Lt, .value = 15 } };
    const f_x_null: filter_ast.Filter = .{ .null_check = .{ .col_idx = 0, .is_not = false } };
    const f_x_eq2: filter_ast.Filter = .{ .int32 = .{ .col_idx = 0, .op = .Eq, .value = 2 } };
    const f_s_like: filter_ast.Filter = .{ .like = .{
        .col_idx = 4,
        .kind = .contains,
        .operand = "alpha",
        .negate = false,
    } };
    const f_b_true: filter_ast.Filter = .{ .boolean = .{ .col_idx = 5, .op = .Eq, .value = true } };

    var x_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64, .int_type = .i32 } };
    var y_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64, .int_type = .i64 } };
    var w_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .INT64, .expr_type = .dec, .int_type = .i128 } };
    var d_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var lit1: ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var lit3: ast.Expr = .{ .literal = .{ .i64 = 3 } };
    var lit10: ast.Expr = .{ .literal = .{ .i64 = 10 } };
    var lit100: ast.Expr = .{ .literal = .{ .i64 = 100 } };
    var lit2f: ast.Expr = .{ .literal = .{ .f64 = 2.0 } };
    var lit0f: ast.Expr = .{ .literal = .{ .f64 = 0.0 } };

    var e_x_plus_1: ast.Expr = .{ .binop = .{ .op = .add, .left = &x_ref, .right = &lit1, .result_type = .i64, .depth = 2, .int = .i32 } };
    var e_x_plus_y: ast.Expr = .{ .binop = .{ .op = .add, .left = &x_ref, .right = &y_ref, .result_type = .i64, .depth = 2, .int = .i64 } };

    const and_range = [_]filter_ast.Filter{ f_x_ge5, f_x_lt15 };
    const or_null_eq = [_]filter_ast.Filter{ f_x_null, f_x_eq2 };
    const and_like_bool = [_]filter_ast.Filter{ f_s_like, f_b_true };

    const filters = [_]filter_ast.Filter{
        f_x_eq2,
        .{ .and_filter = .{ .children = &and_range } },
        .{ .int64 = .{ .col_idx = 1, .op = .Eq, .value = 7 } },
        .{ .or_filter = .{ .children = &or_null_eq } },
        .{ .double = .{ .col_idx = 3, .op = .Lt, .value = 1.5 } },
        .{ .and_filter = .{ .children = &and_like_bool } },
        .{ .expr = .{ .op = .Gt, .left = &e_x_plus_1, .right = &lit10 } },
        .{ .expr_null_check = .{ .expr = &e_x_plus_y, .is_not = true } },
    };

    const ExprCase = struct { expr: ast.Expr, meaning: c.Meaning };
    const exprs = [_]ExprCase{
        .{ .expr = .{ .binop = .{ .op = .add, .left = &x_ref, .right = &lit10, .result_type = .i64, .depth = 2, .int = .i32 } }, .meaning = c.Meaning.int32 },
        .{ .expr = e_x_plus_y, .meaning = c.Meaning.int64 },
        .{ .expr = .{ .binop = .{ .op = .sub, .left = &x_ref, .right = &lit3, .result_type = .i64, .depth = 2, .int = .i32 } }, .meaning = c.Meaning.int32 },
        .{ .expr = .{ .binop = .{ .op = .intdiv, .left = &lit100, .right = &y_ref, .result_type = .i64, .depth = 2, .int = .i64 } }, .meaning = c.Meaning.int64 },
        .{ .expr = .{ .binop = .{ .op = .mul, .left = &d_ref, .right = &lit2f, .result_type = .f64, .depth = 2 } }, .meaning = c.Meaning.float64 },
        .{ .expr = .{ .binop = .{ .op = .add, .left = &x_ref, .right = &d_ref, .result_type = .f64, .depth = 2 } }, .meaning = c.Meaning.float64 },
        .{ .expr = .{ .binop = .{ .op = .neg, .left = &lit0f, .right = &d_ref, .result_type = .f64, .depth = 2 } }, .meaning = c.Meaning.float64 },
        .{ .expr = .{ .binop = .{ .op = .add, .left = &w_ref, .right = &x_ref, .result_type = .dec, .depth = 2, .int = .i128 } }, .meaning = c.Meaning.int128 },
    };

    var eval_arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer eval_arena.deinit();

    for (std.enums.values(Example)) |which| {
        const len: usize = if (which == .empty) 0 else 1100;
        const plain = try buildPlain(a, which, len);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();

        while (ways.next()) |way| {
            errdefer way.print();
            while (try way.next()) |tile| {
                try shapes.check(tile, null);
                _ = eval_arena.reset(.retain_capacity);
                const ea = eval_arena.allocator();

                // 1. Verify all 8 filters on this tile shape.
                for (filters, 0..) |flt, fi| {
                    const bflt = try bound_expr.bindFilter(ea, flt, &meanings);
                    const out_col = try eval_tile.evaluateFilter(ea, bflt, &reads, &meanings, tile);
                    try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                    for (0..tile.len) |lane| {
                        const row = way.row(lane) orelse continue;
                        try t.expectEqual(scalarFilterHit(fi, plain, row), out_col.data.boolean[lane]);
                    }
                }

                // 2. Verify all 8 arithmetic expressions + firstBoundFailure on this tile shape.
                for (exprs, 0..) |ec, ei| {
                    const bexpr = try bound_expr.fromAstExpr(ea, ec.expr, &meanings);
                    const out_col = try eval_arith.evaluateBound(ea, bexpr, ec.meaning, &reads, &meanings, tile);
                    try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                    try t.expectEqual(@as(?eval_tile.Failure, null), try eval_arith.firstBoundFailure(bexpr, &reads, &meanings, tile, ea));
                    for (0..tile.len) |lane| {
                        const row = way.row(lane) orelse continue;
                        const want = scalarArithVal(ei, plain, row);
                        const got = rows.value(out_col, lane);
                        try t.expect(sameValue(want, got));
                    }
                }
            }
        }
    }

    // Prove every fast path actually executed during the SHAPES sweep.
    const required = [_]shapes.Path{
        .eval_tile_vec,
        .eval_tile_dict_subtree,
        .eval_tile_dict_single_code,
        .eval_tile_dict_sparse,
        .eval_arith_checked_vec,
        .eval_arith_pure_vec,
        .eval_arith_dict_lazy,
        .eval_arith_gathered,
    };
    for (required) |p| {
        if (shapes.rowsBy(p) == 0) {
            std.debug.print("SHAPES fast path never ran: {t}\n", .{p});
            return error.TestExpectedEqual;
        }
    }
}

test "eval_shapes: ILIKE and NOT ILIKE agree on every SHAPES tile and SQL binding path" {
    const lp = @import("liteparser_c");
    const bind = @import("bind.zig");
    const Programs = @import("programs.zig").Programs;
    const Diag = @import("../../core/diag.zig").Diag;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    shapes.forget();

    const low_pool = [_]c.Text{ "", "a", "Alpha", "ALPHA", "beta", "Long_AlPhA_str", "GAMMA", "a_b" };
    const high_pool = try a.alloc(c.Text, 300);
    for (high_pool, 0..) |*slot, i| {
        const prefix = switch (i % 3) {
            0 => "Item_",
            1 => "ALPHA_",
            else => "alpha_",
        };
        slot.* = try std.fmt.allocPrint(a, "{s}{d:0>3}", .{ prefix, i });
    }

    const buildIlikePlain = struct {
        fn go(alloc: A, pool_low: []const c.Text, pool_high: []const c.Text, which: Example, len: usize) !c.Tile {
            const words = (len + 63) / 64;
            const s_low = try alloc.alloc(c.Text, len);
            const s_high = try alloc.alloc(c.Text, len);
            const v_low = try alloc.alloc(u64, words);
            const v_high = try alloc.alloc(u64, words);
            @memset(v_low, 0);
            @memset(v_high, 0);
            for (0..len) |i| {
                s_low[i] = pool_low[i % pool_low.len];
                s_high[i] = pool_high[i % pool_high.len];
                if (which == .some_null) {
                    if (i % 6 != 4) v_low[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                    if (i % 7 != 2) v_high[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                }
            }
            const use_bits = which != .all_there and which != .empty;
            return .{
                .len = len,
                .columns = try alloc.dupe(c.Column, &.{
                    .{ .valid = if (use_bits) v_low else &.{}, .data = .{ .bytes = s_low } },
                    .{ .valid = if (use_bits) v_high else &.{}, .data = .{ .bytes = s_high } },
                }),
            };
        }
    }.go;

    const scalarIlikeHit = struct {
        fn go(which_f: usize, plain: c.Tile, row: usize) bool {
            const lv = rows.value(plain.columns[0], row);
            const hv = rows.value(plain.columns[1], row);
            return switch (which_f) {
                0 => if (lv) |v| filter_ast.likeGlobFold("%alpha%", v.bytes) else false,
                1 => if (lv) |v| !filter_ast.likeGlobFold("alpha%", v.bytes) else false,
                2 => if (hv) |v| filter_ast.likeGlobFold("alpha_%", v.bytes) else false,
                3 => if (lv) |v| filter_ast.likeGlobFold("a_b", v.bytes) or filter_ast.likeGlobFold("gamma", v.bytes) else false,
                4 => if (lv) |v| filter_ast.likeGlobFold("gamma", v.bytes) else false,
                else => unreachable,
            };
        }
    }.go;

    const reads = [_]usize{ 0, 1 };
    const meanings = [_]c.Meaning{ .text, .text };
    const or_children = [_]filter_ast.Filter{
        .{ .like = .{ .col_idx = 0, .kind = .general, .operand = "a_b", .negate = false, .fold = true } },
        .{ .like = .{ .col_idx = 0, .kind = .general, .operand = "gamma", .negate = false, .fold = true } },
    };
    const filters = [_]filter_ast.Filter{
        .{ .like = .{ .col_idx = 0, .kind = .general, .operand = "%alpha%", .negate = false, .fold = true } },
        .{ .like = .{ .col_idx = 0, .kind = .general, .operand = "alpha%", .negate = true, .fold = true } },
        .{ .like = .{ .col_idx = 1, .kind = .general, .operand = "alpha_%", .negate = false, .fold = true } },
        .{ .or_filter = .{ .children = &or_children } },
        .{ .like = .{ .col_idx = 0, .kind = .general, .operand = "gamma", .negate = false, .fold = true } },
    };

    var eval_arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer eval_arena.deinit();

    for (std.enums.values(Example)) |which| {
        const len: usize = if (which == .empty) 0 else 1100;
        const plain = try buildIlikePlain(a, &low_pool, high_pool, which, len);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();

        while (ways.next()) |way| {
            errdefer way.print();
            while (try way.next()) |tile| {
                try shapes.check(tile, null);
                _ = eval_arena.reset(.retain_capacity);
                const ea = eval_arena.allocator();
                for (filters, 0..) |flt, fi| {
                    const bflt = try bound_expr.bindFilter(ea, flt, &meanings);
                    const out_col = try eval_tile.evaluateFilter(ea, bflt, &reads, &meanings, tile);
                    try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                    for (0..tile.len) |lane| {
                        const row = way.row(lane) orelse continue;
                        try t.expectEqual(scalarIlikeHit(fi, plain, row), out_col.data.boolean[lane]);
                    }
                }
            }
        }
    }

    const required = [_]shapes.Path{
        .eval_tile_dict_subtree,
        .eval_tile_dict_single_code,
        .eval_tile_dict_sparse,
    };
    for (required) |p| {
        if (shapes.rowsBy(p) == 0) {
            std.debug.print("ILIKE SHAPES fast path never ran: {t}\n", .{p});
            return error.TestExpectedEqual;
        }
    }

    // Bind two SQL ILIKE/NOT ILIKE predicates end-to-end and run them across a `some_null` SHAPES sweep.
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "s_low", .meaning = .text, .nullable = true },
            .{ .name = "s_high", .meaning = .text, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: A, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };
    const sql_cases = [_]struct { sql: []const u8, pat: []const u8, negate: bool }{
        .{ .sql = "SELECT s_low FROM t WHERE s_low ILIKE '%AlPhA%'", .pat = "%alpha%", .negate = false },
        .{ .sql = "SELECT s_low FROM t WHERE s_low NOT ILIKE 'a%'", .pat = "a%", .negate = true },
    };
    const plain = try buildIlikePlain(a, &low_pool, high_pool, .some_null, 1100);
    for (sql_cases) |sc| {
        var diag: Diag = .{};
        var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sc.sql, .{});
        const filter_prog = for (bound.relations) |rel| {
            if (rel.does == .rows) if (rel.does.rows.filter) |fp| break fp;
        } else return error.TestUnexpectedResult;
        const eval = programs.evaluator();
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            while (try way.next()) |tile| {
                try shapes.check(tile, null);
                _ = eval_arena.reset(.retain_capacity);
                const scratch: c.Lease = .{ .allocator = eval_arena.allocator(), .bytes = 1 << 20 };
                const out_col = try eval.eval(filter_prog, tile, scratch);
                try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                for (0..tile.len) |lane| {
                    const row = way.row(lane) orelse continue;
                    const want = if (rows.value(plain.columns[0], row)) |v|
                        filter_ast.likeGlobFold(sc.pat, v.bytes) != sc.negate
                    else
                        false;
                    try t.expectEqual(want, out_col.data.boolean[lane]);
                }
            }
        }
    }
}

test "eval_shapes: DECIMAL + - * agree across all 78 SHAPES tiles and 4 null/empty distributions" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Reuse columns: 0=d9 (DEC 9,2 in .int), 1=bi (INT64 in .int), 2=d20 (DEC 20,3 in .wide),
    // and also bind col 0 as d18 (DEC 18,2 in .int) for cross-lane `.int + .int -> .wide` tests.
    const reads = [_]usize{ 0, 1, 2 };
    const m_narrow = [_]c.Meaning{
        .{ .decimal = .{ .precision = 9, .scale = 2 } },
        c.Meaning.int64,
        .{ .decimal = .{ .precision = 20, .scale = 3 } },
    };
    const m_cross = [_]c.Meaning{
        .{ .decimal = .{ .precision = 18, .scale = 2 } },
        c.Meaning.int64,
        .{ .decimal = .{ .precision = 20, .scale = 3 } },
    };

    var d9_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .dec, .dec = .{ .precision = 9, .scale = 2 } } };
    var d18_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .dec, .dec = .{ .precision = 18, .scale = 2 } } };
    var bi_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64, .int_type = .i64 } };
    var d20_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .FIXED_LEN_BYTE_ARRAY, .expr_type = .dec, .dec = .{ .precision = 20, .scale = 3 } } };
    var lit_dec: ast.Expr = .{ .literal = .{ .dec = .{ .unscaled = 125, .spec = .{ .precision = 3, .scale = 2 }, .f = 1.25 } } };

    const DecCase = struct { expr: ast.Expr, meaning: c.Meaning, read_m: []const c.Meaning };
    const cases = [_]DecCase{
        // 0: d9 + d9 -> DEC(10, 2) (.int)
        .{ .expr = .{ .binop = .{ .op = .add, .left = &d9_ref, .right = &d9_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 10, .scale = 2 } } }, .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .read_m = &m_narrow },
        // 1: d9 + 1.25 -> DEC(10, 2) (.int, hits lazy dict + const)
        .{ .expr = .{ .binop = .{ .op = .add, .left = &d9_ref, .right = &lit_dec, .result_type = .dec, .depth = 2, .dec = .{ .precision = 10, .scale = 2 } } }, .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .read_m = &m_narrow },
        // 2: d18 + bi -> DEC(22, 2) (cross-lane .int + .int -> .wide)
        .{ .expr = .{ .binop = .{ .op = .add, .left = &d18_ref, .right = &bi_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 22, .scale = 2 } } }, .meaning = .{ .decimal = .{ .precision = 22, .scale = 2 } }, .read_m = &m_cross },
        // 3: d18 - bi -> DEC(22, 2) (cross-lane non-commutative `-`)
        .{ .expr = .{ .binop = .{ .op = .sub, .left = &d18_ref, .right = &bi_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 22, .scale = 2 } } }, .meaning = .{ .decimal = .{ .precision = 22, .scale = 2 } }, .read_m = &m_cross },
        // 4: bi - d20 -> DEC(23, 3) (.int - .wide -> .wide)
        .{ .expr = .{ .binop = .{ .op = .sub, .left = &bi_ref, .right = &d20_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 23, .scale = 3 } } }, .meaning = .{ .decimal = .{ .precision = 23, .scale = 3 } }, .read_m = &m_narrow },
        // 5: d9 * d9 -> DEC(18, 4) (.int * .int -> .int)
        .{ .expr = .{ .binop = .{ .op = .mul, .left = &d9_ref, .right = &d9_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 18, .scale = 4 } } }, .meaning = .{ .decimal = .{ .precision = 18, .scale = 4 } }, .read_m = &m_narrow },
        // 6: d18 * bi -> DEC(37, 2) (cross-lane .int * .int -> .wide)
        .{ .expr = .{ .binop = .{ .op = .mul, .left = &d18_ref, .right = &bi_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 37, .scale = 2 } } }, .meaning = .{ .decimal = .{ .precision = 37, .scale = 2 } }, .read_m = &m_cross },
        // 7: d20 * d20 -> DEC(38, 6) (.wide * .wide -> .wide)
        .{ .expr = .{ .binop = .{ .op = .mul, .left = &d20_ref, .right = &d20_ref, .result_type = .dec, .depth = 2, .dec = .{ .precision = 38, .scale = 6 } } }, .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .read_m = &m_narrow },
    };

    var eval_arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer eval_arena.deinit();

    for (std.enums.values(Example)) |which| {
        const len: usize = if (which == .empty) 0 else 400;
        const full = try buildPlain(a, which, len);
        const plain: c.Tile = .{ .len = full.len, .columns = full.columns[0..3] };
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();

        while (ways.next()) |way| {
            errdefer way.print();
            while (try way.next()) |tile| {
                try shapes.check(tile, null);
                _ = eval_arena.reset(.retain_capacity);
                const ea = eval_arena.allocator();

                for (cases, 0..) |dc, ci| {
                    const bexpr = try bound_expr.fromAstExpr(ea, dc.expr, dc.read_m);
                    const out_col = try eval_arith.evaluateBound(ea, bexpr, dc.meaning, &reads, dc.read_m, tile);
                    try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                    try t.expectEqual(@as(?eval_tile.Failure, null), try eval_arith.firstBoundFailure(bexpr, &reads, dc.read_m, tile, ea));
                    for (0..tile.len) |lane| {
                        const row = way.row(lane) orelse continue;
                        const x = rows.value(plain.columns[0], row);
                        const y = rows.value(plain.columns[1], row);
                        const w = rows.value(plain.columns[2], row);
                        const want: ?rows.Value = switch (ci) {
                            0 => if (x) |v| .{ .int = v.int + v.int } else null,
                            1 => if (x) |v| .{ .int = v.int + 125 } else null,
                            2 => if (x != null and y != null) .{ .wide = @as(i128, x.?.int) + @as(i128, y.?.int) * 100 } else null,
                            3 => if (x != null and y != null) .{ .wide = @as(i128, x.?.int) - @as(i128, y.?.int) * 100 } else null,
                            4 => if (y != null and w != null) .{ .wide = @as(i128, y.?.int) * 1000 - w.?.wide } else null,
                            5 => if (x) |v| .{ .int = v.int * v.int } else null,
                            6 => if (x != null and y != null) .{ .wide = @as(i128, x.?.int) * @as(i128, y.?.int) } else null,
                            7 => if (w) |v| .{ .wide = v.wide * v.wide } else null,
                            else => unreachable,
                        };
                        try t.expect(sameValue(want, rows.value(out_col, lane)));
                    }
                }
            }
        }
    }
}

test "eval_shapes: BoundExpr CASE, COALESCE, LEAST/GREATEST, unary neg, booleans across all 78 SHAPES tiles" {
    const lp = @import("liteparser_c");
    const bind = @import("bind.zig");
    const Programs = @import("programs.zig").Programs;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "x", .meaning = c.Meaning.int32, .nullable = true },
            .{ .name = "y", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "w", .meaning = c.Meaning.int128, .nullable = true },
            .{ .name = "d", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: A, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };

    var programs: Programs = .{ .arena = a, .parse = parse };
    const bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc },
        \\SELECT
        \\  CASE WHEN x >= 10 THEN x + 1 WHEN x >= 5 THEN NULL ELSE 100 // y END AS c_multi,
        \\  CASE WHEN x IS NULL OR x < 100 THEN x ELSE 1 // 0 END AS c_unchosen,
        \\  COALESCE(x, 100 // y, 42) AS coal_div,
        \\  LEAST(d, 1.5, -2.5) AS least_d,
        \\  GREATEST(s, 'beta') AS greatest_s,
        \\  CASE WHEN b THEN x ELSE -x END AS neg_branch,
        \\  CASE WHEN x > 5 THEN TRUE ELSE b END AS bool_case,
        \\  COALESCE(w, x) AS coal_wide,
        \\  CASE WHEN x >= 0 THEN CAST(x AS BIGINT) ELSE 0 END AS cast_arm,
        \\  ABS(x - 10) AS abs_x,
        \\  ROUND(d, 1) AS round_d,
        \\  SIGN(d) AS sign_d,
        \\  SQRT(y) AS sqrt_y,
        \\  ATAN2(x, y) AS atan2_xy,
        \\  TRY_CAST(s AS INTEGER) AS try_s,
        \\  CAST(b AS VARCHAR) AS b_str,
        \\  CASE WHEN x >= 0 THEN strlen(s) ELSE 0 END AS legacy_arm,
        \\  LEAST(x, y, 10) AS least_i,
        \\  GREATEST(w, x) AS greatest_w,
        \\  COALESCE(s, 'fallback') AS coal_s,
        \\  CONCAT(s, '-', 'end') AS cat_lit,
        \\  CONCAT_WS(':', s, 'mid', 'end') AS cat_ws,
        \\  s || '-x' AS pipe_cat
        \\FROM t
    , .{});
    const proj = bound.relations[1].does.rows.project.?;
    const ev = programs.evaluator();

    var eval_arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer eval_arena.deinit();

    const cmp = @import("../../core/cmp.zig");
    for (std.enums.values(Example)) |which| {
        const len: usize = if (which == .empty) 0 else 400;
        const plain = try buildPlain(a, which, len);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();

        while (ways.next()) |way| {
            errdefer way.print();
            while (try way.next()) |tile| {
                try shapes.check(tile, null);
                _ = eval_arena.reset(.retain_capacity);
                const scratch: c.Lease = .{ .allocator = eval_arena.allocator(), .bytes = 1 << 20 };

                for (proj, 0..) |pid, pi| {
                    const out_col = try ev.eval(pid, tile, scratch);
                    try shapes.check(.{ .len = tile.len, .keep = tile.keep, .columns = &.{out_col} }, null);
                    try t.expectEqual(@as(?eval_tile.Failure, null), try programs.firstFailure(pid, tile, scratch));
                    for (0..tile.len) |lane| {
                        const row = way.row(lane) orelse continue;
                        const xv = rows.value(plain.columns[0], row);
                        const yv = rows.value(plain.columns[1], row);
                        const wv = rows.value(plain.columns[2], row);
                        const dv = rows.value(plain.columns[3], row);
                        const sv = rows.value(plain.columns[4], row);
                        const bv = rows.value(plain.columns[5], row);
                        const want: ?rows.Value = switch (pi) {
                            0 => if (xv != null and xv.?.int >= 10)
                                .{ .int = xv.?.int + 1 }
                            else if (xv != null and xv.?.int >= 5)
                                null
                            else if (yv) |y|
                                .{ .int = @divTrunc(@as(i64, 100), y.int) }
                            else
                                null,
                            1 => xv,
                            2 => if (xv) |x|
                                x
                            else if (yv) |y|
                                .{ .int = @divTrunc(@as(i64, 100), y.int) }
                            else
                                .{ .int = 42 },
                            3 => blk: {
                                var best: f64 = -2.5;
                                if (dv) |d| if (cmp.orderScalar(f64, d.double, best) == .lt) {
                                    best = d.double;
                                };
                                break :blk .{ .double = best };
                            },
                            4 => blk: {
                                var best: c.Text = "beta";
                                if (sv) |s| if (cmp.orderScalar(c.Text, s.bytes, best) == .gt) {
                                    best = s.bytes;
                                };
                                break :blk .{ .bytes = best };
                            },
                            5 => if (bv != null and bv.?.boolean)
                                xv
                            else if (xv) |x|
                                .{ .int = -x.int }
                            else
                                null,
                            6 => if (xv != null and xv.?.int > 5)
                                .{ .boolean = true }
                            else
                                bv,
                            7 => if (wv) |w|
                                w
                            else if (xv) |x|
                                .{ .wide = x.int }
                            else
                                null,
                            8 => if (xv) |x|
                                .{ .int = if (x.int >= 0) x.int else 0 }
                            else
                                .{ .int = 0 },
                            9 => if (xv) |x| .{ .int = @intCast(@abs(x.int - 10)) } else null,
                            10 => if (dv) |d| .{ .double = ast.roundDouble(d.double, 1) } else null,
                            11 => if (dv) |d| .{ .int = if (d.double > 0) 1 else if (d.double < 0) -1 else 0 } else null,
                            12 => if (yv) |y| .{ .double = @sqrt(@as(f64, @floatFromInt(y.int))) } else null,
                            13 => if (xv != null and yv != null)
                                .{ .double = (struct {
                                    extern "c" fn atan2(y: f64, x: f64) f64;
                                }).atan2(@as(f64, @floatFromInt(xv.?.int)), @as(f64, @floatFromInt(yv.?.int))) }
                            else
                                null,
                            14 => null, // `s` pool holds alphabetic strings -> TRY_CAST(s AS INTEGER) is NULL
                            15 => if (bv) |b| .{ .bytes = if (b.boolean) "true" else "false" } else null,
                            16 => if (xv != null and xv.?.int >= 0)
                                (if (sv) |s| .{ .int = @intCast(s.bytes.len) } else null)
                            else
                                .{ .int = 0 },
                            17 => blk: {
                                var best: i64 = 10;
                                if (xv) |x| if (x.int < best) {
                                    best = x.int;
                                };
                                if (yv) |y| if (y.int < best) {
                                    best = y.int;
                                };
                                break :blk .{ .int = best };
                            },
                            18 => blk: {
                                var best: ?i128 = null;
                                if (wv) |w| best = w.wide;
                                if (xv) |x| if (best == null or @as(i128, x.int) > best.?) {
                                    best = x.int;
                                };
                                break :blk if (best) |b| .{ .wide = b } else null;
                            },
                            19 => if (sv) |s| s else .{ .bytes = "fallback" },
                            20 => .{ .bytes = try std.fmt.allocPrint(
                                eval_arena.allocator(),
                                "{s}-end",
                                .{if (sv) |s| s.bytes else ""},
                            ) },
                            21 => .{ .bytes = if (sv) |s|
                                try std.fmt.allocPrint(eval_arena.allocator(), "{s}:mid:end", .{s.bytes})
                            else
                                "mid:end" },
                            22 => if (sv) |s|
                                .{ .bytes = try std.fmt.allocPrint(eval_arena.allocator(), "{s}-x", .{s.bytes}) }
                            else
                                null,
                            else => unreachable,
                        };
                        try t.expect(sameValue(want, rows.value(out_col, lane)));
                    }
                }
            }
        }
    }
}
