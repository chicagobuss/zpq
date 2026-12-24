const std = @import("std");
const ast = @import("ast.zig");
const syntax = @import("syntax.zig");
const agg = @import("agg.zig");
const schema = @import("../schema.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_parser = @import("../filter/parser.zig");
const Diag = @import("../diag.zig").Diag;
const ac = @import("parser.zig");
const parseSelect = ac.parseSelect;
const testing = std.testing;
const MAX_EXPR_DEPTH = ac.MAX_EXPR_DEPTH;
const bindSyntax = ac.bindSyntax;
const filter_eval_mod = @import("../filter/eval.zig");
const parseAggList = ac.parseAggList;
const parseExprOnly = ac.parseExprOnly;
const parseGroupBy = ac.parseGroupBy;
const parseGroupByOf = ac.parseGroupByOf;
const parseSelectSyntax = ac.parseSelectSyntax;
const test_fixtures = @import("../parquet/test_fixtures.zig");
const parseAggSyntax = ac.parseAggSyntax;
const unaryNode = ac.unaryNode;
const bindAggSyntax = ac.bindAggSyntax;
const resolveAggFunc = ac.resolveAggFunc;
const isBooleanAggName = ac.isBooleanAggName;
const isSqlAggName = ac.isSqlAggName;
const bindAggregate = ac.bindAggregate;

test "bool_or and bool_and are max and min, of a BOOLEAN only" {
    try testing.expectEqual(agg.AggFunc.max, resolveAggFunc("BOOL_OR").?);
    try testing.expectEqual(agg.AggFunc.min, resolveAggFunc("bool_and").?);
    try testing.expect(isBooleanAggName("Bool_And") and !isBooleanAggName("max"));
    try testing.expect(isSqlAggName("bool_or") and isSqlAggName("avg_state") and !isSqlAggName("count_distinct"));
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"i"}, &.{.INT32});
    const int_col = try parseExprOnly(a, "i", &file, null);
    try testing.expectError(error.TypeMismatch, bindAggregate(.max, int_col, null, null, "bool_or", null, false, true));
    _ = try bindAggregate(.max, int_col, null, null, "max", null, false, false);
    try testing.expectError(error.TypeMismatch, bindAggregate(.max, null, null, null, "bool_or", null, false, true));
}

pub fn fakeFile(arena: std.mem.Allocator, names: []const []const u8, types: []const schema.Type) !schema.FileMetaData {
    // Build a minimal FileMetaData with a flat schema: one root group +
    // one leaf per name. Enough for findColumnIndex / settledSchema.
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.append(arena, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = @intCast(names.len),
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    for (names, types) |n, t| {
        try elems.append(arena, .{
            .type = t,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = n,
            .num_children = 0,
            .scale = null,
            .precision = null,
            .field_id = null,
        });
    }
    return .{
        .version = 1,
        .schema = elems,
        .num_rows = 0,
        .row_groups = .empty,
        .created_by = null,
    };
}

test "parse: nesting past MAX_EXPR_DEPTH is rejected" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});

    // Parenthesis nesting trips the parser-recursion guard, before any AST node exists to measure.
    const n = MAX_EXPR_DEPTH + 1;
    const parens = try a.alloc(u8, n * 2 + 1);
    @memset(parens[0..n], '(');
    parens[n] = '1';
    @memset(parens[n + 1 ..], ')');
    try testing.expectError(error.ExpressionTooDeep, parseExprOnly(a, parens, &file, null));

    // A left-associative chain is parsed by a loop, not recursion, so only the tree-height check catches it.
    var chain: std.ArrayList(u8) = .empty;
    try chain.appendSlice(a, "1");
    for (0..n) |_| try chain.appendSlice(a, " + 1");
    try testing.expectError(error.ExpressionTooDeep, parseExprOnly(a, chain.items, &file, null));

    // A run of unary minus is self-recursive and hits the same guard.
    const minuses = try a.alloc(u8, n + 1);
    @memset(minuses[0..n], '-');
    minuses[n] = '1';
    try testing.expectError(error.ExpressionTooDeep, parseExprOnly(a, minuses, &file, null));

    // Just inside the cap still parses.
    const ok_parens = try a.alloc(u8, (MAX_EXPR_DEPTH - 1) * 2 + 1);
    @memset(ok_parens[0 .. MAX_EXPR_DEPTH - 1], '(');
    ok_parens[MAX_EXPR_DEPTH - 1] = '1';
    @memset(ok_parens[MAX_EXPR_DEPTH..], ')');
    _ = try parseExprOnly(a, ok_parens, &file, null);
}

test "parse: literal int" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    const e = try parseExprOnly(a, "42", &file, null);
    try testing.expectEqual(ast.Type.i64, e.typeOf());
    try testing.expectEqual(@as(i64, 42), e.literal.i64);
}

test "parse: literal float" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    // A literal with a decimal point is an exact DECIMAL, as SQL types it, with its double alongside.
    const e = try parseExprOnly(a, "3.14", &file, null);
    try testing.expectEqual(ast.Type.dec, e.typeOf());
    try testing.expectEqual(@as(i128, 314), e.literal.dec.unscaled);
    try testing.expectEqual(ast.Dec{ .precision = 3, .scale = 2 }, e.literal.dec.spec);
    try testing.expectEqual(@as(f64, 3.14), e.literal.dec.f);
}

test "parse: column ref resolves" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "y" }, &.{ .INT32, .DOUBLE });
    const ex = try parseExprOnly(a, "x", &file, null);
    try testing.expectEqual(ast.Type.i64, ex.typeOf()); // INT32 promoted
    try testing.expectEqual(@as(usize, 0), ex.col_ref.col_idx);
    const ey = try parseExprOnly(a, "y", &file, null);
    try testing.expectEqual(ast.Type.f64, ey.typeOf());
    try testing.expectEqual(@as(usize, 1), ey.col_ref.col_idx);
}

test "parse: precedence — mul before add" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "y", "z" }, &.{ .INT64, .INT64, .INT64 });
    const e = try parseExprOnly(a, "x + y * z", &file, null);
    // Should parse as `x + (y * z)`.
    try testing.expectEqual(ast.Op.add, e.binop.op);
    try testing.expectEqual(ast.Op.mul, e.binop.right.binop.op);
}

test "parse: parens override precedence" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "y", "z" }, &.{ .INT64, .INT64, .INT64 });
    const e = try parseExprOnly(a, "(x + y) * z", &file, null);
    try testing.expectEqual(ast.Op.mul, e.binop.op);
    try testing.expectEqual(ast.Op.add, e.binop.left.binop.op);
}

test "parse: select list with alias" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "y" }, &.{ .INT64, .INT64 });
    const items = try parseSelect(a, "x AS first, x + y AS sum", &file, null);
    try testing.expectEqual(@as(usize, 2), items.len);
    try testing.expectEqualStrings("first", items[0].alias.?);
    try testing.expectEqualStrings("sum", items[1].alias.?);
    try testing.expectEqual(ast.Op.add, items[1].expr.binop.op);
}

test "parse: type promotion in binop" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "i", "f" }, &.{ .INT64, .DOUBLE });
    const e = try parseExprOnly(a, "i + f", &file, null);
    try testing.expectEqual(ast.Type.f64, e.typeOf());
}

test "parse: unknown column errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.UnknownColumn, parseExprOnly(a, "y + 1", &file, null));
}

test "parse: string literal" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    const e = try parseExprOnly(a, "'hello'", &file, null);
    try testing.expectEqual(ast.Type.str, e.typeOf());
    try testing.expectEqualStrings("hello", e.literal.str);
}

test "parse: string column ref" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"name"}, &.{.BYTE_ARRAY});
    const e = try parseExprOnly(a, "name", &file, null);
    try testing.expectEqual(ast.Type.str, e.typeOf());
}

test "parse: || string concat" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "first", "last" }, &.{ .BYTE_ARRAY, .BYTE_ARRAY });
    const e = try parseExprOnly(a, "first || ' ' || last", &file, null);
    try testing.expectEqual(ast.Type.str, e.typeOf());
    try testing.expectEqual(ast.Op.concat, e.binop.op);
}

test "parse: type mismatch — string + number errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"name"}, &.{.BYTE_ARRAY});
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "name + 1", &file, null));
}

test "parse: `||` over numbers, DECIMAL ones included, is a type error" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"name"}, &.{.BYTE_ARRAY});
    // A decimal literal makes the operands DECIMAL; this reached `unreachable` in the DECIMAL result spec.
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "1.5 || 2", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "1 || 2.25", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "1 || 2", &file, null));
}

test "parse and evaluate: searched CASE takes the first TRUE WHEN and evaluates branches only where taken" {
    const expr_eval = @import("eval.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const file = try fakeFile(a, &.{ "a", "s" }, &.{ .INT64, .BYTE_ARRAY });
    const av = [_]i64{ 1, 3, 4, 5 };
    const sv = [_][]const u8{ "xa", "b", "c", "xd" };
    const batch: filter_eval_mod.Batch = .{ .cols = &.{ .{ .i64 = .{ .values = &av } }, .{ .string = .{ .values = &sv } } }, .num_rows = 4 };
    const lookup = [_]?usize{ 0, 1 };

    // The row a = 3 divides by zero in the second branch, which the first WHEN takes it from. `/` is a DOUBLE division
    // (10 / 1 and 10 / 2 are 10 and 5; DuckDB has no integer `/`), so the CASE is a DOUBLE.
    const num = try parseExprOnly(a, "CASE WHEN a = 3 THEN 0 WHEN a > 2 THEN 10 / (a - 3) ELSE -1 END", &file, null);
    const got = try expr_eval.evalExpr(a, &batch, &lookup, num);
    try testing.expectEqualSlices(f64, &.{ -1, 0, 10, 5 }, got.f64.values);
    try testing.expect(got.f64.def_levels == null);
    // Without ELSE a row no WHEN takes is NULL; a string literal joins a string column.
    const str = try parseExprOnly(a, "CASE WHEN s LIKE 'x%' AND (a < 2 OR a > 4) THEN s WHEN a = 3 THEN 'three' END", &file, null);
    const sg = try expr_eval.evalExpr(a, &batch, &lookup, str);
    try testing.expectEqualStrings("xa", sg.string.values[0]);
    try testing.expectEqualStrings("three", sg.string.values[1]);
    try testing.expectEqualSlices(u32, &.{ 1, 1, 0, 1 }, sg.string.def_levels.?);
    try testing.expect(str.mayBeNull());
    try testing.expect(!num.mayBeNull());
    // A DECIMAL and an integer branch meet in the DECIMAL holding both, the integer rescaled exactly; the same CASE
    // parsed twice is one bound expression.
    const mixed = try parseExprOnly(a, "CASE WHEN a > 3 THEN a * 1.5 ELSE 2 END", &file, null);
    try testing.expectEqual(ast.Type.dec, mixed.typeOf());
    const mg = try expr_eval.evalExpr(a, &batch, &lookup, mixed);
    try testing.expectEqualSlices(i128, &.{ 20, 20, 60, 75 }, mg.i128.values);
    try testing.expect(str.eql(try parseExprOnly(a, "case when s like 'x%' and (a < 2 or a > 4) then s when a = 3 then 'three' end", &file, null)));
    try testing.expect(!str.eql(mixed));

    try testing.expectError(error.UnsupportedCase, parseExprOnly(a, "CASE a WHEN 1 THEN 2 END", &file, null));
    try testing.expectError(error.UnsupportedCase, parseExprOnly(a, "CASE WHEN a > 1 THEN s ELSE 1 END", &file, null));
    try testing.expectError(error.UnsupportedCase, parseExprOnly(a, "CASE WHEN a > 1 THEN NULL END", &file, null));
}

test "parse: coalesce(col, default)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    const e = try parseExprOnly(a, "coalesce(x, 0)", &file, null);
    try testing.expectEqual(ast.Type.i64, e.typeOf());
    try testing.expectEqual(ast.Func.coalesce, e.call.func);
    try testing.expectEqual(@as(usize, 2), e.call.args.len);
}

test "parse: coalesce is case-insensitive" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    const e = try parseExprOnly(a, "COALESCE(x, 0)", &file, null);
    try testing.expectEqual(ast.Func.coalesce, e.call.func);
}

test "parse: coalesce promotes int+float arg types to f64" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "i", "f" }, &.{ .INT64, .DOUBLE });
    const e = try parseExprOnly(a, "coalesce(i, f)", &file, null);
    try testing.expectEqual(ast.Type.f64, e.typeOf());
}

test "parse: coalesce arity error" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.WrongArity, parseExprOnly(a, "coalesce(x)", &file, null));
}

test "parse: unknown function errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.UnknownFunction, parseExprOnly(a, "median(x)", &file, null));
}

test "parse: floor, ceil, sqrt, round, least and greatest type their results as DuckDB does" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "i", "f", "s" }, &.{ .INT64, .DOUBLE, .BYTE_ARRAY });
    // An integer floors and ceils to a DOUBLE, sqrt is a DOUBLE, round keeps the type, least takes the common one.
    for ([_]struct { src: []const u8, t: ast.Type }{
        .{ .src = "floor(i)", .t = .f64 },
        .{ .src = "ceiling(f)", .t = .f64 },
        .{ .src = "sqrt(i)", .t = .f64 },
        .{ .src = "round(f, 2)", .t = .f64 },
        .{ .src = "round(i)", .t = .i64 },
        .{ .src = "round(i, 3)", .t = .i64 },
        .{ .src = "least(i, 3)", .t = .i64 },
        .{ .src = "greatest(i, f)", .t = .f64 },
        .{ .src = "least(i, f, 2.5)", .t = .f64 },
        .{ .src = "least(s, s)", .t = .str },
    }) |c| {
        const e = try parseExprOnly(a, c.src, &file, null);
        try testing.expectEqual(c.t, e.typeOf());
    }
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "floor(s)", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "least(s, i)", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "round(i, -1)", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "round(f, i)", &file, null));
    try testing.expectError(error.WrongArity, parseExprOnly(a, "least(i)", &file, null));
    try testing.expectError(error.WrongArity, parseExprOnly(a, "sqrt(i, f)", &file, null));
}

test "parse: abs keeps its argument's type and refuses text and the wrong arity" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "y", "s" }, &.{ .INT64, .DOUBLE, .BYTE_ARRAY });
    const i = try parseExprOnly(a, "abs(x - 1)", &file, null);
    try testing.expectEqual(ast.Type.i64, i.typeOf());
    try testing.expectEqual(ast.Func.abs, i.call.func);
    try testing.expectEqual(ast.Type.f64, (try parseExprOnly(a, "ABS(y)", &file, null)).typeOf());
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "abs(s)", &file, null));
    try testing.expectError(error.WrongArity, parseExprOnly(a, "abs(x, y)", &file, null));
}

test "parse: incomplete trailing operator fails" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.UnexpectedEnd, parseExprOnly(a, "x +", &file, null));
}

test "parse: extra trailing token fails" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.TrailingTokens, parseExprOnly(a, "x 1", &file, null));
}

test "agg: count(*) with default alias" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    const items = try parseAggList(a, "count(*)", &file, null);
    try testing.expectEqual(@as(usize, 1), items.len);
    try testing.expectEqual(agg.AggFunc.count, items[0].func);
    try testing.expectEqualStrings("count", items[0].alias);
    try testing.expect(items[0].arg == null);
    try testing.expect(items[0].where == null);
}

test "agg: count(DISTINCT col) and count_distinct(col)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"uid"}, &.{.INT64});
    const items1 = try parseAggList(a, "count(DISTINCT uid) AS u", &file, null);
    try testing.expectEqual(@as(usize, 1), items1.len);
    try testing.expectEqual(agg.AggFunc.count_distinct, items1[0].func);
    try testing.expectEqualStrings("u", items1[0].alias);

    const items2 = try parseAggList(a, "count_distinct(uid)", &file, null);
    try testing.expectEqual(@as(usize, 1), items2.len);
    try testing.expectEqual(agg.AggFunc.count_distinct, items2[0].func);
    try testing.expectEqualStrings("count_distinct", items2[0].alias);
}

test "agg: sum with column ref + alias" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"cost"}, &.{.DOUBLE});
    const items = try parseAggList(a, "sum(cost) AS total", &file, null);
    try testing.expectEqual(@as(usize, 1), items.len);
    try testing.expectEqual(agg.AggFunc.sum, items[0].func);
    try testing.expectEqualStrings("total", items[0].alias);
    try testing.expectEqual(agg.ResultShape.f64, items[0].result);
}

test "agg: avg result shape is avg_f64 (split-output)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"cost"}, &.{.DOUBLE});
    const items = try parseAggList(a, "avg(cost) AS mean", &file, null);
    try testing.expectEqual(agg.ResultShape.avg_f64, items[0].result);
}

test "agg: FILTER (WHERE pred) attaches a predicate" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "service", "cost" }, &.{ .BYTE_ARRAY, .DOUBLE });
    const items = try parseAggList(a, "sum(cost) FILTER (WHERE service = ec2) AS ec2_cost", &file, null);
    try testing.expectEqual(@as(usize, 1), items.len);
    try testing.expect(items[0].where != null);
    try testing.expect(items[0].where.? == .string);
    try testing.expectEqualStrings("ec2_cost", items[0].alias);
}

test "agg: multiple FILTER aggs in one list" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "svc", "cost" }, &.{ .BYTE_ARRAY, .DOUBLE });
    const items = try parseAggList(
        a,
        "sum(cost) FILTER (WHERE svc = ec2) AS ec2, sum(cost) FILTER (WHERE svc = s3) AS s3, count(*) AS rows",
        &file,
        null,
    );
    try testing.expectEqual(@as(usize, 3), items.len);
    try testing.expectEqualStrings("ec2", items[0].alias);
    try testing.expectEqualStrings("s3", items[1].alias);
    try testing.expectEqualStrings("rows", items[2].alias);
    try testing.expect(items[0].where != null);
    try testing.expect(items[1].where != null);
    try testing.expect(items[2].where == null);
}

test "agg: star only valid in count" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    try testing.expectError(error.StarOnlyValidInCount, parseAggList(a, "sum(*)", &file, null));
}

test "agg: unknown agg function errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT64});
    try testing.expectError(error.UnknownAggFunc, parseAggList(a, "mode(x)", &file, null));
}

test "agg: case-insensitive keywords" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "service", "cost" }, &.{ .BYTE_ARRAY, .DOUBLE });
    const items = try parseAggList(a, "SUM(cost) filter (where service = ec2) as total", &file, null);
    try testing.expectEqual(@as(usize, 1), items.len);
    try testing.expectEqualStrings("total", items[0].alias);
    try testing.expect(items[0].where != null);
}

test "agg: double-quoted column identifier resolves like bare" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "service", "cost" }, &.{ .BYTE_ARRAY, .DOUBLE });
    // `"cost"` (SQL-standard quoting) must parse identically to bare `cost`.
    const items = try parseAggList(a, "sum(\"cost\") AS c, max(\"cost\") AS m", &file, null);
    try testing.expectEqual(@as(usize, 2), items.len);
    try testing.expectEqualStrings("c", items[0].alias);
    try testing.expectEqualStrings("m", items[1].alias);
}

test "group-by: bare column and AS alias" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "region", "kind" }, &.{ .INT32, .BYTE_ARRAY });
    const items = try parseGroupBy(a, "region, kind AS k", &file, null);
    try testing.expectEqual(@as(usize, 2), items.len);
    try testing.expectEqual(@as(?[]const u8, null), items[0].alias);
    try testing.expectEqualStrings("k", items[1].alias.?);
}

test "parse: a UINT64 column may stand alone but is refused as an operand" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "u", "w" }, &.{ .INT64, .INT32 });
    file.schema.items[1].logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    file.schema.items[2].converted_type = .UINT_32;

    const bare = try parseSelect(a, "u AS b", &file, null);
    try testing.expect(bare[0].expr.col_ref.unsigned_64);
    _ = try parseAggList(a, "sum(u) AS s, max(u) AS m", &file, null);
    _ = try parseExprOnly(a, "w + 1", &file, null); // UINT32 zero-extends into i64 exactly

    for ([_][]const u8{ "u + 1", "1 * u", "-u", "coalesce(u, 0)", "(u) - 2" }) |src| {
        try testing.expectError(error.Unsigned64Operand, parseExprOnly(a, src, &file, null));
    }
    try testing.expectError(error.Unsigned64Operand, parseAggList(a, "sum(u + 1) AS s", &file, null));
    try testing.expectError(error.Unsigned64Operand, parseGroupBy(a, "u * 2 AS k", &file, null));
}

test "parse: bare names bind top-level columns, dotted paths nested leaves" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try test_fixtures.sharedLeafNameMeta(a);

    const aggs = try parseAggList(
        a,
        "sum(key) AS s, sum(r.key) AS t, count(*) FILTER (WHERE key > 1005) AS n",
        &file,
        null,
    );
    try testing.expectEqual(@as(usize, 2), aggs[0].arg.?.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 0), aggs[1].arg.?.col_ref.col_idx);

    const sel = try parseSelect(a, "key + r.key AS both, \"r.name\" AS n", &file, null);
    try testing.expectEqual(@as(usize, 2), sel[0].expr.binop.left.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 0), sel[0].expr.binop.right.col_ref.col_idx);
    try testing.expectEqual(ast.Type.str, sel[1].expr.typeOf());

    const keys = try parseGroupBy(a, "key, r.key", &file, null);
    try testing.expectEqual(@as(usize, 2), keys[0].expr.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 0), keys[1].expr.col_ref.col_idx);

    try testing.expectError(error.AmbiguousColumn, parseExprOnly(a, "x", &file, null));
    var diag: Diag = .{};
    try testing.expectError(error.AmbiguousColumn, parseAggList(a, "sum(x) AS s", &file, &diag));
    try testing.expectEqualStrings("x", diag.column.get());
    try testing.expect(diag.detail.ambiguous_column.parser == .expression);
    // A per-aggregate FILTER is the filter parser's.
    try testing.expectError(error.AmbiguousColumn, parseAggList(a, "count(*) FILTER (WHERE x = 1) AS n", &file, &diag));
    try testing.expect(diag.detail.ambiguous_column.parser == .filter);
    try testing.expectEqual(@as(usize, 5), (try parseExprOnly(a, "b.x", &file, null)).col_ref.col_idx);
    // A dot that does not continue an identifier is still an error, not part of the name.
    try testing.expectError(error.UnexpectedChar, parseExprOnly(a, "key.", &file, null));
}

test "parse: a quoted path binds the nested leaf a top-level column's dotted name hides" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try test_fixtures.sharedLeafNameMeta(a);
    file.schema.items[4].name = "r.key"; // the top-level `key` becomes `r.key`, beside the group r's field key

    try testing.expectEqual(@as(usize, 2), (try parseExprOnly(a, "r.key", &file, null)).col_ref.col_idx);
    try testing.expectEqual(@as(usize, 2), (try parseExprOnly(a, "\"r.key\"", &file, null)).col_ref.col_idx);
    try testing.expectEqual(@as(usize, 0), (try parseExprOnly(a, "\"r\".\"key\"", &file, null)).col_ref.col_idx);
    const sel = try parseSelect(a, "\"r\".\"key\" + \"r.key\" AS s, \"r\".\"name\"", &file, null);
    try testing.expectEqual(@as(usize, 0), sel[0].expr.binop.left.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 2), sel[0].expr.binop.right.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 1), sel[1].expr.col_ref.col_idx);
    const keys = try parseGroupBy(a, "\"r\".\"key\", \"r.key\"", &file, null);
    try testing.expectEqual(@as(usize, 0), keys[0].expr.col_ref.col_idx);
    try testing.expectEqual(@as(usize, 2), keys[1].expr.col_ref.col_idx);
    try testing.expectError(error.UnknownColumn, parseExprOnly(a, "\"r\".\"nope\"", &file, null));
    try testing.expectError(error.UnterminatedString, parseExprOnly(a, "\"r\".\"key", &file, null));
}

test "parse: DECIMAL columns are exact, typed as DuckDB and Trino type their arithmetic" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "p", "d", "i", "b", "f" }, &.{ .INT64, .INT64, .INT32, .INT64, .DOUBLE });
    file.schema.items[1].logical_type = .{ .DECIMAL = .{ .precision = 15, .scale = 2 } };
    file.schema.items[2].logical_type = .{ .DECIMAL = .{ .precision = 15, .scale = 2 } };
    const Case = struct { src: []const u8, t: ast.Type, dec: ?ast.Dec = null };
    const cases = [_]Case{
        .{ .src = "p", .t = .dec, .dec = .{ .precision = 15, .scale = 2 } },
        .{ .src = "p * d", .t = .dec, .dec = .{ .precision = 30, .scale = 4 } },
        .{ .src = "1 - d", .t = .dec, .dec = .{ .precision = 16, .scale = 2 } },
        .{ .src = "p * (1 - d) * (1 + d)", .t = .dec, .dec = .{ .precision = 38, .scale = 6 } },
        .{ .src = "p + i", .t = .dec, .dec = .{ .precision = 16, .scale = 2 } },
        .{ .src = "p + b", .t = .dec, .dec = .{ .precision = 22, .scale = 2 } },
        .{ .src = "p * b", .t = .dec, .dec = .{ .precision = 34, .scale = 2 } },
        .{ .src = "p * 0.5", .t = .dec, .dec = .{ .precision = 17, .scale = 3 } },
        .{ .src = "-p", .t = .dec, .dec = .{ .precision = 15, .scale = 2 } },
        .{ .src = "coalesce(p, i)", .t = .dec, .dec = .{ .precision = 15, .scale = 2 } },
        .{ .src = "i * 1.5", .t = .dec, .dec = .{ .precision = 12, .scale = 1 } },
        // Division and DOUBLE operands leave exact arithmetic; integers alone stay integers.
        .{ .src = "p / d", .t = .f64 },
        .{ .src = "i / 1.0", .t = .f64 },
        .{ .src = "p + f", .t = .f64 },
        .{ .src = "i + b", .t = .i64 },
    };
    for (cases) |c| {
        const e = try parseExprOnly(a, c.src, &file, null);
        testing.expectEqual(c.t, e.typeOf()) catch |err| {
            std.debug.print("{s}: {s}\n", .{ c.src, @tagName(e.typeOf()) });
            return err;
        };
        if (c.dec) |want| try testing.expectEqual(want, e.decSpec().?);
    }
}

test "parse: DECIMAL limits — declared types, literal width, product scale" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "neg", "wide", "s30" }, &.{ .INT64, .FIXED_LEN_BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY });
    // Parquet allows no negative scale and no precision past 38: such a column is refused, not approximated.
    file.schema.items[1].logical_type = .{ .DECIMAL = .{ .precision = 10, .scale = -2 } };
    file.schema.items[2].logical_type = .{ .DECIMAL = .{ .precision = 39, .scale = 0 } };
    file.schema.items[3].logical_type = .{ .DECIMAL = .{ .precision = 38, .scale = 30 } };
    try testing.expectError(error.InvalidDecimalType, parseExprOnly(a, "neg", &file, null));
    try testing.expectError(error.InvalidDecimalType, parseExprOnly(a, "wide + 1", &file, null));
    // Scales add under `*`: 30 + 30 has no DECIMAL.
    try testing.expectError(error.DecimalScaleTooLarge, parseExprOnly(a, "s30 * s30", &file, null));
    _ = try parseExprOnly(a, "s30 * 1.25", &file, null);
    // 38 digits is still exact; a 39th makes the literal DOUBLE, as in DuckDB.
    const d38 = try parseExprOnly(a, "1234567890123456789012345678.9012345678", &file, null);
    try testing.expectEqual(ast.Dec{ .precision = 38, .scale = 10 }, d38.literal.dec.spec);
    const d39 = try parseExprOnly(a, "1234567890123456789012345678.90123456789", &file, null);
    try testing.expectEqual(ast.Type.f64, d39.typeOf());
    const lit = try parseExprOnly(a, "-0.05", &file, null);
    try testing.expectEqual(@as(i128, -5), lit.literal.dec.unscaled);
    try testing.expectEqual(ast.Dec{ .precision = 3, .scale = 2 }, lit.literal.dec.spec);
}

/// Fuzz target: arbitrary text as select, aggregate, group-by, a lone expression and a filter, against a schema of
/// every lane: each parses or fails with an error.
fn fuzzParsers(_: void, smith: *std.testing.Smith) anyerror!void {
    var buf: [1024]u8 = undefined;
    const text = buf[0..smith.slice(&buf)];
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const file = try fakeFile(
        a,
        &.{ "a", "b", "c", "s", "f", "fl", "u" },
        &.{ .INT32, .INT64, .DOUBLE, .BYTE_ARRAY, .BOOLEAN, .FLOAT, .FIXED_LEN_BYTE_ARRAY },
    );
    _ = parseSelect(a, text, &file, null) catch {};
    _ = parseAggList(a, text, &file, null) catch {};
    _ = parseGroupBy(a, text, &file, null) catch {};
    _ = parseExprOnly(a, text, &file, null) catch {};
    _ = filter_parser.parse(a, text, &file, null) catch {};
}

test "fuzz: select, aggregate, group-by and filter text parse or fail with an error, never panic" {
    try std.testing.fuzz({}, fuzzParsers, .{ .corpus = &.{
        "a + 1 AS x, s || 'z' AS t",
        "count(*) AS n, sum(b * 2) AS s, avg(c) FILTER (WHERE a > 3) AS v",
        "a, s AS k",
        "a > 5 AND s = 'x' OR c BETWEEN 1.5 AND 2 AND NOT f = true",
        "a IN (1, 2, 3) AND s NOT IN ('p', 'q') AND s LIKE 'ab%' AND b IS NOT NULL",
        "coalesce(a, 0) * -(b - 3) / 2",
    } });
}

test "`%` and `//` in an expression are the remainder and the integer division, at the level of `*` and `/`" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"id"}, &.{.INT64});
    const rem = try parseExprOnly(a, "id % 2", &file, null);
    try testing.expectEqual(ast.Op.mod, rem.binop.op);
    const sel = try parseSelect(a, "id, id%2 AS m, id // 2 AS q", &file, null);
    try testing.expectEqual(ast.Op.mod, sel[1].expr.binop.op);
    try testing.expectEqual(ast.Op.intdiv, sel[2].expr.binop.op);
    // Left to right at one level: (id * 3) % 2, then the integer division of that.
    const chain = try parseExprOnly(a, "id * 3 % 2 // 5", &file, null);
    try testing.expectEqual(ast.Op.intdiv, chain.binop.op);
    try testing.expectEqual(ast.Op.mod, chain.binop.left.binop.op);
    // `/` is a DOUBLE division even between integers; `%` and `//` of integers stay integers.
    try testing.expectEqual(ast.Type.f64, (try parseExprOnly(a, "id / 2", &file, null)).typeOf());
    try testing.expectEqual(ast.Type.i64, rem.typeOf());
    try testing.expectEqual(ast.Type.i64, chain.typeOf());
    try testing.expectEqual(ast.Type.f64, (try parseExprOnly(a, "id // 2.5", &file, null)).typeOf());
    // In a string literal it is a character.
    _ = try parseExprOnly(a, "coalesce('a%', 'b')", &file, null);
}

test "regression: a STRUCT named where a value is wanted is refused, naming a leaf to select instead" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try test_fixtures.sharedLeafNameMeta(a);
    var diag: Diag = .{};
    try testing.expectError(error.NestedColumnSelected, parseExprOnly(a, "r", &file, &diag));
    try testing.expectEqualStrings("r", diag.column.get());
    try testing.expectEqualStrings("r.key", diag.detail.nested_selected.example.get());
    try testing.expect(!diag.detail.nested_selected.repeated);
    try testing.expectError(error.NestedColumnSelected, parseSelect(a, "key, r AS q", &file, null));
    // Its leaves, and a name that matches nothing, keep their answers.
    try testing.expectEqual(@as(usize, 0), (try parseExprOnly(a, "r.key", &file, null)).col_ref.col_idx);
    try testing.expectError(error.UnknownColumn, parseExprOnly(a, "nope", &file, null));
}

test "regression: a doubled quote in a quoted alias is one quote of the output name" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"id"}, &.{.INT64});
    const sel = try parseSelect(a, "id AS \"a\"\"b\", id AS \"plain\", id AS bare, id AS \"\"\"\"", &file, null);
    try testing.expectEqualStrings("a\"b", sel[0].alias.?);
    try testing.expectEqualStrings("plain", sel[1].alias.?);
    try testing.expectEqualStrings("bare", sel[2].alias.?);
    try testing.expectEqualStrings("\"", sel[3].alias.?);
    const aggs = try parseAggList(a, "count(*) AS \"c\"\"d\"", &file, null);
    try testing.expectEqualStrings("c\"d", aggs[0].alias);
    const keys = try parseGroupBy(a, "id AS \"k\"\"k\"", &file, null);
    try testing.expectEqualStrings("k\"k", keys[0].alias.?);
}

test "regression: GROUP BY binds an alias by its exact text, not one that differs by surrounding spaces" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"id"}, &.{.INT64});
    const spaced = [_]ast.SelectColumn{.{ .expr = "id + 1", .alias = " x ", .role = .key }};
    try testing.expectError(error.UnknownColumn, parseGroupByOf(a, "x", &file, null, &spaced));
    const exact = [_]ast.SelectColumn{.{ .expr = "id + 1", .alias = "x", .role = .key }};
    const keys = try parseGroupByOf(a, "x", &file, null, &exact);
    try testing.expect(keys[0].expr == .binop);
}

test "parse: date/time functions bind DuckDB's argument types and carry their unit" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "i", "b", "tms", "s" }, &.{ .INT32, .INT64, .INT64, .BYTE_ARRAY });
    file.schema.items[3].logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } };

    const d = try parseExprOnly(a, "make_date(i)", &file, null);
    try testing.expectEqual(ast.Temporal.date, d.temporal().?);
    const m = try parseExprOnly(a, "date_part('minute', epoch_ms(b * 1000))", &file, null);
    try testing.expectEqual(ast.DatePart.minute, m.call.part.?);
    try testing.expectEqual(@as(?ast.Temporal, null), m.temporal());
    try testing.expectEqual(ast.Temporal.ts_us, m.call.args[1].temporal().?);
    // A TIMESTAMP column carries its own unit; a plural part names the same part.
    const t = try parseExprOnly(a, "DATE_TRUNC('Hours', tms)", &file, null);
    try testing.expectEqual(ast.DatePart.hour, t.call.part.?);
    try testing.expectEqual(ast.Temporal.ts_ms, t.call.args[1].temporal().?);
    try testing.expect(!t.eql(try parseExprOnly(a, "date_trunc('minute', tms)", &file, null)));

    _ = try parseExprOnly(a, "make_date(coalesce(-i * 2 + 1, 0))", &file, null);
    for ([_][]const u8{
        "make_date(b)",                      "make_date(2147483648)", "make_date(make_date(i))", "make_date(i + b)",
        "make_date(date_part('year', tms))", "epoch(b)",              "date_trunc('minute', b)", "date_part(s, tms)",
    }) |src|
        try testing.expectError(error.TypeMismatch, parseExprOnly(a, src, &file, null));
    // `epoch_ms` of a time counts milliseconds, a BIGINT; of an integer it makes the TIMESTAMP.
    const counted = try parseExprOnly(a, "epoch_ms(tms)", &file, null);
    try testing.expectEqual(ast.Func.to_epoch_ms, counted.call.func);
    try testing.expectEqual(ast.Type.i64, counted.typeOf());
    try testing.expect(counted.temporal() == null);
    try testing.expectEqual(ast.Func.epoch_ms, (try parseExprOnly(a, "epoch_ms(b)", &file, null)).call.func);
    try testing.expectEqual(ast.Type.f64, (try parseExprOnly(a, "epoch(tms)", &file, null)).typeOf());
    try testing.expectEqual(ast.Func.epoch, (try parseExprOnly(a, "date_part('epoch', tms)", &file, null)).call.func);
    try testing.expectError(error.UnsupportedDatePart, parseExprOnly(a, "date_trunc('dow', tms)", &file, null));
    try testing.expectError(error.UnsupportedDatePart, parseExprOnly(a, "date_part('fortnight', tms)", &file, null));
    try testing.expectError(error.WrongArity, parseExprOnly(a, "date_part('minute')", &file, null));
}

test "parse: a TIME stays a TIME through CASE, coalesce, least and greatest, in microseconds where units meet" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "ms", "us", "ns", "d", "n" }, &.{ .INT32, .INT64, .INT64, .INT32, .INT64 });
    file.schema.items[1].logical_type = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .MILLIS = .{} } } };
    file.schema.items[2].logical_type = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };
    file.schema.items[3].logical_type = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .NANOS = .{} } } };
    file.schema.items[4].logical_type = .{ .DATE = .{} };
    for ([_]struct { src: []const u8, t: ast.Temporal }{
        .{ .src = "coalesce(ms, ms)", .t = .time_ms },
        .{ .src = "coalesce(ms, us)", .t = .time_us },
        .{ .src = "least(us, ms, us)", .t = .time_us },
        .{ .src = "greatest(ns, ns)", .t = .time_ns },
        .{ .src = "CASE WHEN n > 0 THEN us ELSE ms END", .t = .time_us },
        .{ .src = "CASE WHEN n > 0 THEN ms END", .t = .time_ms },
        .{ .src = "least(d, d)", .t = .date },
    }) |c| {
        const e = try parseExprOnly(a, c.src, &file, null);
        try testing.expectEqual(c.t, e.temporal().?);
        const elem = e.temporalElement().?;
        try testing.expectEqual(c.t == .time_ms or c.t == .date, elem.type == .INT32);
        try testing.expect(if (c.t == .date) elem.logical_type.? == .DATE else elem.logical_type.? == .TIME);
    }
    // Untyped NULL literals drop out when choosing a TIME unit in least/greatest/coalesce.
    var s_ms: syntax.Expr = .{ .column = "ms" };
    var s_us: syntax.Expr = .{ .column = "us" };
    var s_ns: syntax.Expr = .{ .column = "ns" };
    var s_null: syntax.Expr = .null_;
    for ([_]struct { expr: syntax.Expr, t: ast.Temporal }{
        .{ .expr = .{ .call = .{ .name = "least", .args = &.{ &s_ms, &s_null } } }, .t = .time_ms },
        .{ .expr = .{ .call = .{ .name = "greatest", .args = &.{ &s_null, &s_ns } } }, .t = .time_ns },
        .{ .expr = .{ .call = .{ .name = "least", .args = &.{ &s_null, &s_ms, &s_null, &s_us } } }, .t = .time_us },
        .{ .expr = .{ .call = .{ .name = "coalesce", .args = &.{ &s_null, &s_ms, &s_us } } }, .t = .time_us },
    }) |c| {
        const e = try bindSyntax(a, c.expr, &file, null);
        try testing.expectEqual(c.t, e.temporal().?);
    }
    // DuckDB's TIME_NS meets neither of the others, and no TIME is a number or a moment.
    for ([_][]const u8{
        "coalesce(us, ns)", "least(ms, ns)",    "CASE WHEN n > 0 THEN ns ELSE us END", "coalesce(us, n)", "least(n, us)",
        "coalesce(us, d)",  "least(d, us)",     "CASE WHEN n > 0 THEN us ELSE d END",  "us - ms",         "us + 1",
        "-us",              "abs(us)",          "us % 2",                              "hour(us)",        "epoch(us)",
        "epoch_ms(us)",     "CAST(us AS DATE)",
    }) |src|
        if (parseExprOnly(a, src, &file, null)) |_| return error.TestUnexpectedResult else |_| {};
}

test "parse: a BLOB stays BLOB through expressions; CAST to VARCHAR and decode give text" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "y", "s", "n" }, &.{ .BYTE_ARRAY, .BYTE_ARRAY, .INT64 });
    file.schema.items[2].logical_type = .{ .STRING = .{} };
    for ([_][]const u8{
        "coalesce(y, y)",
        "coalesce(y, '')",
        "coalesce(y, s)",
        "CASE WHEN n > 0 THEN y ELSE s END",
        "CASE WHEN n > 0 THEN y ELSE '' END",
        "least(y, y)",
        "greatest(y, s)",
        "upper(y)",
        "y || 'x'",
    }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expectEqual(ast.BytesKind.blob, e.bytesKind());
        const elem = e.bytesElement().?;
        try testing.expectEqual(schema.Type.BYTE_ARRAY, elem.type.?);
        try testing.expect(elem.logical_type == null and elem.converted_type == null);
    }
    for ([_][]const u8{
        "decode(y)",
        "decode(upper(y))",
        "upper(s)",
        "least(s, s)",
    }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expectEqual(ast.BytesKind.text, e.bytesKind());
        try testing.expect(e.bytesElement() == null);
    }
    var s_null: syntax.Expr = .null_;
    var s_y: syntax.Expr = .{ .column = "y" };
    const cast_y = try bindSyntax(a, .{ .call = .{ .name = "cast$varchar", .args = &.{&s_y} } }, &file, null);
    try testing.expectEqual(ast.BytesKind.text, cast_y.bytesKind());
    try testing.expect(cast_y.bytesElement() == null);
    const dec_null = try bindSyntax(a, .{ .call = .{ .name = "decode", .args = &.{&s_null} } }, &file, null);
    try testing.expectEqual(ast.BytesKind.text, dec_null.bytesKind());
    const least_blob_null = try bindSyntax(a, .{ .call = .{ .name = "least", .args = &.{ &s_y, &s_null } } }, &file, null);
    try testing.expectEqual(ast.BytesKind.blob, least_blob_null.bytesKind());
    for ([_][]const u8{ "decode(s)", "decode(n)", "decode(y, y)" }) |src|
        if (parseExprOnly(a, src, &file, null)) |_| return error.TestUnexpectedResult else |_| {};
}

test "parse: UUID and FLBA stay typed; FLOAT16, DECIMAL and INTERVAL never become fixed" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "u", "u2", "f4", "f4b", "f8", "y", "s", "h16", "dec", "iv", "n" }, &.{
        .FIXED_LEN_BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY,
        .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY,           .BYTE_ARRAY,           .FIXED_LEN_BYTE_ARRAY,
        .FIXED_LEN_BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT64,
    });
    file.schema.items[1].type_length = 16;
    file.schema.items[1].logical_type = .{ .UUID = .{} };
    file.schema.items[2].type_length = 16;
    file.schema.items[2].logical_type = .{ .UUID = .{} };
    file.schema.items[3].type_length = 4;
    file.schema.items[4].type_length = 4;
    file.schema.items[5].type_length = 8;
    file.schema.items[7].logical_type = .{ .STRING = .{} };
    file.schema.items[8].type_length = 2;
    file.schema.items[8].logical_type = .{ .FLOAT16 = .{} };
    file.schema.items[9].type_length = 16;
    file.schema.items[9].logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 2 } };
    file.schema.items[9].precision = 18;
    file.schema.items[9].scale = 2;
    file.schema.items[10].type_length = 12;
    file.schema.items[10].converted_type = .INTERVAL;

    // UUID stays UUID in choose functions.
    for ([_][]const u8{ "coalesce(u, u2)", "least(u, u2)", "greatest(u, u2)", "CASE WHEN n > 0 THEN u ELSE u2 END", "CASE WHEN n > 0 THEN u END" }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expectEqual(ast.BytesKind.uuid, e.bytesKind());
        const elem = e.bytesElement().?;
        try testing.expectEqual(schema.Type.FIXED_LEN_BYTE_ARRAY, elem.type.?);
        try testing.expectEqual(@as(?i32, 16), elem.type_length);
        try testing.expect(elem.logical_type.? == .UUID);
    }
    // Same-length FLBA(4) stays FLBA(4); mismatched FLBA or FLBA+BLOB/VARCHAR/text-fn becomes BLOB.
    for ([_][]const u8{ "coalesce(f4, f4b)", "least(f4, f4b)", "CASE WHEN n > 0 THEN f4 ELSE f4b END" }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expectEqual(ast.BytesKind.fixed, e.bytesKind());
        try testing.expectEqual(@as(?i32, 4), e.fixedLen());
        const elem = e.bytesElement().?;
        try testing.expectEqual(schema.Type.FIXED_LEN_BYTE_ARRAY, elem.type.?);
        try testing.expectEqual(@as(?i32, 4), elem.type_length);
        try testing.expect(elem.logical_type == null and elem.converted_type == null);
    }
    for ([_][]const u8{ "coalesce(f4, f8)", "coalesce(f4, y)", "coalesce(f4, s)", "coalesce(f4, '')", "upper(f4)", "f4 || 'x'" }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expectEqual(ast.BytesKind.blob, e.bytesKind());
        try testing.expectEqual(@as(?i32, null), e.fixedLen());
    }
    // CAST(u AS VARCHAR), CAST(f4 AS VARCHAR), decode(f4) give text.
    var s_u: syntax.Expr = .{ .column = "u" };
    var s_f4: syntax.Expr = .{ .column = "f4" };
    const cast_u = try bindSyntax(a, .{ .call = .{ .name = "cast$varchar", .args = &.{&s_u} } }, &file, null);
    try testing.expectEqual(ast.BytesKind.text, cast_u.bytesKind());
    const cast_f4 = try bindSyntax(a, .{ .call = .{ .name = "cast$varchar", .args = &.{&s_f4} } }, &file, null);
    try testing.expectEqual(ast.BytesKind.text, cast_f4.bytesKind());
    const dec_f4 = try parseExprOnly(a, "decode(f4)", &file, null);
    try testing.expectEqual(ast.BytesKind.text, dec_f4.bytesKind());
    // FLOAT16, DECIMAL-FLBA and INTERVAL must never become `.fixed`.
    const eh = try parseExprOnly(a, "h16", &file, null);
    try testing.expectEqual(ast.Type.f64, eh.typeOf());
    try testing.expectEqual(ast.BytesKind.text, eh.bytesKind());
    const ed = try parseExprOnly(a, "dec", &file, null);
    try testing.expectEqual(ast.Type.dec, ed.typeOf());
    try testing.expectEqual(ast.BytesKind.text, ed.bytesKind());
    const eiv = try parseExprOnly(a, "iv", &file, null);
    try testing.expectEqual(ast.BytesKind.interval, eiv.bytesKind());
    try testing.expect(eiv.isInterval());
    // INTERVAL refuses expressions, casts, text functions, and non-count aggregates.
    var s_iv: syntax.Expr = .{ .column = "iv" };
    var s_null: syntax.Expr = .null_;
    try testing.expectError(error.TypeMismatch, bindSyntax(a, .{ .call = .{ .name = "cast$varchar", .args = &.{&s_iv} } }, &file, null));
    try testing.expectError(error.TypeMismatch, bindSyntax(a, .{ .call = .{ .name = "coalesce", .args = &.{ &s_iv, &s_null } } }, &file, null));
    for ([_][]const u8{ "coalesce(iv, iv)", "least(iv, iv)", "greatest(iv, iv)", "upper(iv)", "decode(iv)", "iv || 'x'", "CASE WHEN n > 0 THEN iv ELSE iv END" }) |src|
        if (parseExprOnly(a, src, &file, null)) |_| return error.TestUnexpectedResult else |_| {};
    // UUID refuses text functions, ||, decode, and mixing with VARCHAR/BLOB/FLBA.
    for ([_][]const u8{ "upper(u)", "lower(u)", "length(u)", "strlen(u)", "u || 'x'", "decode(u)", "coalesce(u, s)", "coalesce(u, y)", "coalesce(u, f4)", "coalesce(u, 'a')", "least(u, s)", "CASE WHEN n > 0 THEN u ELSE s END" }) |src|
        if (parseExprOnly(a, src, &file, null)) |_| return error.TestUnexpectedResult else |_| {};
}

test "parse: a DATE or TIMESTAMP constant is a value of its type; time arithmetic names what it refuses" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try fakeFile(a, &.{ "d", "ts", "n" }, &.{ .INT32, .INT64, .INT32 });
    file.schema.items[1].logical_type = .{ .DATE = .{} };
    file.schema.items[2].logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };

    // `DATE '..'` and `TIMESTAMP '..'` reach the binder as these casts of a text constant.
    const day: syntax.Expr = .{ .string = "2024-01-01" };
    const d = try bindSyntax(a, .{ .call = .{ .name = "cast$date", .args = &.{&day} } }, &file, null);
    try testing.expectEqual(ast.Temporal.date, d.temporal().?);
    try testing.expectEqual(@as(i64, 19723), d.call.args[0].literal.i64);
    const stamp: syntax.Expr = .{ .string = "2024-01-01 06:30:00.25" };
    const t = try bindSyntax(a, .{ .call = .{ .name = "try_cast$timestamp", .args = &.{&stamp} } }, &file, null);
    try testing.expectEqual(ast.Temporal.ts_us, t.temporal().?);
    try testing.expectEqual(@as(i64, 1704090600250000), t.call.args[0].literal.i64);

    // DATE - DATE is the BIGINT number of days; a DATE plus or minus an integer keeps its day count.
    for ([_][]const u8{ "d - d", "d - make_date(19723)", "d + 1", "1 + d", "d - n", "abs(d - d)", "abs(d - d) + 1" }) |src| {
        const e = try parseExprOnly(a, src, &file, null);
        try testing.expect(e.temporal() == null);
    }
    const refused = [_]struct { src: []const u8, what: []const u8 }{
        .{ .src = "d - ts", .what = "DATE - TIMESTAMP" },
        .{ .src = "ts - ts", .what = "TIMESTAMP - TIMESTAMP" },
        .{ .src = "ts + 1", .what = "TIMESTAMP + INTEGER" },
        .{ .src = "d * 2", .what = "DATE * INTEGER" },
        .{ .src = "d + d", .what = "DATE + DATE" },
        .{ .src = "1 - d", .what = "INTEGER - DATE" },
        .{ .src = "-d", .what = "-DATE" },
        .{ .src = "date_diff('day', '2024-01-01', d)", .what = "date_diff('day', '2024-01-01', DATE)" },
        .{ .src = "strlen(n)", .what = "strlen(INTEGER)" },
    };
    for (refused) |r| {
        var diag: Diag = .{};
        try testing.expectError(error.TypeMismatch, parseExprOnly(a, r.src, &file, &diag));
        try testing.expectEqualStrings(r.what, diag.detail.type_mismatch.what.get());
    }
    // A text that is no date: CAST refuses it, TRY_CAST is a DATE that is NULL in every row.
    const bad: syntax.Expr = .{ .string = "2024-13-01" };
    var diag: Diag = .{};
    try testing.expectError(error.TypeMismatch, bindSyntax(a, .{ .call = .{ .name = "cast$date", .args = &.{&bad} } }, &file, &diag));
    try testing.expectEqualStrings("CAST('2024-13-01' AS DATE)", diag.detail.type_mismatch.what.get());
    const null_date = try bindSyntax(a, .{ .call = .{ .name = "try_cast$date", .args = &.{&bad} } }, &file, null);
    try testing.expectEqual(ast.Temporal.date, null_date.temporal().?);
    try testing.expect(null_date.call.lenient and null_date.mayBeNull());
    try testing.expect(!d.call.lenient and !d.mayBeNull());
}

test "parse: regexp_replace compiles its constant pattern, replacement and options once" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "s", "i" }, &.{ .BYTE_ARRAY, .INT64 });
    const e = try parseExprOnly(a, "REGEXP_REPLACE(s, '^https?://([^/]+)/', '\\1', 'g')", &file, null);
    try testing.expectEqual(ast.Type.str, e.typeOf());
    try testing.expect(e.call.replace.?.global);
    try testing.expectEqual(@as(u32, 2), e.call.replace.?.re.groups);
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "regexp_replace(i, 'a', 'b')", &file, null));
    try testing.expectError(error.TypeMismatch, parseExprOnly(a, "regexp_replace(s, s, 'b')", &file, null));
    try testing.expectError(error.WrongArity, parseExprOnly(a, "regexp_replace(s, 'a')", &file, null));
    try testing.expectError(error.InvalidRegex, parseExprOnly(a, "regexp_replace(s, 'a', '\\2')", &file, null));
}

test "parse: min/max of make_date(col) fold the column itself and answer as a DATE" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "i", "b" }, &.{ .INT32, .INT64 });
    const calls = try parseAggList(a, "MIN(make_date(i)), max(make_date(i)) AS hi, count(make_date(i))", &file, null);
    for (calls[0..2]) |c| {
        try testing.expect(c.as_date);
        try testing.expect(c.arg.? == .col_ref);
        try testing.expectEqual(@as(usize, 0), c.arg.?.col_ref.col_idx);
    }
    // Only min and max pass a value through; count still counts the expression's values.
    try testing.expect(!calls[2].as_date);
    try testing.expect(calls[2].arg.? == .call);
    // An expression under make_date is no column to fold.
    const shifted = try parseAggList(a, "min(make_date(i + 1))", &file, null);
    try testing.expect(!shifted[0].as_date and shifted[0].arg.? == .call);
}

test "syntax: original fragment grammar and shared expression semantics agree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "s" }, &.{ .INT32, .BYTE_ARRAY });
    for ([_][]const u8{
        "x + 2 * 3 AS n",                                  "-x AS n",       "coalesce(x, 0) AS n", "strlen(s) AS n",
        "CASE WHEN x IN (1, NULL) THEN x ELSE 0 END AS n", "s || 'q' AS n",
    }) |text| {
        const direct = try parseSelect(a, text, &file, null);
        const unbound = try parseSelectSyntax(a, text);
        try testing.expectEqual(direct.len, unbound.len);
        const got = try bindSyntax(a, unbound[0].expr, &file, null);
        try testing.expect(direct[0].expr.eql(got));
        try testing.expectEqualStrings(direct[0].alias.?, unbound[0].alias.?);
    }
    for ([_][]const u8{
        "sum(x + 2) AS a, sum(x + 2) AS b",                      "avg_state(x) AS a",
        "count(DISTINCT x) FILTER (WHERE s = 'O''Reilly') AS a", "min(make_date(x)) AS d",
    }) |text| {
        const direct = try parseAggList(a, text, &file, null);
        const unbound = try parseAggSyntax(a, text);
        for (direct, unbound) |want, node| {
            const got = try bindAggSyntax(a, node, &file, null);
            try testing.expectEqual(want.func, got.func);
            try testing.expectEqual(want.result, got.result);
            try testing.expectEqual(want.offset, got.offset);
            try testing.expectEqual(want.as_date, got.as_date);
            try testing.expectEqual(want.state, got.state);
            try testing.expectEqualStrings(want.alias, got.alias);
            if (want.arg) |arg| try testing.expect(arg.eql(got.arg.?));
            if (want.where) |f| try testing.expect(filter_ast.eql(f, got.where.?));
        }
    }
}

test "syntax: structured binding keeps type and depth refusals" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "s" }, &.{ .INT32, .BYTE_ARRAY });
    try testing.expectError(error.BadNumber, bindSyntax(a, .{ .number = .{ .token = "-9223372036854775808", .floating = false } }, &file, null));
    var boundary: syntax.Expr = .{ .number = .{ .token = "1", .floating = false } };
    for (0..MAX_EXPR_DEPTH) |_| boundary = try unaryNode(a, boundary);
    // Literal negations fold, so the grammar's permitted unary depth need not produce a deep evaluation tree.
    _ = try bindSyntax(a, boundary, &file, null);
    const bad = try parseSelectSyntax(a, "s + 1");
    try testing.expectError(error.TypeMismatch, bindSyntax(a, bad[0].expr, &file, null));
    var deep: syntax.Expr = .{ .column = "x" };
    for (0..MAX_EXPR_DEPTH + 1) |_| deep = try unaryNode(a, deep);
    try testing.expectError(error.ExpressionTooDeep, bindSyntax(a, deep, &file, null));
}

/// `CASE WHEN inner = 1 THEN 1 ELSE 0 END`, nested `levels` times around a column: each level is a CASE whose condition
/// compares the next one, so the tree alternates expression, predicate and expression again.
fn alternating(a: std.mem.Allocator, levels: usize) !syntax.Expr {
    var node: syntax.Expr = .{ .column = "x" };
    for (0..levels) |_| {
        const inner = try a.create(syntax.Expr);
        inner.* = node;
        const one = try a.create(syntax.Expr);
        one.* = .{ .number = .{ .token = "1", .floating = false } };
        const zero = try a.create(syntax.Expr);
        zero.* = .{ .number = .{ .token = "0", .floating = false } };
        const whens = try a.alloc(syntax.Expr.When, 1);
        whens[0] = .{ .cond = .{ .expr_compare = .{ .left = inner, .op = .Eq, .right = one } }, .then = one };
        node = .{ .case_ = .{ .whens = whens, .else_ = zero } };
    }
    return node;
}

test "bind: one depth budget spans a CASE condition and the expressions it compares" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT32});
    // A condition starts at its CASE's level and what its comparison holds one level below, so each CASE sits one
    // level below the last: 32 nested CASEs bind and the 33rd, whose comparison would hold a 33rd level, is refused.
    // Before the budget carried, every condition restarted at zero and this nested as deep as the plan's JSON allowed.
    _ = try bindSyntax(a, try alternating(a, MAX_EXPR_DEPTH), &file, null);
    try testing.expectError(error.ExpressionTooDeep, bindSyntax(a, try alternating(a, MAX_EXPR_DEPTH + 1), &file, null));
    try testing.expectError(error.ExpressionTooDeep, bindSyntax(a, try alternating(a, 200), &file, null));
}

test "parse: a CASE condition's groups continue the expression's depth" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"x"}, &.{.INT32});
    // The CASE is one level, so its condition has the remaining 31 of the filter's 32 grouping levels.
    for ([_]struct { groups: usize, ok: bool }{ .{ .groups = filter_parser.MAX_GROUP_DEPTH - 1, .ok = true }, .{ .groups = filter_parser.MAX_GROUP_DEPTH, .ok = false } }) |t| {
        var text: std.ArrayList(u8) = .empty;
        try text.appendSlice(a, "CASE WHEN ");
        for (0..t.groups) |_| try text.append(a, '(');
        try text.appendSlice(a, "x > 1");
        for (0..t.groups) |_| try text.append(a, ')');
        try text.appendSlice(a, " THEN 1 ELSE 0 END");
        if (t.ok) {
            _ = try parseExprOnly(a, text.items, &file, null);
        } else {
            try testing.expectError(error.FilterTooDeep, parseExprOnly(a, text.items, &file, null));
        }
    }
}

test "parse and bind: a flat condition in a CASE at the depth limit takes the fragment and structured routes alike" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{"a"}, &.{.INT64});
    // The CASE is two levels (itself and its values), so the 30th wrapper is the last it fits under; a 31st is refused
    // on both routes by the height of the tree. The structured route binds the condition a level lower, which a flat
    // AND, OR or NOT must survive.
    for ([_]usize{ MAX_EXPR_DEPTH - 3, MAX_EXPR_DEPTH - 2, MAX_EXPR_DEPTH - 1 }) |wrappers| {
        for ([_][]const u8{
            "CASE WHEN a > 1 AND a > 2 THEN 1 ELSE 0 END",
            "CASE WHEN a > 1 OR a > 2 THEN 1 ELSE 0 END",
            "CASE WHEN NOT a > 1 THEN 1 ELSE 0 END",
        }) |value| {
            var text: std.ArrayList(u8) = .empty;
            for (0..wrappers) |_| try text.appendSlice(a, "a + (");
            try text.appendSlice(a, value);
            for (0..wrappers) |_| try text.append(a, ')');
            const fragment: ?anyerror = if (parseExprOnly(a, text.items, &file, null)) |_| null else |err| err;
            const items = try parseSelectSyntax(a, text.items);
            const structured: ?anyerror = if (bindSyntax(a, items[0].expr, &file, null)) |_| null else |err| err;
            try testing.expectEqual(fragment, structured);
            try testing.expectEqual(@as(?anyerror, if (wrappers == MAX_EXPR_DEPTH - 1) error.ExpressionTooDeep else null), structured);
        }
    }
}

test "bind: a binary node never carries `neg`, the binder's own unary negation, whatever its operands' types" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // `neg` reached `unreachable` in the DECIMAL result of a binary node, and for other operands answered the negation of
    // the right one: a plan that carries it as a binary operator is not one a frontend writes.
    var file = try fakeFile(a, &.{ "i", "x", "dd", "s" }, &.{ .INT32, .DOUBLE, .INT64, .BYTE_ARRAY });
    file.schema.items[3].logical_type = .{ .DECIMAL = .{ .precision = 15, .scale = 2 } };
    for ([_][]const u8{ "i", "x", "dd", "s" }) |name| {
        const operand: syntax.Expr = .{ .column = name };
        try testing.expectError(error.BadOperator, bindSyntax(a, .{ .binary = .{ .op = .neg, .left = &operand, .right = &operand } }, &file, null));
    }
    // The seven operators a frontend writes still bind, and unary minus still binds through its own node.
    const left: syntax.Expr = .{ .column = "x" };
    const right: syntax.Expr = .{ .number = .{ .token = "2.5", .floating = true } };
    inline for (.{ .add, .sub, .mul, .div, .mod }) |op| _ = try bindSyntax(a, .{ .binary = .{ .op = op, .left = &left, .right = &right } }, &file, null);
    for ([_][]const u8{ "i", "x", "dd" }) |name| {
        const operand: syntax.Expr = .{ .column = name };
        _ = try bindSyntax(a, .{ .negate = &operand }, &file, null);
    }
}

test "a float token is accepted or refused the same way wherever the SQL lexer writes it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    // Exponent forms are DOUBLE, a point with a digit on one side is a DECIMAL, as DuckDB types them.
    for ([_]struct { token: []const u8, want: f64 }{
        .{ .token = "1e10", .want = 1e10 },
        .{ .token = "1E3", .want = 1e3 },
        .{ .token = "1e-7", .want = 1e-7 },
        .{ .token = "2.5e1", .want = 25 },
        .{ .token = "1.e2", .want = 100 },
        .{ .token = "1e+2", .want = 100 },
    }) |c| {
        const e = try bindSyntax(a, .{ .number = .{ .token = c.token, .floating = true } }, &file, null);
        try testing.expectEqual(ast.Type.f64, e.typeOf());
        try testing.expectEqual(c.want, e.literal.f64);
    }
    const half = try bindSyntax(a, .{ .number = .{ .token = ".5", .floating = true } }, &file, null);
    try testing.expectEqual(ast.Dec{ .precision = 1, .scale = 1 }, half.literal.dec.spec);
    try testing.expectEqual(@as(i128, 5), half.literal.dec.unscaled);
    // A separator between two digits is DuckDB's: `1_0.5` is 10.5 and `1e1_0` is 1e10.
    const sep = try bindSyntax(a, .{ .number = .{ .token = "1_0.5", .floating = true } }, &file, null);
    try testing.expectEqual(@as(i128, 105), sep.literal.dec.unscaled);
    const sep_exp = try bindSyntax(a, .{ .number = .{ .token = "1e1_0", .floating = true } }, &file, null);
    try testing.expectEqual(@as(f64, 1e10), sep_exp.literal.f64);
    const dot = try bindSyntax(a, .{ .number = .{ .token = "1.", .floating = true } }, &file, null);
    try testing.expectEqual(ast.Dec{ .precision = 1, .scale = 0 }, dot.literal.dec.spec);
    // What no lexer writes as a float stays refused: an integer token (no point, no exponent) included.
    for ([_][]const u8{ "", "123", ".", "e5", "1e", "1e+", "1.5.5", "-1.5", "+1", "inf", "nan", "1__0.5", "1_.5", "1._5", "_1.5", "0x1p3" }) |bad| {
        try testing.expectError(error.BadNumber, bindSyntax(a, .{ .number = .{ .token = bad, .floating = true } }, &file, null));
    }
}

test "bindNumber refuses what is not a number's digits instead of reading a character as one" {
    // `c - '0'` of a non-digit was read as a digit of the DECIMAL (or overflowed).
    for ([_][]const u8{ "-1.5", "+1.5", "1__0.5", "_1.5", "1_.5", "inf", "nan", "1.5x", "1e", "e1", "..", "1..5" }) |bad| {
        try testing.expectError(error.BadNumber, ac.bindNumber(bad, true));
    }
    try testing.expectError(error.BadNumber, ac.bindNumber("x", false));
    // An exponent is a DOUBLE and never a DECIMAL of its letters.
    try testing.expectEqual(@as(f64, 1e5), (try ac.bindNumber("1e5", true)).literal.f64);
    try testing.expectEqual(@as(i128, 314), (try ac.bindNumber("3.14", true)).literal.dec.unscaled);
}

test "the fragment lexer reads the float tokens the SQL lexer writes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    for ([_]struct { text: []const u8, want: f64 }{
        .{ .text = "1e10", .want = 1e10 },
        .{ .text = "2E3", .want = 2e3 },
        .{ .text = "1e-7", .want = 1e-7 },
        .{ .text = "1e+2", .want = 100 },
        .{ .text = "1.e2", .want = 100 },
        .{ .text = "2.5e1", .want = 25 },
        .{ .text = "1e400", .want = std.math.inf(f64) },
    }) |c| {
        const e = try parseExprOnly(a, c.text, &file, null);
        try testing.expectEqual(ast.Type.f64, e.typeOf());
        try testing.expectEqual(c.want, e.literal.f64);
    }
    const half = try parseExprOnly(a, ".5", &file, null);
    try testing.expectEqual(ast.Dec{ .precision = 1, .scale = 1 }, half.literal.dec.spec);
    const sum = try parseExprOnly(a, "1 + .5 * 2e0", &file, null);
    try testing.expectEqual(ast.Type.f64, sum.typeOf());
    // An `e` that starts no exponent is a name character glued to the number, which is no token at all, as in the SQL lexer.
    try testing.expectError(error.BadNumber, parseExprOnly(a, "2e", &file, null));
    try testing.expectError(error.BadNumber, parseExprOnly(a, "2e+", &file, null));
    try testing.expectError(error.BadNumber, parseExprOnly(a, "12abc", &file, null));
}

test "the fragment lexer reads digit separators between digits only" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{}, &.{});
    try testing.expectEqual(@as(i64, 1000), (try parseExprOnly(a, "1_000", &file, null)).literal.i64);
    try testing.expectEqual(@as(i128, 10005), (try parseExprOnly(a, "1_000.5", &file, null)).literal.dec.unscaled);
    try testing.expectEqual(@as(f64, 10000), (try parseExprOnly(a, "1_000e1", &file, null)).literal.f64);
    try testing.expectEqual(@as(f64, 1e10), (try parseExprOnly(a, "1e1_0", &file, null)).literal.f64);
    try testing.expectEqual(@as(i128, 55), (try parseExprOnly(a, ".5_5", &file, null)).literal.dec.unscaled);
    // `1__0`, `1_` and `1._5` hold a name character the number cannot take: no token.
    for ([_][]const u8{ "1__0", "1_", "1._5" }) |bad| try testing.expectError(error.BadNumber, parseExprOnly(a, bad, &file, null));
}

test "bindAggregate: single-branch CASE with plain column or literal lowers to FILTER" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try fakeFile(a, &.{ "x", "s", "ok" }, &.{ .INT64, .BYTE_ARRAY, .BOOLEAN });

    // Plain column rewrites for sum, avg, min, max, count; output name/default_name preserved.
    for ([_][]const u8{
        "sum(CASE WHEN ok = true THEN x END)",
        "avg(CASE WHEN ok = true THEN x ELSE NULL END)",
        "min(CASE WHEN ok = true THEN x END)",
        "max(CASE WHEN ok = true THEN x ELSE NULL END)",
        "count(CASE WHEN ok = true THEN x END)",
    }) |src| {
        const calls = try parseAggList(a, src, &file, null);
        try testing.expectEqual(@as(usize, 1), calls.len);
        try testing.expect(calls[0].where != null);
        try testing.expect(calls[0].arg != null and calls[0].arg.? == .col_ref);
        try testing.expectEqualStrings(src, calls[0].default_name.?);
    }

    // Literal rewrites (count(non-null literal) lowers to count(*) FILTER).
    {
        const calls = try parseAggList(a, "count(CASE WHEN ok = true THEN 1 END) AS c, sum(CASE WHEN ok = true THEN 2 END) AS s, min(CASE WHEN ok = true THEN 'a' END) AS m", &file, null);
        try testing.expect(calls[0].where != null and calls[0].arg == null);
        try testing.expectEqualStrings("c", calls[0].alias);
        try testing.expect(calls[1].where != null and calls[1].arg.? == .literal and calls[1].arg.?.literal.i64 == 2);
        try testing.expect(calls[2].where != null and calls[2].arg.? == .literal and std.mem.eql(u8, calls[2].arg.?.literal.str, "a"));
    }

    // Expression in THEN, DISTINCT, non-NULL ELSE, multi-WHEN, existing FILTER, avg_state: left untouched as CASE.
    for ([_][]const u8{
        "sum(CASE WHEN ok = true THEN x + 1 END) AS a",
        "sum(CASE WHEN ok = true THEN 100 // x END) AS a",
        "count(DISTINCT CASE WHEN ok = true THEN x END) AS a",
        "sum(CASE WHEN ok = true THEN x ELSE 0 END) AS a",
        "sum(CASE WHEN ok = true THEN x WHEN x > 0 THEN x END) AS a",
        "sum(CASE WHEN ok = true THEN x END) FILTER (WHERE x > 0) AS a",
        "avg_state(CASE WHEN ok = true THEN x END) AS a",
    }) |src| {
        const calls = try parseAggList(a, src, &file, null);
        try testing.expect(calls[0].arg != null and calls[0].arg.? == .case_);
    }
}
