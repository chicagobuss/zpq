//! The flat program against the bound tree: sharing, contexts, crossings, order, depth, the budget it draws from, and
//! the check that stops a query when the two disagree. Trees come from the SQL front end and the binders, as a worker
//! gets them.
//!
//! The sharing and isolation tests read node numbers and contexts off the program alone. None of them asks the property
//! checker, which compares what a program derives with what the tree says and has no opinion about which rows a use is
//! evaluated over.
const std = @import("std");
const builtin = @import("builtin");
const ast = @import("ast.zig");
const agg = @import("agg.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_parser = @import("../filter/parser.zig");
const memory = @import("../memory.zig");
const parser = @import("parser.zig");
const parser_tests = @import("parser_tests.zig");
const program = @import("program.zig");
const program_check = @import("program_check.zig");
const plan_facts = @import("plan_facts.zig");
const schema = @import("../schema.zig");
const sql_names = @import("sql_names.zig");
const sql_parser = @import("sql_parser.zig");
const syntax = @import("syntax.zig");
const testing = std.testing;

fn quiet(_: []const u8) void {}

fn testFile(a: std.mem.Allocator) !schema.FileMetaData {
    return parser_tests.fakeFile(
        a,
        &.{ "a", "b", "c", "x", "s", "t" },
        &.{ .INT64, .INT64, .INT32, .DOUBLE, .BYTE_ARRAY, .BYTE_ARRAY },
    );
}

/// A row statement bound as the engine binds it, and the program built and checked from it.
const Built = struct {
    select: []ast.SelectItem,
    filter: ?filter_ast.Filter,
    builder: program.Builder,
    prog: *const program.Program,
};

fn build(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !Built {
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const plan = (try sql_parser.parseSqlPlan(a, sql)).syntax.?;
    const items = plan.select orelse &.{};
    const select = try selectItems(a, file, items);
    const filter: ?*filter_ast.Filter = if (plan.filter) |f| blk: {
        const out = try a.create(filter_ast.Filter);
        out.* = try filter_parser.bindSyntax(a, f, file, null);
        break :blk out;
    } else null;
    const roots: program.RowRoots = .{ .items = select, .filter = filter };
    var b = program.Builder.init(a, a, file, true);
    try roots.add(&b);
    const prog = try b.finish();
    try program_check.run(a, &b, prog, file, try roots.expected(a));
    return .{ .select = select, .filter = if (filter) |f| f.* else null, .builder = b, .prog = prog };
}

/// An aggregate statement bound as the engine binds it, and its program, built and checked.
const BuiltAgg = struct {
    calls: []agg.AggCall,
    keys: []ast.Expr,
    filter: ?*filter_ast.Filter,
    prog: *const program.Program,
};

fn buildAgg(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !BuiltAgg {
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const plan = (try sql_parser.parseSqlPlan(a, sql)).syntax.?;
    const calls = try a.alloc(agg.AggCall, plan.calls.len);
    for (plan.calls, calls) |call, *out| out.* = try parser.bindAggSyntax(a, call, file, null);
    const keys = try a.alloc(ast.Expr, if (plan.keys) |k| k.len else 0);
    for (plan.keys orelse &.{}, keys) |key, *out| out.* = try parser.bindSyntax(a, key.expr, file, null);
    const filter: ?*filter_ast.Filter = if (plan.filter) |f| blk: {
        const out = try a.create(filter_ast.Filter);
        out.* = try filter_parser.bindSyntax(a, f, file, null);
        break :blk out;
    } else null;
    const roots: program.AggregateRoots = .{ .calls = calls, .keys = keys, .filter = filter };
    var b = program.Builder.init(a, a, file, true);
    try roots.add(&b);
    const prog = try b.finish();
    try program_check.run(a, &b, prog, file, try roots.expected(a));
    return .{ .calls = calls, .keys = keys, .filter = filter, .prog = prog };
}

fn selectItems(
    a: std.mem.Allocator,
    file: *const schema.FileMetaData,
    items: []const syntax.SelectItem,
) ![]ast.SelectItem {
    const out = try a.alloc(ast.SelectItem, items.len);
    for (items, out) |item, *o| o.* = .{ .expr = try parser.bindSyntax(a, item.expr, file, null), .alias = item.alias };
    return out;
}

fn countTag(prog: *const program.Program, tag: program.Tag) usize {
    var n: usize = 0;
    for (prog.nodes) |node| {
        if (node.tag == tag) n += 1;
    }
    return n;
}

fn countOp(prog: *const program.Program, op: ast.Op) usize {
    var n: usize = 0;
    for (prog.nodes) |node| {
        if (node.tag == .binop and prog.attrs[node.aux].bin.op == op) n += 1;
    }
    return n;
}

/// The root of `kind` and `index`.
fn rootNode(prog: *const program.Program, kind: program.RootKind, index: u32) u32 {
    for (prog.roots) |r| if (r.kind == kind and r.index == index) return r.node;
    unreachable;
}

test "a repeated expression is one node, and distinct roots stay distinct" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT a * b + c AS p, a * b * 2 AS q, a * b + c AS r FROM 't'");
    const prog = built.prog;
    // `a * b` once, `a * b + c` once, `a * b * 2` once.
    try testing.expectEqual(@as(usize, 2), countOp(prog, .mul));
    try testing.expectEqual(@as(usize, 1), countOp(prog, .add));
    try testing.expectEqual(@as(usize, 3), prog.roots.len);
    try testing.expectEqual(prog.roots[0].node, prog.roots[2].node);
    try testing.expect(prog.roots[0].node != prog.roots[1].node);
    try testing.expect(built.builder.stats.shared > 0);
    // Operands come first, left before right.
    for (prog.nodes, 0..) |n, i| if (n.tag == .binop) {
        try testing.expect(n.a < i and n.b < i and n.a < n.b);
    };
}

test "a literal is the same node only at its exact value and lane" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT a + 1 AS p, a + 1.0 AS q, a + 1 AS r, x + 1.0 AS s FROM 't'");
    try testing.expectEqual(built.prog.roots[0].node, built.prog.roots[2].node);
    try testing.expect(built.prog.roots[0].node != built.prog.roots[1].node);
    try testing.expect(built.prog.roots[1].node != built.prog.roots[3].node);
    try testing.expectEqual(ast.Type.dec, built.select[1].expr.typeOf());
    try testing.expectEqual(ast.Type.f64, built.select[3].expr.typeOf());
}

test "a CASE arm is its own context, and two identical CASEs are one node" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT CASE WHEN a > 1 THEN a * b ELSE 0 END + a * b AS p, " ++
        "CASE WHEN a > 1 THEN a * b ELSE 0 END AS q, CASE WHEN a > 1 THEN a * b ELSE 0 END AS r FROM 't'");
    const prog = built.prog;
    // `a * b` under the arm and `a * b` at the top level are two nodes, and the arm's is shared by both CASEs.
    try testing.expectEqual(@as(usize, 2), countOp(prog, .mul));
    try testing.expectEqual(prog.roots[1].node, prog.roots[2].node);
    try testing.expectEqual(@as(usize, 1), countTag(prog, .case));
    var ctxs = std.AutoHashMap(u32, void).init(a);
    for (prog.nodes) |n| if (n.tag == .binop and prog.attrs[n.aux].bin.op == .mul) try ctxs.put(n.ctx, {});
    try testing.expectEqual(@as(u32, 2), ctxs.count());
    try testing.expect(countTag(prog, .pred_leaf) >= 1);
}

// ---------------------------------------------------------------------------------------------------------------------
// D2: a node is shared only by uses evaluated over the same rows. Sharing and isolation, read off the program.

test "uses over the same rows share: select items, aggregate arguments, an OR's operands" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // Two select items and two aggregates read `a * b` over the same post-WHERE rows.
    const rows = try build(a, &file, "SELECT a * b AS p, a * b + c AS q FROM 't'");
    try testing.expectEqual(@as(usize, 1), countOp(rows.prog, .mul));
    const aggs = try buildAgg(a, &file, "SELECT sum(a * b) AS s, sum(a * b * c) AS t FROM 't'");
    try testing.expectEqual(@as(usize, 2), countOp(aggs.prog, .mul));
    // Two aggregates under the same FILTER read their arguments over the rows it kept: one use of `a * b`.
    const gated = try buildAgg(
        a,
        &file,
        "SELECT sum(a * b) FILTER (WHERE c > 0) AS s, sum(a * b * 2) FILTER (WHERE c > 0) AS t FROM 't'",
    );
    try testing.expectEqual(@as(usize, 2), countOp(gated.prog, .mul));
    try testing.expectEqual(@as(usize, 1), countTag(gated.prog, .pred_leaf));
    // An OR evaluates every operand over the rows it was entered with: `s || t` once.
    const either = try build(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE starts_with(s || t, 'x') OR starts_with(s || t, 'y')",
    );
    try testing.expectEqual(@as(usize, 1), countOp(either.prog, .concat));
    // The first condition of a CASE is evaluated over the rows the CASE is, so it is the same use as the CASE's own.
    const first = try build(
        a,
        &file,
        "SELECT CASE WHEN starts_with(s || t, 'x') THEN 1 ELSE 0 END AS p, s || t AS q FROM 't'",
    );
    try testing.expectEqual(@as(usize, 1), countOp(first.prog, .concat));
}

test "uses over different rows are different nodes: AND, CASE arms, FILTER, WHERE" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // An AND runs its second conjunct over the rows the first kept.
    const and_ = try build(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE starts_with(s || t, 'x') AND starts_with(s || t, 'y')",
    );
    try testing.expectEqual(@as(usize, 2), countOp(and_.prog, .concat));
    // Disjoint guards: the same condition behind two different first conjuncts is two uses.
    const guarded = try build(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE (a > 0 AND starts_with(s || t, 'x')) OR (b > 0 AND starts_with(s || t, 'x'))",
    );
    try testing.expectEqual(@as(usize, 2), countOp(guarded.prog, .concat));
    // A CASE condition runs over the rows no earlier arm took: arm 1's is not arm 0's.
    const arms = try build(
        a,
        &file,
        "SELECT CASE WHEN starts_with(s || t, 'x') THEN 1 WHEN starts_with(s || t, 'x') THEN 2 ELSE 0 END " ++
            "AS p FROM 't'",
    );
    try testing.expectEqual(@as(usize, 2), countOp(arms.prog, .concat));
    // Two CASEs whose second arms follow different first arms are different uses, though the arm is the same.
    const cases = try build(a, &file, "SELECT CASE WHEN a > 0 THEN 1 WHEN starts_with(s || t, 'x') THEN 2 END AS p, " ++
        "CASE WHEN b > 0 THEN 1 WHEN starts_with(s || t, 'x') THEN 2 END AS q FROM 't'");
    try testing.expectEqual(@as(usize, 2), countOp(cases.prog, .concat));
    // An aggregate under a FILTER reads its argument over fewer rows than the unfiltered one, and than another
    // FILTER's.
    const filtered = try buildAgg(
        a,
        &file,
        "SELECT sum(a * b) AS s, sum(a * b) FILTER (WHERE c > 0) AS t, sum(a * b) FILTER (WHERE c > 1) AS u FROM 't'",
    );
    try testing.expectEqual(@as(usize, 3), countOp(filtered.prog, .mul));
    // The WHERE and the select list are different rows; a key and an argument are different clauses.
    const clauses = try build(a, &file, "SELECT s || t AS p FROM 't' WHERE starts_with(s || t, 'x')");
    try testing.expectEqual(@as(usize, 2), countOp(clauses.prog, .concat));
    const keyed = try buildAgg(a, &file, "SELECT sum(a * b) AS s FROM 't' GROUP BY a * b");
    try testing.expectEqual(@as(usize, 2), countOp(keyed.prog, .mul));
}

/// The nodes of `op` in `prog` are `want`: said by name when not, as a count alone does not say which use failed.
fn expectOps(label: []const u8, prog: *const program.Program, op: ast.Op, want: usize) !void {
    const got = countOp(prog, op);
    if (got != want) std.debug.print("{s}: {d} nodes of {s}, wanted {d}\n", .{ label, got, @tagName(op), want });
    try testing.expectEqual(want, got);
}

/// `build`, naming the statement when it does not bind: an error alone does not say which of many statements it was.
fn buildSaying(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !Built {
    return build(a, file, sql) catch |err| {
        std.debug.print("{s}: {s}\n", .{ @errorName(err), sql });
        return err;
    };
}

fn buildAggSaying(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !BuiltAgg {
    return buildAgg(a, file, sql) catch |err| {
        std.debug.print("{s}: {s}\n", .{ @errorName(err), sql });
        return err;
    };
}

test "a COALESCE argument is a use over the rows the earlier ones left NULL" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // `100 // b` faults where `b` is 0. Under `coalesce(a, ...)` it is evaluated only where `a` is NULL.
    const guarded = try buildSaying(a, &file, "SELECT coalesce(a, 100 // b) AS p, 100 // b AS q FROM 't'");
    try expectOps("guarded", guarded.prog, .intdiv, 2);
    // Another guard is another set of rows: `a` NULL against `c` NULL.
    const other = try buildSaying(a, &file, "SELECT coalesce(a, 100 // b) AS p, coalesce(c, 100 // b) AS q FROM 't'");
    try expectOps("other", other.prog, .intdiv, 2);
    // Overlapping guards: after `a` alone, and after `a` and `c` both left NULL: each argument follows what came
    // before it.
    const overlap = try buildSaying(
        a,
        &file,
        "SELECT coalesce(a, c, 100 // b) AS p, coalesce(a, 100 // b) AS q FROM 't'",
    );
    try expectOps("overlap", overlap.prog, .intdiv, 2);
    const third = try buildSaying(
        a,
        &file,
        "SELECT coalesce(a, c, 100 // b) AS p, coalesce(c, a, 100 // b) AS q FROM 't'",
    );
    try expectOps("third", third.prog, .intdiv, 2);
    // The same guard over the same rows is one use, and so one node for the whole call.
    const same = try buildSaying(a, &file, "SELECT coalesce(a, 100 // b) AS p, coalesce(a, 100 // b) AS q FROM 't'");
    try expectOps("same", same.prog, .intdiv, 1);
    try testing.expectEqual(same.prog.roots[0].node, same.prog.roots[1].node);
    // The first argument is evaluated over the rows the call is: it is the unguarded use.
    const first = try buildSaying(a, &file, "SELECT coalesce(100 // b, a) AS p, 100 // b AS q FROM 't'");
    try expectOps("first", first.prog, .intdiv, 1);
    // Under a CASE arm and under a COALESCE argument, nested: each narrows the one it sits in.
    const nested = try buildSaying(a, &file, "SELECT coalesce(a, CASE WHEN c > 0 THEN 100 // b END) AS p, " ++
        "CASE WHEN c > 0 THEN 100 // b END AS q FROM 't'");
    try expectOps("nested", nested.prog, .intdiv, 2);
    // The nodes keep the order the evaluator visits them in: the guard before what it guards.
    const order = guarded.prog.roots[0].node;
    try testing.expect(guarded.prog.operands(order)[0] < guarded.prog.operands(order)[1]);
}

test "a faulting operand is one node only where every use runs over the same rows" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // Positive: two uses over the same rows are one node.
    const plain = try buildSaying(a, &file, "SELECT 10 // a AS p, 10 // a + 1 AS q FROM 't'");
    try expectOps("plain", plain.prog, .intdiv, 1);
    // CASE: the ELSE runs over the rows no arm took, so `10 // a` there is not the unguarded one.
    const arms = try buildSaying(
        a,
        &file,
        "SELECT CASE WHEN a = 0 THEN 0 ELSE 10 // a END AS p, 10 // a AS q FROM 't'",
    );
    try expectOps("arms", arms.prog, .intdiv, 2);
    // The same guard twice is one use; another guard, or a longer one over the same ELSE, is another.
    const guards = try buildSaying(a, &file, "SELECT CASE WHEN a = 0 THEN 0 ELSE 10 // a END AS p, " ++
        "CASE WHEN a = 0 THEN 0 ELSE 10 // a END AS q, CASE WHEN b = 0 THEN 0 ELSE 10 // a END AS r, " ++
        "CASE WHEN a = 0 THEN 0 WHEN c = 0 THEN 1 ELSE 10 // a END AS t FROM 't'");
    try expectOps("guards", guards.prog, .intdiv, 3);
    try testing.expectEqual(guards.prog.roots[0].node, guards.prog.roots[1].node);
    // An arm's value runs over the rows its condition took, the ELSE over those no arm took.
    const values = try buildSaying(
        a,
        &file,
        "SELECT CASE WHEN a > 0 THEN 10 // a ELSE 10 // a END AS p, 10 // a AS q FROM 't'",
    );
    try expectOps("values", values.prog, .intdiv, 3);
    // AND: the second conjunct runs over the rows the first kept; each OR operand over the rows the OR was entered
    // with.
    const disjoint = try buildSaying(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE (a != 0 AND 10 // a > 1) OR (b != 0 AND 10 // a > 2)",
    );
    try expectOps("disjoint", disjoint.prog, .intdiv, 2);
    // Overlapping guards: after `a != 0`, and after `a != 0` and `c != 0`.
    const overlap = try buildSaying(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE (a != 0 AND c != 0 AND 10 // a > 1) OR (a != 0 AND 10 // a > 2)",
    );
    try expectOps("overlap", overlap.prog, .intdiv, 2);
    // The same guard twice is the same rows twice: one node, and the OR's operands are one conjunction.
    const twice = try buildSaying(
        a,
        &file,
        "SELECT a AS p FROM 't' WHERE (a != 0 AND 10 // a > 1) OR (a != 0 AND 10 // a > 1)",
    );
    try expectOps("twice", twice.prog, .intdiv, 1);
    try testing.expectEqual(@as(usize, 1), countTag(twice.prog, .pred_and));
    // The WHERE and the select list are different rows: the unguarded use shares with none of the guarded ones.
    const crossing = try buildSaying(a, &file, "SELECT 10 // a AS p FROM 't' WHERE (a != 0 AND 10 // a > 1) OR a = 0");
    try expectOps("crossing", crossing.prog, .intdiv, 2);
    // An aggregate under a FILTER reads its argument over the rows the FILTER kept.
    const filtered = try buildAggSaying(
        a,
        &file,
        "SELECT sum(10 // a) AS s, sum(10 // a) FILTER (WHERE a != 0) AS t, " ++
            "sum(10 // a) FILTER (WHERE b != 0) AS u FROM 't'",
    );
    try expectOps("filtered", filtered.prog, .intdiv, 3);
}

test "two predicate leaves that differ only in their stored form are two nodes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const kept: filter_ast.Filter = .{ .int64 = .{ .col_idx = 0, .op = .Eq, .value = 5, .stored = true } };
    const converted: filter_ast.Filter = .{ .int64 = .{ .col_idx = 0, .op = .Eq, .value = 5, .stored = false } };
    try testing.expect(filter_ast.eql(kept, converted)); // what the filter module treats as one predicate
    try testing.expect(!program.leafSame(kept, converted));
    const same_twice: filter_ast.Filter = .{ .or_filter = .{ .children = &.{ kept, kept } } };
    const different: filter_ast.Filter = .{ .or_filter = .{ .children = &.{ kept, converted } } };
    var b1 = program.Builder.init(a, a, &file, false);
    _ = try b1.addFilter(&same_twice, .filter, 0);
    try testing.expectEqual(@as(usize, 1), countTag(try b1.finish(), .pred_leaf));
    var b2 = program.Builder.init(a, a, &file, false);
    _ = try b2.addFilter(&different, .filter, 0);
    try testing.expectEqual(@as(usize, 2), countTag(try b2.finish(), .pred_leaf));
}

test "a predicate comparison of expressions shares its sides with nothing outside its own conjunct" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT a * b AS p FROM 't' WHERE starts_with(s || t, 'x') AND a > 0");
    const prog = built.prog;
    try testing.expectEqual(@as(usize, 1), countTag(prog, .pred_expr));
    try testing.expectEqual(@as(usize, 1), countTag(prog, .pred_and));
    try testing.expectEqual(@as(usize, 2), prog.roots.len);
    // The WHERE reads three columns and the select two, as columns of the same program.
    const filter_node = prog.roots[1].node;
    try testing.expect(prog.mentions(filter_node, 4) and prog.mentions(filter_node, 5));
    try testing.expect(prog.mentions(filter_node, 0));
    try testing.expect(!prog.mentions(filter_node, 3));
}

test "a join lookup under a CASE has no node, and the query is left without a program" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const lookup: filter_ast.Filter = .{ .lookup = .{ .col_idx = 0, .join = undefined } };
    const one: ast.Expr = .{ .literal = .{ .i64 = 1 } };
    const whens = [_]ast.Case.When{.{ .cond = lookup, .then = @constCast(&one) }};
    const e: ast.Expr = .{ .case_ = .{ .whens = &whens, .else_ = null, .result_type = .i64, .depth = 2 } };
    var b = program.Builder.init(a, a, &file, false);
    try testing.expectError(error.ProgramUnsupported, b.addExpr(&e, .select, 0));
    try testing.expect(e.ref() == null);
}

test "a chain at the depth limit is a loop over the array: heights, columns and the check agree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT a");
    for (0..30) |i| try sql.print(a, " + {s}", .{if (i % 2 == 0) "b" else "a"});
    try sql.appendSlice(a, " AS v FROM 't'");
    const built = try build(a, &file, sql.items);
    const root = built.prog.roots[0].node;
    try testing.expectEqual(@as(u32, 31), built.prog.prop(.height, root));
    try testing.expectEqual(@as(u32, 31), built.select[0].expr.depth());
    try testing.expect(built.prog.mentions(root, 0) and built.prog.mentions(root, 1) and !built.prog.mentions(root, 2));
    // 31 operands, but two columns and thirty adds.
    try testing.expectEqual(@as(usize, 30), countOp(built.prog, .add));
    try testing.expectEqual(@as(usize, 2), countTag(built.prog, .col));
}

test "the ordered column walk keeps the tree's order and its repeats" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT b + a * b + CASE WHEN a > 1 AND c > 2 THEN c ELSE b END AS v FROM 't'");
    var tree_cols: std.ArrayList(usize) = .empty;
    try filter_ast.appendExprColumns(built.select[0].expr, &tree_cols, a);
    var prog_cols: std.ArrayList(usize) = .empty;
    try built.prog.appendColumns(a, built.prog.roots[0].node, &prog_cols);
    try testing.expectEqualSlices(usize, tree_cols.items, prog_cols.items);
    try testing.expect(tree_cols.items.len > 3);
}

test "properties derive from operands: nullability, lanes, FLOAT typing and integer types" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const sql = "SELECT a + c AS i, x * 2 AS f, a / b AS d, coalesce(a, 0) AS co, s || t AS st, abs(a) AS ab, " ++
        "a % 7 AS m FROM 't'";
    const built = try build(a, &file, sql);
    const p = built.prog;
    for (built.select, 0..) |item, i| {
        const node = p.roots[i].node;
        try testing.expectEqual(item.expr.typeOf(), switch (p.prop(.kind, node)) {
            .i64 => ast.Type.i64,
            .f64 => ast.Type.f64,
            .str => ast.Type.str,
            .dec => ast.Type.dec,
            .pred => unreachable,
        });
        try testing.expectEqual(item.expr.mayBeNull(), p.prop(.nullable, node));
        try testing.expectEqual(item.expr.depth(), p.prop(.height, node));
    }
    try testing.expectEqual(@as(?ast.IntType, .i64), p.prop(.int, p.roots[0].node));
}

// ---------------------------------------------------------------------------------------------------------------------
// The check, and that it can be red

/// A row statement's trees, bound as the engine binds them.
fn bindRows(a: std.mem.Allocator, file: *const schema.FileMetaData, sql: []const u8) !program.RowRoots {
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const plan = (try sql_parser.parseSqlPlan(a, sql)).syntax.?;
    const items = plan.select.?;
    const select = try selectItems(a, file, items);
    const filter: ?*filter_ast.Filter = if (plan.filter) |f| blk: {
        const out = try a.create(filter_ast.Filter);
        out.* = try filter_parser.bindSyntax(a, f, file, null);
        break :blk out;
    } else null;
    return .{ .items = select, .filter = filter };
}

/// A statement's program, built and not yet checked, to corrupt one thing and ask the check.
fn unchecked(
    a: std.mem.Allocator,
    file: *const schema.FileMetaData,
    sql: []const u8,
    roots: *program.RowRoots,
) !struct {
    builder: program.Builder,
    prog: *const program.Program,
} {
    roots.* = try bindRows(a, file, sql);
    var b = program.Builder.init(a, a, file, true);
    try roots.add(&b);
    return .{ .builder = b, .prog = try b.finish() };
}

fn expectMismatch(
    a: std.mem.Allocator,
    file: *const schema.FileMetaData,
    u: anytype,
    roots: program.RowRoots,
) !void {
    const expected = try roots.expected(a);
    try testing.expectError(error.ProgramMismatch, program_check.run(a, &u.builder, u.prog, file, expected));
}

test "the check names the property when a program differs from its tree, and nothing is tied" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var roots: program.RowRoots = undefined;
    var u = try unchecked(a, &file, "SELECT a * b + c AS v FROM 't'", &roots);
    // A property the pass would never produce: the root is claimed to be exact DECIMAL arithmetic.
    u.prog.props.items(.exact)[u.prog.roots[0].node] = true;
    try expectMismatch(a, &file, &u, roots);
    try testing.expect(roots.items[0].expr.ref() == null);
}

test "the check is red for a missing root, a mis-wired operand and a corrupted predicate" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const sql = "SELECT a * b + c AS v, a - b AS w FROM 't' WHERE starts_with(s || t, 'x') AND a > 0";
    // Green first: the same program, unmodified, passes.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        try program_check.run(a, &u.builder, u.prog, &file, try roots.expected(a));
    }
    // A root the query has and the program never got.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        @constCast(u.prog).roots = u.prog.roots[0 .. u.prog.roots.len - 1];
        try expectMismatch(a, &file, &u, roots);
    }
    // A root registered by another kind than the query's.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        @constCast(u.prog.roots)[0].kind = .key;
        try expectMismatch(a, &file, &u, roots);
    }
    // An operand pointed at the wrong node.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        for (@constCast(u.prog.nodes)) |*n| if (n.tag == .binop) {
            std.mem.swap(u32, &n.a, &n.b);
            break;
        };
        try expectMismatch(a, &file, &u, roots);
    }
    // A predicate node: its attribute, which a tree walk of the select list never reaches.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        for (@constCast(u.prog.attrs)) |*attr| if (attr.* == .set) {
            attr.set.null_member = true;
            break;
        };
        try expectMismatch(a, &file, &u, roots);
    }
    // A predicate's columns: a node that reads one column fewer than its leaf does.
    {
        var roots: program.RowRoots = undefined;
        var u = try unchecked(a, &file, sql, &roots);
        const filter_node = rootNode(u.prog, .filter, 0);
        u.prog.props.items(.cols)[filter_node] = u.prog.props.items(.cols)[rootNode(u.prog, .select, 1)];
        try expectMismatch(a, &file, &u, roots);
    }
}

test "attaching ties each compound node, and the plan-time questions then read the program" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var built = try build(a, &file, "SELECT a * b + c AS v, x * 2.5 AS w FROM 't'");
    built.builder.attach(built.prog);
    const v = built.select[0].expr;
    try testing.expect(v.ref() != null);
    try testing.expect(v.binop.left.ref() != null);
    try testing.expect(plan_facts.mentions(v, 0) and plan_facts.mentions(v, 2) and !plan_facts.mentions(v, 3));
    try testing.expect(!plan_facts.exactTree(v)); // INT64 columns under INT64 arithmetic are not DECIMAL arithmetic
    try testing.expect(plan_facts.floatTreeSafe(built.select[1].expr));
    var cols: [6]bool = @splat(false);
    v.collectColumns(&cols);
    try testing.expectEqualSlices(bool, &.{ true, true, true, false, false, false }, &cols);
    // The tree's own answers are the same.
    var tree_cols: [6]bool = @splat(false);
    v.collectColumnsTree(&tree_cols);
    try testing.expectEqualSlices(bool, &tree_cols, &cols);
}

test "no IR type holds a pointer to an IR type" {
    // The assertion itself is compile time (`program.zig`); here is what it would reject.
    inline for (.{ program.Node, program.Props, program.Root, program.CallAttr }) |T| {
        inline for (@typeInfo(T).@"struct".field_types) |FieldType| {
            try testing.expect(@typeInfo(FieldType) != .pointer or @typeInfo(FieldType).pointer.child != program.Node);
        }
    }
}

test "a tree already tied to a program is left with it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var built = try build(a, &file, "SELECT a * b + c AS v FROM 't'");
    built.builder.attach(built.prog);
    var again = program.Builder.init(a, a, &file, false);
    try testing.expectError(error.ProgramUnsupported, again.addExpr(&built.select[0].expr, .select, 0));
    try testing.expect(again.tied);
}

/// The text DuckDB gives `a + a + ... + a` of `terms` terms: every sum in parentheses, left to right.
fn chainName(a: std.mem.Allocator, terms: usize) ![]const u8 {
    var name: []const u8 = "a";
    for (1..terms) |_| name = try std.fmt.allocPrint(a, "({s} + a)", .{name});
    return name;
}

test "a default name is printed by a loop, and stops where it always stopped" {
    if (!builtin.link_libc) return error.SkipZigTest;
    const c = @import("liteparser_c");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    // 65 terms nest 64 sums, the deepest leaf at the limit; one more term is one level too many. Lowering refuses an
    // expression this deep (until the computed-expression cap goes), so the printer is asked about the parse itself.
    const Shape = struct { terms: usize, nameable: bool };
    for ([_]Shape{
        .{ .terms = 2, .nameable = true },
        .{ .terms = 65, .nameable = true },
        .{ .terms = 66, .nameable = false },
    }) |shape| {
        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(a, "SELECT a");
        for (1..shape.terms) |_| try sql.appendSlice(a, " + a");
        try sql.appendSlice(a, " FROM t");
        const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer c.arena_destroy(lp);
        var msg: [*c]const u8 = null;
        const text = try a.dupeSentinel(u8, sql.items, 0);
        // The text is this test's own, not a user's: nothing admits it, as at every other call that builds its own.
        const stmts = try sql_parser.parseAll(text.ptr, lp, &msg, null);
        const root: *c.LpNode = stmts.*.items[0].?;
        const item: *c.LpNode = root.*.u.select.result_columns.items[0].?;
        if (shape.nameable) {
            try testing.expectEqualStrings(try chainName(a, shape.terms), try sql_names.of(a, item));
        } else {
            try testing.expectError(error.Unnameable, sql_names.of(a, item));
        }
    }
}

test "a chain far past the depth limit builds, derives and walks without recursing" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    // Built by hand: the binders refuse a chain this long (until the cap goes), the program has no reason to.
    const terms = 20000;
    const col = try a.create(ast.Expr);
    col.* = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    var chain = col;
    for (1..terms) |i| {
        const next = try a.create(ast.Expr);
        next.* = .{ .binop = .{
            .op = .add,
            .left = chain,
            .right = col,
            .result_type = .i64,
            .depth = @intCast(i + 1),
        } };
        chain = next;
    }
    var b = program.Builder.init(a, a, &file, false);
    try b.addExpr(chain, .select, 0);
    const prog = try b.finish();
    // One column leaf and 19,999 sums, however long the chain, and the column read once per use.
    try testing.expectEqual(@as(usize, terms), prog.nodes.len);
    try testing.expectEqual(@as(u32, terms), prog.prop(.height, prog.roots[0].node));
    try testing.expect(prog.mentions(prog.roots[0].node, 1) and !prog.mentions(prog.roots[0].node, 0));
    var cols: std.ArrayList(usize) = .empty;
    try prog.appendColumns(a, prog.roots[0].node, &cols);
    try testing.expectEqual(@as(usize, terms), cols.items.len);
}

// ---------------------------------------------------------------------------------------------------------------------
// Memory: what the program draws from the query's budget, and what a failure leaves

test "a program draws exactly its live bytes from the budget, and a tight budget leaves the query on its trees" {
    const file_arena_state = try testing.allocator.create(std.heap.ArenaAllocator);
    file_arena_state.* = std.heap.ArenaAllocator.init(testing.allocator);
    defer {
        file_arena_state.deinit();
        testing.allocator.destroy(file_arena_state);
    }
    const file = try testFile(file_arena_state.allocator());
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't'";

    // Room enough: the ledger holds the live program, and only that once the scratch is back.
    {
        var trees = std.heap.ArenaAllocator.init(testing.allocator);
        defer trees.deinit();
        var bind = std.heap.ArenaAllocator.init(testing.allocator);
        defer bind.deinit();
        const roots = try bindRows(trees.allocator(), &file, sql);
        var ledger: memory.SharedBudget = .{ .limit = 1 << 20 };
        _ = try roots.attach(bind.allocator(), &file, &ledger);
        const tied = roots.items[0].expr.ref().?.program;
        try testing.expect(tied.charged > 0);
        try testing.expectEqual(tied.charged, ledger.used.load(.monotonic));
    }
    // Tighter and tighter: a budget that cannot hold the work refuses, leaves nothing drawn and nothing tied, and
    // returns normally. The first budget that fits ties the trees, and every budget above it does.
    var refused: usize = 0;
    var fitted_at: usize = 0;
    var limit: usize = 64;
    while (limit <= 1 << 20) : (limit *= 2) {
        var trees = std.heap.ArenaAllocator.init(testing.allocator);
        defer trees.deinit();
        var bind = std.heap.ArenaAllocator.init(testing.allocator);
        defer bind.deinit();
        const roots = try bindRows(trees.allocator(), &file, sql);
        var ledger: memory.SharedBudget = .{ .limit = limit };
        _ = try roots.attach(bind.allocator(), &file, &ledger);
        if (roots.items[0].expr.ref() == null) {
            try testing.expectEqual(@as(usize, 0), fitted_at);
            refused += 1;
            try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
        } else {
            if (fitted_at == 0) fitted_at = limit;
            try testing.expect(ledger.used.load(.monotonic) <= limit);
        }
    }
    try testing.expect(refused > 0);
    try testing.expect(fitted_at != 0);
}

test "an allocation that fails while building the program stops the build and gives everything back" {
    var files = std.heap.ArenaAllocator.init(testing.allocator);
    defer files.deinit();
    const file = try testFile(files.allocator());
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't'";
    var ledger: memory.SharedBudget = .{ .limit = 1 << 20 };
    // Fail each scratch allocation in turn, through the normal build: the first that does not fail ends the sweep.
    var scratch_failures: usize = 0;
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var trees = std.heap.ArenaAllocator.init(testing.allocator);
        defer trees.deinit();
        var bind = std.heap.ArenaAllocator.init(testing.allocator);
        defer bind.deinit();
        const roots = try bindRows(trees.allocator(), &file, sql);
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        const opts: program.Options = .{ .budget = &ledger, .scratch = failing.allocator() };
        _ = program.attach(bind.allocator(), &file, opts, roots) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            for (roots.items) |item| try testing.expect(item.expr.ref() == null);
            try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
            scratch_failures += 1;
            continue;
        };
        const tied = roots.items[0].expr.ref().?.program;
        try testing.expectEqual(tied.charged, ledger.used.load(.monotonic));
        ledger.release(tied.charged);
        break;
    }
    try testing.expect(scratch_failures > 3);
    // And the program's own copy: fail each allocation of the bind arena in turn.
    var live_failures: usize = 0;
    fail_at = 0;
    while (true) : (fail_at += 1) {
        var trees = std.heap.ArenaAllocator.init(testing.allocator);
        defer trees.deinit();
        const roots = try bindRows(trees.allocator(), &file, sql);
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        var bind = std.heap.ArenaAllocator.init(failing.allocator());
        defer bind.deinit();
        _ = program.attach(bind.allocator(), &file, .{ .budget = &ledger }, roots) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            for (roots.items) |item| try testing.expect(item.expr.ref() == null);
            try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
            live_failures += 1;
            continue;
        };
        ledger.release(roots.items[0].expr.ref().?.program.charged);
        break;
    }
    try testing.expect(live_failures > 0);
}

test "a query with no expression builds no program and draws nothing" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var ledger: memory.SharedBudget = .{ .limit = 1 << 20 };
    const roots: program.RowRoots = .{};
    _ = try roots.attach(a, &file, &ledger);
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}

test "a bind builds in the caller's allocator and makes no system allocation of its own" {
    var files = std.heap.ArenaAllocator.init(testing.allocator);
    defer files.deinit();
    const file = try testFile(files.allocator());
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't'";
    const saved = program_check.forced;
    program_check.forced = false;
    defer program_check.forced = saved;
    // The check's memory is page_allocator's by default; a bind that is not checked never asks for it.
    var untouched = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    var calls: [2]usize = undefined;
    var redirected: usize = 0;
    for (&calls, 0..) |*seen, i| {
        var trees = std.heap.ArenaAllocator.init(testing.allocator);
        defer trees.deinit();
        var backing = std.heap.ArenaAllocator.init(testing.allocator);
        defer backing.deinit();
        var caller = std.testing.FailingAllocator.init(backing.allocator(), .{});
        var scratch = std.testing.FailingAllocator.init(backing.allocator(), .{});
        const roots = try bindRows(trees.allocator(), &file, sql);
        var ledger: memory.SharedBudget = .{ .limit = 1 << 20 };
        const opts: program.Options = .{
            .budget = &ledger,
            .scratch = if (i == 0) null else scratch.allocator(),
            .check_scratch = untouched.allocator(),
        };
        _ = try program.attach(caller.allocator(), &file, opts, roots);
        try testing.expect(roots.items[0].expr.ref() != null);
        seen.* = caller.allocations;
        redirected = scratch.allocations;
    }
    // With no scratch named, the scratch of building came from the caller's allocator, not from anywhere else.
    try testing.expect(redirected > 0);
    try testing.expect(calls[0] > calls[1]);
    try testing.expectEqual(@as(usize, 0), untouched.allocations);
}

/// What a bind left on the budget and whether it tied its trees, with the check off or on.
const Outcome = struct { tied: bool, used: usize, peak: usize };

fn bindOutcome(
    file: *const schema.FileMetaData,
    sql: []const u8,
    limit: usize,
    engaged: bool,
    check_scratch: std.mem.Allocator,
) !Outcome {
    const saved = program_check.forced;
    program_check.forced = engaged;
    defer program_check.forced = saved;
    var trees = std.heap.ArenaAllocator.init(testing.allocator);
    defer trees.deinit();
    var bind = std.heap.ArenaAllocator.init(testing.allocator);
    defer bind.deinit();
    const roots = try bindRows(trees.allocator(), file, sql);
    var ledger: memory.SharedBudget = .{ .limit = limit };
    _ = try program.attach(bind.allocator(), file, .{ .budget = &ledger, .check_scratch = check_scratch }, roots);
    const tied = roots.items[0].expr.ref() != null;
    const out: Outcome = .{ .tied = tied, .used = ledger.used.load(.monotonic), .peak = ledger.peak.load(.monotonic) };
    if (tied) ledger.release(roots.items[0].expr.ref().?.program.charged);
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    return out;
}

test "the check's own memory never comes from the query's budget" {
    var files = std.heap.ArenaAllocator.init(testing.allocator);
    defer files.deinit();
    const file = try testFile(files.allocator());
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't' WHERE a * 2 > b";
    // Every budget from far too small to plenty: a checked bind refuses where an unchecked one does, draws as much and
    // peaks as high, so the check cannot turn a query the budget would take into a refused one, or the reverse.
    var limit: usize = 64;
    var tied: usize = 0;
    while (limit <= 1 << 20) : (limit *= 2) {
        const off = try bindOutcome(&file, sql, limit, false, std.heap.page_allocator);
        const on = try bindOutcome(&file, sql, limit, true, std.heap.page_allocator);
        try testing.expectEqual(off, on);
        if (on.tied) tied += 1;
    }
    try testing.expect(tied > 0 and tied < 15);
}

test "an allocation that fails in the check's own memory stops the bind and gives the budget back" {
    var files = std.heap.ArenaAllocator.init(testing.allocator);
    defer files.deinit();
    const file = try testFile(files.allocator());
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't' WHERE a * 2 > b";
    // The check makes some number of allocations of its own, and how many is the heap's and the arena's business, not
    // this test's: fail each in turn until the bind finishes. Every failure before that stops the bind with nothing
    // drawn, the one that finishes it failed nothing, and the check did draw from its memory at least once.
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        const got = bindOutcome(&file, sql, 1 << 20, true, failing.allocator());
        if (got) |_| {
            try testing.expect(!failing.has_induced_failure);
            break;
        } else |err| {
            // The helper asserts the ledger is back at zero whenever it returns; here it never got that far, so the
            // bind itself must have left nothing drawn.
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expect(failing.has_induced_failure);
        }
    }
    try testing.expect(fail_at > 0);
}

/// Roots that were never added: a query that says it expects `want` of them and a builder given none.
const Silent = struct {
    want: usize,
    pub fn add(_: Silent, _: *program.Builder) program.Error!void {}
    pub fn expected(self: Silent, a: std.mem.Allocator) std.mem.Allocator.Error![]const program_check.Expected {
        const out = try a.alloc(program_check.Expected, self.want);
        for (out, 0..) |*o, i| o.* = .{ .kind = .select, .index = @intCast(i), .tree = .{} };
        return out;
    }
    pub fn compound(_: Silent) bool {
        return true;
    }
};

test "a query that expects roots and builds no node fails the check; one that expects none has nothing to say" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const saved = program_check.forced;
    program_check.forced = true;
    defer program_check.forced = saved;
    try testing.expectError(error.ProgramMismatch, program.attach(a, &file, .{}, Silent{ .want = 2 }));
    try testing.expectEqual(@as(usize, 0), try program.attach(a, &file, .{}, Silent{ .want = 0 }));
    // A private ledger's draw is nobody's to give back: a bind with no ledger returns no charge.
    const roots = try bindRows(a, &file, "SELECT a * b + c AS v FROM 't'");
    try testing.expectEqual(@as(usize, 0), try program.attach(a, &file, .{}, roots));
}

test "a column far out in a wide schema costs the columns a node reads, not the schema's width" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A thousand-term chain over two columns a million and two million places along: dense bit words would be 125 KiB
    // for the first and 250 KiB for the second, per node.
    const terms = 1000;
    const far = try a.create(ast.Expr);
    far.* = .{ .col_ref = .{ .col_idx = 1_000_000, .physical_type = .INT64, .expr_type = .i64 } };
    const farther = try a.create(ast.Expr);
    farther.* = .{ .col_ref = .{ .col_idx = 2_000_000, .physical_type = .INT64, .expr_type = .i64 } };
    var chain = far;
    for (1..terms) |i| {
        const next = try a.create(ast.Expr);
        next.* = .{ .binop = .{
            .op = .add,
            .left = chain,
            .right = if (i % 2 == 0) far else farther,
            .result_type = .i64,
            .depth = @intCast(i + 1),
        } };
        chain = next;
    }
    var ledger: memory.SharedBudget = .{ .limit = 1 << 20 };
    var b = program.Builder.init(a, a, null, false);
    b.budget = &ledger;
    try b.addExpr(chain, .select, 0);
    const prog = try b.finish();
    // Three sets in all ({far}, {farther}, both), however many nodes read them.
    try testing.expect(prog.col_sets.len <= 3);
    try testing.expect(prog.col_pool.len <= 4);
    try testing.expect(prog.charged < 256 * 1024);
    try testing.expectEqual(prog.charged, ledger.used.load(.monotonic));
    const root = prog.roots[0].node;
    try testing.expect(prog.mentions(root, 1_000_000) and prog.mentions(root, 2_000_000));
    try testing.expect(!prog.mentions(root, 999_999));
    // A mark set shorter than the column is left alone.
    var marks: [8]bool = @splat(false);
    prog.markColumns(root, &marks, true);
    try testing.expectEqualSlices(bool, &@as([8]bool, @splat(false)), &marks);
}

test "cannotFail proves fault-free expressions and predicates and refuses fallible ones" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const sql =
        \\SELECT
        \\  x * 2.5 + 1.0 AS f_ok,
        \\  x / 0.0 AS f_div_ok,
        \\  lower(s || t) AS s_ok,
        \\  TRY_CAST(s AS DOUBLE) AS try_ok,
        \\  c * 3000000000 + 1 AS i_ok,
        \\  CASE WHEN a > 0 THEN x ELSE -x END AS case_ok,
        \\  100 // a AS i_div_bad,
        \\  x // 0.0 AS f_intdiv_bad,
        \\  c + 1 AS i32_ovf_bad,
        \\  c * 10000000000 AS i64_wide_ovf_bad,
        \\  a * b AS i64_ovf_bad,
        \\  CAST(s AS DOUBLE) AS cast_bad,
        \\  abs(a) AS abs_bad
        \\FROM 't'
        \\WHERE lower(s) = 'ok' AND x * 2.0 > 1.0
    ;
    var built = try build(a, &file, sql);
    // Before attach: tree walker answers.
    for (built.select[0..6]) |item| try testing.expect(plan_facts.cannotFail(item.expr));
    for (built.select[6..]) |item| try testing.expect(!plan_facts.cannotFail(item.expr));
    try testing.expect(plan_facts.filterCannotFail(built.filter.?));
    // After attach: program props answer identically.
    built.builder.attach(built.prog);
    for (built.select[0..6]) |item| try testing.expect(plan_facts.cannotFail(item.expr));
    for (built.select[6..]) |item| try testing.expect(!plan_facts.cannotFail(item.expr));
    try testing.expect(plan_facts.filterCannotFail(built.filter.?));

    // A fallible WHERE expression is refused.
    const bad_where = try build(a, &file, "SELECT a FROM 't' WHERE 100 // a > 1");
    try testing.expect(!plan_facts.filterCannotFail(bad_where.filter.?));

    // Flipping cannot_fail in the program fails the parity checker.
    var roots: program.RowRoots = undefined;
    var u = try unchecked(a, &file, "SELECT x * 2.5 AS v FROM 't'", &roots);
    u.prog.props.items(.cannot_fail)[u.prog.roots[0].node] = false;
    try expectMismatch(a, &file, &u, roots);
}

test "evalIntRange: checked i128 interval analysis covers arithmetic, //, %, abs, casts, date_part and CASE" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file = try testFile(a);
    // Add a TIMESTAMP_MICROS column `ts` for date_part tests.
    const ts_elem: schema.SchemaElement = .{
        .name = "ts",
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .num_children = null,
        .converted_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } },
    };
    file.schema.items[0].num_children = (file.schema.items[0].num_children orelse 0) + 1;
    try file.schema.append(a, ts_elem);

    const Bounds = struct {
        map: [7]?program.Range = .{ null, null, null, null, null, null, null },
        fn get(self: @This(), ref: ast.ColRef) ?program.Range {
            return if (ref.col_idx < self.map.len) self.map[ref.col_idx] else null;
        }
    };
    var bounds: Bounds = .{};
    // a = col 0 (INT64), b = col 1 (INT64), c = col 2 (INT32)
    bounds.map[0] = .{ .lo = -100, .hi = 250 };
    bounds.map[1] = .{ .lo = 10, .hi = 20 };
    bounds.map[2] = .{ .lo = -50, .hi = 50 };

    const sql =
        \\SELECT
        \\  a // 60 AS r0,
        \\  a // -60 AS r1,
        \\  a % 60 AS r2,
        \\  b % 100 AS r3,
        \\  a + 10 AS r4,
        \\  a - 10 AS r5,
        \\  c * 3 AS r6,
        \\  abs(a) AS r7,
        \\  CAST(c AS SMALLINT) AS r8,
        \\  TRY_CAST(a AS TINYINT) AS r9,
        \\  date_part('hour', ts) AS r10,
        \\  date_part('dow', ts) AS r11,
        \\  date_part('doy', ts) AS r12,
        \\  date_part('year', ts) AS r13,
        \\  CASE WHEN a < 0 THEN -5 WHEN a = 0 THEN NULL ELSE 12 END AS r14,
        \\  CASE WHEN a < 0 THEN a // 0 ELSE 1 END AS r15,
        \\  a // 0 AS r16,
        \\  a % 0 AS r17,
        \\  100 // a AS r18,
        \\  CAST(a AS TINYINT) AS r19
        \\FROM 't'
    ;
    const built = try build(a, &file, sql);
    const expectRange = struct {
        fn check(e: ast.Expr, b_ctx: Bounds, lo: i128, hi: i128) !void {
            const rg = program.evalIntRange(e, b_ctx, Bounds.get) orelse return error.TestUnexpectedResult;
            try testing.expectEqual(lo, rg.lo);
            try testing.expectEqual(hi, rg.hi);
        }
    }.check;

    try expectRange(built.select[0].expr, bounds, -1, 4); // -100//60=-1, 250//60=4
    try expectRange(built.select[1].expr, bounds, -4, 1); // -100//-60=1, 250//-60=-4
    try expectRange(built.select[2].expr, bounds, -59, 59); // [-100,250] % 60
    try expectRange(built.select[3].expr, bounds, 10, 20); // [10,20] % 100
    try expectRange(built.select[4].expr, bounds, -90, 260);
    try expectRange(built.select[5].expr, bounds, -110, 240);
    try expectRange(built.select[6].expr, bounds, -150, 150);
    try expectRange(built.select[7].expr, bounds, 0, 250);
    try expectRange(built.select[8].expr, bounds, -50, 50); // CAST i32 [-50,50] to i16 fits
    try expectRange(built.select[9].expr, bounds, -100, 127); // TRY_CAST [-100,250] to i8 clamps
    try expectRange(built.select[10].expr, bounds, 0, 23);
    try expectRange(built.select[11].expr, bounds, 0, 6);
    try expectRange(built.select[12].expr, bounds, 1, 366);
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[13].expr, bounds, Bounds.get)); // year
    try expectRange(built.select[14].expr, bounds, -5, 12); // CASE with NULL branch
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[15].expr, bounds, Bounds.get)); // CASE branch with // 0
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[16].expr, bounds, Bounds.get)); // // 0
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[17].expr, bounds, Bounds.get)); // % 0
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[18].expr, bounds, Bounds.get)); // 0 in divisor
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[19].expr, bounds, Bounds.get)); // non-lenient CAST overflow

    // Overflow checks in i64 and narrow i32.
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.add, .i64, .{ .lo = std.math.maxInt(i64), .hi = std.math.maxInt(i64) }, .{ .lo = 1, .hi = 1 }));
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.sub, .i64, .{ .lo = std.math.minInt(i64), .hi = std.math.minInt(i64) }, .{ .lo = 1, .hi = 1 }));
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.intdiv, .i64, .{ .lo = std.math.minInt(i64), .hi = 0 }, .{ .lo = -1, .hi = -1 }));
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.intdiv, .i32, .{ .lo = std.math.minInt(i32), .hi = 0 }, .{ .lo = -1, .hi = -1 }));
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.add, .i32, .{ .lo = std.math.maxInt(i32), .hi = std.math.maxInt(i32) }, .{ .lo = 1, .hi = 1 }));
    try testing.expectEqual(@as(?program.Range, null), program.intBinRange(.sub, .u32, .{ .lo = 0, .hi = 10 }, .{ .lo = 1, .hi = 1 }));

    // Missing footer stats: static fallback keeps % 60 tight, while a // 60 spans full INT64.
    const no_bounds: Bounds = .{};
    try expectRange(built.select[2].expr, no_bounds, -59, 59);
    const wide = program.evalIntRange(built.select[0].expr, no_bounds, Bounds.get).?;
    try testing.expect(wide.hi - wide.lo > (1 << 40));
    // abs(a) without footer bounds can hit minInt(i64) -> null.
    try testing.expectEqual(@as(?program.Range, null), program.evalIntRange(built.select[7].expr, no_bounds, Bounds.get));
}
