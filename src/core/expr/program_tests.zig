//! The flat program against the bound tree: sharing, contexts, crossings, order, depth, and the check that stops a
//! query when the two disagree. Trees come from the SQL front end and the binders, as a worker gets them.
const std = @import("std");
const ast = @import("ast.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_parser = @import("../filter/parser.zig");
const parser = @import("parser.zig");
const parser_tests = @import("parser_tests.zig");
const program = @import("program.zig");
const program_check = @import("program_check.zig");
const plan_facts = @import("plan_facts.zig");
const schema = @import("../schema.zig");
const sql_parser = @import("sql_parser.zig");
const sql_names = @import("sql_names.zig");
const builtin = @import("builtin");
const testing = std.testing;

fn quiet(_: []const u8) void {}

fn testFile(a: std.mem.Allocator) !schema.FileMetaData {
    return parser_tests.fakeFile(
        a,
        &.{ "a", "b", "c", "x", "s", "t" },
        &.{ .INT64, .INT64, .INT32, .DOUBLE, .BYTE_ARRAY, .BYTE_ARRAY },
    );
}

/// A statement's select items and WHERE, bound as the engine binds them, and the program built from them.
const Built = struct {
    select: []ast.Expr,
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
    const select = try a.alloc(ast.Expr, items.len);
    for (items, select) |item, *out| out.* = try parser.bindSyntax(a, item.expr, file, null);
    var filter: ?filter_ast.Filter = if (plan.filter) |f| try filter_parser.bindSyntax(a, f, file, null) else null;
    var b = program.Builder.init(a, a, file, true);
    for (select, 0..) |*e, i| try b.addExpr(e, .select, @intCast(i));
    if (filter) |*f| try b.addFilter(f, .filter, 0);
    const prog = try b.finish();
    try program_check.run(a, &b, prog, file);
    return .{ .select = select, .filter = filter, .builder = b, .prog = prog };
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
    try testing.expectEqual(ast.Type.dec, built.select[1].typeOf());
    try testing.expectEqual(ast.Type.f64, built.select[3].typeOf());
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
    // The CASE's condition is a predicate node; its comparison is a leaf of a column and a literal.
    try testing.expect(countTag(prog, .pred_leaf) >= 1);
}

test "a predicate comparison of expressions shares its sides with the select list" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const built = try build(a, &file, "SELECT a * b AS p FROM 't' WHERE a * b > c AND a * b < 100 AND a > 0");
    const prog = built.prog;
    try testing.expectEqual(@as(usize, 1), countOp(prog, .mul));
    try testing.expectEqual(@as(usize, 2), countTag(prog, .pred_expr));
    try testing.expectEqual(@as(usize, 1), countTag(prog, .pred_and));
    try testing.expectEqual(@as(usize, 2), prog.roots.len);
    // The WHERE reads three columns and the select two, as columns of the same program.
    const filter_node = prog.roots[1].node;
    try testing.expect(prog.mentions(filter_node, 0) and prog.mentions(filter_node, 1));
    try testing.expect(prog.mentions(filter_node, 2));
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
    try testing.expectEqual(@as(u32, 31), built.select[0].depth());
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
    try filter_ast.appendExprColumns(built.select[0], &tree_cols, a);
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
    for (built.select, 0..) |e, i| {
        const node = p.roots[i].node;
        try testing.expectEqual(e.typeOf(), switch (p.prop(.kind, node)) {
            .i64 => ast.Type.i64,
            .f64 => ast.Type.f64,
            .str => ast.Type.str,
            .dec => ast.Type.dec,
            .pred => unreachable,
        });
        try testing.expectEqual(e.mayBeNull(), p.prop(.nullable, node));
        try testing.expectEqual(e.depth(), p.prop(.height, node));
    }
    try testing.expectEqual(@as(?ast.IntType, .i64), p.prop(.int, p.roots[0].node));
}

test "the check names the property when a program differs from its tree" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    const sql_saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = sql_saved;
    const plan = (try sql_parser.parseSqlPlan(a, "SELECT a * b + c AS v FROM 't'")).syntax.?;
    var e = try parser.bindSyntax(a, plan.select.?[0].expr, &file, null);
    var b = program.Builder.init(a, a, &file, true);
    try b.addExpr(&e, .select, 0);
    // A property the pass would never produce: the root is claimed to be exact DECIMAL arithmetic.
    b.props.items(.exact)[b.roots.items[0].node] = true;
    const prog = try b.finish();
    try testing.expectError(error.ProgramMismatch, program_check.run(a, &b, prog, &file));
    // Nothing was tied to the tree.
    try testing.expect(e.ref() == null);
}

test "attaching ties each compound node, and the plan-time questions then read the program" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file = try testFile(a);
    var built = try build(a, &file, "SELECT a * b + c AS v, x * 2.5 AS w FROM 't'");
    built.builder.attach(built.prog);
    const v = built.select[0];
    try testing.expect(v.ref() != null);
    try testing.expect(v.binop.left.ref() != null);
    try testing.expect(plan_facts.mentions(v, 0) and plan_facts.mentions(v, 2) and !plan_facts.mentions(v, 3));
    try testing.expect(!plan_facts.exactTree(v)); // INT64 columns under INT64 arithmetic are not DECIMAL arithmetic
    try testing.expect(plan_facts.floatTreeSafe(built.select[1]));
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
    try testing.expectError(error.ProgramUnsupported, again.addExpr(&built.select[0], .select, 0));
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
        const stmts = try sql_parser.parseAll(text.ptr, lp, &msg);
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

test "a failed allocation stops the build and leaves the trees as they were" {
    var trees = std.heap.ArenaAllocator.init(testing.allocator);
    defer trees.deinit();
    const t = trees.allocator();
    const file = try testFile(t);
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = quiet;
    defer sql_parser.diagnostic_fn = saved;
    const sql = "SELECT a * b + c AS v, CASE WHEN a > 1 THEN b ELSE c END AS w FROM 't'";
    const plan = (try sql_parser.parseSqlPlan(t, sql)).syntax.?;
    const items = try t.alloc(ast.SelectItem, plan.select.?.len);
    for (plan.select.?, items) |item, *out| {
        out.* = .{ .expr = try parser.bindSyntax(t, item.expr, &file, null), .alias = item.alias };
    }
    // Fail the first allocation, then the second, and so on, until a build succeeds.
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        var bind = std.heap.ArenaAllocator.init(failing.allocator());
        defer bind.deinit();
        const roots: program_check.RowRoots = .{ .items = items };
        program_check.attach(bind.allocator(), &file, roots, program_check.RowRoots.add) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            for (items) |item| try testing.expect(item.expr.ref() == null);
            continue;
        };
        for (items) |item| try testing.expect(item.expr.ref() != null);
        break;
    }
    try testing.expect(fail_at > 0);
}
