const std = @import("std");
const ast = @import("ast.zig");
const syntax = @import("../expr/syntax.zig");
const in_set = @import("in_set.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const Diag = @import("../diag.zig").Diag;
const ac = @import("parser.zig");
const parse = ac.parse;
const testing = std.testing;
const MAX_GROUP_DEPTH = ac.MAX_GROUP_DEPTH;
const parseSyntax = ac.parseSyntax;
const test_fixtures = @import("../parquet/test_fixtures.zig");
const bindSyntax = ac.bindSyntax;

// Mini synthetic FileMetaData for parser tests. Avoids needing a real
// fixture file just to exercise the parser.
fn synthFileMeta(arena: std.mem.Allocator) !schema.FileMetaData {
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    // Root + 3 columns. Schema is in DFS order; first elem is the root.
    try meta.schema.append(arena, .{
        .type = .BOOLEAN, // root's type is unused
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "root",
        .num_children = 11,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try meta.schema.append(arena, .{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try meta.schema.append(arena, .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "status",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try meta.schema.append(arena, .{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "score",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try meta.schema.append(arena, .{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "d",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .DATE = .{} },
    });
    try meta.schema.append(arena, .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "ts",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } },
    });
    try meta.schema.append(arena, .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 9,
        .repetition_type = .OPTIONAL,
        .name = "dec",
        .num_children = null,
        .scale = 2,
        .precision = 20,
        .field_id = null,
        .converted_type = .DECIMAL,
        .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 20 } },
    });
    const ms: schema.TimeUnit = .{ .MILLIS = .{} };
    const ns: schema.TimeUnit = .{ .NANOS = .{} };
    const temporal = [_]struct { name: []const u8, type: schema.Type, lt: schema.LogicalType }{
        .{ .name = "tsms", .type = .INT64, .lt = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = ms } } },
        .{ .name = "tsns", .type = .INT64, .lt = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = ns } } },
        .{ .name = "tm", .type = .INT32, .lt = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = ms } } },
        .{ .name = "tmn", .type = .INT64, .lt = .{ .TIME = .{ .isAdjustedToUTC = false, .unit = ns } } },
    };
    for (temporal) |t| try meta.schema.append(arena, .{
        .type = t.type,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = t.name,
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = t.lt,
    });
    try meta.schema.append(arena, .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 16,
        .repetition_type = .OPTIONAL,
        .name = "uid",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .UUID = .{} },
    });
    return meta;
}

fn filterDepth(f: ast.Filter) usize {
    return switch (f) {
        .and_filter, .or_filter => |c| blk: {
            var d: usize = 0;
            for (c.children) |child| d = @max(d, filterDepth(child));
            break :blk 1 + d;
        },
        else => 1,
    };
}

test "regression: IN and NOT IN lists of thousands are one node, values in order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    for ([_][]const u8{ " IN (", " NOT IN (" }) |kw| {
        var expr: std.ArrayList(u8) = .empty;
        try expr.print(a, "id{s}", .{kw});
        for (0..8000) |i| try expr.print(a, "{s}{d}", .{ if (i == 0) "" else ", ", i });
        try expr.append(a, ')');
        const f = try parse(a, expr.items, &meta, null);
        try testing.expectEqual(@as(usize, 2), filterDepth(f));
        // Leaves left to right are the list's values.
        var stack: std.ArrayList(ast.Filter) = .empty;
        try stack.append(a, f);
        var next: i32 = 0;
        while (stack.pop()) |n| switch (n) {
            .and_filter, .or_filter => |c| {
                try testing.expect((n == .and_filter) == (kw.len > 5));
                var k = c.children.len;
                while (k > 0) : (k -= 1) try stack.append(a, c.children[k - 1]);
            },
            else => {
                try testing.expectEqual(next, n.int32.value);
                next += 1;
            },
        };
        try testing.expectEqual(@as(i32, 8000), next);
    }
}

test "regression: chains of a hundred thousand ANDs, ORs and NOTs parse flat and evaluate" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    const n_terms = 100_000;

    const ids = [_]i32{ -3, 0, 7, 99_999, 100_000, 5 };
    const cols = [_]eval.Batch.Column{.{ .i32 = .{ .values = &ids } }};
    const lookup = [_]?usize{0};
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = ids.len };

    const Case = struct { join: []const u8, depth: usize, want: []const bool };
    const cases = [_]Case{
        // id >= 0 AND id >= 1 ... AND id >= 99999: only ids of 99999 and up pass.
        .{ .join = " AND ", .depth = 2, .want = &.{ false, false, false, true, true, false } },
        // id = 0 OR id = 1 ... OR id = 99999.
        .{ .join = " OR ", .depth = 2, .want = &.{ false, true, true, true, false, true } },
    };
    for (cases) |case| {
        var expr: std.ArrayList(u8) = .empty;
        for (0..n_terms) |i| try expr.print(a, "{s}id {s} {d}", .{
            if (i == 0) "" else case.join,
            if (std.mem.eql(u8, case.join, " AND ")) ">=" else "=",
            i,
        });
        const f = try parse(a, expr.items, &meta, null);
        try testing.expectEqual(case.depth, filterDepth(f));
        var sel = try selection.SelectionVector.init(a, ids.len);
        try eval.evaluate(f, &batch, &sel, &lookup, a);
        for (case.want, 0..) |w, i| try testing.expectEqual(w, sel.isActive(i));
    }

    // Alternating AND / OR: OR of two-leaf ANDs, three levels.
    var mixed: std.ArrayList(u8) = .empty;
    for (0..n_terms) |i| try mixed.print(a, "{s}id > {d}", .{ if (i == 0) "" else if (i % 2 == 1) " AND " else " OR ", i });
    try testing.expectEqual(@as(usize, 3), filterDepth(try parse(a, mixed.items, &meta, null)));

    // A run of NOTs is its parity: an even one leaves the leaf as it was, an odd one flips it.
    for ([_]usize{ n_terms, n_terms + 1 }) |nots| {
        var expr: std.ArrayList(u8) = .empty;
        for (0..nots) |_| try expr.appendSlice(a, "NOT ");
        try expr.appendSlice(a, "id > 5");
        const f = try parse(a, expr.items, &meta, null);
        try testing.expectEqual(if (nots % 2 == 0) ast.Operator.Gt else ast.Operator.LtEq, f.int32.op);
    }
}

/// `f` with every bound IN set dropped, so it evaluates leaf by leaf.
fn withoutInSets(a: std.mem.Allocator, f: ast.Filter) !ast.Filter {
    return switch (f) {
        inline .and_filter, .or_filter => |c, tag| blk: {
            const children = try a.alloc(ast.Filter, c.children.len);
            for (c.children, children) |child, *n| n.* = try withoutInSets(a, child);
            break :blk @unionInit(ast.Filter, @tagName(tag), .{ .children = children });
        },
        else => f,
    };
}

test "IN lists bound to a set select exactly what their leaves do: nulls, NaN, -0, NOT IN and NOT (IN)" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const n = 777;
    var prng = std.Random.DefaultPrng.init(0x15e7);
    const r = prng.random();
    const ids = try a.alloc(i32, n);
    const strs = try a.alloc([]const u8, n);
    const scores = try a.alloc(f64, n);
    const tss = try a.alloc(i64, n);
    const defs = try a.alloc(u32, n);
    const specials = [_]f64{ 0.0, -0.0, std.math.nan(f64), std.math.inf(f64), 2.5 };
    for (0..n) |i| {
        ids[i] = r.intRangeAtMost(i32, -300, 300);
        strs[i] = try std.fmt.allocPrint(a, "s{d}", .{r.uintLessThan(u32, 400)});
        scores[i] = if (r.boolean())
            specials[r.uintLessThan(usize, specials.len)]
        else
            @floatFromInt(r.intRangeAtMost(i32, -50, 50));
        tss[i] = r.intRangeAtMost(i64, -1 << 40, 1 << 40);
        defs[i] = @intFromBool(r.uintLessThan(u8, 6) != 0);
    }
    for ([_]usize{ 0, 4 }) |k| tss[k] = 123456789;
    const cols = [_]eval.Batch.Column{
        .{ .i32 = .{ .values = ids, .def_levels = defs, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = strs, .def_levels = defs, .max_def = 1, .has_nulls = true } },
        .{ .f64 = .{ .values = scores, .def_levels = defs, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = tss } },
    };
    var lookup: [11]?usize = @splat(null);
    lookup[0] = 0;
    lookup[1] = 1;
    lookup[2] = 2;
    lookup[4] = 3;
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = n };

    var exprs: std.ArrayList([]const u8) = .empty;
    for ([_]usize{ 2, 5, 8, 9, 40, 300, 2000 }) |k| {
        const heads = [_][]const u8{
            "id IN (",         "id NOT IN (", "status IN (",
            "NOT status IN (", "ts IN (",     "ts NOT IN (",
        };
        for (heads) |head| {
            var e: std.ArrayList(u8) = .empty;
            try e.appendSlice(a, head);
            for (0..k) |i| {
                if (i > 0) try e.appendSlice(a, ", ");
                if (head[0] == 's' or head[4] == 's') {
                    try e.print(a, "'s{d}'", .{r.uintLessThan(u32, 500)});
                } else if (head[0] == 't') {
                    try e.print(a, "{d}", .{if (i == 0) 123456789 else r.intRangeAtMost(i64, -1 << 40, 1 << 40)});
                } else {
                    try e.print(a, "{d}", .{r.intRangeAtMost(i32, -400, 400)});
                }
            }
            try e.append(a, ')');
            try exprs.append(a, e.items);
        }
    }
    try exprs.appendSlice(a, &.{
        "score IN (0, 2.5, 7)",
        "score IN (-0.0, nan, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)",
        "score NOT IN (nan, 0, inf, 3, 4, 5, 6, 7, 8, 9, 10, 11)",
        "NOT score IN (-0.0, -inf, 2.5)",
    });
    for (exprs.items) |expr| {
        const f = try parse(a, expr, &meta, null);
        try testing.expect(switch (f) {
            .and_filter, .or_filter => |c| c.in_set != null,
            else => false,
        });
        var want = try selection.SelectionVector.init(a, n);
        var got = try selection.SelectionVector.init(a, n);
        for (0..n) |i| if (i % 5 == 0) {
            want.set(i, false);
            got.set(i, false);
        };
        try eval.evaluate(try withoutInSets(a, f), &batch, &want, &lookup, a);
        try eval.evaluate(f, &batch, &got, &lookup, a);
        if (!std.mem.eql(u64, want.mask, got.mask)) {
            std.debug.print("IN set disagrees with its leaves on: {s}\n", .{expr[0..@min(expr.len, 120)]});
            return error.TestUnexpectedResult;
        }
    }
}

test "IN lists holding literals no stored value can equal bind only their real members" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // `ts` is TIMESTAMP(MICROS): a nanosecond literal binds to the constant `> maxInt` (`<= maxInt` under NOT IN).
    // A set that took the constant's value as a member would match the row holding maxInt.
    const tss = [_]i64{ std.math.maxInt(i64), 2, 3, 5, std.math.minInt(i64), 0 };
    const cols = [_]eval.Batch.Column{.{ .i64 = .{ .values = &tss } }};
    var lookup: [11]?usize = @splat(null);
    lookup[4] = 0;
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = tss.len };
    const sub_us = "'1970-01-01 00:00:00.000000001'";
    const cases = [_]struct { expr: []const u8, bound: bool }{
        .{ .expr = "ts IN (" ++ sub_us ++ ", 1, 2, 3, 4, 5, 6, 7, 8, 9)", .bound = true },
        .{ .expr = "ts NOT IN (" ++ sub_us ++ ", 1, 2, 3, 4, 5, 6, 7, 8, 9)", .bound = true },
        .{ .expr = "NOT ts IN (" ++ sub_us ++ ", 1, 2, 3, 4, 5, 6, 7, 8, 9)", .bound = true },
        .{ .expr = "ts IN (" ++ sub_us ++ ", '1970-01-01 00:00:00.000000002')", .bound = false },
        .{ .expr = "ts NOT IN (" ++ sub_us ++ ", '1970-01-01 00:00:00.000000002')", .bound = false },
    };
    for (cases) |c| {
        const f = try parse(a, c.expr, &meta, null);
        const bound = switch (f) {
            .and_filter, .or_filter => |comp| comp.in_set != null,
            else => false,
        };
        try testing.expectEqual(c.bound, bound);
        var want = try selection.SelectionVector.init(a, tss.len);
        var got = try selection.SelectionVector.init(a, tss.len);
        try eval.evaluate(try withoutInSets(a, f), &batch, &want, &lookup, a);
        try eval.evaluate(f, &batch, &got, &lookup, a);
        try testing.expectEqualSlices(u64, want.mask, got.mask);
        // The maxInt row: only NOT IN keeps it.
        try testing.expectEqual(std.mem.indexOf(u8, c.expr, "NOT") != null, got.isActive(0));
    }
}

test "unsigned IN lists compare stored bits on both lanes, out-of-range literals folded" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var items: std.ArrayList(schema.SchemaElement) = .empty;
    const root: schema.SchemaElement = .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = 2,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try items.append(a, root);
    var u32_elem = root;
    u32_elem.type = .INT32;
    u32_elem.name = "u";
    u32_elem.num_children = null;
    u32_elem.converted_type = .UINT_32;
    try items.append(a, u32_elem);
    var u64_elem = u32_elem;
    u64_elem.type = .INT64;
    u64_elem.name = "w";
    u64_elem.converted_type = null;
    u64_elem.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    try items.append(a, u64_elem);
    const fm: schema.FileMetaData = .{ .version = 1, .schema = items, .num_rows = 0, .created_by = null, .row_groups = .empty };

    const u_vals = [_]i32{ @bitCast(@as(u32, 3_000_000_000)), 1, -1, 7, 0, @bitCast(@as(u32, 4_000_000_000)) };
    const w_vals = [_]i64{ @bitCast(@as(u64, std.math.maxInt(u64))), 1, -1, 7, 0, 99 };
    const cols = [_]eval.Batch.Column{ .{ .i32 = .{ .values = &u_vals } }, .{ .i64 = .{ .values = &w_vals } } };
    const lookup = [_]?usize{ 0, 1 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = u_vals.len };
    for ([_][]const u8{
        "u IN (3000000000, 1, -1, 2, 3, 4, 5, 6, 8, 9, 4294967296)",
        "u NOT IN (3000000000, 1, -1, 2, 3, 4, 5, 6, 8, 9, 4294967296)",
        "w IN (18446744073709551615, 1, -1, 2, 3, 4, 5, 6, 8, 9, 18446744073709551616)",
        "NOT w IN (18446744073709551615, 1, 2, 3, 4, 5, 6, 8, 9, 11, 12, 13)",
    }) |expr| {
        const f = try parse(a, expr, &fm, null);
        try testing.expect(switch (f) {
            .and_filter, .or_filter => |c| c.in_set != null,
            else => false,
        });
        var want = try selection.SelectionVector.init(a, u_vals.len);
        var got = try selection.SelectionVector.init(a, u_vals.len);
        try eval.evaluate(try withoutInSets(a, f), &batch, &want, &lookup, a);
        try eval.evaluate(f, &batch, &got, &lookup, a);
        try testing.expectEqualSlices(u64, want.mask, got.mask);
    }
}

test "regression: a UUID literal binds to the 16 bytes the column stores" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const want = [16]u8{
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
        0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00,
    };
    for ([_][]const u8{
        "uid = '550e8400-e29b-41d4-a716-446655440000'",
        "uid = '550E8400E29B41D4A716446655440000'",
        "uid IN ('550e8400-e29b-41d4-a716-446655440000')",
    }) |expr| {
        const f = try parse(a, expr, &meta, null);
        try testing.expectEqualSlices(u8, &want, f.string.value);
        try testing.expect(f.string.stored);
    }
    for ([_][]const u8{
        "uid = '550e8400-e29b-41d4-a716-44665544000'",
        "uid = '550e8400e-29b-41d4-a716-446655440000'",
        "uid = '550e8400-e29b-41d4-a716-44665544000g'",
        "uid = 'abc'",
    }) |expr| try testing.expectError(error.BadValue, parse(a, expr, &meta, null));
}

test "parse simple int equality" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "id=42", &meta, null);
    try testing.expectEqual(@as(usize, 0), f.int32.col_idx);
    try testing.expectEqual(ast.Operator.Eq, f.int32.op);
    try testing.expectEqual(@as(i32, 42), f.int32.value);
}

test "parse compares an integer column with a fraction or an out-of-range integer exactly" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const max32 = std.math.maxInt(i32);
    const cases = [_]struct { text: []const u8, op: ast.Operator, value: i32 }{
        // `id` is INT32. A fraction: no value equals it, a bound moves to the integer below it.
        .{ .text = "id > 5.5", .op = .Gt, .value = 5 },
        .{ .text = "id >= 5.5", .op = .Gt, .value = 5 },
        .{ .text = "id < 5.5", .op = .LtEq, .value = 5 },
        .{ .text = "id <= -5.5", .op = .LtEq, .value = -6 },
        .{ .text = "id > -5.5", .op = .Gt, .value = -6 },
        .{ .text = "id = 5.5", .op = .Gt, .value = max32 },
        .{ .text = "id <> 5.5", .op = .LtEq, .value = max32 },
        .{ .text = "id = 5.0", .op = .Eq, .value = 5 },
        // Past the type: `id < 3000000000` holds for every value, `id > 3000000000` for none.
        .{ .text = "id < 3000000000", .op = .LtEq, .value = max32 },
        .{ .text = "id > 3000000000", .op = .Gt, .value = max32 },
        .{ .text = "id > -3000000000", .op = .LtEq, .value = max32 },
        // A digit separator between digits, as `parseInt` read it.
        .{ .text = "id > 1_000", .op = .Gt, .value = 1000 },
        .{ .text = "id < 1_000.5", .op = .LtEq, .value = 1000 },
        // An exponent is a DOUBLE and DuckDB compares the column as one: the literal's floor, and a fraction as above.
        .{ .text = "id > 1e0", .op = .Gt, .value = 1 },
        .{ .text = "id = -1e0", .op = .Eq, .value = -1 },
        .{ .text = "id = 1E1", .op = .Eq, .value = 10 },
        .{ .text = "id < 2.5e0", .op = .LtEq, .value = 2 },
        .{ .text = "id > 1e-7", .op = .Gt, .value = 0 },
        .{ .text = "id = 1e-7", .op = .Gt, .value = max32 },
        .{ .text = "id < 1e10", .op = .LtEq, .value = max32 },
        .{ .text = "id > 1e10", .op = .Gt, .value = max32 },
        .{ .text = "id > 1e300", .op = .Gt, .value = max32 },
        // Past the double range a literal is infinity, as DuckDB reads `1e400`: every value is below it.
        .{ .text = "id < 1e400", .op = .LtEq, .value = max32 },
        .{ .text = "id > 1e400", .op = .Gt, .value = max32 },
        .{ .text = "id > -1e400", .op = .LtEq, .value = max32 },
    };
    for (cases) |c| {
        const f = try parse(a, c.text, &meta, null);
        try expectLeaf(i32, f, c.op, c.value);
    }
    for ([_][]const u8{ "id > 1e", "id > 1e+", "id > e5", "id > 1__0", "id > _10", "id > 10_", "id > 5.5.5", "id > 5x" }) |text|
        try testing.expectError(error.BadValue, parse(a, text, &meta, null));
}

test "parse string less-than" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "status<active", &meta, null);
    try testing.expectEqual(@as(usize, 1), f.string.col_idx);
    try testing.expectEqual(ast.Operator.Lt, f.string.op);
    try testing.expectEqualStrings("active", f.string.value);
}

test "parse strips quotes from string literals (sql-style + back-compat)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // SQL-style single + double quotes both strip to the bare value.
    const single = try parse(a, "status = 'active'", &meta, null);
    try testing.expectEqualStrings("active", single.string.value);
    const double = try parse(a, "status = \"active\"", &meta, null);
    try testing.expectEqualStrings("active", double.string.value);
    // Bare/unquoted literal still works (original syntax).
    const bare = try parse(a, "status = active", &meta, null);
    try testing.expectEqualStrings("active", bare.string.value);
}

test "regression: a string column compares only with one literal, never a column or an expression read as text" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const refused = [_][]const u8{
        "status = id",
        "status <> \"id\"",
        "status = 'ab' || 'c'",
        "status = upper('abc')",
        "status LIKE 'a%' ESCAPE '!'",
        "status NOT LIKE 'a%' ESCAPE '!'",
        "status LIKE id",
        "status IN ('a', id)",
        "status BETWEEN 'a' AND score",
        "status = 'a' 'b'",
    };
    for (refused) |text| {
        var diag: Diag = .{};
        try testing.expectError(error.BadValue, parse(a, text, &meta, &diag));
        try testing.expect(diag.detail == .non_literal_value);
        try testing.expectEqualStrings("status", diag.column.get());
    }
    try testing.expectEqualStrings("it's", (try parse(a, "status = 'it''s'", &meta, null)).string.value);
    try testing.expectEqualStrings("a || b", (try parse(a, "status = 'a || b'", &meta, null)).string.value);
    try testing.expectEqualStrings("n1", (try parse(a, "status LIKE 'n1%'", &meta, null)).like.operand);
}

test "regression: DECIMAL literals bind exactly at the column's scale, a fraction it cannot hold by floor" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const Case = struct { text: []const u8, op: ast.Operator, value: i128 };
    const max = std.math.maxInt(i128);
    const cases = [_]Case{
        // `dec` is DECIMAL(20,2): unscaled hundredths, exact past 2^53 where f64 is not.
        .{ .text = "dec = 90071992547409.93", .op = .Eq, .value = 9007199254740993 },
        .{ .text = "dec > 1.5e1", .op = .Gt, .value = 1500 },
        .{ .text = "dec <= -0.07", .op = .LtEq, .value = -7 },
        .{ .text = "dec > 1.005", .op = .Gt, .value = 100 },
        .{ .text = "dec >= 1.005", .op = .Gt, .value = 100 },
        .{ .text = "dec < 1.005", .op = .LtEq, .value = 100 },
        .{ .text = "dec < -1.005", .op = .LtEq, .value = -101 },
        .{ .text = "dec >= -0.001", .op = .Gt, .value = -1 },
        .{ .text = "dec >= 25e-3", .op = .Gt, .value = 2 },
        .{ .text = "dec = 0.000", .op = .Eq, .value = 0 },
        .{ .text = "dec >= 1_000.2_5", .op = .GtEq, .value = 100025 },
        // No stored value equals an inexact literal; past every value, the order alone decides.
        .{ .text = "dec = 1.005", .op = .Gt, .value = max },
        .{ .text = "dec <> 1.005", .op = .LtEq, .value = max },
        .{ .text = "dec < 1e50", .op = .LtEq, .value = max },
        .{ .text = "dec > 1e50", .op = .Gt, .value = max },
        .{ .text = "dec > -1e50", .op = .LtEq, .value = max },
        .{ .text = "dec = -1e50", .op = .Gt, .value = max },
    };
    for (cases) |c| {
        const f = try parse(a, c.text, &meta, null);
        try testing.expectEqual(c.op, f.decimal.op);
        try testing.expectEqual(c.value, f.decimal.value);
        try testing.expect(!f.decimal.stored);
    }
    const bad = [_][]const u8{ "dec = 1.2.3", "dec = 1e", "dec = abc", "dec = .", "dec = nan", "dec = 1x", "dec = _" };
    for (bad ++ [_][]const u8{"dec = 1__0"}) |text| {
        try testing.expectError(error.BadValue, parse(a, text, &meta, null));
    }
}

test "a DECIMAL against a SQL DOUBLE keeps its leaf up to 15 digits, whose statistics prune" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    // `dec` is DECIMAL(20,2), so 1e13 is the first number of 16 digits in hundredths.
    for ([_]struct { []const u8, ?i128 }{
        .{ "5e2", 50_000 },
        .{ "-5e2", -50_000 },
        .{ "5.001e0", 500 },
        .{ "9.99999999999999e12", 999_999_999_999_999 },
        .{ "1e13", null },
        .{ "-1e13", null },
        .{ "1e300", null },
    }) |c| {
        const f = try bindSyntax(a, .{ .comparison = .{
            .operand = .{ .column = "dec" },
            .op = .LtEq,
            .value = .{ .sql_number = c[0] },
        } }, &meta, null);
        if (c[1]) |units| try testing.expectEqual(units, f.decimal.value) else try testing.expect(f == .expr);
    }
}

test "make_date(c) compares the DATE an integer column counts, on its stored days" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    const ints = [_]struct { name: []const u8, type: schema.Type, lt: ?schema.LogicalType }{
        .{ .name = "u16", .type = .INT32, .lt = .{ .INTEGER = .{ .bitWidth = 16, .isSigned = false } } },
        .{ .name = "u32", .type = .INT32, .lt = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } } },
        .{ .name = "big", .type = .INT64, .lt = null },
    };
    meta.schema.items[0].num_children.? += ints.len;
    for (ints) |t| try meta.schema.append(a, .{
        .type = t.type,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = t.name,
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = t.lt,
    });

    const signed = try parse(a, "make_date(id) >= '2013-07-01'", &meta, null);
    try testing.expectEqual(ast.Operator.GtEq, signed.int32.op);
    try testing.expectEqual(@as(i32, 15887), signed.int32.value);
    try testing.expect(signed.int32.stored);
    // An unsigned column compares in its own lane, as `u16 <= 15917` would.
    const unsigned = try parse(a, "MAKE_DATE( u16 ) <= '2013-07-31'", &meta, null);
    try testing.expectEqual(ast.Operator.LtEq, unsigned.uint64.op);
    try testing.expectEqual(@as(u64, 15917), unsigned.uint64.value);
    // The literal is cast to DATE, as DuckDB casts it: its time of day is dropped, before the epoch too.
    const noon = try parse(a, "make_date(id) = '2013-07-01 12:00:00'", &meta, null);
    try testing.expectEqual(ast.Operator.Eq, noon.int32.op);
    try testing.expectEqual(@as(i32, 15887), noon.int32.value);
    const before_epoch = try parse(a, "make_date(id) < '1969-12-31T23:00:00'", &meta, null);
    try testing.expectEqual(@as(i32, -1), before_epoch.int32.value);
    const between = try parse(a, "make_date(u16) BETWEEN '2013-07-01' AND '2013-07-31'", &meta, null);
    try testing.expectEqual(@as(usize, 2), between.and_filter.children.len);
    const in_list = try parse(a, "make_date(u16) IN ('2013-07-01', '2013-07-02')", &meta, null);
    try testing.expect(in_list.or_filter.in_set != null);
    try testing.expectEqual(@as(usize, 0), (try parse(a, "make_date(id) = NULL", &meta, null)).or_filter.children.len);

    // DuckDB's make_date takes an INTEGER: no UINTEGER, BIGINT, DATE or string, and no other function binds.
    for ([_][]const u8{
        "make_date(u32) = '2013-07-01'", "make_date(big) = '2013-07-01'",
        "make_date(d) = '2013-07-01'",   "make_date(status) = '2013-07-01'",
    }) |src|
        try testing.expectError(error.UnsupportedType, parse(a, src, &meta, null));
    try testing.expectError(error.BadOperator, parse(a, "abs(id) = 1", &meta, null));
    try testing.expectError(error.BadValue, parse(a, "make_date(id) = 'July'", &meta, null));
}

test "parse DATE/TIMESTAMP literals → epoch ints" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // DATE 'YYYY-MM-DD' → days since epoch (2024-01-01 = 19723).
    const fd = try parse(a, "d >= '2024-01-01'", &meta, null);
    try testing.expectEqual(ast.Operator.GtEq, fd.int32.op);
    try testing.expectEqual(@as(i32, 19723), fd.int32.value);
    // Epoch day 0 = 1970-01-01.
    try testing.expectEqual(@as(i32, 0), (try parse(a, "d = '1970-01-01'", &meta, null)).int32.value);
    // Bare integer still works (raw epoch days).
    try testing.expectEqual(@as(i32, 100), (try parse(a, "d = 100", &meta, null)).int32.value);

    // TIMESTAMP (micros) → micros since epoch.
    // 2024-01-01 00:00:00 UTC = 19723*86400 s = 1_704_067_200_000_000 us.
    const ft = try parse(a, "ts < '2024-01-01 00:00:00'", &meta, null);
    try testing.expectEqual(@as(i64, 1_704_067_200_000_000), ft.int64.value);
    // Date-only literal on a timestamp column → midnight.
    const day = try parse(a, "ts = '2024-01-01'", &meta, null);
    try testing.expectEqual(@as(i64, 1_704_067_200_000_000), day.int64.value);
    // Fractional seconds (micros precision).
    const frac = try parse(a, "ts = '2024-01-01 00:00:00.5'", &meta, null);
    try testing.expectEqual(@as(i64, 1_704_067_200_000_000 + 500_000), frac.int64.value);
}

fn expectLeaf(comptime T: type, f: ast.Filter, op: ast.Operator, value: T) !void {
    const leaf = switch (T) {
        i32 => f.int32,
        i64 => f.int64,
        else => @compileError("int lanes only"),
    };
    try testing.expectEqual(op, leaf.op);
    try testing.expectEqual(value, leaf.value);
}

test "parse binds temporal literals finer than the column's unit exactly" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    const max64 = std.math.maxInt(i64);
    const max32 = std.math.maxInt(i32);
    const ms: i64 = 1_704_067_200_000; // 2024-01-01 00:00:00 in each unit
    const us: i64 = ms * 1_000;
    const ns: i64 = us * 1_000;

    // 99.5 ms on a millisecond column: one-sided ops round toward the side that keeps the answer.
    try expectLeaf(i64, try parse(a, "tsms >= '2024-01-01 00:00:00.0995'", &meta, null), .Gt, ms + 99);
    try expectLeaf(i64, try parse(a, "tsms > '2024-01-01 00:00:00.0995'", &meta, null), .Gt, ms + 99);
    try expectLeaf(i64, try parse(a, "tsms < '2024-01-01 00:00:00.0995'", &meta, null), .LtEq, ms + 99);
    try expectLeaf(i64, try parse(a, "tsms <= '2024-01-01 00:00:00.0995'", &meta, null), .LtEq, ms + 99);
    // `=` against an unrepresentable value matches nothing, `!=` every non-null row.
    try expectLeaf(i64, try parse(a, "tsms = '2024-01-01 00:00:00.0995'", &meta, null), .Gt, max64);
    try expectLeaf(i64, try parse(a, "tsms != '2024-01-01 00:00:00.0995'", &meta, null), .LtEq, max64);
    try expectLeaf(i64, try parse(a, "NOT tsms = '2024-01-01 00:00:00.0995'", &meta, null), .LtEq, max64);
    // Trailing zeros are still exact.
    try expectLeaf(i64, try parse(a, "tsms >= '2024-01-01 00:00:00.09900'", &meta, null), .GtEq, ms + 99);
    try expectLeaf(i64, try parse(a, "tsms = '2024-01-01T00:00:00.099'", &meta, null), .Eq, ms + 99);
    // Before the epoch the stored value still floors: -0.5 ms lies between -1 and 0.
    try expectLeaf(i64, try parse(a, "tsms >= '1969-12-31 23:59:59.9995'", &meta, null), .Gt, -1);
    try expectLeaf(i64, try parse(a, "tsms < '1969-12-31 23:59:59.9995'", &meta, null), .LtEq, -1);

    try expectLeaf(i64, try parse(a, "ts >= '2024-01-01 00:00:00.0000015'", &meta, null), .Gt, us + 1);
    try expectLeaf(i64, try parse(a, "ts = '2024-01-01 00:00:00.000001'", &meta, null), .Eq, us + 1);

    // Digits past the ninth: nonzero ones make the literal inexact even at nanosecond resolution.
    try expectLeaf(i64, try parse(a, "tsns >= '2024-01-01 00:00:00.0000000015'", &meta, null), .Gt, ns + 1);
    try expectLeaf(i64, try parse(a, "tsns <= '2024-01-01 00:00:00.0000000015'", &meta, null), .LtEq, ns + 1);
    try expectLeaf(i64, try parse(a, "tsns = '2024-01-01 00:00:00.000000001000'", &meta, null), .Eq, ns + 1);
    try expectLeaf(i64, try parse(a, "tsms >= '2024-01-01 00:00:00.0990000001'", &meta, null), .Gt, ms + 99);
    // Past the i64 nanosecond range (year 2262): every row compares the same way, no overflow.
    try expectLeaf(i64, try parse(a, "tsns >= '2500-01-01'", &meta, null), .Gt, max64);
    try expectLeaf(i64, try parse(a, "tsns < '2500-01-01'", &meta, null), .LtEq, max64);
    try expectLeaf(i64, try parse(a, "tsns > '1600-01-01'", &meta, null), .LtEq, max64);
    try expectLeaf(i64, try parse(a, "tsns <= '1600-01-01'", &meta, null), .Gt, max64);

    // A DATE casts a date-time literal to DATE, as DuckDB does, dropping the time of day, before the epoch too.
    try expectLeaf(i32, try parse(a, "d >= '2024-01-01 12:00:00'", &meta, null), .GtEq, 19723);
    try expectLeaf(i32, try parse(a, "d < '2024-01-01 12:00:00'", &meta, null), .Lt, 19723);
    try expectLeaf(i32, try parse(a, "d = '2024-01-01 00:00:00.000000001'", &meta, null), .Eq, 19723);
    try expectLeaf(i32, try parse(a, "d = '2024-01-01 00:00:00'", &meta, null), .Eq, 19723);
    try expectLeaf(i32, try parse(a, "d = '1969-12-31 23:00:00'", &meta, null), .Eq, -1);

    // TIME32 (millis, INT32) and TIME64 (nanos, INT64).
    try expectLeaf(i32, try parse(a, "tm >= '00:01:40.0005'", &meta, null), .Gt, 100_000);
    try expectLeaf(i32, try parse(a, "tm = '00:01:40'", &meta, null), .Eq, 100_000);
    try expectLeaf(i32, try parse(a, "tm != '00:01:40.0005'", &meta, null), .LtEq, max32);
    try expectLeaf(i32, try parse(a, "tm < 100000", &meta, null), .Lt, 100_000);
    try expectLeaf(i64, try parse(a, "tmn < '00:00:01.0000000001'", &meta, null), .LtEq, 1_000_000_000);
    try expectLeaf(i64, try parse(a, "tmn > '23:59:59.999999999'", &meta, null), .Gt, 86_399_999_999_999);

    // BETWEEN and IN bind each bound/element the same way.
    const btw = try parse(a, "tsms BETWEEN '2024-01-01 00:00:00.0005' AND '2024-01-01 00:00:00.0105'", &meta, null);
    try expectLeaf(i64, btw.and_filter.children[0], .Gt, ms);
    try expectLeaf(i64, btw.and_filter.children[1], .LtEq, ms + 10);
    const in = try parse(a, "tsms IN ('2024-01-01 00:00:00.0995', '2024-01-01 00:00:00.100')", &meta, null);
    try expectLeaf(i64, in.or_filter.children[0], .Gt, max64);
    try expectLeaf(i64, in.or_filter.children[1], .Eq, ms + 100);
    const nin = try parse(a, "tsms NOT IN ('2024-01-01 00:00:00.0995', '2024-01-01 00:00:00.100')", &meta, null);
    try expectLeaf(i64, nin.and_filter.children[0], .LtEq, max64);
    try expectLeaf(i64, nin.and_filter.children[1], .NotEq, ms + 100);

    // Malformed literals fail loudly instead of binding something nearby.
    const bad = [_][]const u8{
        "tm >= '24:00:00'",            "tm >= '00:60:00'",         "tm >= '00:00:00.'",
        "tm >= '00:00:00.5x'",         "d >= '2023-02-29'",        "d >= '2024-04-31'",
        "ts >= '2024-01-01 +1:00:00'", "ts >= '2024-01-01 00:00'", "d >= '2024-1x-01'",
    };
    for (bad) |e| try testing.expectError(error.BadValue, parse(a, e, &meta, null));
}

test "parse IN / NOT IN / NOT" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // id IN (1, 2, 3) → (id=1 OR (id=2 OR id=3)), balanced
    const f = try parse(a, "id IN (1, 2, 3)", &meta, null);
    try testing.expect(f == .or_filter);
    try testing.expectEqual(@as(i32, 1), f.or_filter.children[0].int32.value);
    try testing.expectEqual(ast.Operator.Eq, f.or_filter.children[0].int32.op);
    try testing.expectEqual(@as(i32, 2), f.or_filter.children[1].int32.value);
    try testing.expectEqual(@as(i32, 3), f.or_filter.children[2].int32.value);

    // id NOT IN (1, 2) → (id!=1 AND id!=2)
    const fni = try parse(a, "id NOT IN (1, 2)", &meta, null);
    try testing.expect(fni == .and_filter);
    try testing.expectEqual(ast.Operator.NotEq, fni.and_filter.children[0].int32.op);
    try testing.expectEqual(ast.Operator.NotEq, fni.and_filter.children[1].int32.op);

    // string IN with quotes
    const fs = try parse(a, "status IN ('active', 'idle')", &meta, null);
    try testing.expect(fs == .or_filter);
    try testing.expectEqualStrings("active", fs.or_filter.children[0].string.value);
    try testing.expectEqualStrings("idle", fs.or_filter.children[1].string.value);

    // NOT id > 5 → id <= 5
    const fnot = try parse(a, "NOT id > 5", &meta, null);
    try testing.expectEqual(ast.Operator.LtEq, fnot.int32.op);
    try testing.expectEqual(@as(i32, 5), fnot.int32.value);

    // NOT score BETWEEN 1 AND 2 → De Morgan → (score < 1 OR score > 2)
    const fb = try parse(a, "NOT score BETWEEN 1 AND 2", &meta, null);
    try testing.expect(fb == .or_filter);
    try testing.expectEqual(ast.Operator.Lt, fb.or_filter.children[0].double.op);
    try testing.expectEqual(ast.Operator.Gt, fb.or_filter.children[1].double.op);
}

test "parse double >=" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "score>=0.5", &meta, null);
    try testing.expectEqual(ast.Operator.GtEq, f.double.op);
    try testing.expectApproxEqAbs(@as(f64, 0.5), f.double.value, 1e-9);
}

test "parse AND composite" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "id>10 AND status=active", &meta, null);
    try testing.expect(f == .and_filter);
    try testing.expectEqual(@as(usize, 0), f.and_filter.children[0].int32.col_idx);
    try testing.expectEqual(ast.Operator.Gt, f.and_filter.children[0].int32.op);
    try testing.expectEqualStrings("active", f.and_filter.children[1].string.value);
}

test "parse OR has lower precedence than AND" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // Should bind as: status=error OR (id>=1000 AND score=1.5)
    // In our shape that's an or_filter whose right is an and_filter.
    const f = try parse(a, "status=error OR id>=1000 AND score=1.5", &meta, null);
    try testing.expect(f == .or_filter);
    try testing.expect(f.or_filter.children[1] == .and_filter);
}

test "parse rejects unknown column" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    try testing.expectError(error.UnknownColumn, parse(a, "missing=1", &meta, null));
}

test "parse rejects unsupported syntax with specific errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    try testing.expectError(error.UnbalancedParentheses, parse(a, "(id > 1 OR id < 5", &meta, null));
    try testing.expectError(error.UnbalancedParentheses, parse(a, "id > 1) OR (id < 5", &meta, null));
    try testing.expectError(error.EmptyExpr, parse(a, "id > 1 AND ()", &meta, null));
    // A quote that never closes is an error, never a literal that swallows or splits the rest.
    try testing.expectError(error.UnterminatedString, parse(a, "status = 'O\\'Reilly' AND id = 1", &meta, null));
    try testing.expectError(error.UnterminatedString, parse(a, "status = 'abc", &meta, null));
    try testing.expectError(error.UnterminatedString, parse(a, "\"status = 1", &meta, null));
    // What parentheses remain inside a leaf are no grouping this grammar has.
    try testing.expectError(error.BadOperator, parse(a, "(id + 1) = 2", &meta, null));
    // LIKE on a non-string column is a clear error.
    try testing.expectError(error.UnsupportedType, parse(a, "id LIKE '5%'", &meta, null));

    var deep: std.ArrayList(u8) = .empty;
    for (0..MAX_GROUP_DEPTH) |_| try deep.appendSlice(a, "(");
    try deep.appendSlice(a, "id > 1");
    for (0..MAX_GROUP_DEPTH) |_| try deep.appendSlice(a, ")");
    _ = try parse(a, deep.items, &meta, null);
    const deeper = try std.fmt.allocPrint(a, "NOT ({s})", .{deep.items});
    try testing.expectError(error.FilterTooDeep, parse(a, deeper, &meta, null));
}

test "parse groups with parentheses, quotes and NOT as SQL does" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // `(a OR b) AND c` keeps the OR beneath the AND.
    const f = try parse(a, "(id = 1 OR id = 2) AND status = 'a'", &meta, null);
    try testing.expect(f == .and_filter);
    try testing.expect(f.and_filter.children[0] == .or_filter);
    // Keywords and operators inside quotes are the value's, and a doubled quote is one quote.
    const q = try parse(a, "status = 'x OR y AND z' OR status = 'it''s' OR status = 'a<b'", &meta, null);
    try testing.expectEqual(@as(usize, 3), q.or_filter.children.len);
    try testing.expectEqualStrings("x OR y AND z", q.or_filter.children[0].string.value);
    try testing.expectEqualStrings("it's", q.or_filter.children[1].string.value);
    try testing.expectEqualStrings("a<b", q.or_filter.children[2].string.value);
    const in_quotes = try parse(a, "status IN ('a,b', 'c) OR (d')", &meta, null);
    try testing.expectEqualStrings("a,b", in_quotes.or_filter.children[0].string.value);
    try testing.expectEqualStrings("c) OR (d", in_quotes.or_filter.children[1].string.value);
    // NOT applies to the group: De Morgan, not to its first leaf.
    const n = try parse(a, "NOT (id = 1 AND status = 'a')", &meta, null);
    try testing.expect(n == .or_filter);
    try testing.expectEqual(ast.Operator.NotEq, n.or_filter.children[0].int32.op);
    // Lower-case keywords split as upper-case ones do.
    const lc = try parse(a, "id = 1 or not (id = 2 and id = 3)", &meta, null);
    try testing.expect(lc == .or_filter);
    // NOT BETWEEN is the complement of BETWEEN's range.
    const nb = try parse(a, "id NOT BETWEEN 2 AND 4", &meta, null);
    try testing.expect(nb == .or_filter);
    try testing.expectEqual(ast.Operator.Lt, nb.or_filter.children[0].int32.op);
    try testing.expectEqual(ast.Operator.Gt, nb.or_filter.children[1].int32.op);
}

/// Three-valued truth of a generated predicate for one row: null is UNKNOWN.
const Tri = ?bool;

fn triAnd(x: Tri, y: Tri) Tri {
    if (x == false or y == false) return false;
    if (x == null or y == null) return null;
    return true;
}

fn triOr(x: Tri, y: Tri) Tri {
    if (x == true or y == true) return true;
    if (x == null or y == null) return null;
    return false;
}

fn triNot(x: Tri) Tri {
    return if (x) |v| !v else null;
}

const GenRow = struct { id: ?i32, status: ?[]const u8 };

/// Writes a random predicate over `id` and `status` to `out` and returns its truth for each of `rows`.
fn genPredicate(
    a: std.mem.Allocator,
    rand: std.Random,
    out: *std.ArrayList(u8),
    rows: []const GenRow,
    depth: u32,
) ![]Tri {
    const truth = try a.alloc(Tri, rows.len);
    const kw = struct {
        fn word(r: std.Random, upper: []const u8, lower: []const u8) []const u8 {
            return if (r.boolean()) upper else lower;
        }
    };
    const pick = if (depth >= 4) rand.uintLessThan(u8, 9) else rand.uintLessThan(u8, 13);
    switch (pick) {
        0...8 => {
            const v: i32 = rand.uintLessThan(u8, 4);
            const w: i32 = v + rand.uintLessThan(u8, 3);
            const strs = [_][]const u8{ "a", "it''s", "x OR y", "b" };
            const vals = [_][]const u8{ "a", "it's", "x OR y", "b" };
            const s = rand.uintLessThan(usize, strs.len);
            switch (pick) {
                0 => try out.print(a, "id = {d}", .{v}),
                1 => try out.print(a, "id != {d}", .{v}),
                2 => try out.print(a, "id < {d}", .{v}),
                3 => try out.print(a, "id {s} ({d}, {d})", .{ kw.word(rand, "IN", "in"), v, w }),
                4 => try out.print(a, "id NOT IN ({d}, {d})", .{ v, w }),
                5 => try out.print(a, "id {s} {d} {s} {d}", .{ kw.word(rand, "BETWEEN", "between"), v, kw.word(rand, "AND", "and"), w }),
                6 => try out.print(a, "id {s}", .{kw.word(rand, "IS NULL", "IS NOT NULL")}),
                7 => try out.print(a, "status = '{s}'", .{strs[s]}),
                8 => try out.print(a, "status LIKE '%{s}%'", .{strs[s][0..1]}),
                else => unreachable,
            }
            const is_null_kw = pick == 6 and std.mem.endsWith(u8, out.items, "IS NULL");
            for (rows, truth) |row, *t| t.* = switch (pick) {
                0 => if (row.id) |x| x == v else null,
                1 => if (row.id) |x| x != v else null,
                2 => if (row.id) |x| x < v else null,
                3 => if (row.id) |x| x == v or x == w else null,
                4 => if (row.id) |x| x != v and x != w else null,
                5 => if (row.id) |x| x >= v and x <= w else null,
                6 => if (is_null_kw) row.id == null else row.id != null,
                7 => if (row.status) |x| std.mem.eql(u8, x, vals[s]) else null,
                8 => if (row.status) |x| std.mem.indexOf(u8, x, vals[s][0..1]) != null else null,
                else => unreachable,
            };
        },
        9 => {
            try out.appendSlice(a, kw.word(rand, "NOT ", "not "));
            try out.appendSlice(a, "(");
            const inner = try genPredicate(a, rand, out, rows, depth + 1);
            try out.appendSlice(a, ")");
            for (inner, truth) |x, *t| t.* = triNot(x);
        },
        else => {
            const conj = pick != 12;
            const n = 2 + rand.uintLessThan(usize, 2);
            try out.appendSlice(a, "(");
            for (0..n) |k| {
                if (k > 0) try out.appendSlice(a, if (conj) kw.word(rand, " AND ", " and ") else kw.word(rand, " OR ", " or "));
                const part = try genPredicate(a, rand, out, rows, depth + 1);
                for (part, truth) |x, *t| t.* = if (k == 0) x else if (conj) triAnd(t.*, x) else triOr(t.*, x);
            }
            try out.appendSlice(a, ")");
        },
    }
    return truth;
}

test "a NULL in an IN list matches nothing and leaves NOT IN true for no row, under any NOT" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    const ids = [_]i32{ 1, 2, 5, 0 };
    const id_def = [_]u32{ 1, 1, 1, 0 };
    const strs = [_][]const u8{ "foo", "NULL", "bar", "" };
    const cols = [_]eval.Batch.Column{
        .{ .i32 = .{ .values = &ids, .def_levels = &id_def, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = &strs } },
    };
    const lookup = [_]?usize{ 0, 1 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = ids.len };
    const Case = struct { filter: []const u8, want: [4]bool };
    const cases = [_]Case{
        .{ .filter = "id IN (1, NULL, 5)", .want = .{ true, false, true, false } },
        .{ .filter = "id NOT IN (1, NULL)", .want = .{ false, false, false, false } },
        .{ .filter = "NOT (id IN (1, NULL))", .want = .{ false, false, false, false } },
        .{ .filter = "NOT (id NOT IN (1, NULL))", .want = .{ true, false, false, false } },
        .{ .filter = "id IN (NULL) OR id = 2", .want = .{ false, true, false, false } },
        .{ .filter = "id = NULL OR NOT (id != NULL)", .want = .{ false, false, false, false } },
        // On a string column, NULL is the NULL literal, never the text 'NULL'.
        .{ .filter = "status NOT IN ('foo', NULL)", .want = .{ false, false, false, false } },
        .{ .filter = "status IN ('NULL', null)", .want = .{ false, true, false, false } },
    };
    for (cases) |case| {
        const f = try parse(a, case.filter, &meta, null);
        var sel = try selection.SelectionVector.init(a, ids.len);
        try eval.evaluate(f, &batch, &sel, &lookup, a);
        for (case.want, 0..) |w, i| testing.expectEqual(w, sel.isActive(i)) catch |err| {
            std.debug.print("{s}: row {d}\n", .{ case.filter, i });
            return err;
        };
    }
}

test "regression: a NULL LIKE pattern or BETWEEN bound is UNKNOWN, never the text 'NULL', under any NOT" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    const ids = [_]i32{ 1, 2, 5, 0 };
    const id_def = [_]u32{ 1, 1, 1, 0 };
    const strs = [_][]const u8{ "foo", "NULL", "bar", "" };
    const cols = [_]eval.Batch.Column{
        .{ .i32 = .{ .values = &ids, .def_levels = &id_def, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = &strs } },
    };
    const lookup = [_]?usize{ 0, 1 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = ids.len };
    const Case = struct { filter: []const u8, want: [4]bool };
    const cases = [_]Case{
        .{ .filter = "status LIKE NULL", .want = .{ false, false, false, false } },
        .{ .filter = "status NOT LIKE null", .want = .{ false, false, false, false } },
        .{ .filter = "NOT (status LIKE NULL)", .want = .{ false, false, false, false } },
        .{ .filter = "status LIKE NULL OR id = 2", .want = .{ false, true, false, false } },
        .{ .filter = "status LIKE 'NULL'", .want = .{ false, true, false, false } },
        .{ .filter = "id BETWEEN NULL AND 2", .want = .{ false, false, false, false } },
        .{ .filter = "id BETWEEN NULL AND NULL", .want = .{ false, false, false, false } },
        // x < NULL OR x > 2: the second half still holds for 5.
        .{ .filter = "id NOT BETWEEN NULL AND 2", .want = .{ false, false, true, false } },
        .{ .filter = "NOT (id BETWEEN 3 AND NULL)", .want = .{ true, true, false, false } },
    };
    for (cases) |case| {
        const f = try parse(a, case.filter, &meta, null);
        var sel = try selection.SelectionVector.init(a, ids.len);
        try eval.evaluate(f, &batch, &sel, &lookup, a);
        for (case.want, 0..) |w, i| testing.expectEqual(w, sel.isActive(i)) catch |err| {
            std.debug.print("{s}: row {d}\n", .{ case.filter, i });
            return err;
        };
    }
    // LIKE keeps its type rule for a NULL pattern too.
    try testing.expectError(error.UnsupportedType, parse(a, "id LIKE NULL", &meta, null));
}

test "regression: NOT over a float range keeps NaN rows: floats compare in total order, NaN above every number" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    // The fuzz repro's column, then the same values dictionary-coded.
    const nan = std.math.nan(f64);
    const vals = [_]f64{ nan, 0.5, 2.0, 0 };
    const defs = [_]u32{ 1, 1, 1, 0 };
    const dict = [_]f64{ 2.0, nan, 0.5 };
    const codes = [_]u32{ 1, 2, 0, 0 };
    const plain = [_]eval.Batch.Column{.{ .f64 = .{ .values = &vals, .def_levels = &defs, .max_def = 1, .has_nulls = true } }};
    const coded = [_]eval.Batch.Column{.{ .f64 = .{
        .values = &.{},
        .codes = &codes,
        .dict = &dict,
        .def_levels = &defs,
        .max_def = 1,
        .has_nulls = true,
    } }};
    const lookup = [_]?usize{ null, null, 0 };
    const Case = struct { filter: []const u8, want: [4]bool };
    const cases = [_]Case{
        .{ .filter = "NOT (score < 1.0)", .want = .{ true, false, true, false } },
        .{ .filter = "NOT (score <= 1.0)", .want = .{ true, false, true, false } },
        .{ .filter = "score NOT BETWEEN 0 AND 1", .want = .{ true, false, true, false } },
        .{ .filter = "NOT (score BETWEEN 0 AND 1)", .want = .{ true, false, true, false } },
        .{ .filter = "NOT (score < 1.0 AND score > 0)", .want = .{ true, false, true, false } },
        .{ .filter = "NOT (score < 1.0 OR score = 5)", .want = .{ true, false, true, false } },
        .{ .filter = "score > 1.0", .want = .{ true, false, true, false } },
        .{ .filter = "score >= 1.0", .want = .{ true, false, true, false } },
        .{ .filter = "score < 1.0", .want = .{ false, true, false, false } },
        .{ .filter = "NOT (score > 1.0)", .want = .{ false, true, false, false } },
        .{ .filter = "NOT (score >= 1.0)", .want = .{ false, true, false, false } },
        .{ .filter = "score != 0.5", .want = .{ true, false, true, false } },
        // NaN and infinite literals bind through the --filter text: NaN equals NaN and lies above +inf.
        .{ .filter = "score = nan", .want = .{ true, false, false, false } },
        .{ .filter = "score != nan", .want = .{ false, true, true, false } },
        .{ .filter = "score < nan", .want = .{ false, true, true, false } },
        .{ .filter = "score >= nan", .want = .{ true, false, false, false } },
        .{ .filter = "score > nan", .want = .{ false, false, false, false } },
        .{ .filter = "score <= inf", .want = .{ false, true, true, false } },
        .{ .filter = "score > -inf", .want = .{ true, true, true, false } },
        .{ .filter = "score IN (nan, 2.0)", .want = .{ true, false, true, false } },
        .{ .filter = "score NOT IN (nan, 2.0)", .want = .{ false, true, false, false } },
        .{ .filter = "score NOT IN (0.5)", .want = .{ true, false, true, false } },
    };
    for (cases) |case| {
        const f = try parse(a, case.filter, &meta, null);
        for ([_][]const eval.Batch.Column{ &plain, &coded }) |cols| {
            var sel = try selection.SelectionVector.init(a, vals.len);
            try eval.evaluate(f, &.{ .cols = cols, .num_rows = vals.len }, &sel, &lookup, a);
            for (case.want, 0..) |w, i| testing.expectEqual(w, sel.isActive(i)) catch |err| {
                std.debug.print("{s} ({s}): row {d}\n", .{ case.filter, if (cols.ptr == &plain) "plain" else "coded", i });
                return err;
            };
        }
    }
}

test "regression: a FLOAT literal past f32's range compares exactly, not as the infinity it rounds to" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    meta.schema.items[3].type = .FLOAT; // score
    const inf = std.math.inf(f32);
    const top = std.math.floatMax(f32);
    const vals = [_]f32{ inf, top, 0.5, -top, -inf, std.math.nan(f32) };
    const cols = [_]eval.Batch.Column{.{ .f32 = .{ .values = &vals } }};
    const lookup = [_]?usize{ null, null, 0 };
    const Case = struct { filter: []const u8, want: [6]bool };
    const cases = [_]Case{
        .{ .filter = "score > 3.5e38", .want = .{ true, false, false, false, false, true } },
        .{ .filter = "score >= 3.5e38", .want = .{ true, false, false, false, false, true } },
        .{ .filter = "score < 3.5e38", .want = .{ false, true, true, true, true, false } },
        .{ .filter = "score <= 1e300", .want = .{ false, true, true, true, true, false } },
        .{ .filter = "score = 3.5e38", .want = .{ false, false, false, false, false, false } },
        .{ .filter = "score != 3.5e38", .want = .{ true, true, true, true, true, true } },
        .{ .filter = "NOT (score = 3.5e38)", .want = .{ true, true, true, true, true, true } },
        .{ .filter = "NOT (score > 3.5e38)", .want = .{ false, true, true, true, true, false } },
        .{ .filter = "score < -3.5e38", .want = .{ false, false, false, false, true, false } },
        .{ .filter = "score > -3.5e38", .want = .{ true, true, true, true, false, true } },
        .{ .filter = "NOT (score <= -3.5e38)", .want = .{ true, true, true, true, false, true } },
        .{ .filter = "score IN (3.5e38, 0.5)", .want = .{ false, false, true, false, false, false } },
        // In range, a literal still binds as the f32 it rounds to; an infinite one is the infinity.
        .{ .filter = "score = 3.4028235e38", .want = .{ false, true, false, false, false, false } },
        .{ .filter = "score = inf", .want = .{ true, false, false, false, false, false } },
    };
    for (cases) |case| {
        const f = try parse(a, case.filter, &meta, null);
        var sel = try selection.SelectionVector.init(a, vals.len);
        try eval.evaluate(f, &.{ .cols = &cols, .num_rows = vals.len }, &sel, &lookup, a);
        for (case.want, 0..) |w, i| testing.expectEqual(w, sel.isActive(i)) catch |err| {
            std.debug.print("{s}: row {d}\n", .{ case.filter, i });
            return err;
        };
    }
}

test "a FLOAT column compares with a SQL DOUBLE exactly, and with any other number as a FLOAT" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    meta.schema.items[3].type = .FLOAT; // score
    const below = std.math.nextAfter(f32, 0.1, 0);
    const above = std.math.nextAfter(f32, 0.1, 1);
    const vals = [_]f32{ below, 0.1, above, std.math.nan(f32), 5, 0 };
    const cols = [_]eval.Batch.Column{.{ .f32 = .{ .values = &vals } }};
    const lookup = [_]?usize{ null, null, 0 };
    const ops = [_]ast.Operator{ .Eq, .NotEq, .Lt, .LtEq, .Gt, .GtEq };
    // At, beside and far from a value; below DOUBLE's reach of one, past FLOAT's range and under its smallest number.
    for ([_][]const u8{
        "0.1",            "1e-1",  "1.0000000149011612e-1", "9.999999e-2", "5",                                           "5e0",
        "5.0000000001e0", "1e-50", "-1e-50",                "1e39",        "0.10000000000000000000000000000000000000001",
    }) |text| {
        const double = text.len > 40 or std.mem.indexOfScalar(u8, text, 'e') != null;
        const wide = if (double) try std.fmt.parseFloat(f64, text) else @as(f64, try std.fmt.parseFloat(f32, text));
        for (ops) |op| for ([_]bool{ false, true }) |negated| {
            const leaf: syntax.Predicate = .{ .comparison = .{
                .operand = .{ .column = "score" },
                .op = op,
                .value = .{ .sql_number = text },
            } };
            const f = try bindSyntax(a, if (negated) .{ .not_ = &leaf } else leaf, &meta, null);
            var sel = try selection.SelectionVector.init(a, vals.len);
            try eval.evaluate(f, &.{ .cols = &cols, .num_rows = vals.len }, &sel, &lookup, a);
            for (vals, 0..) |v, i| testing.expectEqual(ast.applyOp(f64, v, op, wide) != negated, sel.isActive(i)) catch |err| {
                std.debug.print("{s}{t} {s}: row {d}\n", .{ if (negated) "NOT " else "", op, text, i });
                return err;
            };
        };
    }
    // A DOUBLE that no FLOAT equals adds nothing to a list, and leaves it the set it is.
    const members = [_]syntax.Literal{ .{ .sql_number = "1e-1" }, .{ .sql_number = "5e0" }, .{ .sql_number = "0e0" } };
    const list = try bindSyntax(a, .{ .in_list = .{
        .operand = .{ .column = "score" },
        .values = &members,
        .negate = false,
    } }, &meta, null);
    try testing.expect(list.or_filter.in_set != null);
}

test "fuzz-lite: nested predicates select exactly the rows three-valued logic passes" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    var rows: [64]GenRow = undefined;
    var prng = std.Random.DefaultPrng.init(0x9a7e);
    const rand = prng.random();
    const statuses = [_]?[]const u8{ "a", "it's", "x OR y", "b", "ab", null };
    for (&rows) |*r| r.* = .{
        .id = if (rand.uintLessThan(u8, 5) == 0) null else @as(i32, rand.uintLessThan(u8, 6)),
        .status = statuses[rand.uintLessThan(usize, statuses.len)],
    };
    var ids: [rows.len]i32 = undefined;
    var id_def: [rows.len]u32 = undefined;
    var strs: [rows.len][]const u8 = undefined;
    var str_def: [rows.len]u32 = undefined;
    for (rows, 0..) |r, i| {
        ids[i] = r.id orelse 0;
        id_def[i] = if (r.id == null) 0 else 1;
        strs[i] = r.status orelse "";
        str_def[i] = if (r.status == null) 0 else 1;
    }
    const cols = [_]eval.Batch.Column{
        .{ .i32 = .{ .values = &ids, .def_levels = &id_def, .max_def = 1, .has_nulls = true } },
        .{ .string = .{ .values = &strs, .def_levels = &str_def, .max_def = 1, .has_nulls = true } },
    };
    const lookup = [_]?usize{ 0, 1 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = rows.len };

    for (0..400) |_| {
        var text: std.ArrayList(u8) = .empty;
        const want = try genPredicate(a, rand, &text, &rows, 0);
        const f = parse(a, text.items, &meta, null) catch |err| {
            std.debug.print("parse failed: {s}: {s}\n", .{ text.items, @errorName(err) });
            return err;
        };
        var sel = try selection.SelectionVector.init(a, rows.len);
        try eval.evaluate(f, &batch, &sel, &lookup, a);
        for (want, 0..) |w, i| {
            if (sel.isActive(i) != (w == true)) {
                std.debug.print("row {d} {?d} {?s}: {s}\n", .{ i, rows[i].id, rows[i].status, text.items });
                return error.TestUnexpectedResult;
            }
        }
    }
}

test "parse LIKE → classified like node (+ NOT LIKE)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const cases = [_]struct { expr: []const u8, kind: ast.LikeKind, operand: []const u8 }{
        .{ .expr = "status LIKE 'abc'", .kind = .exact, .operand = "abc" },
        .{ .expr = "status LIKE 'abc%'", .kind = .prefix, .operand = "abc" },
        .{ .expr = "status LIKE '%abc'", .kind = .suffix, .operand = "abc" },
        .{ .expr = "status LIKE '%abc%'", .kind = .contains, .operand = "abc" },
        .{ .expr = "status LIKE 'a%c'", .kind = .general, .operand = "a%c" },
        .{ .expr = "status LIKE 'a_c'", .kind = .general, .operand = "a_c" },
    };
    for (cases) |c| {
        const f = try parse(a, c.expr, &meta, null);
        try testing.expect(f == .like);
        try testing.expectEqual(c.kind, f.like.kind);
        try testing.expectEqualStrings(c.operand, f.like.operand);
        try testing.expect(!f.like.negate);
    }
    // NOT LIKE and leading NOT both set negate.
    const nl = try parse(a, "status NOT LIKE 'x%'", &meta, null);
    try testing.expect(nl == .like and nl.like.negate and nl.like.kind == .prefix);
    const lead = try parse(a, "NOT status LIKE 'x%'", &meta, null);
    try testing.expect(lead == .like and lead.like.negate);
}

test "likeGlob backtracking matcher" {
    try testing.expect(ast.likeGlob("a%c", "abc"));
    try testing.expect(ast.likeGlob("a%c", "axxxxc"));
    try testing.expect(ast.likeGlob("a%c", "ac"));
    try testing.expect(!ast.likeGlob("a%c", "abd"));
    try testing.expect(ast.likeGlob("a_c", "abc"));
    try testing.expect(!ast.likeGlob("a_c", "ac")); // _ needs exactly one
    try testing.expect(ast.likeGlob("%", "anything"));
    try testing.expect(ast.likeGlob("%mid%", "a mid z"));
    try testing.expect(!ast.likeGlob("end", "the end x"));
}

test "regression: LIKE `_` matches one UTF-8 character, not one byte" {
    try testing.expect(ast.likeGlob("_", "é"));
    try testing.expect(ast.likeGlob("a_", "aé"));
    try testing.expect(ast.likeGlob("_b_", "€b😀"));
    try testing.expect(!ast.likeGlob("__", "é"));
    try testing.expect(!ast.likeGlob("_", "éa"));
    try testing.expect(ast.likeGlob("%_", "é") and ast.likeGlob("%__", "éa") and !ast.likeGlob("%__", "é"));
    try testing.expect(ast.likeGlob("%é_", "xxéé") and !ast.likeGlob("%é__", "xxéé"));
    // Bytes that are no UTF-8 count one apiece, so binary values still match.
    try testing.expect(ast.likeGlob("__", "\xff\xfe") and ast.likeGlob("_", "\xc3"));
    // A lead byte without its continuation bytes is no character either.
    try testing.expect(ast.likeGlob("__", "\xc3A") and ast.likeGlob("_A", "\xc3A") and !ast.likeGlob("_", "\xc3A"));
    try testing.expect(ast.likeGlob("___", "\xe2\x82A") and !ast.likeGlob("_", "\xe2\x82\xac\xac"));
}

test "regression: LIKE wildcards stay wildcards against a `%` or `_` in the value" {
    try testing.expect(ast.likeGlob("_%", "a%b"));
    try testing.expect(ast.likeGlob("a%_b", "a%b"));
    try testing.expect(ast.likeGlob("%%", "%") and ast.likeGlob("%_", "%") and ast.likeGlob("_", "%"));
    try testing.expect(ast.likeGlob("a_%", "a_") and ast.likeGlob("%_%", "_") and !ast.likeGlob("__", "_"));
    try testing.expect(ast.likeGlob("x%y%z", "x%%y__z") and !ast.likeGlob("x%y%z", "x%%y__"));
    try testing.expect(ast.likeGlob("é%_", "é%é") and ast.likeGlob("é%__", "é%é") and !ast.likeGlob("é%___", "é%é"));
    // ESCAPE, which would make `%` or `_` literal, is refused rather than ignored (see the string-literal test).
}

test "parse IS NULL / IS NOT NULL → null_check node (+ NOT negation)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f_null = try parse(a, "status IS NULL", &meta, null);
    try testing.expect(f_null == .null_check);
    try testing.expectEqual(@as(usize, 1), f_null.null_check.col_idx); // status is leaf 1
    try testing.expect(!f_null.null_check.is_not);

    const f_nn = try parse(a, "status IS NOT NULL", &meta, null);
    try testing.expect(f_nn == .null_check and f_nn.null_check.is_not);

    // NOT (x IS NULL) folds to IS NOT NULL.
    const f_not = try parse(a, "NOT status IS NULL", &meta, null);
    try testing.expect(f_not == .null_check and f_not.null_check.is_not);

    // case-insensitive; composes inside AND.
    const f_and = try parse(a, "id > 1 AND score is not null", &meta, null);
    try testing.expect(f_and == .and_filter);
    try testing.expect(f_and.and_filter.children[1] == .null_check);

    // bare `IS <other>` is a clear error, not a silent fallthrough.
    try testing.expectError(error.BadOperator, parse(a, "id IS 5", &meta, null));
}

test "parse double-quoted identifiers resolve like bare" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // SQL-standard `"col"` quoting must resolve to the same leaf as bare
    // `col`, on both the comparison path (resolveCol) and the schema-lookup
    // path (settledSchema) — the two sites the quoting fix had to cover.
    const cmp = try parse(a, "\"id\" = 5", &meta, null);
    try testing.expect(cmp == .int32);
    try testing.expectEqual(@as(i32, 5), cmp.int32.value);

    const btw = try parse(a, "\"id\" BETWEEN 10 AND 20", &meta, null);
    try testing.expect(btw == .and_filter);
    try testing.expectEqual(@as(i32, 10), btw.and_filter.children[0].int32.value);

    // A quoted *unknown* column still errors cleanly (no quote-swallowing bug).
    try testing.expectError(error.UnknownColumn, parse(a, "\"nope\" = 1", &meta, null));
}

test "parse BETWEEN expands to >= AND <= conjunction" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "id BETWEEN 10 AND 20", &meta, null);
    try testing.expect(f == .and_filter);
    try testing.expect(f.and_filter.children[0] == .int32);
    try testing.expect(f.and_filter.children[1] == .int32);
    try testing.expectEqual(ast.Operator.GtEq, f.and_filter.children[0].int32.op);
    try testing.expectEqual(@as(i32, 10), f.and_filter.children[0].int32.value);
    try testing.expectEqual(ast.Operator.LtEq, f.and_filter.children[1].int32.op);
    try testing.expectEqual(@as(i32, 20), f.and_filter.children[1].int32.value);
}

test "parse BETWEEN binds its bounds like the comparison operators" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // DECIMAL bounds take the exact unscaled lane at the column's scale, not a byte-string compare against the bytes.
    const fd = try parse(a, "dec BETWEEN 1 AND 2.5", &meta, null);
    try testing.expect(fd.and_filter.children[0] == .decimal and fd.and_filter.children[1] == .decimal);
    try testing.expectEqual(@as(i128, 100), fd.and_filter.children[0].decimal.value);
    try testing.expectEqual(@as(i128, 250), fd.and_filter.children[1].decimal.value);

    // DATE/TIMESTAMP bounds accept the same SQL literals `>=`/`<=` do.
    const fdt = try parse(a, "d BETWEEN '2024-01-01' AND '2024-01-31'", &meta, null);
    try testing.expectEqual(@as(i32, 19723), fdt.and_filter.children[0].int32.value);
    try testing.expectEqual(@as(i32, 19753), fdt.and_filter.children[1].int32.value);
    const fts = try parse(a, "ts BETWEEN '2024-01-01' AND '2024-01-01 00:00:01'", &meta, null);
    try testing.expectEqual(@as(i64, 1_704_067_200_000_000), fts.and_filter.children[0].int64.value);
    try testing.expectEqual(@as(i64, 1_704_067_201_000_000), fts.and_filter.children[1].int64.value);
}

test "parse BETWEEN composes with outer AND" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // `score BETWEEN 0.5 AND 0.9 AND id=1` is `score >= 0.5 AND score <= 0.9 AND id = 1`, one flat AND: the
    // BETWEEN's bound-AND must NOT be the conjunction split point, and its bounds join the chain.
    const f = try parse(a, "score BETWEEN 0.5 AND 0.9 AND id=1", &meta, null);
    try testing.expect(f == .and_filter);
    try testing.expectEqual(@as(usize, 3), f.and_filter.children.len);
    try testing.expectEqual(ast.Operator.GtEq, f.and_filter.children[0].double.op);
    try testing.expectEqual(ast.Operator.LtEq, f.and_filter.children[1].double.op);
    try testing.expectEqual(@as(i32, 1), f.and_filter.children[2].int32.value);
}

test "parse BETWEEN is case-insensitive" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const f = try parse(a, "id between 1 and 5", &meta, null);
    try testing.expect(f == .and_filter);
}

test "parse unsigned literals: in-range compares as u64, out-of-range folds to a constant leaf" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var items: std.ArrayList(schema.SchemaElement) = .empty;
    const root: schema.SchemaElement = .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = 2,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try items.append(a, root);
    var u32_elem = root;
    u32_elem.type = .INT32;
    u32_elem.name = "u";
    u32_elem.num_children = null;
    u32_elem.converted_type = .UINT_32;
    try items.append(a, u32_elem);
    var u64_elem = u32_elem;
    u64_elem.type = .INT64;
    u64_elem.name = "w";
    u64_elem.converted_type = null;
    u64_elem.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    try items.append(a, u64_elem);
    const fm: schema.FileMetaData = .{
        .version = 1,
        .schema = items,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };

    const big = try parse(a, "u = 3000000000", &fm, null);
    try testing.expectEqual(@as(u64, 3_000_000_000), big.uint64.value);
    const top = try parse(a, "w >= 18446744073709551615", &fm, null);
    try testing.expectEqual(@as(u64, std.math.maxInt(u64)), top.uint64.value);
    try testing.expectEqual(@as(usize, 1), top.uint64.col_idx);

    // Below zero: `>`/`>=`/`!=` hold for every row, `=`/`<`/`<=` for none. Above 2^64-1 the reverse.
    const cases = [_]struct { expr: []const u8, holds: bool }{
        .{ .expr = "u > -1", .holds = true },
        .{ .expr = "u != -1", .holds = true },
        .{ .expr = "u = -1", .holds = false },
        .{ .expr = "u <= -1", .holds = false },
        .{ .expr = "w < 18446744073709551616", .holds = true },
        .{ .expr = "w = 18446744073709551616", .holds = false },
        .{ .expr = "w > 99999999999999999999999", .holds = false },
    };
    for (cases) |c| {
        const f = try parse(a, c.expr, &fm, null);
        try testing.expectEqual(@as(u64, 0), f.uint64.value);
        try testing.expectEqual(if (c.holds) ast.Operator.GtEq else ast.Operator.Lt, f.uint64.op);
    }
    // A fraction lies between two integers: `=` never holds, `<>` always, and a bound moves to the integer below it.
    const fractions = [_]struct { expr: []const u8, op: ast.Operator, value: u64 }{
        .{ .expr = "u = 1.5", .op = .Lt, .value = 0 },
        .{ .expr = "u <> 1.5", .op = .GtEq, .value = 0 },
        .{ .expr = "u > 1.5", .op = .Gt, .value = 1 },
        .{ .expr = "u >= 1.5", .op = .Gt, .value = 1 },
        .{ .expr = "u < 1.5", .op = .LtEq, .value = 1 },
        .{ .expr = "u <= 1.5", .op = .LtEq, .value = 1 },
        .{ .expr = "u > -0.5", .op = .GtEq, .value = 0 },
        .{ .expr = "u < -0.5", .op = .Lt, .value = 0 },
    };
    for (fractions) |c| {
        const f = try parse(a, c.expr, &fm, null);
        try testing.expectEqual(c.op, f.uint64.op);
        try testing.expectEqual(c.value, f.uint64.value);
    }
    // An exponent is a DOUBLE and DuckDB compares the column as one: `u = 1e0` is `u = 1`. Past 2^53 a 64-bit column
    // converts with rounding, which no leaf holds.
    const exponent = try parse(a, "u = 1e0", &fm, null);
    try testing.expectEqual(ast.Operator.Eq, exponent.uint64.op);
    try testing.expectEqual(@as(u64, 1), exponent.uint64.value);
    try testing.expectError(error.BadValue, parse(a, "u = 1e20", &fm, null));
}

test "parse binds a bare name to the top-level column, not a nested leaf sharing it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const meta = try test_fixtures.sharedLeafNameMeta(a);

    const top = try parse(a, "key > 1005", &meta, null);
    try testing.expect(top == .int64);
    try testing.expectEqual(@as(usize, 2), top.int64.col_idx);
    const nested = try parse(a, "r.key = 5", &meta, null);
    try testing.expectEqual(@as(usize, 0), nested.int64.col_idx);
    const quoted = try parse(a, "\"r.key\" BETWEEN 1 AND 9", &meta, null);
    try testing.expectEqual(@as(usize, 0), quoted.and_filter.children[0].int64.col_idx);
    const like = try parse(a, "r.name LIKE 'a%'", &meta, null);
    try testing.expectEqual(@as(usize, 1), like.like.col_idx);
    const in_list = try parse(a, "key IN (1005, 1006)", &meta, null);
    try testing.expectEqual(@as(usize, 2), in_list.or_filter.children[0].int64.col_idx);
    const nc = try parse(a, "key IS NOT NULL", &meta, null);
    try testing.expectEqual(@as(usize, 2), nc.null_check.col_idx);

    var diag: Diag = .{};
    try testing.expectError(error.AmbiguousColumn, parse(a, "x = 1", &meta, &diag));
    try testing.expectEqualStrings("x", diag.column.get());
    try testing.expect(diag.detail.ambiguous_column.parser == .filter);
    try testing.expectEqualStrings(metadata.ambiguityHint(&meta, "x"), diag.detail.ambiguous_column.hint);
    try testing.expectError(error.AmbiguousColumn, parse(a, "x IS NULL", &meta, null));
    try testing.expectEqual(@as(usize, 4), (try parse(a, "a.x = 1", &meta, null)).int32.col_idx);
}

test "parse binds a quoted path to the nested leaf a top-level column's dotted name hides" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try test_fixtures.sharedLeafNameMeta(a);
    meta.schema.items[4].name = "r.key"; // the top-level `key` becomes `r.key`, beside the group r's field key

    try testing.expectEqual(@as(usize, 2), (try parse(a, "r.key > 1005", &meta, null)).int64.col_idx);
    try testing.expectEqual(@as(usize, 2), (try parse(a, "\"r.key\" > 1005", &meta, null)).int64.col_idx);
    try testing.expectEqual(@as(usize, 0), (try parse(a, "\"r\".\"key\" > 1005", &meta, null)).int64.col_idx);
    try testing.expectEqual(@as(usize, 0), (try parse(a, "\"r\".\"key\" IS NULL", &meta, null)).null_check.col_idx);
    const in_list = try parse(a, "\"r\".\"key\" IN (1, 2)", &meta, null);
    try testing.expectEqual(@as(usize, 0), in_list.or_filter.children[0].int64.col_idx);
    try testing.expectEqual(@as(usize, 1), (try parse(a, "\"r\".\"name\" LIKE 'a%'", &meta, null)).like.col_idx);
}

test "regression: IN sets preserve temporal comparison rewrites" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    meta.schema.items[5].logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .NANOS = .{} } } };
    const values = [_]i64{ 0, 1, std.math.maxInt(i64), 0 };
    const defs = [_]u32{ 1, 1, 1, 0 };
    const columns = [_]eval.Batch.Column{.{ .i64 = .{ .values = &values, .def_levels = &defs, .max_def = 1, .has_nulls = true } }};
    const batch: eval.Batch = .{ .cols = &columns, .num_rows = values.len };
    var lookup: [11]?usize = @splat(null);
    lookup[4] = 0;
    for ([_][]const u8{
        "ts IN ('1970-01-01 00:00:00.0000000001', '1970-01-01 00:00:00.0000000002')",
        "ts NOT IN ('1970-01-01 00:00:00.0000000001', '1970-01-01 00:00:00.0000000002')",
        "ts IN ('1970-01-01', '1970-01-01 00:00:00.0000000001')",
    }) |expr| {
        const filter = try parse(a, expr, &meta, null);
        var expected = try selection.SelectionVector.init(a, values.len);
        var actual = try selection.SelectionVector.init(a, values.len);
        try eval.evaluate(try withoutInSets(a, filter), &batch, &expected, &lookup, a);
        try eval.evaluate(filter, &batch, &actual, &lookup, a);
        try testing.expectEqualSlices(u64, expected.mask, actual.mask);
    }
}

test "a filter on a legacy repeated field is refused, even where statistics could answer it without decoding" {
    const a = std.testing.allocator;
    const bytes = metadata.readFileSlice("ci/fixtures/parquet/format_repeated.parquet", a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer a.free(bytes);
    var meta = try metadata.open(a, bytes);
    defer meta.deinit(a);
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    for ([_][]const u8{ "Int32_list IS NULL", "Int32_list IS NOT NULL", "Int32_list > 999999" }) |predicate| {
        var diag: Diag = .{};
        try std.testing.expectError(error.NestedFilterNotSupported, parse(arena.allocator(), predicate, &meta, &diag));
        try std.testing.expectEqualStrings("Int32_list", diag.column.get());
    }
}

test "regression: a SQL predicate handed on as text selects the rows it was written to" {
    // The SQL front end pushes NOT to the leaves and unparses the predicate for this grammar. Every case must select,
    // row for row, what this grammar reads straight from the SQL text and, where given, the flat reading `want`
    // with NOT at the leaves. The rest must be refused, each with its own error.
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    const sql_parser = @import("../expr/sql_parser.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var meta: schema.FileMetaData = .{ .version = 1, .schema = .empty, .num_rows = 0, .created_by = null, .row_groups = .empty };
    defer meta.deinit(a);
    const Col = struct { name: []const u8, type: schema.Type, lt: ?schema.LogicalType = null };
    const columns = [_]Col{
        .{ .name = "x", .type = .INT32 },                                .{ .name = "y", .type = .INT32 },
        .{ .name = "z", .type = .INT32 },                                .{ .name = "s", .type = .BYTE_ARRAY, .lt = .{ .STRING = .{} } },
        .{ .name = "t", .type = .BYTE_ARRAY, .lt = .{ .STRING = .{} } }, .{ .name = "b", .type = .BOOLEAN },
        .{ .name = "d", .type = .INT32, .lt = .{ .DATE = .{} } },        .{ .name = "a OR b", .type = .INT32 },
    };
    try meta.schema.append(a, .{ .type = .BOOLEAN, .type_length = null, .repetition_type = .REQUIRED, .name = "root", .num_children = columns.len, .scale = null, .precision = null, .field_id = null });
    for (columns) |col| try meta.schema.append(a, .{ .type = col.type, .type_length = null, .repetition_type = .OPTIONAL, .name = col.name, .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = col.lt });

    // Every combination of x, y and z over a few values and NULL; s cycles through strings holding the grammar's
    // keywords, a quote and a comma, and NULL; b holds NULLs; d steps across 2020-06-01 (day 18414).
    const xs = [_]?i32{ null, 1, 2, 3, 4, 5, 6 };
    const ys = [_]?i32{ null, 1, 2, 3 };
    const zs = [_]?i32{ null, 1, 3 };
    const strs = [_]?[]const u8{ "a", "ab", "b", "abb", "a OR b = 1", "", null, "a or b", "O'Brien", "a,b", "c" };
    const n = xs.len * ys.len * zs.len;
    var vals: [5][n]i32 = undefined;
    var defs: [5][n]u32 = undefined;
    var svals: [n][]const u8 = undefined;
    var sdefs: [n]u32 = undefined;
    var bvals: [n]bool = undefined;
    var bdefs: [n]u32 = undefined;
    for (0..n) |r| {
        const ints = [5]?i32{ xs[r % xs.len], ys[(r / xs.len) % ys.len], zs[r / (xs.len * ys.len)], 18410 + @as(i32, @intCast(r % 8)), @intCast(r % 4) };
        for (ints, 0..) |v, k| {
            vals[k][r] = v orelse 0;
            defs[k][r] = @intFromBool(v != null);
        }
        svals[r] = strs[r % strs.len] orelse "";
        sdefs[r] = @intFromBool(strs[r % strs.len] != null);
        bvals[r] = r % 3 == 0;
        bdefs[r] = @intFromBool(r % 5 != 0);
    }
    var cols: [7]eval.Batch.Column = undefined;
    for (0..5) |k| cols[k] = .{ .i32 = .{ .values = &vals[k], .def_levels = &defs[k], .max_def = 1, .has_nulls = true } };
    cols[5] = .{ .string = .{ .values = &svals, .def_levels = &sdefs, .max_def = 1, .has_nulls = true } };
    cols[6] = .{ .boolean = .{ .values = &bvals, .def_levels = &bdefs, .max_def = 1, .has_nulls = true } };
    // x y z s t b d "a OR b" → batch columns (t is never evaluated).
    const lookup = [_]?usize{ 0, 1, 2, 5, null, 6, 3, 4 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = n };

    const Select = struct {
        fn rows(al: std.mem.Allocator, f: ast.Filter, b: *const eval.Batch, l: []const ?usize) ![n]bool {
            var sel = try selection.SelectionVector.init(al, n);
            try eval.evaluate(f, b, &sel, l, al);
            var out: [n]bool = undefined;
            for (&out, 0..) |*o, i| o.* = sel.isActive(i);
            return out;
        }
    };

    const Case = struct { where: []const u8, want: ?[]const u8 = null, err: ?anyerror = null };
    const cases = [_]Case{
        // NOT over groups and nested chains, `want` the flat reading.
        .{ .where = "NOT (x > 5 AND y < 3)", .want = "NOT x > 5 OR NOT y < 3" },
        .{ .where = "NOT (x > 5 OR y < 3)", .want = "NOT x > 5 AND NOT y < 3" },
        .{ .where = "NOT NOT (x > 5 OR y < 3)", .want = "x > 5 OR y < 3" },
        .{ .where = "NOT NOT NOT x > 5", .want = "NOT x > 5" },
        .{ .where = "z = 1 AND NOT (x > 5 OR y < 3)", .want = "z = 1 AND NOT x > 5 AND NOT y < 3" },
        .{ .where = "NOT (x > 5 OR y < 3) AND z = 1", .want = "NOT x > 5 AND NOT y < 3 AND z = 1" },
        .{ .where = "NOT (x > 5 AND y < 3) OR z = 1", .want = "NOT x > 5 OR NOT y < 3 OR z = 1" },
        .{ .where = "z = 1 OR NOT (x > 5 AND y < 3)", .want = "z = 1 OR NOT x > 5 OR NOT y < 3" },
        .{ .where = "NOT ((x > 5 OR y < 3) AND (z = 1 OR x = 2))", .want = "NOT x > 5 AND NOT y < 3 OR NOT z = 1 AND NOT x = 2" },
        .{ .where = "NOT (x IN (1, 2) AND y = 1)", .want = "NOT x IN (1, 2) OR NOT y = 1" },
        .{ .where = "NOT (x NOT IN (1, 2) OR y = 1)", .want = "x IN (1, 2) AND NOT y = 1" },
        .{ .where = "NOT (x NOT BETWEEN 1 AND 3)", .want = "x BETWEEN 1 AND 3" },
        .{ .where = "x NOT BETWEEN 1 AND 3 OR y = 1", .want = "NOT x BETWEEN 1 AND 3 OR y = 1" },
        .{ .where = "NOT (x BETWEEN 1 AND 3 OR y = 1)", .want = "NOT x BETWEEN 1 AND 3 AND NOT y = 1" },
        .{ .where = "NOT (s LIKE 'a%' AND s NOT LIKE '%b')", .want = "NOT s LIKE 'a%' OR s LIKE '%b'" },
        .{ .where = "NOT (s IS NULL OR s IS NOT NULL)", .want = "NOT s IS NULL AND NOT s IS NOT NULL" },
        .{ .where = "x = 1 OR (y = 2 OR z = 3)", .want = "x = 1 OR y = 2 OR z = 3" },
        .{ .where = "x = 1 AND (y = 2 AND (z = 3 AND x = 4))", .want = "x = 1 AND y = 2 AND z = 3 AND x = 4" },
        .{ .where = "(x = 1 AND y = 2) OR z = 3", .want = "x = 1 AND y = 2 OR z = 3" },
        .{ .where = "x BETWEEN 1 AND 2 OR s = 'a or b'", .want = "x BETWEEN 1 AND 2 OR s = 'a or b'" },
        .{ .where = "x > -5 AND z IN (-1, 2)", .want = "x > -5 AND z IN (-1, 2)" },
        .{ .where = "x BETWEEN -1 AND 1e0 OR s = ''", .want = "x BETWEEN -1 AND 1e0 OR s = ''" },
        .{ .where = "d >= '2020-06-01' AND s IS NOT NULL", .want = "d >= '2020-06-01' AND s IS NOT NULL" },
        // An exponent against an INT32 column is a DOUBLE comparison, as a fraction is.
        .{ .where = "x > -5 AND y < +2.5e3 AND z IN (-1, 2)", .want = "x > -5 AND y < +2.5e3 AND z IN (-1, 2)" },
        .{ .where = "x BETWEEN -1.5 AND 1e2 OR s = ''", .want = "x BETWEEN -1.5 AND 1e2 OR s = ''" },
        // Groups that are not an OR of ANDs.
        .{ .where = "NOT ((x > 5 AND y < 3) OR z = 1)" },
        .{ .where = "x = 1 AND (y = 2 OR z = 3)" },
        .{ .where = "(x = 1 OR y = 2) AND z = 3" },
        .{ .where = "NOT (x = 1 OR y = 2) OR NOT (z = 3 AND x = 4) AND y = 5" },
        .{ .where = "NOT (x = 1 AND y = 2) AND z = 3" },
        // Literals and names a raw-substring split would cut.
        .{ .where = "s = 'a OR b = 1'" },
        .{ .where = "s = 'rock AND roll'" },
        .{ .where = "s = 'x BETWEEN y'" },
        .{ .where = "s = 'O''Brien'" },
        .{ .where = "s IN ('a,b', 'c')" },
        .{ .where = "\"a OR b\" = 1" },
        // NULL is the NULL literal, never the text 'NULL'.
        .{ .where = "s NOT IN ('a', NULL)" },
        .{ .where = "NOT (s IN ('a', NULL))" },
        .{ .where = "s IN (NULL)" },
        .{ .where = "s != NULL" },
        .{ .where = "s > NULL" },
        .{ .where = "s LIKE NULL" },
        .{ .where = "x BETWEEN NULL AND 5" },
        .{ .where = "b = TRUE" },
        // Refused, each with its own error.
        .{ .where = "s LIKE 'a#%' ESCAPE '#'", .err = error.BadValue },
        .{ .where = "s IS 'a'", .err = error.BadOperator },
        .{ .where = "s = t", .err = error.BadValue },
        .{ .where = "s = \"t\"", .err = error.BadValue },
        .{ .where = "s = 'a' || 'b'", .err = error.BadValue },
        .{ .where = "s = 'a' COLLATE NOCASE", .err = error.BadValue },
        .{ .where = "s = upper('a')", .err = error.BadValue },
        .{ .where = "s = CAST('a' AS TEXT)", .err = error.BadValue },
        .{ .where = "s = x'61'", .err = error.BadValue },
        .{ .where = "x > 2 + 3", .err = error.BadValue },
        .{ .where = "x > - -5", .err = error.BadValue },
        .{ .where = "5 < x", .err = error.BadValue },
        .{ .where = "x + 1 > 5", .err = error.ExpressionInPredicate },
        .{ .where = "x % 2 = 1", .err = error.ModuloNotSupported },
        .{ .where = "s GLOB 'a*'", .err = error.BadOperator },
    };
    for (cases) |case| {
        errdefer std.debug.print("WHERE {s}\n", .{case.where});
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM 't' WHERE {s}", .{case.where});
        for ([_]bool{ false, true }) |in_agg| {
            const text = if (in_agg) try std.fmt.allocPrint(a, "SELECT count(*) FILTER (WHERE {s}) AS c FROM 't'", .{case.where}) else sql;
            const handed: []const u8 = blk: {
                const q = sql_parser.parseSqlQuery(testing.allocator, text) catch |err| {
                    try testing.expectEqual(case.err.?, err);
                    break :blk "";
                };
                defer q.deinit(testing.allocator);
                const s = if (in_agg) q.aggregate_str.? else q.filter_str.?;
                const body = if (in_agg) s["count(*) FILTER (WHERE ".len .. s.len - ") AS c".len] else s;
                break :blk try a.dupe(u8, body);
            };
            if (handed.len == 0) continue;
            const f = parse(a, handed, &meta, null) catch |err| {
                try testing.expectEqual(case.err orelse return err, err);
                continue;
            };
            try testing.expect(case.err == null);
            const got = try Select.rows(a, f, &batch, &lookup);
            const direct = try Select.rows(a, try parse(a, case.where, &meta, null), &batch, &lookup);
            try testing.expectEqualSlices(bool, &direct, &got);
            if (case.want) |w| try testing.expectEqualSlices(bool, &(try Select.rows(a, try parse(a, w, &meta, null), &batch, &lookup)), &got);
        }
    }
}

test "regression: a BOOLEAN column alone is the predicate `col = true`, NULL kept out under any NOT" {
    const eval = @import("eval.zig");
    const selection = @import("selection.zig");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta: schema.FileMetaData = .{ .version = 1, .schema = .empty, .num_rows = 0, .created_by = null, .row_groups = .empty };
    defer meta.deinit(a);
    try meta.schema.append(a, .{ .type = .BOOLEAN, .type_length = null, .repetition_type = .REQUIRED, .name = "root", .num_children = 2, .scale = null, .precision = null, .field_id = null });
    try meta.schema.append(a, .{ .type = .BOOLEAN, .type_length = null, .repetition_type = .OPTIONAL, .name = "flag", .num_children = null, .scale = null, .precision = null, .field_id = null });
    try meta.schema.append(a, .{ .type = .INT32, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null });
    const flags = [_]bool{ true, false, false, true };
    const flag_def = [_]u32{ 1, 1, 0, 1 };
    const ids = [_]i32{ 1, 2, 3, 4 };
    const cols = [_]eval.Batch.Column{
        .{ .boolean = .{ .values = &flags, .def_levels = &flag_def, .max_def = 1, .has_nulls = true } },
        .{ .i32 = .{ .values = &ids } },
    };
    const lookup = [_]?usize{ 0, 1 };
    const batch: eval.Batch = .{ .cols = &cols, .num_rows = ids.len };
    const Case = struct { filter: []const u8, want: [4]bool };
    // Rows: flag true, false, NULL, true.
    const cases = [_]Case{
        .{ .filter = "flag", .want = .{ true, false, false, true } },
        .{ .filter = "\"flag\"", .want = .{ true, false, false, true } },
        .{ .filter = "NOT flag", .want = .{ false, true, false, false } },
        .{ .filter = "NOT NOT flag", .want = .{ true, false, false, true } },
        .{ .filter = "flag AND id > 1", .want = .{ false, false, false, true } },
        .{ .filter = "flag OR id = 3", .want = .{ true, false, true, true } },
        .{ .filter = "NOT (flag OR id = 2)", .want = .{ false, false, false, false } },
        .{ .filter = "NOT (flag AND id > 1)", .want = .{ true, true, false, false } },
        .{ .filter = "(flag) AND NOT (id = 1)", .want = .{ false, false, false, true } },
        .{ .filter = "flag OR NOT flag", .want = .{ true, true, false, true } },
        .{ .filter = "TRUE", .want = .{ true, true, true, true } },
        .{ .filter = "FALSE", .want = .{ false, false, false, false } },
        .{ .filter = "NOT TRUE", .want = .{ false, false, false, false } },
        .{ .filter = "NOT FALSE", .want = .{ true, true, true, true } },
        .{ .filter = "TRUE AND id > 1", .want = .{ false, true, true, true } },
        .{ .filter = "FALSE OR id = 3", .want = .{ false, false, true, false } },
    };
    for (cases) |case| {
        const f = try parse(a, case.filter, &meta, null);
        var sel = try selection.SelectionVector.init(a, ids.len);
        try eval.evaluate(f, &batch, &sel, &lookup, a);
        for (case.want, 0..) |w, i| testing.expectEqual(w, sel.isActive(i)) catch |err| {
            std.debug.print("{s}: row {d}\n", .{ case.filter, i });
            return err;
        };
    }
    // Only a BOOLEAN column alone is a predicate; the refusal says so.
    var diag: Diag = .{};
    try testing.expectError(error.BadOperator, parse(a, "id", &meta, &diag));
    try testing.expect(diag.detail == .bare_non_boolean);
    try testing.expectEqualStrings("id", diag.column.get());
    try testing.expectError(error.UnknownColumn, parse(a, "nope AND flag", &meta, null));
    try testing.expectError(error.BadOperator, parse(a, "flag + 1", &meta, null));
}

test "regression: a `%` or arithmetic where a predicate wants a column is named, not an unknown column" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    var diag: Diag = .{};
    try testing.expectError(error.ModuloNotSupported, parse(a, "id % 2 = 1", &meta, &diag));
    try testing.expectEqualStrings("id % 2", diag.column.get());
    try testing.expectError(error.ModuloNotSupported, parse(a, "id % 2 IN (1, 3)", &meta, null));
    try testing.expectError(error.ModuloNotSupported, parse(a, "NOT (id%2 BETWEEN 0 AND 1)", &meta, null));
    try testing.expectError(error.ExpressionInPredicate, parse(a, "id + 1 > 5", &meta, null));
    try testing.expectError(error.ExpressionInPredicate, parse(a, "score * 2 IS NULL", &meta, null));
    // A `%` in a literal is no operator, and a name that matches nothing stays an unknown column.
    _ = try parse(a, "status LIKE 'a%' AND status != '100%'", &meta, null);
    try testing.expectError(error.UnknownColumn, parse(a, "nope = 1", &meta, null));
    try testing.expectError(error.UnknownColumn, parse(a, "\"no % pe\" = 1", &meta, null));
}

test "an AND runs its conjuncts cheapest first, keeping written order within a class" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    // q21's shape: the LIKE `%x%` as written first, the empty-string test last.
    const f = try parse(a, "status LIKE '%google%' AND status LIKE 'go%' AND status = 'x' AND id IS NOT NULL " ++
        "AND status <> '' AND id IN (1, 2) AND score > 1", &meta, null);
    const kids = f.and_filter.children;
    try testing.expectEqual(@as(usize, 7), kids.len);
    try testing.expect(kids[0] == .null_check);
    try testing.expectEqualStrings("", kids[1].string.value);
    try testing.expect(kids[2] == .double);
    try testing.expectEqualStrings("x", kids[3].string.value);
    try testing.expect(kids[4].or_filter.in_set != null);
    try testing.expectEqual(ast.LikeKind.prefix, kids[5].like.kind);
    try testing.expectEqual(ast.LikeKind.contains, kids[6].like.kind);
    // An OR keeps its written order; inside it, an AND is ranked.
    const o = try parse(a, "status LIKE '%a%' OR (status LIKE '%b%' AND id = 1)", &meta, null);
    try testing.expect(o.or_filter.children[0] == .like);
    try testing.expect(o.or_filter.children[1].and_filter.children[0] == .int32);
}

test "syntax: structured predicates retain literal conversion and three-valued logic" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/full_match.parquet", std.testing.allocator);
    defer std.testing.allocator.free(bytes);
    const meta = try metadata.open(a, bytes);
    for ([_][]const u8{
        "x > 0",                 "x IS NULL",                    "s LIKE 'O%'", "x BETWEEN NULL AND 2", "NOT (x IN (1, NULL) OR x = 4)",
        "x NOT IN (1, 2, NULL)", "make_date(b) >= '1970-01-01'",
    }) |text| {
        const direct = parse(a, text, &meta, null) catch |err| {
            std.debug.print("direct predicate {s}: {s}\n", .{ text, @errorName(err) });
            return err;
        };
        const node = parseSyntax(a, text) catch |err| {
            std.debug.print("syntax predicate {s}: {s}\n", .{ text, @errorName(err) });
            return err;
        };
        const got = bindSyntax(a, node, &meta, null) catch |err| {
            std.debug.print("bound predicate {s}: {s}\n", .{ text, @errorName(err) });
            return err;
        };
        try std.testing.expect(ast.eql(direct, got));
    }
}

test "UINT64 arithmetic in a filter returns Unsigned64Operand, matching SELECT" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var file: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    try file.schema.append(a, .{
        .type = null,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "root",
        .num_children = 1,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try file.schema.append(a, .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "u",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } },
    });

    const u_col = syntax.Expr{ .column = "u" };
    const one = syntax.Expr{ .number = .{ .token = "1", .floating = false } };
    const five = syntax.Expr{ .number = .{ .token = "5", .floating = false } };
    const u_plus_1 = syntax.Expr{ .binary = .{ .op = .add, .left = &u_col, .right = &one } };
    const left_cmp = syntax.Predicate{ .expr_compare = .{ .op = .Gt, .left = &u_plus_1, .right = &five } };
    const right_cmp = syntax.Predicate{ .expr_compare = .{ .op = .Lt, .left = &five, .right = &u_plus_1 } };

    try testing.expectError(error.Unsigned64Operand, bindSyntax(a, left_cmp, &file, null));
    try testing.expectError(error.Unsigned64Operand, bindSyntax(a, right_cmp, &file, null));
}

test "regression: syntax.Predicate.boolean binds resolved keyword column names without literal re-parse" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);
    meta.schema.items[0].num_children.? += 2;
    for ([_][]const u8{ "true", "false" }) |col_name| try meta.schema.append(a, .{
        .type = .BOOLEAN,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = col_name,
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    const true_col: usize = 11;
    const false_col: usize = 12;

    // Structured SQL `.boolean` binds the BOOLEAN column directly, even when the resolved name is `true` or `false`.
    for ([_]struct { name: []const u8, col: usize }{
        .{ .name = "true", .col = true_col },
        .{ .name = "\"true\"", .col = true_col },
        .{ .name = "false", .col = false_col },
        .{ .name = "\"false\"", .col = false_col },
    }) |c| {
        const f = try bindSyntax(a, .{ .boolean = c.name }, &meta, null);
        try testing.expect(f == .boolean);
        try testing.expectEqual(c.col, f.boolean.col_idx);
        try testing.expectEqual(ast.Operator.Eq, f.boolean.op);
        try testing.expectEqual(true, f.boolean.value);
    }

    // Raw `--filter` text still recognizes unquoted `true`/`false` as constant predicates, and quoted names as columns.
    try testing.expect((try parse(a, "true", &meta, null)) == .expr);
    try testing.expect((try parse(a, "false", &meta, null)) == .expr);
    try testing.expect((try parseSyntax(a, "true")) == .expr_compare);
    const quoted_raw = try parse(a, "\"true\"", &meta, null);
    try testing.expect(quoted_raw == .boolean);
    try testing.expectEqual(true_col, quoted_raw.boolean.col_idx);
}

test "regression: bindSyntax distinguishes flag literals from typed SQL literals on VARCHAR" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    const op_s: syntax.Operand = .{ .column = "status" };
    // SQL whole INT64 with = / <> binds as CAST(col AS BIGINT) op literal (`.expr`, never `.string` or `in_set`).
    for ([_]struct { op: ast.Operator, tok: []const u8, want: i64 }{
        .{ .op = .Eq, .tok = "2", .want = 2 },
        .{ .op = .NotEq, .tok = "-2", .want = -2 },
        .{ .op = .Eq, .tok = "+2", .want = 2 },
        .{ .op = .Eq, .tok = "100000000007", .want = 100000000007 },
        .{ .op = .Eq, .tok = "9223372036854775807", .want = std.math.maxInt(i64) },
        .{ .op = .Eq, .tok = "-9223372036854775808", .want = std.math.minInt(i64) },
    }) |c| {
        const cmp: syntax.Predicate = .{
            .comparison = .{ .operand = op_s, .op = c.op, .value = .{ .sql_int = c.tok } },
        };
        const f = try bindSyntax(a, cmp, &meta, null);
        try testing.expect(f == .expr);
        try testing.expectEqual(c.op, f.expr.op);
        try testing.expect(f.expr.left.* == .call and f.expr.left.call.func == .cast_i64);
        try testing.expectEqual(c.want, f.expr.right.literal.i64);
    }
    // SQL IN / NOT IN with whole INT64 (including mixed quoted strings): all leaves are `.expr`, no string `in_set`.
    const mix_vals = [_]syntax.Literal{ .{ .sql_string = "'02'" }, .{ .sql_int = "2" }, .{ .sql_string = "'abc'" } };
    const in_mix: syntax.Predicate = .{ .in_list = .{ .operand = op_s, .values = &mix_vals, .negate = false } };
    const f_in = try bindSyntax(a, in_mix, &meta, null);
    try testing.expect(f_in == .or_filter and f_in.or_filter.in_set == null);
    try testing.expectEqual(@as(usize, 3), f_in.or_filter.children.len);
    try testing.expectEqual(@as(i64, 2), f_in.or_filter.children[0].expr.right.literal.i64);
    try testing.expectEqual(@as(i64, 2), f_in.or_filter.children[1].expr.right.literal.i64);
    const rhs2 = f_in.or_filter.children[2].expr.right.*;
    try testing.expect(rhs2 == .call and rhs2.call.func == .cast_i64);

    // SQL order ops, BETWEEN, decimals, integers past INT64, booleans, and LIKE refuse with TypeMismatch.
    for ([_]ast.Operator{ .Lt, .LtEq, .Gt, .GtEq }) |op| {
        var diag: Diag = .{};
        const cmp: syntax.Predicate = .{ .comparison = .{ .operand = op_s, .op = op, .value = .{ .sql_int = "2" } } };
        try testing.expectError(error.TypeMismatch, bindSyntax(a, cmp, &meta, &diag));
        try testing.expect(diag.detail == .type_mismatch);
    }
    const bad_lits = [_]syntax.Literal{
        .{ .sql_number = "1.0" },                 .{ .sql_number = ".5" },
        .{ .sql_number = "1e2" },                 .{ .sql_number = "1e400" },
        .{ .sql_number = "9223372036854775808" }, .{ .sql_number = "-9223372036854775809" },
        .{ .sql_bool = true },                    .{ .sql_bool = false },
    };
    for (bad_lits) |val| {
        var diag: Diag = .{};
        const cmp: syntax.Predicate = .{ .comparison = .{ .operand = op_s, .op = .Eq, .value = val } };
        try testing.expectError(error.TypeMismatch, bindSyntax(a, cmp, &meta, &diag));
        try testing.expect(diag.detail == .type_mismatch);
    }
    const dec_vals = [_]syntax.Literal{ .{ .sql_int = "2" }, .{ .sql_number = "1.5" } };
    try testing.expectError(
        error.TypeMismatch,
        bindSyntax(a, .{ .in_list = .{ .operand = op_s, .values = &dec_vals, .negate = false } }, &meta, null),
    );
    const big_vals = [_]syntax.Literal{ .{ .sql_int = "2" }, .{ .sql_number = "9223372036854775808" } };
    try testing.expectError(
        error.TypeMismatch,
        bindSyntax(a, .{ .in_list = .{ .operand = op_s, .values = &big_vals, .negate = false } }, &meta, null),
    );
    const btw_bad: syntax.Predicate = .{
        .between = .{ .operand = op_s, .low = .{ .sql_int = "1" }, .high = .{ .sql_int = "3" }, .negate = false },
    };
    try testing.expectError(error.TypeMismatch, bindSyntax(a, btw_bad, &meta, null));
    const like_bad: syntax.Predicate = .{
        .like = .{ .column = "status", .pattern = .{ .sql_int = "2" }, .negate = false },
    };
    try testing.expectError(error.TypeMismatch, bindSyntax(a, like_bad, &meta, null));

    // SQL quoted strings and NULL still bind as string / unknown through bindSyntax.
    const quoted_cmp: syntax.Predicate = .{
        .comparison = .{ .operand = op_s, .op = .Eq, .value = .{ .sql_string = "'02'" } },
    };
    try testing.expectEqualStrings("02", (try bindSyntax(a, quoted_cmp, &meta, null)).string.value);
    const nul_cmp: syntax.Predicate = .{ .comparison = .{ .operand = op_s, .op = .Eq, .value = .sql_null } };
    const nul = try bindSyntax(a, nul_cmp, &meta, null);
    try testing.expect(nul == .or_filter and nul.or_filter.children.len == 0);

    // Raw `--filter` text stays identical locally (`parse`) AND through split `parseSyntax -> bindSyntax` (fan-out).
    for ([_][]const u8{
        "status = 02",
        "status <> 02",
        "status = 2",
        "status = true",
        "status = '02'",
        "status IN (02, 2, true, '02')",
        "status NOT IN (02, 2, true, '02')",
    }) |expr| {
        const direct = try parse(a, expr, &meta, null);
        const pred = try parseSyntax(a, expr);
        const split = try bindSyntax(a, pred, &meta, null);
        try testing.expect(ast.eql(direct, split));
    }
    try testing.expectEqualStrings("02", (try bindSyntax(a, try parseSyntax(a, "status = 02"), &meta, null)).string.value);
    try testing.expectEqualStrings("true", (try bindSyntax(a, try parseSyntax(a, "status = true"), &meta, null)).string.value);
}

test "bindSyntax: expr_like and expr_in bind to single-pass nodes and preserve errors" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var meta = try synthFileMeta(a);
    defer meta.deinit(a);

    // lower(status) LIKE '%ok%' -> .expr_like (.contains)
    const status_col: syntax.Expr = .{ .column = "status" };
    const lower_status: syntax.Expr = .{ .call = .{ .name = "lower", .args = &.{&status_col} } };
    const xl = try bindSyntax(a, .{ .expr_like = .{
        .expr = &lower_status,
        .pattern = .{ .sql_string = "'%ok%'" },
        .negate = false,
        .fold = false,
    } }, &meta, null);
    try testing.expect(xl == .expr_like);
    try testing.expectEqual(ast.LikeKind.contains, xl.expr_like.kind);
    try testing.expectEqualStrings("ok", xl.expr_like.operand);
    try testing.expect(!xl.expr_like.negate and !xl.expr_like.fold);

    // NOT (lower(status) ILIKE '%OK%') flips negate and lowercases pattern.
    const xli = try bindSyntax(a, .{ .not_ = &.{ .expr_like = .{
        .expr = &lower_status,
        .pattern = .{ .sql_string = "'%OK%'" },
        .negate = false,
        .fold = true,
    } } }, &meta, null);
    try testing.expect(xli == .expr_like and xli.expr_like.negate and xli.expr_like.fold);
    try testing.expectEqualStrings("%ok%", xli.expr_like.operand);

    // NULL pattern yields unknown; non-string expression refuses.
    const xl_null = try bindSyntax(a, .{ .expr_like = .{
        .expr = &lower_status,
        .pattern = .sql_null,
        .negate = false,
    } }, &meta, null);
    try testing.expect(xl_null == .or_filter and xl_null.or_filter.null_member);

    const id_col: syntax.Expr = .{ .column = "id" };
    const one: syntax.Expr = .{ .number = .{ .token = "1", .floating = false } };
    const id_plus: syntax.Expr = .{ .binary = .{ .op = .add, .left = &id_col, .right = &one } };
    try testing.expectError(error.UnsupportedType, bindSyntax(a, .{ .expr_like = .{
        .expr = &id_plus,
        .pattern = .{ .sql_string = "'%1%'" },
        .negate = false,
    } }, &meta, null));

    // expr IS [NOT] NULL binds to .expr_null_check and NOT flips is_not.
    const xnull = try bindSyntax(a, .{ .expr_null_check = .{ .expr = &id_plus, .is_not = false } }, &meta, null);
    try testing.expect(xnull == .expr_null_check and !xnull.expr_null_check.is_not);
    const xnot_null = try bindSyntax(a, .{ .not_ = &.{ .expr_null_check = .{ .expr = &id_plus, .is_not = false } } }, &meta, null);
    try testing.expect(xnot_null == .expr_null_check and xnot_null.expr_null_check.is_not);

    // expr IN (strings + NULL) -> .expr_in (.string probe, null_member = true).
    const xin_str = try bindSyntax(a, .{ .expr_in = .{
        .expr = &lower_status,
        .values = &.{ .{ .string = "ok" }, .{ .string = "err" }, .null_ },
        .negate = false,
    } }, &meta, null);
    try testing.expect(xin_str == .expr_in);
    try testing.expect(xin_str.expr_in.null_member and !xin_str.expr_in.negated);
    try testing.expect(xin_str.expr_in.probe == .string);

    // expr NOT IN (mixed int + decimal) skips non-integer decimal 2.5 and keeps integer set.
    const xin_num = try bindSyntax(a, .{ .expr_in = .{
        .expr = &id_plus,
        .values = &.{
            .{ .number = .{ .token = "1", .floating = false } },
            .{ .number = .{ .token = "2.5", .floating = true } },
            .{ .number = .{ .token = "3.00", .floating = true } },
        },
        .negate = true,
    } }, &meta, null);
    try testing.expect(xin_num == .expr_in);
    try testing.expect(xin_num.expr_in.negated and !xin_num.expr_in.null_member);
    try testing.expect(xin_num.expr_in.probe == .i64);
    try testing.expect(xin_num.expr_in.probe.i64.contains(1));
    try testing.expect(!xin_num.expr_in.probe.i64.contains(2));
    try testing.expect(xin_num.expr_in.probe.i64.contains(3));

    // Incompatible literal type in expr_in still refuses with TypeMismatch.
    try testing.expectError(error.TypeMismatch, bindSyntax(a, .{ .expr_in = .{
        .expr = &lower_status,
        .values = &.{ .{ .string = "ok" }, one },
        .negate = false,
    } }, &meta, null));
}
