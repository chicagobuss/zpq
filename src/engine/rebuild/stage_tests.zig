//! Standalone tests for P9 phase-1 stage binding and materialization (`bind.StageHub`, `stage.Cache`).
//! Every expected row and error matches the frozen db97b030 CLI at -j1, -j2 and -j16.

const std = @import("std");
const c = @import("liteparser_c");
const bind = @import("bind.zig");
const plan = @import("plan.zig");
const query = @import("query.zig");
const sources = @import("sources.zig");
const stage = @import("stage.zig");
const core_memory = @import("../../core/memory.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const filter_parser = @import("../../core/filter/parser.zig");
const selection = @import("../../core/filter/selection.zig");
const sql_join = @import("../../core/expr/sql_join.zig");
const sql_lower = @import("../../core/expr/sql_lower.zig");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const testing = std.testing;

fn resolveStage(hub: *bind.StageHub, scope: ?*const bind.CteScope, name: []const u8) !plan.StageId {
    return (try hub.resolveCte(scope, name)).?.stage;
}

fn bindTestFilter(a: std.mem.Allocator, lp: *c.arena_t, qualifier: []const u8, st: bind.StageSchema, where_node: ?*const c.LpNode) !?filter_ast.Filter {
    const w = where_node orelse return null;
    const cloned: *c.LpNode = c.lp_node_clone(lp, @constCast(w)) orelse return error.OutOfMemory;
    try sql_parser.pushNotsDown(cloned, lp);
    var conds: std.ArrayList(*c.LpNode) = .empty;
    try sql_join.flatten(cloned, &conds, a);
    var lower: sql_lower.Lower = .{ .arena = a, .lp_arena = lp };
    var out: ?filter_ast.Filter = null;
    for (conds.items) |n| {
        for (try sql_join.columnRefs(n, a)) |ref| {
            if (ref.u.column_ref.table) |raw_t| {
                if (!std.ascii.eqlIgnoreCase(try sql_parser.aliasText(a, std.mem.span(raw_t)), qualifier)) return error.UnexpectedQualifier;
                ref.u.column_ref.table = null;
            }
        }
        const bound = try filter_parser.bindSyntax(a, try lower.predicate(n, 0), st.meta, null);
        out = if (out) |have| try filter_ast.join(a, true, &.{ have, bound }) else bound;
    }
    return out;
}

fn expectQueryText(want: []const u8, sql: []const u8, threads: usize) !query.Stats {
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var decline: ?bind.Decline = null;
    var res = try query.runPlanWith(testing.allocator, &ledger, sql, &decline, .{ .threads = threads });
    defer res.deinit();
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try res.writeJsonl(&out.writer);
    try testing.expectEqualStrings(want, out.written());
    return res.stats;
}

fn expectQueryAllThreads(want: []const u8, sql: []const u8) !void {
    for ([_]usize{ 1, 2, 16 }) |j| _ = try expectQueryText(want, sql, j);
}

const td = "src/engine/rebuild/testdata";
const su = "ci/fixtures/parquet/sql_uints.parquet";
const uo = "ci/fixtures/parquet/unsigned_order.parquet";

fn cellPresent(col: filter_eval.Batch.Column, row: usize) bool {
    const info = col.nullInfo();
    return if (info.def_levels) |dl| dl[row] >= info.max_def else true;
}

fn expectOptI64(want: ?i64, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqual(want, col.i64.values[row]);
}

fn expectOptU64(want: ?u64, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqual(want, @as(u64, @bitCast(col.i64.values[row])));
}

fn expectOptI32(want: ?i32, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqual(want, col.i32.values[row]);
}

fn expectOptI128(want: ?i128, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqual(want, col.i128.values[row]);
}

fn expectOptBool(want: ?bool, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqual(want, col.boolean.values[row]);
}

fn expectOptStr(want: ?[]const u8, col: filter_eval.Batch.Column, row: usize) !void {
    if (!cellPresent(col, row)) return testing.expectEqual(want, null);
    try testing.expectEqualStrings(want.?, col.string.values[row]);
}

fn keptIndices(a: std.mem.Allocator, mat: *const stage.Materialized, sel: ?selection.SelectionVector) ![]usize {
    if (sel) |s| {
        const out = try a.alloc(usize, s.count());
        var it = s.iterator();
        for (out) |*slot| slot.* = it.next().?;
        return out;
    }
    const out = try a.alloc(usize, mat.rows);
    for (out, 0..) |*slot, i| slot.* = i;
    return out;
}

fn firstSubquery(from: *const c.LpNode) ?*const c.LpNode {
    return switch (from.kind) {
        c.LP_FROM_SUBQUERY => from.u.from_subquery.select,
        c.LP_JOIN_CLAUSE => firstSubquery(from.u.join.left) orelse firstSubquery(from.u.join.right),
        else => null,
    };
}

test "rebuild query: stage joined CTE and derived table materialize into exact batches" {
    const sql =
        "WITH g AS (" ++
        "SELECT b.bucket, sum(s.amount) AS total, count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2 " ++
        "GROUP BY b.bucket ORDER BY b.bucket NULLS LAST" ++
        "), r AS (" ++
        "SELECT s.idx, s.k, s.amount, b.bucket FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2 " ++
        "ORDER BY s.idx, b.bucket NULLS LAST" ++
        "), sc AS (" ++
        "SELECT sum(s.amount) AS total, count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2" ++
        ") SELECT g.bucket FROM g JOIN (SELECT b.bucket, count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2 " ++
        "GROUP BY b.bucket ORDER BY b.bucket NULLS LAST) sub ON g.bucket = sub.bucket";
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_g = try resolveStage(&hub, scope, "g");
    const id_r = try resolveStage(&hub, scope, "r");
    const id_sc = try resolveStage(&hub, scope, "sc");
    const sub_node = firstSubquery(parsed.root.u.select.from).?;
    const id_sub = try hub.bindStageNode(scope, sub_node);
    try testing.expectEqual(@as(usize, 1), counts.parses);
    try testing.expectEqual(@as(usize, 2), files.file_opens);
    try testing.expectEqual(@as(usize, 2), files.footer_reads);
    try testing.expectEqual(@as(usize, 4), hub.stages.items.len);
    for (hub.stages.items) |sp| try testing.expectEqual(@as(usize, 0), sp.stages.len);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 2 }, hub.stages.items.len);
    defer cache.deinit();
    try cache.materializeAll(hub.stages.items, &decline);
    try testing.expectEqual(@as(usize, 4), cache.materializations);

    // 1a_joined_grouped: (20,14,2), (30,27,3), (null,19,2)
    const mg = cache.get(id_g);
    try testing.expectEqual(@as(usize, 3), mg.rows);
    try expectOptI32(20, mg.batch.cols[0], 0);
    try expectOptI64(14, mg.batch.cols[1], 0);
    try expectOptI64(2, mg.batch.cols[2], 0);
    try expectOptI32(30, mg.batch.cols[0], 1);
    try expectOptI64(27, mg.batch.cols[1], 1);
    try expectOptI64(3, mg.batch.cols[2], 1);
    try expectOptI32(null, mg.batch.cols[0], 2);
    try expectOptI64(19, mg.batch.cols[1], 2);
    try expectOptI64(2, mg.batch.cols[2], 2);

    // 1b_joined_rows: 7 rows ordered by (idx, bucket nulls last)
    const mr = cache.get(id_r);
    try testing.expectEqual(@as(usize, 7), mr.rows);
    const want_r = [_]struct { idx: i32, k: i32, amount: ?i64, bucket: ?i32 }{
        .{ .idx = 0, .k = 4, .amount = 3, .bucket = 20 },
        .{ .idx = 0, .k = 4, .amount = 3, .bucket = 30 },
        .{ .idx = 3, .k = 9, .amount = null, .bucket = null },
        .{ .idx = 4, .k = 4, .amount = 11, .bucket = 20 },
        .{ .idx = 4, .k = 4, .amount = 11, .bucket = 30 },
        .{ .idx = 5, .k = -3, .amount = 13, .bucket = 30 },
        .{ .idx = 7, .k = 9, .amount = 19, .bucket = null },
    };
    for (want_r, 0..) |w, i| {
        try expectOptI32(w.idx, mr.batch.cols[0], i);
        try expectOptI32(w.k, mr.batch.cols[1], i);
        try expectOptI64(w.amount, mr.batch.cols[2], i);
        try expectOptI32(w.bucket, mr.batch.cols[3], i);
    }

    // 1c_joined_scalar: (60, 7)
    const ms = cache.get(id_sc);
    try testing.expectEqual(@as(usize, 1), ms.rows);
    try expectOptI64(60, ms.batch.cols[0], 0);
    try expectOptI64(7, ms.batch.cols[1], 0);

    // derived table sub: (20,2), (30,3), (null,2)
    const msub = cache.get(id_sub);
    try testing.expectEqual(@as(usize, 3), msub.rows);
    try expectOptI32(20, msub.batch.cols[0], 0);
    try expectOptI32(30, msub.batch.cols[0], 1);
    try expectOptI32(null, msub.batch.cols[0], 2);
}

test "rebuild query: stage UINT_32 above 2^31 and all column types through groupedColumns" {
    const sql =
        "WITH u AS (" ++
        "SELECT b.u8, b.u32, count(*) AS n FROM '" ++ su ++ "' a JOIN '" ++ su ++ "' b ON a.id = b.id " ++
        "GROUP BY b.u8, b.u32 ORDER BY b.u32 NULLS FIRST" ++
        "), uo AS (" ++
        "SELECT d.u8, d.u16, d.u32, d.u64, count(*) AS n FROM '" ++ uo ++ "' f JOIN '" ++ uo ++ "' d ON f.i = d.i " ++
        "WHERE d.u32 > 4294967290 GROUP BY d.u8, d.u16, d.u32, d.u64 ORDER BY d.u32, d.u64 LIMIT 5" ++
        "), t AS (" ++
        "SELECT a.k, a.u1, a.u8, a.b, a.f, a.d, a.de, a.dt, a.ts, a.tx, a.id_, a.bl, avg(a.de) * 2 AS m2, count(*) AS n " ++
        "FROM '" ++ td ++ "/types_many.parquet' a JOIN '" ++ td ++ "/types_once.parquet' o ON a.k = o.k " ++
        "WHERE a.id < 4 GROUP BY a.k, a.u1, a.u8, a.b, a.f, a.d, a.de, a.dt, a.ts, a.tx, a.id_, a.bl ORDER BY a.k" ++
        ") SELECT u.u32 FROM u JOIN uo ON u.u32 = uo.u32 WHERE u.u32 > 2147483647 AND uo.u32 >= 4294967294";
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_u = try resolveStage(&hub, scope, "u");
    const id_uo = try resolveStage(&hub, scope, "uo");
    const id_t = try resolveStage(&hub, scope, "t");

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 2 }, hub.stages.items.len);
    defer cache.deinit();
    try cache.materializeAll(hub.stages.items, &decline);

    // UINT_32 values stay on .i64 (zero-extended, never narrowed to raw i32).
    const mu = cache.get(id_u);
    try testing.expect(mu.batch.cols[1] == .i64);
    const want_u32 = [_]?i64{ null, 0, 3, 127, 128, 255, 2147483648, 4294967295 };
    try testing.expectEqual(want_u32.len, mu.rows);
    for (want_u32, 0..) |w, i| try expectOptI64(w, mu.batch.cols[1], i);
    const f_u = try bindTestFilter(a, parsed.lp, "u", hub.schemaOf(id_u), parsed.root.u.select.where.*.u.binary.left);
    const sel_u = try stage.selectBinding(a, mu, f_u);
    const kept_u = try keptIndices(a, mu, sel_u);
    try testing.expectEqualSlices(usize, &.{ 6, 7 }, kept_u);
    try expectOptI64(1, mu.batch.cols[0], kept_u[0]);
    try expectOptI64(2147483648, mu.batch.cols[1], kept_u[0]);
    try expectOptI64(2, mu.batch.cols[0], kept_u[1]);
    try expectOptI64(4294967295, mu.batch.cols[1], kept_u[1]);

    // unsigned_order: u8, u16, u32, u64 + filter >= 4294967294
    const muo = cache.get(id_uo);
    try testing.expectEqual(@as(usize, 5), muo.rows);
    try testing.expect(muo.batch.cols[2] == .i64);
    try expectOptI64(255, muo.batch.cols[0], 4);
    try expectOptI64(767, muo.batch.cols[1], 4);
    try expectOptI64(4294967295, muo.batch.cols[2], 4);
    try expectOptU64(18446744073709551615, muo.batch.cols[3], 4);
    const f_uo = try bindTestFilter(a, parsed.lp, "uo", hub.schemaOf(id_uo), parsed.root.u.select.where.*.u.binary.right);
    const kept_uo = try keptIndices(a, muo, try stage.selectBinding(a, muo, f_uo));
    try testing.expectEqualSlices(usize, &.{ 3, 4 }, kept_uo);

    // types_many: all lanes, owned strings, NULLs, and post-agg DECIMAL avg(de) * 2
    const mt = cache.get(id_t);
    try testing.expectEqual(@as(usize, 4), mt.rows);
    try expectOptI64(0, mt.batch.cols[0], 0);
    try expectOptI64(null, mt.batch.cols[1], 0);
    try expectOptU64(null, mt.batch.cols[2], 0);
    try expectOptBool(null, mt.batch.cols[3], 0);
    try testing.expect(!cellPresent(mt.batch.cols[4], 0));
    try testing.expect(!cellPresent(mt.batch.cols[5], 0));
    try expectOptI128(null, mt.batch.cols[6], 0);
    try expectOptI32(null, mt.batch.cols[7], 0);
    try expectOptI64(null, mt.batch.cols[8], 0);
    try expectOptStr(null, mt.batch.cols[9], 0);
    try expectOptStr(null, mt.batch.cols[10], 0);
    try expectOptStr(null, mt.batch.cols[11], 0);
    try expectOptI128(null, mt.batch.cols[12], 0);
    try expectOptI64(1, mt.batch.cols[13], 0);

    try expectOptI64(1, mt.batch.cols[0], 1);
    try expectOptI64(191, mt.batch.cols[1], 1);
    try expectOptU64(18446744073709551614, mt.batch.cols[2], 1);
    try expectOptBool(true, mt.batch.cols[3], 1);
    try testing.expect(std.math.isNan(mt.batch.cols[4].f32.values[1]));
    try testing.expect(std.math.isNan(mt.batch.cols[5].f64.values[1]));
    try expectOptI128(-275, mt.batch.cols[6], 1);
    try expectOptI32(-11, mt.batch.cols[7], 1);
    try expectOptI64(-29000000, mt.batch.cols[8], 1);
    try expectOptStr("é1", mt.batch.cols[9], 1);
    try expectOptStr(&[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 }, mt.batch.cols[10], 1);
    try expectOptStr(&.{ 0xff, 0x00, '1' }, mt.batch.cols[11], 1);
    try expectOptI128(-5500000, mt.batch.cols[12], 1);

    try expectOptI64(2, mt.batch.cols[0], 2);
    try expectOptI64(192, mt.batch.cols[1], 2);
    try expectOptU64(18446744073709551613, mt.batch.cols[2], 2);
    try expectOptBool(false, mt.batch.cols[3], 2);
    try testing.expect(std.math.isNegativeInf(mt.batch.cols[4].f32.values[2]));
    try testing.expect(std.math.isPositiveInf(mt.batch.cols[5].f64.values[2]));
    try expectOptI128(-250, mt.batch.cols[6], 2);
    try expectOptI32(-10, mt.batch.cols[7], 2);
    try expectOptI64(-28000000, mt.batch.cols[8], 2);
    try expectOptStr("éé2", mt.batch.cols[9], 2);
    try expectOptStr(&[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2 }, mt.batch.cols[10], 2);
    try expectOptStr(&.{ 0xff, 0x00, '2' }, mt.batch.cols[11], 2);
    try expectOptI128(-5000000, mt.batch.cols[12], 2);
}

test "rebuild query: stage CTE used directly and through a child with different non-key filters" {
    const sql =
        "WITH c AS (" ++
        "SELECT s.idx, s.k, s.amount, b.bucket FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2 " ++
        "ORDER BY s.idx, b.bucket NULLS LAST" ++
        "), d AS (" ++
        "SELECT c.k, sum(c.amount) AS s FROM c JOIN '" ++ td ++ "/build.parquet' b2 ON c.k = b2.k " ++
        "WHERE c.amount > 5 GROUP BY c.k" ++
        ") SELECT c.idx FROM c JOIN d ON c.k = d.k WHERE c.amount <= 5";
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_direct = try resolveStage(&hub, scope, "c");
    const d_scope = bind.cteScopeFor(scope, "d").?;
    const id_child = try resolveStage(&hub, &d_scope, "c");
    try testing.expectEqual(id_direct, id_child);
    try testing.expectEqual(@as(usize, 1), hub.stages.items.len);

    const d_sel = parsed.root.u.select.with.*.u.with.ctes.items[1].*.u.cte.select;
    const f_le5 = try bindTestFilter(a, parsed.lp, "c", hub.schemaOf(id_direct), parsed.root.u.select.where);
    const f_gt5 = try bindTestFilter(a, parsed.lp, "c", hub.schemaOf(id_child), d_sel.*.u.select.where);
    const rel_direct = bind.stageRelation(@fromBackingInt(0), "c", id_direct, hub.schemaOf(id_direct), f_le5);
    const rel_child = bind.stageRelation(@fromBackingInt(0), "c", id_child, hub.schemaOf(id_child), f_gt5);
    try testing.expectEqual(@as(usize, 0), rel_direct.arms.len);
    try testing.expect(rel_direct.stage != null);
    try testing.expectEqual(@as(usize, 0), rel_child.arms.len);
    try testing.expect(rel_child.stage != null);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 2 }, hub.stages.items.len);
    defer cache.deinit();
    const m1 = try cache.ensure(id_direct, hub.stages.items, &decline);
    const used1 = ledger.used.load(.monotonic);
    const m2 = try cache.ensure(id_child, hub.stages.items, &decline);
    const used2 = ledger.used.load(.monotonic);
    try testing.expectEqual(m1, m2);
    try testing.expectEqual(used1, used2);
    try testing.expectEqual(@as(usize, 1), cache.materializations);

    // 1d_nonkey_le5: (0,4,3,20), (0,4,3,30)
    const k_le5 = try keptIndices(a, m1, try stage.selectBinding(a, m1, rel_direct.stage.?.filter));
    try testing.expectEqualSlices(usize, &.{ 0, 1 }, k_le5);
    try expectOptI64(3, m1.batch.cols[2], k_le5[0]);
    try expectOptI32(20, m1.batch.cols[3], k_le5[0]);
    try expectOptI32(30, m1.batch.cols[3], k_le5[1]);

    // 1e_nonkey_gt5: (4,4,11,20), (4,4,11,30), (5,-3,13,30), (7,9,19,null)
    const k_gt5 = try keptIndices(a, m1, try stage.selectBinding(a, m1, rel_child.stage.?.filter));
    try testing.expectEqualSlices(usize, &.{ 3, 4, 5, 6 }, k_gt5);
    try expectOptI64(11, m1.batch.cols[2], k_gt5[0]);
    try expectOptI64(13, m1.batch.cols[2], k_gt5[2]);
    try expectOptI64(19, m1.batch.cols[2], k_gt5[3]);
    try expectOptI32(null, m1.batch.cols[3], k_gt5[3]);

    // Immutable cached batch still keeps all 7 rows unfiltered.
    try testing.expect((try stage.selectBinding(a, m1, null)) == null);
    try testing.expectEqual(@as(usize, 7), m1.rows);
}

test "rebuild query: stage empty-result stage keeps stage backing and 0-row typed batch" {
    const sql =
        "WITH eg AS (" ++
        "SELECT b.bucket, count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k = b.k WHERE s.idx < 0 GROUP BY b.bucket" ++
        "), es AS (" ++
        "SELECT count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k = b.k HAVING count(*) > 999" ++
        ") SELECT eg.bucket FROM eg JOIN es ON eg.n = es.n";
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_eg = try resolveStage(&hub, scope, "eg");
    const id_es = try resolveStage(&hub, scope, "es");
    const rel_eg = bind.stageRelation(@fromBackingInt(0), "eg", id_eg, hub.schemaOf(id_eg), null);
    const rel_es = bind.stageRelation(@fromBackingInt(1), "es", id_es, hub.schemaOf(id_es), null);
    try testing.expectEqual(@as(usize, 0), rel_eg.arms.len);
    try testing.expect(rel_eg.stage != null);
    try testing.expectEqual(@as(usize, 0), rel_es.arms.len);
    try testing.expect(rel_es.stage != null);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{}, hub.stages.items.len);
    defer cache.deinit();
    try cache.materializeAll(hub.stages.items, &decline);
    const meg = cache.get(id_eg);
    const mes = cache.get(id_es);
    try testing.expectEqual(@as(usize, 0), meg.rows);
    try testing.expectEqual(@as(usize, 0), meg.batch.num_rows);
    try testing.expectEqual(@as(usize, 2), meg.batch.cols.len);
    try testing.expect(meg.batch.cols[0] == .i32 and meg.batch.cols[1] == .i64);
    try testing.expectEqual(@as(usize, 0), mes.rows);
    try testing.expectEqual(@as(usize, 1), mes.batch.cols.len);
    try testing.expect(mes.batch.cols[0] == .i64);
}

fn expectCteError(sql: []const u8, cte_name: []const u8, want_err: anyerror, want_decline: ?bind.Decline) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = hub.pushWith(parsed.root.u.select.with, null) catch |err| {
        try testing.expectEqual(want_err, err);
        try testing.expectEqual(want_decline, decline);
        return;
    };
    try testing.expectError(want_err, hub.resolveCte(scope, cte_name));
    try testing.expectEqual(want_decline, decline);
}

test "rebuild bind: stage CTE cycles raise CteCircular and visibility matches frozen CLI" {
    // Direct cycle (sql_cte.zig:645) and nested derived subquery cycle (sql_cte.zig:646) and nested WITH cycle.
    try expectCteError("WITH c AS (SELECT * FROM c) SELECT * FROM c", "c", error.CteCircular, null);
    try expectCteError(
        "WITH b AS (SELECT a.k FROM '" ++ td ++ "/probe.parquet' a JOIN '" ++ td ++ "/build.parquet' d ON a.k = d.k), " ++
            "c AS (SELECT b.k FROM b JOIN (SELECT k FROM c) z ON b.k = z.k) SELECT * FROM c",
        "c",
        error.CteCircular,
        null,
    );
    try expectCteError("WITH a AS (WITH b AS (SELECT k FROM a) SELECT k FROM b) SELECT * FROM a", "a", error.CteCircular, null);
    // Forward reference declines .relation, never CteCircular.
    try expectCteError("WITH a AS (SELECT k FROM b), b AS (SELECT k FROM '" ++ td ++ "/probe.parquet') SELECT * FROM a", "a", error.RebuildDeclined, .relation);
    // Recursive, duplicate, column list, staged UNION ALL, and unaliased aggregate declines.
    try expectCteError("WITH RECURSIVE c AS (SELECT k FROM '" ++ td ++ "/probe.parquet') SELECT * FROM c", "c", error.RebuildDeclined, .cte);
    try expectCteError("WITH c AS (SELECT k FROM '" ++ td ++ "/probe.parquet'), C AS (SELECT k FROM '" ++ td ++ "/build.parquet') SELECT * FROM c", "c", error.RebuildDeclined, .cte);
    try expectCteError("WITH c(k) AS (SELECT k FROM '" ++ td ++ "/probe.parquet') SELECT * FROM c", "c", error.RebuildDeclined, .cte);
    try expectCteError(
        "WITH c AS (SELECT s.k FROM '" ++ td ++ "/probe.parquet' s JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 " ++
            "UNION ALL SELECT s.k FROM '" ++ td ++ "/probe.parquet' s JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx > 2) SELECT * FROM c",
        "c",
        error.RebuildDeclined,
        .cte,
    );
    try expectCteError(
        "WITH c AS (SELECT sum(s.amount) FROM '" ++ td ++ "/probe.parquet' s JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2) SELECT * FROM c",
        "c",
        error.RebuildDeclined,
        .select_item,
    );

    // Unused circular CTE does not block resolving a healthy sibling; inner WITH shadows outer CTE cleanly.
    {
        const sql =
            "WITH c AS (SELECT * FROM c), ok AS (" ++
            "SELECT s.k FROM '" ++ td ++ "/probe.parquet' s JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2" ++
            ") SELECT sub.k FROM (WITH ok AS (" ++
            "SELECT s.k FROM '" ++ td ++ "/probe.parquet' s JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx > 3" ++
            ") SELECT ok.k FROM ok) sub";
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        var files: sources.Sources = .{ .arena = a };
        defer files.deinit();
        var counts: bind.Counts = .{};
        var decline: ?bind.Decline = null;
        var parsed = try bind.parseSelect(a, sql, &decline, &counts);
        defer parsed.deinit();
        var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
        const outer = try hub.pushWith(parsed.root.u.select.with, null);
        const id_outer = try resolveStage(&hub, outer, "ok");
        const sub_node = firstSubquery(parsed.root.u.select.from).?;
        const inner = try hub.pushWith(sub_node.u.select.with, outer);
        const id_inner = try resolveStage(&hub, inner, "ok");
        try testing.expect(id_outer != id_inner);
    }

    // Depth > max_stage_depth (65 nested derived tables) declines .cte.
    var sql_buf: std.ArrayList(u8) = .empty;
    defer sql_buf.deinit(testing.allocator);
    try sql_buf.appendSlice(testing.allocator, "WITH d AS (");
    for (0..65) |_| try sql_buf.appendSlice(testing.allocator, "SELECT k FROM (");
    try sql_buf.appendSlice(testing.allocator, "SELECT k FROM '" ++ td ++ "/probe.parquet'");
    for (0..65) |_| try sql_buf.appendSlice(testing.allocator, ") z");
    try sql_buf.appendSlice(testing.allocator, ") SELECT * FROM d");
    try expectCteError(sql_buf.items, "d", error.RebuildDeclined, .cte);
}

test "rebuild query: stage budget charged once, tight budget refuses cleanly, and wide SUM raises AggIntTooWide" {
    const ok_sql =
        "WITH g AS (" ++
        "SELECT b.bucket, sum(s.amount) AS total, count(*) AS n FROM '" ++ td ++ "/probe.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k + 3 = b.k WHERE s.idx < 2 OR s.idx > 2 " ++
        "GROUP BY b.bucket ORDER BY b.bucket NULLS LAST" ++
        ") SELECT g.bucket FROM g";
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, ok_sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_g = try resolveStage(&hub, scope, "g");

    var limit: usize = 0;
    var refused: usize = 0;
    var passed: usize = 0;
    while (limit < 200_000) : (limit += 1999) {
        var ledger: core_memory.SharedBudget = .{ .limit = limit };
        decline = null;
        var cache = stage.Cache.init(testing.allocator, &ledger, &files, .{}, hub.stages.items.len) catch |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            try testing.expectEqual(@as(?bind.Decline, null), decline);
            try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
            refused += 1;
            continue;
        };
        defer {
            cache.deinit();
            std.debug.assert(ledger.used.load(.monotonic) == 0);
        }
        if (cache.ensure(id_g, hub.stages.items, &decline)) |mat| {
            try testing.expectEqual(@as(usize, 3), mat.rows);
            const used1 = ledger.used.load(.monotonic);
            _ = try cache.ensure(id_g, hub.stages.items, &decline);
            try testing.expectEqual(used1, ledger.used.load(.monotonic));
            try testing.expectEqual(@as(usize, 1), cache.materializations);
            passed += 1;
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            try testing.expectEqual(@as(?bind.Decline, null), decline);
            refused += 1;
        }
    }
    try testing.expect(refused > 0 and passed > 0);

    // Wide SUM exceeding i64 raises AggIntTooWide, matching frozen db97b030 CLI.
    const wide_sql =
        "WITH c AS (SELECT b.bucket, sum(s.amount) AS total FROM '" ++ td ++ "/big.parquet' s " ++
        "JOIN '" ++ td ++ "/build.parquet' b ON s.k = b.k - 5 GROUP BY b.bucket) SELECT * FROM c";
    var w_parsed = try bind.parseSelect(a, wide_sql, &decline, &counts);
    defer w_parsed.deinit();
    var w_hub = bind.StageHub.init(a, w_parsed, files.interface(), &decline);
    const w_scope = try w_hub.pushWith(w_parsed.root.u.select.with, null);
    const w_id = try resolveStage(&w_hub, w_scope, "c");
    var w_ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var w_cache = try stage.Cache.init(testing.allocator, &w_ledger, &files, .{}, w_hub.stages.items.len);
    defer w_cache.deinit();
    try testing.expectError(error.AggIntTooWide, w_cache.ensure(w_id, w_hub.stages.items, &decline));
}

// Checkpoint A end-to-end expectations verbatim from frozen db97b030 CLI at -j1, -j2, -j16.
test "rebuild query: stage CTEs end-to-end reuse, filtered LEFT probe, empty stages, and UINT_32" {
    // Reused stage CTE with distinct non-key binding filters (both aliases hit one materialized batch).
    try expectQueryAllThreads(
        "{\"ai\":0,\"bi\":4,\"am\":3,\"bm\":11}\n",
        "with c as (select idx, k, max(amount) as m from '" ++ td ++ "/probe.parquet' group by idx, k) " ++
            "select a.idx as ai, b.idx as bi, a.m as am, b.m as bm from c a join c b on a.k = b.k " ++
            "where a.idx <= 2 and b.idx >= 4 order by a.idx, b.idx",
    );
    // Filtered staged probe on a LEFT JOIN (SELECT * forces materialization, not cte_arms; idx 0..3 must not pad back).
    try expectQueryAllThreads(
        \\{"idx":4,"k":4,"bucket":30}
        \\{"idx":4,"k":4,"bucket":20}
        \\{"idx":5,"k":-3,"bucket":30}
        \\{"idx":6,"k":6,"bucket":null}
        \\{"idx":7,"k":9,"bucket":null}
        \\
    ,
        "with c as (select * from '" ++ td ++ "/probe.parquet' where idx >= 0) " ++
            "select c.idx, c.k, b.bucket from c left join '" ++ td ++ "/build.parquet' b on c.k + 3 = b.k " ++
            "where c.amount > 10 order by c.idx nulls last",
    );
    // Filtered staged dimension compacted before index build.
    try expectQueryAllThreads(
        "{\"n\":2,\"s\":40}\n",
        "with d as (select k, bucket from '" ++ td ++ "/build.parquet' where k >= 0 group by k, bucket) " ++
            "select count(*) as n, sum(d.bucket) as s from '" ++ td ++ "/probe.parquet' p join d on p.k = d.k - 3 " ++
            "where d.bucket = 20 and p.idx < 6",
    );
    // Empty stage as build (LEFT keeps probe rows with NULLs; INNER emits 0) and as probe (LEFT emits 0).
    try expectQueryAllThreads(
        "{\"n\":8,\"m\":0}\n",
        "with e as (select k, bucket from '" ++ td ++ "/build.parquet' where k < -999 group by k, bucket) " ++
            "select count(*) as n, count(e.bucket) as m from '" ++ td ++ "/probe.parquet' p left join e on p.k = e.k",
    );
    try expectQueryAllThreads(
        "{\"n\":0}\n",
        "with e as (select k, bucket from '" ++ td ++ "/build.parquet' where k < -999 group by k, bucket) " ++
            "select count(*) as n from '" ++ td ++ "/probe.parquet' p join e on p.k = e.k",
    );
    try expectQueryAllThreads(
        "{\"n\":0}\n",
        "with e as (select * from '" ++ td ++ "/probe.parquet' where idx < 0) " ++
            "select count(*) as n from e left join '" ++ td ++ "/build.parquet' b on e.k = b.k",
    );
    // UINT_32 above 2^31 carried end-to-end through both streamed and built stages.
    try expectQueryAllThreads(
        \\{"id":5,"u32":2147483648,"bucket":null}
        \\{"id":6,"u32":4294967295,"bucket":null}
        \\
    ,
        "with u as (select * from '" ++ su ++ "' where id >= 0) " ++
            "select u.id, u.u32, b.bucket from u left join '" ++ td ++ "/build.parquet' b on u.id = b.k " ++
            "where u.u32 >= 2147483648 order by u.id",
    );
    try expectQueryAllThreads(
        \\{"idx":3,"u32":2147483648}
        \\{"idx":4,"u32":4294967295}
        \\
    ,
        "with u as (select id, u32 from '" ++ su ++ "' group by id, u32) " ++
            "select b.idx, u.u32 from '" ++ td ++ "/build.parquet' b join u on b.idx = u.id - 2 " ++
            "where u.u32 >= 2147483648 order by b.idx",
    );
    // 1-table GROUP BY CTE on a LEFT JOIN.
    try expectQueryAllThreads(
        \\{"k":-3,"n":1,"bucket":30}
        \\{"k":4,"n":2,"bucket":30}
        \\{"k":4,"n":2,"bucket":20}
        \\{"k":6,"n":1,"bucket":null}
        \\{"k":9,"n":2,"bucket":null}
        \\
    ,
        "with c as (select k, count(*) as n from '" ++ td ++ "/probe.parquet' where k < 100 group by k) " ++
            "select a.k, a.n, b.bucket from c a left join '" ++ td ++ "/build.parquet' b on a.k + 3 = b.k " ++
            "order by a.k nulls last",
    );
    // Filtered stage stream order (`footerRows` reports exact `stage_sel.count()`, zero count passes).
    const order_stats = try expectQueryText(
        \\{"idx":4,"bucket":30}
        \\{"idx":4,"bucket":20}
        \\{"idx":5,"bucket":30}
        \\
    ,
        "with big as (select k, idx from '" ++ td ++ "/probe.parquet' where idx >= 0 group by k, idx), " ++
            "sm as (select k, bucket from '" ++ td ++ "/build.parquet' group by k, bucket) " ++
            "select big.idx, sm.bucket from big join sm on big.k = sm.k - 3 where big.idx >= 4 and sm.bucket is not null",
        2,
    );
    try testing.expectEqual(@as(usize, 0), order_stats.count_passes);
}

test "rebuild query: stage multi-chunk streamed probe (>65,536 rows) uses chunk-local indices" {
    const engine_write = @import("../write.zig");
    const consumer = @import("../../core/consumer.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    const local_fs = @import("../../local_fs.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const big_path = try std.fmt.allocPrint(testing.allocator, "{s}/big_stage.parquet", .{tmp.path});
    defer testing.allocator.free(big_path);
    const dim_path = try std.fmt.allocPrint(testing.allocator, "{s}/dim_stage.parquet", .{tmp.path});
    defer testing.allocator.free(dim_path);

    const n_rows: usize = 70_000;
    const ids = try testing.allocator.alloc(i32, n_rows);
    defer testing.allocator.free(ids);
    const ks = try testing.allocator.alloc(i32, n_rows);
    defer testing.allocator.free(ks);
    const vs = try testing.allocator.alloc(i64, n_rows);
    defer testing.allocator.free(vs);
    for (0..n_rows) |i| {
        ids[i] = @intCast(i);
        ks[i] = @intCast(i % 10);
        vs[i] = @intCast(i * 3);
    }
    var write_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer write_arena.deinit();
    const wa = write_arena.allocator();
    {
        const fd = try engine_write.createFile(big_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "id", .col = .{ .i32 = .{ .values = ids } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "k", .col = .{ .i32 = .{ .values = ks } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, n_rows, .SNAPPY, .{}, .{});
    }
    {
        const fd = try engine_write.createFile(dim_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        var dks = [_]i32{ 0, 1, 2, 4, 5, 6, 7, 8, 9 };
        var dws = [_]i64{ 100, 101, 102, 104, 105, 106, 107, 108, 109 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i32 = .{ .values = &dks } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "w", .col = .{ .i64 = .{ .values = &dws } }, .parquet_type = .INT64, .nullable = false },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, dks.len, .SNAPPY, .{}, .{});
    }

    // Spans chunk 0 ([0..65_536)) and chunk 1 ([65_536..70_000)); k=3 is absent from dim so id=65543 pads NULL.
    const sql = try std.fmt.allocPrint(
        testing.allocator,
        "with s as (select * from '{s}' where id >= 0) " ++
            "select s.id, s.v, d.w from s left join '{s}' d on s.k = d.k " ++
            "where s.id >= 65532 and s.id < 65546 order by s.id",
        .{ big_path, dim_path },
    );
    defer testing.allocator.free(sql);
    var want_buf: std.Io.Writer.Allocating = .init(testing.allocator);
    defer want_buf.deinit();
    for (65532..65546) |i| {
        if (i % 10 == 3) {
            try want_buf.writer.print("{{\"id\":{d},\"v\":{d},\"w\":null}}\n", .{ i, i * 3 });
        } else {
            try want_buf.writer.print("{{\"id\":{d},\"v\":{d},\"w\":{d}}}\n", .{ i, i * 3, 100 + (i % 10) });
        }
    }
    try expectQueryAllThreads(want_buf.written(), sql);
    // Also test a stage with >65,536 rows shrunk by its binding filter so footerRows picks the smaller stage cleanly.
    const f_sql = try std.fmt.allocPrint(
        testing.allocator,
        "with s as (select * from '{s}' where id >= 0) " ++
            "select s.id, s.v, d.w from s join '{s}' d on s.k = d.k " ++
            "where s.id >= 69997 order by s.id",
        .{ big_path, dim_path },
    );
    defer testing.allocator.free(f_sql);
    const f_stats = try expectQueryText(
        \\{"id":69997,"v":209991,"w":107}
        \\{"id":69998,"v":209994,"w":108}
        \\{"id":69999,"v":209997,"w":109}
        \\
    ,
        f_sql,
        2,
    );
    try testing.expectEqual(@as(usize, 0), f_stats.count_passes);
}

fn expectPlanDeclined(want: bind.Decline, sql: []const u8) !void {
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var decline: ?bind.Decline = null;
    try testing.expectError(error.RebuildDeclined, query.runPlanWith(testing.allocator, &ledger, sql, &decline, .{}));
    try testing.expectEqual(@as(?bind.Decline, want), decline);
}

// Checkpoint B end-to-end expectations verbatim from frozen db97b030 CLI at -j1, -j2, -j16.
test "rebuild query: derived tables, quoted simplifyLeftJoins, outer stage wrapper, and DS64/DS65 shapes" {
    // simplifyLeftJoins over a derived-table leaf with a quoted alias (AST stays immutable).
    try expectQueryAllThreads(
        \\{"idx":0,"bucket":20}
        \\{"idx":4,"bucket":20}
        \\
    ,
        "select \"my s\".idx, b.bucket from " ++
            "(select idx, k from '" ++ td ++ "/probe.parquet' where idx >= 0 and k < 100) \"my s\" " ++
            "left join '" ++ td ++ "/build.parquet' b on \"my s\".k + 3 = b.k " ++
            "where b.bucket = 20 order by \"my s\".idx",
    );
    // Single-stage outer wrappers: SELECT *, SELECT q.*, and unaliased derived table.
    const wrapper_want =
        \\{"bucket":20,"n":2}
        \\{"bucket":30,"n":3}
        \\{"bucket":null,"n":2}
        \\
    ;
    try expectQueryAllThreads(
        wrapper_want,
        "select * from (select b.bucket, count(*) as n from '" ++ td ++ "/probe.parquet' s " ++
            "join '" ++ td ++ "/build.parquet' b on s.k + 3 = b.k where s.idx <> 2 group by b.bucket) q " ++
            "order by q.bucket nulls last",
    );
    try expectQueryAllThreads(
        wrapper_want,
        "select q.* from (select b.bucket, count(*) as n from '" ++ td ++ "/probe.parquet' s " ++
            "join '" ++ td ++ "/build.parquet' b on s.k + 3 = b.k where s.idx <> 2 group by b.bucket) q " ++
            "where q.n >= 2 order by q.bucket nulls last",
    );
    try expectQueryAllThreads(
        wrapper_want,
        "select bucket, n from (select b.bucket, count(*) as n from '" ++ td ++ "/probe.parquet' s " ++
            "join '" ++ td ++ "/build.parquet' b on s.k + 3 = b.k where s.idx <> 2 group by b.bucket) " ++
            "order by bucket nulls last",
    );
    // Joined CTE reused with distinct non-key binding filters.
    try expectQueryAllThreads(
        \\{"ai":0,"bi":4,"bucket":20}
        \\{"ai":0,"bi":4,"bucket":20}
        \\{"ai":0,"bi":4,"bucket":30}
        \\{"ai":0,"bi":4,"bucket":30}
        \\
    ,
        "with j as (select s.idx, s.k, b.bucket from '" ++ td ++ "/probe.parquet' s " ++
            "join '" ++ td ++ "/build.parquet' b on s.k + 3 = b.k where s.idx <> 2) " ++
            "select a.idx as ai, b.idx as bi, a.bucket from j a join j b on a.k = b.k " ++
            "where a.idx <= 0 and b.idx >= 4 order by a.idx, b.idx, a.bucket",
    );
    // Nonempty DS65-shaped counterpart: nested derived tables with residual comparison.
    try expectQueryAllThreads(
        \\{"k":-3,"avg_amt":13,"tot":13}
        \\{"k":4,"avg_amt":7,"tot":14}
        \\{"k":6,"avg_amt":17,"tot":17}
        \\{"k":9,"avg_amt":19,"tot":19}
        \\{"k":2147483647,"avg_amt":7,"tot":7}
        \\
    ,
        "select s.k, s.avg_amt, t.tot from " ++
            "(select k, avg(tot) as avg_amt from " ++
            "(select k, idx, sum(amount) as tot from '" ++ td ++ "/probe.parquet' where k is not null group by k, idx) sa " ++
            "group by k) s " ++
            "join (select k, sum(amount) as tot from '" ++ td ++ "/probe.parquet' where k is not null group by k) t " ++
            "on s.k = t.k where t.tot >= s.avg_amt order by s.k",
    );
    // Nonempty DS64-shaped counterpart: chained joined CTEs with HAVING and self-join.
    try expectQueryAllThreads(
        "{\"k\":4,\"s1\":28,\"c2\":4}\n",
        "with cs_ui as (select s.k, sum(s.amount) as sale, count(*) as cnt from '" ++ td ++ "/probe.parquet' s " ++
            "join '" ++ td ++ "/build.parquet' b on s.k + 3 = b.k where s.idx <> 2 " ++
            "group by s.k having sum(s.amount) > 5), " ++
            "cross_s as (select cs_ui.k, cs_ui.sale, cs_ui.cnt from cs_ui " ++
            "join '" ++ td ++ "/build.parquet' b2 on cs_ui.k + 3 = b2.k where b2.bucket = 20) " ++
            "select c1.k, c1.sale as s1, c2.cnt as c2 from cross_s c1 join cross_s c2 on c1.k = c2.k order by c1.k",
    );
    // Declined derived forms keep .join_kind; multi-table SELECT * stays .select_item; plain 1-table file stays .from.
    try expectPlanDeclined(
        .join_kind,
        "select b.bucket from (select k from '" ++ td ++ "/probe.parquet' where idx >= 0) " ++
            "join '" ++ td ++ "/build.parquet' b on k = b.k",
    );
    try expectPlanDeclined(
        .join_kind,
        "select s.k from (select k from '" ++ td ++ "/probe.parquet' where idx >= 0) s " ++
            "join '" ++ td ++ "/build.parquet' b using (k)",
    );
    try expectPlanDeclined(
        .join_kind,
        "select a.k from '" ++ td ++ "/probe.parquet' a " ++
            "left join ('" ++ td ++ "/build.parquet' b join '" ++ td ++ "/build.parquet' c on b.k = c.k) on a.k = b.k",
    );
    try expectPlanDeclined(
        .select_item,
        "select * from '" ++ td ++ "/probe.parquet' a join '" ++ td ++ "/build.parquet' b on a.k = b.k",
    );
    try expectPlanDeclined(.from, "select idx from '" ++ td ++ "/probe.parquet'");
}

// Catches footerRows returning mat.rows instead of stage_sel.count() on a filtered stage:
// unfiltered big has 8 rows (> build's 5), filtered big keeps 4 (< 5), so build must be probed.
// Frozen db97b030 CLI output verified verbatim at -j1, -j2, -j16.
test "rebuild query: stage footerRows uses kept count for join probe order" {
    const sql =
        "with big as (select * from '" ++ td ++ "/probe.parquet' where idx >= 0) " ++
        "select big.idx, b.bucket from big join '" ++ td ++ "/build.parquet' b on big.k + 3 = b.k " ++
        "where big.idx >= 4";
    const want =
        \\{"idx":4,"bucket":30}
        \\{"idx":7,"bucket":null}
        \\{"idx":4,"bucket":20}
        \\{"idx":5,"bucket":30}
        \\
    ;
    try expectQueryAllThreads(want, sql);
    const stats = try expectQueryText(want, sql, 2);
    try testing.expectEqual(@as(usize, 0), stats.count_passes);
}

test "rebuild query: plain grouped stage uses TypedAnswer across all types, NULLs, avg, and empty stages" {
    const consumer = @import("../../core/consumer.zig");
    const engine_write = @import("../write.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    const local_fs = @import("../../local_fs.zig");
    const scan = @import("../../core/scan.zig");

    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const dec_path = try std.fmt.allocPrint(testing.allocator, "{s}/dec_wide.parquet", .{tmp.path});
    defer testing.allocator.free(dec_path);
    const null_path = try std.fmt.allocPrint(testing.allocator, "{s}/all_null.parquet", .{tmp.path});
    defer testing.allocator.free(null_path);
    var write_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer write_arena.deinit();
    const wa = write_arena.allocator();
    {
        const fd = try engine_write.createFile(dec_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        const big: i128 = 5_000_000_000_000_000_025; // 5e16.25; 3x > maxInt(i64)
        var ks = [_]i128{ big, big, big };
        var vs = [_]i128{ big, big, big };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "dk", .col = .{ .i128 = .{ .values = &ks, .max_def = 0 } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .nullable = false, .dec = .{ .precision = 21, .scale = 2 } },
            .{ .name = "dv", .col = .{ .i128 = .{ .values = &vs, .max_def = 0 } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .nullable = false, .dec = .{ .precision = 21, .scale = 2 } },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, ks.len, .SNAPPY, .{}, .{});
    }
    {
        const fd = try engine_write.createFile(null_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        var ks = [_]i32{ 0, 0 };
        var vs = [_]i64{ 0, 0 };
        var dl = [_]u32{ 0, 0 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i32 = .{ .values = &ks, .def_levels = &dl, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT32, .nullable = true },
            .{ .name = "v", .col = .{ .i64 = .{ .values = &vs, .def_levels = &dl, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT64, .nullable = true },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, ks.len, .SNAPPY, .{}, .{});
    }

    const sql = try std.fmt.allocPrint(
        testing.allocator,
        "WITH t AS (" ++
            "SELECT a.k, a.i1, a.u1, a.u8, a.b, a.f, a.d, a.de, a.d38, a.dt, a.ts, a.tx, a.id_, a.bl, " ++
            "avg(a.i1) AS avg_i, avg(a.de) AS avg_d, min(a.tx) AS min_tx, max(a.bl) AS max_bl, count(*) AS n " ++
            "FROM '" ++ td ++ "/types_many.parquet' a JOIN '" ++ td ++ "/types_once.parquet' o ON a.k = o.k " ++
            "WHERE a.id < 4 GROUP BY a.k, a.i1, a.u1, a.u8, a.b, a.f, a.d, a.de, a.d38, a.dt, a.ts, a.tx, a.id_, a.bl" ++
            "), u AS (" ++
            "SELECT b.u8, b.u32, count(*) AS n FROM '" ++ su ++ "' a JOIN '" ++ su ++ "' b ON a.id = b.id " ++
            "GROUP BY b.u8, b.u32" ++
            "), uo AS (" ++
            "SELECT d.u8, d.u16, d.u32, d.u64, count(*) AS n FROM '" ++ uo ++ "' f JOIN '" ++ uo ++ "' d ON f.i = d.i " ++
            "WHERE d.u32 > 4294967290 GROUP BY d.u8, d.u16, d.u32, d.u64" ++
            "), dw AS (" ++
            "SELECT dk, sum(dv) AS s, avg(dv) AS a, count(*) AS n FROM '{s}' GROUP BY dk" ++
            "), an AS (" ++
            "SELECT k, sum(v) AS sv, min(v) AS mv, count(*) AS n FROM '{s}' GROUP BY k" ++
            "), em AS (" ++
            "SELECT a.k, sum(a.i1) AS s FROM '" ++ td ++ "/types_many.parquet' a WHERE a.id < 0 GROUP BY a.k" ++
            ") SELECT u.u32 FROM u JOIN uo ON u.u32 = uo.u32",
        .{ dec_path, null_path },
    );
    defer testing.allocator.free(sql);

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const names = [_][]const u8{ "t", "u", "uo", "dw", "an", "em" };
    var ids: [names.len]plan.StageId = undefined;
    for (names, &ids) |nm, *id| id.* = try resolveStage(&hub, scope, nm);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 2 }, hub.stages.items.len);
    defer {
        cache.deinit();
        std.debug.assert(ledger.used.load(.monotonic) == 0);
    }

    var mats: [names.len]*stage.Materialized = undefined;
    for (ids, &mats) |id, *out| {
        var plan_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer plan_arena.deinit();
        var ans = try query.execBoundPlan(testing.allocator, &ledger, plan_arena.allocator(), hub.stages.items[@backingInt(id)], &files, &cache, &decline, .{ .threads = 2 }, true);
        defer ans.deinit(testing.allocator, &ledger);
        try testing.expect(ans.result.output.typed != null);
        try testing.expect(ans.result.output.group_rows == null);
        const mat = try stage.materializeAnswer(testing.allocator, &ledger, &ans, &decline);
        try testing.expect(ans.result.output.typed == null);
        try testing.expectEqual(@as(usize, 0), ans.charge);
        cache.entries[@backingInt(id)] = mat;
        out.* = mat;
    }

    // t: find rows by k since unordered plain grouped stage emits in first-seen order.
    const mt = mats[0];
    try testing.expectEqual(@as(usize, 4), mt.rows);
    const t_col_tags = [_]@typeInfo(filter_eval.Batch.Column).@"union".tag_type.?{
        .i64, .i32, .i64, .i64, .boolean, .f32, .f64, .i128, .i128, .i32, .i64, .string, .string, .string, .f64, .i128, .string, .string, .i64,
    };
    for (t_col_tags, mt.batch.cols) |tag, col| try testing.expectEqual(tag, std.meta.activeTag(col));
    var t_seen: u8 = 0;
    for (0..mt.rows) |r| {
        const kv = mt.batch.cols[0].i64.values[r];
        t_seen |= @as(u8, 1) << @intCast(kv);
        switch (kv) {
            0 => {
                try expectOptI32(null, mt.batch.cols[1], r);
                try expectOptI64(null, mt.batch.cols[2], r);
                try expectOptU64(null, mt.batch.cols[3], r);
                try expectOptBool(null, mt.batch.cols[4], r);
                try testing.expect(!cellPresent(mt.batch.cols[5], r));
                try testing.expect(!cellPresent(mt.batch.cols[6], r));
                try expectOptI128(null, mt.batch.cols[7], r);
                try expectOptI128(null, mt.batch.cols[8], r);
                try expectOptI32(null, mt.batch.cols[9], r);
                try expectOptI64(null, mt.batch.cols[10], r);
                try expectOptStr(null, mt.batch.cols[11], r);
                try expectOptStr(null, mt.batch.cols[12], r);
                try expectOptStr(null, mt.batch.cols[13], r);
                try testing.expect(!cellPresent(mt.batch.cols[14], r));
                try expectOptI128(null, mt.batch.cols[15], r);
                try expectOptStr(null, mt.batch.cols[16], r);
                try expectOptStr(null, mt.batch.cols[17], r);
                try expectOptI64(1, mt.batch.cols[18], r);
            },
            1 => {
                try expectOptI32(-29, mt.batch.cols[1], r);
                try expectOptI64(191, mt.batch.cols[2], r);
                try expectOptU64(18446744073709551614, mt.batch.cols[3], r);
                try expectOptBool(true, mt.batch.cols[4], r);
                try testing.expect(std.math.isNan(mt.batch.cols[5].f32.values[r]));
                try testing.expect(std.math.isNan(mt.batch.cols[6].f64.values[r]));
                try expectOptI128(-275, mt.batch.cols[7], r);
                try expectOptI128(-60000, mt.batch.cols[8], r);
                try expectOptI32(-11, mt.batch.cols[9], r);
                try expectOptI64(-29000000, mt.batch.cols[10], r);
                try expectOptStr("é1", mt.batch.cols[11], r);
                try expectOptStr(&[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 }, mt.batch.cols[12], r);
                try expectOptStr(&.{ 0xff, 0x00, '1' }, mt.batch.cols[13], r);
                try testing.expectEqual(@as(f64, -29.0), mt.batch.cols[14].f64.values[r]);
                try expectOptI128(-2750000, mt.batch.cols[15], r);
                try expectOptStr("é1", mt.batch.cols[16], r);
                try expectOptStr(&.{ 0xff, 0x00, '1' }, mt.batch.cols[17], r);
            },
            2 => {
                try expectOptI32(-28, mt.batch.cols[1], r);
                try expectOptI64(192, mt.batch.cols[2], r);
                try expectOptU64(18446744073709551613, mt.batch.cols[3], r);
                try expectOptBool(false, mt.batch.cols[4], r);
                try testing.expect(std.math.isNegativeInf(mt.batch.cols[5].f32.values[r]));
                try testing.expect(std.math.isPositiveInf(mt.batch.cols[6].f64.values[r]));
                try expectOptI128(-250, mt.batch.cols[7], r);
                try expectOptI128(-50000, mt.batch.cols[8], r);
                try expectOptI32(-10, mt.batch.cols[9], r);
                try expectOptI64(-28000000, mt.batch.cols[10], r);
                try expectOptStr("éé2", mt.batch.cols[11], r);
                try expectOptStr(&.{ 0xff, 0x00, '2' }, mt.batch.cols[13], r);
                try testing.expectEqual(@as(f64, -28.0), mt.batch.cols[14].f64.values[r]);
                try expectOptI128(-2500000, mt.batch.cols[15], r);
                try expectOptStr("éé2", mt.batch.cols[16], r);
                try expectOptStr(&.{ 0xff, 0x00, '2' }, mt.batch.cols[17], r);
            },
            3 => try expectOptI32(null, mt.batch.cols[1], r),
            else => unreachable,
        }
    }
    try testing.expectEqual(@as(u8, 0b1111), t_seen);

    // u: UINT_8 and UINT_32 stay zero-extended in .i64 (never narrowed to signed i32).
    const mu = mats[1];
    try testing.expectEqual(@as(usize, 8), mu.rows);
    try testing.expect(mu.batch.cols[0] == .i64 and mu.batch.cols[1] == .i64);
    var saw_high_u32 = false;
    for (0..mu.rows) |r| {
        if (cellPresent(mu.batch.cols[1], r) and mu.batch.cols[1].i64.values[r] == 4294967295) saw_high_u32 = true;
    }
    try testing.expect(saw_high_u32);

    // uo: UINT_8, UINT_16, UINT_32, UINT_64 stay in .i64 with max u64 intact.
    const muo = mats[2];
    try testing.expectEqual(@as(usize, 5), muo.rows);
    for (0..4) |ci| try testing.expect(muo.batch.cols[ci] == .i64);
    var saw_max_u64 = false;
    for (0..muo.rows) |r| {
        if (cellPresent(muo.batch.cols[3], r) and @as(u64, @bitCast(muo.batch.cols[3].i64.values[r])) == std.math.maxInt(u64))
            saw_max_u64 = true;
    }
    try testing.expect(saw_max_u64);

    // dw: DECIMAL(21,2) needing >64 bits (key + sum + avg DECIMAL(25,6)).
    const mdw = mats[3];
    const big: i128 = 5_000_000_000_000_000_025;
    try testing.expectEqual(@as(usize, 1), mdw.rows);
    try testing.expect(mdw.batch.cols[0] == .i128 and mdw.batch.cols[1] == .i128 and mdw.batch.cols[2] == .i128);
    try expectOptI128(big, mdw.batch.cols[0], 0);
    try expectOptI128(big * 3, mdw.batch.cols[1], 0);
    try expectOptI128(big * 10000, mdw.batch.cols[2], 0);
    try expectOptI64(3, mdw.batch.cols[3], 0);

    // an: all-NULL key and all-NULL aggregate inputs.
    const man = mats[4];
    try testing.expectEqual(@as(usize, 1), man.rows);
    try expectOptI32(null, man.batch.cols[0], 0);
    try expectOptI64(null, man.batch.cols[1], 0);
    try expectOptI64(null, man.batch.cols[2], 0);
    try expectOptI64(2, man.batch.cols[3], 0);

    // em: empty plain grouped stage.
    const mem = mats[5];
    try testing.expectEqual(@as(usize, 0), mem.rows);
    try testing.expectEqual(@as(usize, 0), mem.batch.num_rows);
    try testing.expectEqual(@as(usize, 2), mem.batch.cols.len);
    try testing.expect(mem.batch.cols[0] == .i64 and mem.batch.cols[1] == .i64);
    _ = scan.AggValue;
}

test "rebuild query: typed stage error parity (DecimalOverflow), peak below AggValue slab, and narrowing refusal" {
    const consumer = @import("../../core/consumer.zig");
    const engine_write = @import("../write.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    const local_fs = @import("../../local_fs.zig");
    const scan = @import("../../core/scan.zig");

    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var write_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer write_arena.deinit();
    const wa = write_arena.allocator();

    // 1. DecimalOverflow on plain grouped TypedAnswer stage.
    const ovf_path = try std.fmt.allocPrint(testing.allocator, "{s}/dec_ovf.parquet", .{tmp.path});
    defer testing.allocator.free(ovf_path);
    {
        const fd = try engine_write.createFile(ovf_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        const huge: i128 = 60_000_000_000_000_000_000_000_000_000_000_000_000;
        var ks = [_]i32{ 1, 1 };
        var vs = [_]i128{ huge, huge };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i32 = .{ .values = &ks, .max_def = 0 } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "v", .col = .{ .i128 = .{ .values = &vs, .max_def = 0 } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .nullable = false, .dec = .{ .precision = 38, .scale = 2 } },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, ks.len, .SNAPPY, .{}, .{});
    }
    {
        const ovf_sql = try std.fmt.allocPrint(testing.allocator, "WITH c AS (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k) SELECT c.k FROM c", .{ovf_path});
        defer testing.allocator.free(ovf_sql);
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var decline: ?bind.Decline = null;
        try testing.expectError(error.DecimalOverflow, query.runPlanWith(testing.allocator, &ledger, ovf_sql, &decline, .{ .threads = 2 }));
        try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    }

    // 2. 4,000-group stage: peak strictly below AggValue slab alone, plus narrowing refusal leaves ledger at 0.
    const many_path = try std.fmt.allocPrint(testing.allocator, "{s}/many_typed.parquet", .{tmp.path});
    defer testing.allocator.free(many_path);
    const n_groups: usize = 4_000;
    {
        const ks = try wa.alloc(i32, n_groups);
        const ss = try wa.alloc([]const u8, n_groups);
        const vs = try wa.alloc(i64, n_groups);
        const ds = try wa.alloc(i128, n_groups);
        for (0..n_groups) |i| {
            ks[i] = @intCast(i);
            ss[i] = try std.fmt.allocPrint(wa, "g{d:0>5}", .{i});
            vs[i] = @intCast(i * 7);
            ds[i] = @intCast(i * 100);
        }
        const fd = try engine_write.createFile(many_path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i32 = .{ .values = ks, .max_def = 0 } }, .parquet_type = .INT32, .nullable = false },
            .{ .name = "s", .col = .{ .string = .{ .values = ss, .max_def = 0 } }, .parquet_type = .BYTE_ARRAY, .nullable = false, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 },
            .{ .name = "v", .col = .{ .i64 = .{ .values = vs, .max_def = 0 } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "d", .col = .{ .i128 = .{ .values = ds, .max_def = 0 } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .nullable = false, .dec = .{ .precision = 38, .scale = 2 } },
        };
        _ = try consumer.writeAggregateRows(wa, sink.sink(), &cols, n_groups, .SNAPPY, .{}, .{});
    }
    const many_sql = try std.fmt.allocPrint(testing.allocator, "WITH c AS (SELECT k, s, sum(v) AS sv, sum(d) AS sd FROM '{s}' GROUP BY k, s) SELECT c.k FROM c", .{many_path});
    defer testing.allocator.free(many_sql);
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var files: sources.Sources = .{ .arena = a };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var decline: ?bind.Decline = null;
    var parsed = try bind.parseSelect(a, many_sql, &decline, &counts);
    defer parsed.deinit();
    var hub = bind.StageHub.init(a, parsed, files.interface(), &decline);
    const scope = try hub.pushWith(parsed.root.u.select.with, null);
    const id_c = try resolveStage(&hub, scope, "c");

    // Peak check: strictly below just the 4,000 * 4 AggValue slab (1,792,000 bytes).
    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 1 }, hub.stages.items.len);
        const mat = try cache.ensure(id_c, hub.stages.items, &decline);
        try testing.expectEqual(n_groups, mat.rows);
        try testing.expect(mat.batch.cols[0] == .i32);
        const peak = ledger.peak.load(.monotonic);
        const slab_only = n_groups * 4 * @sizeOf(scan.AggValue);
        try testing.expect(peak < slab_only);
        cache.deinit();
        try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    }

    // Tight-budget narrowing refusal: budget fits TypedAnswer, refuses retypeOutputCol's i32 allocation.
    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var cache = try stage.Cache.init(testing.allocator, &ledger, &files, .{ .threads = 1 }, hub.stages.items.len);
        defer cache.deinit();
        var plan_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer plan_arena.deinit();
        var ans = try query.execBoundPlan(testing.allocator, &ledger, plan_arena.allocator(), hub.stages.items[@backingInt(id_c)], &files, &cache, &decline, .{ .threads = 1 }, true);
        defer ans.deinit(testing.allocator, &ledger);
        try testing.expect(ans.result.output.typed != null);
        // Set limit just above what is currently live (ans.charge + cache entries), too small for the 16 KiB i32 copy.
        const live = ledger.used.load(.monotonic);
        const old_limit = ledger.limit;
        ledger.limit = live + 4096;
        defer ledger.limit = old_limit;
        try testing.expectError(error.ExceededMemoryBudget, stage.materializeAnswer(testing.allocator, &ledger, &ans, &decline));
        try testing.expectEqual(@as(?bind.Decline, null), decline);
        try testing.expect(ans.result.output.typed != null);
    }
}

test "rebuild query: stage with HAVING filters groups and stays off TypedAnswer" {
    // sum(ss_quantity) is visible so o.hidden is empty; only o.having == null keeps this stage off typed_stage.
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const sql =
        "WITH c AS (" ++
        "SELECT ss_item_sk AS k, count(*) AS n, sum(ss_quantity) AS q " ++
        "FROM '" ++ td ++ "/store_sales.parquet' GROUP BY ss_item_sk HAVING sum(ss_quantity) > 10" ++
        ") SELECT c.k, c.n, c.q, i.i_brand FROM c " ++
        "JOIN '" ++ td ++ "/item.parquet' i ON c.k = i.i_item_sk ORDER BY c.k";
    const want =
        \\{"k":11,"n":1,"q":11,"i_brand":"r1"}
        \\
    ;
    try expectQueryAllThreads(want, sql);
}

test "rebuild query: stage with computed post-agg columns matches CLI and stays off TypedAnswer" {
    // Every .derived select item appends hidden aggregate operands (o.post => o.hidden.len > 0 under bindPlan).
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const sql =
        "WITH c AS (" ++
        "SELECT ss_item_sk AS k, sum(ss_quantity) + 1 AS q1, sum(ss_quantity) / count(*) AS r " ++
        "FROM '" ++ td ++ "/store_sales.parquet' GROUP BY ss_item_sk" ++
        ") SELECT c.k, c.q1, c.r, i.i_brand FROM c " ++
        "JOIN '" ++ td ++ "/item.parquet' i ON c.k = i.i_item_sk ORDER BY c.k";
    const want =
        \\{"k":10,"q1":11,"r":10,"i_brand":"r0"}
        \\{"k":11,"q1":12,"r":11,"i_brand":"r1"}
        \\
    ;
    try expectQueryAllThreads(want, sql);
}
