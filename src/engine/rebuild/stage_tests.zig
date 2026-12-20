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
const filter_eval = @import("../../core/filter/eval.zig");
const selection = @import("../../core/filter/selection.zig");
const testing = std.testing;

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
    const id_g = (try hub.resolveCte(scope, "g")).?;
    const id_r = (try hub.resolveCte(scope, "r")).?;
    const id_sc = (try hub.resolveCte(scope, "sc")).?;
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
    const id_u = (try hub.resolveCte(scope, "u")).?;
    const id_uo = (try hub.resolveCte(scope, "uo")).?;
    const id_t = (try hub.resolveCte(scope, "t")).?;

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
    const f_u = try hub.bindStageFilter("u", hub.schemaOf(id_u), parsed.root.u.select.where.*.u.binary.left);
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
    const f_uo = try hub.bindStageFilter("uo", hub.schemaOf(id_uo), parsed.root.u.select.where.*.u.binary.right);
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
    const id_direct = (try hub.resolveCte(scope, "c")).?;
    const d_scope = bind.cteScopeFor(scope, "d").?;
    const id_child = (try hub.resolveCte(&d_scope, "c")).?;
    try testing.expectEqual(id_direct, id_child);
    try testing.expectEqual(@as(usize, 1), hub.stages.items.len);

    const d_sel = parsed.root.u.select.with.*.u.with.ctes.items[1].*.u.cte.select;
    const f_le5 = try hub.bindStageFilter("c", hub.schemaOf(id_direct), parsed.root.u.select.where);
    const f_gt5 = try hub.bindStageFilter("c", hub.schemaOf(id_child), d_sel.*.u.select.where);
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
    const id_eg = (try hub.resolveCte(scope, "eg")).?;
    const id_es = (try hub.resolveCte(scope, "es")).?;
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
    // Single-relation child declines .from via walkFrom in phase 1.
    try expectCteError("WITH c AS (SELECT k FROM '" ++ td ++ "/probe.parquet') SELECT * FROM c", "c", error.RebuildDeclined, .from);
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
        const id_outer = (try hub.resolveCte(outer, "ok")).?;
        const sub_node = firstSubquery(parsed.root.u.select.from).?;
        const inner = try hub.pushWith(sub_node.u.select.with, outer);
        const id_inner = (try hub.resolveCte(inner, "ok")).?;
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
    const id_g = (try hub.resolveCte(scope, "g")).?;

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
    const w_id = (try w_hub.resolveCte(w_scope, "c")).?;
    var w_ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var w_cache = try stage.Cache.init(testing.allocator, &w_ledger, &files, .{}, w_hub.stages.items.len);
    defer w_cache.deinit();
    try testing.expectError(error.AggIntTooWide, w_cache.ensure(w_id, w_hub.stages.items, &decline));
}
