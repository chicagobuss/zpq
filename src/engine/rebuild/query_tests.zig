//! Tests of the private SQL entry in query.zig, through `runPlan` and `runPlanWith` alone.

const std = @import("std");
const linux = @import("builtin").os.tag == .linux;
const query = @import("query.zig");
const local_fs = @import("../../local_fs.zig");
const core_memory = @import("../../core/memory.zig");
const Decline = query.Decline;
const Stats = query.Stats;
const testing = std.testing;

fn openFdCount() !usize {
    if (comptime !linux) return 0;
    var dir = try std.Io.Dir.openDirAbsolute(testing.io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(testing.io);
    var iter = dir.iterate();
    var n: usize = 0;
    while (try iter.next(testing.io) != null) n += 1;
    return n;
}

// The first slice's fixtures (testdata/*.parquet): a UNION ALL fact with a computed key, NULL groups, sums past 64
// bits. Each text is what the frozen db97b030 CLI printed for the same SQL.

const arm = "select idx, k, amount from 'probe' where idx ";
const union_arms = "with s as (" ++ arm ++ "< 2 union all " ++ arm ++ "> 2) ";
const union_sql = union_arms ++ "select b.bucket, sum(s.amount) as total, count(*) as n from s join 'build' b " ++
    "on s.k + 3 = b.k group by b.bucket";
const union_want =
    \\{"bucket":30,"total":27,"n":3}
    \\{"bucket":20,"total":14,"n":2}
    \\{"bucket":null,"total":19,"n":2}
    \\
;

fn expectText(want: []const u8, sql: []const u8) !Stats {
    var stats: Stats = .{};
    for (fanouts) |fanout| {
        var why: ?Decline = null;
        const text = try planTextWith(sql, 64 << 20, &stats, &why, fanout);
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(want, text);
    }
    return stats;
}

fn expectDeclined(want: Decline, sql: []const u8) !void {
    var why: ?Decline = null;
    try testing.expectError(error.RebuildDeclined, planText(sql, 64 << 20, null, &why));
    try testing.expectEqual(@as(?Decline, want), why);
}

fn expectRaised(want: anyerror, sql: []const u8) !void {
    var why: ?Decline = null;
    try testing.expectError(want, planText(sql, 64 << 20, null, &why));
}

test "rebuild query: union arms in order, a computed key, duplicate builds and a NULL group, through KeyProbe" {
    const stats = try expectText(union_want, union_sql);
    // Seven rows pass the arms' WHERE; the NULL key and the key with no build row never reach the hash probe.
    try testing.expectEqual(@as(u64, 7), stats.kept);
    try testing.expectEqual(@as(u64, 5), stats.probed);
    try testing.expectEqual(@as(u64, 7), stats.pairs);
}

const big_sql = "select b.bucket, sum(s.amount) as total, count(*) as n from 'big' s join 'build' b " ++
    "on s.k = b.k - 5 group by b.bucket";

test "rebuild query: row groups stream in order and a SUM past 64 bits is exact" {
    const stats = try expectText(
        \\{"bucket":30,"total":239807672958224299734,"n":52}
        \\{"bucket":20,"total":239807672958224299734,"n":52}
        \\{"bucket":null,"total":239807672958224299994,"n":52}
        \\
    , big_sql);
    try testing.expectEqual(@as(u64, 5000), stats.kept);
    try testing.expectEqual(@as(u64, 104), stats.probed);
    const none = "select b.bucket, count(*) as n from 'big' s join 'build' b on s.k = b.k + 500 group by b.bucket";
    _ = try expectText("", none);
}

test "rebuild query: a key that overflows in a kept row is the query's error, and a dropped row's is not" {
    const sql = "select b.bucket, count(*) as n from 'probe' s join 'build' b on s.k + 3 = b.k group by b.bucket";
    for (fanouts) |fanout| {
        var why: ?Decline = null;
        try testing.expectError(error.IntegerOverflowAdd, planTextWith(sql, 64 << 20, null, &why, fanout));
        try testing.expectEqual(@as(?Decline, null), why);
    }
}

test "rebuild query: the ledger holds the files and refuses cleanly" {
    var why: ?Decline = null;
    // Required metadata, bounded input and decoded state are charged.
    try testing.expectError(error.ExceededMemoryBudget, planText(big_sql, 40_000, null, &why));
    // Every limit from nothing to enough: a refusal or the answer, never a decline, and nothing left drawn.
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 400_000) : (limit += 997) {
        if (planText(big_sql, limit, null, &why)) |text| {
            defer testing.allocator.free(text);
            try testing.expect(std.mem.startsWith(u8, text, "{\"bucket\":30,\"total\":239807672958224299734,"));
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 40 and refused < 400);
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var res = try query.runPlan(testing.allocator, &ledger, try sevenSql(arena.allocator(), big_sql), &why);
    defer res.deinit();
    try testing.expect(ledger.peak.load(.monotonic) > @embedFile("testdata/big.parquet").len);
}

test "rebuild query: what would be answered incorrectly or not at all is declined by name" {
    const tail = " group by b.bucket";
    const from = "from 'probe' s join 'build' b on ";
    var why: ?Decline = null;
    try expectDeclined(.cte, "with recursive s as (select idx from 'probe') select * from s");
    // answered with 0 rows (probe.idx < 2 has k=4,NULL; build.k has 7,12,0,NULL)
    _ = try expectText("", "with s as (select * from 'probe' where idx < 2) " ++
        "select b.bucket, count(*) as n from s join 'build' b on s.k = b.k" ++ tail);
    // frozen CLI: zpq query: a select item computes over a column whose name another table of the join has too;
    //   name the item with AS
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(b.idx) " ++ from ++ "s.k = b.k" ++ tail);
    // frozen CLI refuses JoinColumnNeedsAlias; DuckDB 2.0.1 gives 0 rows; the rebuild declines because idx is in both relations.
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(s.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.key_type, "select b.bucket, count(*) as n " ++ from ++ "s.k + 3000000000 = b.k" ++ tail);
    // Without GROUP BY a set of distinct values would be folded off the ledger: the shipping join fold refuses the
    // shape too (`join_fold.takes`), and the frozen CLI answers it by another path.
    try expectDeclined(.select_item, "select count(distinct s.idx) as n " ++ from ++ "s.k = b.k");
    const unknown = "select b.bucket, sum(s.nope) as total " ++ from ++ "s.k = b.k" ++ tail;
    try testing.expectError(error.UnknownColumn, planText(unknown, 64 << 20, null, &why));
}

test "rebuild query: a union that keeps fewer rows than the other table is the build, in arm order" {
    // The frozen CLI's rows for both. `build` has five rows; the union keeps seven, then three.
    // Named second in FROM, the larger union is still the table streamed, a computed key and all.
    _ = try expectText(
        \\{"n":4,"k":4,"total":4}
        \\{"n":2,"k":9,"total":2}
        \\{"n":1,"k":-3,"total":4}
        \\
    , union_arms ++ "select count(*) as n, s.k, sum(b.idx) as total from 'build' b join s on s.k + 3 = b.k group by s.k");
    // Under the footer-rows rule (ledger v2022), `s` has 16 footer rows (two arms over 8-row `probe.parquet`)
    // against `build`'s 5, so `s` is streamed and groups emit in `s`'s row order: 30, 20, null. The shipping
    // hash-join fallback used filtered rows (3 vs 5) and streamed `build`, giving 30, null, 20.
    const stats = try expectText(
        \\{"bucket":30,"total":3,"n":1}
        \\{"bucket":20,"total":3,"n":1}
        \\{"bucket":null,"total":19,"n":1}
        \\
    , "with s as (" ++ arm ++ "< 2 union all " ++ arm ++ "> 6) " ++
        "select b.bucket, sum(s.amount) as total, count(*) as n from s join 'build' b on s.k + 3 = b.k group by b.bucket");
    try testing.expectEqual(@as(u64, 3), stats.pairs);
}

test "rebuild query: `runPlan` reads the files the SQL names" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    inline for (.{ "probe", "build" }) |name| {
        const fd = try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}.parquet", .{ tmp.path, name }));
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, @embedFile("testdata/" ++ name ++ ".parquet"));
    }
    try tmp.dir.hardLink("probe.parquet", tmp.dir, "alias.parquet", testing.io, .{});
    const sql = try std.fmt.allocPrint(a, "with s as (select idx, k, amount from '{0s}/probe.parquet' where idx < 2 " ++
        "union all select idx, k, amount from '{0s}/alias.parquet' where idx > 2) " ++
        "select b.bucket, sum(s.amount) as total, count(*) as n from s join '{0s}/build.parquet' b " ++
        "on s.k + 3 = b.k group by b.bucket", .{tmp.path});
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var why: ?Decline = null;
    var res = try query.runPlan(testing.allocator, &ledger, sql, &why);
    defer res.deinit();
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try res.writeJsonl(&out.writer);
    try testing.expectEqualStrings(union_want, out.written());
    // Two names of one file are one open and one footer.
    try testing.expectEqual(@as(usize, 2), res.stats.file_opens);
    try testing.expectEqual(@as(usize, 2), res.stats.footer_reads);
    try testing.expect(ledger.used.load(.monotonic) > 0);
}

const self_join = "select b.bucket, sum(s.idx) as total, count(*) as n from 'build' s join 'build' b on s.k=b.k " ++
    "group by b.bucket";
const self_want =
    \\{"bucket":30,"total":6,"n":3}
    \\{"bucket":20,"total":2,"n":2}
    \\{"bucket":null,"total":1,"n":1}
    \\
;

test "rebuild query: two sides of one file share one snapshot" {
    const stats = try expectText(self_want, self_join);
    try testing.expectEqual(@as(usize, 1), stats.file_opens);
    try testing.expectEqual(@as(usize, 1), stats.footer_reads);
}

test "rebuild query: a file whose descriptor the process gave back is refused by name, not as changed" {
    if (comptime !linux) return;
    var why: ?Decline = null;
    const fds = try openFdCount();
    // An open takes the lowest free number, and a mapping gives its descriptor back at half the soft limit.
    const next = try local_fs.openRead("src/engine/rebuild/testdata/build.parquet");
    local_fs.close(next);
    const old = try std.posix.getrlimit(.NOFILE);
    var short = old;
    short.cur = @min(old.cur, 2 * @as(u64, @intCast(next)));
    try std.posix.setrlimit(.NOFILE, short);
    const refused = planText(self_join, 64 << 20, null, &why);
    try std.posix.setrlimit(.NOFILE, old);
    try testing.expectError(error.FileDescriptorsShort, refused);
    try testing.expectEqual(@as(?Decline, null), why);
    try testing.expectEqual(fds, try openFdCount());
    // The file never changed: with descriptors to spare the same SQL answers.
    const text = try planText(self_join, 64 << 20, null, &why);
    defer testing.allocator.free(text);
    try testing.expectEqualStrings(self_want, text);
}

test "rebuild query: a build of several row groups keeps its row order across them" {
    const want =
        \\{"bucket":0,"total":140527296353519440331200,"n":30472}
        \\{"bucket":1,"total":140527296353519440330472,"n":30472}
        \\{"bucket":2,"total":140527296353519440329744,"n":30472}
        \\{"bucket":3,"total":140527296353519440329016,"n":30472}
        \\{"bucket":4,"total":140527296353519440328288,"n":30472}
        \\{"bucket":5,"total":140287488680561216027930,"n":30420}
        \\{"bucket":6,"total":140287488680561216029750,"n":30420}
        \\
    ;
    const sql = "select b.bucket, sum(s.amount) as total, count(*) as n from 'big' s join 'build_two_groups' b " ++
        "on s.k = b.k group by b.bucket";
    const stats = try expectText(want, sql);
    try testing.expectEqual(@as(u64, 213200), stats.pairs);
    // Every limit: a refusal or the same answer, with nothing left drawn and the ledger never overdrawn. Some of these
    // limits refuse the join's index itself, and that too is only ever the CLI's "zpq query: the query needs more
    // memory than --max-memory allows": never the build's own error name.
    var why: ?Decline = null;
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 1_200_000) : (limit += 29_989) {
        if (planText(sql, limit, null, &why)) |text| {
            defer testing.allocator.free(text);
            try testing.expectEqualStrings(want, text);
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 2 and refused < 40);
}

// The plan route. `shapes` is the seven-query family, three order cases and the review cases (dimensions with
// duplicate and NULL keys over several row groups, an INTEGER arm beside a BIGINT one) over testdata/seven (fixtures.sql there):
// each `want` is what the frozen db97b030 CLI printed, checked against DuckDB 2.0.1 when it was recorded.

const Shape = struct { name: []const u8, sql: []const u8, want: []const u8 };
const shapes = [_]Shape{
    .{
        .name = "ds5_two_arms",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_store_sk AS k, CAST(ss_ext_sales_price AS DECIMAL(12,4)) AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_web_site_sk, CAST(ws_ext_sales_price AS DECIMAL(12,4)) FROM 'web_sales.parquet') SELECT s.k, sum(s.v) AS total, avg(s.v) * 2 AS twice_avg, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY s.k ORDER BY total DESC, s.k LIMIT 20",
        .want =
        \\{"k":6,"total":12386.4000,"twice_avg":1032.20000000,"n":24}
        \\{"k":3,"total":12087.6900,"twice_avg":929.82230770,"n":26}
        \\{"k":4,"total":11913.3500,"twice_avg":953.06800000,"n":25}
        \\{"k":8,"total":11503.7100,"twice_avg":920.29680000,"n":25}
        \\{"k":1,"total":11222.8800,"twice_avg":975.90260870,"n":23}
        \\{"k":5,"total":11212.5100,"twice_avg":897.00080000,"n":25}
        \\{"k":7,"total":10514.2800,"twice_avg":1051.42800000,"n":22}
        \\{"k":9,"total":10246.5600,"twice_avg":975.86285714,"n":21}
        \\{"k":2,"total":8863.3700,"twice_avg":932.98631578,"n":19}
        \\{"k":12,"total":4664.7100,"twice_avg":1332.77428572,"n":7}
        \\{"k":11,"total":3516.4800,"twice_avg":879.12000000,"n":8}
        \\{"k":10,"total":1489.1300,"twice_avg":425.46571428,"n":7}
        \\{"k":null,"total":904.1200,"twice_avg":1808.24000000,"n":1}
        \\
        ,
    },
    .{
        .name = "empty_arm_sets_type",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_profit AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk AS d, ws_net_profit AS v FROM 'web_sales.parquet' WHERE ws_item_sk < 0) SELECT dd.d_moy, sum(s.v) AS total, avg(s.v) AS mean, min(s.v) AS lo FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy ORDER BY dd.d_moy",
        .want =
        \\{"d_moy":1,"total":1617.40,"mean":11.078082,"lo":-89.54}
        \\{"d_moy":2,"total":1030.49,"mean":8.377967,"lo":-86.25}
        \\{"d_moy":3,"total":1706.65,"mean":13.653200,"lo":-86.93}
        \\{"d_moy":4,"total":1248.46,"mean":9.987680,"lo":-86.99}
        \\{"d_moy":5,"total":978.25,"mean":7.889113,"lo":-87.67}
        \\{"d_moy":6,"total":1446.22,"mean":11.569760,"lo":-88.38}
        \\{"d_moy":7,"total":988.03,"mean":7.904240,"lo":-89.06}
        \\{"d_moy":8,"total":1043.98,"mean":8.351840,"lo":-89.74}
        \\{"d_moy":9,"total":1118.36,"mean":9.397983,"lo":-89.80}
        \\{"d_moy":10,"total":970.98,"mean":7.958852,"lo":-85.86}
        \\{"d_moy":11,"total":1579.27,"mean":12.634160,"lo":-86.57}
        \\{"d_moy":12,"total":1721.08,"mean":13.768640,"lo":-87.25}
        \\
        ,
    },
    .{
        .name = "three_arms_tag",
        .sql = "WITH s AS (SELECT 'store' AS ch, ss_sold_date_sk AS d, ss_ext_sales_price AS v FROM 'store_sales.parquet' WHERE ss_quantity > 50 UNION ALL SELECT 'web' AS ch, ws_sold_date_sk AS d, ws_ext_sales_price AS v FROM 'web_sales.parquet' WHERE ws_quantity > 50 UNION ALL SELECT 'catalog' AS ch, cs_sold_date_sk AS d, cs_ext_sales_price AS v FROM 'catalog_sales.parquet' WHERE cs_quantity > 50) SELECT s.ch, dd.d_qoy, sum(s.v) AS total, sum(s.v) / count(*) AS per_row FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 1999 GROUP BY s.ch, dd.d_qoy ORDER BY s.ch, dd.d_qoy",
        .want =
        \\{"ch":"catalog","d_qoy":1,"total":37634.25,"per_row":376.3425}
        \\{"ch":"catalog","d_qoy":2,"total":38756.83,"per_row":416.74010752688173}
        \\{"ch":"catalog","d_qoy":3,"total":35698.54,"per_row":392.29164835164835}
        \\{"ch":"catalog","d_qoy":4,"total":35016.81,"per_row":372.5192553191489}
        \\{"ch":"store","d_qoy":1,"total":96867.92,"per_row":504.5204166666667}
        \\{"ch":"store","d_qoy":2,"total":88025.22,"per_row":486.327182320442}
        \\{"ch":"store","d_qoy":3,"total":88061.26,"per_row":486.5262983425414}
        \\{"ch":"store","d_qoy":4,"total":88501.77,"per_row":478.38794594594594}
        \\{"ch":"web","d_qoy":1,"total":77590.36,"per_row":438.36361581920903}
        \\{"ch":"web","d_qoy":2,"total":71956.26,"per_row":449.72662499999996}
        \\{"ch":"web","d_qoy":3,"total":71715.19,"per_row":432.0192168674699}
        \\{"ch":"web","d_qoy":4,"total":80830.19,"per_row":478.2851479289941}
        \\
        ,
    },
    .{
        .name = "two_joins_having",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_item_sk AS i, ss_net_paid AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_item_sk, ws_net_paid FROM 'web_sales.parquet') SELECT it.i_category, sum(s.v) AS total, avg(s.v) AS mean FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'item.parquet' it ON s.i = it.i_item_sk WHERE dd.d_year = 2000 AND dd.d_moy = 12 AND it.i_current_price > 50 GROUP BY it.i_category HAVING sum(s.v) > 1000 ORDER BY total DESC",
        .want =
        \\{"i_category":"cat-1","total":6354.04,"mean":198.563750}
        \\{"i_category":"cat-2","total":6078.16,"mean":202.605333}
        \\{"i_category":"cat-3","total":4834.30,"mean":201.429167}
        \\{"i_category":"cat-0","total":4313.97,"mean":187.563913}
        \\
        ,
    },
    .{
        .name = "returns_netted",
        .sql = "WITH s AS (SELECT ss_store_sk AS k, ss_sold_date_sk AS d, ss_ext_sales_price AS sale, CAST(0 AS DECIMAL(7,2)) AS ret FROM 'store_sales.parquet' UNION ALL SELECT sr_store_sk AS k, sr_returned_date_sk AS d, CAST(0 AS DECIMAL(7,2)) AS sale, sr_return_amt AS ret FROM 'store_returns.parquet') SELECT st.s_store_id, sum(s.sale) AS sales, sum(s.ret) AS returned, sum(s.sale - s.ret) AS net FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'store.parquet' st ON s.k = st.s_store_sk WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY st.s_store_id ORDER BY st.s_store_id LIMIT 100",
        .want =
        \\{"s_store_id":"store-A","sales":7237.44,"returned":964.14,"net":6273.30}
        \\{"s_store_id":"store-B","sales":6553.56,"returned":585.47,"net":5968.09}
        \\{"s_store_id":"store-C","sales":7527.99,"returned":758.01,"net":6769.98}
        \\{"s_store_id":"store-D","sales":7959.84,"returned":890.01,"net":7069.83}
        \\{"s_store_id":"store-F","sales":6646.07,"returned":983.88,"net":5662.19}
        \\{"s_store_id":"store-G","sales":6048.30,"returned":901.17,"net":5147.13}
        \\{"s_store_id":null,"sales":5932.91,"returned":609.02,"net":5323.89}
        \\
        ,
    },
    .{
        .name = "no_rows",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_paid AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_net_paid FROM 'web_sales.parquet') SELECT sum(s.v) AS total, avg(s.v) + 1 AS mean1, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 1776",
        .want =
        \\{"total":null,"mean1":null,"n":0}
        \\
        ,
    },
    .{
        .name = "int_widens",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_quantity AS v FROM 'store_sales.parquet' WHERE ss_item_sk < 0 UNION ALL SELECT ws_sold_date_sk, CAST(ws_quantity AS BIGINT) FROM 'web_sales.parquet') SELECT dd.d_moy, sum(s.v) AS total, max(s.v) AS hi, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy ORDER BY dd.d_moy",
        .want =
        \\{"d_moy":1,"total":7040,"hi":100,"n":128}
        \\{"d_moy":2,"total":5157,"hi":93,"n":110}
        \\{"d_moy":3,"total":5468,"hi":99,"n":108}
        \\{"d_moy":4,"total":5356,"hi":96,"n":107}
        \\{"d_moy":5,"total":5383,"hi":100,"n":106}
        \\{"d_moy":6,"total":5714,"hi":99,"n":105}
        \\{"d_moy":7,"total":4963,"hi":92,"n":106}
        \\{"d_moy":8,"total":5540,"hi":100,"n":105}
        \\{"d_moy":9,"total":5414,"hi":97,"n":107}
        \\{"d_moy":10,"total":4894,"hi":99,"n":104}
        \\{"d_moy":11,"total":5773,"hi":100,"n":106}
        \\{"d_moy":12,"total":5071,"hi":93,"n":106}
        \\
        ,
    },
    .{
        .name = "first_seen",
        .sql = "WITH s AS (SELECT ss_store_sk AS k, ss_sold_date_sk AS d, ss_ext_sales_price AS sale FROM 'store_sales.parquet' UNION ALL SELECT sr_store_sk, sr_returned_date_sk, sr_return_amt FROM 'store_returns.parquet') SELECT st.s_store_id, count(*) AS n, sum(s.sale) AS sales FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'store.parquet' st ON s.k = st.s_store_sk WHERE dd.d_year = 2000 GROUP BY st.s_store_id",
        .want =
        \\{"s_store_id":null,"n":235,"sales":90936.92}
        \\{"s_store_id":"store-G","n":240,"sales":94006.38}
        \\{"s_store_id":"store-A","n":240,"sales":95348.10}
        \\{"s_store_id":"store-C","n":235,"sales":91144.57}
        \\{"s_store_id":"store-B","n":233,"sales":90525.46}
        \\{"s_store_id":"store-D","n":236,"sales":87592.44}
        \\{"s_store_id":"store-F","n":239,"sales":92672.11}
        \\
        ,
    },
    .{
        .name = "counted",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_quantity AS v FROM 'store_sales.parquet' WHERE ss_quantity > 50 UNION ALL SELECT ws_sold_date_sk, CAST(ws_quantity AS BIGINT) FROM 'web_sales.parquet' WHERE ws_quantity > 50) SELECT dd.d_moy, count(*) AS n, max(s.v) AS hi FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy",
        .want =
        \\{"d_moy":8,"n":350,"hi":100}
        \\{"d_moy":4,"n":341,"hi":100}
        \\{"d_moy":12,"n":355,"hi":100}
        \\{"d_moy":7,"n":347,"hi":100}
        \\{"d_moy":3,"n":347,"hi":100}
        \\{"d_moy":11,"n":344,"hi":100}
        \\{"d_moy":6,"n":354,"hi":100}
        \\{"d_moy":2,"n":359,"hi":100}
        \\{"d_moy":10,"n":349,"hi":100}
        \\{"d_moy":5,"n":341,"hi":100}
        \\{"d_moy":1,"n":407,"hi":100}
        \\{"d_moy":9,"n":355,"hi":100}
        \\
        ,
    },
    .{
        .name = "small_fact",
        .sql = "SELECT dd.d_moy, count(*) AS n FROM 'store.parquet' st JOIN 'date_dim.parquet' dd ON st.s_store_sk = dd.d_date_sk GROUP BY dd.d_moy ORDER BY dd.d_moy",
        .want =
        \\{"d_moy":1,"n":7}
        \\
        ,
    },
    .{
        .name = "dup_dims",
        .sql = "SELECT p.p_name, t.t_tag, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s JOIN 'promo.parquet' p ON s.ss_sold_date_sk = p.p_sk JOIN 'tag.parquet' t ON s.ss_item_sk = t.t_sk GROUP BY p.p_name, t.t_tag",
        .want =
        \\{"p_name":"p5","t_tag":"t3","n":1344,"paid":334483.06}
        \\{"p_name":"p0","t_tag":"t3","n":1348,"paid":331880.68}
        \\{"p_name":"p2","t_tag":"t3","n":1347,"paid":336009.45}
        \\{"p_name":"p5","t_tag":"t1","n":1329,"paid":331141.51}
        \\{"p_name":"p0","t_tag":"t1","n":1342,"paid":331994.64}
        \\{"p_name":"p2","t_tag":"t1","n":1353,"paid":336730.33}
        \\{"p_name":"p0","t_tag":"t0","n":1336,"paid":334776.30}
        \\{"p_name":"p4","t_tag":"t0","n":1358,"paid":342688.60}
        \\{"p_name":"p0","t_tag":"t2","n":1343,"paid":337706.72}
        \\{"p_name":"p4","t_tag":"t2","n":1356,"paid":339920.94}
        \\{"p_name":"p2","t_tag":"t2","n":1363,"paid":338910.14}
        \\{"p_name":"p2","t_tag":"t0","n":1353,"paid":334529.06}
        \\{"p_name":"p4","t_tag":"t1","n":1362,"paid":337754.64}
        \\{"p_name":"p6","t_tag":"t1","n":1358,"paid":338369.22}
        \\{"p_name":"p4","t_tag":"t3","n":1348,"paid":334236.68}
        \\{"p_name":"p6","t_tag":"t3","n":1357,"paid":341560.55}
        \\{"p_name":"p6","t_tag":"t2","n":1356,"paid":335768.30}
        \\{"p_name":"p1","t_tag":"t2","n":1343,"paid":332256.94}
        \\{"p_name":"p6","t_tag":"t0","n":1356,"paid":338830.12}
        \\{"p_name":"p1","t_tag":"t0","n":1350,"paid":337387.54}
        \\{"p_name":"p1","t_tag":"t3","n":1355,"paid":338936.89}
        \\{"p_name":"p1","t_tag":"t1","n":1351,"paid":338748.39}
        \\{"p_name":"p3","t_tag":"t3","n":1352,"paid":338155.52}
        \\{"p_name":"p3","t_tag":"t1","n":1339,"paid":333908.55}
        \\{"p_name":"p3","t_tag":"t0","n":1350,"paid":338543.52}
        \\{"p_name":"p5","t_tag":"t0","n":1346,"paid":332286.42}
        \\{"p_name":"p3","t_tag":"t2","n":1350,"paid":337167.60}
        \\{"p_name":"p5","t_tag":"t2","n":1352,"paid":336925.22}
        \\
        ,
    },
    .{
        .name = "int_beside",
        .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_quantity AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_quantity FROM 'web_sales.parquet') SELECT dd.d_moy, sum(s.v) AS total, max(s.v) AS hi, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy ORDER BY dd.d_moy",
        .want =
        \\{"d_moy":1,"total":14866,"hi":100,"n":274}
        \\{"d_moy":2,"total":11583,"hi":97,"n":233}
        \\{"d_moy":3,"total":11848,"hi":100,"n":233}
        \\{"d_moy":4,"total":11443,"hi":96,"n":232}
        \\{"d_moy":5,"total":11682,"hi":100,"n":230}
        \\{"d_moy":6,"total":12573,"hi":100,"n":230}
        \\{"d_moy":7,"total":10529,"hi":92,"n":231}
        \\{"d_moy":8,"total":11971,"hi":100,"n":230}
        \\{"d_moy":9,"total":11925,"hi":99,"n":226}
        \\{"d_moy":10,"total":10722,"hi":100,"n":226}
        \\{"d_moy":11,"total":11767,"hi":100,"n":231}
        \\{"d_moy":12,"total":11572,"hi":97,"n":231}
        \\
        ,
    },
};

fn sevenSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var resolved = sql;
    inline for (.{ "probe", "probe_swapped", "build", "big", "build_two_groups" }) |name| {
        const path = "'src/engine/rebuild/testdata/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ "'", path);
    }
    const names = .{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store" } ++
        .{ "promo", "tag", "customer", "orders", "lineitem", "supplier", "nation", "region", "kf", "kd", "kd2" };
    inline for (names) |name| {
        const path = "'src/engine/rebuild/testdata/seven/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ ".parquet'", path);
    }
    return resolved;
}

fn planText(sql: []const u8, limit: usize, stats: ?*Stats, why: *?Decline) ![]u8 {
    return planTextWith(sql, limit, stats, why, .{});
}

/// Worker counts every plan-route answer must not show: one, two, and more than any fixture has row groups. The
/// striped claims give the earliest row groups to the last worker.
const fanouts = [_]query.Options{
    .{},
    .{ .threads = 2 },
    .{ .threads = 16 },
    .{ .threads = 2, .claim = .reverse },
    .{ .threads = 16, .claim = .reverse },
};

fn planTextWith(sql: []const u8, limit: usize, stats: ?*Stats, why: *?Decline, options: query.Options) ![]u8 {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    const fds = try openFdCount();
    // Whatever the outcome: everything drawn is given back, the limit held, and no descriptor stays open. Past the
    // limit there is only what the CLI documents (`src/cli/help.txt` under --max-memory, `docs/capabilities.md` under
    // the memory ceiling): 16 MiB for a GROUP BY's merge and answer, and never for what came before the merge.
    const grouped = std.ascii.findIgnoreCase(sql, "group by") != null or
        std.ascii.findIgnoreCase(sql, "distinct") != null;
    const slack = if (grouped) core_memory.finalize_allowance else 0;
    var fold_peak: usize = 0;
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit + slack) catch @panic("ledger overdrawn");
    defer testing.expect(fold_peak <= limit) catch @panic("ledger overdrawn before the answer");
    defer testing.expectEqual(fds, openFdCount() catch 0) catch @panic("descriptor kept");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var res = try query.runPlanWith(testing.allocator, &ledger, try sevenSql(arena.allocator(), sql), why, options);
    defer res.deinit();
    if (stats) |s| s.* = res.stats;
    fold_peak = res.stats.fold_peak;
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try res.writeJsonl(&out.writer);
    return out.toOwnedSlice();
}

test "rebuild query: the seven shapes and the order cases print what the frozen CLI printed, on any workers" {
    for (shapes) |shape| for (fanouts) |fanout| {
        errdefer std.debug.print("shape {s} {any}\n", .{ shape.name, fanout });
        var why: ?Decline = null;
        var stats: Stats = .{};
        const text = planTextWith(shape.sql, 64 << 20, &stats, &why, fanout) catch |err| {
            std.debug.print("declined {any}\n", .{why});
            return err;
        };
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(shape.want, text);
        try testing.expectEqual(@as(usize, 1), stats.parses);
        // One open and one footer per file, however many arms and passes read it.
        try testing.expectEqual(std.mem.count(u8, shape.sql, ".parquet'"), stats.file_opens);
        try testing.expectEqual(stats.file_opens, stats.footer_reads);
    };
}

test "rebuild query: every shape at 402 limits is the same rows or a refusal, on one worker and on many" {
    for (shapes) |shape| for ([_]usize{ 1, 16 }) |threads| {
        errdefer std.debug.print("shape {s} threads {d}\n", .{ shape.name, threads });
        var why: ?Decline = null;
        var refused: usize = 0;
        // Every worker holds a row group, its join indexes and its buffers: many answer only at a higher limit.
        const sweep: usize = if (threads == 1) sweep_step else 4 * sweep_step;
        for (0..402) |step| {
            if (planTextWith(shape.sql, step * sweep, null, &why, .{ .threads = threads })) |text| {
                defer testing.allocator.free(text);
                try testing.expectEqualStrings(shape.want, text);
            } else |err| {
                errdefer std.debug.print("limit {d}: {s}, {any}\n", .{ step * sweep, @errorName(err), why });
                try testing.expectEqual(error.ExceededMemoryBudget, err);
                refused += 1;
            }
            try testing.expectEqual(@as(?Decline, null), why);
        }
        errdefer std.debug.print("refused {d}\n", .{refused});
        try testing.expect(refused > 2 and refused < 400);
    };
}
const sweep_step = 5_987;

test "rebuild query: between two tables the larger is streamed, and its rows' order is the groups'" {
    // The frozen CLI's rows. `date_dim` has more rows than `store`, so its row order is the answer's.
    const sql = "SELECT dd.d_moy, count(*) AS n FROM 'store.parquet' st JOIN 'date_dim.parquet' dd " ++
        "ON st.s_store_sk = dd.d_date_sk GROUP BY dd.d_moy";
    _ = try expectText("{\"d_moy\":1,\"n\":7}\n", sql);
    // Under the footer-rows rule (ledger v2022), `store_sales` (5,000 footer rows > `date_dim`'s 1,098) is streamed
    // with zero count passes, even though its filter keeps only 50 rows; output matches the frozen CLI verbatim.
    const filtered = "WITH s AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' WHERE ss_quantity > 99) " ++
        "SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy";
    const stats = try expectText(
        \\{"d_moy":7,"n":5}
        \\{"d_moy":4,"n":4}
        \\{"d_moy":1,"n":4}
        \\{"d_moy":10,"n":8}
        \\{"d_moy":6,"n":4}
        \\{"d_moy":3,"n":4}
        \\{"d_moy":12,"n":4}
        \\{"d_moy":8,"n":4}
        \\{"d_moy":5,"n":4}
        \\{"d_moy":2,"n":4}
        \\
    , filtered);
    try testing.expectEqual(@as(usize, 0), stats.row_groups_pruned);
    // With a second join the rule is the same: `date_dim` is streamed though `store` is written first, and `item`
    // is probed from `store`, the build it joins. The frozen CLI's row.
    _ = try expectText("{\"d_moy\":1,\"n\":7}\n", "SELECT dd.d_moy, count(*) AS n FROM 'store.parquet' st " ++
        "JOIN 'date_dim.parquet' dd ON st.s_store_sk = dd.d_date_sk " ++
        "JOIN 'item.parquet' i ON st.s_store_sk = i.i_item_sk GROUP BY dd.d_moy");
    // Two joins between the same pair leave `store` joined to nothing: not one row of each relation a tuple. The
    // frozen CLI answers 12 rows ({"d_moy":1,"n":119} ...).
    try expectDeclined(.join_shape, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk " ++
        "JOIN 'store.parquet' st ON s.ss_item_sk = dd.d_moy GROUP BY dd.d_moy ORDER BY dd.d_moy");
}

const many_groups = "SELECT dd.d_date_sk, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s " ++
    "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_date_sk ORDER BY dd.d_date_sk";

test "rebuild query: a thousand groups answer within the limit or refuse, at every limit around the finish" {
    // The frozen CLI's 1,098 rows (DuckDB agrees), by their SHA-256.
    const want = "dfb55aab4b683e37f06e09bbccf1cf37c940f2690142d562be36040faf370a9c";
    var why: ?Decline = null;
    for ([_]usize{ 1, 2, 16 }) |threads| {
        var answered: usize = 0;
        var limit: usize = 0;
        // `planText` holds every run's scan, joins and fold to the limit, and its merge and answer to the documented
        // 16 MiB past it: around the finish a run answers as soon as what comes before the merge fits.
        const step: usize = if (threads == 1) 3_989 else 4 * 3_989;
        while (limit < 401 * step) : (limit += step) {
            var stats: Stats = .{};
            const text = planTextWith(many_groups, limit, &stats, &why, .{ .threads = threads }) catch |err| {
                errdefer std.debug.print("threads {d} limit {d}: {s}, {any}\n", .{ threads, limit, @errorName(err), why });
                try testing.expectEqual(error.ExceededMemoryBudget, err);
                continue;
            };
            defer testing.allocator.free(text);
            try testing.expect(stats.fold_peak != 0 and stats.fold_peak <= limit);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(text, &digest, .{});
            try testing.expectEqualStrings(want, &std.fmt.bytesToHex(digest, .lower));
            answered += 1;
        }
        errdefer std.debug.print("threads {d} answered {d}\n", .{ threads, answered });
        try testing.expect(answered > 2 and answered < 400);
    }
}

test "rebuild query: a file read from its mapping answers and refuses as one read through a reader" {
    // Test files are always in the page cache, so the policy alone would never take the reader: each way is forced.
    const want = "dfb55aab4b683e37f06e09bbccf1cf37c940f2690142d562be36040faf370a9c";
    var why: ?Decline = null;
    for ([_]usize{ 1, 16 }) |threads| {
        var mapped: Stats = .{};
        var read: Stats = .{};
        const a = try planTextWith(many_groups, 64 << 20, &mapped, &why, .{ .threads = threads, .read = .mmap });
        defer testing.allocator.free(a);
        const b = try planTextWith(many_groups, 64 << 20, &read, &why, .{ .threads = threads, .read = .pread });
        defer testing.allocator.free(b);
        try testing.expectEqualStrings(a, b);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(a, &digest, .{});
        try testing.expectEqualStrings(want, &std.fmt.bytesToHex(digest, .lower));
        // Every pass had a reader of its own, or none had.
        try testing.expectEqual(@as(usize, 0), mapped.readers);
        // The row-group reader is Linux-only. Elsewhere even a forced pread must use the mapping.
        if (linux) try testing.expect(read.readers >= 2) else try testing.expectEqual(0, read.readers);
    }
    // A pass draws the same from the ledger either way; only the reader's own few records differ. So on one worker
    // the two ways answer from the same limit, to within a step or two of this walk: right at the limit either may
    // be the one that still fits, and away from it each limit answers both ways or neither.
    const step = 15_991;
    var lowest: [2]usize = @splat(std.math.maxInt(usize));
    var highest_refused: [2]usize = @splat(0);
    var limit: usize = 0;
    while (limit < 100 * step) : (limit += step) {
        for (&lowest, &highest_refused, [_]query.Options.Read{ .mmap, .pread }) |*fits, *refused, way| {
            const text = planTextWith(many_groups, limit, null, &why, .{ .read = way }) catch |err| {
                try testing.expectEqual(error.ExceededMemoryBudget, err);
                refused.* = limit;
                continue;
            };
            testing.allocator.free(text);
            fits.* = @min(fits.*, limit);
        }
    }
    errdefer std.debug.print("lowest {any}, highest refused {any}\n", .{ lowest, highest_refused });
    for (lowest, highest_refused) |fits, refused| {
        try testing.expect(fits > 2 * step and fits < 97 * step);
        try testing.expect(refused < fits + 2 * step);
    }
    try testing.expect(@max(lowest[0], lowest[1]) - @min(lowest[0], lowest[1]) <= 2 * step);
    const top = @max(highest_refused[0], highest_refused[1]);
    try testing.expect(top - @min(highest_refused[0], highest_refused[1]) <= 2 * step);
}

test "rebuild query: an arm's cast that could lose a value is declined, never skipped" {
    var why: ?Decline = null;
    inline for (.{ "CAST(ss_ext_sales_price AS DECIMAL(4,2))", "CAST(ss_quantity AS INTEGER)", "CAST(ss_quantity AS DECIMAL(7,2))" }) |cast| {
        const sql = "WITH s AS (SELECT ss_sold_date_sk AS d, " ++ cast ++ " AS v FROM 'store_sales.parquet') " ++
            "SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk " ++
            "GROUP BY dd.d_moy ORDER BY dd.d_moy";
        try testing.expectError(error.RebuildDeclined, planText(sql, 64 << 20, null, &why));
    }
    // A key cast narrower than its column is declined too: the key reader must not read the column as stored.
    const key = "WITH s AS (SELECT CAST(ss_sold_date_sk AS INTEGER) AS d FROM 'store_sales.parquet') " ++
        "SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk " ++
        "GROUP BY dd.d_moy ORDER BY dd.d_moy";
    try testing.expectError(error.RebuildDeclined, planText(key, 64 << 20, null, &why));
}

const types_on = " from 'src/engine/rebuild/testdata/types_many.parquet' a" ++
    " join 'src/engine/rebuild/testdata/types_once.parquet' b on ";
const types_join = types_on ++ "a.k = b.k";

// The expected JSON lines below are the frozen db97b030 CLI's output on these files.
test "rebuild query: DATE literal filters, grouped dates and pass-through aggregates" {
    _ = try expectText(
        \\{"g":-11,"n":1,"lo":-11,"hi":-11}
        \\{"g":-10,"n":1,"lo":-10,"hi":-10}
        \\
    , "select a.dt as g, count(*) as n, min(b.dt) as lo, max(b.dt) as hi" ++ types_join ++
        " where a.dt < DATE '1969-12-24' group by a.dt order by g");
    _ = try expectText(
        \\{"n":2}
        \\
    , "select count(*) as n" ++ types_join ++ " where a.dt < DATE '1969-09-24' + INTERVAL '3' MONTH");
    _ = try expectText(
        \\{"g":-11,"n":2}
        \\{"g":-10,"n":2}
        \\{"g":-8,"n":2}
        \\
    , "with u as (select dt, k from 'src/engine/rebuild/testdata/types_many.parquet' union all " ++
        "select dt, k from 'src/engine/rebuild/testdata/types_once.parquet') select u.dt as g, count(*) as n " ++
        "from u join 'src/engine/rebuild/testdata/types_once.parquet' b on u.k = b.k group by u.dt order by g limit 3");
}

test "rebuild query: DATE values cannot stand in for integers" {
    // Frozen CLI: unsupported type in filter, then type mismatches for the comparison and SUM.
    try expectDeclined(.predicate, "select count(*) as n" ++ types_join ++
        " where make_date(a.dt) < DATE '1969-12-24'");
    try expectDeclined(.predicate, "select count(*) as n" ++ types_join ++ " where a.dt < 0");
    // The same call over a column an arm gives as a constant: the CLI's error is again "unsupported type in filter".
    // Without make_date the filter folds to true and the CLI answers {"n":80}; the call must not be dropped.
    try expectDeclined(.predicate, "with u as (select k, 7 as x from " ++
        "'src/engine/rebuild/testdata/types_many.parquet' union all select k, 7 as x from " ++
        "'src/engine/rebuild/testdata/types_once.parquet') select count(*) as n " ++
        "from u join 'src/engine/rebuild/testdata/types_once.parquet' b on u.k = b.k where make_date(u.x) = 7");
    try expectDeclined(.column_type, "select sum(a.dt) as m" ++ types_join);
    // Frozen CLI: SetOperationTypes (date and int).
    try expectDeclined(.arm_types, "with u as (select dt, k from 'src/engine/rebuild/testdata/types_many.parquet' " ++
        "union all select id, k from 'src/engine/rebuild/testdata/types_once.parquet') " ++
        "select count(*) as n from u join 'src/engine/rebuild/testdata/types_once.parquet' b on u.k = b.k");
}

test "rebuild query: temporal equality skips NULLs and preserves duplicate matches" {
    _ = try expectText(
        \\{"d_date":11170,"n":4}
        \\
    , "SELECT dd.d_date, count(*) AS n FROM 'src/engine/rebuild/testdata/store.parquet' s " ++
        "JOIN 'src/engine/rebuild/testdata/date_dim.parquet' dd ON s.s_rec_start_date = dd.d_date GROUP BY dd.d_date");
    _ = try expectText(
        \\{"g":-11,"n":1}
        \\{"g":-10,"n":1}
        \\{"g":-8,"n":1}
        \\{"g":-7,"n":1}
        \\
    , "select a.dt as g, count(*) as n" ++ types_on ++ "a.dt = b.dt group by a.dt order by g limit 4");
    // TIME and TIMESTAMP both print {"n":13}.
    _ = try expectText("{\"n\":13}\n", "select count(*) as n" ++ types_on ++ "a.t = b.t");
    _ = try expectText("{\"n\":13}\n", "select count(*) as n" ++ types_on ++ "a.ts = b.ts");
    // Frozen CLI rejects a.dt + 1 as a key of another SQL type, and min(a.dt) + 1 as a type mismatch.
    try expectDeclined(.key_expression, "select count(*) as n" ++ types_on ++ "a.dt + 1 = b.dt");
    try expectDeclined(.column_type, "select min(a.dt) + 1 as m" ++ types_join);
}

test "rebuild query: TIME grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":86341000000,"n":3,"lo":1,"hi":41}
        \\{"g":86342000000,"n":3,"lo":2,"hi":42}
        \\
    , "select b.t as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.t order by lo limit 3");
    _ = try expectText(
        \\{"lo":86341000000,"hi":86359000000,"n":40,"m":39}
        \\
    , "select min(a.t) as lo, max(b.t) as hi, count(a.t) as n, count(b.t) as m" ++ types_join);
}

test "rebuild query: TIMESTAMP grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":-29000000,"n":3,"lo":1,"hi":41}
        \\{"g":-28000000,"n":3,"lo":2,"hi":42}
        \\
    , "select b.ts as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.ts order by lo limit 3");
    _ = try expectText(
        \\{"lo":-29000000,"hi":-11000000,"n":40,"m":39}
        \\
    , "select min(a.ts) as lo, max(b.ts) as hi, count(a.ts) as n, count(b.ts) as m" ++ types_join);
}

test "rebuild query: UTC TIMESTAMP grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":1704099600000000,"n":3,"lo":1,"hi":41}
        \\{"g":1704103200000000,"n":3,"lo":2,"hi":42}
        \\
    , "select b.tz as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.tz order by lo limit 3");
    _ = try expectText(
        \\{"lo":1704099600000000,"hi":1704164400000000,"n":40,"m":39}
        \\
    , "select min(a.tz) as lo, max(b.tz) as hi, count(a.tz) as n, count(b.tz) as m" ++ types_join);
}

test "rebuild query: nanosecond TIMESTAMP grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":1704067201000000000,"n":3,"lo":1,"hi":41}
        \\{"g":1704067202000000000,"n":3,"lo":2,"hi":42}
        \\
    , "select b.tns as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.tns order by lo limit 3");
    _ = try expectText(
        \\{"lo":1704067201000000000,"hi":1704067219000000000,"n":40,"m":39}
        \\
    , "select min(a.tns) as lo, max(b.tns) as hi, count(a.tns) as n, count(b.tns) as m" ++ types_join);
}

test "rebuild query: BOOLEAN grouped keys and aggregate output" {
    _ = try expectText("{\"n\":20}\n", "select count(*) as n" ++ types_join ++ " where a.b = true");
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":true,"n":21,"lo":1,"hi":57}
        \\{"g":false,"n":18,"lo":2,"hi":59}
        \\
    , "select b.b as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.b order by lo limit 3");
    _ = try expectText(
        \\{"lo":false,"hi":true,"n":40,"m":39}
        \\
    , "select min(a.b) as lo, max(b.b) as hi, count(a.b) as n, count(b.b) as m" ++ types_join);
}

test "rebuild query: UUID grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":"00000000-0000-0000-0000-000000000001","n":3,"lo":1,"hi":41}
        \\{"g":"00000000-0000-0000-0000-000000000002","n":3,"lo":2,"hi":42}
        \\
    , "select b.id_ as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.id_ order by lo limit 3");
    _ = try expectText(
        \\{"lo":"00000000-0000-0000-0000-000000000001","hi":"00000000-0000-0000-0000-000000000019","n":40,"m":39}
        \\
    , "select min(a.id_) as lo, max(b.id_) as hi, count(a.id_) as n, count(b.id_) as m" ++ types_join);
}

test "rebuild query: BLOB grouped keys and aggregate output" {
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":{"base64":"/wAx"},"n":6,"lo":1,"hi":48}
        \\{"g":{"base64":"/wAy"},"n":6,"lo":2,"hi":56}
        \\
    , "select b.bl as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++
        " group by b.bl order by lo limit 3");
    _ = try expectText(
        \\{"lo":{"base64":"/wAw"},"hi":{"base64":"/wA2"},"n":40,"m":39}
        \\
    , "select min(a.bl) as lo, max(b.bl) as hi, count(a.bl) as n, count(b.bl) as m" ++ types_join);
}

test "rebuild query: held kinds are declined by name" {
    const join = types_join;
    // INT96. Frozen CLI: {"lo":1000000000}
    const legacy = "'ci/fixtures/parquet/mixed_int96.parquet'";
    try expectDeclined(.column_type, "select min(a.h) as lo from " ++ legacy ++ " a join " ++ legacy ++
        " b on a.g = b.g");
    // An INTERVAL. Frozen CLI, for each of the three: zpq query: this join can show the INTERVAL column iv, count it
    // and test it for NULL, but not compare, sort, group or compute with it, nor hand it to an outer query
    try expectDeclined(.column_type, "select max(b.iv) as v" ++ join);
    try expectDeclined(.column_type, "select a.k, count(*) as n" ++ join ++
        " group by a.k having max(b.iv) is not null");
    try expectDeclined(.column_type, "select arg_max(a.id, b.iv) as z" ++ join);
    // FLOAT16. Frozen CLI: {"s":50,"hi":9.5}
    const halves = "'ci/fixtures/parquet/float16_rows.parquet'";
    try expectDeclined(.column_type, "select sum(a.h) as s, max(b.h) as hi from " ++ halves ++ " a join " ++ halves ++
        " b on a.id = b.id");
    // The other columns of the same files still answer.
    var why: ?Decline = null;
    const text = try planText("select count(*) as n, max(a.id) as hi" ++ join, 64 << 20, null, &why);
    defer testing.allocator.free(text);
    try testing.expectEqualStrings("{\"n\":60,\"hi\":59}\n", text);
}

test "rebuild query: a row group whose statistics rule out its arm's filter is not read" {
    // Every expectation is the frozen CLI's output. `store_sales` has three row groups, `ss_item_sk` 1 to 30 in each.
    const arms = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_quantity AS v FROM 'store_sales.parquet' " ++
        "WHERE ss_item_sk {s} UNION ALL SELECT ws_sold_date_sk, CAST(ws_quantity AS BIGINT) " ++
        "FROM 'web_sales.parquet') " ++
        "SELECT dd.d_moy, sum(s.v) AS total, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk " ++
        "WHERE dd.d_year = 2001 AND dd.d_moy < 3 GROUP BY dd.d_moy ORDER BY dd.d_moy";
    // The streamed relation: no row of the arm can pass, so none of its row groups is a job.
    var stats = try expectText(
        "{\"d_moy\":1,\"total\":7040,\"n\":128}\n{\"d_moy\":2,\"total\":5157,\"n\":110}\n",
        std.fmt.comptimePrint(arms, .{"< 0"}),
    );
    try testing.expectEqual(@as(usize, 3), stats.row_groups_pruned);
    // Its counterpart keeps rows of every row group: nothing is pruned.
    stats = try expectText(
        "{\"d_moy\":1,\"total\":7245,\"n\":133}\n{\"d_moy\":2,\"total\":5361,\"n\":114}\n",
        std.fmt.comptimePrint(arms, .{"< 2"}),
    );
    try testing.expectEqual(@as(usize, 0), stats.row_groups_pruned);
    // A dimension's build: `d_year` is 1999 to 2002 in the one row group of `date_dim`.
    const dim = "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year {s} AND dd.d_moy = 1 GROUP BY dd.d_moy ORDER BY dd.d_moy";
    stats = try expectText("", std.fmt.comptimePrint(dim, .{"< 1000"}));
    try testing.expectEqual(@as(usize, 1), stats.row_groups_pruned);
    stats = try expectText("{\"d_moy\":1,\"n\":140}\n", std.fmt.comptimePrint(dim, .{"< 2000"}));
    try testing.expectEqual(@as(usize, 0), stats.row_groups_pruned);
    // Under ledger v2022, no count pass runs: `s`'s three row groups are pruned once during job creation.
    stats = try expectText("", "WITH s AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' " ++
        "WHERE ss_quantity > 100) SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd " ++
        "ON s.d = dd.d_date_sk GROUP BY dd.d_moy");
    try testing.expectEqual(@as(usize, 3), stats.row_groups_pruned);
}

test "rebuild query: the largest table is streamed and each join probes from a table already joined" {
    // Every expectation is the frozen CLI's output at -j1 and -j16 (the same rows). `store_sales` has 5,000 rows,
    // `date_dim` 1,098, `tag` 90, `item` 25 and `store` 7.
    // A chain (sales -> date -> store) under a total ORDER BY, then written smallest table first.
    _ = try expectText(
        \\{"s_store_id":"store-A","n":438,"paid":108392.56}
        \\{"s_store_id":"store-B","n":371,"paid":91988.23}
        \\{"s_store_id":"store-C","n":373,"paid":95209.82}
        \\{"s_store_id":"store-D","n":374,"paid":92019.59}
        \\{"s_store_id":"store-F","n":371,"paid":95403.13}
        \\{"s_store_id":"store-G","n":375,"paid":93692.39}
        \\{"s_store_id":null,"n":368,"paid":89907.88}
        \\
    , "SELECT st.s_store_id, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk JOIN 'store.parquet' st ON " ++
        "dd.d_moy = st.s_store_sk GROUP BY st.s_store_id ORDER BY st.s_store_id");
    _ = try expectText(
        \\{"s_store_id":"store-A","n":438,"paid":108392.56}
        \\{"s_store_id":"store-B","n":371,"paid":91988.23}
        \\{"s_store_id":"store-C","n":373,"paid":95209.82}
        \\{"s_store_id":"store-D","n":374,"paid":92019.59}
        \\{"s_store_id":"store-F","n":371,"paid":95403.13}
        \\{"s_store_id":"store-G","n":375,"paid":93692.39}
        \\{"s_store_id":null,"n":368,"paid":89907.88}
        \\
    , "SELECT st.s_store_id, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store.parquet' st JOIN " ++
        "'date_dim.parquet' dd ON dd.d_moy = st.s_store_sk JOIN 'store_sales.parquet' s ON " ++
        "s.ss_sold_date_sk = dd.d_date_sk GROUP BY st.s_store_id ORDER BY st.s_store_id");

    // The same chain where first-seen order shows: the streamed table's row order, whatever FROM says.
    _ = try expectText(
        \\{"s_store_id":"store-A","n":438,"paid":108392.56}
        \\{"s_store_id":"store-D","n":374,"paid":92019.59}
        \\{"s_store_id":"store-G","n":375,"paid":93692.39}
        \\{"s_store_id":"store-C","n":373,"paid":95209.82}
        \\{"s_store_id":"store-F","n":371,"paid":95403.13}
        \\{"s_store_id":"store-B","n":371,"paid":91988.23}
        \\{"s_store_id":null,"n":368,"paid":89907.88}
        \\
    , "SELECT st.s_store_id, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk JOIN 'store.parquet' st ON " ++
        "dd.d_moy = st.s_store_sk GROUP BY st.s_store_id");
    _ = try expectText(
        \\{"s_store_id":"store-A","n":438,"paid":108392.56}
        \\{"s_store_id":"store-D","n":374,"paid":92019.59}
        \\{"s_store_id":"store-G","n":375,"paid":93692.39}
        \\{"s_store_id":"store-C","n":373,"paid":95209.82}
        \\{"s_store_id":"store-F","n":371,"paid":95403.13}
        \\{"s_store_id":"store-B","n":371,"paid":91988.23}
        \\{"s_store_id":null,"n":368,"paid":89907.88}
        \\
    , "SELECT st.s_store_id, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store.parquet' st JOIN " ++
        "'date_dim.parquet' dd ON dd.d_moy = st.s_store_sk JOIN 'store_sales.parquet' s ON " ++
        "s.ss_sold_date_sk = dd.d_date_sk GROUP BY st.s_store_id");

    // A chain whose second build repeats keys (three tags an item): a row's matches nest in join order.
    _ = try expectText(
        \\{"t_tag":"t3","i_category":"cat-2","n":833}
        \\{"t_tag":"t1","i_category":"cat-2","n":1666}
        \\{"t_tag":"t2","i_category":"cat-3","n":1503}
        \\{"t_tag":"t0","i_category":"cat-3","n":668}
        \\{"t_tag":"t3","i_category":"cat-0","n":2002}
        \\{"t_tag":"t1","i_category":"cat-0","n":1001}
        \\{"t_tag":"t2","i_category":null,"n":334}
        \\{"t_tag":"t0","i_category":null,"n":167}
        \\{"t_tag":"t0","i_category":"cat-1","n":2162}
        \\{"t_tag":"t2","i_category":"cat-1","n":1330}
        \\
    , "SELECT t.t_tag, it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it " ++
        "ON s.ss_item_sk = it.i_item_sk JOIN 'tag.parquet' t ON it.i_item_sk = t.t_sk GROUP BY t.t_tag, " ++
        "it.i_category");
    _ = try expectText(
        \\{"t_tag":"t3","i_category":"cat-2","n":833}
        \\{"t_tag":"t1","i_category":"cat-2","n":1666}
        \\{"t_tag":"t2","i_category":"cat-3","n":1503}
        \\{"t_tag":"t0","i_category":"cat-3","n":668}
        \\{"t_tag":"t3","i_category":"cat-0","n":2002}
        \\{"t_tag":"t1","i_category":"cat-0","n":1001}
        \\{"t_tag":"t2","i_category":null,"n":334}
        \\{"t_tag":"t0","i_category":null,"n":167}
        \\{"t_tag":"t0","i_category":"cat-1","n":2162}
        \\{"t_tag":"t2","i_category":"cat-1","n":1330}
        \\
    , "SELECT t.t_tag, it.i_category, count(*) AS n FROM 'tag.parquet' t JOIN 'item.parquet' it ON " ++
        "it.i_item_sk = t.t_sk JOIN 'store_sales.parquet' s ON s.ss_item_sk = it.i_item_sk GROUP BY " ++
        "t.t_tag, it.i_category");

    // A star written with a small table first, and an expression summed under ORDER BY and LIMIT.
    _ = try expectText(
        \\{"p_name":"p5","t_tag":"t3","n":1344,"paid":334483.06}
        \\{"p_name":"p0","t_tag":"t3","n":1348,"paid":331880.68}
        \\{"p_name":"p2","t_tag":"t3","n":1347,"paid":336009.45}
        \\{"p_name":"p5","t_tag":"t1","n":1329,"paid":331141.51}
        \\{"p_name":"p0","t_tag":"t1","n":1342,"paid":331994.64}
        \\{"p_name":"p2","t_tag":"t1","n":1353,"paid":336730.33}
        \\{"p_name":"p0","t_tag":"t0","n":1336,"paid":334776.30}
        \\{"p_name":"p4","t_tag":"t0","n":1358,"paid":342688.60}
        \\{"p_name":"p0","t_tag":"t2","n":1343,"paid":337706.72}
        \\{"p_name":"p4","t_tag":"t2","n":1356,"paid":339920.94}
        \\{"p_name":"p2","t_tag":"t2","n":1363,"paid":338910.14}
        \\{"p_name":"p2","t_tag":"t0","n":1353,"paid":334529.06}
        \\{"p_name":"p4","t_tag":"t1","n":1362,"paid":337754.64}
        \\{"p_name":"p6","t_tag":"t1","n":1358,"paid":338369.22}
        \\{"p_name":"p4","t_tag":"t3","n":1348,"paid":334236.68}
        \\{"p_name":"p6","t_tag":"t3","n":1357,"paid":341560.55}
        \\{"p_name":"p6","t_tag":"t2","n":1356,"paid":335768.30}
        \\{"p_name":"p1","t_tag":"t2","n":1343,"paid":332256.94}
        \\{"p_name":"p6","t_tag":"t0","n":1356,"paid":338830.12}
        \\{"p_name":"p1","t_tag":"t0","n":1350,"paid":337387.54}
        \\{"p_name":"p1","t_tag":"t3","n":1355,"paid":338936.89}
        \\{"p_name":"p1","t_tag":"t1","n":1351,"paid":338748.39}
        \\{"p_name":"p3","t_tag":"t3","n":1352,"paid":338155.52}
        \\{"p_name":"p3","t_tag":"t1","n":1339,"paid":333908.55}
        \\{"p_name":"p3","t_tag":"t0","n":1350,"paid":338543.52}
        \\{"p_name":"p5","t_tag":"t0","n":1346,"paid":332286.42}
        \\{"p_name":"p3","t_tag":"t2","n":1350,"paid":337167.60}
        \\{"p_name":"p5","t_tag":"t2","n":1352,"paid":336925.22}
        \\
    , "SELECT p.p_name, t.t_tag, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'tag.parquet' t JOIN " ++
        "'store_sales.parquet' s ON s.ss_item_sk = t.t_sk JOIN 'promo.parquet' p ON s.ss_sold_date_sk = " ++
        "p.p_sk GROUP BY p.p_name, t.t_tag");
    _ = try expectText(
        \\{"ss_item_sk":16,"revenue":-798012.7965,"d_qoy":1}
        \\{"ss_item_sk":6,"revenue":-812656.3855,"d_qoy":4}
        \\{"ss_item_sk":26,"revenue":-929025.5340,"d_qoy":3}
        \\{"ss_item_sk":21,"revenue":-955653.9990,"d_qoy":4}
        \\{"ss_item_sk":10,"revenue":-1004985.8862,"d_qoy":1}
        \\{"ss_item_sk":5,"revenue":-1008394.4206,"d_qoy":1}
        \\{"ss_item_sk":18,"revenue":-1015765.9175,"d_qoy":3}
        \\{"ss_item_sk":30,"revenue":-1018954.3273,"d_qoy":3}
        \\{"ss_item_sk":17,"revenue":-1022924.7268,"d_qoy":3}
        \\{"ss_item_sk":28,"revenue":-1075722.7320,"d_qoy":4}
        \\
    , "SELECT s.ss_item_sk, sum(s.ss_ext_sales_price * (1 - s.ss_net_paid)) AS revenue, dd.d_qoy FROM " ++
        "'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE " ++
        "dd.d_year = 2000 GROUP BY s.ss_item_sk, dd.d_qoy ORDER BY revenue DESC, s.ss_item_sk LIMIT 10");

    // Under the footer-rows rule (ledger v2022), `f` (5,000 footer rows > `date_dim`'s 1,098) is streamed even though
    // its filter keeps 50 rows, emitting groups in `store_sales` first-seen order (DuckDB row-number verified).
    _ = try expectText(
        \\{"s_store_id":"store-G","n":5}
        \\{"s_store_id":"store-D","n":4}
        \\{"s_store_id":"store-A","n":4}
        \\{"s_store_id":"store-F","n":4}
        \\{"s_store_id":"store-C","n":4}
        \\{"s_store_id":null,"n":4}
        \\{"s_store_id":"store-B","n":4}
        \\
    , "WITH f AS (SELECT ss_sold_date_sk AS d, ss_net_paid AS v FROM 'store_sales.parquet' WHERE " ++
        "ss_quantity > 99) SELECT st.s_store_id, count(*) AS n FROM f JOIN 'date_dim.parquet' dd ON f.d = " ++
        "dd.d_date_sk JOIN 'store.parquet' st ON dd.d_moy = st.s_store_sk GROUP BY st.s_store_id");
}

test "rebuild query: a comma join's WHERE equalities are its join keys, as an ON's are" {
    // A comma is a join with no ON, and the ON and WHERE conjuncts are one list: an equality between two tables is a
    // join key wherever it is written, and a conjunct that reads one table is that table's filter. A star, then a
    // chain whose largest table is written last. The frozen CLI's rows, in its first-seen order.
    _ = try expectText(
        \\{"d_qoy":1,"i_category":"cat-2","n":74,"paid":18275.42}
        \\{"d_qoy":2,"i_category":"cat-3","n":63,"paid":14740.44}
        \\{"d_qoy":4,"i_category":"cat-3","n":63,"paid":15795.96}
        \\{"d_qoy":4,"i_category":"cat-0","n":78,"paid":19530.44}
        \\{"d_qoy":2,"i_category":"cat-0","n":73,"paid":17450.09}
        \\{"d_qoy":2,"i_category":"cat-1","n":83,"paid":20474.08}
        \\{"d_qoy":4,"i_category":"cat-1","n":85,"paid":21037.24}
        \\{"d_qoy":2,"i_category":"cat-2","n":73,"paid":17821.69}
        \\{"d_qoy":4,"i_category":"cat-2","n":73,"paid":18389.93}
        \\{"d_qoy":1,"i_category":"cat-3","n":66,"paid":15705.74}
        \\{"d_qoy":1,"i_category":"cat-0","n":76,"paid":18671.90}
        \\{"d_qoy":1,"i_category":"cat-1","n":99,"paid":25467.16}
        \\{"d_qoy":3,"i_category":"cat-3","n":63,"paid":15553.06}
        \\{"d_qoy":3,"i_category":"cat-0","n":78,"paid":20063.04}
        \\{"d_qoy":3,"i_category":"cat-1","n":85,"paid":20738.12}
        \\{"d_qoy":3,"i_category":"cat-2","n":74,"paid":18483.60}
        \\{"d_qoy":4,"i_category":null,"n":12,"paid":2960.72}
        \\{"d_qoy":3,"i_category":null,"n":12,"paid":3081.12}
        \\{"d_qoy":2,"i_category":null,"n":12,"paid":3201.52}
        \\{"d_qoy":1,"i_category":null,"n":12,"paid":2821.92}
        \\
    , "SELECT dd.d_qoy, it.i_category, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s, " ++
        "'date_dim.parquet' dd, 'item.parquet' it WHERE s.ss_sold_date_sk = dd.d_date_sk AND it.i_item_sk = " ++
        "s.ss_item_sk AND dd.d_year = 2000 GROUP BY dd.d_qoy, it.i_category");
    _ = try expectText(
        \\{"s_store_id":"store-D","n":182,"paid":43525.45}
        \\{"s_store_id":"store-G","n":183,"paid":44528.44}
        \\{"s_store_id":"store-C","n":186,"paid":47551.89}
        \\{"s_store_id":"store-F","n":193,"paid":51997.26}
        \\{"s_store_id":"store-B","n":192,"paid":45470.19}
        \\{"s_store_id":null,"n":179,"paid":44443.33}
        \\{"s_store_id":"store-A","n":216,"paid":54287.80}
        \\
    , "SELECT st.s_store_id, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store.parquet' st, " ++
        "'date_dim.parquet' dd, 'store_sales.parquet' s WHERE dd.d_moy = st.s_store_sk AND s.ss_sold_date_sk = " ++
        "dd.d_date_sk AND s.ss_quantity > 50 GROUP BY st.s_store_id");
    // Two builds of equal rows (`tag` twice, with duplicate keys) are joined in the order of their equalities: the
    // ON conjuncts in FROM order, then the WHERE's, as shipping lists them. So `t2`, later in FROM but joined by the
    // ON, is joined before `t1`; with both equalities in the WHERE, `t1` is. The group order shows which.
    _ = try expectText(
        \\{"a":"t3","b":"t0","n":2694}
        \\{"a":"t1","b":"t0","n":2692}
        \\{"a":"t3","b":"t2","n":3075}
        \\{"a":"t1","b":"t2","n":3077}
        \\{"a":"t0","b":"t0","n":2695}
        \\{"a":"t2","b":"t0","n":2690}
        \\{"a":"t0","b":"t2","n":3077}
        \\{"a":"t2","b":"t2","n":3073}
        \\{"a":"t1","b":"t3","n":2304}
        \\{"a":"t1","b":"t1","n":1923}
        \\{"a":"t2","b":"t3","n":2314}
        \\{"a":"t2","b":"t1","n":1923}
        \\{"a":"t3","b":"t1","n":1921}
        \\{"a":"t3","b":"t3","n":2307}
        \\{"a":"t0","b":"t1","n":1916}
        \\{"a":"t0","b":"t3","n":2301}
        \\
    , "SELECT t1.t_tag AS a, t2.t_tag AS b, count(*) AS n FROM 'store_sales.parquet' s, 'tag.parquet' t1 JOIN " ++
        "'tag.parquet' t2 ON t2.t_sk = s.ss_store_sk WHERE t1.t_sk = s.ss_item_sk GROUP BY t1.t_tag, t2.t_tag");
    _ = try expectText(
        \\{"a":"t3","b":"t0","n":2694}
        \\{"a":"t3","b":"t2","n":3075}
        \\{"a":"t1","b":"t0","n":2692}
        \\{"a":"t1","b":"t2","n":3077}
        \\{"a":"t0","b":"t0","n":2695}
        \\{"a":"t0","b":"t2","n":3077}
        \\{"a":"t2","b":"t0","n":2690}
        \\{"a":"t2","b":"t2","n":3073}
        \\{"a":"t1","b":"t3","n":2304}
        \\{"a":"t1","b":"t1","n":1923}
        \\{"a":"t2","b":"t3","n":2314}
        \\{"a":"t2","b":"t1","n":1923}
        \\{"a":"t3","b":"t1","n":1921}
        \\{"a":"t3","b":"t3","n":2307}
        \\{"a":"t0","b":"t1","n":1916}
        \\{"a":"t0","b":"t3","n":2301}
        \\
    , "SELECT t1.t_tag AS a, t2.t_tag AS b, count(*) AS n FROM 'store_sales.parquet' s, 'tag.parquet' t1, " ++
        "'tag.parquet' t2 WHERE t1.t_sk = s.ss_item_sk AND t2.t_sk = s.ss_store_sk GROUP BY t1.t_tag, t2.t_tag");
    // One FROM mixing JOIN ... ON and a comma: the ON holds a key and date_dim's filter, the WHERE the other key.
    _ = try expectText(
        \\{"s_store_id":null,"d_qoy":1,"n":43}
        \\{"s_store_id":"store-G","d_qoy":4,"n":42}
        \\{"s_store_id":"store-A","d_qoy":2,"n":42}
        \\{"s_store_id":"store-C","d_qoy":2,"n":41}
        \\{"s_store_id":"store-B","d_qoy":4,"n":41}
        \\{"s_store_id":null,"d_qoy":2,"n":41}
        \\{"s_store_id":"store-D","d_qoy":4,"n":41}
        \\{"s_store_id":"store-G","d_qoy":2,"n":41}
        \\{"s_store_id":"store-F","d_qoy":4,"n":41}
        \\{"s_store_id":"store-B","d_qoy":1,"n":43}
        \\{"s_store_id":"store-A","d_qoy":4,"n":41}
        \\{"s_store_id":"store-D","d_qoy":1,"n":44}
        \\{"s_store_id":"store-C","d_qoy":4,"n":41}
        \\{"s_store_id":"store-F","d_qoy":1,"n":45}
        \\{"s_store_id":null,"d_qoy":4,"n":40}
        \\{"s_store_id":"store-A","d_qoy":1,"n":44}
        \\{"s_store_id":"store-C","d_qoy":1,"n":41}
        \\{"s_store_id":"store-G","d_qoy":1,"n":44}
        \\{"s_store_id":"store-G","d_qoy":3,"n":42}
        \\{"s_store_id":"store-B","d_qoy":3,"n":39}
        \\{"s_store_id":"store-D","d_qoy":3,"n":41}
        \\{"s_store_id":"store-F","d_qoy":3,"n":42}
        \\{"s_store_id":"store-A","d_qoy":3,"n":42}
        \\{"s_store_id":"store-C","d_qoy":3,"n":41}
        \\{"s_store_id":null,"d_qoy":3,"n":40}
        \\{"s_store_id":"store-B","d_qoy":2,"n":38}
        \\{"s_store_id":"store-D","d_qoy":2,"n":39}
        \\{"s_store_id":"store-F","d_qoy":2,"n":40}
        \\
    , "SELECT s_store_id, d_qoy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON " ++
        "ss_sold_date_sk = d_date_sk AND d_year = 2000, 'store.parquet' st WHERE s_store_sk = ss_store_sk GROUP " ++
        "BY s_store_id, d_qoy");
    // A table no equality joins is a product, which is not this slice. The frozen CLI answers each: 11 rows and 12
    // rows.
    try expectDeclined(.join_shape, "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s, " ++
        "'date_dim.parquet' dd, 'store.parquet' st WHERE ss_sold_date_sk = d_date_sk AND s_store_sk < d_moy GROUP" ++
        " BY d_moy ORDER BY d_moy");
    // Two equalities between the two tables are one key of two columns. The frozen CLI's rows.
    _ = try expectText(
        \\{"d_moy":1,"n":17}
        \\{"d_moy":2,"n":13}
        \\{"d_moy":3,"n":13}
        \\{"d_moy":4,"n":12}
        \\{"d_moy":5,"n":13}
        \\{"d_moy":6,"n":12}
        \\{"d_moy":7,"n":13}
        \\{"d_moy":8,"n":12}
        \\{"d_moy":9,"n":13}
        \\{"d_moy":10,"n":12}
        \\{"d_moy":11,"n":13}
        \\{"d_moy":12,"n":11}
        \\
    , "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s, " ++
        "'date_dim.parquet' dd WHERE ss_sold_date_sk = d_date_sk AND ss_item_sk = d_moy GROUP BY d_moy ORDER BY " ++
        "d_moy");
    try expectDeclined(.join_shape, "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s, " ++
        "'date_dim.parquet' dd GROUP BY d_moy ORDER BY d_moy");
    // An outer join's key is its ON's, and a WHERE equality joins the table after it. The frozen CLI's rows.
    _ = try expectText(
        \\{"d_moy":1,"n":438}
        \\{"d_moy":2,"n":371}
        \\{"d_moy":3,"n":373}
        \\{"d_moy":4,"n":374}
        \\{"d_moy":5,"n":368}
        \\{"d_moy":6,"n":371}
        \\{"d_moy":7,"n":375}
        \\{"d_moy":8,"n":374}
        \\{"d_moy":9,"n":363}
        \\{"d_moy":10,"n":369}
        \\{"d_moy":11,"n":375}
        \\{"d_moy":12,"n":374}
        \\{"d_moy":null,"n":475}
        \\
    , "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s LEFT JOIN " ++
        "'date_dim.parquet' dd ON ss_sold_date_sk = d_date_sk GROUP BY d_moy ORDER BY d_moy");
    _ = try expectText(
        \\{"d_moy":1,"n":336}
        \\{"d_moy":2,"n":284}
        \\{"d_moy":3,"n":288}
        \\{"d_moy":4,"n":289}
        \\{"d_moy":5,"n":280}
        \\{"d_moy":6,"n":289}
        \\{"d_moy":7,"n":288}
        \\{"d_moy":8,"n":286}
        \\{"d_moy":9,"n":280}
        \\{"d_moy":10,"n":284}
        \\{"d_moy":11,"n":287}
        \\{"d_moy":12,"n":287}
        \\{"d_moy":null,"n":366}
        \\
    , "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s LEFT JOIN " ++
        "'date_dim.parquet' dd ON ss_sold_date_sk = d_date_sk, 'store.parquet' st WHERE s_store_sk = ss_store_sk " ++
        "GROUP BY d_moy ORDER BY d_moy");
    // A key equality of two SQL types is the CLI's error in WHERE as in ON: "the join compares d_moy with a key of
    // another SQL type".
    try expectRaised(error.JoinKeyTypeMismatch, "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s," ++
        " 'date_dim.parquet' dd, 'store.parquet' st WHERE ss_sold_date_sk = d_date_sk AND s_store_id = d_moy " ++
        "GROUP BY d_moy");
}

test "rebuild query: a name without a qualifier is the one table's that has the column" {
    // No aliases and no qualifiers: each name resolves to the table that has it, in keys, filters, group keys,
    // aggregates, HAVING and ORDER BY. The frozen CLI's rows.
    _ = try expectText(
        \\{"d_qoy":1,"i_category":"cat-1","n":99,"paid":25467.16}
        \\{"d_qoy":4,"i_category":"cat-1","n":85,"paid":21037.24}
        \\{"d_qoy":3,"i_category":"cat-1","n":85,"paid":20738.12}
        \\{"d_qoy":2,"i_category":"cat-1","n":83,"paid":20474.08}
        \\{"d_qoy":3,"i_category":"cat-0","n":78,"paid":20063.04}
        \\{"d_qoy":4,"i_category":"cat-0","n":78,"paid":19530.44}
        \\{"d_qoy":1,"i_category":"cat-0","n":76,"paid":18671.90}
        \\{"d_qoy":3,"i_category":"cat-2","n":74,"paid":18483.60}
        \\{"d_qoy":4,"i_category":"cat-2","n":73,"paid":18389.93}
        \\{"d_qoy":1,"i_category":"cat-2","n":74,"paid":18275.42}
        \\{"d_qoy":2,"i_category":"cat-2","n":73,"paid":17821.69}
        \\{"d_qoy":2,"i_category":"cat-0","n":73,"paid":17450.09}
        \\{"d_qoy":4,"i_category":"cat-3","n":63,"paid":15795.96}
        \\{"d_qoy":1,"i_category":"cat-3","n":66,"paid":15705.74}
        \\{"d_qoy":3,"i_category":"cat-3","n":63,"paid":15553.06}
        \\{"d_qoy":2,"i_category":"cat-3","n":63,"paid":14740.44}
        \\{"d_qoy":2,"i_category":null,"n":12,"paid":3201.52}
        \\{"d_qoy":3,"i_category":null,"n":12,"paid":3081.12}
        \\{"d_qoy":4,"i_category":null,"n":12,"paid":2960.72}
        \\{"d_qoy":1,"i_category":null,"n":12,"paid":2821.92}
        \\
    , "SELECT d_qoy, i_category, count(*) AS n, sum(ss_net_paid) AS paid FROM 'item.parquet', " ++
        "'store_sales.parquet', 'date_dim.parquet' WHERE ss_sold_date_sk = d_date_sk AND i_item_sk = ss_item_sk " ++
        "AND d_year = 2000 GROUP BY d_qoy, i_category ORDER BY paid DESC, d_qoy, i_category");
    _ = try expectText(
        \\{"s_store_id":"store-A","n":438}
        \\{"s_store_id":"store-D","n":374}
        \\{"s_store_id":"store-G","n":375}
        \\{"s_store_id":"store-C","n":373}
        \\{"s_store_id":"store-F","n":371}
        \\{"s_store_id":"store-B","n":371}
        \\{"s_store_id":null,"n":368}
        \\
    , "SELECT s_store_id, count(*) AS n FROM 'store.parquet', 'date_dim.parquet', 'store_sales.parquet' WHERE " ++
        "d_moy = s_store_sk AND ss_sold_date_sk = d_date_sk GROUP BY s_store_id");
    _ = try expectText(
        \\{"d_moy":1,"paid":108392.56}
        \\
    , "SELECT d_moy, sum(ss_net_paid) AS paid FROM 'date_dim.parquet', 'store_sales.parquet' WHERE " ++
        "ss_sold_date_sk = d_date_sk GROUP BY d_moy HAVING sum(ss_quantity) > 20000 ORDER BY paid DESC");
    // A file without an alias goes by its own name, so `date_dim.d_moy` names a column of 'date_dim.parquet'.
    _ = try expectText(
        \\{"d_moy":1,"n":148,"paid":35398.75}
        \\{"d_moy":2,"n":125,"paid":33649.99}
        \\{"d_moy":3,"n":124,"paid":31086.39}
        \\{"d_moy":4,"n":125,"paid":28564.07}
        \\{"d_moy":5,"n":119,"paid":31780.83}
        \\{"d_moy":6,"n":122,"paid":28862.57}
        \\{"d_moy":7,"n":125,"paid":31643.14}
        \\{"d_moy":8,"n":124,"paid":31984.93}
        \\{"d_moy":9,"n":125,"paid":28057.22}
        \\{"d_moy":10,"n":125,"paid":33777.45}
        \\{"d_moy":11,"n":125,"paid":31471.30}
        \\{"d_moy":12,"n":124,"paid":28718.48}
        \\
    , "SELECT date_dim.d_moy, count(*) AS n, sum(ss_net_paid) AS paid FROM 'store_sales.parquet', " ++
        "'date_dim.parquet' WHERE store_sales.ss_sold_date_sk = d_date_sk AND d_year = 2000 GROUP BY " ++
        "date_dim.d_moy ORDER BY d_moy");
    // `f` and `date_dim` both have d_date_sk and d_year. Unqualified, either name is the CLI's error wherever it is
    // written ("a column name is in both tables of the join; qualify it"); qualified, both are read.
    try expectRaised(error.AmbiguousJoinColumn, "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, " ++
        "ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT dd.d_moy, count(*) AS n FROM f, " ++
        "'date_dim.parquet' dd WHERE f.d_date_sk = dd.d_date_sk AND d_year = 2000 GROUP BY dd.d_moy");
    try expectRaised(error.AmbiguousJoinColumn, "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, " ++
        "ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT d_year, count(*) AS n FROM f, " ++
        "'date_dim.parquet' dd WHERE f.d_date_sk = dd.d_date_sk GROUP BY d_year");
    try expectRaised(error.AmbiguousJoinColumn, "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, " ++
        "ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT dd.d_moy, sum(d_year) AS n FROM f, " ++
        "'date_dim.parquet' dd WHERE f.d_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectRaised(error.AmbiguousJoinColumn, "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, " ++
        "ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT dd.d_moy, count(*) AS n FROM f JOIN " ++
        "'date_dim.parquet' dd ON d_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectRaised(error.AmbiguousJoinColumn, "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, " ++
        "ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT dd.d_moy, count(*) AS n FROM f, " ++
        "'date_dim.parquet' dd WHERE f.d_date_sk = dd.d_date_sk GROUP BY dd.d_moy ORDER BY d_year");
    _ = try expectText(
        \\{"d_year":1999,"n":1501,"paid":375198.65}
        \\{"d_year":2000,"n":1511,"paid":374995.12}
        \\{"d_year":2001,"n":1509,"paid":377361.11}
        \\{"d_year":2002,"n":4,"paid":700.76}
        \\
    , "WITH f AS (SELECT ss_sold_date_sk AS d_date_sk, ss_net_paid AS d_year FROM 'store_sales.parquet') SELECT" ++
        " dd.d_year, count(*) AS n, sum(f.d_year) AS paid FROM f, 'date_dim.parquet' dd WHERE f.d_date_sk = " ++
        "dd.d_date_sk GROUP BY dd.d_year ORDER BY dd.d_year");
    // One file twice without aliases is two tables of one name; the CLI raises the same error for it. Declined.
    try expectDeclined(.relation, "SELECT d_moy, count(*) AS n FROM 'date_dim.parquet', 'date_dim.parquet' " ++
        "WHERE d_date_sk = d_year GROUP BY d_moy");
}

test "rebuild query: TPC-H's Q3 and Q10 as they are written, and Q5's joins without its cycle" {
    // Comma joins, unqualified names, keys in the WHERE, and lineitem, the largest table, never first. Q3's star and
    // its chain, Q5 without its cycle edge (five joins, a chain and a star mixed), Q10's chain three deep with five
    // of its group keys, each first without its dates. The frozen CLI's rows.
    _ = try expectText(
        \\{"l_orderkey":1488,"revenue":204729.4443,"o_shippriority":0}
        \\{"l_orderkey":14,"revenue":202758.5777,"o_shippriority":0}
        \\{"l_orderkey":1334,"revenue":202398.2627,"o_shippriority":0}
        \\{"l_orderkey":1418,"revenue":201577.2318,"o_shippriority":0}
        \\{"l_orderkey":1376,"revenue":201297.5850,"o_shippriority":0}
        \\{"l_orderkey":1460,"revenue":200463.4453,"o_shippriority":0}
        \\{"l_orderkey":1180,"revenue":200067.0811,"o_shippriority":0}
        \\{"l_orderkey":1446,"revenue":199722.2405,"o_shippriority":0}
        \\{"l_orderkey":1264,"revenue":199270.0830,"o_shippriority":0}
        \\{"l_orderkey":1222,"revenue":198978.4198,"o_shippriority":0}
        \\
    , "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_shippriority FROM " ++
        "'orders.parquet' orders, 'lineitem.parquet' lineitem WHERE l_orderkey = o_orderkey AND o_shippriority = " ++
        "0 GROUP BY l_orderkey, o_shippriority ORDER BY revenue DESC, l_orderkey LIMIT 10");
    _ = try expectText(
        \\{"l_orderkey":1495,"revenue":202730.8062,"o_shippriority":1}
        \\{"l_orderkey":1460,"revenue":200463.4453,"o_shippriority":0}
        \\{"l_orderkey":1180,"revenue":200067.0811,"o_shippriority":0}
        \\{"l_orderkey":1425,"revenue":199588.4253,"o_shippriority":1}
        \\{"l_orderkey":1145,"revenue":197818.8372,"o_shippriority":1}
        \\{"l_orderkey":1390,"revenue":197331.9884,"o_shippriority":0}
        \\{"l_orderkey":1110,"revenue":196962.9342,"o_shippriority":0}
        \\{"l_orderkey":1355,"revenue":196467.8924,"o_shippriority":1}
        \\{"l_orderkey":1075,"revenue":194725.6143,"o_shippriority":1}
        \\{"l_orderkey":795,"revenue":194239.1271,"o_shippriority":1}
        \\
    , "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_shippriority FROM " ++
        "'customer.parquet' customer, 'orders.parquet' orders, 'lineitem.parquet' lineitem WHERE c_mktsegment = " ++
        "'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey GROUP BY l_orderkey, o_shippriority " ++
        "ORDER BY revenue DESC, l_orderkey LIMIT 10");
    _ = try expectText(
        \\{"n_name":"N-7","revenue":10241334.4800}
        \\{"n_name":"N-12","revenue":9805640.3175}
        \\{"n_name":"N-17","revenue":9432327.0496}
        \\{"n_name":"N-2","revenue":9403663.9194}
        \\
    , "SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue FROM 'customer.parquet' customer, " ++
        "'orders.parquet' orders, 'lineitem.parquet' lineitem, 'supplier.parquet' supplier, 'nation.parquet' " ++
        "nation, 'region.parquet' region WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = " ++
        "s_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA' GROUP BY " ++
        "n_name ORDER BY revenue DESC");
    _ = try expectText(
        \\{"c_custkey":42,"c_name":"C#42","revenue":576183.9801,"c_acctbal":2325.98,"n_name":"N-12","c_address":"a41"}
        \\{"c_custkey":65,"c_name":"C#65","revenue":575034.1292,"c_acctbal":4147.35,"n_name":"N-15","c_address":"a75"}
        \\{"c_custkey":88,"c_name":"C#88","revenue":571544.2804,"c_acctbal":5968.72,"n_name":"N-18","c_address":"a12"}
        \\{"c_custkey":112,"c_name":"C#112","revenue":566418.1011,"c_acctbal":7869.28,"n_name":"N-7","c_address":"a77"}
        \\{"c_custkey":89,"c_name":"C#89","revenue":564646.3282,"c_acctbal":6047.91,"n_name":"N-4","c_address":"a43"}
        \\{"c_custkey":66,"c_name":"C#66","revenue":564594.0700,"c_acctbal":4226.54,"n_name":"N-1","c_address":"a9"}
        \\{"c_custkey":113,"c_name":"C#113","revenue":561230.6513,"c_acctbal":7948.47,"n_name":"N-18","c_address":"a11"}
        \\{"c_custkey":67,"c_name":"C#67","revenue":560518.6063,"c_acctbal":4305.73,"n_name":"N-12","c_address":"a40"}
        \\{"c_custkey":90,"c_name":"C#90","revenue":556544.6283,"c_acctbal":6127.10,"n_name":"N-15","c_address":"a74"}
        \\{"c_custkey":19,"c_name":"C#19","revenue":554249.2820,"c_acctbal":504.61,"n_name":"N-9","c_address":"a7"}
        \\{"c_custkey":137,"c_name":"C#137","revenue":553694.0143,"c_acctbal":9849.03,"n_name":"N-7","c_address":"a76"}
        \\{"c_custkey":91,"c_name":"C#91","revenue":552791.7728,"c_acctbal":6206.29,"n_name":"N-1","c_address":"a8"}
        \\{"c_custkey":114,"c_name":"C#114","revenue":549392.0470,"c_acctbal":8027.66,"n_name":"N-4","c_address":"a42"}
        \\{"c_custkey":138,"c_name":"C#138","revenue":544193.7693,"c_acctbal":9928.22,"n_name":"N-18","c_address":"a10"}
        \\{"c_custkey":115,"c_name":"C#115","revenue":542331.8734,"c_acctbal":8106.85,"n_name":"N-15","c_address":"a73"}
        \\{"c_custkey":2,"c_name":"C#2","revenue":540385.0244,"c_acctbal":-841.62,"n_name":"N-22","c_address":"a62"}
        \\{"c_custkey":139,"c_name":"C#139","revenue":539042.3687,"c_acctbal":-992.59,"n_name":"N-4","c_address":"a41"}
        \\{"c_custkey":39,"c_name":"C#39","revenue":537697.6026,"c_acctbal":2088.41,"n_name":"N-4","c_address":"a45"}
        \\{"c_custkey":43,"c_name":"C#43","revenue":535046.6247,"c_acctbal":2405.17,"n_name":"N-23","c_address":"a72"}
        \\{"c_custkey":116,"c_name":"C#116","revenue":534266.2227,"c_acctbal":8186.04,"n_name":"N-1","c_address":"a7"}
        \\
    , "SELECT c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, " ++
        "c_address FROM 'customer.parquet' customer, 'orders.parquet' orders, 'lineitem.parquet' lineitem, " ++
        "'nation.parquet' nation WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_returnflag = 'R' " ++
        "AND c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, n_name, c_address ORDER BY revenue " ++
        "DESC LIMIT 20");
    // Q5 as written has c_nationkey = s_nationkey as well, which closes a cycle: the table joined last has a key
    // of two columns, one from each of two tables joined before it. The frozen CLI's rows.
    _ = try expectText(
        \\{"n_name":"N-7","revenue":441148.0400}
        \\{"n_name":"N-12","revenue":437511.2330}
        \\{"n_name":"N-2","revenue":426818.7849}
        \\{"n_name":"N-17","revenue":353720.2851}
        \\
    , "SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue FROM" ++
        " 'customer.parquet' customer, 'orders.parquet' orders, 'lineitem.parquet' lineitem, 'supplier.parquet' " ++
        "supplier, 'nation.parquet' nation, 'region.parquet' region WHERE c_custkey = o_custkey AND l_orderkey = " ++
        "o_orderkey AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND " ++
        "n_regionkey = r_regionkey AND r_name = 'ASIA' GROUP BY n_name ORDER BY revenue DESC");
    // Q3 and Q10 as written, DATE filters and Q3's DATE group key included (JSON lines print a DATE as its day
    // number). The frozen CLI's rows, the same at one, two and sixteen workers.
    _ = try expectText(
        \\{"l_orderkey":1355,"revenue":196467.8924,"o_orderdate":8850,"o_shippriority":1}
        \\{"l_orderkey":1320,"revenue":194222.3795,"o_orderdate":8395,"o_shippriority":0}
        \\{"l_orderkey":1495,"revenue":190901.2066,"o_orderdate":8270,"o_shippriority":1}
        \\{"l_orderkey":410,"revenue":188411.1731,"o_orderdate":8565,"o_shippriority":0}
        \\{"l_orderkey":375,"revenue":186223.0112,"o_orderdate":8110,"o_shippriority":1}
        \\{"l_orderkey":445,"revenue":184921.0398,"o_orderdate":9020,"o_shippriority":1}
        \\{"l_orderkey":65,"revenue":182055.2576,"o_orderdate":8880,"o_shippriority":1}
        \\{"l_orderkey":205,"revenue":181005.3613,"o_orderdate":8300,"o_shippriority":1}
        \\{"l_orderkey":1135,"revenue":167704.0079,"o_orderdate":8390,"o_shippriority":1}
        \\{"l_orderkey":995,"revenue":166134.0445,"o_orderdate":8970,"o_shippriority":1}
        \\
    , "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority FROM " ++
        "'customer.parquet' customer, 'orders.parquet' orders, 'lineitem.parquet' lineitem WHERE c_mktsegment = " ++
        "'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < CAST('1995-03-15' AS " ++
        "date) AND l_shipdate > CAST('1995-03-15' AS date) GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER" ++
        " BY revenue DESC, o_orderdate LIMIT 10");
    _ = try expectText(
        "{\"c_custkey\":23,\"c_name\":\"C#23\",\"revenue\":90234.9710,\"c_acctbal\":821.37,\"n_name\":\"N-3\"," ++
            "\"c_address\":\"a34\",\"c_phone\":\"10-123\",\"c_comment\":\"c23\"}\n" ++
            "{\"c_custkey\":6,\"c_name\":\"C#6\",\"revenue\":88930.0992,\"c_acctbal\":-524.86,\"n_name\":\"N-16\"," ++
            "\"c_address\":\"a89\",\"c_phone\":\"10-106\",\"c_comment\":\"c6\"}\n" ++
            "{\"c_custkey\":58,\"c_name\":\"C#58\",\"revenue\":85469.3760,\"c_acctbal\":3593.02,\"n_name\":\"N-13\"," ++
            "\"c_address\":\"a52\",\"c_phone\":\"10-158\",\"c_comment\":\"c58\"}\n" ++
            "{\"c_custkey\":41,\"c_name\":\"C#41\",\"revenue\":83958.0406,\"c_acctbal\":2246.79,\"n_name\":\"N-1\"," ++
            "\"c_address\":\"a10\",\"c_phone\":\"10-141\",\"c_comment\":\"c41\"}\n" ++
            "{\"c_custkey\":92,\"c_name\":\"C#92\",\"revenue\":83556.1514,\"c_acctbal\":6285.48,\"n_name\":\"N-12\"," ++
            "\"c_address\":\"a39\",\"c_phone\":\"10-192\",\"c_comment\":\"c92\"}\n" ++
            "{\"c_custkey\":97,\"c_name\":\"C#97\",\"revenue\":83425.6172,\"c_acctbal\":6681.43,\"n_name\":\"N-17\"," ++
            "\"c_address\":\"a0\",\"c_phone\":\"10-197\",\"c_comment\":\"c97\"}\n" ++
            "{\"c_custkey\":11,\"c_name\":\"C#11\",\"revenue\":81688.8527,\"c_acctbal\":-128.91,\"n_name\":\"N-21\"," ++
            "\"c_address\":\"a50\",\"c_phone\":\"10-111\",\"c_comment\":\"c11\"}\n" ++
            "{\"c_custkey\":93,\"c_name\":\"C#93\",\"revenue\":80425.2190,\"c_acctbal\":6364.67,\"n_name\":\"N-23\"," ++
            "\"c_address\":\"a70\",\"c_phone\":\"10-193\",\"c_comment\":\"c93\"}\n" ++
            "{\"c_custkey\":76,\"c_name\":\"C#76\",\"revenue\":78707.4200,\"c_acctbal\":5018.44,\"n_name\":\"N-11\"," ++
            "\"c_address\":\"a28\",\"c_phone\":\"10-176\",\"c_comment\":\"c76\"}\n" ++
            "{\"c_custkey\":46,\"c_name\":\"C#46\",\"revenue\":77007.6456,\"c_acctbal\":2642.74,\"n_name\":\"N-6\"," ++
            "\"c_address\":\"a68\",\"c_phone\":\"10-146\",\"c_comment\":\"c46\"}\n" ++
            "{\"c_custkey\":144,\"c_name\":\"C#144\",\"revenue\":76923.0986,\"c_acctbal\":-596.64," ++
            "\"n_name\":\"N-9\",\"c_address\":\"a2\",\"c_phone\":\"10-244\",\"c_comment\":\"c144\"}\n" ++
            "{\"c_custkey\":80,\"c_name\":\"C#80\",\"revenue\":75785.0100,\"c_acctbal\":5335.20,\"n_name\":\"N-5\"," ++
            "\"c_address\":\"a55\",\"c_phone\":\"10-180\",\"c_comment\":\"c80\"}\n" ++
            "{\"c_custkey\":128,\"c_name\":\"C#128\",\"revenue\":75102.5000,\"c_acctbal\":9136.32," ++
            "\"n_name\":\"N-8\",\"c_address\":\"a88\",\"c_phone\":\"10-228\",\"c_comment\":\"c128\"}\n" ++
            "{\"c_custkey\":127,\"c_name\":\"C#127\",\"revenue\":72293.6920,\"c_acctbal\":9057.13," ++
            "\"n_name\":\"N-22\",\"c_address\":\"a57\",\"c_phone\":\"10-227\",\"c_comment\":\"c127\"}\n" ++
            "{\"c_custkey\":81,\"c_name\":\"C#81\",\"revenue\":72047.8765,\"c_acctbal\":5414.39,\"n_name\":\"N-16\"," ++
            "\"c_address\":\"a86\",\"c_phone\":\"10-181\",\"c_comment\":\"c81\"}\n" ++
            "{\"c_custkey\":64,\"c_name\":\"C#64\",\"revenue\":70306.3178,\"c_acctbal\":4068.16,\"n_name\":\"N-4\"," ++
            "\"c_address\":\"a44\",\"c_phone\":\"10-164\",\"c_comment\":\"c64\"}\n" ++
            "{\"c_custkey\":132,\"c_name\":\"C#132\",\"revenue\":68971.7112,\"c_acctbal\":9453.08," ++
            "\"n_name\":\"N-2\",\"c_address\":\"a18\",\"c_phone\":\"10-232\",\"c_comment\":\"c132\"}\n" ++
            "{\"c_custkey\":116,\"c_name\":\"C#116\",\"revenue\":66809.5454,\"c_acctbal\":8186.04," ++
            "\"n_name\":\"N-1\",\"c_address\":\"a7\",\"c_phone\":\"10-216\",\"c_comment\":\"c116\"}\n" ++
            "{\"c_custkey\":19,\"c_name\":\"C#19\",\"revenue\":65516.4424,\"c_acctbal\":504.61,\"n_name\":\"N-9\"," ++
            "\"c_address\":\"a7\",\"c_phone\":\"10-119\",\"c_comment\":\"c19\"}\n" ++
            "{\"c_custkey\":111,\"c_name\":\"C#111\",\"revenue\":65286.4667,\"c_acctbal\":7790.09," ++
            "\"n_name\":\"N-21\",\"c_address\":\"a46\",\"c_phone\":\"10-211\",\"c_comment\":\"c111\"}\n",
        "SELECT c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, " ++
            "c_address, c_phone, c_comment FROM 'customer.parquet' customer, 'orders.parquet' orders, " ++
            "'lineitem.parquet' lineitem, 'nation.parquet' nation WHERE c_custkey = o_custkey AND l_orderkey = " ++
            "o_orderkey AND o_orderdate >= CAST('1993-10-01' AS date) AND o_orderdate < CAST('1994-01-01' AS date) " ++
            "AND l_returnflag = 'R' AND c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, c_phone, " ++
            "n_name, c_address, c_comment ORDER BY revenue DESC LIMIT 20",
    );
}

test "rebuild query: which equalities between two tables are join keys is shipping's rule" {
    const on = "SELECT count(*) AS n" ++ types_on;
    const three = "SELECT count(*) AS n FROM 'store_sales.parquet' s, 'date_dim.parquet' dd, 'store.parquet' st " ++
        "WHERE ss_sold_date_sk = d_date_sk AND ss_store_sk = s_store_sk AND ";
    // An equality of two columns whose types do not pair as a key (DOUBLE, or DOUBLE with BIGINT) is no key. Between
    // tables another equality joins, it is a condition on the joined rows, as shipping runs it: in WHERE or in ON,
    // and even written before the key. The frozen CLI's rows.
    _ = try expectText("{\"n\":16}\n", on ++ "a.k = b.k WHERE a.d = b.d");
    _ = try expectText("{\"n\":16}\n", on ++ "a.k = b.k AND a.d = b.d");
    _ = try expectText("{\"n\":0}\n", on ++ "a.k = b.k WHERE a.d = b.id");
    _ = try expectText("{\"n\":16}\n", on ++ "a.d = b.d WHERE a.k = b.k");
    // The same holds for an expression: joined tables keep it as a condition.
    _ = try expectText("{\"n\":0}\n", on ++ "a.k = b.k WHERE a.id + 1 = b.id");
    // Alone, the same equality is the join's only key, and the CLI's error: "the join's key d is not an integer,
    // DATE, TIME or TIMESTAMP column".
    try expectRaised(error.JoinKeyType, on ++ "a.d = b.d");
    // A second equality whose types do pair is a second key column, in WHERE or in ON, whatever its type (BIGINT,
    // DATE, text). The frozen CLI's rows.
    _ = try expectText("{\"n\":20}\n", on ++ "a.k = b.k WHERE a.id = b.id");
    _ = try expectText("{\"n\":20}\n", on ++ "a.k = b.k AND a.id = b.id");
    _ = try expectText("{\"n\":13}\n", on ++ "a.k = b.k WHERE a.dt = b.dt");
    _ = try expectText("{\"n\":13}\n", on ++ "a.k = b.k WHERE a.tx = b.tx");
    // An equality that closes a cycle over three tables: a third key when its types pair, a condition on the joined
    // rows when it is an expression (the frozen CLI's rows). When its types do not pair the CLI's error is "type
    // mismatch in expression `VARCHAR = BIGINT`", not a join key's: declined, as any predicate that does not bind.
    _ = try expectText("{\"n\":295}\n", three ++ "d_moy = s_store_sk");
    _ = try expectText("{\"n\":249}\n", three ++ "d_moy + 1 = s_store_sk");
    try expectDeclined(.predicate, three ++ "s_store_id = d_moy");
}

// Expectations below come verbatim from frozen db97b030 CLI runs recorded in
// ~/code/zpq-out/070-rb-distinct/cli-expectations.txt.
test "rebuild query: SELECT DISTINCT over one and several columns matches the frozen CLI across workers" {
    // distinct_single_ordered
    _ = try expectText(
        \\{"d_moy":1}
        \\{"d_moy":2}
        \\{"d_moy":3}
        \\{"d_moy":4}
        \\{"d_moy":5}
        \\{"d_moy":6}
        \\{"d_moy":7}
        \\{"d_moy":8}
        \\{"d_moy":9}
        \\{"d_moy":10}
        \\{"d_moy":11}
        \\{"d_moy":12}
        \\
    , "SELECT DISTINCT dd.d_moy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY dd.d_moy");
    // distinct_single_unordered_nulls
    _ = try expectText(
        \\{"s_store_id":null}
        \\{"s_store_id":"store-D"}
        \\{"s_store_id":"store-C"}
        \\{"s_store_id":"store-G"}
        \\{"s_store_id":"store-B"}
        \\{"s_store_id":"store-F"}
        \\{"s_store_id":"store-A"}
        \\
    , "SELECT DISTINCT st.s_store_id FROM 'store_sales.parquet' s JOIN 'store.parquet' st " ++
        "ON s.ss_store_sk = st.s_store_sk");
    // distinct_multi_col
    _ = try expectText(
        \\{"d_year":1999,"d_qoy":1}
        \\{"d_year":1999,"d_qoy":2}
        \\{"d_year":1999,"d_qoy":3}
        \\{"d_year":1999,"d_qoy":4}
        \\{"d_year":2000,"d_qoy":1}
        \\{"d_year":2000,"d_qoy":2}
        \\{"d_year":2000,"d_qoy":3}
        \\{"d_year":2000,"d_qoy":4}
        \\{"d_year":2001,"d_qoy":1}
        \\{"d_year":2001,"d_qoy":2}
        \\{"d_year":2001,"d_qoy":3}
        \\{"d_year":2001,"d_qoy":4}
        \\{"d_year":2002,"d_qoy":1}
        \\
    , "SELECT DISTINCT dd.d_year, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY dd.d_year, dd.d_qoy");
    // distinct_multi_table_nulls
    _ = try expectText(
        \\{"s_store_id":null,"d_qoy":3}
        \\{"s_store_id":null,"d_qoy":4}
        \\{"s_store_id":"store-A","d_qoy":1}
        \\{"s_store_id":"store-A","d_qoy":2}
        \\{"s_store_id":"store-A","d_qoy":3}
        \\
    , "SELECT DISTINCT st.s_store_id, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk JOIN 'store.parquet' st ON s.ss_store_sk = st.s_store_sk " ++
        "WHERE dd.d_year = 2000 ORDER BY st.s_store_id NULLS FIRST, dd.d_qoy LIMIT 5 OFFSET 2");
    // distinct_cte_const
    _ = try expectText(
        \\{"ch":"store","d_qoy":3}
        \\{"ch":"store","d_qoy":4}
        \\{"ch":"web","d_qoy":1}
        \\{"ch":"web","d_qoy":2}
        \\
    , "WITH s AS (SELECT 'store' AS ch, ss_sold_date_sk AS d, CAST(ss_ext_sales_price AS DECIMAL(12,4)) AS v " ++
        "FROM 'store_sales.parquet' WHERE ss_quantity > 90 UNION ALL SELECT 'web', ws_sold_date_sk, " ++
        "CAST(ws_ext_sales_price AS DECIMAL(12,4)) FROM 'web_sales.parquet' WHERE ws_quantity > 90) " ++
        "SELECT DISTINCT s.ch, dd.d_qoy FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk " ++
        "WHERE dd.d_year = 2000 ORDER BY s.ch, dd.d_qoy LIMIT 4 OFFSET 2");
    // distinct_empty
    _ = try expectText("", "SELECT DISTINCT dd.d_moy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 1776 ORDER BY dd.d_moy");
}

test "rebuild query: SELECT DISTINCT ORDER BY, aliases, duplicates, and LIMIT OFFSET match the frozen CLI" {
    // distinct_order_bare_alias
    _ = try expectText(
        \\{"sid":"store-B"}
        \\{"sid":"store-C"}
        \\{"sid":"store-D"}
        \\
    , "SELECT DISTINCT st.s_store_id AS sid FROM 'store_sales.parquet' s JOIN 'store.parquet' st " ++
        "ON s.ss_store_sk = st.s_store_sk ORDER BY sid LIMIT 3 OFFSET 1");
    // distinct_order_pos
    _ = try expectText(
        \\{"d_year":1999,"d_qoy":3}
        \\{"d_year":1999,"d_qoy":4}
        \\{"d_year":2000,"d_qoy":1}
        \\
    , "SELECT DISTINCT dd.d_year, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY 1, 2 LIMIT 3 OFFSET 2");
    // distinct_order_desc_nulls_first
    _ = try expectText(
        \\{"s_store_id":"store-G"}
        \\{"s_store_id":"store-F"}
        \\{"s_store_id":"store-D"}
        \\
    , "SELECT DISTINCT st.s_store_id FROM 'store_sales.parquet' s JOIN 'store.parquet' st " ++
        "ON s.ss_store_sk = st.s_store_sk ORDER BY 1 DESC NULLS FIRST LIMIT 3 OFFSET 1");
    // distinct_alias_shadow_bare
    _ = try expectText(
        \\{"bucket":0}
        \\{"bucket":1}
        \\{"bucket":2}
        \\{"bucket":4}
        \\
    , "SELECT DISTINCT b.idx AS bucket FROM 'big' s JOIN 'build' b ON s.k = b.k ORDER BY bucket");
    // distinct_alias_both_tables
    _ = try expectText(
        \\{"idx":20}
        \\{"idx":30}
        \\{"idx":null}
        \\
    , "SELECT DISTINCT b.bucket AS idx FROM 'big' s JOIN 'build' b ON s.k = b.k ORDER BY idx");
    // distinct_exact_offset_last
    _ = try expectText("{\"d_qoy\":4}\n", "SELECT DISTINCT dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY dd.d_qoy LIMIT 2 OFFSET 3");
    // distinct_exact_offset_end, distinct_offset_past_end, distinct_limit_0_offset_5
    _ = try expectText("", "SELECT DISTINCT dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY dd.d_qoy LIMIT 2 OFFSET 4");
    _ = try expectText("", "SELECT DISTINCT dd.d_year, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY dd.d_year, dd.d_qoy LIMIT 3 OFFSET 99");
    _ = try expectText("", "SELECT DISTINCT dd.d_moy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY dd.d_moy LIMIT 0 OFFSET 5");
    // distinct_dup_aliased_mixed_case, distinct_dup_aliased_quoted
    const dup_want =
        \\{"a":1,"b":1}
        \\{"a":2,"b":2}
        \\{"a":3,"b":3}
        \\{"a":4,"b":4}
        \\
    ;
    _ = try expectText(dup_want, "SELECT DISTINCT dd.d_qoy AS a, DD.d_qoy AS b FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY a");
    _ = try expectText(dup_want, "SELECT DISTINCT dd.d_qoy AS a, \"dd\".\"d_qoy\" AS b FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY a");
    // distinct_dup_one_aliased
    _ = try expectText(
        \\{"d_qoy":1,"q2":1}
        \\{"d_qoy":2,"q2":2}
        \\{"d_qoy":3,"q2":3}
        \\{"d_qoy":4,"q2":4}
        \\
    , "SELECT DISTINCT dd.d_qoy, dd.d_qoy AS q2 FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY dd.d_qoy");
}

test "rebuild query: grouped OFFSET matches the frozen CLI across workers" {
    // grouped_offset
    _ = try expectText(
        \\{"d_moy":3,"n":124}
        \\{"d_moy":4,"n":125}
        \\{"d_moy":5,"n":119}
        \\
    , "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 3 OFFSET 2");
    // grouped_offset_0
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":2,"n":125}
        \\{"d_moy":3,"n":124}
        \\
    , "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 3 OFFSET 0");
    // grouped_offset_past_end
    _ = try expectText("", "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 3 OFFSET 99");
    // grouped_having_offset
    _ = try expectText(
        \\{"d_moy":3,"n":124}
        \\{"d_moy":4,"n":125}
        \\{"d_moy":5,"n":119}
        \\
    , "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy " ++
        "HAVING count(*) > 100 ORDER BY dd.d_moy LIMIT 3 OFFSET 2");
    // grouped_post_agg_offset
    _ = try expectText(
        \\{"d_moy":3,"mean":250.6966935483871}
        \\{"d_moy":4,"mean":228.51256}
        \\{"d_moy":5,"mean":267.06579831932777}
        \\
    , "SELECT dd.d_moy, sum(s.ss_net_paid) / count(*) AS mean FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 3 OFFSET 2");
    // grouped_unordered_offset
    _ = try expectText(
        \\{"s_store_id":"store-D","n":550}
        \\{"s_store_id":"store-C","n":550}
        \\
    , "SELECT st.s_store_id, count(*) AS n FROM 'store_sales.parquet' s JOIN 'store.parquet' st " ++
        "ON s.ss_store_sk = st.s_store_sk GROUP BY st.s_store_id LIMIT 2 OFFSET 1");
}

test "rebuild query: refused DISTINCT shapes and scalar aggregate OFFSET decline by name" {
    const from = " FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    // frozen CLI: DistinctNotSupported
    try expectDeclined(.clause, "SELECT DISTINCT *" ++ from);
    try expectDeclined(.clause, "SELECT DISTINCT dd.*" ++ from);
    try expectDeclined(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "GROUP BY dd.d_moy");
    try expectDeclined(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "HAVING count(*) > 0");
    try expectDeclined(.clause, "SELECT DISTINCT count(*) AS n" ++ from);
    try expectDeclined(.clause, "SELECT DISTINCT sum(s.ss_net_paid) + 1 AS x" ++ from);
    try expectDeclined(.clause, "SELECT DISTINCT EXISTS (SELECT 1 FROM 'store.parquet') AS e" ++ from);
    try expectDeclined(.clause, "SELECT DISTINCT dd.d_moy IN (SELECT s_store_sk FROM 'store.parquet') AS b" ++ from);
    try expectDeclined(.not_one_select, "SELECT DISTINCT ON (dd.d_moy) dd.d_moy" ++ from);
    // frozen CLI: WindowNotSupported
    try expectDeclined(.clause, "SELECT DISTINCT row_number() OVER () AS rn" ++ from);
    // frozen CLI answers uncorrelated scalar subqueries; rebuild declines by name.
    try expectDeclined(.clause, "SELECT DISTINCT (SELECT max(d_year) FROM 'date_dim.parquet') AS m" ++ from);
    // frozen CLI: DuplicateOutputColumn
    try expectDeclined(.select_item, "SELECT DISTINCT dd.d_qoy, dd.d_qoy" ++ from ++ "WHERE dd.d_year = 2000 ORDER BY dd.d_qoy");
    // frozen CLI: ColumnMustBeGrouped
    try expectDeclined(.group_by, "SELECT DISTINCT dd.d_moy" ++ from ++ "ORDER BY dd.d_year");
    // distinct_alias_shadow_qual — frozen CLI: ColumnMustBeGrouped
    try expectDeclined(.group_by, "SELECT DISTINCT b.idx AS bucket FROM 'big' s JOIN 'build' b ON s.k = b.k ORDER BY b.bucket");
    // distinct_order_ambig_bare — frozen CLI: a column name is in both tables of the join; qualify it
    var why: ?Decline = null;
    try testing.expectError(error.AmbiguousJoinColumn, planText("SELECT DISTINCT s.k, b.bucket FROM 'big' s JOIN 'build' b ON s.k = b.k ORDER BY k", 64 << 20, null, &why));
    try testing.expectEqual(@as(?Decline, null), why);
    // frozen CLI: LimitNotSupported
    try expectDeclined(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "ORDER BY dd.d_moy LIMIT 1 OFFSET -1");
    // Scalar aggregate OFFSET stays declined (frozen CLI returns empty / {"n":4525}).
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ from ++ "LIMIT 1 OFFSET 1");
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ from ++ "LIMIT 1 OFFSET 0");
}

test "rebuild query: DISTINCT with ORDER BY LIMIT OFFSET respects the memory ledger" {
    const sql = "SELECT DISTINCT dd.d_year, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY dd.d_year, dd.d_qoy LIMIT 3 OFFSET 2";
    const want =
        \\{"d_year":1999,"d_qoy":3}
        \\{"d_year":1999,"d_qoy":4}
        \\{"d_year":2000,"d_qoy":1}
        \\
    ;
    var why: ?Decline = null;
    for ([_]usize{ 1, 16 }) |threads| {
        var answered: usize = 0;
        var refused: usize = 0;
        const step: usize = if (threads == 1) sweep_step else 4 * sweep_step;
        for (0..402) |i| {
            if (planTextWith(sql, i * step, null, &why, .{ .threads = threads })) |text| {
                defer testing.allocator.free(text);
                try testing.expectEqualStrings(want, text);
                answered += 1;
            } else |err| {
                errdefer std.debug.print("threads {d} limit {d}: {s}, {any}\n", .{ threads, i * step, @errorName(err), why });
                try testing.expectEqual(error.ExceededMemoryBudget, err);
                refused += 1;
            }
            try testing.expectEqual(@as(?Decline, null), why);
        }
        errdefer std.debug.print("threads {d} answered {d} refused {d}\n", .{ threads, answered, refused });
        try testing.expect(answered > 2 and refused > 2);
    }
}

test "rebuild query: unqualified DISTINCT, comma-join OFFSET, and DATE DISTINCT match the frozen CLI" {
    // distinct_unqualified_b1
    _ = try expectText(
        \\{"bucket":20}
        \\{"bucket":30}
        \\{"bucket":null}
        \\
    , "SELECT DISTINCT bucket FROM 'big' s JOIN 'build' b ON s.k = b.k ORDER BY bucket");
    // distinct_unqual_qual_dedup_b1
    _ = try expectText(
        \\{"d_moy":1,"m2":1}
        \\{"d_moy":2,"m2":2}
        \\{"d_moy":3,"m2":3}
        \\
    , "SELECT DISTINCT d_moy, dd.d_moy AS m2 FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON ss_sold_date_sk = d_date_sk WHERE d_year = 2000 AND d_moy < 4 ORDER BY d_moy");
    // comma_join_grouped_offset_b1
    _ = try expectText(
        \\{"d_moy":3,"n":124}
        \\{"d_moy":4,"n":125}
        \\{"d_moy":5,"n":119}
        \\
    , "SELECT d_moy, count(*) AS n FROM 'store_sales.parquet' s, 'date_dim.parquet' dd " ++
        "WHERE ss_sold_date_sk = d_date_sk AND d_year = 2000 GROUP BY d_moy ORDER BY d_moy LIMIT 3 OFFSET 2");
    // distinct_date_comma_offset_d2_b1
    _ = try expectText(
        \\{"o_orderdate":8045}
        \\{"o_orderdate":8050}
        \\{"o_orderdate":8055}
        \\
    , "SELECT DISTINCT o_orderdate FROM 'orders.parquet' o, 'customer.parquet' c " ++
        "WHERE o_custkey = c_custkey AND c_mktsegment = 'BUILDING' ORDER BY o_orderdate LIMIT 3 OFFSET 1");
}

// The expected outputs below are recorded from frozen db97b030 CLI in 070-rb-where/cli-expectations.txt.
test "rebuild query: single-relation WHERE predicate forms match the frozen CLI" {
    const ss_dd = " FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    const ss_it = " FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk ";

    // between_int
    _ = try expectText(
        \\{"d_moy":2,"n":125}
        \\{"d_moy":3,"n":124}
        \\{"d_moy":4,"n":125}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND dd.d_moy BETWEEN 2 AND 2 + 2 GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // not_between
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":12,"n":124}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND dd.d_moy NOT BETWEEN 2 AND 11 GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // between_date
    _ = try expectText("{\"n\":3}\n", "SELECT count(*) AS n" ++ types_join ++ " WHERE a.dt BETWEEN DATE '1969-12-20' AND DATE '1969-12-24'");
    // in_list
    _ = try expectText(
        \\{"i_category":"cat-1","n":1164}
        \\{"i_category":"cat-3","n":835}
        \\
    , "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category IN ('cat-1', 'cat-3') GROUP BY it.i_category ORDER BY it.i_category");
    // in_with_null
    _ = try expectText(
        \\{"i_category":"cat-1","n":1164}
        \\
    , "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category IN ('cat-1', NULL) GROUP BY it.i_category ORDER BY it.i_category");
    // not_in_null
    _ = try expectText("", "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category NOT IN ('cat-1', NULL) GROUP BY it.i_category ORDER BY it.i_category");
    // or_and_nested
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":7,"n":125}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND ((dd.d_moy = 1 AND dd.d_qoy = 1) OR (dd.d_moy = 7 AND dd.d_qoy = 3)) GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // not_or_same
    _ = try expectText(
        \\{"d_moy":2,"n":125}
        \\{"d_moy":3,"n":124}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND NOT (dd.d_moy = 1 OR dd.d_moy > 3) GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // not_and_same
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":3,"n":124}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND dd.d_moy <= 3 AND NOT (dd.d_moy = 2 AND dd.d_qoy = 1) GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // not_or_cross
    _ = try expectText("{\"n\":149}\n", "SELECT count(*) AS n" ++ ss_dd ++ "WHERE NOT (dd.d_year <> 2000 OR s.ss_quantity <= 90)");
    // like_ilike
    _ = try expectText(
        \\{"i_category":"cat-1","n":1164}
        \\{"i_category":"cat-3","n":835}
        \\
    , "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category LIKE 'cat-1%' OR it.i_category ILIKE 'CAT-3' GROUP BY it.i_category ORDER BY it.i_category");
    // not_ilike
    _ = try expectText(
        \\{"i_category":"cat-0","n":1001}
        \\{"i_category":"cat-2","n":1000}
        \\{"i_category":"cat-3","n":835}
        \\
    , "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category NOT ILIKE 'CAT-1' GROUP BY it.i_category ORDER BY it.i_category");
    // is_null
    _ = try expectText("{\"n\":167}\n", "SELECT count(*) AS n" ++ ss_it ++ "WHERE it.i_category IS NULL");
    // or_is_null
    _ = try expectText(
        \\{"i_category":null,"n":167}
        \\{"i_category":"cat-0","n":1001}
        \\
    , "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE it.i_category IS NULL OR it.i_category = 'cat-0' GROUP BY it.i_category ORDER BY it.i_category NULLS FIRST");
    // bool_bare, bool_not, bool_or_null
    _ = try expectText("{\"n\":20}\n", "SELECT count(*) AS n" ++ types_join ++ " WHERE a.b");
    _ = try expectText("{\"n\":20}\n", "SELECT count(*) AS n" ++ types_join ++ " WHERE NOT a.b");
    _ = try expectText("{\"n\":40}\n", "SELECT count(*) AS n" ++ types_join ++ " WHERE a.b = TRUE OR a.b IS NULL");
    // expr_compare, expr_like, expr_in, expr_null_check, expr_compare_case, on_clause_in_between
    _ = try expectText("{\"n\":231}\n", "SELECT count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND s.ss_net_paid > s.ss_ext_sales_price / 2 AND s.ss_quantity % 3 = 0");
    _ = try expectText("{\"i_category\":\"cat-2\",\"n\":1000}\n", "SELECT it.i_category, count(*) AS n" ++ ss_it ++ "WHERE upper(it.i_category) LIKE 'CAT-2%' GROUP BY it.i_category ORDER BY it.i_category");
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":3,"n":124}
        \\
    , "SELECT dd.d_moy, count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND (dd.d_moy + 1) IN (2, 4) GROUP BY dd.d_moy ORDER BY dd.d_moy");
    _ = try expectText("{\"n\":20}\n", "SELECT count(*) AS n" ++ types_join ++ " WHERE (a.de + 1) IS NULL");
    _ = try expectText("{\"n\":757}\n", "SELECT count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = 2000 AND (CASE WHEN s.ss_quantity > 50 THEN 1 ELSE 0 END) = 1");
    _ = try expectText(
        \\{"d_moy":1,"n":148}
        \\{"d_moy":2,"n":125}
        \\
    , "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk AND dd.d_year = 2000 AND dd.d_moy BETWEEN 1 AND 2 GROUP BY dd.d_moy ORDER BY dd.d_moy");
}

test "rebuild query: CASE/LIKE/IS NULL refs, zero-agg GROUP BY, CTE folding, and subquery refusals" {
    // walk_case_like_isnull
    _ = try expectText(
        \\{"d_moy":1,"c1":10138.90,"cnull":4,"c2":24}
        \\{"d_moy":2,"c1":8080.68,"cnull":4,"c2":25}
        \\{"d_moy":3,"c1":7247.58,"cnull":4,"c2":25}
        \\
    , "SELECT dd.d_moy, sum(CASE WHEN i_category LIKE 'cat-1%' THEN ss_net_paid ELSE 0 END) AS c1, " ++
        "sum(CASE WHEN i_category IS NULL THEN 1 ELSE 0 END) AS cnull, " ++
        "sum(CASE WHEN i_category ILIKE 'CAT-2' THEN 1 ELSE 0 END) AS c2 " ++
        "FROM 'store_sales.parquet' s, 'date_dim.parquet' dd, 'item.parquet' it " ++
        "WHERE ss_sold_date_sk = d_date_sk AND ss_item_sk = i_item_sk AND d_year = 2000 AND d_moy <= 3 " ++
        "GROUP BY dd.d_moy ORDER BY dd.d_moy");
    // zero_agg_group_by
    _ = try expectText(
        \\{"i_category":null,"d_qoy":1}
        \\{"i_category":null,"d_qoy":2}
        \\{"i_category":"cat-0","d_qoy":1}
        \\{"i_category":"cat-0","d_qoy":2}
        \\{"i_category":"cat-1","d_qoy":1}
        \\{"i_category":"cat-1","d_qoy":2}
        \\{"i_category":"cat-2","d_qoy":1}
        \\{"i_category":"cat-2","d_qoy":2}
        \\{"i_category":"cat-3","d_qoy":1}
        \\{"i_category":"cat-3","d_qoy":2}
        \\
    , "SELECT it.i_category, dd.d_qoy FROM 'store_sales.parquet' s " ++
        "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk " ++
        "JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk " ++
        "WHERE dd.d_year = 2000 AND dd.d_qoy IN (1, 2) AND it.i_current_price BETWEEN 10 AND 50 " ++
        "GROUP BY it.i_category, dd.d_qoy ORDER BY it.i_category NULLS FIRST, dd.d_qoy");
    // cte_const_not_or, cte_const_null_check
    const tmany = "'src/engine/rebuild/testdata/types_many.parquet'";
    const tonce = "'src/engine/rebuild/testdata/types_once.parquet'";
    _ = try expectText("{\"tag\":1,\"n\":5}\n", "WITH u AS (SELECT k, 1 AS tag, id FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag, id FROM " ++ tonce ++
        ") SELECT u.tag, count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE NOT (u.tag = 2) AND (u.tag = 9 OR u.id < 5) GROUP BY u.tag ORDER BY u.tag");
    _ = try expectText("{\"n\":80}\n", "WITH u AS (SELECT k, 1 AS tag FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE u.tag IS NOT NULL");
    _ = try expectText("{\"n\":0}\n", "WITH u AS (SELECT k, 1 AS tag FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE u.tag IS NULL");
    // CTE make_date and cast-in-expr guards.
    try expectDeclined(.predicate, "WITH u AS (SELECT k, 7 AS x FROM " ++ tmany ++ " UNION ALL SELECT k, 7 AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) IN (DATE '1970-01-08')");
    try expectDeclined(.predicate, "WITH u AS (SELECT k, 7 AS x FROM " ++ tmany ++ " UNION ALL SELECT k, 7 AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) BETWEEN DATE '1970-01-01' AND DATE '1970-01-10'");
    try expectDeclined(.predicate, "WITH u AS (SELECT k, CAST(i1 AS BIGINT) AS x FROM " ++ tmany ++ " UNION ALL SELECT k, CAST(i1 AS BIGINT) AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) < DATE '1970-01-10'");
    try expectDeclined(.where_scope, "WITH u AS (SELECT k, CAST(i1 AS DECIMAL(12,2)) AS v FROM " ++ tmany ++ " UNION ALL SELECT k, CAST(i1 AS DECIMAL(12,2)) AS v FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE u.v / 2 > 5");
    // Explicit subquery refusals (all decline .clause).
    const ss_dd = " FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE s.ss_item_sk IN (SELECT i_item_sk FROM 'item.parquet')");
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE s.ss_item_sk NOT IN (SELECT i_item_sk FROM 'item.parquet')");
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk)");
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE NOT EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk)");
    try expectDeclined(.clause, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE dd.d_year = (SELECT max(d_year) FROM 'date_dim.parquet')");
    try expectDeclined(.clause, "SELECT (SELECT max(d_year) FROM 'date_dim.parquet') AS y, count(*) AS n" ++ ss_dd);
    try expectDeclined(.clause, "SELECT dd.d_year, count(*) AS n" ++ ss_dd ++ "GROUP BY dd.d_year HAVING count(*) > (SELECT count(*) FROM 'item.parquet')");
    try expectDeclined(.clause, "SELECT sum(CASE WHEN EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk) THEN 1 ELSE 0 END) AS n" ++ ss_dd);
    try expectDeclined(.clause, "WITH u AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' WHERE ss_item_sk IN (SELECT i_item_sk FROM 'item.parquet')) SELECT count(*) AS n FROM u JOIN 'date_dim.parquet' dd ON u.d = dd.d_date_sk");
    try expectDeclined(.column, "SELECT count(*) AS n" ++ ss_dd ++ "WHERE dd.d_moy = 1 OR no_such_col = 2");
}

test "rebuild query: unordered GROUP BY on join key keeps first-seen probe order over GroupJoin slot order" {
    // Approved under lane rule line 11 (docs-win exception, lead ruling on h48 case 27a2094fd0a481f4).
    // Frozen db97b030 CLI output (`--explain`: `"group_join":{"slots":7,"bytes":28}`):
    //   {"ss_store_sk":1,"n":181}
    //   {"ss_store_sk":2,"n":179}
    //   {"ss_store_sk":3,"n":182}
    //   {"ss_store_sk":4,"n":179}
    //   {"ss_store_sk":5,"n":183}
    //   {"ss_store_sk":6,"n":182}
    //   {"ss_store_sk":7,"n":183}
    // docs/output-format.md:104: "Without `ORDER BY`, a join's rows (and first-seen `GROUP BY` groups over a join)
    // follow a deterministic stream order that is identical at every `-j` and `--max-memory`: for `INNER` plans
    // (no `LEFT`), the largest filtered table overall (ties broken by earlier `FROM` position) is read in input
    // order as the probe".
    // Why the CLI differs: GroupJoin.rows emits slots 0..n in dense build-key order (lookup.zig GroupJoin.rows).
    _ = try expectText(
        \\{"ss_store_sk":5,"n":183}
        \\{"ss_store_sk":7,"n":183}
        \\{"ss_store_sk":1,"n":181}
        \\{"ss_store_sk":3,"n":182}
        \\{"ss_store_sk":6,"n":182}
        \\{"ss_store_sk":2,"n":179}
        \\{"ss_store_sk":4,"n":179}
        \\
    , "SELECT ss_store_sk, count(*) AS n FROM 'store_sales.parquet' JOIN 'store.parquet' " ++
        "ON ss_store_sk = s_store_sk WHERE ss_quantity % 3 = 0 GROUP BY ss_store_sk");
}

// Expected JSONL lines below are verbatim from the frozen db97b030 CLI at -j1/-j2/-j16.
test "rebuild query: FLOAT and DOUBLE aggregates, groups, ORDER BY, filters and CTEs" {
    const m = "'src/engine/rebuild/testdata/types_many.parquet'";
    const o = "'src/engine/rebuild/testdata/types_once.parquet'";
    _ = try expectText(
        \\{"lo":"-Infinity","hi":"NaN","n":40,"m":39,"sf":"NaN","af":"NaN"}
        \\
    , "select min(a.f) as lo, max(b.f) as hi, count(a.f) as n, count(b.f) as m, sum(a.f) as sf, avg(a.f) as af" ++ types_join);
    _ = try expectText(
        \\{"lo":0.4,"hi":"NaN","n":40,"m":39,"sd":"NaN","ad":"NaN"}
        \\
    , "select min(a.d) as lo, max(b.d) as hi, count(a.d) as n, count(b.d) as m, sum(a.d) as sd, avg(a.d) as ad" ++ types_join);
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":"NaN","n":6,"lo":1,"hi":51}
        \\{"g":"-Infinity","n":3,"lo":2,"hi":42}
        \\{"g":1,"n":3,"lo":4,"hi":44}
        \\
    , "select b.f as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++ " group by b.f order by lo limit 4");
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":"NaN","n":6,"lo":1,"hi":51}
        \\{"g":"Infinity","n":3,"lo":2,"hi":42}
        \\{"g":0.4,"n":3,"lo":4,"hi":44}
        \\
    , "select b.d as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++ " group by b.d order by lo limit 4");
    _ = try expectText(
        \\{"g":null,"sd":"Infinity"}
        \\{"g":"NaN","sd":"NaN"}
        \\{"g":4.75,"sd":7.800000000000001}
        \\{"g":4.25,"sd":5.4}
        \\{"g":4,"sd":7.199999999999999}
        \\
    , "select b.f as g, sum(a.d) as sd" ++ types_join ++ " group by b.f order by b.f desc nulls first limit 5");
    _ = try expectText("{\"n\":20,\"s\":54.6}\n", "select count(*) as n, sum(a.d) as s" ++ types_join ++ " where a.f > 0 and b.d < 10");
    _ = try expectText("{\"m\":\"NaN\"}\n", "select max(a.d) + 1 as m" ++ types_join);
    // Frozen CLI: arithmetic on the min or max of an expression or of a FLOAT column is not supported
    try expectDeclined(.select_item, "select max(a.f) + 1 as m" ++ types_join);
    _ = try expectText(
        \\{"d":1.5,"n":60}
        \\{"d":2.5,"n":20}
        \\
    , "with u as (select k, 1.5e0 as d from " ++ m ++ " union all select k, 2.5e0 as d from " ++ o ++
        ") select u.d, count(*) as n from u join " ++ o ++ " b on u.k = b.k group by u.d order by u.d");
    _ = try expectText(
        \\{"lo":-1.5,"hi":-1.5}
        \\
    , "with u as (select k, cast(-1.5e0 as double) as d from " ++ m ++
        ") select min(u.d) as lo, max(u.d) as hi from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText(
        \\{"lo":"-Infinity","hi":"NaN","n":53}
        \\
    , "with u as (select k, f from " ++ m ++ " union all select k, f from " ++ o ++
        ") select min(u.f) as lo, max(u.f) as hi, count(u.f) as n from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText(
        \\{"lo":0.4,"hi":"NaN","n":53}
        \\
    , "with u as (select k, d from " ++ m ++ " union all select k, d from " ++ o ++
        ") select min(u.d) as lo, max(u.d) as hi, count(u.d) as n from u join " ++ o ++ " b on u.k = b.k");
    // Multi-arm dimension merges .f32 and .f64 lanes across arms.
    _ = try expectText(
        \\{"lof":"-Infinity","hid":"NaN","n":53}
        \\
    , "with u as (select k, f, d from " ++ m ++ " union all select k, f, d from " ++ o ++
        ") select min(u.f) as lof, max(u.d) as hid, count(u.f) as n from " ++ o ++ " b join u on b.k = u.k");
    _ = try expectText(
        \\{"lo":"-Infinity","hi":"NaN"}
        \\
    , "with u as (select k, cast(f as double) as x from " ++ m ++
        ") select min(u.x) as lo, max(u.x) as hi from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText(
        \\{"s":0}
        \\
    , "with u as (select k, cast(i1 as double) as x from " ++ m ++
        ") select sum(u.x) as s from u join " ++ o ++ " b on u.k = b.k");
    // Frozen CLI: {"n":0}. Filter pushdown through CAST(FLOAT AS DOUBLE) is declined.
    try expectDeclined(.where_scope, "with u as (select k, cast(f as double) as x from " ++ m ++
        ") select count(*) as n from u join " ++ o ++ " b on u.k = b.k where u.x = 0.1");
    // Frozen CLI: JoinKeyType for FLOAT and DOUBLE join keys.
    try expectRaised(error.JoinKeyType, "select count(*) as n" ++ types_on ++ "a.f = b.f");
    try expectRaised(error.JoinKeyType, "select count(*) as n" ++ types_on ++ "a.d = b.d");
}

test "rebuild query: UINT8 through UINT64 payloads, groups, aggregates and CTEs" {
    const m = "'src/engine/rebuild/testdata/types_many.parquet'";
    const o = "'src/engine/rebuild/testdata/types_once.parquet'";
    const su = "'ci/fixtures/parquet/sql_uints.parquet'";
    const uo = "'ci/fixtures/parquet/unsigned_order.parquet'";
    _ = try expectText(
        \\{"lo1":191,"hi1":209,"n1":40,"s1":8800,"a1":220,"lo8":18446744073709551556,"hi8":18446744073709551614,"n8":40,"s8":737869762948382063400,"a8":18446744073709552000}
        \\
    , "select min(a.u1) as lo1, max(b.u1) as hi1, count(a.u1) as n1, sum(a.u1) as s1, avg(a.u1) as a1, min(a.u8) as lo8, max(b.u8) as hi8, count(a.u8) as n8, sum(a.u8) as s8, avg(a.u8) as a8" ++ types_join);
    _ = try expectText(
        \\{"g":null,"n":21,"lo":0,"hi":58}
        \\{"g":191,"n":3,"lo":1,"hi":41}
        \\{"g":192,"n":3,"lo":2,"hi":42}
        \\{"g":194,"n":3,"lo":4,"hi":44}
        \\
    , "select b.u1 as g, count(*) as n, min(b.id) as lo, max(a.id) as hi" ++ types_join ++ " group by b.u1 order by lo limit 4");
    _ = try expectText(
        \\{"g":18446744073709551614,"n":3}
        \\{"g":18446744073709551613,"n":3}
        \\{"g":18446744073709551611,"n":3}
        \\{"g":18446744073709551610,"n":3}
        \\
    , "select b.u8 as g, count(*) as n" ++ types_join ++ " group by b.u8 order by b.u8 desc nulls last limit 4");
    _ = try expectText(
        \\{"n":40,"hi":18446744073709551614}
        \\
    , "select count(*) as n, max(a.u8) as hi" ++ types_join ++ " where a.u8 > 10");
    _ = try expectText(
        \\{"k":0,"du1":2,"du8":2}
        \\{"k":1,"du1":2,"du8":2}
        \\{"k":2,"du1":2,"du8":2}
        \\
    , "select b.k, count(distinct a.u1) as du1, count(distinct a.u8) as du8" ++ types_join ++ " group by b.k order by b.k limit 3");
    _ = try expectText(
        \\{"u8":null,"u32":null,"n":1}
        \\{"u8":0,"u32":0,"n":1}
        \\{"u8":3,"u32":3,"n":1}
        \\{"u8":127,"u32":127,"n":1}
        \\{"u8":128,"u32":128,"n":1}
        \\{"u8":255,"u32":255,"n":1}
        \\{"u8":1,"u32":2147483648,"n":1}
        \\{"u8":2,"u32":4294967295,"n":1}
        \\
    , "select b.u8, b.u32, count(*) as n from " ++ su ++ " a join " ++ su ++ " b on a.id = b.id group by b.u8, b.u32 order by b.u32 nulls first");
    _ = try expectText(
        \\{"u8":251,"u16":65275,"u32":4294967291,"u64":18446744073709551611,"n":1}
        \\{"u8":252,"u16":65532,"u32":4294967292,"u64":18446744073709551612,"n":1}
        \\{"u8":253,"u16":253,"u32":4294967293,"u64":18446744073709551613,"n":1}
        \\{"u8":254,"u16":510,"u32":4294967294,"u64":18446744073709551614,"n":1}
        \\{"u8":255,"u16":767,"u32":4294967295,"u64":18446744073709551615,"n":1}
        \\
    , "select d.u8, d.u16, d.u32, d.u64, count(*) as n from " ++ uo ++ " f join " ++ uo ++ " d on f.i = d.i where d.u32 > 4294967290 group by d.u8, d.u16, d.u32, d.u64 order by d.u32, d.u64 limit 5");
    _ = try expectText(
        \\{"i":1019,"u32":4294967291,"n":1}
        \\{"i":1020,"u32":4294967292,"n":1}
        \\{"i":1021,"u32":4294967293,"n":1}
        \\{"i":1022,"u32":4294967294,"n":1}
        \\
    , "select f.i, d.u32, count(*) as n from " ++ uo ++ " f join " ++ uo ++ " d on f.i = d.i group by f.i, d.u32 having d.u32 > 4294967290 order by f.i limit 4");
    _ = try expectText(
        \\{"lo":191,"hi":249,"n":53}
        \\
    , "with u as (select k, u1 from " ++ m ++ " union all select k, u1 from " ++ o ++
        ") select min(u.u1) as lo, max(u.u1) as hi, count(u.u1) as n from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText(
        \\{"lo":18446744073709551556,"hi":18446744073709551614,"n":53}
        \\
    , "with u as (select k, u8 from " ++ m ++ " union all select k, u8 from " ++ o ++
        ") select min(u.u8) as lo, max(u.u8) as hi, count(u.u8) as n from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText("{\"s\":8800}\n", "with u as (select k, cast(u1 as smallint) as x from " ++ m ++ ") select sum(u.x) as s from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText("{\"s\":8800}\n", "with u as (select k, cast(u1 as bigint) as x from " ++ m ++ ") select sum(u.x) as s from u join " ++ o ++ " b on u.k = b.k");
    _ = try expectText("{\"s\":8800}\n", "with u as (select k, cast(u1 as double) as x from " ++ m ++ ") select sum(u.x) as s from u join " ++ o ++ " b on u.k = b.k");
    // CAST(UINT64 AS DECIMAL(20,0)) must zero-extend raw u64 bits into i128, never sign-extend.
    _ = try expectText("{\"s\":737869762948382063400}\n", "with u as (select k, cast(u8 as decimal(20,0)) as x from " ++ m ++ ") select sum(u.x) as s from u join " ++ o ++ " b on u.k = b.k");
}

test "rebuild query: unsigned join keys answer, and arithmetic over one is declined by name" {
    // Frozen CLI:
    //   a.u8 + 1 = b.u8  -> Unsigned64Operand
    //   a.u8 - 1 = b.u8  -> Unsigned64Operand
    //   a.u8 = b.u8      -> {"n":13}
    //   a.u8 = b.k       -> {"n":0}
    //   a.u1 = b.u1      -> {"n":13}
    //   a.u1 + 1 = b.u1  -> {"n":6}
    // An unsigned key is the hash step's. `column + k` is the checked reader's, which reads signed integers only:
    // binding declines it over an unsigned column, where the reader would wrap or misread the stored bits.
    try expectDeclined(.key_expression, "select count(*) as n" ++ types_on ++ "a.u8 + 1 = b.u8");
    try expectDeclined(.key_expression, "select count(*) as n" ++ types_on ++ "a.u8 - 1 = b.u8");
    _ = try expectText("{\"n\":13}\n", "select count(*) as n" ++ types_on ++ "a.u8 = b.u8");
    _ = try expectText("{\"n\":0}\n", "select count(*) as n" ++ types_on ++ "a.u8 = b.k");
    _ = try expectText("{\"n\":13}\n", "select count(*) as n" ++ types_on ++ "a.u1 = b.u1");
    try expectDeclined(.key_expression, "select count(*) as n" ++ types_on ++ "a.u1 + 1 = b.u1");
}

test "rebuild query: BOOLEAN constants, casts, folded filters, aggregates and unions" {
    const m = "'src/engine/rebuild/testdata/types_many.parquet'";
    const o = "'src/engine/rebuild/testdata/types_once.parquet'";
    _ = try expectText(
        \\{"b":false,"n":20}
        \\{"b":true,"n":60}
        \\
    , "with u as (select k, true as b from " ++ m ++ " union all select k, false as b from " ++ o ++
        ") select u.b, count(*) as n from u join " ++ o ++ " b on u.k = b.k group by u.b order by u.b");
    _ = try expectText(
        \\{"b":true,"n":60}
        \\
    , "with u as (select k, cast(true as boolean) as b from " ++ m ++
        ") select u.b, count(*) as n from u join " ++ o ++ " b on u.k = b.k group by u.b");
    _ = try expectText(
        \\{"x":false,"n":20}
        \\{"x":true,"n":20}
        \\{"x":null,"n":20}
        \\
    , "with u as (select k, cast(b as boolean) as x from " ++ m ++
        ") select u.x, count(*) as n from u join " ++ o ++ " b on u.k = b.k group by u.x order by u.x nulls last");
    _ = try expectText(
        \\{"n":60}
        \\
    , "with u as (select k, true as b from " ++ m ++ " union all select k, false as b from " ++ o ++
        ") select count(*) as n from u join " ++ o ++ " b on u.k = b.k where u.b = true");
    _ = try expectText(
        \\{"n":60}
        \\
    , "with u as (select k, true as b from " ++ m ++ " union all select k, false as b from " ++ o ++
        ") select count(*) as n from u join " ++ o ++ " b on u.k = b.k where u.b > false");
    _ = try expectText(
        \\{"g":null,"sb":6,"db":2}
        \\{"g":true,"sb":14,"db":1}
        \\{"g":false,"sb":0,"db":1}
        \\
    , "select b.b as g, sum(a.b) as sb, count(distinct a.b) as db" ++ types_join ++ " group by b.b order by b.b desc nulls first");
    _ = try expectText(
        \\{"lo":false,"hi":true,"n":53}
        \\
    , "with u as (select k, b from " ++ m ++ " union all select k, b from " ++ o ++
        ") select min(u.b) as lo, max(u.b) as hi, count(u.b) as n from u join " ++ o ++ " b on u.k = b.k");
    // Frozen CLI: JoinKeyType for BOOLEAN join key.
    try expectRaised(error.JoinKeyType, "select count(*) as n" ++ types_on ++ "a.b = b.b");
}

// Expected outputs below are verbatim from the frozen db97b030 CLI at -j1/-j2/-j16:
//   1. {"n":1,"s":0.14285714285714285,"hi":100000007}
//   2. {"n":0,"s":null}
//   3. UnexpectedPage (row group 0, column `i64`, page 1)
// In v1_def_run_corrupt.parquet, all 3 row groups' i32 min/max span 1 and 123 (no row-group pruning);
// i32 = 1 appears only in row group 1, while i32 = 123 appears in row group 0 where i64 page 1 is corrupt.
test "rebuild query: non-filter columns decode gated by arm filter survivors" {
    const bad = "'ci/fixtures/parquet/v1_def_run_corrupt.parquet'";
    const dim = "'ci/fixtures/parquet/sql_uints.parquet'";
    const payload_stats = try expectText(
        "{\"n\":1,\"s\":0.14285714285714285,\"hi\":100000007}\n",
        "select count(*) as n, sum(a.f64) as s, max(a.i64) as hi from " ++ bad ++ " a join " ++ dim ++
            " b on a.i32 = b.id where a.i32 = 1",
    );
    try testing.expectEqual(@as(usize, 0), payload_stats.row_groups_pruned);
    const key_stats = try expectText(
        "{\"n\":0,\"s\":null}\n",
        "select count(*) as n, sum(a.f64) as s from " ++ bad ++ " a join " ++ dim ++
            " b on a.i64 = b.id where a.i32 = 1",
    );
    try testing.expectEqual(@as(usize, 0), key_stats.row_groups_pruned);
    try expectRaised(
        error.UnexpectedPage,
        "select count(*) as n, sum(a.f64) as s from " ++ bad ++ " a join " ++ dim ++
            " b on a.i64 = b.id where a.i32 = 123",
    );
}

fn writeAstraPinFile(a: std.mem.Allocator, path: []const u8) !void {
    const engine_write = @import("../write.zig");
    const consumer = @import("../../core/consumer.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    const fd = try engine_write.createFile(path);
    defer local_fs.close(fd);
    var sink: engine_write.FdSink = .{ .fd = fd };
    var ids: [10]i32 = undefined;
    var gs: [10]i32 = undefined;
    var big_ov: [10]i64 = undefined;
    var neg0: [10]f64 = undefined;
    for (0..10) |i| {
        ids[i] = @intCast(i);
        gs[i] = @intCast(i % 8);
        big_ov[i] = 100;
        neg0[i] = -0.0;
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "id", .col = .{ .i32 = .{ .values = &ids } }, .parquet_type = .INT32, .nullable = false },
        .{ .name = "g", .col = .{ .i32 = .{ .values = &gs } }, .parquet_type = .INT32, .nullable = false },
        .{ .name = "big_ov", .col = .{ .i64 = .{ .values = &big_ov } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "neg0", .col = .{ .f64 = .{ .values = &neg0 } }, .parquet_type = .DOUBLE, .nullable = false },
    };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, 10, .SNAPPY, .{}, .{});
}

// Pin 1 (Astra): on expr_speed-expr_speed.parquet rows 0..9 (id=0..9, g=id%8, big_ov=100, neg0=-0),
// the frozen db97b030 CLI prints verbatim at -j1/-j2/-j16:
//   SELECT a.g, b.big_ov ... ORDER BY b.big_ov LIMIT 1 OFFSET 1              -> {"g":0,"big_ov":100}   (stable direct would give g=1)
//   SELECT a.g, a.neg0, b.big_ov ... ORDER BY b.big_ov LIMIT 1 OFFSET 1      -> {"g":1,"neg0":-0,"big_ov":100}
//   SELECT a.g, b.big_ov ... ORDER BY a.neg0 LIMIT 1 OFFSET 1                -> {"g":1,"big_ov":100}
// And on repo-local store_sales.parquet JOIN date_dim.parquet:
//   SELECT dd.d_qoy, dd.d_year ... WHERE dd.d_year = 2000 AND s.ss_item_sk < 5 ORDER BY dd.d_year LIMIT 1 OFFSET 1
//   -> {"d_qoy":2,"d_year":2000}   (stable direct would give d_qoy=4)
test "rebuild query: ordered row joins use ResultOrder.repeat semantics (Astra pin) and FLOAT/DOUBLE use direct" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const fpath = try std.fmt.bufPrint(&pbuf, "{s}/astra.parquet", .{tmp.path});
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try writeAstraPinFile(arena.allocator(), fpath);

    const astra_base = try std.fmt.allocPrint(
        arena.allocator(),
        "FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE a.id < 10 AND b.id < 10",
        .{ fpath, fpath },
    );
    _ = try expectText(
        "{\"g\":0,\"big_ov\":100}\n",
        try std.fmt.allocPrint(arena.allocator(), "SELECT a.g, b.big_ov {s} ORDER BY b.big_ov LIMIT 1 OFFSET 1", .{astra_base}),
    );
    _ = try expectText(
        "{\"g\":1,\"neg0\":-0,\"big_ov\":100}\n",
        try std.fmt.allocPrint(arena.allocator(), "SELECT a.g, a.neg0, b.big_ov {s} ORDER BY b.big_ov LIMIT 1 OFFSET 1", .{astra_base}),
    );
    _ = try expectText(
        "{\"g\":1,\"big_ov\":100}\n",
        try std.fmt.allocPrint(arena.allocator(), "SELECT a.g, b.big_ov {s} ORDER BY a.neg0 LIMIT 1 OFFSET 1", .{astra_base}),
    );
    _ = try expectText(
        "{\"d_qoy\":2,\"d_year\":2000}\n",
        "SELECT dd.d_qoy, dd.d_year FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
            "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND s.ss_item_sk < 5 " ++
            "ORDER BY dd.d_year LIMIT 1 OFFSET 1",
    );
}

// Pin 2 (unordered duplicates): without ORDER BY, the frozen db97b030 CLI keeps interleaved duplicates at -j1/-j2/-j16:
//   expr_speed-expr_speed.parquet (10 rows): g = 0,1,2,3,4,5,6,7,0,1; LIMIT 3 OFFSET 2 -> g = 2,3,4
//   store_sales JOIN date_dim LIMIT 8:       d_qoy = 2,4,1,4,1,4,1,3
//   types_many JOIN types_once (a.id < 8):   b = null,true,false,null,true,true,null,false
test "rebuild query: unordered row joins preserve interleaved duplicates across workers" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var pbuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const fpath = try std.fmt.bufPrint(&pbuf, "{s}/astra.parquet", .{tmp.path});
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try writeAstraPinFile(arena.allocator(), fpath);

    const astra_sql = try std.fmt.allocPrint(
        arena.allocator(),
        "SELECT a.g, b.big_ov FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE a.id < 10 AND b.id < 10",
        .{ fpath, fpath },
    );
    _ = try expectText(
        \\{"g":0,"big_ov":100}
        \\{"g":1,"big_ov":100}
        \\{"g":2,"big_ov":100}
        \\{"g":3,"big_ov":100}
        \\{"g":4,"big_ov":100}
        \\{"g":5,"big_ov":100}
        \\{"g":6,"big_ov":100}
        \\{"g":7,"big_ov":100}
        \\{"g":0,"big_ov":100}
        \\{"g":1,"big_ov":100}
        \\
    , astra_sql);
    _ = try expectText(
        \\{"g":2,"big_ov":100}
        \\{"g":3,"big_ov":100}
        \\{"g":4,"big_ov":100}
        \\
    , try std.fmt.allocPrint(arena.allocator(), "{s} LIMIT 3 OFFSET 2", .{astra_sql}));
    _ = try expectText(
        \\{"d_qoy":2,"d_year":2000}
        \\{"d_qoy":4,"d_year":2000}
        \\{"d_qoy":1,"d_year":2000}
        \\{"d_qoy":4,"d_year":2000}
        \\{"d_qoy":1,"d_year":2000}
        \\{"d_qoy":4,"d_year":2000}
        \\{"d_qoy":1,"d_year":2000}
        \\{"d_qoy":3,"d_year":2000}
        \\
    , "SELECT dd.d_qoy, dd.d_year FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd " ++
        "ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND s.ss_item_sk < 5 LIMIT 8");
    _ = try expectText(
        \\{"b":null,"bb":null}
        \\{"b":true,"bb":true}
        \\{"b":false,"bb":false}
        \\{"b":null,"bb":null}
        \\{"b":true,"bb":true}
        \\{"b":true,"bb":true}
        \\{"b":null,"bb":null}
        \\{"b":false,"bb":false}
        \\
    , "SELECT a.b, b.b AS bb FROM 'src/engine/rebuild/testdata/types_many.parquet' a " ++
        "JOIN 'src/engine/rebuild/testdata/types_once.parquet' b ON a.k = b.k WHERE a.id < 8");
}

// Expected JSONL lines below are verbatim from the frozen db97b030 CLI at -j1/-j2/-j16.
test "rebuild query: row-returning joins cover DOUBLE, FLOAT decline, all scalar types, aliases, hidden ORDER BY, LIMIT 0 and budget" {
    const nm = "'ci/fixtures/parquet/nullable_mix.parquet'";
    const m = "'src/engine/rebuild/testdata/types_many.parquet'";
    const o = "'src/engine/rebuild/testdata/types_once.parquet'";
    inline for (.{
        "SELECT a.id, a.f FROM " ++ nm ++ " a JOIN " ++ nm ++ " b ON a.id = b.id",
        "SELECT a.id, a.f FROM " ++ nm ++ " a JOIN " ++ nm ++ " b ON a.id = b.id ORDER BY a.f, a.id",
    }) |sql| {
        var f_why: ?Decline = null;
        try testing.expectError(error.RebuildDeclined, planText(sql, 1 << 24, null, &f_why));
        try testing.expectEqual(@as(?Decline, .column_type), f_why);
    }
    _ = try expectText(
        \\{"id":0,"d":null,"u8":null,"b":null,"de":null,"tx":null}
        \\{"id":1,"d":"NaN","u8":18446744073709551614,"b":true,"de":-2.75,"tx":"é1"}
        \\{"id":2,"d":"Infinity","u8":18446744073709551613,"b":false,"de":-2.50,"tx":"éé2"}
        \\{"id":3,"d":null,"u8":null,"b":null,"de":null,"tx":null}
        \\{"id":4,"d":0.4,"u8":18446744073709551611,"b":true,"de":-2.00,"tx":"éééé4"}
        \\
    , "SELECT a.id, a.d, a.u8, a.b, a.de, a.tx FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k ORDER BY a.id LIMIT 5");
    _ = try expectText(
        \\{"id":59,"u8":18446744073709551556,"b":false,"de":11.75,"tx":"éééé59"}
        \\{"id":18,"u8":null,"b":null,"de":null,"tx":null}
        \\{"id":38,"u8":18446744073709551577,"b":false,"de":6.50,"tx":"ééé38"}
        \\{"id":58,"u8":18446744073709551557,"b":false,"de":11.50,"tx":"ééé58"}
        \\
    , "SELECT a.id, a.u8, a.b, a.de, a.tx FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k ORDER BY b.id DESC, a.id LIMIT 4 OFFSET 2");
    _ = try expectText(
        \\{"flag":null}
        \\{"flag":null}
        \\{"flag":false}
        \\{"flag":false}
        \\
    , "SELECT a.b AS flag FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k WHERE a.id < 8 ORDER BY flag NULLS FIRST LIMIT 4 OFFSET 1");
    _ = try expectText("", "SELECT a.id FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k ORDER BY a.id LIMIT 0");
    _ = try expectText("", "SELECT a.id FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k ORDER BY a.id LIMIT 5 OFFSET 99999");
    _ = try expectText("", "SELECT a.id FROM " ++ m ++ " a JOIN " ++ o ++ " b ON a.k = b.k WHERE a.id < 0");

    // Charged direct row buffer refuses cleanly under a tight budget with nothing left drawn.
    var why: ?Decline = null;
    try testing.expectError(
        error.ExceededMemoryBudget,
        planText("SELECT s.amount, b.name FROM 'big' s JOIN 'build' b ON s.k = b.k", 60_000, null, &why),
    );
    try testing.expectEqual(@as(?Decline, null), why);
}

test "rebuild query: constant arm tags short-circuit nested AND to false and OR to true" {
    // Frozen db97b030 CLI outputs recorded in 070-rb-where/fold-cli-expectations.txt.
    const tmany = "'src/engine/rebuild/testdata/types_many.parquet'";
    const tonce = "'src/engine/rebuild/testdata/types_once.parquet'";
    const prefix = "WITH u AS (SELECT k, 1 AS tag, id FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag, id FROM " ++ tonce ++
        ") SELECT u.tag, count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE ";
    const suffix = " GROUP BY u.tag ORDER BY u.tag";

    // Frozen CLI:
    //   {"tag":1,"n":1}
    //   {"tag":2,"n":6}
    _ = try expectText(
        \\{"tag":1,"n":1}
        \\{"tag":2,"n":6}
        \\
    , prefix ++ "(u.tag = 2 AND u.id < 5) OR u.id = 10" ++ suffix);

    // Frozen CLI:
    //   {"tag":2,"n":5}
    _ = try expectText(
        \\{"tag":2,"n":5}
        \\
    , prefix ++ "(u.tag = 2 AND u.id < 5) OR (u.tag = 3 AND u.id > 10)" ++ suffix);

    // Frozen CLI:
    //   {"tag":1,"n":60}
    //   {"tag":2,"n":5}
    _ = try expectText(
        \\{"tag":1,"n":60}
        \\{"tag":2,"n":5}
        \\
    , prefix ++ "u.tag = 1 OR u.id < 5" ++ suffix);
}

test "rebuild query: unordered row joins merge multi-chunk jobs in (job, seq) order" {
    // big.parquet has 3 row groups (2048 + 2048 + 904 rows); joining against WHERE b.idx < 400 yields >8000 rows
    // (>2 chunks of fold_rows = 4096) in job 0 and job 1. OFFSET 4094 straddles chunk 0 -> chunk 1 of job 0;
    // sorting by (seq, job) would jump to job 1 (idx 2048) at row 4096.
    // Expected rows verbatim from frozen db97b030 CLI at -j1, -j2 and -j16.
    const stats = try expectText(
        \\{"idx":990,"r":214}
        \\{"idx":990,"r":311}
        \\{"idx":991,"r":21}
        \\{"idx":991,"r":118}
        \\
    , "SELECT a.idx, b.idx AS r FROM 'big' a JOIN 'big' b ON a.k = b.k WHERE b.idx < 400 LIMIT 4 OFFSET 4094");
    try testing.expect(stats.pairs > 8192);
}

test "rebuild query: a join key of any type the shipping hash join compares" {
    const on = "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON ";
    // `kf`, `kd` and `kd2` hold one key `k` in every type a key takes. A key that is not a signed integer is the
    // shipping hash join's (hash_op.zig): text, bytes, UUID, DECIMAL of one scale or two, unsigned integers above
    // their signed type's range, an integer with a DECIMAL or with another width or sign, DATE, TIME and TIMESTAMP.
    // Each is the same join, so the frozen CLI's rows are the same: 10,107 joined rows from three row groups, NULL
    // keys on both sides matching nothing.
    inline for (.{
        .{ "s", "s" },   .{ "bl", "bl" },  .{ "uu", "uu" },  .{ "de", "de" }, .{ "d4", "d4" }, .{ "d38", "d38" },
        .{ "de", "d4" }, .{ "d4", "d38" }, .{ "d38", "de" }, .{ "u2", "u2" }, .{ "u4", "u4" }, .{ "u8", "u8" },
        .{ "u4", "w8" }, .{ "w8", "u4" },  .{ "i4", "z0" },  .{ "z0", "i4" }, .{ "k", "u1" },  .{ "dt", "dt" },
        .{ "t", "t" },   .{ "ts", "ts" },  .{ "k", "i4" },
    }) |key| {
        _ = try expectText(
            \\{"g":"g2","n":2018,"v":998103}
            \\{"g":"g4","n":2028,"v":1007486}
            \\{"g":"g1","n":2022,"v":1011191}
            \\{"g":"g3","n":2025,"v":1021935}
            \\{"g":"g0","n":2014,"v":1000820}
            \\
        , on ++ "f." ++ key[0] ++ " = d." ++ key[1] ++ " GROUP BY d.g");
    }
    // UTINYINT holds `k % 200`, so the streamed table's repeats: joined to itself, or to the BIGINT `k` it is taken
    // from.
    inline for (.{
        .{ "u1", "u1" }, .{ "u1", "k" },
    }) |key| {
        _ = try expectText(
            \\{"g":"g2","n":2838,"v":1413508}
            \\{"g":"g4","n":2825,"v":1408040}
            \\{"g":"g1","n":2824,"v":1411117}
            \\{"g":"g3","n":2825,"v":1417230}
            \\{"g":"g0","n":2839,"v":1412915}
            \\
        , on ++ "f." ++ key[0] ++ " = d." ++ key[1] ++ " GROUP BY d.g");
    }
    // Types that pair and values that never meet: UBIGINT above 2^63 with a BIGINT, text with bytes of other
    // content, a DECIMAL with an integer it never equals. The frozen CLI prints no row.
    inline for (.{
        .{ "u8", "w8" }, .{ "u8", "k" }, .{ "s", "bl" }, .{ "z0", "de" }, .{ "u2", "d4" },
    }) |key| {
        _ = try expectText("", on ++ "f." ++ key[0] ++ " = d." ++ key[1] ++ " GROUP BY d.g");
    }
    // Types the join does not pair are the CLI's error, raised here too: "the join compares dt with a key of another
    // SQL type".
    try expectRaised(error.JoinKeyTypeMismatch, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.dt = d.ts");
    try expectRaised(error.JoinKeyTypeMismatch, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.s = d.k");
    try expectRaised(error.JoinKeyTypeMismatch, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.dt = d.i4");
    try expectRaised(error.JoinKeyTypeMismatch, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.t = d.w8");
    // `column + k` is the checked integer reader's, which reads signed integers: over an unsigned column or a
    // DECIMAL it is declined. The frozen CLI answers {"n":10055} for the first two and raises "integer overflow in
    // -" for the third.
    try expectDeclined(.key_expression, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON " ++
        "f.u4 + 1 = d.u4");
    try expectDeclined(.key_expression, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON " ++
        "f.de + 1 = d.de");
    try expectDeclined(.key_expression, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON " ++
        "f.u1 - 1 = d.u1");
}

test "rebuild query: every equality between a table and those joined before it is one key" {
    // Two equalities between one pair of tables are one key of two columns, in ON or in WHERE; four of four types
    // likewise. The frozen CLI's rows.
    _ = try expectText(
        \\{"g":"g2","n":673,"v":332783}
        \\{"g":"g4","n":677,"v":336079}
        \\{"g":"g1","n":673,"v":335914}
        \\{"g":"g3","n":675,"v":340995}
        \\{"g":"g0","n":671,"v":333405}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k AND f.p = " ++
        "d.p GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":673,"v":332783}
        \\{"g":"g4","n":677,"v":336079}
        \\{"g":"g1","n":673,"v":335914}
        \\{"g":"g3","n":675,"v":340995}
        \\{"g":"g0","n":671,"v":333405}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f, 'kd.parquet' d WHERE f.k = d.k AND f.p = " ++
        "d.p GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s AND f.dt =" ++
        " d.dt AND f.u4 = d.u4 AND f.de = d.d4 GROUP BY d.g");
    // An equality over `column + k` is a key only where it alone joins two tables (shipping's rule); beside another
    // key it is a condition on the joined rows. The frozen CLI's rows.
    _ = try expectText(
        \\{"g":"g2","n":455,"v":226635}
        \\{"g":"g1","n":449,"v":226467}
        \\{"g":"g3","n":447,"v":226503}
        \\{"g":"g4","n":448,"v":224181}
        \\{"g":"g0","n":444,"v":220725}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.k = d.k AND f.p + 1 = d.p GROUP BY d.g");
    // Alone, and with a type the integer probe does not take on the other side (a DECIMAL, a UINTEGER), `column + k`
    // is evaluated by the checked reader before it is hashed, on the probe side or the build side. The frozen CLI's
    // rows.
    _ = try expectText(
        \\{"g":"g3","n":2017,"v":998737}
        \\{"g":"g0","n":1976,"v":982262}
        \\{"g":"g2","n":2023,"v":1013409}
        \\{"g":"g4","n":2024,"v":1024011}
        \\{"g":"g1","n":2015,"v":1002110}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k + 1 = d.z0 GROUP" ++
        " BY d.g");
    _ = try expectText(
        \\{"g":"g3","n":2017,"v":998737}
        \\{"g":"g0","n":1976,"v":982262}
        \\{"g":"g2","n":2023,"v":1013409}
        \\{"g":"g4","n":2024,"v":1024011}
        \\{"g":"g1","n":2015,"v":1002110}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.z0 = d.k - 1 GROUP" ++
        " BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k + 3000000000 = " ++
        "d.u4 GROUP BY d.g");
    // It overflows as it does in the integer probe: the CLI's "integer overflow in +" for a BIGINT or an INTEGER, on
    // either side, and only for rows the WHERE keeps.
    try expectRaised(error.IntegerOverflowAdd, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet'" ++
        " d ON f.k + 9223372036854775807 = d.z0");
    try expectRaised(error.IntegerOverflowAdd, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet'" ++
        " d ON f.z0 = d.k + 9223372036854775807");
    try expectRaised(error.IntegerOverflowAdd, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet'" ++
        " d ON f.i4 + 2147483647 = d.z0");
    _ = try expectText(
        \\{"n":0}
        \\
    , "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k + 9223372036854775802 = d.z0 WHERE " ++
        "f.k < 5");
    // Three tables in a cycle. `kd2` is the smaller build and joins first on its one equality with `kf`, an integer
    // probe; `kd` then joins on both of its equalities, one read from the streamed row group and one from `kd2`'s
    // rows.
    _ = try expectText(
        \\{"h":"h3","g":"g4","n":123,"v":61221}
        \\{"h":"h1","g":"g4","n":123,"v":61221}
        \\{"h":"h2","g":"g3","n":123,"v":59862}
        \\{"h":"h0","g":"g3","n":123,"v":59862}
        \\{"h":"h2","g":"g1","n":117,"v":60856}
        \\{"h":"h0","g":"g1","n":117,"v":60856}
        \\{"h":"h1","g":"g0","n":120,"v":59520}
        \\{"h":"h3","g":"g0","n":120,"v":59520}
        \\{"h":"h0","g":"g4","n":102,"v":51104}
        \\{"h":"h2","g":"g4","n":102,"v":51104}
        \\{"h":"h0","g":"g2","n":120,"v":58530}
        \\{"h":"h2","g":"g2","n":120,"v":58530}
        \\{"h":"h3","g":"g1","n":105,"v":52365}
        \\{"h":"h1","g":"g1","n":105,"v":52365}
        \\{"h":"h2","g":"g0","n":108,"v":55920}
        \\{"h":"h0","g":"g0","n":108,"v":55920}
        \\{"h":"h1","g":"g2","n":93,"v":46833}
        \\{"h":"h3","g":"g2","n":93,"v":46833}
        \\{"h":"h3","g":"g3","n":108,"v":54092}
        \\{"h":"h1","g":"g3","n":108,"v":54092}
        \\
    , "SELECT e.h, d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k JOIN " ++
        "'kd2.parquet' e ON d.s = e.s AND f.p = e.p GROUP BY e.h, d.g");
    // A hash step first and an integer probe of its build after; two hash steps; a hash step whose keys are the
    // streamed table's UINTEGER (against a BIGINT) and an earlier build's TIMESTAMP.
    _ = try expectText(
        \\{"h":"h1","g":"g1","n":315,"v":154005}
        \\{"h":"h3","g":"g1","n":315,"v":154005}
        \\{"h":"h2","g":"g0","n":333,"v":166910}
        \\{"h":"h0","g":"g0","n":333,"v":166910}
        \\{"h":"h3","g":"g4","n":372,"v":185394}
        \\{"h":"h1","g":"g4","n":372,"v":185394}
        \\{"h":"h0","g":"g3","n":372,"v":185538}
        \\{"h":"h2","g":"g3","n":372,"v":185538}
        \\{"h":"h1","g":"g2","n":280,"v":143800}
        \\{"h":"h3","g":"g2","n":280,"v":143800}
        \\{"h":"h2","g":"g1","n":351,"v":179098}
        \\{"h":"h0","g":"g1","n":351,"v":179098}
        \\{"h":"h1","g":"g0","n":360,"v":179280}
        \\{"h":"h3","g":"g0","n":360,"v":179280}
        \\{"h":"h2","g":"g4","n":293,"v":145506}
        \\{"h":"h0","g":"g4","n":293,"v":145506}
        \\{"h":"h3","g":"g3","n":325,"v":167085}
        \\{"h":"h1","g":"g3","n":325,"v":167085}
        \\{"h":"h0","g":"g2","n":360,"v":177420}
        \\{"h":"h2","g":"g2","n":360,"v":177420}
        \\
    , "SELECT e.h, d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s JOIN " ++
        "'kd2.parquet' e ON d.k = e.k GROUP BY e.h, d.g");
    _ = try expectText(
        \\{"h":"h1","g":"g1","n":315,"v":154005}
        \\{"h":"h3","g":"g1","n":315,"v":154005}
        \\{"h":"h2","g":"g0","n":333,"v":166910}
        \\{"h":"h0","g":"g0","n":333,"v":166910}
        \\{"h":"h3","g":"g4","n":372,"v":185394}
        \\{"h":"h1","g":"g4","n":372,"v":185394}
        \\{"h":"h0","g":"g3","n":372,"v":185538}
        \\{"h":"h2","g":"g3","n":372,"v":185538}
        \\{"h":"h1","g":"g2","n":280,"v":143800}
        \\{"h":"h3","g":"g2","n":280,"v":143800}
        \\{"h":"h2","g":"g1","n":351,"v":179098}
        \\{"h":"h0","g":"g1","n":351,"v":179098}
        \\{"h":"h1","g":"g0","n":360,"v":179280}
        \\{"h":"h3","g":"g0","n":360,"v":179280}
        \\{"h":"h2","g":"g4","n":293,"v":145506}
        \\{"h":"h0","g":"g4","n":293,"v":145506}
        \\{"h":"h3","g":"g3","n":325,"v":167085}
        \\{"h":"h1","g":"g3","n":325,"v":167085}
        \\{"h":"h0","g":"g2","n":360,"v":177420}
        \\{"h":"h2","g":"g2","n":360,"v":177420}
        \\
    , "SELECT e.h, d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.uu = d.uu " ++
        "JOIN 'kd2.parquet' e ON d.dt = e.dt AND f.s = e.s GROUP BY e.h, d.g");
    _ = try expectText(
        \\{"h":"h1","g":"g1","n":315}
        \\{"h":"h3","g":"g1","n":315}
        \\{"h":"h2","g":"g0","n":333}
        \\{"h":"h0","g":"g0","n":333}
        \\{"h":"h3","g":"g4","n":372}
        \\{"h":"h1","g":"g4","n":372}
        \\{"h":"h0","g":"g3","n":372}
        \\{"h":"h2","g":"g3","n":372}
        \\{"h":"h1","g":"g2","n":280}
        \\{"h":"h3","g":"g2","n":280}
        \\{"h":"h2","g":"g1","n":351}
        \\{"h":"h0","g":"g1","n":351}
        \\{"h":"h1","g":"g0","n":360}
        \\{"h":"h3","g":"g0","n":360}
        \\{"h":"h2","g":"g4","n":293}
        \\{"h":"h0","g":"g4","n":293}
        \\{"h":"h3","g":"g3","n":325}
        \\{"h":"h1","g":"g3","n":325}
        \\{"h":"h0","g":"g2","n":360}
        \\{"h":"h2","g":"g2","n":360}
        \\
    , "SELECT e.h, d.g, count(*) AS n FROM 'kf.parquet' f JOIN 'kd2.parquet' e ON f.k = e.k JOIN 'kd.parquet' d" ++
        " ON f.u4 = d.w8 AND e.ts = d.ts GROUP BY e.h, d.g");
    // The streamed table's filter is the rows probed; a build its filter empties joins nothing; a join that returns
    // rows keeps probe order, then build order; the streamed table is the largest wherever it is written; unsigned
    // keys print as themselves.
    _ = try expectText(
        \\{"g":"g2","n":211,"v":10016}
        \\{"g":"g4","n":208,"v":9936}
        \\{"g":"g1","n":208,"v":10304}
        \\{"g":"g0","n":197,"v":9465}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s WHERE f.v " ++
        "< 100 AND d.g <> 'g3' GROUP BY d.g");
    _ = try expectText(
        \\{"n":0}
        \\
    , "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s WHERE d.k < 0");
    _ = try expectText(
        \\{"v":53,"s":"key-1","g":"g1"}
        \\{"v":106,"s":"key-2","g":"g2"}
        \\{"v":280,"s":"key-0","g":"g0"}
        \\{"v":333,"s":"key-1","g":"g1"}
        \\{"v":386,"s":"key-2","g":"g2"}
        \\{"v":120,"s":"key-0","g":"g0"}
        \\{"v":173,"s":"key-1","g":"g1"}
        \\{"v":226,"s":"key-2","g":"g2"}
        \\{"v":13,"s":"key-1","g":"g1"}
        \\{"v":66,"s":"key-2","g":"g2"}
        \\{"v":240,"s":"key-0","g":"g0"}
        \\{"v":293,"s":"key-1","g":"g1"}
        \\{"v":346,"s":"key-2","g":"g2"}
        \\{"v":80,"s":"key-0","g":"g0"}
        \\{"v":133,"s":"key-1","g":"g1"}
        \\{"v":186,"s":"key-2","g":"g2"}
        \\{"v":360,"s":"key-0","g":"g0"}
        \\{"v":26,"s":"key-2","g":"g2"}
        \\{"v":200,"s":"key-0","g":"g0"}
        \\{"v":253,"s":"key-1","g":"g1"}
        \\{"v":306,"s":"key-2","g":"g2"}
        \\
    , "SELECT f.v, d.s, d.g FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s AND f.p = d.p WHERE d.k < 3 " ++
        "AND f.v < 400");
    _ = try expectText(
        \\{"h":"h1","n":818}
        \\{"h":"h3","n":818}
        \\{"h":"h2","n":819}
        \\{"h":"h0","n":819}
        \\
    , "SELECT e.h, count(*) AS n FROM 'kd2.parquet' e, 'kf.parquet' f WHERE e.uu = f.uu AND e.d38 = f.de GROUP " ++
        "BY e.h");
    _ = try expectText(
        \\{"u8":18000000000000000000,"u4":3000000000,"n":51}
        \\{"u8":18000000000000000001,"u4":3000000001,"n":54}
        \\{"u8":18000000000000000002,"u4":3000000002,"n":54}
        \\
    , "SELECT d.u8, f.u4, count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.u8 = d.u8 WHERE f.k < 3 " ++
        "GROUP BY d.u8, f.u4 ORDER BY d.u8");
}

test "rebuild query: local globs on either side widen the key and the amount before grouping" {
    const dir = "src/engine/rebuild/testdata/";
    // Frozen db97b030 over one match: {"n":208}
    _ = try expectText("{\"n\":208}\n", "select count(*) as n from '" ++ dir ++ "bi*.parquet' a" ++
        " join '" ++ dir ++ "build.parquet' b on a.k = b.k");
    const sales = "'" ++ dir ++ "*store_sales.parquet' s";
    const dim = "'" ++ dir ++ "int_widens_store_sales.parquet' d";
    const head = "select s.ss_quantity, sum(s.ss_net_profit) as profit, count(*) as n from ";
    const tail = " on s.ss_quantity = d.ss_quantity group by s.ss_quantity";
    // Frozen db97b030 for both orders, including the INTEGER arm of the DECIMAL sum:
    const want =
        \\{"ss_quantity":10,"profit":3.00,"n":3}
        \\{"ss_quantity":11,"profit":3.00,"n":3}
        \\
    ;
    _ = try expectText(want, head ++ sales ++ " join " ++ dim ++ tail);
    _ = try expectText(want, head ++ dim ++ " join " ++ sales ++ tail);
    // Frozen db97b030 with both bindings of the glob:
    _ = try expectText(
        \\{"ss_quantity":10,"profit":9.00,"n":9}
        \\{"ss_quantity":11,"profit":9.00,"n":9}
        \\
    , head ++ sales ++ " join '" ++ dir ++ "*store_sales.parquet' d" ++ tail);
    // Frozen db97b030: {"n":6}. A single table is outside the join route.
    try expectDeclined(.from, "select count(*) as n from " ++ sales);
}

test "rebuild query: globs check layout and only require compatible types on read columns" {
    const dir = "src/engine/rebuild/testdata/";
    // Frozen db97b030, swapped k/amount and missing name: zpq query: schema mismatch across inputs
    try expectDeclined(.arm_layout, "select count(*) as n from '" ++ dir ++ "probe*.parquet' a" ++
        " join '" ++ dir ++ "build.parquet' b on a.k = b.k");
    try expectDeclined(.arm_layout, "select count(*) as n from '" ++ dir ++ "probe.parquet' a" ++
        " join '" ++ dir ++ "build*.parquet' b on a.k = b.k");
    const mixed = "select count(*) as n from 'ci/fixtures/parquet/mixed_*6.parquet' a" ++
        " join 'ci/fixtures/parquet/mixed_bigint.parquet' b on ";
    // Frozen db97b030: zpq query: the join compares h with a key of another SQL type; a join's keys must share one
    try expectDeclined(.arm_types, mixed ++ "a.h = b.h");
    // Frozen db97b030 without h: {"n":16}
    _ = try expectText("{\"n\":16}\n", mixed ++ "a.g = b.g");
    // Frozen db97b030: zpq query: no files matched FROM table: src/engine/rebuild/testdata/nothing*.parquet
    try expectDeclined(.from, "select count(*) as n from '" ++ dir ++ "nothing*.parquet' a" ++
        " join '" ++ dir ++ "build.parquet' b on a.k = b.k");
    try expectDeclined(.from, "select count(*) as n from 's3://bucket/*.parquet' a join 'build' b on a.k = b.k");
}

test "rebuild query: a glob filter sees the same widened values as the join and sum" {
    const sql = "select sum(s.ss_net_profit) as p, count(*) as n" ++
        " from 'src/engine/rebuild/testdata/*store_sales.parquet' s" ++
        " join 'src/engine/rebuild/testdata/int_widens_store_sales.parquet' d on s.ss_quantity = d.ss_quantity" ++
        " where ";
    // Frozen db97b030 for both: {"p":6.00,"n":6}. One file stores profit as INTEGER, another stores
    // quantity as INTEGER. The thresholds are DECIMAL and BIGINT in the settled relation.
    _ = try expectText("{\"p\":6.00,\"n\":6}\n", sql ++ "s.ss_net_profit > 0.50");
    _ = try expectText("{\"p\":6.00,\"n\":6}\n", sql ++ "s.ss_quantity < 2147483648");
    // Frozen db97b030: {"p":null,"n":0}
    _ = try expectText("{\"p\":null,\"n\":0}\n", sql ++ "s.ss_net_profit > 1.00");
    // Frozen db97b030: {"p":3.00,"n":3}
    _ = try expectText("{\"p\":3.00,\"n\":3}\n", sql ++ "d.ss_quantity > 10");
}

test "rebuild query: mixed int/uint and float/double globs widen for joins, filters, rows and unqualified refs" {
    const engine_write = @import("../write.zig");
    const consumer = @import("../../core/consumer.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    const schema = @import("../../core/schema.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p0 = try std.fmt.allocPrint(a, "{s}/g0.parquet", .{tmp.path});
    const p1 = try std.fmt.allocPrint(a, "{s}/g1.parquet", .{tmp.path});
    const pd = try std.fmt.allocPrint(a, "{s}/dim.parquet", .{tmp.path});
    const int32_s: schema.LogicalType = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = true } };
    const int32_u: schema.LogicalType = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    const int64_s: schema.LogicalType = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } };
    const utf8: schema.LogicalType = .{ .STRING = .{} };
    const files = [_]struct { path: []const u8, cols: []const expr_agg.OutputCol, rows: i64 }{
        .{ .path = p0, .rows = 2, .cols = &.{
            .{ .name = "k", .col = .{ .i32 = .{ .values = @constCast(&[_]i32{ 1, 2 }) } }, .parquet_type = .INT32, .nullable = false, .logical_type = int32_s },
            .{ .name = "v", .col = .{ .i32 = .{ .values = @constCast(&[_]i32{ 10, -5 }) } }, .parquet_type = .INT32, .nullable = false, .logical_type = int32_s },
            .{ .name = "f", .col = .{ .f32 = .{ .values = @constCast(&[_]f32{ 1.5, 2.5 }) } }, .parquet_type = .FLOAT, .nullable = false },
        } },
        .{ .path = p1, .rows = 2, .cols = &.{
            .{ .name = "k", .col = .{ .i32 = .{ .values = @constCast(&[_]i32{ @bitCast(@as(u32, 3_000_000_000)), 2 }) } }, .parquet_type = .INT32, .nullable = false, .logical_type = int32_u },
            .{ .name = "v", .col = .{ .i32 = .{ .values = @constCast(&[_]i32{ @bitCast(@as(u32, 4_000_000_000)), 7 }) } }, .parquet_type = .INT32, .nullable = false, .logical_type = int32_u },
            .{ .name = "f", .col = .{ .f64 = .{ .values = @constCast(&[_]f64{ 0.25, 3.5 }) } }, .parquet_type = .DOUBLE, .nullable = false },
        } },
        .{ .path = pd, .rows = 3, .cols = &.{
            .{ .name = "k", .col = .{ .i64 = .{ .values = @constCast(&[_]i64{ 1, 2, 3_000_000_000 }) } }, .parquet_type = .INT64, .nullable = false, .logical_type = int64_s },
            .{ .name = "lbl", .col = .{ .string = .{ .values = @constCast(&[_][]const u8{ "one", "two", "big" }) } }, .parquet_type = .BYTE_ARRAY, .nullable = false, .logical_type = utf8 },
        } },
    };
    for (files) |spec| {
        const fd = try engine_write.createFile(spec.path);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        _ = try consumer.writeAggregateRows(a, sink.sink(), spec.cols, spec.rows, .SNAPPY, .{}, .{});
    }

    const from = try std.fmt.allocPrint(a, " FROM '{s}/g*.parquet' g JOIN '{s}' d ON g.k = d.k", .{ tmp.path, pd });
    // Verbatim frozen db97b030 CLI output at -j1, -j2 and -j16:
    //   {"lbl":"big","sv":4000000000,"sf":0.25,"n":1}
    //   {"lbl":"one","sv":10,"sf":1.5,"n":1}
    //   {"lbl":"two","sv":7,"sf":3.5,"n":1}
    _ = try expectText(
        \\{"lbl":"big","sv":4000000000,"sf":0.25,"n":1}
        \\{"lbl":"one","sv":10,"sf":1.5,"n":1}
        \\{"lbl":"two","sv":7,"sf":3.5,"n":1}
        \\
    , try std.fmt.allocPrint(a, "SELECT d.lbl, sum(g.v) AS sv, sum(g.f) AS sf, count(*) AS n{s} WHERE g.v > 0 AND g.f >= 0.25 GROUP BY d.lbl ORDER BY d.lbl", .{from}));

    // Settled FLOAT+DOUBLE becomes DOUBLE, so P6 row-returning join accepts it.
    // Verbatim frozen db97b030 CLI output at -j1, -j2 and -j16:
    _ = try expectText(
        \\{"lbl":"one","k":1,"v":10,"f":1.5}
        \\{"lbl":"two","k":2,"v":7,"f":3.5}
        \\{"lbl":"big","k":3000000000,"v":4000000000,"f":0.25}
        \\
    , try std.fmt.allocPrint(a, "SELECT d.lbl, g.k, g.v, g.f{s} WHERE g.v >= 7 ORDER BY g.k", .{from}));

    // Unqualified column resolution and case-wrong UnknownColumn on a glob relation (B1 fileHas fix).
    // Verbatim frozen db97b030 CLI at -j1, -j2 and -j16: {"lbl":"big","n":1}
    _ = try expectText(
        "{\"lbl\":\"big\",\"n\":1}\n",
        try std.fmt.allocPrint(a, "SELECT lbl, count(*) AS n{s} WHERE v > 2000000000 GROUP BY lbl", .{from}),
    );
    // Verbatim frozen db97b030 CLI: zpq query: unknown column referenced in expression
    try expectRaised(error.UnknownColumn, try std.fmt.allocPrint(a, "SELECT count(*) AS n{s} WHERE g.V > 0", .{from}));
}

test "rebuild query: an outer join passes on every probe row WHERE kept, once when nothing matches, and no other row" {
    // `kf` streams three row groups; its WHERE keeps rows in the middle of each, one of them with a NULL key. Every
    // kept row has its matches in `kd` (three a key) or one row of NULLs: a key `kd` lacks, a NULL key. A row WHERE
    // dropped is not a probe row and gets no padded row. Direct rows, then counts; the frozen CLI's rows throughout.
    const stats = try expectText(
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":990,"k":230,"g":null}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":25,"k":null,"g":null}
        \\{"v":990,"k":270,"g":null}
        \\{"v":4,"k":228,"g":null}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":4,"k":268,"g":null}
        \\{"v":25,"k":205,"g":null}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":25,"k":245,"g":null}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v = 4 OR f.v = 25" ++
        " OR f.v = 990");
    // One signed integer key: the step is `KeyProbe`'s, at every fanout. Its WHERE keeps fifteen rows, in each row
    // group with dropped rows before the first and after the last, and the rows that cannot match (the NULL key
    // among them) never reach its hash probe: the hash operator probes every row it keeps.
    try testing.expectEqual(@as(u64, 15), stats.kept);
    try testing.expect(stats.probed < stats.kept);
    _ = try expectText("{\"n\":30,\"m\":23,\"v\":11155}\n", "SELECT count(*) AS n, count(d.k) AS m, " ++
        "sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v = 4 OR f.v = 25 OR f.v" ++
        " = 990");
    // An ON condition on the padded table alone filters its build: here to nothing, so every row is padded.
    _ = try expectText(
        \\{"v":4,"k":148,"g":null}
        \\{"v":4,"k":188,"g":null}
        \\{"v":4,"k":228,"g":null}
        \\{"v":4,"k":268,"g":null}
        \\{"v":4,"k":28,"g":null}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.k < 0 WHERE f.v = 4");
    _ = try expectText("{\"n\":5,\"m\":0,\"v\":20}\n", "SELECT count(*) AS n, count(d.k) AS m, sum(f.v) " ++
        "AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.k < 0 WHERE f.v = 4");
    // NULL keys alone: none matches, each is kept.
    _ = try expectText(
        \\{"v":41,"k":null,"g":null}
        \\{"v":82,"k":null,"g":null}
        \\{"v":123,"k":null,"g":null}
        \\{"v":164,"k":null,"g":null}
        \\{"v":205,"k":null,"g":null}
        \\{"v":246,"k":null,"g":null}
        \\{"v":287,"k":null,"g":null}
        \\{"v":25,"k":null,"g":null}
        \\{"v":66,"k":null,"g":null}
        \\{"v":107,"k":null,"g":null}
        \\{"v":148,"k":null,"g":null}
        \\{"v":189,"k":null,"g":null}
        \\{"v":230,"k":null,"g":null}
        \\{"v":271,"k":null,"g":null}
        \\{"v":9,"k":null,"g":null}
        \\{"v":50,"k":null,"g":null}
        \\{"v":91,"k":null,"g":null}
        \\{"v":132,"k":null,"g":null}
        \\{"v":173,"k":null,"g":null}
        \\{"v":214,"k":null,"g":null}
        \\{"v":255,"k":null,"g":null}
        \\{"v":296,"k":null,"g":null}
        \\{"v":34,"k":null,"g":null}
        \\{"v":75,"k":null,"g":null}
        \\{"v":116,"k":null,"g":null}
        \\{"v":157,"k":null,"g":null}
        \\{"v":198,"k":null,"g":null}
        \\{"v":239,"k":null,"g":null}
        \\{"v":280,"k":null,"g":null}
        \\{"v":18,"k":null,"g":null}
        \\{"v":59,"k":null,"g":null}
        \\{"v":100,"k":null,"g":null}
        \\{"v":141,"k":null,"g":null}
        \\{"v":182,"k":null,"g":null}
        \\{"v":223,"k":null,"g":null}
        \\{"v":264,"k":null,"g":null}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.k IS NULL AND f.v" ++
        " < 300");
    _ = try expectText("{\"n\":36,\"m\":0,\"v\":5490}\n", "SELECT count(*) AS n, count(d.k) AS m, " ++
        "sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.k IS NULL AND f.v < 300");
    // The smaller table preserved, the larger padded: each `kd2` row meets some seventeen `kf` rows, more than one
    // drain of pairs for the batch, and the ON's other condition accepts the last few of them, or none. A row is
    // padded once only when every one of its candidates failed, in whichever drain they came.
    _ = try expectText(
        \\{"k":3,"h":"h1","v":999}
        \\{"k":3,"h":"h1","v":959}
        \\{"k":3,"h":"h1","v":919}
        \\{"k":15,"h":"h1","v":915}
        \\{"k":15,"h":"h1","v":995}
        \\{"k":27,"h":"h1","v":991}
        \\{"k":27,"h":"h1","v":951}
        \\{"k":39,"h":"h1","v":947}
        \\{"k":51,"h":"h1","v":983}
        \\{"k":51,"h":"h1","v":943}
        \\{"k":63,"h":"h1","v":null}
        \\{"k":75,"h":"h1","v":975}
        \\{"k":87,"h":"h1","v":971}
        \\{"k":99,"h":"h1","v":null}
        \\{"k":111,"h":"h1","v":null}
        \\{"k":123,"h":"h1","v":null}
        \\{"k":135,"h":"h1","v":null}
        \\{"k":147,"h":"h1","v":null}
        \\{"k":9,"h":"h1","v":997}
        \\{"k":9,"h":"h1","v":957}
        \\{"k":21,"h":"h1","v":953}
        \\{"k":21,"h":"h1","v":913}
        \\{"k":33,"h":"h1","v":989}
        \\{"k":45,"h":"h1","v":985}
        \\{"k":45,"h":"h1","v":945}
        \\{"k":57,"h":"h1","v":981}
        \\{"k":69,"h":"h1","v":977}
        \\{"k":81,"h":"h1","v":null}
        \\{"k":93,"h":"h1","v":null}
        \\{"k":105,"h":"h1","v":null}
        \\{"k":117,"h":"h1","v":null}
        \\{"k":129,"h":"h1","v":null}
        \\{"k":141,"h":"h1","v":null}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k AND f.v > e.k + 880 " ++
        "WHERE e.h = 'h1' AND e.k < 150");
    _ = try expectText("{\"n\":33,\"m\":21,\"v\":20245}\n", "SELECT count(*) AS n, count(f.k) AS m, " ++
        "sum(f.v) AS v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k AND f.v > e.k + 880 WHERE e.h =" ++
        " 'h1' AND e.k < 150");
    _ = try expectText(
        \\{"k":3,"h":"h1","v":null}
        \\{"k":15,"h":"h1","v":null}
        \\{"k":27,"h":"h1","v":null}
        \\{"k":39,"h":"h1","v":null}
        \\{"k":51,"h":"h1","v":null}
        \\{"k":63,"h":"h1","v":null}
        \\{"k":75,"h":"h1","v":null}
        \\{"k":87,"h":"h1","v":null}
        \\{"k":99,"h":"h1","v":null}
        \\{"k":111,"h":"h1","v":null}
        \\{"k":123,"h":"h1","v":null}
        \\{"k":135,"h":"h1","v":null}
        \\{"k":147,"h":"h1","v":null}
        \\{"k":9,"h":"h1","v":null}
        \\{"k":21,"h":"h1","v":null}
        \\{"k":33,"h":"h1","v":null}
        \\{"k":45,"h":"h1","v":null}
        \\{"k":57,"h":"h1","v":null}
        \\{"k":69,"h":"h1","v":null}
        \\{"k":81,"h":"h1","v":null}
        \\{"k":93,"h":"h1","v":null}
        \\{"k":105,"h":"h1","v":null}
        \\{"k":117,"h":"h1","v":null}
        \\{"k":129,"h":"h1","v":null}
        \\{"k":141,"h":"h1","v":null}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k AND f.v > e.k + 5000 " ++
        "WHERE e.h = 'h1' AND e.k < 150");
    _ = try expectText("{\"n\":25,\"m\":0,\"v\":null}\n", "SELECT count(*) AS n, count(f.k) AS m, " ++
        "sum(f.v) AS v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k AND f.v > e.k + 5000 WHERE e.h " ++
        "= 'h1' AND e.k < 150");
    _ = try expectText(
        \\{"k":3,"h":"h1","v":159}
        \\{"k":3,"h":"h1","v":439}
        \\{"k":3,"h":"h1","v":719}
        \\{"k":3,"h":"h1","v":999}
        \\{"k":3,"h":"h1","v":279}
        \\{"k":3,"h":"h1","v":559}
        \\{"k":3,"h":"h1","v":839}
        \\{"k":3,"h":"h1","v":119}
        \\{"k":3,"h":"h1","v":399}
        \\{"k":3,"h":"h1","v":679}
        \\{"k":3,"h":"h1","v":959}
        \\{"k":3,"h":"h1","v":519}
        \\{"k":3,"h":"h1","v":799}
        \\{"k":3,"h":"h1","v":79}
        \\{"k":3,"h":"h1","v":359}
        \\{"k":3,"h":"h1","v":639}
        \\{"k":3,"h":"h1","v":919}
        \\{"k":0,"h":"h2","v":280}
        \\{"k":0,"h":"h2","v":560}
        \\{"k":0,"h":"h2","v":840}
        \\{"k":0,"h":"h2","v":120}
        \\{"k":0,"h":"h2","v":400}
        \\{"k":0,"h":"h2","v":680}
        \\{"k":0,"h":"h2","v":960}
        \\{"k":0,"h":"h2","v":240}
        \\{"k":0,"h":"h2","v":520}
        \\{"k":0,"h":"h2","v":800}
        \\{"k":0,"h":"h2","v":80}
        \\{"k":0,"h":"h2","v":360}
        \\{"k":0,"h":"h2","v":640}
        \\{"k":0,"h":"h2","v":920}
        \\{"k":0,"h":"h2","v":200}
        \\{"k":0,"h":"h2","v":480}
        \\{"k":0,"h":"h2","v":760}
        \\{"k":3,"h":"h3","v":159}
        \\{"k":3,"h":"h3","v":439}
        \\{"k":3,"h":"h3","v":719}
        \\{"k":3,"h":"h3","v":999}
        \\{"k":3,"h":"h3","v":279}
        \\{"k":3,"h":"h3","v":559}
        \\{"k":3,"h":"h3","v":839}
        \\{"k":3,"h":"h3","v":119}
        \\{"k":3,"h":"h3","v":399}
        \\{"k":3,"h":"h3","v":679}
        \\{"k":3,"h":"h3","v":959}
        \\{"k":3,"h":"h3","v":519}
        \\{"k":3,"h":"h3","v":799}
        \\{"k":3,"h":"h3","v":79}
        \\{"k":3,"h":"h3","v":359}
        \\{"k":3,"h":"h3","v":639}
        \\{"k":3,"h":"h3","v":919}
        \\{"k":0,"h":"h0","v":280}
        \\{"k":0,"h":"h0","v":560}
        \\{"k":0,"h":"h0","v":840}
        \\{"k":0,"h":"h0","v":120}
        \\{"k":0,"h":"h0","v":400}
        \\{"k":0,"h":"h0","v":680}
        \\{"k":0,"h":"h0","v":960}
        \\{"k":0,"h":"h0","v":240}
        \\{"k":0,"h":"h0","v":520}
        \\{"k":0,"h":"h0","v":800}
        \\{"k":0,"h":"h0","v":80}
        \\{"k":0,"h":"h0","v":360}
        \\{"k":0,"h":"h0","v":640}
        \\{"k":0,"h":"h0","v":920}
        \\{"k":0,"h":"h0","v":200}
        \\{"k":0,"h":"h0","v":480}
        \\{"k":0,"h":"h0","v":760}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k WHERE e.k < 4");
    _ = try expectText("{\"n\":68,\"m\":68,\"v\":36606}\n", "SELECT count(*) AS n, count(f.k) AS m, " ++
        "sum(f.v) AS v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k WHERE e.k < 4");
    // WHERE is met after the join. A matched row it drops is gone, not padded; a padded row it keeps stays. Where it
    // cannot keep a padded row the join is INNER (`simplifyLeftJoins`).
    _ = try expectText(
        \\{"v":2,"k":234,"g":null}
        \\{"v":0,"k":200,"g":null}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < 3 AND (d.g IS" ++
        " NULL OR d.g = 'g1')");
    _ = try expectText("{\"n\":2,\"m\":0,\"v\":2}\n", "SELECT count(*) AS n, count(d.k) AS m, sum(f.v) " ++
        "AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < 3 AND (d.g IS NULL OR d.g = " ++
        "'g1')");
    _ = try expectText("", "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k =" ++
        " d.k WHERE f.v < 3 AND d.g = 'g1'");
    _ = try expectText("{\"n\":0,\"m\":0,\"v\":null}\n", "SELECT count(*) AS n, count(d.k) AS m, " ++
        "sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < 3 AND d.g = 'g1'");
    // No probe row: no row, and the counts of none.
    _ = try expectText("", "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k =" ++
        " d.k WHERE f.v < 0");
    _ = try expectText("{\"n\":0,\"m\":0,\"v\":null}\n", "SELECT count(*) AS n, count(d.k) AS m, " ++
        "sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < 0");
}

test "rebuild query: a two-table RIGHT JOIN is the LEFT JOIN of its tables the other way round" {
    // The second table is preserved and streams, whichever is larger; the select list and its names are as written.
    // The frozen CLI's rows, in its order, direct and counted.
    _ = try expectText(
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":2,"s_store_id":"store-B"}
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":2,"s_store_id":"store-B"}
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":2,"s_store_id":"store-B"}
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":2,"s_store_id":"store-B"}
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":2,"s_store_id":"store-B"}
        \\{"ss_quantity":7,"ss_store_sk":5,"s_store_id":null}
        \\{"ss_quantity":7,"ss_store_sk":8,"s_store_id":null}
        \\
    , "SELECT ss.ss_quantity, ss.ss_store_sk, s.s_store_id FROM 'store.parquet' s RIGHT JOIN " ++
        "'store_sales.parquet' ss ON ss.ss_store_sk = s.s_store_sk WHERE ss.ss_quantity = 7 AND ss.ss_item_sk < 9");
    _ = try expectText("{\"n\":17,\"m\":11,\"q\":119}\n", "SELECT count(*) AS n, count(s.s_store_sk) AS " ++
        "m, sum(ss.ss_quantity) AS q FROM 'store.parquet' s RIGHT JOIN 'store_sales.parquet' ss ON ss.ss_store_sk" ++
        " = s.s_store_sk WHERE ss.ss_quantity = 7 AND ss.ss_item_sk < 9");
    _ = try expectText(
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-A"}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-B"}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-C"}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-D"}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":null}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-F"}
        \\{"ss_quantity":null,"ss_store_sk":null,"s_store_id":"store-G"}
        \\
    , "SELECT ss.ss_quantity, ss.ss_store_sk, s.s_store_id FROM 'store_sales.parquet' ss RIGHT JOIN " ++
        "'store.parquet' s ON ss.ss_store_sk = s.s_store_sk AND ss.ss_quantity = 7 AND ss.ss_item_sk < 4");
    _ = try expectText("{\"n\":7,\"m\":7,\"q\":null}\n", "SELECT count(*) AS n, count(s.s_store_sk) AS " ++
        "m, sum(ss.ss_quantity) AS q FROM 'store_sales.parquet' ss RIGHT JOIN 'store.parquet' s ON ss.ss_store_sk" ++
        " = s.s_store_sk AND ss.ss_quantity = 7 AND ss.ss_item_sk < 4");
    _ = try expectText(
        \\{"k":3,"h":"h1","v":null}
        \\{"k":6,"h":"h2","v":null}
        \\{"k":9,"h":"h3","v":null}
        \\{"k":12,"h":"h0","v":null}
        \\{"k":15,"h":"h1","v":null}
        \\{"k":18,"h":"h2","v":null}
        \\{"k":21,"h":"h3","v":null}
        \\{"k":24,"h":"h0","v":null}
        \\{"k":27,"h":"h1","v":null}
        \\{"k":0,"h":"h2","v":null}
        \\{"k":3,"h":"h3","v":null}
        \\{"k":6,"h":"h0","v":null}
        \\{"k":9,"h":"h1","v":null}
        \\{"k":12,"h":"h2","v":null}
        \\{"k":15,"h":"h3","v":null}
        \\{"k":18,"h":"h0","v":null}
        \\{"k":21,"h":"h1","v":null}
        \\{"k":24,"h":"h2","v":null}
        \\{"k":27,"h":"h3","v":null}
        \\{"k":0,"h":"h0","v":null}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kf.parquet' f RIGHT JOIN 'kd2.parquet' e ON f.k = e.k AND f.v < 30 WHERE e.k " ++
        "< 30");
    // The CLI's lookup join refuses a RIGHT JOIN whose padded table repeats a key ("holds a key of k twice: this
    // build joins N:1 only") or whose ON has a condition over both tables ("a LEFT JOIN's ON is one key equality
    // with the largest table"). The rows here are the frozen CLI's for the same join written LEFT, which its hash
    // join answers.
    _ = try expectText(
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":990,"k":230,"g":null}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":25,"k":null,"g":null}
        \\{"v":990,"k":270,"g":null}
        \\{"v":4,"k":228,"g":null}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":4,"k":268,"g":null}
        \\{"v":25,"k":205,"g":null}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":25,"k":245,"g":null}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kd.parquet' d RIGHT JOIN 'kf.parquet' f ON f.k = d.k WHERE f.v = 4 OR f.v = " ++
        "25 OR f.v = 990");
    _ = try expectText("{\"n\":30,\"m\":23,\"v\":11155}\n", "SELECT count(*) AS n, count(d.k) AS m, " ++
        "sum(f.v) AS v FROM 'kd.parquet' d RIGHT JOIN 'kf.parquet' f ON f.k = d.k WHERE f.v = 4 OR f.v = 25 OR " ++
        "f.v = 990");
    _ = try expectText(
        \\{"v":1,"k":37,"g":null}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":1,"k":77,"g":null}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":1,"k":117,"g":null}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":1,"k":157,"g":null}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":1,"k":197,"g":null}
        \\{"v":0,"k":200,"g":null}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kd.parquet' d RIGHT JOIN 'kf.parquet' f ON f.k = d.k AND d.g < 'g2' WHERE f.v" ++
        " < 2");
    _ = try expectText(
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":8,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":1,"ss_store_sk":1,"s_store_id":"store-A"}
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":8,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":1,"ss_store_sk":1,"s_store_id":"store-A"}
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":8,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":1,"ss_store_sk":1,"s_store_id":"store-A"}
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":8,"ss_store_sk":null,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":1,"s_store_id":"store-A"}
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":8,"ss_store_sk":7,"s_store_id":"store-G"}
        \\{"ss_quantity":1,"ss_store_sk":1,"s_store_id":"store-A"}
        \\{"ss_quantity":8,"ss_store_sk":1,"s_store_id":null}
        \\{"ss_quantity":1,"ss_store_sk":4,"s_store_id":"store-D"}
        \\{"ss_quantity":8,"ss_store_sk":4,"s_store_id":null}
        \\
    , "SELECT ss.ss_quantity, ss.ss_store_sk, s.s_store_id FROM 'store.parquet' s RIGHT JOIN " ++
        "'store_sales.parquet' ss ON ss.ss_store_sk = s.s_store_sk AND ss.ss_quantity < s.s_store_sk + 3 WHERE " ++
        "ss.ss_quantity < 9 AND ss.ss_item_sk < 5");
    _ = try expectText("{\"n\":33,\"m\":20,\"q\":152}\n", "SELECT count(*) AS n, count(s.s_store_sk) AS " ++
        "m, sum(ss.ss_quantity) AS q FROM 'store.parquet' s RIGHT JOIN 'store_sales.parquet' ss ON ss.ss_store_sk" ++
        " = s.s_store_sk AND ss.ss_quantity < s.s_store_sk + 3 WHERE ss.ss_quantity < 9 AND ss.ss_item_sk < 5");
    // RIGHT JOIN ... USING and a RIGHT JOIN among three tables are the CLI's error ("a join is a tree of N:1
    // tables"): declined.
    try expectDeclined(.join_kind, "SELECT count(*) AS n FROM 'kf.parquet' f RIGHT JOIN 'kd.parquet' d " ++
        "USING (k)");
}

test "rebuild query: outer joins in a chain, beside inner joins, and INNER where the WHERE makes them so" {
    // A padded table's key is NULL where it was padded, so the next join keyed on it matches nothing there and pads
    // in turn. The frozen CLI's rows.
    _ = try expectText(
        \\{"v":4,"k":148,"g":"g3","h":null}
        \\{"v":4,"k":148,"g":"g3","h":null}
        \\{"v":25,"k":85,"g":"g0","h":null}
        \\{"v":25,"k":85,"g":"g0","h":null}
        \\{"v":25,"k":85,"g":"g0","h":null}
        \\{"v":990,"k":230,"g":null,"h":null}
        \\{"v":4,"k":188,"g":"g3","h":null}
        \\{"v":4,"k":188,"g":"g3","h":null}
        \\{"v":4,"k":188,"g":"g3","h":null}
        \\{"v":25,"k":null,"g":null,"h":null}
        \\{"v":990,"k":270,"g":null,"h":null}
        \\{"v":4,"k":228,"g":null,"h":null}
        \\{"v":25,"k":165,"g":"g0","h":"h3"}
        \\{"v":25,"k":165,"g":"g0","h":"h1"}
        \\{"v":25,"k":165,"g":"g0","h":"h3"}
        \\{"v":25,"k":165,"g":"g0","h":"h1"}
        \\{"v":25,"k":165,"g":"g0","h":"h3"}
        \\{"v":25,"k":165,"g":"g0","h":"h1"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\{"v":4,"k":268,"g":null,"h":null}
        \\{"v":25,"k":205,"g":null,"h":null}
        \\{"v":990,"k":70,"g":"g0","h":null}
        \\{"v":990,"k":70,"g":"g0","h":null}
        \\{"v":990,"k":70,"g":"g0","h":null}
        \\{"v":4,"k":28,"g":"g3","h":null}
        \\{"v":4,"k":28,"g":"g3","h":null}
        \\{"v":4,"k":28,"g":"g3","h":null}
        \\{"v":25,"k":245,"g":null,"h":null}
        \\{"v":990,"k":110,"g":"g0","h":null}
        \\{"v":990,"k":110,"g":"g0","h":null}
        \\{"v":990,"k":110,"g":"g0","h":null}
        \\
    , "SELECT f.v, f.k, d.g, e.h FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k LEFT JOIN " ++
        "'kd2.parquet' e ON d.k = e.k WHERE f.v = 4 OR f.v = 25 OR f.v = 990");
    _ = try expectText("{\"n\":14983,\"m\":13468,\"o\":6722,\"v\":7481769}\n", "SELECT count(*) AS n, " ++
        "count(d.k) AS m, count(e.k) AS o, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k LEFT JOIN 'kd2.parquet' e ON d.k = e.k");
    // Groups come in first-seen order: the streamed table's rows, each with its matches in join order. An outer
    // join's table never streams, however large; a table joined INNER after it may not be joined before it.
    _ = try expectText(
        \\{"g":"g2","h":null,"n":1378,"v":676883}
        \\{"g":"g4","h":null,"n":1363,"v":676586}
        \\{"g":"g1","h":"h1","n":315,"v":154005}
        \\{"g":"g1","h":"h3","n":315,"v":154005}
        \\{"g":"g3","h":null,"n":1328,"v":669312}
        \\{"g":"g0","h":null,"n":1321,"v":654630}
        \\{"g":null,"h":"h2","n":226,"v":114076}
        \\{"g":null,"h":"h0","n":226,"v":114076}
        \\{"g":null,"h":null,"n":1045,"v":522472}
        \\{"g":"g1","h":null,"n":1356,"v":678088}
        \\{"g":"g0","h":"h2","n":333,"v":166910}
        \\{"g":"g0","h":"h0","n":333,"v":166910}
        \\{"g":null,"h":"h3","n":244,"v":121650}
        \\{"g":null,"h":"h1","n":244,"v":121650}
        \\{"g":"g4","h":"h3","n":372,"v":185394}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g3","h":"h0","n":372,"v":185538}
        \\{"g":"g3","h":"h2","n":372,"v":185538}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g2","h":"h3","n":280,"v":143800}
        \\{"g":"g1","h":"h2","n":351,"v":179098}
        \\{"g":"g1","h":"h0","n":351,"v":179098}
        \\{"g":"g0","h":"h1","n":360,"v":179280}
        \\{"g":"g0","h":"h3","n":360,"v":179280}
        \\{"g":"g4","h":"h2","n":293,"v":145506}
        \\{"g":"g4","h":"h0","n":293,"v":145506}
        \\{"g":"g3","h":"h3","n":325,"v":167085}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\{"g":"g2","h":"h0","n":360,"v":177420}
        \\{"g":"g2","h":"h2","n":360,"v":177420}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "LEFT JOIN 'kd2.parquet' e ON f.k = e.k GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":"g2","h":null,"n":1378,"v":676883}
        \\{"g":"g4","h":null,"n":1363,"v":676586}
        \\{"g":"g1","h":"h1","n":315,"v":154005}
        \\{"g":"g1","h":"h3","n":315,"v":154005}
        \\{"g":"g3","h":null,"n":1328,"v":669312}
        \\{"g":"g0","h":null,"n":1321,"v":654630}
        \\{"g":"g1","h":null,"n":1356,"v":678088}
        \\{"g":"g0","h":"h2","n":333,"v":166910}
        \\{"g":"g0","h":"h0","n":333,"v":166910}
        \\{"g":"g4","h":"h3","n":372,"v":185394}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g3","h":"h0","n":372,"v":185538}
        \\{"g":"g3","h":"h2","n":372,"v":185538}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g2","h":"h3","n":280,"v":143800}
        \\{"g":"g1","h":"h2","n":351,"v":179098}
        \\{"g":"g1","h":"h0","n":351,"v":179098}
        \\{"g":"g0","h":"h1","n":360,"v":179280}
        \\{"g":"g0","h":"h3","n":360,"v":179280}
        \\{"g":"g4","h":"h2","n":293,"v":145506}
        \\{"g":"g4","h":"h0","n":293,"v":145506}
        \\{"g":"g3","h":"h3","n":325,"v":167085}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\{"g":"g2","h":"h0","n":360,"v":177420}
        \\{"g":"g2","h":"h2","n":360,"v":177420}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k LEFT " ++
        "JOIN 'kd2.parquet' e ON d.k = e.k GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":"g1","h":"h1","n":315,"v":154005}
        \\{"g":"g1","h":"h3","n":315,"v":154005}
        \\{"g":null,"h":"h2","n":226,"v":114076}
        \\{"g":null,"h":"h0","n":226,"v":114076}
        \\{"g":"g0","h":"h2","n":333,"v":166910}
        \\{"g":"g0","h":"h0","n":333,"v":166910}
        \\{"g":null,"h":"h3","n":244,"v":121650}
        \\{"g":null,"h":"h1","n":244,"v":121650}
        \\{"g":"g4","h":"h3","n":372,"v":185394}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g3","h":"h0","n":372,"v":185538}
        \\{"g":"g3","h":"h2","n":372,"v":185538}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g2","h":"h3","n":280,"v":143800}
        \\{"g":"g1","h":"h2","n":351,"v":179098}
        \\{"g":"g1","h":"h0","n":351,"v":179098}
        \\{"g":"g0","h":"h1","n":360,"v":179280}
        \\{"g":"g0","h":"h3","n":360,"v":179280}
        \\{"g":"g4","h":"h2","n":293,"v":145506}
        \\{"g":"g4","h":"h0","n":293,"v":145506}
        \\{"g":"g3","h":"h3","n":325,"v":167085}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\{"g":"g2","h":"h0","n":360,"v":177420}
        \\{"g":"g2","h":"h2","n":360,"v":177420}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "JOIN 'kd2.parquet' e ON f.k = e.k GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":"g2","h":null,"n":1811,"v":894246}
        \\{"g":"g4","h":null,"n":1801,"v":894402}
        \\{"g":"g1","h":null,"n":1794,"v":896982}
        \\{"g":"g1","h":"h1","n":105,"v":51335}
        \\{"g":"g1","h":"h3","n":105,"v":51335}
        \\{"g":"g3","h":null,"n":1799,"v":907161}
        \\{"g":"g0","h":null,"n":1771,"v":879350}
        \\{"g":"g0","h":"h2","n":123,"v":61710}
        \\{"g":"g0","h":"h0","n":123,"v":61710}
        \\{"g":"g4","h":"h3","n":124,"v":61798}
        \\{"g":"g4","h":"h1","n":124,"v":61798}
        \\{"g":"g3","h":"h0","n":124,"v":61846}
        \\{"g":"g3","h":"h2","n":124,"v":61846}
        \\{"g":"g2","h":"h1","n":87,"v":44717}
        \\{"g":"g2","h":"h3","n":87,"v":44717}
        \\{"g":"g1","h":"h2","n":123,"v":62874}
        \\{"g":"g1","h":"h0","n":123,"v":62874}
        \\{"g":"g0","h":"h1","n":120,"v":59760}
        \\{"g":"g0","h":"h3","n":120,"v":59760}
        \\{"g":"g4","h":"h2","n":103,"v":51286}
        \\{"g":"g4","h":"h0","n":103,"v":51286}
        \\{"g":"g3","h":"h3","n":102,"v":52928}
        \\{"g":"g3","h":"h1","n":102,"v":52928}
        \\{"g":"g2","h":"h0","n":120,"v":59140}
        \\{"g":"g2","h":"h2","n":120,"v":59140}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k LEFT " ++
        "JOIN 'kd2.parquet' e ON f.k = e.k AND d.p = e.p GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"h":"h1","g":"g3","n":325,"v":167085}
        \\{"h":"h2","g":"g1","n":351,"v":179098}
        \\{"h":"h3","g":"g4","n":372,"v":185394}
        \\{"h":"h0","g":"g2","n":360,"v":177420}
        \\{"h":"h1","g":"g0","n":360,"v":179280}
        \\{"h":"h2","g":"g3","n":372,"v":185538}
        \\{"h":"h3","g":"g1","n":315,"v":154005}
        \\{"h":"h0","g":"g4","n":293,"v":145506}
        \\{"h":"h1","g":"g2","n":280,"v":143800}
        \\{"h":"h2","g":"g0","n":333,"v":166910}
        \\{"h":"h3","g":"g3","n":325,"v":167085}
        \\{"h":"h0","g":"g1","n":351,"v":179098}
        \\{"h":"h1","g":"g4","n":372,"v":185394}
        \\{"h":"h2","g":"g2","n":360,"v":177420}
        \\{"h":"h3","g":"g0","n":360,"v":179280}
        \\{"h":"h0","g":"g3","n":372,"v":185538}
        \\{"h":"h1","g":"g1","n":315,"v":154005}
        \\{"h":"h2","g":"g4","n":293,"v":145506}
        \\{"h":"h3","g":"g2","n":280,"v":143800}
        \\{"h":"h0","g":"g0","n":333,"v":166910}
        \\{"h":"h3","g":null,"n":272,"v":121650}
        \\{"h":"h0","g":null,"n":254,"v":114076}
        \\{"h":"h1","g":null,"n":272,"v":121650}
        \\{"h":"h2","g":null,"n":254,"v":114076}
        \\
    , "SELECT e.h, d.g, count(*) AS n, sum(f.v) AS v FROM 'kd2.parquet' e LEFT JOIN 'kd.parquet' d ON e.k = d.k" ++
        " LEFT JOIN 'kf.parquet' f ON e.k = f.k GROUP BY e.h, d.g");
    // Ledger v2022: `kf` has the most footer rows and streams even after the WHERE filter.
    _ = try expectText(
        \\{"v":990,"k":270,"g":null,"h":"h2"}
        \\{"v":990,"k":270,"g":null,"h":"h0"}
        \\{"v":4,"k":228,"g":null,"h":"h0"}
        \\{"v":4,"k":228,"g":null,"h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h2"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\{"v":990,"k":30,"g":"g0","h":"h0"}
        \\
    , "SELECT f.v, f.k, d.g, e.h FROM 'kf.parquet' f JOIN 'kd2.parquet' e ON f.k = e.k LEFT JOIN 'kd.parquet' d" ++
        " ON e.k = d.k AND d.g < 'g2' WHERE f.v = 4 OR f.v = 990");
    _ = try expectText(
        \\{"k":37,"n":3,"m":3}
        \\{"k":74,"n":3,"m":3}
        \\{"k":111,"n":3,"m":3}
        \\{"k":148,"n":2,"m":2}
        \\{"k":40,"n":3,"m":3}
        \\{"k":77,"n":3,"m":3}
        \\{"k":114,"n":3,"m":3}
        \\{"k":151,"n":2,"m":2}
        \\{"k":188,"n":3,"m":3}
        \\{"k":80,"n":3,"m":3}
        \\{"k":117,"n":3,"m":3}
        \\{"k":154,"n":3,"m":3}
        \\{"k":191,"n":3,"m":3}
        \\{"k":228,"n":1,"m":0}
        \\{"k":120,"n":3,"m":3}
        \\{"k":157,"n":3,"m":3}
        \\{"k":194,"n":3,"m":3}
        \\{"k":231,"n":1,"m":0}
        \\{"k":268,"n":1,"m":0}
        \\{"k":160,"n":3,"m":3}
        \\{"k":197,"n":3,"m":3}
        \\{"k":234,"n":1,"m":0}
        \\{"k":271,"n":1,"m":0}
        \\{"k":28,"n":3,"m":3}
        \\{"k":200,"n":1,"m":0}
        \\
    , "SELECT f.k, count(*) AS n, count(d.k) AS m FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND" ++
        " f.v < d.k WHERE f.v < 5 GROUP BY f.k");
    _ = try expectText("{\"n\":3386,\"m\":3274}\n", "SELECT count(*) AS n, count(f.k) AS m FROM " ++
        "'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k");
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\{"g":null,"n":1515,"v":758198}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k GROUP" ++
        " BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\{"g":null,"n":1515,"v":758198}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.s = d.s GROUP" ++
        " BY d.g");
    _ = try expectText(
        \\{"g":"g3","n":2017,"v":998737}
        \\{"g":"g0","n":1976,"v":982262}
        \\{"g":"g2","n":2023,"v":1013409}
        \\{"g":"g4","n":2024,"v":1024011}
        \\{"g":"g1","n":2015,"v":1002110}
        \\{"g":null,"n":1532,"v":767017}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k + 1 = d.k " ++
        "GROUP BY d.g");
    // A WHERE or an inner ON that no padded row can meet makes the LEFT JOIN an INNER one, and then the largest
    // table streams as in any inner join: the direct rows are in `kf`'s order. Not so when the condition is in the
    // LEFT JOIN's own ON.
    _ = try expectText(
        \\{"g":"g2","h":null,"n":1378,"v":676883}
        \\{"g":"g4","h":null,"n":1363,"v":676586}
        \\{"g":"g3","h":null,"n":1328,"v":669312}
        \\{"g":"g4","h":"h3","n":372,"v":185394}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g3","h":"h0","n":372,"v":185538}
        \\{"g":"g3","h":"h2","n":372,"v":185538}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g2","h":"h3","n":280,"v":143800}
        \\{"g":"g4","h":"h2","n":293,"v":145506}
        \\{"g":"g4","h":"h0","n":293,"v":145506}
        \\{"g":"g3","h":"h3","n":325,"v":167085}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\{"g":"g2","h":"h0","n":360,"v":177420}
        \\{"g":"g2","h":"h2","n":360,"v":177420}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "LEFT JOIN 'kd2.parquet' e ON f.k = e.k WHERE d.g > 'g1' GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":"g1","h":"h1","n":315,"v":154005}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g0","h":"h1","n":360,"v":179280}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "LEFT JOIN 'kd2.parquet' e ON d.k = e.k WHERE e.h = 'h1' GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":"g1","h":"h1","n":315,"v":154005}
        \\{"g":"g1","h":"h3","n":315,"v":154005}
        \\{"g":"g0","h":"h2","n":333,"v":166910}
        \\{"g":"g0","h":"h0","n":333,"v":166910}
        \\{"g":"g4","h":"h3","n":372,"v":185394}
        \\{"g":"g4","h":"h1","n":372,"v":185394}
        \\{"g":"g3","h":"h0","n":372,"v":185538}
        \\{"g":"g3","h":"h2","n":372,"v":185538}
        \\{"g":"g2","h":"h1","n":280,"v":143800}
        \\{"g":"g2","h":"h3","n":280,"v":143800}
        \\{"g":"g1","h":"h2","n":351,"v":179098}
        \\{"g":"g1","h":"h0","n":351,"v":179098}
        \\{"g":"g0","h":"h1","n":360,"v":179280}
        \\{"g":"g0","h":"h3","n":360,"v":179280}
        \\{"g":"g4","h":"h2","n":293,"v":145506}
        \\{"g":"g4","h":"h0","n":293,"v":145506}
        \\{"g":"g3","h":"h3","n":325,"v":167085}
        \\{"g":"g3","h":"h1","n":325,"v":167085}
        \\{"g":"g2","h":"h0","n":360,"v":177420}
        \\{"g":"g2","h":"h2","n":360,"v":177420}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "JOIN 'kd2.parquet' e ON d.k = e.k GROUP BY d.g, e.h");
    _ = try expectText(
        \\{"g":null,"h":"h2","n":226,"v":114076}
        \\{"g":null,"h":"h0","n":226,"v":114076}
        \\{"g":null,"h":null,"n":1045,"v":522472}
        \\{"g":null,"h":"h3","n":244,"v":121650}
        \\{"g":null,"h":"h1","n":244,"v":121650}
        \\
    , "SELECT d.g, e.h, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "LEFT JOIN 'kd2.parquet' e ON f.k = e.k WHERE d.g IS NULL GROUP BY d.g, e.h");
    // Ledger v2022: `WHERE f.v < 3` makes the LEFT JOIN inner, so `kf` (most footer rows) streams.
    _ = try expectText(
        \\{"k":114,"h":"h2","v":2}
        \\{"k":114,"h":"h0","v":2}
        \\{"k":117,"h":"h3","v":1}
        \\{"k":117,"h":"h1","v":1}
        \\{"k":120,"h":"h0","v":0}
        \\{"k":120,"h":"h2","v":0}
        \\{"k":234,"h":"h2","v":2}
        \\{"k":234,"h":"h0","v":2}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k WHERE f.v < 3");
    _ = try expectText(
        \\{"k":3,"h":"h1","v":null}
        \\{"k":6,"h":"h2","v":null}
        \\{"k":9,"h":"h3","v":null}
        \\{"k":12,"h":"h0","v":null}
        \\{"k":15,"h":"h1","v":null}
        \\{"k":18,"h":"h2","v":null}
        \\{"k":21,"h":"h3","v":null}
        \\{"k":24,"h":"h0","v":null}
        \\{"k":27,"h":"h1","v":null}
        \\{"k":30,"h":"h2","v":null}
        \\{"k":33,"h":"h3","v":null}
        \\{"k":36,"h":"h0","v":null}
        \\{"k":39,"h":"h1","v":null}
        \\{"k":0,"h":"h2","v":null}
        \\{"k":3,"h":"h3","v":null}
        \\{"k":6,"h":"h0","v":null}
        \\{"k":9,"h":"h1","v":null}
        \\{"k":12,"h":"h2","v":null}
        \\{"k":15,"h":"h3","v":null}
        \\{"k":18,"h":"h0","v":null}
        \\{"k":21,"h":"h1","v":null}
        \\{"k":24,"h":"h2","v":null}
        \\{"k":27,"h":"h3","v":null}
        \\{"k":30,"h":"h0","v":null}
        \\{"k":33,"h":"h1","v":null}
        \\{"k":36,"h":"h2","v":null}
        \\{"k":39,"h":"h3","v":null}
        \\{"k":0,"h":"h0","v":null}
        \\
    , "SELECT e.k, e.h, f.v FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k AND f.v < 3 WHERE e.k < " ++
        "40");
}

test "rebuild query: JOIN ... USING one column of two tables is its ON" {
    // The column written bare is the first table's. The frozen CLI's rows.
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d USING (k) GROUP BY d.g");
    _ = try expectText("{\"n\":11622,\"m\":10107,\"v\":5797733}\n", "SELECT count(*) AS n, count(d.g) AS" ++
        " m, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d USING (k)");
    _ = try expectText(
        \\{"k":148,"v":4,"g":"g3"}
        \\{"k":148,"v":4,"g":"g3"}
        \\{"k":85,"v":25,"g":"g0"}
        \\{"k":85,"v":25,"g":"g0"}
        \\{"k":85,"v":25,"g":"g0"}
        \\{"k":188,"v":4,"g":"g3"}
        \\{"k":188,"v":4,"g":"g3"}
        \\{"k":188,"v":4,"g":"g3"}
        \\{"k":null,"v":25,"g":null}
        \\{"k":228,"v":4,"g":null}
        \\{"k":165,"v":25,"g":"g0"}
        \\{"k":165,"v":25,"g":"g0"}
        \\{"k":165,"v":25,"g":"g0"}
        \\{"k":268,"v":4,"g":null}
        \\{"k":205,"v":25,"g":null}
        \\{"k":28,"v":4,"g":"g3"}
        \\{"k":28,"v":4,"g":"g3"}
        \\{"k":28,"v":4,"g":"g3"}
        \\{"k":245,"v":25,"g":null}
        \\
    , "SELECT k, f.v, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d USING (k) WHERE f.v = 4 OR f.v = 25");
    _ = try expectText(
        \\{"k":1,"n":54}
        \\{"k":2,"n":54}
        \\{"k":3,"n":34}
        \\{"k":0,"n":51}
        \\
    , "SELECT k, count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d USING (k) WHERE k < 4 GROUP BY k");
    // More columns or more tables are the CLI's error ("JOIN USING supports one column between two tables in this
    // release"), as is a column one table lacks: declined.
    try expectDeclined(.join_kind, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d USING (k) " ++
        "JOIN 'kd2.parquet' e USING (k)");
    try expectDeclined(.join_kind, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d USING (k, " ++
        "p)");
    try expectDeclined(.join_kind, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d USING (g)");
}

test "rebuild query: a condition over two tables is met on the joined rows, or decides an outer join's matches" {
    // In an outer join's ON, a condition that is not the key decides which build rows match a probe row, never
    // whether the probe row stays: over both tables, an expression equality beside the key, the probe table alone,
    // text, DECIMAL of two scales, DATE. On the padded table alone it filters that table's build. The frozen CLI's
    // rows.
    _ = try expectText(
        \\{"g":"g2","n":197,"v":12272}
        \\{"g":"g4","n":211,"v":13982}
        \\{"g":"g1","n":208,"v":13559}
        \\{"g":"g3","n":208,"v":14657}
        \\{"g":"g0","n":178,"v":10605}
        \\{"g":null,"n":4656,"v":2475106}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "f.v < d.k GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":673,"v":332783}
        \\{"g":"g4","n":677,"v":336079}
        \\{"g":"g1","n":673,"v":335914}
        \\{"g":"g3","n":675,"v":340995}
        \\{"g":"g0","n":671,"v":333405}
        \\{"g":null,"n":1631,"v":818324}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "f.p + 0 = d.p GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":1020,"v":251810}
        \\{"g":"g4","n":1024,"v":254883}
        \\{"g":"g1","n":1008,"v":251189}
        \\{"g":"g3","n":1003,"v":252762}
        \\{"g":"g0","n":1004,"v":248050}
        \\{"g":null,"n":3259,"v":2064369}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "f.v < 500 GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":null,"n":2912,"v":1458493}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g0","n":2014,"v":1000820}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "d.g < 'g3' GROUP BY d.g");
    _ = try expectText("{\"g\":null,\"n\":5000,\"v\":2497500}\n", "SELECT d.g, count(*) AS n, sum(f.v) " ++
        "AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND f.s < d.s GROUP BY d.g");
    _ = try expectText("{\"g\":null,\"n\":5000,\"v\":2497500}\n", "SELECT d.g, count(*) AS n, sum(f.v) " ++
        "AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND f.de < d.d4 GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":1020,"v":251810}
        \\{"g":"g4","n":1024,"v":254883}
        \\{"g":"g1","n":1008,"v":251189}
        \\{"g":"g3","n":1003,"v":252762}
        \\{"g":"g0","n":1004,"v":248050}
        \\{"g":null,"n":3259,"v":2064369}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.s = d.s AND " ++
        "f.dt <= d.dt AND f.v < 500 GROUP BY d.g");
    // In an inner join's ON or in WHERE it filters the joined rows, padded rows included.
    _ = try expectText(
        \\{"g":"g2","n":197,"v":12272}
        \\{"g":"g4","n":211,"v":13982}
        \\{"g":"g1","n":208,"v":13559}
        \\{"g":"g3","n":208,"v":14657}
        \\{"g":"g0","n":178,"v":10605}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k AND f.v < " ++
        "d.k GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":402,"v":41192}
        \\{"g":"g4","n":411,"v":43722}
        \\{"g":"g1","n":405,"v":43305}
        \\{"g":"g3","n":414,"v":46881}
        \\{"g":"g0","n":382,"v":39140}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v " ++
        "< d.k + 100 GROUP BY d.g");
    // Ledger v2022: `kf` has the most footer rows and streams even after the WHERE filter.
    _ = try expectText(
        \\{"v":1,"k":37,"g":"g2"}
        \\{"v":1,"k":37,"g":"g2"}
        \\{"v":1,"k":37,"g":"g2"}
        \\{"v":2,"k":74,"g":"g4"}
        \\{"v":2,"k":74,"g":"g4"}
        \\{"v":2,"k":74,"g":"g4"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":1,"k":77,"g":"g2"}
        \\{"v":1,"k":77,"g":"g2"}
        \\{"v":1,"k":77,"g":"g2"}
        \\{"v":2,"k":114,"g":"g4"}
        \\{"v":2,"k":114,"g":"g4"}
        \\{"v":2,"k":114,"g":"g4"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":1,"k":117,"g":"g2"}
        \\{"v":1,"k":117,"g":"g2"}
        \\{"v":1,"k":117,"g":"g2"}
        \\{"v":2,"k":154,"g":"g4"}
        \\{"v":2,"k":154,"g":"g4"}
        \\{"v":2,"k":154,"g":"g4"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":1,"k":157,"g":"g2"}
        \\{"v":1,"k":157,"g":"g2"}
        \\{"v":1,"k":157,"g":"g2"}
        \\{"v":2,"k":194,"g":"g4"}
        \\{"v":2,"k":194,"g":"g4"}
        \\{"v":2,"k":194,"g":"g4"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":1,"k":197,"g":"g2"}
        \\{"v":1,"k":197,"g":"g2"}
        \\{"v":1,"k":197,"g":"g2"}
        \\
    , "SELECT f.v, d.k, d.g FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < d.k AND f.v < 3");
    _ = try expectText(
        \\{"g":"g2","n":211,"v":10016}
        \\{"g":"g4","n":208,"v":9936}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":201,"v":10779}
        \\{"g":"g0","n":197,"v":9465}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v " ++
        "< 100 OR d.g = 'g1' GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g2","n":211,"v":10016}
        \\{"g":"g4","n":208,"v":9936}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":201,"v":10779}
        \\{"g":"g0","n":197,"v":9465}
        \\{"g":null,"n":149,"v":7407}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE" ++
        " f.v < 100 OR d.g = 'g1' GROUP BY d.g");
    _ = try expectText("{\"n\":1515,\"v\":758198}\n", "SELECT count(*) AS n, sum(f.v) AS v FROM " ++
        "'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE d.k IS NULL");
    _ = try expectText(
        \\{"g":"g2","n":197,"v":12272}
        \\{"g":"g4","n":211,"v":13982}
        \\{"g":"g1","n":208,"v":13559}
        \\{"g":"g3","n":208,"v":14657}
        \\{"g":"g0","n":178,"v":10605}
        \\{"g":null,"n":1515,"v":758198}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE" ++
        " f.v < d.k OR d.k IS NULL GROUP BY d.g");
    // An outer join whose ON has no key is a product the CLI filters ({"n":293055}): declined. So is an ON naming a
    // table joined after it, the CLI's error.
    try expectDeclined(.join_shape, "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON " ++
        "f.v < d.k");
    try expectDeclined(.join_kind, "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON " ++
        "f.k = e.k JOIN 'kd2.parquet' e ON f.k = e.k");
    // A comparison the predicate binder refuses is the CLI's error ("type mismatch in expression `UUID < VARCHAR`",
    // "`BIGINT = VARCHAR`"): declined.
    try expectDeclined(.predicate, "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON " ++
        "f.k = d.k AND f.uu < d.s");
    try expectDeclined(.predicate, "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON " ++
        "f.k = d.k AND f.v = d.s");
}

test "rebuild query: a UUID key joins a UUID, and with text or bytes is declined" {
    // The hash join does not pair a UUID with text or bytes. The CLI words that refusal two ways ("the join's key uu
    // is not an integer, DATE, TIME or TIMESTAMP column" from its lookup join for an INNER JOIN, "the join compares
    // uu with a key of another SQL type" for a LEFT JOIN): declined by name, not raised as either.
    try expectDeclined(.key_type, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.uu = " ++
        "d.s");
    try expectDeclined(.key_type, "SELECT count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.uu = " ++
        "d.bl");
    try expectDeclined(.key_type, "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON " ++
        "f.uu = d.s");
    _ = try expectText("{\"n\":11622}\n", "SELECT count(*) AS n FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd.parquet' d ON f.uu = d.uu");
}

test "rebuild query: an OR whose branches share a key equality joins on it and keeps the rest as a filter" {
    // Every branch holds `f.k = d.k`, either way round: it is the join's key. A pair of rows that passes each
    // table's own conditions, but in different branches (`f.v < 100` with `d.g = 'g2'`), satisfies no branch and is
    // not in the answer: 404 joined rows, where the key and the two tables' conditions alone would give 810. The
    // frozen CLI's rows, in WHERE and in ON, counted and direct, beside another join.
    _ = try expectText(
        \\{"g":"g1","n":208,"v":10304}
        \\{"g":"g2","n":196,"v":185621}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f, 'kd.parquet' d WHERE (f.k = d.k AND f.v < " ++
        "100 AND d.g = 'g1') OR (f.k = d.k AND f.v >= 900 AND d.g = 'g2') GROUP BY d.g");
    // Ledger v2022: `kf` has the most footer rows and streams even after the WHERE filter.
    _ = try expectText(
        \\{"v":53,"k":1,"g":"g1"}
        \\{"v":53,"k":1,"g":"g1"}
        \\{"v":53,"k":1,"g":"g1"}
        \\{"v":946,"k":2,"g":"g2"}
        \\{"v":946,"k":2,"g":"g2"}
        \\{"v":946,"k":2,"g":"g2"}
        \\{"v":13,"k":1,"g":"g1"}
        \\{"v":13,"k":1,"g":"g1"}
        \\{"v":13,"k":1,"g":"g1"}
        \\{"v":906,"k":2,"g":"g2"}
        \\{"v":906,"k":2,"g":"g2"}
        \\{"v":906,"k":2,"g":"g2"}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f, 'kd.parquet' d WHERE ((f.k = d.k AND f.v < 100 AND d.g = 'g1')" ++
        " OR (f.k = d.k AND f.v >= 900 AND d.g = 'g2')) AND f.k < 3");
    _ = try expectText(
        \\{"g":"g1","n":208,"v":10304}
        \\{"g":"g2","n":196,"v":185621}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON (f.k = d.k AND f.v <" ++
        " 100 AND d.g = 'g1') OR (f.k = d.k AND f.v >= 900 AND d.g = 'g2') GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g4","n":228,"v":112041}
        \\{"g":"g1","n":410,"v":120175}
        \\{"g":"g0","n":222,"v":110145}
        \\{"g":"g2","n":401,"v":277156}
        \\{"g":"g3","n":223,"v":111407}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f, 'kd.parquet' d WHERE (f.k = d.k AND f.v < " ++
        "100 AND d.g = 'g1') OR (d.k = f.k AND d.g = 'g2' AND f.v >= 900) OR (f.k = d.k AND f.p = 2 AND d.p = 1) " ++
        "GROUP BY d.g");
    _ = try expectText(
        \\{"g":"g1","h":"h1","n":30}
        \\{"g":"g1","h":"h3","n":30}
        \\{"g":"g1","h":"h2","n":35}
        \\{"g":"g1","h":"h0","n":35}
        \\{"g":"g2","h":"h0","n":36}
        \\{"g":"g2","h":"h2","n":36}
        \\{"g":"g2","h":"h1","n":31}
        \\{"g":"g2","h":"h3","n":31}
        \\
    , "SELECT d.g, e.h, count(*) AS n FROM 'kf.parquet' f, 'kd.parquet' d, 'kd2.parquet' e WHERE f.k = e.k AND " ++
        "((f.k = d.k AND f.v < 100 AND d.g = 'g1') OR (f.k = d.k AND f.v >= 900 AND d.g = 'g2')) GROUP BY d.g, " ++
        "e.h");
    // A branch that is the key alone makes the OR true wherever the key holds.
    _ = try expectText("{\"n\":10107}\n", "SELECT count(*) AS n FROM 'kf.parquet' f, 'kd.parquet' d " ++
        "WHERE (f.k = d.k AND f.v < 100) OR f.k = d.k");
    // A branch without the key leaves the OR what it was, a condition over two tables no key joins: a product, which
    // is not this slice. The frozen CLI answers {"n":1625}.
    try expectDeclined(.join_shape, "SELECT count(*) AS n FROM 'kf.parquet' f, 'kd.parquet' d WHERE (f.k = " ++
        "d.k AND f.v < 100) OR (d.g = 'g1' AND f.v = 7)");
    // Beside an outer join nothing is hoisted, so `kd` has no key here either. The frozen CLI answers
    // {"n":536,"m":264}.
    try expectDeclined(.join_shape, "SELECT count(*) AS n, count(e.k) AS m FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd2.parquet' e ON f.k = e.k, 'kd.parquet' d WHERE (f.k = d.k AND f.v < 100 AND d.g = 'g1') OR (f.k = " ++
        "d.k AND f.v >= 900 AND d.g = 'g2')");
}

test "rebuild query: a dimension's text and integer columns reach the fold by code, a NULL for a padded row" {
    // `kd` holds five texts `g` over 600 rows and 200 keys `k`, three rows a key: each column is held by its values
    // once, and a joined row reads its code. A row LEFT JOIN padded, and one whose build value is NULL, is NULL.
    const both = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\{"g":null,"n":1515,"v":758198}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k GROUP BY d.g");
    // The key `k` is read by the probe alone here, and so is not held by value: only `g` is.
    try testing.expectEqual(@as(usize, 1), both.coded);
    // Once the fold reads the key too, both are.
    const keyed = try expectText(
        \\{"g":"g2","m":197,"n":2018}
        \\{"g":"g4","m":199,"n":2028}
        \\{"g":"g1","m":196,"n":2022}
        \\{"g":"g3","m":198,"n":2025}
        \\{"g":"g0","m":195,"n":2014}
        \\{"g":null,"m":null,"n":1515}
        \\
    , "SELECT d.g, max(d.k) AS m, count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k GROUP BY d.g");
    try testing.expectEqual(@as(usize, 2), keyed.coded);
    // Ledger v2022: `kf` has the most footer rows and streams even after the WHERE filter.
    _ = try expectText(
        \\{"g":"g2","k":37,"n":3}
        \\{"g":"g4","k":74,"n":3}
        \\{"g":"g1","k":111,"n":3}
        \\{"g":"g0","k":40,"n":3}
        \\{"g":"g2","k":77,"n":3}
        \\{"g":"g4","k":114,"n":3}
        \\{"g":"g1","k":151,"n":2}
        \\{"g":"g0","k":80,"n":3}
        \\{"g":"g2","k":117,"n":3}
        \\{"g":"g4","k":154,"n":3}
        \\{"g":"g1","k":191,"n":3}
        \\{"g":"g0","k":120,"n":3}
        \\{"g":"g2","k":157,"n":3}
        \\{"g":"g4","k":194,"n":3}
        \\{"g":"g0","k":160,"n":3}
        \\{"g":"g2","k":197,"n":3}
        \\
    , "SELECT d.g, d.k, count(*) AS n FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < " ++
        "4 GROUP BY d.g, d.k");
    // Direct rows read the same codes, and the NULL under them.
    _ = try expectText(
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":25,"k":85,"g":"g0"}
        \\{"v":990,"k":null,"g":null}
        \\{"v":25,"k":null,"g":null}
        \\{"v":990,"k":null,"g":null}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":25,"k":165,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":25,"k":null,"g":null}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":25,"k":null,"g":null}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\{"v":990,"k":110,"g":"g0"}
        \\
    , "SELECT f.v, d.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v = 25 OR" ++
        " f.v = 990");
    // Two joined rows are fewer than either column's values: such a batch is read plain, and reads the same.
    _ = try expectText(
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":4,"k":148,"g":"g3"}
        \\
    , "SELECT f.v, d.k, d.g FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v = 4 AND f.k " ++
        "= 148");
    // A build its ON's own condition empties holds no values: every row is padded.
    const none = try expectText(
        \\{"g":null,"n":5000,"v":2497500}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k AND d.k < 0 GROUP BY d.g");
    try testing.expectEqual(@as(usize, 0), none.coded);
    // `kf` as the build holds 280 keys and 1,000 values of `v`, past what a column is held by under test: neither
    // is coded, and the groups are the same.
    const wide = try expectText(
        \\{"v":159,"n":2}
        \\{"v":439,"n":2}
        \\{"v":719,"n":2}
        \\{"v":999,"n":2}
        \\{"v":279,"n":2}
        \\{"v":559,"n":2}
        \\{"v":839,"n":2}
        \\{"v":119,"n":2}
        \\{"v":399,"n":2}
        \\{"v":679,"n":2}
        \\{"v":959,"n":2}
        \\{"v":519,"n":2}
        \\{"v":799,"n":2}
        \\{"v":79,"n":2}
        \\{"v":359,"n":2}
        \\{"v":639,"n":2}
        \\{"v":919,"n":2}
        \\{"v":280,"n":2}
        \\{"v":560,"n":2}
        \\{"v":840,"n":2}
        \\{"v":120,"n":2}
        \\{"v":400,"n":2}
        \\{"v":680,"n":2}
        \\{"v":960,"n":2}
        \\{"v":240,"n":2}
        \\{"v":520,"n":2}
        \\{"v":800,"n":2}
        \\{"v":80,"n":2}
        \\{"v":360,"n":2}
        \\{"v":640,"n":2}
        \\{"v":920,"n":2}
        \\{"v":200,"n":2}
        \\{"v":480,"n":2}
        \\{"v":760,"n":2}
        \\
    , "SELECT f.v, count(*) AS n FROM 'kd2.parquet' e LEFT JOIN 'kf.parquet' f ON e.k = f.k WHERE e.k <" ++
        " 4 GROUP BY f.v");
    try testing.expectEqual(@as(usize, 0), wide.coded);
}

test "rebuild query: a join to unique keys is made in place, without pairs, and reads as the pairs did" {
    // `kd` at `p = 1` holds each key once, NULL keys among them, in an index whose slots are not its rows. Every
    // row group of `kf` is a few windows, and each fact row joins to one build row or none: text groups meet across
    // windows, a NULL key on either side matches nothing, and the frozen CLI's rows come back at every fanout.
    const inner = try expectText(
        \\{"g":"g2","n":679,"v":336504,"de":68777.75}
        \\{"g":"g4","n":681,"v":338297,"de":68799.25}
        \\{"g":"g1","n":679,"v":339242,"de":68843.75}
        \\{"g":"g3","n":664,"v":335286,"de":67748.00}
        \\{"g":"g0","n":660,"v":327740,"de":62345.00}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v, sum(f.de) AS de FROM 'kf.parquet' f JOIN 'kd.parquet' " ++
        "d ON f.k = d.k WHERE d.p = 1 GROUP BY d.g");
    try testing.expect(inner.windows != 0);
    _ = try expectText(
        \\{"n":3363,"v":1677069,"de":336513.75,"lo":0}
        \\
    , "SELECT count(*) AS n, sum(f.v) AS v, sum(f.de) AS de, min(d.k) AS lo FROM 'kf.parquet' f JOIN " ++
        "'kd.parquet' d ON f.k = d.k WHERE d.p = 1");
    _ = try expectText(
        \\{"v":1,"k":37,"de":37.25,"dk":37,"g":"g2"}
        \\{"v":11,"k":127,"de":127.25,"dk":127,"g":"g2"}
        \\{"v":26,"k":122,"de":122.25,"dk":122,"g":"g2"}
        \\{"v":1,"k":77,"de":77.25,"dk":77,"g":"g2"}
        \\{"v":11,"k":167,"de":167.25,"dk":167,"g":"g2"}
        \\{"v":16,"k":72,"de":72.25,"dk":72,"g":"g2"}
        \\{"v":26,"k":162,"de":162.25,"dk":162,"g":"g2"}
        \\{"v":1,"k":117,"de":117.25,"dk":117,"g":"g2"}
        \\{"v":6,"k":22,"de":22.25,"dk":22,"g":"g2"}
        \\{"v":16,"k":112,"de":112.25,"dk":112,"g":"g2"}
        \\{"v":21,"k":17,"de":17.25,"dk":17,"g":"g2"}
        \\{"v":1,"k":157,"de":157.25,"dk":157,"g":"g2"}
        \\{"v":6,"k":62,"de":62.25,"dk":62,"g":"g2"}
        \\{"v":16,"k":152,"de":152.25,"dk":152,"g":"g2"}
        \\{"v":21,"k":57,"de":57.25,"dk":57,"g":"g2"}
        \\{"v":1,"k":197,"de":197.25,"dk":197,"g":"g2"}
        \\{"v":6,"k":102,"de":102.25,"dk":102,"g":"g2"}
        \\{"v":11,"k":7,"de":7.25,"dk":7,"g":"g2"}
        \\{"v":16,"k":192,"de":192.25,"dk":192,"g":"g2"}
        \\{"v":21,"k":97,"de":97.25,"dk":97,"g":"g2"}
        \\{"v":26,"k":2,"de":2.25,"dk":2,"g":"g2"}
        \\
    , "SELECT f.v, f.k, f.de, d.k AS dk, d.g FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE" ++
        " d.p = 1 AND d.g = 'g2' AND f.v < 30");
    // LEFT JOIN keeps every row: one without a match reads its build's columns as NULL, coded or not.
    _ = try expectText(
        \\{"g":"g2","n":679,"m":679,"v":336504}
        \\{"g":"g4","n":681,"m":681,"v":338297}
        \\{"g":"g1","n":679,"m":679,"v":339242}
        \\{"g":"g3","n":664,"m":664,"v":335286}
        \\{"g":"g0","n":660,"m":660,"v":327740}
        \\{"g":null,"n":1637,"m":0,"v":820431}
        \\
    , "SELECT d.g, count(*) AS n, count(d.k) AS m, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd.parquet' d ON f.k = d.k AND d.p = 1 GROUP BY d.g");
    _ = try expectText(
        \\{"n":5000,"v":2497500}
        \\
    , "SELECT count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k " ++
        "AND d.p = 1");
    _ = try expectText(
        \\{"v":4,"k":148,"dk":148,"g":"g3"}
        \\{"v":25,"k":85,"dk":85,"g":"g0"}
        \\{"v":990,"k":230,"dk":null,"g":null}
        \\{"v":4,"k":188,"dk":188,"g":"g3"}
        \\{"v":25,"k":null,"dk":null,"g":null}
        \\{"v":990,"k":270,"dk":null,"g":null}
        \\{"v":4,"k":228,"dk":null,"g":null}
        \\{"v":25,"k":165,"dk":165,"g":"g0"}
        \\{"v":990,"k":30,"dk":30,"g":"g0"}
        \\{"v":4,"k":268,"dk":null,"g":null}
        \\{"v":25,"k":205,"dk":null,"g":null}
        \\{"v":990,"k":70,"dk":70,"g":"g0"}
        \\{"v":4,"k":28,"dk":28,"g":"g3"}
        \\{"v":25,"k":245,"dk":null,"g":null}
        \\{"v":990,"k":110,"dk":110,"g":"g0"}
        \\
    , "SELECT f.v, f.k, d.k AS dk, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "d.p = 1 WHERE f.v = 4 OR f.v = 25 OR f.v = 990");
    // The ON's other condition sees only rows with a match, and one it refuses stays, padded.
    _ = try expectText(
        \\{"n":5000,"m":1335,"v":2497500}
        \\
    , "SELECT count(*) AS n, count(d.k) AS m, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' " ++
        "d ON f.k = d.k AND d.p = 1 AND f.v > d.k + 500");
    _ = try expectText(
        \\{"v":4,"k":148,"g":null}
        \\{"v":990,"k":230,"g":null}
        \\{"v":4,"k":188,"g":null}
        \\{"v":990,"k":270,"g":null}
        \\{"v":4,"k":228,"g":null}
        \\{"v":990,"k":30,"g":"g0"}
        \\{"v":4,"k":268,"g":null}
        \\{"v":990,"k":70,"g":"g0"}
        \\{"v":4,"k":28,"g":null}
        \\{"v":990,"k":110,"g":"g0"}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1 AND " ++
        "f.v > d.k + 500 WHERE f.v = 4 OR f.v = 990");
    // WHERE on the padded table runs on the joined rows, padded ones included.
    _ = try expectText(
        \\{"g":"g1","n":679,"v":339242}
        \\{"g":null,"n":1637,"v":820431}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k AND d.p = 1 WHERE d.g IS NULL OR d.g = 'g1' GROUP BY d.g");
    // A second step on the first build's key reads it at each row's build row, NULL where there is none.
    const chain = try expectText(
        \\{"g":"g2","i_category":null,"n":608,"v":301418}
        \\{"g":"g4","i_category":null,"n":593,"v":294161}
        \\{"g":"g1","i_category":null,"n":610,"v":304680}
        \\{"g":"g3","i_category":null,"n":576,"v":290699}
        \\{"g":"g0","i_category":null,"n":575,"v":285805}
        \\{"g":null,"i_category":null,"n":1637,"v":820431}
        \\{"g":"g1","i_category":"cat-0","n":17,"v":8016}
        \\{"g":"g1","i_category":"cat-3","n":17,"v":9031}
        \\{"g":"g2","i_category":"cat-2","n":36,"v":17416}
        \\{"g":"g1","i_category":"cat-1","n":35,"v":17515}
        \\{"g":"g2","i_category":"cat-1","n":18,"v":8938}
        \\{"g":"g2","i_category":"cat-0","n":17,"v":8732}
        \\{"g":"g3","i_category":"cat-3","n":35,"v":18085}
        \\{"g":"g3","i_category":"cat-2","n":18,"v":8892}
        \\{"g":"g3","i_category":"cat-1","n":18,"v":9162}
        \\{"g":"g3","i_category":"cat-0","n":17,"v":8448}
        \\{"g":"g4","i_category":"cat-0","n":34,"v":16788}
        \\{"g":"g4","i_category":"cat-3","n":18,"v":8846}
        \\{"g":"g4","i_category":"cat-2","n":18,"v":9116}
        \\{"g":"g4","i_category":"cat-1","n":18,"v":9386}
        \\{"g":"g0","i_category":"cat-0","n":17,"v":8340}
        \\{"g":"g0","i_category":"cat-3","n":17,"v":8355}
        \\{"g":"g0","i_category":"cat-2","n":17,"v":8330}
        \\{"g":"g0","i_category":"cat-1","n":34,"v":16910}
        \\
    , "SELECT d.g, i.i_category, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd.parquet' d ON f.k = d.k AND d.p = 1 LEFT JOIN 'item.parquet' i ON d.k = i.i_item_sk GROUP BY" ++
        " d.g, i.i_category");
    try testing.expect(chain.windows != 0);
    // Keys a build holds more than once make pairs, as before.
    const pairs = try expectText(
        \\{"n":10107,"v":5039535}
        \\
    , "SELECT count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k");
    try testing.expectEqual(@as(u64, 0), pairs.windows);
}

test "rebuild query: an expression reads a build's column held by code as it reads its values" {
    // Text, a DATE and an integer of `kd` reach the fold by code. Each expression below once read such a column's
    // values, of which it has none: in pairs and padded, over every row and over the few a WHERE keeps.
    _ = try expectText(
        \\{"p":1,"a":"g0","b":"g0key-0","c":6750,"e":"q"}
        \\{"p":2,"a":"g0","b":"g0key-0","c":6738,"e":"q"}
        \\{"p":0,"a":"g0","b":"g0key-0","c":6726,"e":"q"}
        \\
    , "SELECT f.p, min(coalesce(d.g, 'zz')) AS a, min(d.g || f.s) AS b, sum(length(d.g)) AS c, max(CASE" ++
        " WHEN f.v > 500 THEN d.g ELSE 'q' END) AS e FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k" ++
        " GROUP BY f.p");
    _ = try expectText(
        \\{"p":1,"a":"g0","b":"key-0","c":10957,"e":115500,"h":226686.75}
        \\{"p":2,"a":"g0","b":"key-0","c":10957,"e":115784,"h":227088.50}
        \\{"p":0,"a":"g0","b":"key-0","c":10957,"e":115848,"h":228087.50}
        \\
    , "SELECT f.p, min(coalesce(d.g, 'zz')) AS a, min(coalesce(d.s, f.s)) AS b, min(coalesce(d.dt, " ++
        "f.dt)) AS c, sum(coalesce(d.i4, 7)) AS e, sum(coalesce(d.de, f.de)) AS h FROM 'kf.parquet' f " ++
        "LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1 GROUP BY f.p");
    _ = try expectText(
        \\{"p":1,"a":92,"b":11236}
        \\{"p":2,"a":92,"b":11236}
        \\{"p":0,"a":92,"b":11236}
        \\
    , "SELECT f.p, count(DISTINCT coalesce(d.g, f.s)) AS a, max(CASE WHEN f.v > 500 THEN d.dt ELSE f.dt" ++
        " END) AS b FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1 GROUP BY f.p");
    // Few rows of a batch are gathered before the expression runs, most are not (`evalSelected`).
    _ = try expectText(
        \\{"p":1,"a":"g0","b":"key-102","c":10994,"e":"g0key-160"}
        \\{"p":2,"a":"g0","b":"key-127","c":10973,"e":"g0key-130"}
        \\{"p":0,"a":"g0","b":"key-111","c":10964,"e":"g0key-120"}
        \\
    , "SELECT f.p, min(coalesce(d.g, 'zz')) AS a, min(coalesce(d.s, f.s)) AS b, min(coalesce(d.dt, " ++
        "f.dt)) AS c, min(d.g || f.s) AS e FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND " ++
        "d.p = 1 WHERE f.v < 12 GROUP BY f.p");
    _ = try expectText(
        \\{"a":"g0","b":"key-0","c":10957}
        \\
    , "SELECT min(coalesce(d.g, 'zz')) AS a, min(coalesce(d.s, f.s)) AS b, min(coalesce(d.dt, f.dt)) AS" ++
        " c FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1");
    _ = try expectText(
        \\
    , "SELECT f.p, count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1 " ++
        "WHERE coalesce(d.g, 'a') > coalesce(f.s, 'b') GROUP BY f.p");
}

test "rebuild query: an expression reads the fact's text as decoded, by code, in a join made in place" {
    // `kf.s` arrives dictionary-coded and the aligned path lends it to the fold as it is, NULLs and all.
    _ = try expectText(
        \\{"p":1,"a":"key-0","b":"KEY-0","c":"q","e":7238}
        \\{"p":2,"a":"key-0","b":"KEY-0","c":"q","e":7244}
        \\{"p":0,"a":"key-0","b":"KEY-0","c":"q","e":7229}
        \\
    , "SELECT f.p, min(coalesce(f.s, 'zz')) AS a, min(upper(f.s)) AS b, max(CASE WHEN f.v > 500 THEN " ++
        "f.s ELSE 'q' END) AS c, sum(length(f.s)) AS e FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = " ++
        "d.k WHERE d.p = 1 GROUP BY f.p");
    _ = try expectText(
        \\{"p":1,"a":"key-0","b":"key-0","c":"key-0x","e":280}
        \\{"p":2,"a":"key-0","b":"key-0","c":"key-0x","e":280}
        \\{"p":0,"a":"key-0","b":"key-0","c":"key-0x","e":280}
        \\
    , "SELECT f.p, min(coalesce(f.s, 'zz')) AS a, min(coalesce(f.s, d.g)) AS b, min(f.s || 'x') AS c, " ++
        "count(DISTINCT coalesce(f.s, d.g)) AS e FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k AND d.p = 1 GROUP BY f.p");
    _ = try expectText(
        \\{"p":1,"a":"key-102","b":"key-102","c":"KEY-102"}
        \\{"p":2,"a":"key-127","b":"key-127","c":"KEY-127"}
        \\{"p":0,"a":"key-111","b":"key-111","c":"KEY-111"}
        \\
    , "SELECT f.p, min(coalesce(f.s, 'zz')) AS a, min(coalesce(f.s, d.g)) AS b, min(upper(f.s)) AS c " ++
        "FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k AND d.p = 1 WHERE f.v < 12 GROUP BY " ++
        "f.p");
}

test "rebuild query: a window with few rows left folds those alone, in its place among the windows folded whole" {
    // The first arm's WHERE leaves a tenth of each window, which is folded by its rows; the second arm's windows are
    // folded whole. Groups come out as first seen and rows in the order joined, on any workers and either claim
    // order, and text read by code agrees between the two.
    const both = try expectText(
        \\{"g":"g2","n":749,"v":339814,"s":"key-102"}
        \\{"g":"g4","n":751,"v":341647,"s":"key-104"}
        \\{"g":"g1","n":749,"v":342727,"s":"key-1"}
        \\{"g":"g3","n":730,"v":338820,"s":"key-103"}
        \\{"g":"g0","n":725,"v":330865,"s":"key-0"}
        \\
    , "WITH u AS (SELECT k, v, s FROM 'kf.parquet' WHERE v < 100 UNION ALL SELECT k, v, s FROM " ++
        "'kf.parquet') SELECT d.g, count(*) AS n, sum(u.v) AS v, min(u.s) AS s FROM u JOIN 'kd.parquet' d" ++
        " ON u.k = d.k WHERE d.p = 1 GROUP BY d.g");
    try testing.expect(both.windows != 0);
    _ = try expectText(
        \\{"v":1,"k":37,"g":"g2"}
        \\{"v":2,"k":74,"g":"g4"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":1,"k":77,"g":"g2"}
        \\{"v":2,"k":114,"g":"g4"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":1,"k":117,"g":"g2"}
        \\{"v":2,"k":154,"g":"g4"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":1,"k":157,"g":"g2"}
        \\{"v":2,"k":194,"g":"g4"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":1,"k":197,"g":"g2"}
        \\{"v":2,"k":234,"g":null}
        \\{"v":0,"k":200,"g":null}
        \\{"v":1,"k":37,"g":"g2"}
        \\{"v":2,"k":74,"g":"g4"}
        \\{"v":998,"k":246,"g":null}
        \\{"v":999,"k":3,"g":"g3"}
        \\{"v":0,"k":40,"g":"g0"}
        \\{"v":1,"k":77,"g":"g2"}
        \\{"v":2,"k":114,"g":"g4"}
        \\{"v":998,"k":6,"g":null}
        \\{"v":999,"k":43,"g":"g3"}
        \\{"v":0,"k":80,"g":"g0"}
        \\{"v":1,"k":117,"g":"g2"}
        \\{"v":2,"k":154,"g":"g4"}
        \\{"v":998,"k":46,"g":"g1"}
        \\{"v":999,"k":83,"g":"g3"}
        \\{"v":0,"k":120,"g":"g0"}
        \\{"v":1,"k":157,"g":"g2"}
        \\{"v":2,"k":194,"g":"g4"}
        \\{"v":998,"k":86,"g":"g1"}
        \\{"v":999,"k":123,"g":"g3"}
        \\{"v":0,"k":160,"g":"g0"}
        \\{"v":1,"k":197,"g":"g2"}
        \\{"v":2,"k":234,"g":null}
        \\{"v":998,"k":126,"g":"g1"}
        \\{"v":999,"k":163,"g":"g3"}
        \\{"v":0,"k":200,"g":null}
        \\
    , "WITH u AS (SELECT k, v, s FROM 'kf.parquet' WHERE v < 100 UNION ALL SELECT k, v, s FROM " ++
        "'kf.parquet') SELECT u.v, u.k, d.g FROM u LEFT JOIN 'kd.parquet' d ON u.k = d.k AND d.p = 1 " ++
        "WHERE u.v < 3 OR u.v > 997");
    _ = try expectText(
        \\{"g":"g2","n":749,"m":749,"v":339814}
        \\{"g":"g4","n":751,"m":751,"v":341647}
        \\{"g":"g1","n":749,"m":749,"v":342727}
        \\{"g":"g3","n":730,"m":730,"v":338820}
        \\{"g":"g0","n":725,"m":725,"v":330865}
        \\{"g":null,"n":1796,"m":0,"v":828377}
        \\
    , "WITH u AS (SELECT k, v, s FROM 'kf.parquet' WHERE v < 100 UNION ALL SELECT k, v, s FROM " ++
        "'kf.parquet') SELECT d.g, count(*) AS n, count(d.k) AS m, sum(u.v) AS v FROM u LEFT JOIN " ++
        "'kd.parquet' d ON u.k = d.k AND d.p = 1 GROUP BY d.g");
    // A build its WHERE cut: an INNER step tests the keys against the build's set first, a LEFT step never.
    _ = try expectText(
        \\{"g":"g3","n":664,"v":335286}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k " ++
        "WHERE d.p = 1 AND d.g = 'g3' GROUP BY d.g");
    _ = try expectText(
        \\{"g":null,"n":4336,"v":2162214}
        \\{"g":"g3","n":664,"v":335286}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = " ++
        "d.k AND d.p = 1 AND d.g = 'g3' GROUP BY d.g");
    _ = try expectText(
        \\{"v":4,"k":148,"g":"g3"}
        \\{"v":9,"k":53,"g":"g3"}
        \\{"v":19,"k":143,"g":"g3"}
        \\{"v":24,"k":48,"g":"g3"}
        \\{"v":34,"k":138,"g":"g3"}
        \\{"v":39,"k":43,"g":"g3"}
        \\{"v":4,"k":188,"g":"g3"}
        \\{"v":19,"k":183,"g":"g3"}
        \\{"v":24,"k":88,"g":"g3"}
        \\{"v":34,"k":178,"g":"g3"}
        \\{"v":39,"k":83,"g":"g3"}
        \\{"v":14,"k":38,"g":"g3"}
        \\{"v":24,"k":128,"g":"g3"}
        \\{"v":29,"k":33,"g":"g3"}
        \\{"v":39,"k":123,"g":"g3"}
        \\{"v":9,"k":173,"g":"g3"}
        \\{"v":14,"k":78,"g":"g3"}
        \\{"v":24,"k":168,"g":"g3"}
        \\{"v":29,"k":73,"g":"g3"}
        \\{"v":39,"k":163,"g":"g3"}
        \\{"v":4,"k":28,"g":"g3"}
        \\{"v":14,"k":118,"g":"g3"}
        \\{"v":19,"k":23,"g":"g3"}
        \\{"v":29,"k":113,"g":"g3"}
        \\{"v":34,"k":18,"g":"g3"}
        \\
    , "SELECT f.v, f.k, d.g FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.k = d.k WHERE d.p = 1 AND d.g " ++
        "= 'g3' AND f.v < 40");
}

test "rebuild query: a join key read by its dictionary's codes joins and reads as one read by value" {
    // `ss_store_sk` has nine values and NULLs, two of them no store's, and each of the three row groups lists them
    // in its own order under a dictionary of the same length: a row group read through another's lookups would
    // name the wrong stores. The key is grouped by, computed on, cast, filtered before and after the join, and
    // written as a row, beside a second key of the same fact; the frozen CLI's rows come back at every fanout.
    const by_key = try expectText(
        \\{"ss_store_sk":5,"n":550,"paid":137748.27}
        \\{"ss_store_sk":4,"n":550,"paid":137111.67}
        \\{"ss_store_sk":3,"n":550,"paid":137475.07}
        \\{"ss_store_sk":7,"n":549,"paid":136500.64}
        \\{"ss_store_sk":2,"n":548,"paid":136124.29}
        \\{"ss_store_sk":6,"n":548,"paid":136345.43}
        \\{"ss_store_sk":1,"n":549,"paid":137566.57}
        \\
    , "SELECT ss.ss_store_sk, count(*) AS n, sum(ss.ss_net_paid) AS paid FROM 'store_sales.parquet' ss " ++
        "JOIN 'store.parquet' s ON ss.ss_store_sk = s.s_store_sk GROUP BY ss.ss_store_sk");
    _ = try expectText(
        \\{"s_store_id":null,"ss_store_sk":5,"n":550}
        \\{"s_store_id":null,"ss_store_sk":9,"n":550}
        \\{"s_store_id":"store-D","ss_store_sk":4,"n":550}
        \\{"s_store_id":null,"ss_store_sk":8,"n":550}
        \\{"s_store_id":"store-C","ss_store_sk":3,"n":550}
        \\{"s_store_id":"store-G","ss_store_sk":7,"n":549}
        \\{"s_store_id":"store-B","ss_store_sk":2,"n":548}
        \\{"s_store_id":"store-F","ss_store_sk":6,"n":548}
        \\{"s_store_id":"store-A","ss_store_sk":1,"n":549}
        \\{"s_store_id":null,"ss_store_sk":null,"n":56}
        \\
    , "SELECT s.s_store_id, ss.ss_store_sk, count(*) AS n FROM 'store_sales.parquet' ss LEFT JOIN " ++
        "'store.parquet' s ON ss.ss_store_sk = s.s_store_sk GROUP BY s.s_store_id, ss.ss_store_sk");
    _ = try expectText(
        \\{"s_store_id":null,"e":25850,"d":12100,"t":"9","n":1650}
        \\{"s_store_id":"store-D","e":4950,"d":2200,"t":"4","n":550}
        \\{"s_store_id":"store-C","e":3850,"d":1650,"t":"3","n":550}
        \\{"s_store_id":"store-G","e":8235,"d":3843,"t":"7","n":549}
        \\{"s_store_id":"store-B","e":2740,"d":1096,"t":"2","n":548}
        \\{"s_store_id":"store-F","e":7124,"d":3288,"t":"6","n":548}
        \\{"s_store_id":"store-A","e":1647,"d":549,"t":"1","n":549}
        \\
    , "SELECT s.s_store_id, sum(ss.ss_store_sk * 2 + 1) AS e, sum(CAST(ss.ss_store_sk AS DOUBLE)) AS d," ++
        " max(CAST(ss.ss_store_sk AS VARCHAR)) AS t, count(ss.ss_store_sk) AS n FROM " ++
        "'store_sales.parquet' ss LEFT JOIN 'store.parquet' s ON ss.ss_store_sk = s.s_store_sk GROUP BY " ++
        "s.s_store_id");
    _ = try expectText(
        \\{"s_store_id":null,"n":550,"k":2750}
        \\{"s_store_id":"store-D","n":550,"k":2200}
        \\{"s_store_id":"store-F","n":548,"k":3288}
        \\
    , "SELECT s.s_store_id, count(*) AS n, sum(ss.ss_store_sk) AS k FROM 'store_sales.parquet' ss JOIN " ++
        "'store.parquet' s ON ss.ss_store_sk = s.s_store_sk WHERE ss.ss_store_sk > 3 AND ss.ss_store_sk +" ++
        " s.s_store_sk < 14 GROUP BY s.s_store_id");
    _ = try expectText(
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":2,"s_store_id":"store-B","ss_item_sk":5}
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":2,"s_store_id":"store-B","ss_item_sk":5}
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":2,"s_store_id":"store-B","ss_item_sk":5}
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":2,"s_store_id":"store-B","ss_item_sk":5}
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":2,"s_store_id":"store-B","ss_item_sk":5}
        \\{"ss_store_sk":5,"s_store_id":null,"ss_item_sk":5}
        \\{"ss_store_sk":8,"s_store_id":null,"ss_item_sk":5}
        \\
    , "SELECT ss.ss_store_sk, s.s_store_id, ss.ss_item_sk FROM 'store_sales.parquet' ss LEFT JOIN " ++
        "'store.parquet' s ON ss.ss_store_sk = s.s_store_sk WHERE ss.ss_quantity = 7 AND ss.ss_item_sk < " ++
        "6");
    _ = try expectText(
        \\{"s_store_id":"store-A","n":105,"paid":26112.16}
        \\{"s_store_id":"store-C","n":104,"paid":25442.38}
        \\{"s_store_id":"store-B","n":103,"paid":25371.25}
        \\
    , "SELECT s.s_store_id, count(*) AS n, sum(ss.ss_net_paid) AS paid FROM 'store_sales.parquet' ss " ++
        "JOIN 'store.parquet' s ON ss.ss_store_sk = s.s_store_sk WHERE s.s_store_id < 'store-D' AND " ++
        "ss.ss_quantity < 20 GROUP BY s.s_store_id");
    _ = try expectText(
        \\{"i_category":"cat-2","s_store_id":null,"n":111}
        \\{"i_category":"cat-2","s_store_id":"store-D","n":110}
        \\{"i_category":"cat-2","s_store_id":"store-C","n":110}
        \\{"i_category":"cat-3","s_store_id":"store-G","n":56}
        \\{"i_category":"cat-2","s_store_id":"store-B","n":110}
        \\{"i_category":"cat-3","s_store_id":"store-F","n":111}
        \\{"i_category":"cat-3","s_store_id":null,"n":110}
        \\{"i_category":null,"s_store_id":"store-D","n":56}
        \\{"i_category":"cat-3","s_store_id":"store-C","n":110}
        \\{"i_category":"cat-0","s_store_id":"store-G","n":110}
        \\{"i_category":"cat-0","s_store_id":"store-F","n":110}
        \\{"i_category":"cat-1","s_store_id":"store-A","n":165}
        \\{"i_category":"cat-0","s_store_id":null,"n":110}
        \\{"i_category":"cat-0","s_store_id":"store-D","n":110}
        \\{"i_category":"cat-1","s_store_id":"store-G","n":164}
        \\{"i_category":"cat-1","s_store_id":"store-F","n":110}
        \\{"i_category":"cat-2","s_store_id":"store-A","n":110}
        \\{"i_category":"cat-1","s_store_id":null,"n":110}
        \\{"i_category":"cat-1","s_store_id":"store-D","n":165}
        \\{"i_category":"cat-2","s_store_id":"store-G","n":110}
        \\{"i_category":"cat-3","s_store_id":"store-B","n":109}
        \\{"i_category":"cat-2","s_store_id":"store-F","n":109}
        \\{"i_category":"cat-3","s_store_id":"store-A","n":55}
        \\{"i_category":"cat-0","s_store_id":"store-C","n":109}
        \\{"i_category":null,"s_store_id":"store-G","n":55}
        \\{"i_category":"cat-0","s_store_id":"store-B","n":109}
        \\{"i_category":"cat-0","s_store_id":"store-A","n":109}
        \\{"i_category":"cat-1","s_store_id":"store-C","n":109}
        \\{"i_category":"cat-1","s_store_id":"store-B","n":108}
        \\{"i_category":"cat-3","s_store_id":"store-D","n":54}
        \\{"i_category":null,"s_store_id":"store-A","n":54}
        \\
    , "SELECT i.i_category, s.s_store_id, count(*) AS n FROM 'store_sales.parquet' ss JOIN " ++
        "'store.parquet' s ON ss.ss_store_sk = s.s_store_sk JOIN 'item.parquet' i ON ss.ss_item_sk = " ++
        "i.i_item_sk GROUP BY i.i_category, s.s_store_id");
    try testing.expectEqual(@as(usize, 3), by_key.keys_coded);
    try testing.expect(by_key.windows != 0);
    // A four-byte key against an eight-byte build's.
    const narrow = try expectText(
        \\{"o_shippriority":1,"s_store_id":"store-A","n":750}
        \\{"o_shippriority":0,"s_store_id":null,"n":750}
        \\
    , "SELECT o.o_shippriority, s.s_store_id, count(*) AS n FROM 'orders.parquet' o LEFT JOIN " ++
        "'store.parquet' s ON o.o_shippriority = s.s_store_sk GROUP BY o.o_shippriority, s.s_store_id");
    try testing.expectEqual(@as(usize, 1), narrow.keys_coded);
}

test "rebuild query: a join key read by code meets a build of repeated keys and a key of two columns" {
    // `tag` holds a key many times and NULL: the pairs come from one lookup per dictionary entry. A key of two
    // columns reads the same leaves by value, whatever the one-column step beside it would take.
    const pairs = try expectText(
        \\{"t_tag":"t3","n":3501,"q":179322}
        \\{"t_tag":"t1","n":3498,"q":177996}
        \\{"t_tag":"t0","n":3498,"q":174168}
        \\{"t_tag":"t2","n":3501,"q":175433}
        \\
    , "SELECT t.t_tag, count(*) AS n, sum(ss.ss_quantity) AS q FROM 'store_sales.parquet' ss JOIN " ++
        "'tag.parquet' t ON ss.ss_item_sk = t.t_sk GROUP BY t.t_tag");
    _ = try expectText(
        \\{"t_tag":"t0","ss_item_sk":27,"n":167}
        \\{"t_tag":"t2","ss_item_sk":27,"n":167}
        \\{"t_tag":"t3","ss_item_sk":28,"n":334}
        \\{"t_tag":"t1","ss_item_sk":28,"n":167}
        \\{"t_tag":"t0","ss_item_sk":29,"n":334}
        \\{"t_tag":"t2","ss_item_sk":29,"n":167}
        \\{"t_tag":"t0","ss_item_sk":25,"n":334}
        \\{"t_tag":"t2","ss_item_sk":25,"n":167}
        \\{"t_tag":"t1","ss_item_sk":30,"n":332}
        \\{"t_tag":"t3","ss_item_sk":30,"n":166}
        \\{"t_tag":"t1","ss_item_sk":26,"n":332}
        \\{"t_tag":"t3","ss_item_sk":26,"n":166}
        \\
    , "SELECT t.t_tag, ss.ss_item_sk, count(*) AS n FROM 'store_sales.parquet' ss LEFT JOIN " ++
        "'tag.parquet' t ON ss.ss_item_sk = t.t_sk WHERE ss.ss_item_sk > 24 GROUP BY t.t_tag, " ++
        "ss.ss_item_sk");
    try testing.expectEqual(@as(usize, 3), pairs.keys_coded);
    try testing.expectEqual(@as(u64, 0), pairs.windows);
    const both = try expectText(
        \\
    , "SELECT s.s_store_id, e.h, count(*) AS n FROM 'store_sales.parquet' ss JOIN 'store.parquet' s ON " ++
        "ss.ss_store_sk = s.s_store_sk JOIN 'kd2.parquet' e ON ss.ss_store_sk = e.k AND ss.ss_item_sk = " ++
        "e.p GROUP BY s.s_store_id, e.h");
    _ = both;
}

test "rebuild query: a window with few rows left puts its groups before those the next window brings" {
    // `orders` is one row group of two windows. Its WHERE leaves the first window its last twenty-four rows, which
    // fold alone, and the second every row. Nations first met late among the twenty-four still come before the
    // nations the second window's first rows bring: a row keeps its own place in the row group, whichever way its
    // window folds. The frozen CLI's rows, in the order it first meets each group.
    const order = try expectText(
        \\{"c_nationkey":8,"n":21}
        \\{"c_nationkey":15,"n":20}
        \\{"c_nationkey":19,"n":22}
        \\{"c_nationkey":1,"n":22}
        \\{"c_nationkey":12,"n":21}
        \\{"c_nationkey":5,"n":20}
        \\{"c_nationkey":23,"n":18}
        \\{"c_nationkey":16,"n":18}
        \\{"c_nationkey":9,"n":18}
        \\{"c_nationkey":2,"n":18}
        \\{"c_nationkey":20,"n":18}
        \\{"c_nationkey":13,"n":18}
        \\{"c_nationkey":6,"n":18}
        \\{"c_nationkey":24,"n":18}
        \\{"c_nationkey":17,"n":18}
        \\{"c_nationkey":10,"n":18}
        \\{"c_nationkey":3,"n":18}
        \\{"c_nationkey":21,"n":18}
        \\{"c_nationkey":14,"n":18}
        \\{"c_nationkey":7,"n":18}
        \\{"c_nationkey":0,"n":18}
        \\{"c_nationkey":18,"n":18}
        \\{"c_nationkey":11,"n":18}
        \\{"c_nationkey":4,"n":18}
        \\{"c_nationkey":22,"n":18}
        \\
    , "SELECT c.c_nationkey, count(*) AS n FROM 'orders.parquet' o JOIN 'customer.parquet' c ON " ++
        "o.o_custkey = c.c_custkey WHERE o.o_orderkey > 1000 GROUP BY c.c_nationkey");
    try testing.expectEqual(@as(u64, 2), order.windows);
}

test "rebuild query: one key held by more of a build's values than a batch has rows groups by its code" {
    // `kd` holds 200 keys `k`, three rows each, and a text `s` for each key; the few rows of `kf` its WHERE keeps
    // make batches of fewer joined rows than that, over three row groups. Each worker asks its table for a value's
    // group once and every later row reads it by its code; the rows `kd` has no key for are padded and share the
    // NULL slot. The frozen CLI's rows, in the order it first meets each group, whichever worker met it; a call
    // that reads the key folds beside it.
    const text = try expectText(
        \\{"s":"key-37","n":3,"lo":"key-37","v":3}
        \\{"s":"key-74","n":3,"lo":"key-74","v":6}
        \\{"s":"key-40","n":3,"lo":"key-40","v":0}
        \\{"s":"key-77","n":3,"lo":"key-77","v":3}
        \\{"s":"key-114","n":3,"lo":"key-114","v":6}
        \\{"s":"key-80","n":3,"lo":"key-80","v":0}
        \\{"s":"key-117","n":3,"lo":"key-117","v":3}
        \\{"s":"key-154","n":3,"lo":"key-154","v":6}
        \\{"s":"key-120","n":3,"lo":"key-120","v":0}
        \\{"s":"key-157","n":3,"lo":"key-157","v":3}
        \\{"s":"key-194","n":3,"lo":"key-194","v":6}
        \\{"s":"key-160","n":3,"lo":"key-160","v":0}
        \\{"s":"key-197","n":3,"lo":"key-197","v":3}
        \\{"s":null,"n":2,"lo":null,"v":2}
        \\
    , "SELECT d.s, count(*) AS n, min(d.s) AS lo, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd.parquet' d ON f.k = d.k WHERE f.v < 3 GROUP BY d.s");
    try testing.expectEqual(@as(u64, 41), text.by_code);
    // An integer key, the join's own.
    const int = try expectText(
        \\{"k":37,"n":3}
        \\{"k":74,"n":3}
        \\{"k":40,"n":3}
        \\{"k":77,"n":3}
        \\{"k":114,"n":3}
        \\{"k":80,"n":3}
        \\{"k":117,"n":3}
        \\{"k":154,"n":3}
        \\{"k":120,"n":3}
        \\{"k":157,"n":3}
        \\{"k":194,"n":3}
        \\{"k":160,"n":3}
        \\{"k":197,"n":3}
        \\{"k":null,"n":2}
        \\
    , "SELECT d.k, count(*) AS n FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < " ++
        "3 GROUP BY d.k");
    try testing.expectEqual(@as(u64, 41), int.by_code);
    // A call reading a coded build column (d.g has 5 values <= 41 rows) must materialize before updateTableGroupedWithContext.
    // Verbatim frozen db97b030 CLI output at -j1:
    const coded_call = try expectText(
        \\{"k":37,"n":3,"lo":"g2","hi":"g2"}
        \\{"k":74,"n":3,"lo":"g4","hi":"g4"}
        \\{"k":40,"n":3,"lo":"g0","hi":"g0"}
        \\{"k":77,"n":3,"lo":"g2","hi":"g2"}
        \\{"k":114,"n":3,"lo":"g4","hi":"g4"}
        \\{"k":80,"n":3,"lo":"g0","hi":"g0"}
        \\{"k":117,"n":3,"lo":"g2","hi":"g2"}
        \\{"k":154,"n":3,"lo":"g4","hi":"g4"}
        \\{"k":120,"n":3,"lo":"g0","hi":"g0"}
        \\{"k":157,"n":3,"lo":"g2","hi":"g2"}
        \\{"k":194,"n":3,"lo":"g4","hi":"g4"}
        \\{"k":160,"n":3,"lo":"g0","hi":"g0"}
        \\{"k":197,"n":3,"lo":"g2","hi":"g2"}
        \\{"k":null,"n":2,"lo":null,"hi":null}
        \\
    , "SELECT d.k, count(*) AS n, min(d.g) AS lo, max(d.g) AS hi FROM 'kf.parquet' f LEFT JOIN " ++
        "'kd.parquet' d ON f.k = d.k WHERE f.v < 3 GROUP BY d.k");
    try testing.expectEqual(@as(u64, 41), coded_call.by_code);
    // No call at all: the groups are all there is.
    const bare = try expectText(
        \\{"s":"key-37"}
        \\{"s":"key-74"}
        \\{"s":"key-40"}
        \\{"s":"key-77"}
        \\{"s":"key-114"}
        \\{"s":"key-80"}
        \\{"s":"key-117"}
        \\{"s":"key-154"}
        \\{"s":"key-120"}
        \\{"s":"key-157"}
        \\{"s":"key-194"}
        \\{"s":"key-160"}
        \\{"s":"key-197"}
        \\{"s":null}
        \\
    , "SELECT d.s FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.k = d.k WHERE f.v < 3 GROUP BY d.s");
    try testing.expectEqual(@as(u64, 41), bare.by_code);
    // Fewer values than a batch's rows fold by code a window at a time, as they did, and so do two keys.
    const few = try expectText(
        \\{"i_category":"cat-2","n":1000,"q":51596,"top":"cat-2"}
        \\{"i_category":null,"n":1000,"q":49117,"top":null}
        \\{"i_category":"cat-3","n":835,"q":42523,"top":"cat-3"}
        \\{"i_category":"cat-0","n":1001,"q":51488,"top":"cat-0"}
        \\{"i_category":"cat-1","n":1164,"q":57776,"top":"cat-1"}
        \\
    , "SELECT i.i_category, count(*) AS n, sum(ss.ss_quantity) AS q, max(i.i_category) AS top FROM " ++
        "'store_sales.parquet' ss LEFT JOIN 'item.parquet' i ON ss.ss_item_sk = i.i_item_sk GROUP BY " ++
        "i.i_category");
    try testing.expectEqual(@as(u64, 0), few.by_code);
    const two = try expectText(
        \\{"i_category":"cat-0","i_item_sk":12,"n":17}
        \\{"i_category":"cat-2","i_item_sk":22,"n":17}
        \\{"i_category":"cat-2","i_item_sk":2,"n":16}
        \\
    , "SELECT i.i_category, i.i_item_sk, count(*) AS n FROM 'store_sales.parquet' ss LEFT JOIN " ++
        "'item.parquet' i ON ss.ss_item_sk = i.i_item_sk WHERE ss.ss_quantity > 99 GROUP BY i.i_category," ++
        " i.i_item_sk");
    try testing.expectEqual(@as(u64, 0), two.by_code);
}

test "rebuild query: empty build with computed key returns 0 rows on INNER and overflows on LEFT" {
    const engine_write = @import("../write.zig");
    const consumer = @import("../../core/consumer.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const pf = try std.fmt.allocPrint(a, "{s}/f.parquet", .{tmp.path});
    const pd = try std.fmt.allocPrint(a, "{s}/d.parquet", .{tmp.path});
    const pr = try std.fmt.allocPrint(a, "{s}/r.parquet", .{tmp.path});
    {
        var ids = [_]i64{ 1, 2 };
        var ks = [_]i64{ 10, 10 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "id", .col = .{ .i64 = .{ .values = &ids } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "k", .col = .{ .i64 = .{ .values = &ks } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd = try engine_write.createFile(pf);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, ids.len, .SNAPPY, .{}, .{});
    }
    {
        var vals = [_]i64{ 10, 20 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "i8", .col = .{ .i64 = .{ .values = &vals } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd = try engine_write.createFile(pd);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, vals.len, .SNAPPY, .{}, .{});
    }
    {
        var ks = [_]i64{ 10, 10 };
        var vs = [_]i64{ 1, 2 };
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .col = .{ .i64 = .{ .values = &ks } }, .parquet_type = .INT64, .nullable = false },
            .{ .name = "v", .col = .{ .i64 = .{ .values = &vs } }, .parquet_type = .INT64, .nullable = false },
        };
        const fd = try engine_write.createFile(pr);
        defer local_fs.close(fd);
        var sink: engine_write.FdSink = .{ .fd = fd };
        _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, ks.len, .SNAPPY, .{}, .{});
    }

    // Verbatim frozen db97b030 CLI output at -j1:
    //   INNER count / rows:          {"n":0} / (empty)
    //   LEFT CTE:                    zpq query: integer overflow in +
    //   INNER pair (empty 2nd/1st):  {"n":0} / {"n":0}
    //   LEFT pair CTE:               zpq query: integer overflow in +
    const inner_count = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS n FROM '{s}' f JOIN '{s}' d ON f.id + 9223372036854775807 = d.i8 WHERE d.i8 < 0",
        .{ pf, pd },
    );
    const inner_rows = try std.fmt.allocPrint(
        a,
        "SELECT f.id FROM '{s}' f JOIN '{s}' d ON f.id + 9223372036854775807 = d.i8 WHERE d.i8 < 0",
        .{ pf, pd },
    );
    const left_cte = try std.fmt.allocPrint(
        a,
        "WITH d AS (SELECT i8 FROM '{s}' WHERE i8 < 0) SELECT count(*) AS n FROM '{s}' f LEFT JOIN d ON f.id + 9223372036854775807 = d.i8",
        .{ pd, pf },
    );
    const pair_inner_2nd = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS n FROM '{s}' f JOIN '{s}' r ON f.k = r.k JOIN '{s}' d ON f.id + 9223372036854775807 = d.i8 WHERE d.i8 < 0",
        .{ pf, pr, pd },
    );
    const pair_inner_1st = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS n FROM '{s}' f JOIN '{s}' d ON f.id + 9223372036854775807 = d.i8 JOIN '{s}' r ON f.k = r.k WHERE d.i8 < 0",
        .{ pf, pd, pr },
    );
    const pair_left = try std.fmt.allocPrint(
        a,
        "WITH d AS (SELECT i8 FROM '{s}' WHERE i8 < 0) SELECT count(*) AS n FROM '{s}' f JOIN '{s}' r ON f.k = r.k LEFT JOIN d ON f.id + 9223372036854775807 = d.i8",
        .{ pd, pf, pr },
    );
    _ = try expectText(
        \\{"n":0}
        \\
    , inner_count);
    _ = try expectText("", inner_rows);
    try expectRaised(error.IntegerOverflowAdd, left_cte);
    _ = try expectText(
        \\{"n":0}
        \\
    , pair_inner_2nd);
    _ = try expectText(
        \\{"n":0}
        \\
    , pair_inner_1st);
    try expectRaised(error.IntegerOverflowAdd, pair_left);
}

fn writeTestParquet(
    a: std.mem.Allocator,
    path: []const u8,
    cols: []const @import("../../core/expr/agg.zig").OutputCol,
    rows: i64,
    rg_rows: usize,
) !void {
    const engine_write = @import("../write.zig");
    const encode = @import("../../core/consumer/encode.zig");
    const fd = try engine_write.createFile(path);
    defer local_fs.close(fd);
    var sink: engine_write.FdSink = .{ .fd = fd };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), cols, rows, rg_rows, .SNAPPY, .{}, .{});
}

fn rewriteTestParquet(path: []const u8, footer_fn: *const fn (*@import("../../core/schema.zig").FileMetaData) void) !void {
    const integration_support = @import("../../core/scan/integration_support.zig");
    const raw = try local_fs.readFile(testing.allocator, path);
    defer testing.allocator.free(raw);
    const patched = try integration_support.rewritten(raw, .{ .footer = footer_fn });
    defer testing.allocator.free(patched);
    const fd = try local_fs.createFile(path);
    defer local_fs.close(fd);
    try local_fs.writeAll(fd, patched);
}

test "rebuild query: foldByCode range handles out-of-range keys, NULLs, and missing statistics" {
    const expr_agg = @import("../../core/expr/agg.zig");
    const schema = @import("../../core/schema.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const n = 1200;
    const ks = try a.alloc(i64, n);
    const k_defs = try a.alloc(u32, n);
    const vs = try a.alloc(i64, n);
    const ds = try a.alloc(f64, n);
    for (0..n) |i| {
        k_defs[i] = 1;
        ks[i] = 10 + @as(i64, @intCast(i % 10));
        vs[i] = @as(i64, @intCast(i % 17)) - 3;
        ds[i] = @as(f64, @floatFromInt(i % 11)) * 0.5;
    }
    k_defs[0] = 0;
    ks[0] = 0;
    ks[1] = -500;
    ks[2] = 5000;
    ks[3] = std.math.minInt(i64);
    ks[4] = std.math.maxInt(i64);
    k_defs[250] = 0;
    ks[250] = 0;
    ks[251] = -500;
    ks[252] = 9999;

    const p_raw = try std.fmt.allocPrint(a, "{s}/raw.parquet", .{tmp.path});
    const p_poison = try std.fmt.allocPrint(a, "{s}/poisoned.parquet", .{tmp.path});
    const p_no1 = try std.fmt.allocPrint(a, "{s}/nostats_one.parquet", .{tmp.path});
    const p_noall = try std.fmt.allocPrint(a, "{s}/nostats_all.parquet", .{tmp.path});
    const p_dim = try std.fmt.allocPrint(a, "{s}/dim.parquet", .{tmp.path});
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks, .def_levels = k_defs, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT64, .nullable = true },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = ds } }, .parquet_type = .DOUBLE, .nullable = false },
    };
    // 4 RGs x 300 rows; poisoned bounds [10, 409] give values=400 > 300 so foldByCode takes the range map.
    try writeTestParquet(a, p_raw, &cols, n, 300);
    for ([_][]const u8{ p_poison, p_no1, p_noall }) |dst| {
        const bytes = try local_fs.readFile(a, p_raw);
        const fd = try local_fs.createFile(dst);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    const dim_ks = [_]i64{ -500, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 5000 };
    const dim_vs = [_]i64{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    try writeTestParquet(a, p_dim, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &dim_ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "dv", .col = .{ .i64 = .{ .values = &dim_vs } }, .parquet_type = .INT64, .nullable = false },
    }, dim_ks.len, dim_ks.len);

    const poison = struct {
        var lo: [8]u8 = undefined;
        var hi: [8]u8 = undefined;
        fn f(meta: *schema.FileMetaData) void {
            std.mem.writeInt(i64, &lo, 10, .little);
            std.mem.writeInt(i64, &hi, 409, .little);
            for (meta.row_groups.items) |*rg| {
                const st = &rg.columns.items[0].meta_data.?.statistics.?;
                st.min_value = &lo;
                st.max_value = &hi;
                st.min = &lo;
                st.max = &hi;
            }
        }
    }.f;
    const strip_one = struct {
        fn f(meta: *schema.FileMetaData) void {
            meta.row_groups.items[1].columns.items[0].meta_data.?.statistics = null;
        }
    }.f;
    const strip_all = struct {
        fn f(meta: *schema.FileMetaData) void {
            for (meta.row_groups.items) |*rg| {
                rg.columns.items[0].meta_data.?.statistics = null;
            }
        }
    }.f;
    try rewriteTestParquet(p_poison, poison);
    try rewriteTestParquet(p_no1, strip_one);
    try rewriteTestParquet(p_noall, strip_all);

    const q_poison = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv, min(f.v) AS mn, avg(f.d) AS ad FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p_poison, p_dim });
    const q_no1 = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv, min(f.v) AS mn, avg(f.d) AS ad FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p_no1, p_dim });
    const q_noall = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv, min(f.v) AS mn, avg(f.d) AS ad FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p_noall, p_dim });
    const q_join = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(d.dv) AS sdv FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY f.k ORDER BY f.k", .{ p_poison, p_dim });

    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want_scan =
        \\{"k":null,"n":2,"sv":6,"mn":-3,"ad":2}
        \\{"k":-500,"n":2,"sv":8,"mn":-2,"ad":2.5}
        \\{"k":5000,"n":1,"sv":-1,"mn":-1,"ad":1}
        \\{"k":-9223372036854775808,"n":1,"sv":0,"mn":0,"ad":1.5}
        \\{"k":9223372036854775807,"n":1,"sv":1,"mn":1,"ad":2}
        \\{"k":15,"n":120,"sv":597,"mn":-3,"ad":2.495833333333333}
        \\{"k":16,"n":120,"sv":598,"mn":-3,"ad":2.4916666666666667}
        \\{"k":17,"n":120,"sv":599,"mn":-3,"ad":2.4875}
        \\{"k":18,"n":120,"sv":600,"mn":-3,"ad":2.4833333333333334}
        \\{"k":19,"n":120,"sv":601,"mn":-3,"ad":2.4791666666666665}
        \\{"k":10,"n":118,"sv":586,"mn":-3,"ad":2.5254237288135593}
        \\{"k":11,"n":118,"sv":585,"mn":-3,"ad":2.51271186440678}
        \\{"k":12,"n":118,"sv":584,"mn":-3,"ad":2.5}
        \\{"k":13,"n":119,"sv":595,"mn":-3,"ad":2.5126050420168067}
        \\{"k":14,"n":119,"sv":595,"mn":-3,"ad":2.504201680672269}
        \\{"k":9999,"n":1,"sv":11,"mn":11,"ad":5}
        \\
    ;
    const want_join =
        \\{"k":-500,"n":2,"sdv":2}
        \\{"k":10,"n":118,"sdv":236}
        \\{"k":11,"n":118,"sdv":354}
        \\{"k":12,"n":118,"sdv":472}
        \\{"k":13,"n":119,"sdv":595}
        \\{"k":14,"n":119,"sdv":714}
        \\{"k":15,"n":120,"sdv":840}
        \\{"k":16,"n":120,"sdv":960}
        \\{"k":17,"n":120,"sdv":1080}
        \\{"k":18,"n":120,"sdv":1200}
        \\{"k":19,"n":120,"sdv":1320}
        \\{"k":5000,"n":1,"sdv":12}
        \\
    ;
    const s_poison = try expectText(want_scan, q_poison);
    try testing.expectEqual(@as(u64, n), s_poison.by_code);
    const s_join = try expectText(want_join, q_join);
    try testing.expect(s_join.by_code > 0);
    const s_no1 = try expectText(want_scan, q_no1);
    try testing.expectEqual(@as(u64, 0), s_no1.by_code);
    const s_noall = try expectText(want_scan, q_noall);
    try testing.expectEqual(@as(u64, 0), s_noall.by_code);
}

test "rebuild query: foldByCode range keeps key at footer max + 1 separate from NULL" {
    const expr_agg = @import("../../core/expr/agg.zig");
    const schema = @import("../../core/schema.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 4 RGs x 300 rows; footer bounds [10, 409] give values=400 > 300 and fit globalFits, taking the range map.
    // Key 410 = hi + 1 gives diff == values, the index of the NULL slot; both orders appear.
    const n = 1200;
    const ks = try a.alloc(i64, n);
    const k_defs = try a.alloc(u32, n);
    const vs = try a.alloc(i64, n);
    for (0..n) |i| {
        k_defs[i] = 1;
        ks[i] = 10 + @as(i64, @intCast(i % 10));
        vs[i] = 1;
    }
    k_defs[0] = 0;
    ks[0] = 0;
    vs[0] = 100;
    ks[1] = 410;
    vs[1] = 200;
    ks[300] = 410;
    vs[300] = 300;
    k_defs[301] = 0;
    ks[301] = 0;
    vs[301] = 400;

    const p_f = try std.fmt.allocPrint(a, "{s}/f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks, .def_levels = k_defs, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT64, .nullable = true },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
    }, n, 300);
    const dim_ks = [_]i64{ 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 };
    const dim_vs = [_]i64{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &dim_ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "dv", .col = .{ .i64 = .{ .values = &dim_vs } }, .parquet_type = .INT64, .nullable = false },
    }, dim_ks.len, dim_ks.len);

    const patch = struct {
        var lo: [8]u8 = undefined;
        var hi: [8]u8 = undefined;
        fn f(meta: *schema.FileMetaData) void {
            std.mem.writeInt(i64, &lo, 10, .little);
            std.mem.writeInt(i64, &hi, 409, .little);
            for (meta.row_groups.items) |*rg| {
                const st = &rg.columns.items[0].meta_data.?.statistics.?;
                st.min_value = &lo;
                st.max_value = &hi;
                st.min = &lo;
                st.max = &hi;
            }
        }
    }.f;
    try rewriteTestParquet(p_f, patch);

    const sql = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k ORDER BY f.k", .{ p_f, p_d });
    const want =
        \\{"k":10,"n":118,"sv":118}
        \\{"k":11,"n":118,"sv":118}
        \\{"k":12,"n":120,"sv":120}
        \\{"k":13,"n":120,"sv":120}
        \\{"k":14,"n":120,"sv":120}
        \\{"k":15,"n":120,"sv":120}
        \\{"k":16,"n":120,"sv":120}
        \\{"k":17,"n":120,"sv":120}
        \\{"k":18,"n":120,"sv":120}
        \\{"k":19,"n":120,"sv":120}
        \\{"k":410,"n":2,"sv":500}
        \\{"k":null,"n":2,"sv":500}
        \\
    ;
    const stats = try expectText(want, sql);
    try testing.expectEqual(@as(u64, n), stats.by_code);
}

test "rebuild query: foldByCode range takes signed INT32/INT64 and skips unsigned and DATE keys" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 4 RGs x 300 rows; every key spans 400 values (> 300) and fits globalFits(4) so type alone decides.
    const n = 1200;
    const jk = try a.alloc(i32, n);
    const si32 = try a.alloc(i32, n);
    const si64 = try a.alloc(i64, n);
    const u32k = try a.alloc(i32, n);
    const u64k = try a.alloc(i64, n);
    const dtk = try a.alloc(i32, n);
    const vs = try a.alloc(i64, n);
    for (0..n) |i| {
        const m: i64 = @intCast(i % 10);
        const off: i64 = if (i == 0) 0 else if (i == 1) 399 else m;
        jk[i] = @intCast(1 + m);
        si32[i] = @intCast(1 + off);
        si64[i] = 1 + off;
        u32k[i] = @bitCast(@as(u32, @intCast(3_000_000_000 + off)));
        u64k[i] = @bitCast(@as(u64, @intCast(10_000_000_000_000_000_000 + @as(u64, @intCast(off)))));
        dtk[i] = @intCast(18000 + off);
        vs[i] = @intCast((i % 5) + 1);
    }
    const path = try std.fmt.allocPrint(a, "{s}/types.parquet", .{tmp.path});
    const p_tdim = try std.fmt.allocPrint(a, "{s}/tdim.parquet", .{tmp.path});
    try writeTestParquet(a, path, &[_]expr_agg.OutputCol{
        .{ .name = "jk", .col = .{ .i32 = .{ .values = jk } }, .parquet_type = .INT32, .nullable = false },
        .{ .name = "si32", .col = .{ .i32 = .{ .values = si32 } }, .parquet_type = .INT32, .nullable = false },
        .{ .name = "si64", .col = .{ .i64 = .{ .values = si64 } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "u32k", .col = .{ .i32 = .{ .values = u32k } }, .parquet_type = .INT32, .nullable = false, .converted_type = .UINT_32, .logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } } },
        .{ .name = "u64k", .col = .{ .i64 = .{ .values = u64k } }, .parquet_type = .INT64, .nullable = false, .converted_type = .UINT_64, .logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } } },
        .{ .name = "dtk", .col = .{ .i32 = .{ .values = dtk } }, .parquet_type = .INT32, .nullable = false, .converted_type = .DATE, .logical_type = .{ .DATE = .{} } },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
    }, n, 300);
    const tdim_k = [_]i32{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    try writeTestParquet(a, p_tdim, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i32 = .{ .values = &tdim_k } }, .parquet_type = .INT32, .nullable = false },
    }, tdim_k.len, tdim_k.len);

    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want_s =
        \\{"k":1,"n":120,"sv":120}
        \\{"k":400,"n":1,"sv":2}
        \\{"k":3,"n":120,"sv":360}
        \\{"k":4,"n":120,"sv":480}
        \\{"k":5,"n":120,"sv":600}
        \\{"k":6,"n":120,"sv":120}
        \\{"k":7,"n":120,"sv":240}
        \\{"k":8,"n":120,"sv":360}
        \\{"k":9,"n":120,"sv":480}
        \\{"k":10,"n":120,"sv":600}
        \\{"k":2,"n":119,"sv":238}
        \\
    ;
    const want_u32 =
        \\{"k":3000000000,"n":120,"sv":120}
        \\{"k":3000000399,"n":1,"sv":2}
        \\{"k":3000000002,"n":120,"sv":360}
        \\{"k":3000000003,"n":120,"sv":480}
        \\{"k":3000000004,"n":120,"sv":600}
        \\{"k":3000000005,"n":120,"sv":120}
        \\{"k":3000000006,"n":120,"sv":240}
        \\{"k":3000000007,"n":120,"sv":360}
        \\{"k":3000000008,"n":120,"sv":480}
        \\{"k":3000000009,"n":120,"sv":600}
        \\{"k":3000000001,"n":119,"sv":238}
        \\
    ;
    const want_u64 =
        \\{"k":10000000000000000000,"n":120,"sv":120}
        \\{"k":10000000000000000399,"n":1,"sv":2}
        \\{"k":10000000000000000002,"n":120,"sv":360}
        \\{"k":10000000000000000003,"n":120,"sv":480}
        \\{"k":10000000000000000004,"n":120,"sv":600}
        \\{"k":10000000000000000005,"n":120,"sv":120}
        \\{"k":10000000000000000006,"n":120,"sv":240}
        \\{"k":10000000000000000007,"n":120,"sv":360}
        \\{"k":10000000000000000008,"n":120,"sv":480}
        \\{"k":10000000000000000009,"n":120,"sv":600}
        \\{"k":10000000000000000001,"n":119,"sv":238}
        \\
    ;
    const want_dt =
        \\{"k":18000,"n":120,"sv":120}
        \\{"k":18399,"n":1,"sv":2}
        \\{"k":18002,"n":120,"sv":360}
        \\{"k":18003,"n":120,"sv":480}
        \\{"k":18004,"n":120,"sv":600}
        \\{"k":18005,"n":120,"sv":120}
        \\{"k":18006,"n":120,"sv":240}
        \\{"k":18007,"n":120,"sv":360}
        \\{"k":18008,"n":120,"sv":480}
        \\{"k":18009,"n":120,"sv":600}
        \\{"k":18001,"n":119,"sv":238}
        \\
    ;
    const Case = struct { col: []const u8, taken: bool, want: []const u8 };
    const cases = [_]Case{
        .{ .col = "si32", .taken = true, .want = want_s },
        .{ .col = "si64", .taken = true, .want = want_s },
        .{ .col = "u32k", .taken = false, .want = want_u32 },
        .{ .col = "u64k", .taken = false, .want = want_u64 },
        .{ .col = "dtk", .taken = false, .want = want_dt },
    };
    for (cases) |c| {
        const sql = try std.fmt.allocPrint(a, "SELECT f.{s} AS k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f JOIN '{s}' d ON f.jk = d.k GROUP BY f.{s}", .{ c.col, path, p_tdim, c.col });
        const stats = try expectText(c.want, sql);
        try testing.expectEqual(@as(u64, if (c.taken) n else 0), stats.by_code);
    }
}

test "rebuild query: foldByCode range profitability rule counts workers and row density" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 16 RGs x 125 rows = 2,000 rows, span [0, 800] (ids = 802):
    //   2 * 802 = 1,604 <= 2,000
    //   -j1:  1 * 802 * 4 = 3,208  <= 2,000 * 24 = 48,000 -> taken
    //   -j16: 16 * 802 * 4 = 51,328 > 2,000 * 24 = 48,000 -> skipped
    const n1 = 2000;
    const k1 = try a.alloc(i64, n1);
    const v1 = try a.alloc(i64, n1);
    for (0..n1) |i| {
        k1[i] = if (i == 0) 0 else if (i == 1) 800 else @intCast(i % 8);
        v1[i] = @intCast((i % 7) + 1);
    }
    const p1 = try std.fmt.allocPrint(a, "{s}/workers.parquet", .{tmp.path});
    const p_tiny = try std.fmt.allocPrint(a, "{s}/tiny_d.parquet", .{tmp.path});
    try writeTestParquet(a, p1, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = k1 } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = v1 } }, .parquet_type = .INT64, .nullable = false },
    }, n1, 125);
    const tiny_k = [_]i64{ 1, 2 };
    try writeTestParquet(a, p_tiny, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &tiny_k } }, .parquet_type = .INT64, .nullable = false },
    }, tiny_k.len, tiny_k.len);

    const q1 = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p1, p_tiny });
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want1 =
        \\{"k":0,"n":250,"sv":995}
        \\{"k":800,"n":1,"sv":2}
        \\{"k":2,"n":250,"sv":1005}
        \\{"k":3,"n":250,"sv":1003}
        \\{"k":4,"n":250,"sv":1001}
        \\{"k":5,"n":250,"sv":999}
        \\{"k":6,"n":250,"sv":997}
        \\{"k":7,"n":250,"sv":995}
        \\{"k":1,"n":249,"sv":998}
        \\
    ;
    var s1: Stats = .{};
    var why: ?Decline = null;
    {
        const text = try planTextWith(q1, 64 << 20, &s1, &why, .{ .threads = 1 });
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(want1, text);
        try testing.expectEqual(@as(u64, n1), s1.by_code);
    }
    {
        const text = try planTextWith(q1, 64 << 20, &s1, &why, .{ .threads = 16 });
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(want1, text);
        try testing.expectEqual(@as(u64, 0), s1.by_code);
    }

    // 200 rows, span [0, 199] (ids = 201): 2 * 201 = 402 > 200 -> skipped even at -j1.
    const n2 = 200;
    const k2 = try a.alloc(i64, n2);
    const v2 = try a.alloc(i64, n2);
    for (0..n2) |i| {
        k2[i] = if (i == 0) 0 else if (i == 1) 199 else @intCast(i % 5);
        v2[i] = @intCast((i % 3) + 1);
    }
    const p2 = try std.fmt.allocPrint(a, "{s}/dense_fail.parquet", .{tmp.path});
    try writeTestParquet(a, p2, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = k2 } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = v2 } }, .parquet_type = .INT64, .nullable = false },
    }, n2, n2);
    const q2 = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p2, p_tiny });
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want2 =
        \\{"k":0,"n":40,"sv":79}
        \\{"k":199,"n":1,"sv":2}
        \\{"k":2,"n":40,"sv":81}
        \\{"k":3,"n":40,"sv":79}
        \\{"k":4,"n":40,"sv":80}
        \\{"k":1,"n":39,"sv":78}
        \\
    ;
    const s2 = try expectText(want2, q2);
    try testing.expectEqual(@as(u64, 0), s2.by_code);

    // 4 RGs x 300 rows, span [0, 9] (values = 10 <= 300 = batch.num_rows): skipped by the shared size rule even though globalFits is true.
    const n3 = 1200;
    const k3 = try a.alloc(i64, n3);
    const v3 = try a.alloc(i64, n3);
    for (0..n3) |i| {
        k3[i] = @intCast(i % 10);
        v3[i] = @intCast((i % 3) + 1);
    }
    const p3 = try std.fmt.allocPrint(a, "{s}/small_range.parquet", .{tmp.path});
    try writeTestParquet(a, p3, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = k3 } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = v3 } }, .parquet_type = .INT64, .nullable = false },
    }, n3, 300);
    const q3 = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ p3, p_tiny });
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want3 =
        \\{"k":0,"n":120,"sv":240}
        \\{"k":1,"n":120,"sv":240}
        \\{"k":2,"n":120,"sv":240}
        \\{"k":3,"n":120,"sv":240}
        \\{"k":4,"n":120,"sv":240}
        \\{"k":5,"n":120,"sv":240}
        \\{"k":6,"n":120,"sv":240}
        \\{"k":7,"n":120,"sv":240}
        \\{"k":8,"n":120,"sv":240}
        \\{"k":9,"n":120,"sv":240}
        \\
    ;
    const s3 = try expectText(want3, q3);
    try testing.expectEqual(@as(u64, 0), s3.by_code);
}

test "rebuild query: foldByCode range keeps order with sparse selection and coded join key across workers" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 16 RGs x 1024 rows = 16,384 rows, 10 distinct keys spanning [150, 1500] (values=1351 > 1024, dictionary-coded on join key), sparse WHERE keeps ~11 rows/window (< 1024/4).
    const n = 16 * 1024;
    const fk = try a.alloc(i64, n);
    const fw = try a.alloc(i64, n);
    const fv = try a.alloc(i64, n);
    for (0..n) |i| {
        const rg = i / 1024;
        const row = i % 1024;
        fk[i] = (1 + @as(i64, @intCast((i * 7 + rg * 3) % 10))) * 150;
        fw[i] = if (row % 101 == 0) 0 else 1;
        fv[i] = @intCast((i % 13) + 1);
    }
    const pf = try std.fmt.allocPrint(a, "{s}/f.parquet", .{tmp.path});
    const pd = try std.fmt.allocPrint(a, "{s}/d.parquet", .{tmp.path});
    try writeTestParquet(a, pf, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = fk } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "w", .col = .{ .i64 = .{ .values = fw } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = fv } }, .parquet_type = .INT64, .nullable = false },
    }, n, 1024);
    const dk = [_]i64{ 150, 300, 450, 600, 750, 900, 1050, 1200, 1350, 1500 };
    const dl = [_]i64{ 10, 20, 30, 40, 50, 60, 70, 80, 90, 100 };
    try writeTestParquet(a, pd, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &dk } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "lbl", .col = .{ .i64 = .{ .values = &dl } }, .parquet_type = .INT64, .nullable = false },
    }, dk.len, dk.len);

    // LEFT JOIN preserves docs/output-format.md probe first-seen order in the frozen CLI too (INNER uses GroupJoin).
    const sql = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv, min(f.v) AS mn FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k WHERE f.w = 0 GROUP BY f.k", .{ pf, pd });
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const want =
        \\{"k":150,"n":18,"sv":125,"mn":1}
        \\{"k":1200,"n":17,"sv":119,"mn":1}
        \\{"k":750,"n":18,"sv":134,"mn":2}
        \\{"k":300,"n":18,"sv":125,"mn":1}
        \\{"k":1350,"n":17,"sv":122,"mn":2}
        \\{"k":900,"n":18,"sv":121,"mn":1}
        \\{"k":450,"n":18,"sv":138,"mn":2}
        \\{"k":1500,"n":17,"sv":112,"mn":1}
        \\{"k":1050,"n":17,"sv":129,"mn":2}
        \\{"k":600,"n":18,"sv":121,"mn":1}
        \\
    ;
    const stats = try expectText(want, sql);
    try testing.expect(stats.keys_coded > 0);
    try testing.expect(stats.by_code > 0);
}

test "rebuild query: foldByCode range drops optional map under a tight ledger and still answers" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // The map must cost more than the ordinary fold needs even with larger pages.
    // 100,000 rows, span [0, 45000] (45,002 ids, 180,008 bytes).
    const n = 100_000;
    const ks = try a.alloc(i64, n);
    const vs = try a.alloc(i64, n);
    for (0..n) |i| {
        ks[i] = if (i == 0) 0 else if (i == 1) 45_000 else @intCast(i % 20);
        vs[i] = @intCast((i % 7) + 1);
    }
    const path = try std.fmt.allocPrint(a, "{s}/tight.parquet", .{tmp.path});
    const p_tiny = try std.fmt.allocPrint(a, "{s}/tiny_d.parquet", .{tmp.path});
    try writeTestParquet(a, path, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
    }, n, n);
    const tiny_k = [_]i64{ 1, 2 };
    try writeTestParquet(a, p_tiny, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &tiny_k } }, .parquet_type = .INT64, .nullable = false },
    }, tiny_k.len, tiny_k.len);
    const sql = try std.fmt.allocPrint(a, "SELECT f.k, count(*) AS n, sum(f.v) AS sv FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.k", .{ path, p_tiny });
    var why: ?Decline = null;
    var roomy: Stats = .{};
    const want = try planTextWith(sql, 64 << 20, &roomy, &why, .{ .threads = 1 });
    defer testing.allocator.free(want);
    try testing.expectEqual(@as(u64, n), roomy.by_code);

    var saw_fallback = false;
    var saw_ok = false;
    var lo: usize = 0;
    var hi: usize = 12 << 20;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (planTextWith(sql, mid, null, &why, .{ .threads = 1 })) |text| {
            testing.allocator.free(text);
            hi = mid;
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            lo = mid + 1;
        }
    }
    var limit = lo;
    while (limit <= lo + 96 * 1024) : (limit += 4096) {
        var s: Stats = .{};
        const text = planTextWith(sql, limit, &s, &why, .{ .threads = 1 }) catch |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            continue;
        };
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(want, text);
        saw_ok = true;
        if (s.by_code == 0) saw_fallback = true;
    }
    try testing.expect(saw_ok);
    try testing.expect(saw_fallback);
}

test "rebuild query: 17 mixed DECIMAL and integer aggregates fall back cleanly and match CLI" {
    // 17 calls > agg_state.max_calls (16), so compact.stride == 0 and GroupTable uses the 48 B Accumulator union.
    // Verbatim frozen db97b030 CLI output (identical at -j1, -j2, -j16):
    const sql =
        "SELECT dd.d_year, count(*) AS c0, count(s.ss_quantity) AS c1, sum(s.ss_quantity) AS c2, " ++
        "avg(s.ss_quantity) AS c3, min(s.ss_quantity) AS c4, max(s.ss_quantity) AS c5, " ++
        "sum(s.ss_net_paid) AS c6, avg(s.ss_net_paid) AS c7, min(s.ss_net_paid) AS c8, max(s.ss_net_paid) AS c9, " ++
        "sum(s.ss_ext_sales_price) AS c10, avg(s.ss_ext_sales_price) AS c11, min(s.ss_ext_sales_price) AS c12, max(s.ss_ext_sales_price) AS c13, " ++
        "sum(s.ss_net_profit) AS c14, min(s.ss_net_profit) AS c15, max(s.ss_net_profit) AS c16 " ++
        "FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk " ++
        "GROUP BY dd.d_year ORDER BY dd.d_year";
    const want =
        \\{"d_year":1999,"c0":1501,"c1":1501,"c2":75086,"c3":50.02398401065956,"c4":1,"c5":100,"c6":375198.65,"c7":249.965789,"c8":0.11,"c9":499.99,"c10":735663.84,"c11":500.451592,"c12":0.98,"c13":999.68,"c14":15451.55,"c15":-89.67,"c16":109.97}
        \\{"d_year":2000,"c0":1511,"c1":1511,"c2":76519,"c3":50.64129715420251,"c4":1,"c5":100,"c6":374995.12,"c7":248.176784,"c8":0.22,"c9":498.84,"c10":740282.43,"c11":499.178982,"c12":0.36,"c13":999.37,"c14":14384.64,"c15":-89.96,"c16":109.42}
        \\{"d_year":2001,"c0":1509,"c1":1509,"c2":76708,"c3":50.8336646785951,"c4":1,"c5":100,"c6":377361.11,"c7":250.073632,"c8":1.03,"c9":499.65,"c10":738647.79,"c11":498.749352,"c12":0.05,"c13":999.06,"c14":15449.17,"c15":-89.80,"c16":109.84}
        \\{"d_year":2002,"c0":4,"c1":4,"c2":288,"c3":72,"c4":72,"c5":72,"c6":700.76,"c7":175.190000,"c8":16.19,"c9":372.19,"c10":1757.23,"c11":439.307500,"c12":30.82,"c13":803.14,"c14":-32.28,"c15":-74.07,"c16":57.93}
        \\
    ;
    _ = try expectText(want, sql);
}

test "rebuild query: compact DECIMAL sums, avgs, extremes, overflow, and cancellation match CLI" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const nine37: i128 = 90_000_000_000_000_000_000_000_000_000_000_000_000;
    const f_k = [_]i64{ 1, 1, 2, 3, 1, 2, 2, 3, 4, 4, 4 };
    const f_x = [_]i64{ 0, 0, 1, 1, 0, -1, 1, 1, -1, 1, -1 };
    const f_d32 = [_]i32{ 0, 0, 100, 10, 0, -50, 25, 20, -100, 50, -25 };
    const f_d64 = [_]i64{ 0, 0, 10_000_000_000_000, 5, 0, -5_000_000_000_000, 2_500_000_000_000, 6, -900, 300, -300 };
    const f_dw = [_]i128{ 0, 0, nine37, nine37, 0, nine37, -nine37, nine37, -nine37, -nine37, nine37 };
    const f_defs = [_]u32{ 0, 0, 1, 1, 0, 1, 1, 1, 1, 1, 1 };
    const d_k = [_]i64{ 1, 2, 3, 4 };

    const p_f = try std.fmt.allocPrint(a, "{s}/dec_f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/dec_d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &f_k } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "x", .col = .{ .i64 = .{ .values = &f_x } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d32", .col = .{ .i32 = .{ .values = &f_d32, .def_levels = &f_defs, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT32, .nullable = true, .dec = .{ .precision = 7, .scale = 2 } },
        .{ .name = "d64", .col = .{ .i64 = .{ .values = &f_d64, .def_levels = &f_defs, .max_def = 1, .has_nulls = true } }, .parquet_type = .INT64, .nullable = true, .dec = .{ .precision = 15, .scale = 2 } },
        .{ .name = "dw", .col = .{ .i128 = .{ .values = &f_dw, .def_levels = &f_defs, .max_def = 1, .has_nulls = true } }, .parquet_type = .FIXED_LEN_BYTE_ARRAY, .nullable = true, .dec = .{ .precision = 38, .scale = 2 } },
    }, f_k.len, 4);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &d_k } }, .parquet_type = .INT64, .nullable = false },
    }, d_k.len, d_k.len);

    // Group 1 stays all NULL; group 2 verifies INT32/INT64/FLBA shared sum+avg and +9e37 + 9e37 - 9e37 cancellation;
    // group 4 verifies negative totals including wide FLBA -9e37 - 9e37 + 9e37 crossing -2^127.
    const q_ok = try std.fmt.allocPrint(a, "SELECT f.k, sum(f.d32) AS s32, avg(f.d32) AS a32, sum(f.d64) AS s64, avg(f.d64) AS a64, " ++
        "sum(f.dw) AS sw, avg(f.dw) AS aw, min(f.dw) AS mnw, max(f.dw) AS mxw " ++
        "FROM '{s}' f JOIN '{s}' d ON f.k = d.k WHERE f.k != 3 GROUP BY f.k ORDER BY f.k", .{ p_f, p_d });
    const want =
        \\{"k":1,"s32":null,"a32":null,"s64":null,"a64":null,"sw":null,"aw":null,"mnw":null,"mxw":null}
        \\{"k":2,"s32":0.75,"a32":0.250000,"s64":75000000000.00,"a64":25000000000.000000,"sw":900000000000000000000000000000000000.00,"aw":300000000000000000000000000000000000.00,"mnw":-900000000000000000000000000000000000.00,"mxw":900000000000000000000000000000000000.00}
        \\{"k":4,"s32":-0.75,"a32":-0.250000,"s64":-9.00,"a64":-3.000000,"sw":-900000000000000000000000000000000000.00,"aw":-300000000000000000000000000000000000.00,"mnw":-900000000000000000000000000000000000.00,"mxw":900000000000000000000000000000000000.00}
        \\
    ;
    _ = try expectText(want, q_ok);

    // FILTERed DECIMAL SUM beside unfiltered AVG (both orders) must not share state.
    const q_filt = try std.fmt.allocPrint(a, "SELECT f.k, sum(f.d32) FILTER (WHERE f.x > 0) AS sp32, avg(f.d32) AS a32, " ++
        "avg(f.d64) AS a64, sum(f.d64) FILTER (WHERE f.x > 0) AS sp64 " ++
        "FROM '{s}' f JOIN '{s}' d ON f.k = d.k WHERE f.k != 3 GROUP BY f.k ORDER BY f.k", .{ p_f, p_d });
    const want_filt =
        \\{"k":1,"sp32":null,"a32":null,"a64":null,"sp64":null}
        \\{"k":2,"sp32":1.25,"a32":0.250000,"a64":25000000000.000000,"sp64":125000000000.00}
        \\{"k":4,"sp32":0.50,"a32":-0.250000,"a64":-3.000000,"sp64":3.00}
        \\
    ;
    _ = try expectText(want_filt, q_filt);

    // Group 3 (+9e37 + 9e37) must raise DecimalOverflow on every worker count.
    const q_ovf = try std.fmt.allocPrint(a, "SELECT f.k, sum(f.dw) AS sw FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY f.k ORDER BY f.k", .{ p_f, p_d });
    var why: ?Decline = null;
    for (fanouts) |fanout| {
        try testing.expectError(error.DecimalOverflow, planTextWith(q_ovf, 64 << 20, null, &why, fanout));
    }
}

test "rebuild query: order-sensitive grouped and scalar aggregates match across threads and reverse stripes" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 6 row groups x 200 rows = 1,200 rows across DOUBLE, FLOAT, INT64 (with ties), and string columns.
    const n = 1200;
    const ids = try a.alloc(i64, n);
    const ks = try a.alloc(i64, n);
    const ds = try a.alloc(f64, n);
    const fs = try a.alloc(f32, n);
    const ss = try a.alloc([]const u8, n);
    const labels = [_][]const u8{ "alpha", "beta", "gamma", "delta", "eps", "zeta", "eta" };
    for (0..n) |i| {
        ids[i] = @intCast(i % 350);
        ks[i] = @intCast(i % 8);
        ds[i] = if (i % 7 == 0)
            -0.0
        else if (i % 5 == 0)
            1e16
        else if (i % 5 == 1)
            -1e16
        else
            @as(f64, @floatFromInt(@as(i64, @intCast(i % 13)) - 6)) / 7.0;
        fs[i] = @floatCast(@as(f64, @floatFromInt(@as(i64, @intCast(i % 11)) - 5)) / 3.0);
        ss[i] = labels[i % labels.len];
    }
    const d_k = [_]i64{ 0, 1, 2, 3, 4, 5, 6, 7 };
    const d_grp = [_]i64{ 0, 1, 2, 3, 0, 1, 2, 3 };
    const p_f = try std.fmt.allocPrint(a, "{s}/ord_f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/ord_d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "id", .col = .{ .i64 = .{ .values = ids } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = ds } }, .parquet_type = .DOUBLE, .nullable = false },
        .{ .name = "f", .col = .{ .f32 = .{ .values = fs } }, .parquet_type = .FLOAT, .nullable = false },
        .{ .name = "s", .col = .{ .string = .{ .values = ss } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
    }, n, 200);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &d_k } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "grp", .col = .{ .i64 = .{ .values = &d_grp } }, .parquet_type = .INT64, .nullable = false },
    }, d_k.len, d_k.len);

    const opts = [_]query.Options{
        .{ .threads = 1 },
        .{ .threads = 2 },
        .{ .threads = 16 },
        .{ .threads = 4, .claim = .reverse },
    };
    const q_grp = try std.fmt.allocPrint(
        a,
        "SELECT d.grp, sum(f.d) AS sd, avg(f.d) AS ad, min(f.d) AS mnd, max(f.d) AS mxd, " ++
            "sum(f.f) AS sf, avg(f.f) AS af, min(f.f) AS mnf, max(f.f) AS mxf, " ++
            "stddev_samp(f.d) AS sds, stddev_pop(f.d) AS sdp, var_samp(f.d) AS vs, var_pop(f.d) AS vp, " ++
            "stddev_samp(f.id) AS sdi, string_agg(f.s, ',') AS sa, arg_max(f.s, f.id) AS amx, arg_min(f.s, f.id) AS amn, " ++
            "quantile_cont(f.d, 0.5) AS q50 " ++
            "FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY d.grp ORDER BY d.grp",
        .{ p_f, p_d },
    );
    const q_scalar = try std.fmt.allocPrint(
        a,
        "SELECT sum(f.d) AS sd, avg(f.d) AS ad, min(f.d) AS mnd, max(f.d) AS mxd, " ++
            "stddev_samp(f.d) AS sds, var_pop(f.d) AS vp, string_agg(f.s, ',') AS sa, " ++
            "arg_max(f.s, f.id) AS amx, arg_min(f.s, f.id) AS amn, quantile_cont(f.d, 0.5) AS q50 " ++
            "FROM '{s}' f JOIN '{s}' d ON f.k = d.k",
        .{ p_f, p_d },
    );
    // Triggers foldByCode (.range) across 6 ordered blocks, proving x.group_of resets on block switch.
    const q_range = try std.fmt.allocPrint(
        a,
        "SELECT f.id, stddev_samp(f.d) AS sds, sum(f.d) AS sd " ++
            "FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY f.id ORDER BY f.id",
        .{ p_f, p_d },
    );

    var why: ?Decline = null;
    for ([_][]const u8{ q_grp, q_scalar, q_range }, 0..) |sql, qi| {
        var ref_stats: Stats = .{};
        const ref = try planTextWith(sql, 64 << 20, &ref_stats, &why, opts[0]);
        defer testing.allocator.free(ref);
        if (qi == 2) try testing.expect(ref_stats.by_code > 0);
        for (opts[1..]) |opt| {
            var got_stats: Stats = .{};
            const got = try planTextWith(sql, 64 << 20, &got_stats, &why, opt);
            defer testing.allocator.free(got);
            try testing.expectEqualStrings(ref, got);
            if (qi == 2) try testing.expect(got_stats.by_code > 0);
        }
    }
}

test "rebuild query: order-sensitive block error reports earliest job without deadlock" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 8 row groups x 100 rows: RG 2 overflows v * 4 (IntegerOverflowMul); RG 5 overflows w + 4 (IntegerOverflowAdd).
    const n = 800;
    const ks = try a.alloc(i64, n);
    const ds = try a.alloc(f64, n);
    const vs = try a.alloc(i64, n);
    const ws = try a.alloc(i64, n);
    for (0..n) |i| {
        ks[i] = @intCast(i % 4);
        ds[i] = @as(f64, @floatFromInt(i % 17)) * 0.25;
        vs[i] = if (i == 210) std.math.maxInt(i64) / 2 else 1;
        ws[i] = if (i == 510) std.math.maxInt(i64) else 1;
    }
    const d_k = [_]i64{ 0, 1, 2, 3 };
    const p_f = try std.fmt.allocPrint(a, "{s}/err_f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/err_d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = ds } }, .parquet_type = .DOUBLE, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vs } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "w", .col = .{ .i64 = .{ .values = ws } }, .parquet_type = .INT64, .nullable = false },
    }, n, 100);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &d_k } }, .parquet_type = .INT64, .nullable = false },
    }, d_k.len, d_k.len);

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT f.k, sum(f.d) AS sd, sum(f.v * 4) AS mulv, sum(f.w + 4) AS addw FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY f.k",
        .{ p_f, p_d },
    );
    var why: ?Decline = null;
    for ([_]query.Options{
        .{ .threads = 1 },
        .{ .threads = 2 },
        .{ .threads = 4 },
        .{ .threads = 2, .claim = .reverse },
        .{ .threads = 4, .claim = .reverse },
    }) |opt| {
        try testing.expectError(error.IntegerOverflowMul, planTextWith(sql, 64 << 20, null, &why, opt));
    }
}

test "rebuild query: order-sensitive grouped join refuses cleanly at tight memory budget" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const n = 32_000;
    const ng = 4_000;
    const ks = try a.alloc(i64, n);
    const ds = try a.alloc(f64, n);
    const cs = try a.alloc(i64, n);
    for (0..n) |i| {
        ks[i] = @intCast(i % ng);
        ds[i] = @as(f64, @floatFromInt(i % 29)) / 13.0;
        cs[i] = @intCast((i / ng) % 6);
    }
    const dk = try a.alloc(i64, ng);
    for (0..ng) |i| dk[i] = @intCast(i);
    const p_f = try std.fmt.allocPrint(a, "{s}/mem_f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/mem_d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = ds } }, .parquet_type = .DOUBLE, .nullable = false },
        .{ .name = "c", .col = .{ .i64 = .{ .values = cs } }, .parquet_type = .INT64, .nullable = false },
    }, n, 4000);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = dk } }, .parquet_type = .INT64, .nullable = false },
    }, ng, ng);

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT f.k, sum(f.d) AS sd, stddev_samp(f.d) AS sds FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY f.k ORDER BY f.k",
        .{ p_f, p_d },
    );
    var why: ?Decline = null;
    for ([_]usize{ 1, 2, 8 }) |threads| {
        try testing.expectError(error.ExceededMemoryBudget, planTextWith(sql, 256 * 1024, null, &why, .{ .threads = threads }));
    }
    const ref = try planTextWith(sql, 64 << 20, null, &why, .{ .threads = 1 });
    defer testing.allocator.free(ref);
    // Tight budget that fits one worker's read window and block table settles to 1 worker up front without retry.
    var tight_stats: Stats = .{};
    const tight = try planTextWith(sql, 2 * 1024 * 1024, &tight_stats, &why, .{ .threads = 8 });
    defer testing.allocator.free(tight);
    try testing.expectEqual(@as(usize, 1), tight_stats.workers);
    try testing.expectEqualStrings(ref, tight);
    for ([_]usize{ 2, 8 }) |threads| {
        var full_stats: Stats = .{};
        const got = try planTextWith(sql, 64 << 20, &full_stats, &why, .{ .threads = threads });
        defer testing.allocator.free(got);
        if (threads == 8) try testing.expectEqual(@as(usize, 8), full_stats.workers);
        try testing.expectEqualStrings(ref, got);
    }

    // Spilled per-group count(DISTINCT) sets draw exact bytes when tight memory settled `n < want`.
    const sql_d = try std.fmt.allocPrint(
        a,
        "SELECT f.k, count(DISTINCT f.c) AS dc, stddev_samp(f.d) AS sds FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY f.k ORDER BY f.k",
        .{ p_f, p_d },
    );
    const ref_d = try planTextWith(sql_d, 64 << 20, null, &why, .{ .threads = 1 });
    defer testing.allocator.free(ref_d);
    // At 3 MiB with 8 requested threads, sizing admits multiple workers (2..7) near the concurrent distinct-set
    // peak; depending on worker scheduling order it either matches `ref_d` or refuses cleanly with ExceededMemoryBudget.
    var d_stats: Stats = .{};
    if (planTextWith(sql_d, 3 * 1024 * 1024, &d_stats, &why, .{ .threads = 8 })) |tight_d| {
        defer testing.allocator.free(tight_d);
        try testing.expect(d_stats.workers >= 2 and d_stats.workers < 8);
        try testing.expectEqualStrings(ref_d, tight_d);
    } else |err| {
        try testing.expectEqual(error.ExceededMemoryBudget, err);
    }
}

test "rebuild query: multi-worker ordered join answers whenever -j1 fits (draw order)" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 2 row groups x 64,000 rows with incompressible f64 values (~650-800 KiB/RG) and 30,000-key range
    // (parts_fixed ~5,525 KiB). At 5,900 KiB, `parts_fixed < limit < largest + parts_fixed` and `-j1` (~3 MiB) fits:
    // drawing worker 0's read window first guarantees -j8 settles to 1 worker and answers instead of refusing.
    const n = 128_000;
    const ks = try a.alloc(i64, n);
    const ds = try a.alloc(f64, n);
    var seed: u64 = 0x9e3779b97f4a7c15;
    for (0..n) |i| {
        ks[i] = @intCast(i % 30_000);
        seed +%= 0x9e3779b97f4a7c15;
        var z = seed;
        z = (z ^ (z >> 30)) *% 0xbf58476d1ce4e5b9;
        z = (z ^ (z >> 27)) *% 0x94d049bb133111eb;
        z = z ^ (z >> 31);
        ds[i] = @as(f64, @floatFromInt(z >> 11)) / @as(f64, 1 << 52) - 1.0;
    }
    const dk = [_]i64{ 0, 1, 2, 3 };
    const p_f = try std.fmt.allocPrint(a, "{s}/order_f.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/order_d.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = ks } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "d", .col = .{ .f64 = .{ .values = ds } }, .parquet_type = .DOUBLE, .nullable = false },
    }, n, 64_000);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = &dk } }, .parquet_type = .INT64, .nullable = false },
    }, dk.len, dk.len);

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT f.k, sum(f.d) AS sd, stddev_samp(f.d) AS sds FROM '{s}' f JOIN '{s}' d ON f.k = d.k WHERE f.k < 4 GROUP BY f.k ORDER BY f.k",
        .{ p_f, p_d },
    );
    var why: ?Decline = null;
    const ref1 = try planTextWith(sql, 5900 * 1024, null, &why, .{ .threads = 1 });
    defer testing.allocator.free(ref1);
    var st8: Stats = .{};
    const got8 = try planTextWith(sql, 5900 * 1024, &st8, &why, .{ .threads = 8 });
    defer testing.allocator.free(got8);
    try testing.expectEqual(@as(usize, 1), st8.workers);
    try testing.expectEqualStrings(ref1, got8);
}

test "rebuild query: footer rule streams filtered fact on order-showing joins" {
    // store_sales has 5,000 footer rows > date_dim's 1,098, while ss_quantity > 99 keeps only 50 rows.
    // Under ledger v2022, store_sales is streamed with zero count passes; expectations come verbatim from the
    // frozen CLI (db97b030) and distinguish store_sales order from date_dim order.
    const sql_stragg =
        "SELECT dd.d_qoy, count(*) AS n, string_agg(it.i_category, ',') AS cats " ++
        "FROM 'store_sales.parquet' ss " ++
        "JOIN 'date_dim.parquet' dd ON ss.ss_sold_date_sk = dd.d_date_sk " ++
        "JOIN 'item.parquet' it ON ss.ss_item_sk = it.i_item_sk " ++
        "WHERE ss.ss_quantity > 99 GROUP BY dd.d_qoy ORDER BY dd.d_qoy";
    const want_stragg =
        \\{"d_qoy":1,"n":12,"cats":"cat-0,cat-0,cat-2,cat-0,cat-0,cat-2,cat-0,cat-0,cat-2,cat-0,cat-0,cat-2"}
        \\{"d_qoy":2,"n":12,"cats":"cat-2,cat-2,cat-0,cat-2,cat-2,cat-0,cat-2,cat-2,cat-0,cat-2,cat-2,cat-0"}
        \\{"d_qoy":3,"n":9,"cats":"cat-0,cat-2,cat-0,cat-2,cat-0,cat-2,cat-0,cat-2,cat-0"}
        \\{"d_qoy":4,"n":12,"cats":"cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2,cat-2"}
        \\
    ;
    const sql_unord =
        "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' ss " ++
        "JOIN 'date_dim.parquet' dd ON ss.ss_sold_date_sk = dd.d_date_sk " ++
        "WHERE ss.ss_quantity > 99 GROUP BY dd.d_moy";
    const want_unord =
        \\{"d_moy":7,"n":5}
        \\{"d_moy":4,"n":4}
        \\{"d_moy":1,"n":4}
        \\{"d_moy":10,"n":8}
        \\{"d_moy":6,"n":4}
        \\{"d_moy":3,"n":4}
        \\{"d_moy":12,"n":4}
        \\{"d_moy":8,"n":4}
        \\{"d_moy":5,"n":4}
        \\{"d_moy":2,"n":4}
        \\
    ;
    for (fanouts) |fanout| {
        var why: ?Decline = null;
        var st1: Stats = .{};
        const t1 = try planTextWith(sql_stragg, 64 << 20, &st1, &why, fanout);
        defer testing.allocator.free(t1);
        try testing.expectEqualStrings(want_stragg, t1);
        var st2: Stats = .{};
        const t2 = try planTextWith(sql_unord, 64 << 20, &st2, &why, fanout);
        defer testing.allocator.free(t2);
        try testing.expectEqualStrings(want_unord, t2);
    }
}

test "rebuild query: string keys rebuild by_code per row group with conflicting dictionaries" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 2 row groups x 128 rows: RG 0 puts alpha,beta,gamma at codes 0,1,2; RG 1 puts gamma,alpha,delta at codes 0,1,2.
    const n = 256;
    const keys = try a.alloc([]const u8, n);
    const vals = try a.alloc(i64, n);
    const rg0_dict = [_][]const u8{ "alpha", "beta", "gamma" };
    const rg1_dict = [_][]const u8{ "gamma", "alpha", "delta" };
    for (0..n) |i| {
        const d = if (i < 128) &rg0_dict else &rg1_dict;
        keys[i] = d[i % 3];
        vals[i] = @intCast(i + 1);
    }
    const p_f = try std.fmt.allocPrint(a, "{s}/f_conf.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/d_conf.parquet", .{tmp.path});
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .string = .{ .values = keys } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
        .{ .name = "v", .col = .{ .i64 = .{ .values = vals } }, .parquet_type = .INT64, .nullable = false },
    }, n, 128);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .string = .{ .values = &.{ "alpha", "beta", "gamma" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
        .{ .name = "team", .col = .{ .string = .{ .values = &.{ "T1", "T2", "T3" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
    }, 3, 3);

    // Exact totals computed from row indices:
    //   RG0 (0..127, v=1..128): i%3==0 -> 43 rows (alpha), i%3==1 -> 43 rows (beta), i%3==2 -> 42 rows (gamma)
    //   RG1 (128..255, v=129..256): i%3==0 -> 42 rows (gamma), i%3==1 -> 43 rows (alpha), i%3==2 -> 43 rows (delta)
    var want_n = [_]usize{ 0, 0, 0, 0 };
    var want_s = [_]i64{ 0, 0, 0, 0 };
    for (keys, vals) |k, v| {
        const idx: usize = if (std.mem.eql(u8, k, "alpha")) 0 else if (std.mem.eql(u8, k, "beta")) 1 else if (std.mem.eql(u8, k, "gamma")) 2 else 3;
        want_n[idx] += 1;
        want_s[idx] += v;
    }
    const want_inner = try std.fmt.allocPrint(
        a,
        "{{\"team\":\"T1\",\"n\":{d},\"s\":{d}}}\n{{\"team\":\"T2\",\"n\":{d},\"s\":{d}}}\n{{\"team\":\"T3\",\"n\":{d},\"s\":{d}}}\n",
        .{ want_n[0], want_s[0], want_n[1], want_s[1], want_n[2], want_s[2] },
    );
    const want_left = try std.fmt.allocPrint(
        a,
        "{{\"team\":null,\"n\":{d},\"s\":{d}}}\n{s}",
        .{ want_n[3], want_s[3], want_inner },
    );
    const sql_inner = try std.fmt.allocPrint(
        a,
        "SELECT d.team, count(*) AS n, sum(f.v) AS s FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY d.team ORDER BY d.team",
        .{ p_f, p_d },
    );
    const sql_left = try std.fmt.allocPrint(
        a,
        "SELECT d.team, count(*) AS n, sum(f.v) AS s FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY d.team ORDER BY d.team NULLS FIRST",
        .{ p_f, p_d },
    );
    for ([_]usize{ 1, 4 }) |threads| {
        var why: ?Decline = null;
        var st_i: Stats = .{};
        const got_i = try planTextWith(sql_inner, 64 << 20, &st_i, &why, .{ .threads = threads });
        defer testing.allocator.free(got_i);
        try testing.expectEqualStrings(want_inner, got_i);
        try testing.expectEqual(@as(usize, 2), st_i.keys_coded);
        try testing.expect(st_i.windows >= 2);
        var st_l: Stats = .{};
        const got_l = try planTextWith(sql_left, 64 << 20, &st_l, &why, .{ .threads = threads });
        defer testing.allocator.free(got_l);
        try testing.expectEqualStrings(want_left, got_l);
        try testing.expectEqual(@as(usize, 2), st_l.keys_coded);
        try testing.expect(st_l.windows >= 2);
    }
    // Tight memory refusal of optional by_code cache gives identical bytes.
    var why: ?Decline = null;
    const got_tight = try planTextWith(sql_left, 512 * 1024, null, &why, .{ .threads = 1 });
    defer testing.allocator.free(got_tight);
    try testing.expectEqualStrings(want_left, got_tight);
}

test "rebuild query: string key switching from RLE_DICTIONARY to PLAIN within one row group" {
    const schema = @import("../../core/schema.zig");
    const thrift = @import("../../core/thrift.zig");
    const hybrid_rle = @import("../../core/parquet/encoding/hybrid_rle.zig");
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Helper: append length-prefixed Parquet PLAIN byte arrays.
    const appendPlainStr = struct {
        fn push(al: std.mem.Allocator, buf: *std.ArrayList(u8), items: []const []const u8) !void {
            for (items) |s| {
                var len_b: [4]u8 = undefined;
                std.mem.writeInt(u32, &len_b, @intCast(s.len), .little);
                try buf.appendSlice(al, &len_b);
                try buf.appendSlice(al, s);
            }
        }
    }.push;

    var file_bytes: std.ArrayList(u8) = .empty;
    try file_bytes.appendSlice(a, "PAR1");

    // Column `k`: DICTIONARY_PAGE ["alpha", "beta"], DataPage 1 RLE_DICTIONARY (8 rows), DataPage 2 PLAIN (8 rows).
    var dict_body: std.ArrayList(u8) = .empty;
    try appendPlainStr(a, &dict_body, &.{ "alpha", "beta" });
    var rle_body: std.ArrayList(u8) = .empty;
    try rle_body.append(a, 1);
    try rle_body.appendSlice(a, try hybrid_rle.encode(a, &.{ 0, 1, 0, 1, 0, 1, 0, 1 }, 1));
    var plain_body: std.ArrayList(u8) = .empty;
    try appendPlainStr(a, &plain_body, &.{ "gamma", "delta", "alpha", "beta", "gamma", "alpha", "delta", "beta" });

    const k_dict_off: i64 = @intCast(file_bytes.items.len);
    var k_data_off: i64 = 0;
    const bodies = [_][]const u8{ dict_body.items, rle_body.items, plain_body.items };
    for (bodies, 0..) |body, i| {
        if (i == 1) k_data_off = @intCast(file_bytes.items.len);
        var hw = thrift.Writer.init(a);
        const hdr: schema.PageHeader = .{
            .type = if (i == 0) .DICTIONARY_PAGE else .DATA_PAGE,
            .uncompressed_page_size = @intCast(body.len),
            .compressed_page_size = @intCast(body.len),
            .crc = null,
            .data_page_header_v2 = null,
            .data_page_header = if (i == 0) null else .{
                .num_values = 8,
                .encoding = if (i == 1) .RLE_DICTIONARY else .PLAIN,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
            .dictionary_page_header = if (i == 0) .{ .num_values = 2, .encoding = .PLAIN, .is_sorted = null } else null,
        };
        try hdr.write(&hw);
        try file_bytes.appendSlice(a, hw.bytes());
        try file_bytes.appendSlice(a, body);
    }
    const k_size: i64 = @intCast(file_bytes.items.len - @as(usize, @intCast(k_dict_off)));

    // Column `v`: single PLAIN INT64 page with values 1..16.
    var v_body: std.ArrayList(u8) = .empty;
    for (1..17) |x| {
        var b: [8]u8 = undefined;
        std.mem.writeInt(i64, &b, @intCast(x), .little);
        try v_body.appendSlice(a, &b);
    }
    const v_off: i64 = @intCast(file_bytes.items.len);
    var vhw = thrift.Writer.init(a);
    const vhdr: schema.PageHeader = .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(v_body.items.len),
        .compressed_page_size = @intCast(v_body.items.len),
        .crc = null,
        .data_page_header_v2 = null,
        .data_page_header = .{
            .num_values = 16,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
    };
    try vhdr.write(&vhw);
    try file_bytes.appendSlice(a, vhw.bytes());
    try file_bytes.appendSlice(a, v_body.items);
    const v_size: i64 = @intCast(file_bytes.items.len - @as(usize, @intCast(v_off)));

    var schema_list: std.ArrayList(schema.SchemaElement) = .empty;
    try schema_list.append(a, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "root",
        .num_children = 2,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try schema_list.append(a, .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "k",
        .num_children = null,
        .converted_type = .UTF8,
        .logical_type = .{ .STRING = .{} },
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    try schema_list.append(a, .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });

    var k_enc: std.ArrayList(schema.Encoding) = .empty;
    try k_enc.appendSlice(a, &.{ .RLE_DICTIONARY, .PLAIN });
    var k_path: std.ArrayList([]const u8) = .empty;
    try k_path.append(a, "k");
    var v_enc: std.ArrayList(schema.Encoding) = .empty;
    try v_enc.append(a, .PLAIN);
    var v_path: std.ArrayList([]const u8) = .empty;
    try v_path.append(a, "v");

    var rg_cols: std.ArrayList(schema.ColumnChunk) = .empty;
    try rg_cols.append(a, .{
        .file_path = null,
        .file_offset = k_dict_off,
        .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = k_enc,
            .path_in_schema = k_path,
            .codec = .UNCOMPRESSED,
            .num_values = 16,
            .total_uncompressed_size = k_size,
            .total_compressed_size = k_size,
            .data_page_offset = k_data_off,
            .index_page_offset = null,
            .dictionary_page_offset = k_dict_off,
            .statistics = null,
        },
    });
    try rg_cols.append(a, .{
        .file_path = null,
        .file_offset = v_off,
        .meta_data = .{
            .type = .INT64,
            .encodings = v_enc,
            .path_in_schema = v_path,
            .codec = .UNCOMPRESSED,
            .num_values = 16,
            .total_uncompressed_size = v_size,
            .total_compressed_size = v_size,
            .data_page_offset = v_off,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = null,
        },
    });
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    try rgs.append(a, .{ .columns = rg_cols, .total_byte_size = k_size + v_size, .num_rows = 16 });
    const meta: schema.FileMetaData = .{
        .version = 1,
        .schema = schema_list,
        .num_rows = 16,
        .row_groups = rgs,
        .created_by = "zpq test",
    };
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try file_bytes.appendSlice(a, fw.bytes());
    var footer_len: [4]u8 = undefined;
    std.mem.writeInt(u32, &footer_len, @intCast(fw.bytes().len), .little);
    try file_bytes.appendSlice(a, &footer_len);
    try file_bytes.appendSlice(a, "PAR1");

    const p_f = try std.fmt.allocPrint(a, "{s}/mixed_enc.parquet", .{tmp.path});
    const p_d = try std.fmt.allocPrint(a, "{s}/d_mixed.parquet", .{tmp.path});
    const fd = try local_fs.createFile(p_f);
    defer local_fs.close(fd);
    try local_fs.writeAll(fd, file_bytes.items);
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .string = .{ .values = &.{ "alpha", "beta", "gamma" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
        .{ .name = "team", .col = .{ .string = .{ .values = &.{ "T1", "T2", "T3" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
    }, 3, 3);

    const want_inner =
        \\{"team":"T1","n":6,"s":41}
        \\{"team":"T2","n":6,"s":48}
        \\{"team":"T3","n":2,"s":22}
        \\
    ;
    const want_left =
        \\{"team":null,"n":2,"s":25}
        \\{"team":"T1","n":6,"s":41}
        \\{"team":"T2","n":6,"s":48}
        \\{"team":"T3","n":2,"s":22}
        \\
    ;
    const sql_inner = try std.fmt.allocPrint(
        a,
        "SELECT d.team, count(*) AS n, sum(f.v) AS s FROM '{s}' f JOIN '{s}' d ON f.k = d.k GROUP BY d.team ORDER BY d.team",
        .{ p_f, p_d },
    );
    const sql_left = try std.fmt.allocPrint(
        a,
        "SELECT d.team, count(*) AS n, sum(f.v) AS s FROM '{s}' f LEFT JOIN '{s}' d ON f.k = d.k GROUP BY d.team ORDER BY d.team NULLS FIRST",
        .{ p_f, p_d },
    );
    for ([_]usize{ 1, 4 }) |threads| {
        var why: ?Decline = null;
        var st_i: Stats = .{};
        const got_i = try planTextWith(sql_inner, 64 << 20, &st_i, &why, .{ .threads = threads });
        defer testing.allocator.free(got_i);
        try testing.expectEqualStrings(want_inner, got_i);
        try testing.expect(st_i.windows >= 1);
        var st_l: Stats = .{};
        const got_l = try planTextWith(sql_left, 64 << 20, &st_l, &why, .{ .threads = threads });
        defer testing.allocator.free(got_l);
        try testing.expectEqualStrings(want_left, got_l);
        try testing.expect(st_l.windows >= 1);
    }
}

test "rebuild query: duplicate string build key falls back to hash table and matches CLI" {
    // `kd.parquet` has 600 rows over 100 distinct `s` values; expectations are verbatim from frozen CLI (db97b030).
    const inner = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s GROUP BY d.g");
    try testing.expectEqual(@as(u64, 0), inner.windows);
    const left = try expectText(
        \\{"g":"g2","n":2018,"v":998103}
        \\{"g":"g4","n":2028,"v":1007486}
        \\{"g":"g1","n":2022,"v":1011191}
        \\{"g":"g3","n":2025,"v":1021935}
        \\{"g":"g0","n":2014,"v":1000820}
        \\{"g":null,"n":1515,"v":758198}
        \\
    , "SELECT d.g, count(*) AS n, sum(f.v) AS v FROM 'kf.parquet' f LEFT JOIN 'kd.parquet' d ON f.s = d.s GROUP BY d.g");
    try testing.expectEqual(@as(u64, 0), left.windows);
    const sa = try expectText(
        \\{"k":1,"n":54,"gs":"g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1,g1"}
        \\{"k":2,"n":54,"gs":"g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2,g2"}
        \\{"k":3,"n":34,"gs":"g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3,g3"}
        \\{"k":0,"n":51,"gs":"g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0,g0"}
        \\
    , "SELECT f.k, count(*) AS n, string_agg(d.g, ',') AS gs FROM 'kf.parquet' f JOIN 'kd.parquet' d ON f.s = d.s WHERE f.k < 4 GROUP BY f.k");
    try testing.expectEqual(@as(u64, 0), sa.windows);
}

test "rebuild query: stage with more rows than joined table streams the stage (stage-rows-ignored)" {
    const expr_agg = @import("../../core/expr/agg.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // `d` is first in FROM with 4 rows in reverse order [k3,k2,k1,k0]; CTE `c` has 12 rows in order [k0,k1,k2,k3,...].
    // Streaming `c` (footerRows = 12 > 4) emits groups in order k0, k1, k2, k3; returning 0 for staged footerRows
    // would stream `d` instead and emit k3, k2, k1, k0.
    const p_d = try std.fmt.allocPrint(a, "{s}/sr_d.parquet", .{tmp.path});
    const p_f = try std.fmt.allocPrint(a, "{s}/sr_f.parquet", .{tmp.path});
    try writeTestParquet(a, p_d, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .string = .{ .values = &.{ "k3", "k2", "k1", "k0" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
    }, 4, 4);
    try writeTestParquet(a, p_f, &[_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .string = .{ .values = &.{ "k0", "k1", "k2", "k3", "k0", "k1", "k2", "k3", "k0", "k1", "k2", "k3" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
        .{ .name = "tag", .col = .{ .string = .{ .values = &.{ "t0", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11" } } }, .parquet_type = .BYTE_ARRAY, .nullable = false },
    }, 12, 12);

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT d.k, count(*) AS n, string_agg(c.tag, ',') AS tags FROM '{s}' d JOIN (SELECT k, tag FROM '{s}') c ON d.k = c.k GROUP BY d.k",
        .{ p_d, p_f },
    );
    const want =
        \\{"k":"k0","n":3,"tags":"t0,t4,t8"}
        \\{"k":"k1","n":3,"tags":"t1,t5,t9"}
        \\{"k":"k2","n":3,"tags":"t2,t6,t10"}
        \\{"k":"k3","n":3,"tags":"t3,t7,t11"}
        \\
    ;
    for ([_]usize{ 1, 4 }) |threads| {
        var why: ?Decline = null;
        var st: Stats = .{};
        const got = try planTextWith(sql, 64 << 20, &st, &why, .{ .threads = threads });
        defer testing.allocator.free(got);
        try testing.expectEqualStrings(want, got);
        try testing.expect(st.windows >= 1);
    }
}
