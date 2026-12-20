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
    try expectDeclined(.cte, "with s as (select * from 'probe' where idx < 2) " ++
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
    // s keeps probe rows 0, 1 and 7 (keys 7, NULL, 12 after + 3), so 'build' is streamed and its row order is the
    // groups'. The computed key is then the build's. The dropped rows of s would have matched or overflowed.
    const stats = try expectText(
        \\{"bucket":30,"total":3,"n":1}
        \\{"bucket":null,"total":19,"n":1}
        \\{"bucket":20,"total":3,"n":1}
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
    const names = .{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store", "promo", "tag" };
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
    // Whatever the outcome: everything drawn is given back, the limit held, and no descriptor stays open.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit) catch @panic("ledger overdrawn");
    defer testing.expectEqual(fds, openFdCount() catch 0) catch @panic("descriptor kept");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var res = try query.runPlanWith(testing.allocator, &ledger, try sevenSql(arena.allocator(), sql), why, options);
    defer res.deinit();
    if (stats) |s| s.* = res.stats;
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
        // Only `counted` shows its first-seen order with every fact arm filtered: the footers cannot say the fact is
        // the larger table, so one pass counts it. Everywhere else the order is the query's, or the footers settle it.
        const counted: usize = @intFromBool(std.mem.eql(u8, shape.name, "counted"));
        try testing.expectEqual(counted, stats.count_passes);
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
    // Counted through its filter (one pass over the filter's column), this fact keeps 50 rows and `date_dim` holds
    // 1,098: `date_dim` is streamed and the groups come in its row order, as docs/output-format.md:104 promises
    // ("the largest filtered table overall (ties broken by earlier FROM position) ... as the probe").
    // The frozen CLI printed d_moy 7, 4, 1, 10, 6, 3, 12, 8, 5, 2 (the same counts): frozen CLI lookup route streams
    // the written first table, against docs/output-format.md:104.
    const filtered = "WITH s AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' WHERE ss_quantity > 99) " ++
        "SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy";
    const stats = try expectText(
        \\{"d_moy":4,"n":4}
        \\{"d_moy":7,"n":5}
        \\{"d_moy":10,"n":8}
        \\{"d_moy":2,"n":4}
        \\{"d_moy":5,"n":4}
        \\{"d_moy":8,"n":4}
        \\{"d_moy":12,"n":4}
        \\{"d_moy":3,"n":4}
        \\{"d_moy":6,"n":4}
        \\{"d_moy":1,"n":4}
        \\
    , filtered);
    try testing.expectEqual(@as(usize, 1), stats.count_passes);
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
        // `planText` holds every run to peak <= limit: the answer's rows are drawn after the scan's memory is given back.
        const step: usize = if (threads == 1) 3_989 else 4 * 3_989;
        while (limit < 401 * step) : (limit += step) {
            const text = planTextWith(many_groups, limit, null, &why, .{ .threads = threads }) catch |err| {
                errdefer std.debug.print("threads {d} limit {d}: {s}, {any}\n", .{ threads, limit, @errorName(err), why });
                try testing.expectEqual(error.ExceededMemoryBudget, err);
                continue;
            };
            defer testing.allocator.free(text);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(text, &digest, .{});
            try testing.expectEqualStrings(want, &std.fmt.bytesToHex(digest, .lower));
            answered += 1;
        }
        errdefer std.debug.print("threads {d} answered {d}\n", .{ threads, answered });
        try testing.expect(answered > 2 and answered < 400);
    }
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

test "rebuild query: held kinds and a table of several files are declined by name" {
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
    // A `*` lists files, as shipping reads a table (`frontend.expandGlob`); a relation here is one file. Frozen CLI
    // over the one file this pattern names: {"n":208}
    try expectDeclined(.from, "select count(*) as n from 'src/engine/rebuild/testdata/bi*.parquet' a" ++
        " join 'src/engine/rebuild/testdata/build.parquet' b on a.k = b.k");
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
    // The pass that only counts (`ss_quantity` is 1 to 100), then the same arm as the build of the swapped join: its
    // three row groups are passed over twice. The counterpart that keeps 50 rows is the test above.
    stats = try expectText("", "WITH s AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' " ++
        "WHERE ss_quantity > 100) SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd " ++
        "ON s.d = dd.d_date_sk GROUP BY dd.d_moy");
    try testing.expectEqual(@as(usize, 1), stats.count_passes);
    try testing.expectEqual(@as(usize, 6), stats.row_groups_pruned);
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

    // A filtered arm settles the streamed table by count: 50 kept rows against 1,098 make `date_dim` the stream, and
    // its build (the 50) is probed first because it is the smaller of the two tables that join it.
    _ = try expectText(
        \\{"s_store_id":"store-D","n":4}
        \\{"s_store_id":"store-G","n":5}
        \\{"s_store_id":"store-B","n":4}
        \\{"s_store_id":null,"n":4}
        \\{"s_store_id":"store-C","n":4}
        \\{"s_store_id":"store-F","n":4}
        \\{"s_store_id":"store-A","n":4}
        \\
    , "WITH f AS (SELECT ss_sold_date_sk AS d, ss_net_paid AS v FROM 'store_sales.parquet' WHERE " ++
        "ss_quantity > 99) SELECT st.s_store_id, count(*) AS n FROM f JOIN 'date_dim.parquet' dd ON f.d = " ++
        "dd.d_date_sk JOIN 'store.parquet' st ON dd.d_moy = st.s_store_sk GROUP BY st.s_store_id");
}
