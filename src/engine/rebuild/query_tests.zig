//! Tests of the private SQL entries in query.zig, through `run`, `runWith` and `runPlan` alone.

const std = @import("std");
const linux = @import("builtin").os.tag == .linux;
const query = @import("query.zig");
const local_fs = @import("../../local_fs.zig");
const core_memory = @import("../../core/memory.zig");
const run = query.run;
const runWith = query.runWith;
const Decline = query.Decline;
const Side = query.Side;
const Stats = query.Stats;
const testing = std.testing;

/// Fixture paths in the repository root (the core test runner's working directory).
fn fixtureSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var resolved = sql;
    inline for (.{ "probe", "probe_swapped", "build", "big", "build_two_groups" }) |name| {
        const path = "'src/engine/rebuild/testdata/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ "'", path);
    }
    return resolved;
}

const Ran = struct { text: []u8, stats: Stats };

fn runText(sql: []const u8, limit: usize, selective: bool, why: *?Decline) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    // Whatever the outcome, the query gives back everything it drew.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit) catch @panic("ledger overdrawn");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const resolved = try fixtureSql(arena.allocator(), sql);
    var answer = try runWith(testing.allocator, &ledger, resolved, why, .{ .selective = selective });
    defer answer.deinit();
    return .{ .text = try answer.json(testing.allocator), .stats = answer.stats };
}

fn expectAnswer(want: []const u8, probe: Side, sql: []const u8) !Stats {
    var why: ?Decline = null;
    const plain = try runText(sql, 64 << 20, false, &why);
    defer testing.allocator.free(plain.text);
    try testing.expectEqualStrings(want, plain.text);
    try testing.expectEqual(probe, plain.stats.probe);
    // The filter is off unless asked for: every kept row reaches the hash probe.
    try testing.expectEqual(plain.stats.kept, plain.stats.probed);
    const filtered = try runText(sql, 64 << 20, true, &why);
    defer testing.allocator.free(filtered.text);
    try testing.expectEqualStrings(want, filtered.text);
    try testing.expectEqual(plain.stats.pairs, filtered.stats.pairs);
    try testing.expectEqual(plain.stats.kept, filtered.stats.kept);
    try testing.expect(filtered.stats.probed <= filtered.stats.kept);
    return filtered.stats;
}

fn expectDeclined(want: Decline, sql: []const u8) !void {
    var why: ?Decline = null;
    try testing.expectError(error.RebuildDeclined, runText(sql, 64 << 20, false, &why));
    try testing.expectEqual(@as(?Decline, want), why);
}

const union_arms = "with s as (select * from 'probe' where idx < 2 union all select * from 'probe' where idx > 2) ";

test "rebuild query: union arms in order, a computed key, duplicate builds and a NULL group, through KeyProbe" {
    const stats = try expectAnswer(
        "[[30, 27, 3], [20, 14, 2], [null, 19, 2]]",
        .left,
        union_arms ++ "select b.bucket, sum(s.amount), count(*) from s join 'build' b on s.k + 3 = b.k " ++
            "group by b.bucket",
    );
    try testing.expectEqual([2]u64{ 7, 5 }, stats.rows);
    // Seven rows pass the arms' WHERE; the NULL key and the key with no build row never reach the hash probe.
    try testing.expectEqual(@as(u64, 7), stats.kept);
    try testing.expectEqual(@as(u64, 5), stats.probed);
    try testing.expectEqual(@as(u64, 7), stats.pairs);
}

test "rebuild query: the larger filtered side probes wherever FROM puts it, and the select list keeps its order" {
    _ = try expectAnswer(
        "[[4, 4, 4], [2, 9, 2], [1, -3, 4]]",
        .right,
        union_arms ++ "select count(*), s.k, sum(b.idx) from 'build' b join s on s.k + 3 = b.k group by s.k",
    );
}

test "rebuild query: row groups stream in order and a SUM past 64 bits is exact" {
    const stats = try expectAnswer(
        "[[30, 239807672958224299734, 52], [20, 239807672958224299734, 52], [null, 239807672958224299994, 52]]",
        .left,
        "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b on s.k = b.k - 5 group by b.bucket",
    );
    try testing.expectEqual(@as(u64, 5000), stats.kept);
    try testing.expectEqual(@as(u64, 104), stats.probed);
    const none = "select b.bucket, count(*) from 'big' s join 'build' b on s.k = b.k + 500 group by b.bucket";
    _ = try expectAnswer("[]", .left, none);
}

test "rebuild query: a key that overflows in a kept row is the query's error, and a dropped row's is not" {
    var why: ?Decline = null;
    const sql = "select b.bucket, count(*) from 'probe' s join 'build' b on s.k + 3 = b.k group by b.bucket";
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, false, &why));
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, true, &why));
    try testing.expectEqual(@as(?Decline, null), why);
}

fn openFdCount() !usize {
    if (comptime !linux) return 0;
    var dir = try std.Io.Dir.openDirAbsolute(testing.io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(testing.io);
    var iter = dir.iterate();
    var n: usize = 0;
    while (try iter.next(testing.io) != null) n += 1;
    return n;
}

test "rebuild query: the ledger holds the files and refuses cleanly" {
    var why: ?Decline = null;
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b " ++
        "on s.k = b.k - 5 group by b.bucket";
    const fds = try openFdCount();
    // Required metadata, bounded input and decoded state are charged.
    try testing.expectError(error.ExceededMemoryBudget, runText(sql, 40_000, false, &why));
    // Every limit from nothing to enough: a refusal or the answer, never a decline, and nothing left drawn.
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 400_000) : (limit += 997) {
        if (runText(sql, limit, limit % 2 == 0, &why)) |ran| {
            defer testing.allocator.free(ran.text);
            try testing.expect(std.mem.startsWith(u8, ran.text, "[[30, 239807672958224299734, 52], "));
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 40 and refused < 400);
    try testing.expectEqual(fds, try openFdCount());
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try run(testing.allocator, &ledger, try fixtureSql(arena.allocator(), sql), &why);
    defer answer.deinit();
    try testing.expect(ledger.peak.load(.monotonic) > @embedFile("testdata/big.parquet").len);
}

test "rebuild query: what would be answered incorrectly or not at all is declined by name" {
    const tail = " group by b.bucket";
    const from = "from 'probe' s join 'build' b on ";
    try expectDeclined(.arm_layout, "with s as (select * from 'probe' where idx < 2 " ++
        "union all select * from 'probe_swapped') " ++
        "select b.bucket, count(*) from s join 'build' b on s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(b.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(s.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.unknown_column, "select b.bucket, sum(s.nope) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.column_type, "select b.name, count(*) " ++ from ++ "s.k = b.k group by b.name");
    try expectDeclined(.key_type, "select b.bucket, count(*) " ++ from ++ "s.k + 3000000000 = b.k" ++ tail);
}

test "rebuild query: `run` reads the files the SQL names" {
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
    const sql = try std.fmt.allocPrint(a, "with s as (select * from '{0s}/probe.parquet' where idx < 2 " ++
        "union all select * from '{0s}/alias.parquet' where idx > 2) " ++
        "select b.bucket, sum(s.amount), count(*) from s join '{0s}/build.parquet' b " ++
        "on s.k + 3 = b.k group by b.bucket", .{tmp.path});
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var why: ?Decline = null;
    var answer = try run(testing.allocator, &ledger, sql, &why);
    defer answer.deinit();
    const text = try answer.json(a);
    try testing.expectEqualStrings("[[30, 27, 3], [20, 14, 2], [null, 19, 2]]", text);
    try testing.expectEqual(answer.stats.kept, answer.stats.probed);
    try testing.expectEqual(@as(usize, 2), answer.stats.file_opens);
    try testing.expectEqual(@as(usize, 2), answer.stats.footer_reads);
    try testing.expect(ledger.used.load(.monotonic) > 0);
    var prefix: [12]u8 = undefined;
    var failed = std.Io.Writer.fixed(&prefix);
    try testing.expectError(error.WriteFailed, answer.writeJson(&failed));
    try testing.expect(std.mem.startsWith(u8, text, failed.buffered()));
    try testing.expect(failed.buffered().len > 0);
}

const self_join = "select b.bucket, sum(s.idx), count(*) from 'build' s join 'build' b on s.k=b.k group by b.bucket";

test "rebuild query: two sides of one file share one snapshot" {
    const stats = try expectAnswer("[[30, 6, 3], [20, 2, 2], [null, 1, 1]]", .left, self_join);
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
    const refused = runText(self_join, 64 << 20, false, &why);
    try std.posix.setrlimit(.NOFILE, old);
    try testing.expectError(error.FileDescriptorsShort, refused);
    try testing.expectEqual(@as(?Decline, null), why);
    try testing.expectEqual(fds, try openFdCount());
    // The file never changed: with descriptors to spare the same SQL answers.
    const ran = try runText(self_join, 64 << 20, false, &why);
    defer testing.allocator.free(ran.text);
    try testing.expectEqualStrings("[[30, 6, 3], [20, 2, 2], [null, 1, 1]]", ran.text);
}

test "rebuild query: a group key the answer cannot read is an error from both publishers" {
    var why: ?Decline = null;
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try run(testing.allocator, &ledger, try fixtureSql(arena.allocator(), self_join), &why);
    defer answer.deinit();
    // Cut every key to its presence byte: the first group claims a value that is not there.
    const stride = answer.groups.fixed_stride;
    answer.groups.fixed_stride = 1;
    defer answer.groups.fixed_stride = stride;
    var buf: [64]u8 = undefined;
    var out = std.Io.Writer.fixed(&buf);
    try testing.expectError(error.BadGroupKey, answer.writeJson(&out));
    try testing.expectEqualStrings("[", out.buffered());
    try testing.expectError(error.BadGroupKey, answer.json(testing.allocator));
}

test "rebuild query: a filtered union is the build, compacted in arm order, when the other side is larger" {
    // s keeps probe rows 0, 1 and 7 (keys 7, NULL, 12 after + 3), fewer than build's five, so 'build' probes and
    // its row order is the groups' first-seen order. The dropped rows of s would have matched or overflowed.
    const stats = try expectAnswer(
        "[[30, 3, 1], [null, 19, 1], [20, 3, 1]]",
        .right,
        "with s as (select * from 'probe' where idx < 2 union all select * from 'probe' where idx > 6) " ++
            "select b.bucket, sum(s.amount), count(*) from s join 'build' b on s.k + 3 = b.k group by b.bucket",
    );
    try testing.expectEqual([2]u64{ 3, 5 }, stats.rows);
    try testing.expectEqual(@as(u64, 3), stats.pairs);
}

test "rebuild query: a build of several row groups keeps its row order across them" {
    const want = "[[0, 140527296353519440331200, 30472], [1, 140527296353519440330472, 30472], " ++
        "[2, 140527296353519440329744, 30472], [3, 140527296353519440329016, 30472], " ++
        "[4, 140527296353519440328288, 30472], [5, 140287488680561216027930, 30420], " ++
        "[6, 140287488680561216029750, 30420]]";
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build_two_groups' b on s.k = b.k " ++
        "group by b.bucket";
    const stats = try expectAnswer(want, .left, sql);
    try testing.expectEqual([2]u64{ 5000, 4100 }, stats.rows);
    // Every limit: a refusal or the same answer, with nothing left drawn and the ledger never overdrawn.
    var why: ?Decline = null;
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 1_200_000) : (limit += 29_989) {
        if (runText(sql, limit, limit % 2 == 0, &why)) |ran| {
            defer testing.allocator.free(ran.text);
            try testing.expectEqualStrings(want, ran.text);
        } else |err| {
            try testing.expect(err == error.ExceededMemoryBudget or err == error.JoinBuildExceedsBudget);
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
    const names = .{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store", "promo", "tag" };
    inline for (names) |name| {
        const path = "'src/engine/rebuild/testdata/seven/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ ".parquet'", path);
    }
    return resolved;
}

fn planText(sql: []const u8, limit: usize, stats: ?*Stats, why: *?Decline) ![]u8 {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    const fds = try openFdCount();
    // Whatever the outcome: everything drawn is given back, the limit held, and no descriptor stays open.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit) catch @panic("ledger overdrawn");
    defer testing.expectEqual(fds, openFdCount() catch 0) catch @panic("descriptor kept");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var res = try query.runPlan(testing.allocator, &ledger, try sevenSql(arena.allocator(), sql), why);
    defer res.deinit();
    if (stats) |s| s.* = res.stats;
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try res.writeJsonl(&out.writer);
    return out.toOwnedSlice();
}

test "rebuild query: the seven shapes and the order cases print what the frozen CLI printed" {
    for (shapes) |shape| {
        errdefer std.debug.print("shape {s}\n", .{shape.name});
        var why: ?Decline = null;
        var stats: Stats = .{};
        const text = planText(shape.sql, 64 << 20, &stats, &why) catch |err| {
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
    }
}

test "rebuild query: every shape at 402 limits is the same rows or a refusal" {
    for (shapes) |shape| {
        errdefer std.debug.print("shape {s}\n", .{shape.name});
        var why: ?Decline = null;
        var refused: usize = 0;
        for (0..402) |step| {
            if (planText(shape.sql, step * sweep_step, null, &why)) |text| {
                defer testing.allocator.free(text);
                try testing.expectEqualStrings(shape.want, text);
            } else |err| {
                try testing.expect(err == error.ExceededMemoryBudget or err == error.JoinBuildExceedsBudget);
                refused += 1;
            }
            try testing.expectEqual(@as(?Decline, null), why);
        }
        try testing.expect(refused > 2 and refused < 400);
    }
}
const sweep_step = 5_987;

test "rebuild query: a fact smaller than its dimension declines where first-seen order would show" {
    var why: ?Decline = null;
    const sql = "SELECT dd.d_moy, count(*) AS n FROM 'store.parquet' st JOIN 'date_dim.parquet' dd " ++
        "ON st.s_store_sk = dd.d_date_sk GROUP BY dd.d_moy";
    try testing.expectError(error.RebuildDeclined, planText(sql, 64 << 20, null, &why));
    try testing.expectEqual(@as(?Decline, .join_shape), why);
    // Counted through its filters, this fact is still the smaller table.
    const filtered = "WITH s AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' WHERE ss_quantity > 99) " ++
        "SELECT dd.d_moy, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy";
    try testing.expectError(error.RebuildDeclined, planText(filtered, 64 << 20, null, &why));
    try testing.expectEqual(@as(?Decline, .join_shape), why);
}

const many_groups = "SELECT dd.d_date_sk, count(*) AS n, sum(s.ss_net_paid) AS paid FROM 'store_sales.parquet' s " ++
    "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_date_sk ORDER BY dd.d_date_sk";

test "rebuild query: a thousand groups answer within the limit or refuse, at every limit around the finish" {
    // The frozen CLI's 1,098 rows (DuckDB agrees), by their SHA-256.
    const want = "dfb55aab4b683e37f06e09bbccf1cf37c940f2690142d562be36040faf370a9c";
    var why: ?Decline = null;
    var answered: usize = 0;
    var limit: usize = 0;
    // `planText` holds every run to peak <= limit: the answer's rows are drawn after the scan's memory is given back.
    while (limit < 1_600_000) : (limit += 3_989) {
        const text = planText(many_groups, limit, null, &why) catch |err| {
            try testing.expect(err == error.ExceededMemoryBudget or err == error.JoinBuildExceedsBudget);
            continue;
        };
        defer testing.allocator.free(text);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(text, &digest, .{});
        try testing.expectEqualStrings(want, &std.fmt.bytesToHex(digest, .lower));
        answered += 1;
    }
    try testing.expect(answered > 2 and answered < 400);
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
