//! REVIEW2 wrong-answer cases, through `query.runPlan` on the committed seven-query testdata.
//! Each expectation is the frozen CLI's JSONL, or a named decline where this route does not run the query.

const std = @import("std");
const query = @import("query.zig");
const core_memory = @import("../../core/memory.zig");
const sql_parser = @import("../../core/expr/sql_parser.zig");
const testing = std.testing;

var diagnostic_seen = false;
fn captureDiagnostic(_: []const u8) void {
    diagnostic_seen = true;
}

fn sevenSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var resolved = sql;
    inline for (.{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store" }) |name| {
        const path = "'src/engine/rebuild/testdata/seven/" ++ name ++ ".parquet'";
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ ".parquet'", path);
    }
    return resolved;
}

fn planText(sql: []const u8, why: *?query.Decline) ![]u8 {
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var res = try query.runPlan(testing.allocator, &ledger, try sevenSql(arena.allocator(), sql), why);
    defer res.deinit();
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try res.writeJsonl(&out.writer);
    return out.toOwnedSlice();
}

fn expectAnswer(want: []const u8, sql: []const u8) !void {
    var why: ?query.Decline = null;
    const text = planText(sql, &why) catch |err| {
        std.debug.print("declined {any} err {s}\n", .{ why, @errorName(err) });
        return err;
    };
    defer testing.allocator.free(text);
    try testing.expectEqualStrings(want, text);
}

fn expectDecline(want: query.Decline, sql: []const u8) !void {
    var why: ?query.Decline = null;
    try testing.expectError(error.RebuildDeclined, planText(sql, &why));
    try testing.expectEqual(@as(?query.Decline, want), why);
}

fn expectErrorName(want: anyerror, sql: []const u8) !void {
    var why: ?query.Decline = null;
    try testing.expectError(want, planText(sql, &why));
}

// F2. The reviewer's `HAVING avg(s.v) > 200` is kept in shape. On this testdata every group's average is above 200
// and every sum is too, so `> 200` cannot tell a sum filter from an avg filter. `> 400` can: the null category's
// average is 374.01 and its sum is 1122.03.
// frozen CLI HAVING avg(s.v) > 200:
// {"cat":"cat-0","total":13730.03} ... all five groups, including the null category.
// frozen CLI HAVING avg(s.v) > 400:
// {"cat":"cat-0","total":13730.03}
// {"cat":"cat-1","total":14006.64}
// {"cat":"cat-2","total":12194.89}
// {"cat":"cat-3","total":11229.39}
test "rebuild review: F2 HAVING avg filters on avg, not the first SELECT aggregate" {
    try expectAnswer(
        \\{"cat":"cat-0","total":13730.03}
        \\{"cat":"cat-1","total":14006.64}
        \\{"cat":"cat-2","total":12194.89}
        \\{"cat":"cat-3","total":11229.39}
        \\
    ,
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, ss_item_sk AS it, ss_ext_sales_price AS v
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT i.i_category AS cat, sum(s.v) AS total
        \\FROM s
        \\JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\JOIN 'item.parquet' i ON s.it = i.i_item_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY i.i_category
        \\HAVING avg(s.v) > 400
        \\ORDER BY i.i_category
    );
}

// F6. frozen CLI:
// {"x":5,"d_moy":119}
// {"x":6,"d_moy":122}
// {"x":12,"d_moy":124}
// {"x":3,"d_moy":124}
// {"x":8,"d_moy":124}
test "rebuild review: F6 ORDER BY d_moy uses the alias, not the first column named d_moy" {
    try expectAnswer(
        \\{"x":5,"d_moy":119}
        \\{"x":6,"d_moy":122}
        \\{"x":12,"d_moy":124}
        \\{"x":3,"d_moy":124}
        \\{"x":8,"d_moy":124}
        \\
    ,
        \\SELECT dd.d_moy AS x, count(*) AS d_moy
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000
        \\GROUP BY dd.d_moy
        \\ORDER BY d_moy
        \\LIMIT 5
    );
}

// F6. frozen CLI answers, probing the larger table:
// {"d_moy":1,"m":1}
// {"d_moy":1,"m":8}
// {"d_moy":1,"m":4}
// {"d_moy":1,"m":12}
// {"d_moy":1,"m":7}
// {"d_moy":1,"m":3}
// This route declines `.join_shape` when the fact is not the largest table and ORDER BY is not every GROUP BY key.
test "rebuild review: F6 order_total does not treat min(1) AS d_moy as the GROUP BY key" {
    // Every row ties on `min(1)`, so the first six groups come in first-seen order: that of `store_sales`, the larger
    // table, streamed though it is written second (docs/output-format.md:104, "the largest filtered table overall
    // ... as the probe"). The frozen CLI printed the same six rows.
    try expectAnswer(
        \\{"d_moy":1,"m":1}
        \\{"d_moy":1,"m":8}
        \\{"d_moy":1,"m":4}
        \\{"d_moy":1,"m":12}
        \\{"d_moy":1,"m":7}
        \\{"d_moy":1,"m":3}
        \\
    ,
        \\SELECT min(1) AS d_moy, dd.d_moy AS m
        \\FROM 'date_dim.parquet' dd
        \\JOIN 'store_sales.parquet' s ON dd.d_date_sk = s.ss_sold_date_sk
        \\GROUP BY dd.d_moy
        \\ORDER BY d_moy
        \\LIMIT 6
    );
}

// frozen CLI NULLS FIRST:
// {"s_store_id":null,"n":550}
// {"s_store_id":"store-A","n":549}
// {"s_store_id":"store-B","n":548}
// {"s_store_id":"store-C","n":550}
// {"s_store_id":"store-D","n":550}
// {"s_store_id":"store-F","n":548}
// {"s_store_id":"store-G","n":549}
test "rebuild review: ORDER BY NULLS FIRST puts the null store first" {
    try expectAnswer(
        \\{"s_store_id":null,"n":550}
        \\{"s_store_id":"store-A","n":549}
        \\{"s_store_id":"store-B","n":548}
        \\{"s_store_id":"store-C","n":550}
        \\{"s_store_id":"store-D","n":550}
        \\{"s_store_id":"store-F","n":548}
        \\{"s_store_id":"store-G","n":549}
        \\
    ,
        \\SELECT st.s_store_id, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'store.parquet' st ON s.ss_store_sk = st.s_store_sk
        \\GROUP BY st.s_store_id
        \\ORDER BY st.s_store_id NULLS FIRST
    );
}

// F3. frozen CLI: {"d_moy":8,"total":124.00}
// Folding a DECIMAL constant against an unscaled literal is declined by name rather than compared at two scales.
test "rebuild review: F3 WHERE on a DECIMAL arm constant declines folding by name" {
    try expectDecline(.predicate,
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, CAST(1 AS DECIMAL(7,2)) AS ret
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.ret) AS total
        \\FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8 AND s.ret = 1
        \\GROUP BY dd.d_moy
    );
}

// F5. frozen CLI: {"a":8,"b":8,"n":124}
test "rebuild review: F5 selecting a GROUP BY key twice answers both aliases" {
    try expectAnswer(
        \\{"a":8,"b":8,"n":124}
        \\
    ,
        \\SELECT dd.d_moy AS a, dd.d_moy AS b, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// F10. frozen CLI: {"d_moy":8,"c1":83}
test "rebuild review: F10 count of a VARCHAR plus one answers" {
    try expectAnswer(
        \\{"d_moy":8,"c1":83}
        \\
    ,
        \\SELECT dd.d_moy, count(st.s_store_id) + 1 AS c1
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\JOIN 'store.parquet' st ON s.ss_store_sk = st.s_store_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// F1. frozen CLI: zpq query: a CAST value does not fit the type it casts to
// The bind side declines the narrowing CAST by name.
test "rebuild review: F1 narrowing DECIMAL CAST declines by name" {
    try expectDecline(.column_type,
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, CAST(ss_ext_sales_price AS DECIMAL(4,2)) AS v
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.v) AS total
        \\FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// F1. frozen CLI TRY_CAST answers {"d_moy":8,"total":652.43}; this route declines TRY_CAST by name.
test "rebuild review: F1 TRY_CAST declines by name" {
    try expectDecline(.select_item,
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, TRY_CAST(ss_ext_sales_price AS DECIMAL(4,2)) AS v
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.v) AS total
        \\FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// F4. frozen CLI: {"d_moy":8,"total":152.52}
// Scale-narrowing literal CAST is declined by name rather than panicking in constOf.
test "rebuild review: F4 scale-narrowing literal CAST declines by name" {
    try expectDecline(.column_type,
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, CAST(1.234 AS DECIMAL(7,2)) AS v
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.v) AS total
        \\FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI HAVING BETWEEN, column only in HAVING:
// {"d_moy":8,"n":124}
test "rebuild review: HAVING sum BETWEEN answers" {
    try expectAnswer(
        \\{"d_moy":8,"n":124}
        \\
    ,
        \\SELECT dd.d_moy, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
        \\HAVING sum(s.ss_ext_sales_price) BETWEEN 1000 AND 200000
    );
}

// frozen CLI HAVING IN, column only in HAVING:
// {"d_moy":8,"n":124}
test "rebuild review: HAVING sum IN answers" {
    try expectAnswer(
        \\{"d_moy":8,"n":124}
        \\
    ,
        \\SELECT dd.d_moy, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
        \\HAVING sum(s.ss_ext_sales_price) IN (62172.58, 1000)
    );
}

// fillFiles collects CASE references via sql_join.columnRefs; a non-aggregate CASE in SELECT declines .select_item.
test "rebuild review: non-aggregate CASE in SELECT declines select_item" {
    try expectDecline(.select_item,
        \\SELECT CASE WHEN dd.d_moy = 8 THEN dd.d_moy ELSE 0 END AS m, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI k + 1 join:
// {"d_moy":8,"n":124}
test "rebuild review: a k + 1 join answers" {
    try expectAnswer(
        \\{"d_moy":8,"n":124}
        \\
    ,
        \\SELECT dd.d_moy, count(*) AS n
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk + 1 = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI unaliased sum(qualified col):
// {"d_moy":8,"sum(ss_quantity)":6761}
test "rebuild review: unaliased sum(qualified col) keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":8,"sum(ss_quantity)":6761}
        \\
    ,
        \\SELECT dd.d_moy, sum(s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI count(*):
// {"d_moy":8,"count(*)":124}
test "rebuild review: unaliased count(*) keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":8,"count(*)":124}
        \\
    ,
        \\SELECT dd.d_moy, count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI avg(x) * 2 unaliased:
// {"d_moy":8,"avg(ss_quantity) * 2":109.04838709677419}
test "rebuild review: unaliased avg(x) * 2 keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":8,"avg(ss_quantity) * 2":109.04838709677419}
        \\
    ,
        \\SELECT dd.d_moy, avg(s.ss_quantity) * 2
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI key column unaliased:
// {"d_moy":8}
test "rebuild review: unaliased key column keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":8}
        \\
    ,
        \\SELECT dd.d_moy
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI count(DISTINCT x):
// {"d_moy":8,"count(DISTINCT ss_item_sk)":30}
test "rebuild review: unaliased count(DISTINCT x) keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":8,"count(DISTINCT ss_item_sk)":30}
        \\
    ,
        \\SELECT dd.d_moy, count(DISTINCT s.ss_item_sk)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI sum(DISTINCT x):
// sql: DISTINCT inside a function is not supported yet
// zpq query: DistinctNotSupported
test "rebuild review: sum(DISTINCT x) raises DistinctNotSupported" {
    try expectErrorName(error.DistinctNotSupported,
        \\SELECT dd.d_moy, sum(DISTINCT s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI min(DISTINCT x):
// sql: DISTINCT inside a function is not supported yet
// zpq query: DistinctNotSupported
test "rebuild review: min(DISTINCT x) raises DistinctNotSupported" {
    try expectErrorName(error.DistinctNotSupported,
        \\SELECT dd.d_moy, min(DISTINCT s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8
        \\GROUP BY dd.d_moy
    );
}

// frozen CLI self-join unaliased sum of a shared build column:
// zpq query: a select item computes over a column whose name another table of the join has too;
//   name the item with AS
test "rebuild review: unaliased sum of a shared join column declines select_item" {
    try expectDecline(.select_item,
        \\SELECT s.ss_item_sk, sum(t.ss_quantity), count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'store_sales.parquet' t ON s.ss_sold_date_sk = t.ss_sold_date_sk
        \\GROUP BY s.ss_item_sk
    );
}

// frozen CLI self-join aliased sum of a shared build column:
// {"ss_item_sk":14,"q":36546,"count(*)":687}
// {"ss_item_sk":27,"q":35420,"count(*)":694}
// ... 30 groups
test "rebuild review: aliased sum of a shared join column answers" {
    try expectAnswer(
        \\{"ss_item_sk":14,"q":36546,"count(*)":687}
        \\{"ss_item_sk":27,"q":35420,"count(*)":694}
        \\{"ss_item_sk":10,"q":33044,"count(*)":687}
        \\{"ss_item_sk":23,"q":37544,"count(*)":696}
        \\{"ss_item_sk":6,"q":35014,"count(*)":689}
        \\{"ss_item_sk":19,"q":31847,"count(*)":689}
        \\{"ss_item_sk":2,"q":37760,"count(*)":687}
        \\{"ss_item_sk":15,"q":36319,"count(*)":687}
        \\{"ss_item_sk":28,"q":34684,"count(*)":696}
        \\{"ss_item_sk":11,"q":31139,"count(*)":689}
        \\{"ss_item_sk":24,"q":36658,"count(*)":696}
        \\{"ss_item_sk":7,"q":33085,"count(*)":689}
        \\{"ss_item_sk":20,"q":33118,"count(*)":689}
        \\{"ss_item_sk":3,"q":37533,"count(*)":687}
        \\{"ss_item_sk":16,"q":35964,"count(*)":689}
        \\{"ss_item_sk":29,"q":33098,"count(*)":696}
        \\{"ss_item_sk":12,"q":37910,"count(*)":689}
        \\{"ss_item_sk":25,"q":35072,"count(*)":696}
        \\{"ss_item_sk":8,"q":34356,"count(*)":689}
        \\{"ss_item_sk":21,"q":31987,"count(*)":687}
        \\{"ss_item_sk":4,"q":37040,"count(*)":680}
        \\{"ss_item_sk":17,"q":33720,"count(*)":680}
        \\{"ss_item_sk":30,"q":31744,"count(*)":687}
        \\{"ss_item_sk":13,"q":35360,"count(*)":680}
        \\{"ss_item_sk":26,"q":35160,"count(*)":685}
        \\{"ss_item_sk":9,"q":33174,"count(*)":678}
        \\{"ss_item_sk":22,"q":37780,"count(*)":678}
        \\{"ss_item_sk":5,"q":34940,"count(*)":680}
        \\{"ss_item_sk":18,"q":33020,"count(*)":680}
        \\{"ss_item_sk":1,"q":30887,"count(*)":687}
        \\
    ,
        \\SELECT s.ss_item_sk, sum(t.ss_quantity) AS q, count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'store_sales.parquet' t ON s.ss_sold_date_sk = t.ss_sold_date_sk
        \\GROUP BY s.ss_item_sk
    );
}

// frozen CLI self-join unaliased sum of the probe column (probe names stay):
// {"ss_item_sk":14,"sum(ss_quantity)":36546,"count(*)":687}
// ... same groups as the aliased build sum
// ss_quantity is on both sides of the self-join, so the rebuild declines .select_item.
test "rebuild review: unaliased sum of the probe column declines select_item" {
    try expectDecline(.select_item,
        \\SELECT s.ss_item_sk, sum(s.ss_quantity), count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'store_sales.parquet' t ON s.ss_sold_date_sk = t.ss_sold_date_sk
        \\GROUP BY s.ss_item_sk
    );
}

// frozen CLI: zpq query: a select item computes over a column whose name another table of the join has too;
//   name the item with AS
// DuckDB 2.0.1: 0 rows. idx is on both probe and build, so the rebuild declines .select_item.
test "rebuild review: testdata unaliased sum(s.idx) declines select_item" {
    try expectDecline(.select_item,
        \\SELECT b.bucket, sum(s.amount), sum(s.idx)
        \\FROM 'src/engine/rebuild/testdata/probe.parquet' s
        \\JOIN 'src/engine/rebuild/testdata/build.parquet' b ON s.k = b.k
        \\GROUP BY b.bucket
    );
}

// Review finding 1.1. frozen CLI:
// zpq query: a select item computes over a column whose name another table of the join has too;
//   name the item with AS
test "rebuild review: finding 1 unaliased sum(a.q) declines select_item" {
    try expectDecline(.select_item,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS q FROM 'store_sales.parquet')
        \\SELECT a.d, sum(a.q) FROM a JOIN b ON a.d = b.d GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// Review finding 1.2. frozen CLI:
// {"d":570,"sum(q)":340}
// {"d":571,"sum(q)":44}
test "rebuild review: finding 1 unaliased sum(b.q) declines select_item" {
    try expectDecline(.select_item,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS q FROM 'store_sales.parquet')
        \\SELECT a.d, sum(b.q) FROM a JOIN b ON a.d = b.d GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// Review finding 1.3. frozen CLI:
// {"ss_store_sk":1,"sum(d_year)":338000}
// {"ss_store_sk":2,"sum(d_year)":322000}
test "rebuild review: finding 1 unaliased sum(d2.d_year) declines select_item" {
    try expectDecline(.select_item,
        \\SELECT s.ss_store_sk, sum(d2.d_year)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' d1 ON s.ss_sold_date_sk = d1.d_date_sk
        \\JOIN 'date_dim.parquet' d2 ON s.ss_sold_date_sk = d2.d_date_sk
        \\WHERE d1.d_year = 2000 GROUP BY s.ss_store_sk ORDER BY s.ss_store_sk LIMIT 2
    );
}

// Review finding 1.4. frozen CLI:
// {"ss_item_sk":1,"sum(ss_sold_date_sk)":429387}
// {"ss_item_sk":2,"sum(ss_sold_date_sk)":391698}
test "rebuild review: finding 1 unaliased sum of a same-name join key declines select_item" {
    try expectDecline(.select_item,
        \\SELECT s.ss_item_sk, sum(t.ss_sold_date_sk)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'store_sales.parquet' t ON s.ss_sold_date_sk = t.ss_sold_date_sk
        \\GROUP BY s.ss_item_sk ORDER BY s.ss_item_sk LIMIT 2
    );
}

// Review finding 1.5. frozen CLI:
// {"d_moy":8,"sum(ss_sold_date_sk)":72483}
test "rebuild review: finding 1 unaliased sum(dd.d_date_sk) declines select_item" {
    try expectDecline(.select_item,
        \\SELECT dd.d_moy, sum(dd.d_date_sk)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY dd.d_moy
    );
}

// Review finding 4. frozen CLI:
// sql: HAVING sum(DISTINCT ss_quantity) is not supported yet
// zpq query: HavingNotSupported
test "rebuild review: HAVING sum(DISTINCT x) declines clause" {
    try expectDecline(.clause,
        \\SELECT dd.d_moy, count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy HAVING sum(DISTINCT s.ss_quantity) > 0
    );
}

// Fixcheck finding 1. frozen CLI:
// {"d_moy":1,"total":8023}
// {"d_moy":2,"total":6016}
test "rebuild review: quoted SELECT alias total answers without delimiters" {
    try expectAnswer(
        \\{"d_moy":1,"total":8023}
        \\{"d_moy":2,"total":6016}
        \\
    ,
        \\SELECT dd.d_moy, sum(s.ss_quantity) AS "total"
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// Fixcheck finding 2. frozen CLI:
// {"d_moy":1,"count(*) FILTER (WHERE ss_quantity > 10)":141}
// {"d_moy":2,"count(*) FILTER (WHERE ss_quantity > 10)":113}
test "rebuild review: FILTER column used only there answers" {
    try expectAnswer(
        \\{"d_moy":1,"count(*) FILTER (WHERE ss_quantity > 10)":141}
        \\{"d_moy":2,"count(*) FILTER (WHERE ss_quantity > 10)":113}
        \\
    ,
        \\SELECT dd.d_moy, count(*) FILTER (WHERE s.ss_quantity > 10)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// Fixcheck finding 3. frozen CLI:
// {"d_moy":1,"sum(ss_quantity)":8023}
// {"d_moy":2,"sum(ss_quantity)":6016}
test "rebuild review: unqualified column inside an aggregate is the one table's that has it" {
    try expectAnswer(
        \\{"d_moy":1,"sum(ss_quantity)":8023}
        \\{"d_moy":2,"sum(ss_quantity)":6016}
        \\
    ,
        \\SELECT dd.d_moy, sum(ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// Fixcheck finding 3 CASE form. frozen CLI:
// {"d_moy":1,"sum(CASE WHEN ss_quantity > 0 THEN ss_quantity END)":8023}
// {"d_moy":2,"sum(CASE WHEN ss_quantity > 0 THEN ss_quantity END)":6016}
// fillFiles now collects CASE references via sql_join.columnRefs, so this answers.
test "rebuild review: unqualified column inside aggregate CASE answers" {
    try expectAnswer(
        \\{"d_moy":1,"sum(CASE WHEN ss_quantity > 0 THEN ss_quantity END)":8023}
        \\{"d_moy":2,"sum(CASE WHEN ss_quantity > 0 THEN ss_quantity END)":6016}
        \\
    ,
        \\SELECT dd.d_moy, sum(CASE WHEN ss_quantity > 0 THEN ss_quantity END)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// Fixcheck finding 4. frozen CLI:
// zpq query: unknown column `col1`
test "rebuild review: unaliased CTE CAST declines select_item" {
    try expectDecline(.select_item,
        \\WITH a AS (SELECT d_date_sk, CAST(d_moy AS BIGINT) FROM 'date_dim.parquet' WHERE d_year = 2000)
        \\SELECT a.d_date_sk, sum(a.col1)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d_date_sk = s.ss_sold_date_sk
        \\GROUP BY a.d_date_sk ORDER BY a.d_date_sk LIMIT 2
    );
}

// Fixcheck finding 6. frozen CLI:
// sql: HAVING sum(DISTINCT ss_quantity) is not supported yet
// zpq query: HavingNotSupported
test "rebuild review: HAVING DISTINCT decline prints no sql diagnostic" {
    diagnostic_seen = false;
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = captureDiagnostic;
    defer sql_parser.diagnostic_fn = saved;
    try expectDecline(.clause,
        \\SELECT dd.d_moy, count(*)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy HAVING sum(DISTINCT s.ss_quantity) > 0
    );
    try testing.expect(!diagnostic_seen);
}

// FIXCHECK2 finding 1. frozen CLI:
// {"d_moy":1,"`total`":8023}
// {"d_moy":2,"`total`":6016}
test "rebuild review: backticked SELECT alias keeps the CLI key" {
    try expectAnswer(
        \\{"d_moy":1,"`total`":8023}
        \\{"d_moy":2,"`total`":6016}
        \\
    ,
        \\SELECT dd.d_moy, sum(s.ss_quantity) AS `total`
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK2 finding 1, CTE arm. frozen CLI:
// {"d":570,"sum(q)":40}
// {"d":571,"sum(q)":32}
test "rebuild review: backticked CTE-arm alias matches the CLI name" {
    try expectAnswer(
        \\{"d":570,"sum(q)":40}
        \\{"d":571,"sum(q)":32}
        \\
    ,
        \\WITH a AS (SELECT d_date_sk AS `d`, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8)
        \\SELECT a.d, sum(a.q)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK2 finding 1, CTE arm AS "`d`". frozen CLI:
// {"`d`":570,"sum(q)":40}
// {"`d`":571,"sum(q)":32}
// a.d is unknown: zpq query: unknown column `d`
test "rebuild review: double-quoted CTE alias that holds a backtick keeps the CLI name" {
    try expectAnswer(
        \\{"`d`":570,"sum(q)":40}
        \\{"`d`":571,"sum(q)":32}
        \\
    ,
        \\WITH a AS (SELECT d_date_sk AS "`d`", d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8)
        \\SELECT a."`d`", sum(a.q)
        \\FROM a JOIN 'store_sales.parquet' s ON a."`d`" = s.ss_sold_date_sk
        \\GROUP BY a."`d`" ORDER BY a."`d`" LIMIT 2
    );
}

// FIXCHECK2 finding 2. frozen CLI:
// {"w":76519}
// {"w":76519}
// {"w":76519}
test "rebuild review: window aggregate declines clause" {
    try expectDecline(.clause,
        \\SELECT sum(s.ss_quantity) OVER () AS w
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 LIMIT 3
    );
}

// FIXCHECK2 finding 3. frozen CLI:
// {"d_moy":1,"sum(ss_quantity)":8023}
// {"d_moy":2,"sum(ss_quantity)":6016}
test "rebuild review: unaliased quoted key column keeps the CLI name" {
    try expectAnswer(
        \\{"d_moy":1,"sum(ss_quantity)":8023}
        \\{"d_moy":2,"sum(ss_quantity)":6016}
        \\
    ,
        \\SELECT dd."d_moy", sum(s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK2 finding 4. frozen CLI:
// {"d":570,"total":40}
// {"d":571,"total":32}
test "rebuild review: quoted CTE aggregate column declines column" {
    try expectDecline(.column,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS "my col" FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS r FROM 'store_sales.parquet')
        \\SELECT a.d, sum(a."my col") AS total FROM a JOIN b ON a.d = b.d GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK2 finding 5. frozen CLI:
// zpq query: a join is a tree of N:1 tables, each joined by one key to the largest or to a table joined to it
test "rebuild review: unknown aggregate qualifier declines column" {
    try expectDecline(.column,
        \\SELECT dd.d_moy, sum(bogus.x)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK2 finding 6. frozen CLI:
// {"d_date_sk":570,"sum(d_moy)":40}
// {"d_date_sk":571,"sum(d_moy)":32}
test "rebuild review: qualified column inside a CTE arm declines column" {
    try expectDecline(.column,
        \\WITH a AS (SELECT dd.d_date_sk, dd.d_moy FROM 'date_dim.parquet' dd WHERE dd.d_year = 2000 AND dd.d_moy = 8)
        \\SELECT a.d_date_sk, sum(a.d_moy)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d_date_sk = s.ss_sold_date_sk
        \\GROUP BY a.d_date_sk ORDER BY a.d_date_sk LIMIT 2
    );
}

// Quoted table alias. frozen CLI:
// {"d_moy":1,"sum(ss_quantity)":8023}
// {"d_moy":2,"sum(ss_quantity)":6016}
// The grammar dequotes the FROM alias in `lp_token_dequote` (`liteparser.c:338`).
test "rebuild review: quoted table alias answers" {
    try expectAnswer(
        \\{"d_moy":1,"sum(ss_quantity)":8023}
        \\{"d_moy":2,"sum(ss_quantity)":6016}
        \\
    ,
        \\SELECT dd.d_moy, sum(s.ss_quantity)
        \\FROM 'store_sales.parquet' AS "s"
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK3 finding 1. frozen CLI exit 0:
// {"d_date_sk":570,"sum(d_moy)":40}
// {"d_date_sk":571,"sum(d_moy)":32}
test "rebuild review: mixed CTE-arm WHERE names decline or answer, never UnknownColumn" {
    var why: ?query.Decline = null;
    const sql =
        \\WITH a AS (
        \\  SELECT d_date_sk, d_moy
        \\  FROM 'date_dim.parquet' dd
        \\  WHERE d_year = 2000 AND dd.d_moy = 8
        \\)
        \\SELECT a.d_date_sk, sum(a.d_moy)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d_date_sk = s.ss_sold_date_sk
        \\GROUP BY a.d_date_sk ORDER BY a.d_date_sk LIMIT 2
    ;
    if (planText(sql, &why)) |text| {
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(
            \\{"d_date_sk":570,"sum(d_moy)":40}
            \\{"d_date_sk":571,"sum(d_moy)":32}
            \\
        , text);
    } else |err| {
        try testing.expectEqual(error.RebuildDeclined, err);
        try testing.expectEqual(@as(?query.Decline, .column), why);
    }
}

// FIXCHECK3 finding 1. frozen CLI exit 0:
// {"id":570,"sum(m)":40}
// {"id":571,"sum(m)":32}
test "rebuild review: CTE-arm alias matching the outer qualifier is not UnknownColumn" {
    var why: ?query.Decline = null;
    const sql =
        \\WITH a AS (
        \\  SELECT a.d_date_sk AS id, a.d_moy AS m
        \\  FROM 'date_dim.parquet' a
        \\  WHERE a.d_year = 2000 AND a.d_moy = 8
        \\)
        \\SELECT a.id, sum(a.m)
        \\FROM a JOIN 'store_sales.parquet' s ON a.id = s.ss_sold_date_sk
        \\GROUP BY a.id ORDER BY a.id LIMIT 2
    ;
    if (planText(sql, &why)) |text| {
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(
            \\{"id":570,"sum(m)":40}
            \\{"id":571,"sum(m)":32}
            \\
        , text);
    } else |err| {
        try testing.expectEqual(error.RebuildDeclined, err);
    }
}

// FIXCHECK3 finding 1. frozen CLI exit 0:
// {"d_date_sk":570,"sum(d_moy)":40}
// {"d_date_sk":571,"sum(d_moy)":32}
test "rebuild review: CTE-arm file alias matching the CTE name is not UnknownColumn" {
    var why: ?query.Decline = null;
    const sql =
        \\WITH a AS (SELECT d_date_sk, d_moy FROM 'date_dim.parquet' a WHERE a.d_year = 2000 AND a.d_moy = 8)
        \\SELECT a.d_date_sk, sum(a.d_moy)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d_date_sk = s.ss_sold_date_sk
        \\GROUP BY a.d_date_sk ORDER BY a.d_date_sk LIMIT 2
    ;
    if (planText(sql, &why)) |text| {
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(
            \\{"d_date_sk":570,"sum(d_moy)":40}
            \\{"d_date_sk":571,"sum(d_moy)":32}
            \\
        , text);
    } else |err| {
        try testing.expectEqual(error.RebuildDeclined, err);
    }
}

// FIXCHECK3 finding 1. frozen CLI exit 0:
// {"id":570,"sum(m)":40}
// {"id":571,"sum(m)":32}
test "rebuild review: CTE named date_dim with arm qualifier date_dim is not UnknownColumn" {
    var why: ?query.Decline = null;
    const sql =
        \\WITH date_dim AS (SELECT date_dim.d_date_sk AS id, date_dim.d_moy AS m FROM 'date_dim.parquet' WHERE date_dim.d_year = 2000 AND date_dim.d_moy = 8)
        \\SELECT date_dim.id, sum(date_dim.m)
        \\FROM date_dim JOIN 'store_sales.parquet' s ON date_dim.id = s.ss_sold_date_sk
        \\GROUP BY date_dim.id ORDER BY date_dim.id LIMIT 2
    ;
    if (planText(sql, &why)) |text| {
        defer testing.allocator.free(text);
        try testing.expectEqualStrings(
            \\{"id":570,"sum(m)":40}
            \\{"id":571,"sum(m)":32}
            \\
        , text);
    } else |err| {
        try testing.expectEqual(error.RebuildDeclined, err);
    }
}

// FIXCHECK3 finding 1. frozen CLI exit 2: zpq query: unknown column referenced in expression
test "rebuild review: CTE unknown column with a missing outer file raises UnknownColumn" {
    try expectErrorName(error.UnknownColumn,
        \\WITH a AS (SELECT no_such_col AS x FROM 'date_dim.parquet')
        \\SELECT a.x, sum(s.ss_quantity)
        \\FROM a JOIN 'no_such.parquet' s ON a.x = s.ss_sold_date_sk
        \\GROUP BY a.x LIMIT 2
    );
}

// FIXCHECK3 finding 2. frozen CLI exit 0:
// {"d":570,"total":40}
// {"d":571,"total":32}
// Rebuild declines `.column` on the quoted aggregate path; it does not raise UnknownColumn.
test "rebuild review: CTE alias \"`q`\" does not raise UnknownColumn" {
    try expectDecline(.column,
        \\WITH a AS (
        \\  SELECT d_date_sk AS d, d_moy AS "`q`"
        \\  FROM 'date_dim.parquet'
        \\  WHERE d_year = 2000 AND d_moy = 8
        \\)
        \\SELECT a.d, sum(a."`q`") AS total
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 2. frozen CLI exit 0: {"d":570,"total":40} / {"d":571,"total":32}
test "rebuild review: CTE alias \"[q]\" does not raise UnknownColumn" {
    try expectDecline(.column,
        \\WITH a AS (
        \\  SELECT d_date_sk AS d, d_moy AS "[q]"
        \\  FROM 'date_dim.parquet'
        \\  WHERE d_year = 2000 AND d_moy = 8
        \\)
        \\SELECT a.d, sum(a."[q]") AS total
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 2. frozen CLI exit 0: {"d":570,"total":40} / {"d":571,"total":32}
test "rebuild review: CTE alias \"'q'\" does not raise UnknownColumn" {
    try expectDecline(.column,
        \\WITH a AS (
        \\  SELECT d_date_sk AS d, d_moy AS "'q'"
        \\  FROM 'date_dim.parquet'
        \\  WHERE d_year = 2000 AND d_moy = 8
        \\)
        \\SELECT a.d, sum(a."'q'") AS total
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 2. frozen CLI exit 0: {"d":570,"total":40} / {"d":571,"total":32}
test "rebuild review: CTE alias quoted q answers or declines" {
    try expectDecline(.column,
        \\WITH a AS (
        \\  SELECT d_date_sk AS d, d_moy AS """q"""
        \\  FROM 'date_dim.parquet'
        \\  WHERE d_year = 2000 AND d_moy = 8
        \\)
        \\SELECT a.d, sum(a."""q""") AS total
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 3. frozen CLI exit 1: UnsupportedJoin
test "rebuild review: unknown column before unknown qualifier declines column" {
    try expectDecline(.column,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS r FROM 'store_sales.parquet')
        \\SELECT a.d, sum(a.no_such + bogus.x)
        \\FROM a JOIN b ON a.d = b.d GROUP BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 3. frozen CLI exit 1: UnsupportedJoin
test "rebuild review: FILTER unknown qualifier declines column" {
    try expectDecline(.column,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS r FROM 'store_sales.parquet')
        \\SELECT a.d, count(a.no_such) FILTER (WHERE bogus.x > 0)
        \\FROM a JOIN b ON a.d = b.d GROUP BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 3. frozen CLI exit 1: JoinNestedColumn
test "rebuild review: three-part name declines column" {
    try expectDecline(.column,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS r FROM 'store_sales.parquet')
        \\SELECT a.d, sum(bogus.a.no_such)
        \\FROM a JOIN b ON a.d = b.d GROUP BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 4. frozen CLI exit 2: zpq query: unknown column `D`
test "rebuild review: wrong-case CTE key raises UnknownColumn" {
    try expectErrorName(error.UnknownColumn,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8)
        \\SELECT a.D, sum(a.q)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\GROUP BY a.D ORDER BY a.D LIMIT 2
    );
}

// FIXCHECK3 finding 4. frozen CLI exit 2: zpq query: unknown column `D`
test "rebuild review: wrong-case ON key raises UnknownColumn" {
    try expectErrorName(error.UnknownColumn,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8)
        \\SELECT a.d, sum(a.q)
        \\FROM a JOIN 'store_sales.parquet' s ON a.D = s.ss_sold_date_sk
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 4. frozen CLI exit 2: zpq query: unknown column referenced in expression
test "rebuild review: wrong-case WHERE column raises UnknownColumn" {
    try expectErrorName(error.UnknownColumn,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8)
        \\SELECT a.d, sum(a.q)
        \\FROM a JOIN 'store_sales.parquet' s ON a.d = s.ss_sold_date_sk
        \\WHERE a.Q = 8
        \\GROUP BY a.d ORDER BY a.d LIMIT 2
    );
}

// FIXCHECK3 finding 4. frozen CLI exit 2: zpq query: unknown column `D_MOY`
test "rebuild review: wrong-case file key raises UnknownColumn" {
    try expectErrorName(error.UnknownColumn,
        \\SELECT dd.D_MOY, sum(s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK3 finding 5. frozen CLI exit 2: ColumnMustBeGrouped
test "rebuild review: GROUP BY unknown CTE name declines" {
    try expectDecline(.column,
        \\WITH a AS (SELECT d_date_sk AS d, d_moy AS q FROM 'date_dim.parquet' WHERE d_year = 2000 AND d_moy = 8),
        \\     b AS (SELECT ss_sold_date_sk AS d, ss_quantity AS r FROM 'store_sales.parquet')
        \\SELECT a.d, sum(b.r) FROM a JOIN b ON a.d = b.d GROUP BY a.no_such LIMIT 2
    );
}

// FIXCHECK3 finding 5. frozen CLI exit 2: ColumnMustBeGrouped
test "rebuild review: ORDER BY unknown file name declines" {
    try expectDecline(.column,
        \\SELECT dd.d_moy, sum(s.ss_quantity)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY s.no_such LIMIT 2
    );
}

// FIXCHECK3 finding 5. frozen CLI exit 1: JoinNestedColumn
test "rebuild review: file three-part aggregate declines column" {
    try expectDecline(.column,
        \\SELECT dd.d_moy, sum(bogus.s.no_such)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy LIMIT 2
    );
}

// FIXCHECK3 finding 5. frozen CLI exit 1: UnsupportedJoin
test "rebuild review: file unknown qualifier beside unknown column declines" {
    try expectDecline(.column,
        \\SELECT dd.d_moy, sum(s.no_such + bogus.x)
        \\FROM 'store_sales.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\WHERE dd.d_year = 2000 GROUP BY dd.d_moy LIMIT 2
    );
}

// F9. frozen CLI: zpq query: Parquet input .../no_such.parquet was not found; check its path or glob pattern
// Sources.identity on this path returns StatFailed; bind used to rewrite every identity error to UnknownColumn.
test "rebuild review: F9 a missing file keeps the identity error" {
    var why: ?query.Decline = null;
    try testing.expectError(error.StatFailed, planText(
        \\SELECT dd.d_moy, count(*) AS n
        \\FROM 'no_such.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk
        \\GROUP BY dd.d_moy
    , &why));
}
