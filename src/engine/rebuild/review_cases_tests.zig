//! REVIEW2 wrong-answer cases, through `query.runPlan` on the committed seven-query testdata.
//! Each expectation is the frozen CLI's JSONL, or a named decline where this route does not run the query.

const std = @import("std");
const query = @import("query.zig");
const core_memory = @import("../../core/memory.zig");
const testing = std.testing;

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
    try expectDecline(.join_shape,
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

// CASE is an expression kind walkCols does not collect. It declines by name rather than missing the column.
test "rebuild review: walkCols declines an unknown expression kind by name" {
    try expectDecline(.clause,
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
