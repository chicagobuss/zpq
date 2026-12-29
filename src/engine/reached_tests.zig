//! For every loop that a step may choose, a query over a file that makes it choose this one, and how many rows then go
//! through it. A step's own test hands it tiles that it made itself. That doesn't show that a plan ever asks for such
//! tiles, or that a reader ever makes them.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const files = @import("join_order_tests.zig");
const shapes = @import("shapes.zig");
const sameButHaving = @import("plan_check.zig").sameButHaving;
const hw = @import("../core/hw.zig");
const Settings = @import("choose.zig").Settings;

/// What a worker has of the L2 cache in these queries.
const l2 = 1 << 20;

pub const Case = struct {
    sql: []const u8,
    /// What DuckDB says.
    answer: []const u8,
    /// At least so many rows go through the loop. Those of an attempt that was given up don't count.
    rows: u64,
    /// Another loop that so many then go through too.
    also: ?shapes.Path = null,
    workers: usize = 1,
    memory: ?usize = null,
    /// The answer goes into a Parquet file, and this query says what is in there. It names the file `$`.
    written: ?[]const u8 = null,
    /// How often it's tried where the loop is only needed if one worker is ahead of another.
    tries: usize = 1,
};

pub const Reached = union(enum) {
    by: Case,
    /// No query gets there yet, and why.
    not_yet: []const u8,
};

const F = "'ci/fixtures/parquet/";
const T = "'ci/fixtures/seven/";
const a_month = "(ORDER BY due RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW)";

pub fn reached(path: shapes.Path) Reached {
    const no_codes = "only GROUP BY gets its keys as codes";
    return switch (path) {
        .group_by_key => .{ .by = .{
            .sql = "SELECT t, sum(u) AS s FROM " ++ F ++ "census_topk.parquet' GROUP BY t ORDER BY s, t LIMIT 2",
            .answer =
            \\{"t":96296554,"s":49758785}
            \\{"t":22199295,"s":50400654}
            ,
            .rows = 8000,
        } },
        .group_by_code => .{ .by = .{
            .sql = "SELECT k, sum(i) AS s FROM " ++ F ++ "group_order.parquet' GROUP BY k ORDER BY s, k LIMIT 2",
            .answer =
            \\{"k":"kappa","s":330660}
            \\{"k":"beta","s":422532}
            ,
            .rows = 12_000,
        } },
        // Six groups, so each has many of the rows that a loop takes at once.
        .group_split => .{ .by = .{
            .sql = "SELECT k, count(*) AS n, sum(i) AS s, max(x) AS high FROM " ++ F ++
                "group_order.parquet' GROUP BY k ORDER BY s, k LIMIT 3",
            .answer =
            \\{"k":"kappa","n":668,"s":330660,"high":9977500093415408}
            \\{"k":"beta","n":1067,"s":422532,"high":9952681516671400}
            \\{"k":"mu","n":3233,"s":643367,"high":9982514917432752}
            ,
            .rows = 12_000,
        } },
        .eval_decimal_half => .{ .by = .{
            .sql = "SELECT sum(d9 * d9) AS a FROM " ++ F ++ "decimal_int96_page_index.parquet'",
            .answer =
            \\{"a":284446238.4500}
            ,
            .rows = 3000,
        } },
        .eval_decimal_small => .{ .by = .{
            .sql = "SELECT sum(d9 * d9) AS a, sum(d18 - d9o) AS b FROM " ++ F ++ "decimal_int96_page_index.parquet'",
            .answer =
            \\{"a":284446238.4500,"b":112175.6427}
            ,
            .rows = 6000,
        } },
        .group_by_grid, .group_by_pair, .eval_arith_gathered => .{ .by = .{
            .sql = "SELECT k, i, sum(i * length(k)) AS s FROM " ++ F ++ "group_order.parquet' GROUP BY k, i ORDER BY k, i LIMIT 2",
            .answer =
            \\{"k":"alpha","i":498,"s":5560170}
            \\{"k":"beta","i":396,"s":1690128}
            ,
            .rows = 12_000,
        } },
        // There are too many pairs for a grid, and more keys in the dictionary than rows in a block.
        .hash_through_codes => .{ .by = .{
            .sql = "SELECT v, k, min(k) AS low FROM " ++ F ++ "repeat_keys.parquet' GROUP BY v, k ORDER BY low DESC, v LIMIT 2",
            .answer =
            \\{"v":993,"k":7999,"low":7999}
            \\{"v":986,"k":7998,"low":7998}
            ,
            .rows = 64_000,
        } },
        .group_settled => .{ .by = .{
            .sql = "SELECT min(i) AS a, max(i) AS b, max(k) AS c FROM " ++ F ++ "group_order.parquet' WHERE i <> 300",
            .answer =
            \\{"a":199,"b":498,"c":"zeta"}
            ,
            .rows = 30_000,
        } },
        .group_by_times => .{ .by = .{
            .sql = "SELECT sum(i) AS a, count(*) AS b, avg(i) AS c, min(k) AS d FROM " ++ F ++ "group_order.parquet'",
            .answer =
            \\{"a":4580095,"b":12000,"c":381.6745833333333,"d":"alpha"}
            ,
            .rows = 12_000,
        } },
        // The other keys follow from an order's own.
        .group_by_enough => .{ .by = .{
            .sql = "SELECT o.o_orderkey, o.o_shippriority, o.o_custkey, count(*) AS n FROM " ++ T ++
                "lineitem.parquet' l JOIN " ++ T ++ "orders.parquet' o ON l.l_orderkey = o.o_orderkey " ++
                "GROUP BY o.o_orderkey, o.o_shippriority, o.o_custkey ORDER BY n DESC, o.o_orderkey LIMIT 2",
            .answer =
            \\{"o_orderkey":2,"o_shippriority":0,"o_custkey":75,"n":4}
            \\{"o_orderkey":3,"o_shippriority":1,"o_custkey":112,"n":4}
            ,
            .rows = 5628,
        } },
        .group_by_run => .{ .by = .{
            .sql = "SELECT o_orderkey, sum(o_custkey) AS s FROM " ++ T ++
                "orders.parquet' GROUP BY o_orderkey ORDER BY s DESC, o_orderkey LIMIT 2",
            .answer =
            \\{"o_orderkey":147,"s":160}
            \\{"o_orderkey":307,"s":160}
            ,
            .rows = 1500,
        } },
        .group_by_number => .{ .by = .{
            .sql = "SELECT count(DISTINCT o_custkey) AS n FROM " ++ T ++ "orders.parquet'",
            .answer = "{\"n\":160}",
            .rows = 1500,
        } },
        .group_left_out => .{ .by = .{
            .sql = "SELECT o_orderkey, sum(o_custkey) AS s FROM " ++ T ++
                "orders.parquet' GROUP BY o_orderkey HAVING sum(o_custkey) > 159 ORDER BY o_orderkey LIMIT 2",
            .answer =
            \\{"o_orderkey":147,"s":160}
            \\{"o_orderkey":307,"s":160}
            ,
            .rows = 1000,
        } },
        .group_counted => .{
            .by = .{
                // A bare column, even with a WHERE, is counted in the reader; an expression over a dictionary still goes here.
                .sql = "SELECT k + 1 AS k, count(*) AS n FROM " ++ F ++ "duckdb_v1_dictionary.parquet' GROUP BY k + 1 ORDER BY n, k LIMIT 2",
                .answer =
                \\{"k":1,"n":500}
                \\{"k":1000000008,"n":500}
                ,
                .rows = 100_000,
            },
        },
        .group_count_bits => .{ .by = .{
            .sql = "SELECT count(*) AS n, count(k) AS nk FROM " ++ F ++ "group_order.parquet' WHERE i < 300",
            .answer =
            \\{"n":3233,"nk":3233}
            ,
            .rows = 12_000,
        } },
        // A worker's first tile makes the grid.
        .group_counted_in_grid => .{ .by = .{
            .sql = "SELECT k, i, count(*) AS n FROM " ++ F ++
                "group_order.parquet' GROUP BY k, i ORDER BY n DESC, k, i LIMIT 2",
            .answer =
            \\{"k":"mu","i":199,"n":3233}
            \\{"k":"zeta","i":400,"n":3233}
            ,
            .rows = 8000,
        } },
        // Rows wait until all of their group are there. Not with DISTINCT if a dictionary says that there are few groups:
        // then they go to the shares at once, however many there are.
        // A worker hands over only the groups it holds by then. If one is far ahead of the others, those are too few.
        .group_hands_over, .group_shared_by_code => .{ .by = .{
            .sql = "SELECT k, count(DISTINCT v) AS n, count(*) AS m, min(v) AS low, max(v) AS high FROM " ++ F ++
                "repeat_keys.parquet' GROUP BY k ORDER BY n, k LIMIT 2",
            .answer =
            \\{"k":0,"n":1,"m":8,"low":0,"high":0}
            \\{"k":1,"n":1,"m":8,"low":7,"high":7}
            ,
            .rows = 8000,
            .workers = 8,
            .memory = 16 << 20,
            .tries = 10,
        } },
        // A worker keeps groups of its own up to 384 KB: with five totals that is a third of its even share of the rows.
        // None of them wait, since there is no place in a list for what an `arg_max` needs.
        .group_shared_by_key => .{ .by = .{
            .sql = "SELECT count(DISTINCT v) AS n, max(v) AS high, min(v) AS low, sum(v) AS s, arg_max(v, v) AS a, count(*) AS m " ++
                "FROM " ++ F ++ "ordered_budget.parquet' GROUP BY k ORDER BY n, high, s LIMIT 2",
            .answer =
            \\{"n":3,"high":0.6000000000000001,"low":0,"s":0.7000000000000001,"a":0.6000000000000001,"m":3}
            \\{"n":3,"high":0.7000000000000001,"low":0.1,"s":1,"a":0.7000000000000001,"m":3}
            ,
            .rows = 20_000,
            .workers = 8,
            .memory = 24 << 20,
        } },
        // Each worker's own groups fill its part of the memory after some thousands. The fewer workers have begun when
        // most rows are through, the fewer wait, so this has some tries.
        .group_begins_lists, .group_waits => .{ .by = .{
            .sql = "SELECT min(v) AS low, max(v) AS high FROM " ++ F ++
                "ordered_budget.parquet' GROUP BY k ORDER BY low, high LIMIT 2",
            .answer =
            \\{"low":0,"high":0.6000000000000001}
            \\{"low":0,"high":0.6000000000000001}
            ,
            .rows = 3000,
            .workers = 8,
            .tries = 10,
            .memory = 32 << 20,
        } },
        // There is more memory for groups than for rows that wait.
        .group_gives_rows => .{ .by = .{
            .sql = "SELECT min(v) AS low, max(v) AS high FROM " ++ F ++
                "ordered_budget.parquet' GROUP BY k ORDER BY low, high LIMIT 2",
            .answer =
            \\{"low":0,"high":0.6000000000000001}
            \\{"low":0,"high":0.6000000000000001}
            ,
            .rows = 10_000,
            .workers = 8,
            .tries = 10,
            .memory = 24 << 20,
        } },
        // They would be more than wait otherwise, but there is room for all. Each worker counts what it has when
        // it finds that out, about 1760 rows. On a busy machine one worker can do nearly all, and be the only one.
        // How many groups it has by then depends on its cache: with 192 KB or less, no rows of this query get here.
        .group_all_wait => .{ .by = .{
            .sql = "SELECT min(v) AS low, max(v) AS high FROM " ++ F ++
                "ordered_budget.parquet' GROUP BY k ORDER BY low, high LIMIT 2",
            .answer =
            \\{"low":0,"high":0.6000000000000001}
            \\{"low":0,"high":0.6000000000000001}
            ,
            .rows = 1000,
            .workers = 8,
            .tries = 10,
            .memory = 32 << 20,
        } },
        .group_spread => .{ .not_yet = "one group needs more rows than a worker's cache has room for, and no fixture has so many" },
        // What is worked out has no bits, and each key has one value.
        .group_drops_repeats => .{ .by = .{
            .sql = "SELECT k, count(DISTINCT i + 0) AS d, count(*) AS n FROM " ++ F ++
                "group_order.parquet' GROUP BY k ORDER BY d DESC, k LIMIT 2",
            .answer =
            \\{"k":"alpha","d":1,"n":2233}
            \\{"k":"beta","d":1,"n":1067}
            ,
            .rows = 10_000,
        } },
        // Four of five rows have the same key as the row before them.
        .group_drops_next => .{ .by = .{
            .sql = "SELECT count(DISTINCT s + 0) AS n FROM " ++ F ++ "skew_filter.parquet'",
            .answer =
            \\{"n":976}
            ,
            .rows = 25_000,
        } },
        .group_in_pieces => .{ .by = .{
            .sql = "SELECT k, count(*) AS n FROM " ++ F ++ "ordered_budget.parquet' GROUP BY k",
            .written = "SELECT right(k, 5) AS k, n FROM $ LIMIT 2 OFFSET 30000",
            .answer =
            \\{"k":"28719","n":4}
            \\{"k":"30428","n":4}
            ,
            .rows = 40_001,
            .workers = 3,
        } },
        // Half of the rows have the same key. Leave room to grow the lists without remap.
        .group_found_own => .{ .by = .{
            .sql = "SELECT count(*) AS n, min(k) AS low, max(k) AS high FROM " ++ F ++
                "topn_descending.parquet' GROUP BY CASE WHEN k % 2 = 0 THEN -1 ELSE k END ORDER BY n DESC, low LIMIT 2",
            .answer =
            \\{"n":50000,"low":0,"high":99998}
            \\{"n":1,"low":1,"high":1}
            ,
            .rows = 20_000,
            .memory = 10 << 20,
        } },
        // Four rows of each group follow one another.
        .group_sets_aside => .{ .by = .{
            .sql = "SELECT k // 4 AS g, count(*) AS n, sum(k) AS s, min(k) AS low, max(k) AS high FROM " ++ F ++
                "topn_descending.parquet' GROUP BY k // 4 ORDER BY s LIMIT 2",
            .answer =
            \\{"g":0,"n":4,"s":6,"low":0,"high":3}
            \\{"g":1,"n":4,"s":22,"low":4,"high":7}
            ,
            .rows = 8000,
            .memory = 8 << 20,
        } },
        // Nearly every key has a row of its own, and there isn't enough memory for all of them.
        .group_leaves_out => .{ .by = .{
            .sql = "SELECT t, count(*) AS n, min(u) AS a, max(u) AS b, min(s) AS c, max(s) AS d FROM " ++ F ++
                "census_topk.parquet' GROUP BY t ORDER BY n DESC, t LIMIT 2",
            .answer =
            \\{"t":1000000000,"n":5,"a":153397367155,"b":704581746135,"c":"key-000153397367155","d":"key-000704581746135"}
            \\{"t":1000000001,"n":5,"a":615404660079,"b":929695189342,"c":"key-000615404660079","d":"key-000929695189342"}
            ,
            .rows = 7500,
            .memory = 1 << 20,
        } },
        // As above, but there is room for the hashes of all rows. Each worker has so little for its groups that it asks
        // after one row group whether to read twice, and more than a third of its share is still to come.
        .cells_written => .{ .by = .{
            .sql = "SELECT t, count(*) AS n FROM " ++ F ++ "census_topk.parquet' GROUP BY t ORDER BY n DESC LIMIT 2",
            .answer =
            \\{"t":1000000000,"n":5}
            \\{"t":1000000003,"n":5}
            ,
            .rows = 7500,
            .workers = 5,
            .memory = 7 << 17,
        } },
        // The same for a key that comes as codes. Three of its values are there twice.
        .cells_by_code => .{ .by = .{
            .sql = "SELECT s, count(*) AS n FROM " ++ F ++ "census_dictionary_review.parquet' GROUP BY s ORDER BY n DESC LIMIT 4",
            .answer =
            \\{"s":"key-000054928607921","n":2}
            \\{"s":"key-000614365596921","n":2}
            \\{"s":"key-000010336399511","n":2}
            \\{"s":"key-000368403641522","n":1}
            ,
            .rows = 7500,
            .workers = 5,
            .memory = 7 << 17,
        } },
        .group_share_read => .{ .by = .{
            .sql = "SELECT k, sum(v) AS s FROM " ++ F ++ "repeat_keys.parquet' GROUP BY k ORDER BY s, k LIMIT 2",
            .answer =
            \\{"k":0,"s":0}
            \\{"k":1000,"s":0}
            ,
            .rows = 8000,
            .workers = 8,
        } },
        .distinct_shared => .{ .by = .{
            .sql = "SELECT count(DISTINCT k) AS n, sum(DISTINCT k) AS s, count(*) AS m FROM " ++ F ++
                "topn_descending.parquet'",
            .answer =
            \\{"n":100000,"s":4999950000,"m":100000}
            ,
            .rows = 100_000,
            .workers = 8,
        } },
        .flat_run, .flat_picked, .flat_by_code => .{ .by = .{
            .sql = switch (path) {
                .flat_run => "SELECT t + 1 AS j FROM " ++ F ++ "census_topk.parquet'",
                .flat_picked => "SELECT t + 1 AS j FROM " ++ F ++ "census_topk.parquet' WHERE u % 2 = 0",
                else => "SELECT i + 1 AS j FROM " ++ F ++ "group_order.parquet'",
            },
            .written = "SELECT count(*) AS n, sum(j) AS s FROM $",
            .answer = switch (path) {
                .flat_run => "{\"n\":8000,\"s\":489489218637}",
                .flat_picked => "{\"n\":3961,\"s\":231468134620}",
                else => "{\"n\":12000,\"s\":4592095}",
            },
            .rows = switch (path) {
                .flat_run => 8000,
                .flat_picked => 3000,
                else => 12_000,
            },
        } },
        // Both take what an earlier step has made: its groups, and the values that DISTINCT has had there.
        .group_of_groups, .group_of_values => .{ .by = .{
            .sql = "SELECT k, GROUPING(k, i) AS g, count(*) AS n, count(DISTINCT i % 7) AS d FROM " ++ F ++
                "group_order.parquet' GROUP BY ROLLUP (k, i) ORDER BY n DESC, k, g LIMIT 3",
            .answer =
            \\{"k":null,"g":3,"n":12000,"d":5}
            \\{"k":"mu","g":0,"n":3233,"d":1}
            \\{"k":"mu","g":1,"n":3233,"d":1}
            ,
            .rows = 10,
        } },
        // Nobody knows how many different keys there are, so the values wait for the others of their group.
        .distinct_waited => .{ .by = .{
            .sql = "SELECT v + 1 AS g, count(DISTINCT k) AS d, count(*) AS n FROM " ++ F ++
                "repeat_keys.parquet' GROUP BY g ORDER BY d DESC, g LIMIT 2",
            .answer =
            \\{"g":1,"d":8,"n":64}
            \\{"g":2,"d":8,"n":64}
            ,
            .rows = 64_000,
            .workers = 8,
        } },
        // The footers say that there are few groups, and few numbers for them.
        .distinct_bits => .{ .by = .{
            .sql = "SELECT k, count(DISTINCT i) AS d, sum(DISTINCT i) AS s FROM " ++ F ++
                "group_order.parquet' GROUP BY k ORDER BY d DESC, k LIMIT 2",
            .answer =
            \\{"k":"alpha","d":1,"s":498}
            \\{"k":"beta","d":1,"s":396}
            ,
            .rows = 12_000,
        } },
        // The bits of all groups are more than one worker of eight may have of its own.
        .distinct_bits_shared => .{ .by = .{
            .sql = "SELECT f, count(DISTINCT k) AS d, sum(DISTINCT k) AS s FROM " ++ F ++
                "count_certificate_dict.parquet' GROUP BY f ORDER BY d DESC, f LIMIT 3",
            .answer =
            \\{"f":null,"d":2712,"s":-77728592}
            \\{"f":-1,"d":1087,"s":-31110953}
            \\{"f":-2,"d":1086,"s":-31081450}
            ,
            .rows = 8000,
            .workers = 8,
        } },
        // Each value is new once in every row group.
        .distinct_marked => .{ .by = .{
            .sql = "SELECT count(DISTINCT k) AS n, sum(DISTINCT i) AS s FROM " ++ F ++ "group_order.parquet'",
            .answer =
            \\{"n":6,"s":2485}
            ,
            .rows = 12_000,
        } },
        .limit_passes_on => .{ .by = .{
            .sql = "SELECT id, s FROM " ++ F ++ "many_tiny.parquet' LIMIT 4 OFFSET 4",
            .answer =
            \\{"id":4,"s":"s4"}
            \\{"id":5,"s":"s5"}
            \\{"id":6,"s":"s6"}
            \\{"id":7,"s":"s7"}
            ,
            .rows = 4,
        } },
        // Rows wait where a worker is through with a row group before another is with an earlier one. That takes so many
        // rows that the first worker can't have them all read before the others begin.
        .limit_cuts_lanes, .limit_waits_whole => .{ .by = .{
            .sql = "SELECT k FROM " ++ F ++ "ordered_budget.parquet' LIMIT 2 OFFSET 150000",
            .answer =
            \\{"k":"abababababababababababababababababababababababababababababababababababababababababababababababababab23592"}
            \\{"k":"abababababababababababababababababababababababababababababababababababababababababababababababababab25301"}
            ,
            .rows = if (path == .limit_cuts_lanes) 2 else 1000,
            .workers = if (path == .limit_cuts_lanes) 1 else 8,
            .tries = if (path == .limit_cuts_lanes) 1 else 100,
        } },
        .limit_cuts_kept, .limit_waits_kept => .{ .by = .{
            .sql = "SELECT k FROM " ++ F ++ "ordered_budget.parquet' WHERE v % 3 <> 1 LIMIT 2 OFFSET 100000",
            .answer =
            \\{"k":"abababababababababababababababababababababababababababababababababababababababababababababababababab25301"}
            \\{"k":"abababababababababababababababababababababababababababababababababababababababababababababababababab27010"}
            ,
            .rows = if (path == .limit_cuts_kept) 2 else 100,
            .workers = if (path == .limit_cuts_kept) 1 else 8,
            .tries = if (path == .limit_cuts_kept) 1 else 100,
        } },
        // Over one column alone the reader asks for the entries of its dictionary, and nobody evaluates the rows.
        .eval_tile_vec => .{ .by = .{
            .sql = "SELECT count(*) AS n, sum(i) AS s FROM " ++ F ++ "group_order.parquet' WHERE i < 300 AND x > -1e300",
            .answer =
            \\{"n":3233,"s":643367}
            ,
            .rows = 12_000,
        } },
        .eval_tile_dict_subtree, .eval_tile_dict_single_code => .{ .by = .{
            .sql = "SELECT k, sum(i) AS s FROM " ++ F ++ "group_order.parquet' WHERE k = 'mu' OR (i < 0 AND i > 0) GROUP BY k",
            .answer =
            \\{"k":"mu","s":643367}
            ,
            .rows = 12_000,
        } },
        .eval_tile_dict_sparse => .{ .by = .{
            .sql = "SELECT s, sum(u) AS n FROM " ++ F ++
                "census_dictionary_review.parquet' WHERE u < 30000000000 AND (s LIKE '%7' OR (u < 0 AND u > 0)) GROUP BY s ORDER BY n, s LIMIT 2",
            .answer =
            \\{"s":"key-000000209948877","n":209948877}
            \\{"s":"key-000003371228187","n":3371228187}
            ,
            .rows = 8000,
        } },
        .eval_arith_checked_vec => .{ .by = .{
            .sql = "SELECT sum(u + t) AS s FROM " ++ F ++ "census_topk.parquet'",
            .answer =
            \\{"s":4000950964450304}
            ,
            .rows = 8000,
        } },
        .eval_arith_pure_vec => .{ .by = .{
            .sql = "SELECT sum(t / 2) AS s FROM " ++ F ++ "census_topk.parquet'",
            .answer =
            \\{"s":244744605318.5}
            ,
            .rows = 8000,
        } },
        .eval_arith_dict_lazy, .hash_each_value => .{ .by = .{
            .sql = "SELECT i, sum(i % 7 + length(k)) AS s FROM " ++ F ++ "group_order.parquet' GROUP BY i ORDER BY i LIMIT 2",
            .answer =
            \\{"i":199,"s":16165}
            \\{"i":396,"s":8536}
            ,
            .rows = if (path == .hash_each_value) 24 else 12_000,
        } },
        .eval_by_entry => .{ .by = .{
            .sql = "SELECT upper(k) AS u, sum(i % 7) AS s, max(k || '!') AS m FROM " ++ F ++
                "group_order.parquet' GROUP BY upper(k) ORDER BY u LIMIT 2",
            .answer =
            \\{"u":"ALPHA","s":2233,"m":"alpha!"}
            \\{"u":"BETA","s":4268,"m":"beta!"}
            ,
            .rows = 36_000,
        } },
        .sort_topk_bulk => .{ .by = .{
            .sql = "SELECT n, v FROM " ++ F ++ "topk_skew.parquet' ORDER BY n DESC, v LIMIT 3",
            .answer =
            \\{"n":9351,"v":"v18756"}
            \\{"n":9350,"v":"v06009"}
            \\{"n":9349,"v":"v04854"}
            ,
            .rows = 500,
        } },
        // 100,000 strictly descending rows in one row group: every 1,024-row chunk beats the top-3 cutoff and enters
        // `sort_topk_choose`, independent of worker order or any settled floor.
        .sort_topk_choose => .{ .by = .{
            .sql = "SELECT k FROM " ++ F ++ "topn_descending.parquet' ORDER BY k LIMIT 3",
            .answer =
            \\{"k":0}
            \\{"k":1}
            \\{"k":2}
            ,
            .rows = 90_000,
        } },
        // A block of the 2,048 rows in a row group goes by before there are keys to compare with.
        .sort_topk_dict => .{ .by = .{
            .sql = "SELECT l_returnflag, count(*) AS n FROM " ++ T ++
                "lineitem.parquet' GROUP BY l_returnflag ORDER BY l_returnflag DESC LIMIT 2",
            .answer =
            \\{"l_returnflag":"R","n":2000}
            \\{"l_returnflag":"N","n":2000}
            ,
            .rows = 1000,
            .also = .first_keys_only,
        } },
        .first_keys_only => .{ .by = .{
            .sql = "SELECT k, count(*) AS n FROM " ++ F ++ "topn_descending.parquet' GROUP BY k ORDER BY k LIMIT 2",
            .answer =
            \\{"k":0,"n":1}
            \\{"k":1,"n":1}
            ,
            .rows = 10_000,
        } },
        .order_dealt, .order_arranged => .{
            .by = .{
                // All rows are put in order, and then two of them are picked.
                .sql = "SELECT k, v FROM (SELECT k, v FROM " ++ F ++
                    "duckdb_v1_dictionary.parquet' ORDER BY v DESC, k) LIMIT 2 OFFSET 120049",
                .answer =
                \\{"k":80000000560,"v":2}
                \\{"k":81000000567,"v":2}
                ,
                .rows = 200_000,
                .workers = 8,
            },
        },
        .bar_passed, .bar_dropped => .{
            .by = .{
                // More rows than the step for a small LIMIT takes, and still few of all.
                .sql = "SELECT k, v FROM " ++ F ++ "duckdb_v1_dictionary.parquet' ORDER BY v DESC, k DESC LIMIT 2 OFFSET 7049",
                .answer =
                \\{"k":301000002107,"v":6}
                \\{"k":300000002100,"v":6}
                ,
                .rows = if (path == .bar_passed) 100_000 else 10_000,
            },
        },
        .kept_copied,
        .heads_dealt,
        .window_cut,
        .window_cut_by_value,
        .window_one_partition,
        .window_other_part,
        .window_part_taken,
        => .{
            .by = .{
                .sql = "SELECT sum(n) AS n, sum(s) AS s, sum(l) AS l FROM (SELECT row_number() OVER (ORDER BY k DESC, v) AS n, " ++
                    "sum(v) OVER (ORDER BY k DESC, v ROWS UNBOUNDED PRECEDING) AS s, lag(v) OVER (ORDER BY k DESC, v) AS l FROM " ++
                    F ++ "duckdb_v1_dictionary.parquet')",
                .answer =
                \\{"n":20000100000,"s":59925132350,"l":599694}
                ,
                .rows = switch (path) {
                    // Few rows are so close to a cut, and few pieces begin with a row of the one before.
                    .window_cut_by_value => 1000,
                    .window_other_part => 2,
                    .window_part_taken, .heads_dealt => 100_000,
                    else => 200_000,
                },
                .workers = 8,
            },
        },
        .kept_picked => .{ .by = .{
            .sql = "SELECT sum(r) AS r, sum(i * r) AS s FROM (SELECT i, rank() OVER (ORDER BY i DESC) AS r FROM " ++ F ++
                "group_order.parquet' WHERE i % 3 <> 1)",
            .answer =
            \\{"r":10806433,"s":4884219678}
            ,
            .rows = 5000,
        } },
        .kept_checked => .{ .not_yet = no_codes },
        .heads_compared => .{ .by = .{
            .sql = "SELECT s, r FROM (SELECT s, rank() OVER (ORDER BY s) AS r FROM " ++ F ++
                "census_topk.parquet') WHERE r IN (2, 4000) ORDER BY r",
            .answer =
            \\{"s":"key-000000050400654","r":2}
            \\{"s":"key-000501973393766","r":4000}
            ,
            .rows = 8000,
        } },
        .window_many_partitions => .{ .by = .{
            .sql = "SELECT sum(r) AS r, max(r) AS m FROM (SELECT rank() OVER (PARTITION BY k ORDER BY v) AS r FROM " ++ F ++
                "duckdb_v1_dictionary.parquet')",
            .answer =
            \\{"r":42200000,"m":451}
            ,
            .rows = 200_000,
        } },
        .window_taken_back, .window_new_middle => .{ .by = .{
            .sql = "SELECT sum(s) AS s, sum(m) AS m FROM (SELECT " ++
                "sum(v) OVER (ORDER BY k DESC, v ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS s, " ++
                "max(v) OVER (ORDER BY k DESC, v ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS m FROM " ++ F ++
                "duckdb_v1_dictionary.parquet')",
            .answer =
            \\{"s":5996730,"m":621246}
            ,
            .rows = if (path == .window_taken_back) 190_000 else 10_000,
            .workers = 8,
        } },
        // In the last days of a month a later time can be an earlier one a month before.
        .window_gone_back => .{ .by = .{
            .sql = "SELECT sum(n) AS n, sum(s) AS s, sum(m) AS m FROM (SELECT count(*) OVER " ++ a_month ++ " AS n, " ++
                "sum(v) OVER " ++ a_month ++ " AS s, min(v) OVER " ++ a_month ++ " AS m FROM (SELECT v, " ++
                "CASE v WHEN 0 THEN TIMESTAMP '2024-02-29 00:00:00' WHEN 1 THEN TIMESTAMP '2024-02-29 04:00:00' " ++
                "WHEN 2 THEN TIMESTAMP '2024-03-29 05:00:00' WHEN 3 THEN TIMESTAMP '2024-03-30 00:00:00' " ++
                "WHEN 4 THEN TIMESTAMP '2024-03-30 05:00:00' WHEN 5 THEN TIMESTAMP '2024-03-31 00:00:00' " ++
                "ELSE TIMESTAMP '2024-03-31 05:00:00' END AS due FROM " ++ F ++ "duckdb_v1_dictionary.parquet'))",
            .answer =
            \\{"n":17955105000,"s":43223280000,"m":171400}
            ,
            .rows = 50_000,
            .workers = 8,
        } },
        .join_by_number, .join_passes_on => .{ .by = .{
            .sql = "SELECT count(*) AS n, sum(o.o_custkey) AS s FROM " ++ T ++ "lineitem.parquet' l JOIN " ++ T ++
                "orders.parquet' o ON l.l_orderkey = o.o_orderkey",
            .answer =
            \\{"n":5628,"s":452826}
            ,
            .rows = 6000,
        } },
        .join_picks_few, .join_hands_on_codes => .{ .by = .{
            .sql = "SELECT count(*) AS n, sum(o.o_custkey) AS s FROM " ++ T ++ "lineitem.parquet' l JOIN " ++ T ++
                "orders.parquet' o ON l.l_orderkey = o.o_orderkey WHERE o.o_custkey < 20",
            .answer =
            \\{"n":671,"s":6707}
            ,
            .rows = 671,
        } },
        // A row can find more than one, or it would go by the entry.
        .join_by_code => .{ .by = .{
            .sql = "SELECT count(*) AS n FROM " ++ F ++ "mixed_text_join.parquet' AS m JOIN (SELECT k FROM " ++ F ++
                "mixed_text_dim.parquet' UNION ALL SELECT k FROM " ++ F ++ "mixed_text_dim.parquet') AS d ON m.k = d.k",
            .answer =
            \\{"n":40032}
            ,
            .rows = 10_000,
        } },
        .join_by_entry => .{ .by = .{
            .sql = "SELECT s.s_name AS name, count(*) AS n, sum(l.l_orderkey) AS k FROM " ++ T ++ "lineitem.parquet' l JOIN " ++ T ++
                "supplier.parquet' s ON l.l_suppkey = s.s_suppkey GROUP BY s.s_name ORDER BY n DESC, name LIMIT 2",
            .answer =
            \\{"name":"Supplier#10","n":273,"k":216518}
            \\{"name":"Supplier#12","n":273,"k":217406}
            ,
            .rows = 6000,
        } },
        .join_by_hash => .{ .by = .{
            .sql = "SELECT count(*) AS n FROM " ++ F ++ "group_order.parquet' a JOIN " ++ F ++
                "group_order.parquet' b ON a.x = b.x",
            .answer =
            \\{"n":12000}
            ,
            .rows = 12_000,
        } },
        .join_marks => .{ .by = .{
            .sql = "SELECT count(*) AS n FROM " ++ T ++ "orders.parquet' o WHERE NOT EXISTS (SELECT 1 FROM " ++ T ++
                "lineitem.parquet' l WHERE l.l_orderkey = o.o_orderkey AND l.l_suppkey > o.o_custkey)",
            .answer =
            \\{"n":1329}
            ,
            .rows = 6000,
        } },
        .join_pairs => .{ .by = .{
            .sql = "SELECT count(*) AS n FROM " ++ F ++ "mixed_codec.parquet' a JOIN " ++ F ++
                "many_tiny.parquet' m ON a.b = m.s",
            .answer =
            \\{"n":18610}
            ,
            .rows = 18_610,
        } },
        .join_sets_bits => .{ .by = .{
            .sql = "SELECT count(*) AS n FROM " ++ T ++ "orders.parquet' o WHERE EXISTS (SELECT 1 FROM " ++ T ++
                "lineitem.parquet' l WHERE l.l_orderkey = o.o_orderkey)",
            .answer =
            \\{"n":1500}
            ,
            .rows = 6000,
        } },
    };
}

pub fn answer(a: std.mem.Allocator, case: Case) ![]const u8 {
    const settings: Settings = .{ .workers = case.workers, .memory = case.memory, .all_workers = true };
    const what = case.written orelse return lines(a, case.sql, settings);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.Io.Threaded.global_single_threaded.io();
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try file(a, case.sql, settings) });
    const path = try std.fmt.allocPrint(a, "'{s}/a.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    const got = try lines(a, try std.mem.replaceOwned(u8, a, what, "$", path), .{});
    _ = try file(a, case.sql, settings); // the loops of the last query are the ones that count
    return got;
}

fn lines(a: std.mem.Allocator, sql: []const u8, settings: Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return std.mem.trimEnd(u8, out.written(), "\n");
}

fn file(a: std.mem.Allocator, sql: []const u8, settings: Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    const sink = try query.parquet.ParquetSink.init(t.allocator, q.schema(), q.parquetLayout());
    defer sink.deinit();
    _ = try q.run(t.allocator, sink.sink());
    return a.dupe(u8, sink.committed);
}

test "every fast loop is one that some query gets to, and the answer is right" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // The steps choose by the size of the cache too, so it is the same here on every machine.
    defer hw.test_l2 = null;
    hw.test_l2 = l2;
    var failed = false;
    for (std.enums.values(shapes.Path)) |path| {
        const case = switch (reached(path)) {
            .by => |case| case,
            .not_yet => continue,
        };
        for (0..case.tries) |_| {
            const got = answer(arena.allocator(), case) catch |err| @errorName(err);
            const enough = shapes.rowsBy(path) >= case.rows and shapes.rowsBy(case.also orelse path) >= case.rows;
            // The one that says why no query gets there has to go once a query does.
            for (std.enums.values(shapes.Path)) |other| if (reached(other) == .not_yet and shapes.rowsBy(other) > 0) {
                std.debug.print("{t} isn't out of reach any more: {s}\n", .{ other, case.sql });
                failed = true;
            };
            if (!std.mem.eql(u8, case.answer, got)) {
                std.debug.print("{s}\nshould be\n{s}\nand is\n{s}\n", .{ case.sql, case.answer, got });
                failed = true;
            } else if (enough) break;
        } else {
            std.debug.print("{t} takes only {d} rows of {s}\n", .{ path, shapes.rowsBy(path), case.sql });
            failed = true;
        }
    }
    try t.expect(!failed);
}

test "the only key is counted by its codes, whatever it is, and both reads ask for them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const twice = "census_dictionary_review.parquet"; // three of its keys have two rows
    for ([_]struct { key: []const u8, file: []const u8, rows: u64, answer: []const u8 }{
        .{ .key = "s", .file = twice, .rows = 8000, .answer =
        \\{"s":"key-000054928607921","n":2}
        \\{"s":"key-000614365596921","n":2}
        },
        .{ .key = "u", .file = twice, .rows = 8000, .answer =
        \\{"u":54928607921,"n":2}
        \\{"u":614365596921,"n":2}
        },
        .{ .key = "id", .file = "sql_hll_ms.parquet", .rows = 8193, .answer =
        \\{"id":0,"n":1}
        \\{"id":1,"n":1}
        },
    }) |case| {
        errdefer std.debug.print("by {s}\n", .{case.key});
        const form = "SELECT {0s}, count(*) AS n FROM " ++ F ++ "{1s}' GROUP BY {0s} ORDER BY n DESC LIMIT 2";
        const sql = try std.fmt.allocPrint(a, form, .{ case.key, case.file });
        // As for `.cells_written`: with more workers one row group is all that each reads, and nothing is left to save.
        const settings: Settings = .{ .workers = 5, .memory = 7 << 17, .all_workers = true };
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, settings, null, null);
        defer q.deinit();
        var counted: usize = 0;
        for (q.plan.attempts) |attempt| {
            for (attempt.steps) |step| {
                if (step.op == .cells) break;
            } else continue;
            counted += 1;
            for (attempt.steps) |step| if (step.op == .read) try t.expectEqual(.codes, step.op.read.mode);
        }
        try t.expectEqual(4, counted); // written by all workers, in cells by all, and then both by one
        shapes.forget();
        try t.expectEqualStrings(case.answer, try lines(a, sql, settings));
        try t.expectEqual(case.rows, shapes.rowsBy(.cells_by_code));
    }
}

test "an attempt that leaves out groups by HAVING is otherwise the one after it" {
    var k: [100_000]i64 = undefined;
    var v: [k.len]i64 = undefined;
    for (&k, &v, 0..) |*key, *value, i| {
        key.* = @intCast(i / 2 + 1);
        value.* = @intCast(@as(u64, i) *% 0x9E3779B97F4A7C15 >> 2);
    }
    const wanted = " GROUP BY k HAVING sum(v) > 5";
    for ([_]struct { sql: []const u8, none: bool = false }{
        .{ .sql = "SELECT k, sum(v) AS s FROM $x" ++ wanted },
        // With little memory both read the table twice.
        .{ .sql = "WITH c AS (SELECT k, v FROM $x) " ++
            "SELECT k, sum(v) AS s FROM c" ++ wanted ++ " UNION ALL SELECT max(v), 0 FROM c" },
        // For DISTINCT values the query can begin again already.
        .{ .sql = "SELECT count(*) AS n FROM (SELECT count(DISTINCT v) AS d FROM $x" ++ wanted ++ ") x", .none = true },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT k FROM $x" ++ wanted ++ ") a " ++
            "JOIN (SELECT k, count(DISTINCT v) AS d FROM $x GROUP BY k) b ON a.k = b.k", .none = true },
        // By two keys no row finds its group by the row before.
        .{ .sql = "SELECT k FROM $x GROUP BY k, v HAVING sum(v) > 5", .none = true },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.sql});
        var dir: files.Files = try .init(&.{.{ .name = "x", .k = &k, .v = &v }}, case.sql);
        defer dir.deinit();
        for ([_]?usize{ null, 2 << 20, 1 << 30 }) |memory| {
            var q: query.Query = undefined;
            try q.init(t.allocator, dir.sql, .{ .workers = 4, .memory = memory }, null, null);
            defer q.deinit();
            var found = false;
            for (q.plan.attempts, 0..) |*one, i| {
                for (one.steps) |step| {
                    if (step.op == .group and step.op.group.having != null) break;
                } else continue;
                try t.expect(!found);
                found = true;
                try t.expectEqual(i + 1, one.edges[0].target);
                try t.expectEqual(.proof, one.edges[0].reason);
                try t.expectEqual(one.reads_again, q.plan.attempts[i + 1].reads_again);
                try t.expect(sameButHaving(one, &q.plan.attempts[i + 1]));
            }
            try t.expectEqual(case.none, !found);
        }
    }
}
