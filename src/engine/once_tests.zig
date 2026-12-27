//! Calls that take each value of a group once go over groups themselves, those of the keys and the value. They say the
//! same as beside a call that takes every row, where a set for each group finds out which values are new. And every call
//! says the same if several workers have a part of each group.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");

const from = " FROM 'ci/fixtures/parquet/group_order.parquet'";

const Case = struct {
    keys: []const []const u8 = &.{},
    calls: []const []const u8,
    where: []const u8 = "",
    /// What comes after GROUP BY.
    after: []const u8 = "",
};

const cases = [_]Case{
    .{ .calls = &.{"count(DISTINCT i)"} },
    .{ .calls = &.{ "count(DISTINCT x)", "sum(DISTINCT x)", "avg(DISTINCT x)" } },
    .{ .calls = &.{ "count(DISTINCT k)", "min(k)", "max(DISTINCT k)" } },
    // No row, only NULLs, and few of them.
    .{ .calls = &.{ "count(DISTINCT i)", "sum(DISTINCT i)" }, .where = " WHERE i < -1000000" },
    .{ .calls = &.{ "count(DISTINCT " ++ nothing ++ ")", "max(" ++ nothing ++ ")" } },
    .{ .keys = &.{"k"}, .calls = &.{ "count(DISTINCT " ++ some ++ ")", "sum(DISTINCT " ++ some ++ ")", "min(" ++ some ++ ")" } },
    // In the order the groups appear in.
    .{ .keys = &.{"k"}, .calls = &.{"count(DISTINCT i)"} },
    .{ .keys = &.{"i"}, .calls = &.{"count(DISTINCT k)"} },
    .{ .keys = &.{"i"}, .calls = &.{ "count(DISTINCT x)", "sum(DISTINCT x)" }, .after = " LIMIT 17" },
    .{ .keys = &.{ "i % 5", "k" }, .calls = &.{ "count(DISTINCT x)", "max(x)" } },
    .{ .keys = &.{ "k", "i" }, .calls = &.{ "count(DISTINCT CAST(i AS DECIMAL(30, 2)))", "avg(DISTINCT CAST(i AS DECIMAL(30, 2)))" } },
    // Groups that are the same in all that is sorted by, and in another order than they appear in.
    .{ .keys = &.{"i"}, .calls = &.{"count(DISTINCT k)"}, .after = " HAVING count(DISTINCT k) < 9 ORDER BY 2 DESC LIMIT 9" },
    .{ .keys = &.{"i"}, .calls = &.{"count(DISTINCT k)"}, .after = " ORDER BY 2 DESC" },
    .{ .keys = &.{"i"}, .calls = &.{"count(DISTINCT k)"}, .after = " ORDER BY 2 DESC, 1 LIMIT 40" },
    // As a key both zeros are one, but the smallest value is the negative one.
    .{ .calls = &.{ "count(DISTINCT " ++ zeros ++ ")", "min(" ++ zeros ++ ")", "max(" ++ zeros ++ ")" } },
    .{ .calls = &.{"sum(DISTINCT " ++ zeros ++ ")"} },
};
const nothing = "CASE WHEN i < -1000000 THEN i END";
const some = "CASE WHEN i % 3 > 0 THEN i % 50 END";
const zeros = "CASE WHEN i % 2 = 0 THEN 0.0 * x ELSE -0.0 * x END";

fn answer(a: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "engine: calls over the different values alone say the same as beside a call over all rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for (cases) |case| {
        const by = if (case.keys.len > 0) try std.mem.concat(a, u8, &.{ " GROUP BY ", try std.mem.join(a, ", ", case.keys) }) else "";
        var list: std.Io.Writer.Allocating = .init(a);
        var names: std.Io.Writer.Allocating = .init(a);
        for (case.keys, 0..) |key, i| try list.writer.print("{s}{s} AS key{d}", .{ if (i > 0) ", " else "", key, i });
        for (case.calls, 0..) |call, i| {
            const comma = if (i + case.keys.len > 0) ", " else "";
            try list.writer.print("{s}{s} AS call{d}", .{ comma, call, i });
        }
        for (case.keys, 0..) |_, i| try names.writer.print("{s}key{d}", .{ if (i > 0) ", " else "", i });
        for (case.calls, 0..) |_, i| try names.writer.print("{s}call{d}", .{ if (i + case.keys.len > 0) ", " else "", i });
        const short = try std.mem.concat(a, u8, &.{ "SELECT ", list.written(), from, case.where, by, case.after });
        const long = try std.mem.concat(a, u8, &.{
            "SELECT ", names.written(), " FROM (SELECT ", list.written(), ", count(*) AS every", from, case.where, by, case.after, ")",
        });
        errdefer std.debug.print("{s}\n{s}\n", .{ short, long });
        const want = try answer(a, long, 1, null);
        try t.expect(want.len > 0);
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
            try t.expectEqualStrings(want, try answer(a, short, workers, memory));
            try t.expectEqualStrings(want, try answer(a, long, workers, memory));
        };
    }
}

test "engine: every kind of call over groups says the same, whoever puts a group together" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Each by itself: what one of them needs once the last row is in would hide that another needs it too.
    for ([_][]const u8{
        "count(*)",                     "count(" ++ some ++ ")",           "count(DISTINCT x)",                  "sum(i)",
        "sum(x)",                       "sum(CAST(i AS DECIMAL(30, 2)))",  "avg(i)",                             "avg(CAST(i AS DECIMAL(9, 2)))",
        "min(i)",                       "max(k)",                          "min(CAST(k AS VARCHAR))",            "max(x)",
        "median(i)",                    "median(x)",                       "quantile_cont(i, 0.9)",              "quantile_cont(CAST(i AS DOUBLE), 0.5)",
        "var_samp(i)",                  "var_pop(x)",                      "stddev_samp(i)",                     "stddev_pop(x)",
        "arg_min(i, x)",                "arg_max(k, i)",                   "approx_count_distinct(i)",           "string_agg(CAST(k AS VARCHAR), '-')",
        "sum(i) FILTER (WHERE i > 40)", "median(i) FILTER (WHERE i > 40)", "quantile_cont(" ++ some ++ ", 0.1)",
    }) |call| for ([_][]const u8{ "k", "i" }) |key| {
        const groups = try std.mem.concat(a, u8, &.{ "SELECT ", key, " AS key, ", call, " AS call", from, " GROUP BY 1" });
        for ([_][]const []const u8{
            &.{groups},
            &.{ groups, " ORDER BY 1" },
            &.{ "SELECT count(*) AS n, min(call) AS least, max(call) AS most FROM (", groups, ")" },
        }) |parts| {
            const sql = try std.mem.concat(a, u8, parts);
            errdefer std.debug.print("{s}\n", .{sql});
            const want = try answer(a, sql, 1, null);
            try t.expect(want.len > 0);
            for ([_]usize{ 3, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
                try t.expectEqualStrings(want, try answer(a, sql, workers, memory));
            };
        }
    };
}
