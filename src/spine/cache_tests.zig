//! How large a machine's caches are may change how long an answer takes, but nothing in it: not the order of rows that
//! nobody asked for, not the last bits of a sum of doubles, and not whether a query fits into its memory.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const hw = @import("../core/hw.zig");

const F = "'ci/fixtures/parquet/";

/// Of 160,000 rows with 40,001 keys, each a text of about a hundred bytes; and of a few values in many rows.
const queries = [_][]const u8{
    "SELECT k, sum(v) AS s, avg(v * 0.1) AS m, count(*) AS n FROM " ++ F ++ "ordered_budget.parquet' GROUP BY k",
    "SELECT k, sum(v * 0.1) AS s FROM " ++ F ++ "ordered_budget.parquet' GROUP BY k ORDER BY s DESC LIMIT 300",
    "SELECT sum(s) AS s, min(m) AS m, count(*) AS n FROM (SELECT k, sum(v * 0.1) AS s, max(v) AS m FROM " ++ F ++
        "ordered_budget.parquet' GROUP BY k)",
    "SELECT DISTINCT k FROM " ++ F ++ "ordered_budget.parquet'",
    "SELECT v, count(DISTINCT k) AS n FROM " ++ F ++ "ordered_budget.parquet' GROUP BY v",
    "SELECT v, count(DISTINCT k) AS n, count(*) AS m FROM " ++ F ++ "ordered_budget.parquet' GROUP BY v",
    "SELECT count(DISTINCT k) AS n, sum(DISTINCT i) AS s, sum(DISTINCT i * 0.1) AS d FROM " ++ F ++
        "group_order.parquet'",
    "SELECT k, count(DISTINCT i) AS n, sum(i * 0.1) AS s FROM " ++ F ++ "group_order.parquet' GROUP BY k",
    "SELECT k, i, count(*) AS n, sum(i * 0.1) AS s FROM " ++ F ++ "group_order.parquet' GROUP BY k, i",
};

const machines = [_]struct { []const u8, hw.Cpu }{
    .{ "a typical one", hw.test_x86_typical },
    .{ "a very small cache", of(1 << 10, 8 << 10, 64 << 10) },
    .{ "a very large one", of(1 << 20, 256 << 20, 4 << 30) },
    .{ "nobody knows", .{} },
};

fn of(l1d: usize, l2: usize, l3: usize) hw.Cpu {
    return .{
        .l1d = .{ .bytes = l1d, .line_bytes = 64, .max_sharing = 1 },
        .l2 = .{ .bytes = l2, .line_bytes = 64, .max_sharing = 1 },
        .l3 = .{ .bytes = l3, .line_bytes = 64, .max_sharing = 1 },
    };
}

fn answer(a: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "spine: an answer has the same bytes whatever the machine's caches are" {
    // Of this thread, on which steps are started. That is where they ask.
    defer hw.test_cpu = null;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (queries) |sql| {
        _ = arena.reset(.retain_capacity);
        var want: ?[]const u8 = null;
        for (machines) |machine| for ([_]usize{ 1, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
            errdefer std.debug.print("{s}\n{s}, {d} workers, {?d} bytes\n", .{ sql, machine[0], workers, memory });
            hw.test_cpu = machine[1];
            const got = try answer(arena.allocator(), sql, workers, memory);
            try t.expect(got.len > 0);
            try t.expectEqualStrings(want orelse got, got);
            want = want orelse got;
        };
    }
}

/// Whether there is an answer within the memory. Nothing else may go wrong.
fn fits(sql: []const u8, workers: usize, memory: usize) !bool {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    _ = answer(arena.allocator(), sql, workers, memory) catch |err| return switch (err) {
        error.ExceededMemoryBudget => false,
        else => err,
    };
    return true;
}

test "spine: a query that just fits into its memory does so whatever the caches are, and so does one that just doesn't" {
    defer hw.test_cpu = null;
    const a = t.allocator;
    // Groups of some hundred bytes, more of them than there is room for. In the order they appear all have to be there at
    // once. For a sort they needn't be, but what one attempt can do without must not decide.
    var wide: std.Io.Writer.Allocating = .init(a);
    defer wide.deinit();
    try wide.writer.writeAll("SELECT k");
    // Each needs a total of its own, unlike sums of k + n.
    for (2..32) |n| try wide.writer.print(", sum(k * {d}) AS s{d}", .{ n, n });
    try wide.writer.writeAll(" FROM " ++ F ++ "topn_descending.parquet' WHERE k < ");
    const Many = struct {
        sql: []const u8,
        then: []const u8,
        fn at(many: @This(), n: usize, workers: usize) !bool {
            const sql = try std.fmt.allocPrint(a, "{s}{d} GROUP BY k{s}", .{ many.sql, n * 500, many.then });
            defer a.free(sql);
            return !try fits(sql, workers, 40 << 20);
        }
    };
    try expectEdge(Many{ .sql = wide.written(), .then = "" }, 0, 200);
    try expectEdge(Many{ .sql = wide.written(), .then = " ORDER BY s2 DESC LIMIT 10" }, 0, 200);
    // Values that are told apart by their codes, for which there are marks by the size of the cache.
    const Few = struct {
        fn at(_: @This(), n: usize, workers: usize) !bool {
            const sql = "SELECT k, count(DISTINCT v) AS n, count(*) AS m FROM " ++ F ++ "repeat_keys.parquet' GROUP BY k";
            return fits(sql, workers, n * (4 << 10));
        }
    };
    try expectEdge(Few{}, 0, 40 << 8);
}

/// `of.at(n)` is false for `least` and true for `most`. It has to turn at the same `n` on all machines.
fn expectEdge(of_n: anytype, least: usize, most: usize) !void {
    hw.test_cpu = hw.test_x86_typical;
    var low = least;
    var high = most;
    try t.expect(!try of_n.at(low, 1) and try of_n.at(high, 1));
    while (high - low > 1) {
        const middle = low + (high - low) / 2;
        if (try of_n.at(middle, 1)) high = middle else low = middle;
    }
    for (machines) |machine| for ([_]usize{ 1, 8 }) |workers| {
        errdefer std.debug.print("{s}, {d} workers: turns at {d} on a typical one\n", .{ machine[0], workers, high });
        hw.test_cpu = machine[1];
        try t.expect(!try of_n.at(low, workers));
        try t.expect(try of_n.at(high, workers));
    };
}
