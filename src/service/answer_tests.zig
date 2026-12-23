//! The same requests on both engines: what a program gets back doesn't show which one it was.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const spine = @import("zpq").spine;

const f = "'ci/fixtures/parquet/nullable_mix.parquet'";
const k = "'ci/fixtures/parquet/group_order.parquet'";

fn ask(a: std.mem.Allocator, pool: *service.PersistentPool, engine: [*:0]const u8, body: []const u8) ![]u8 {
    const env = [1:null]?[*:0]const u8{engine};
    return service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, pool, null);
}

test "a SQL request gets the same response from both engines" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_][]const u8{
        "{\"sql\":\"SELECT id, a, b, g FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT id FROM " ++ f ++ " WHERE id < 0\"}",
        "{\"sql\":\"SELECT count(*) AS n FROM " ++ f ++ "\",\"parallelism\":3}",
        "{\"sql\":\"SELECT CAST(id AS DECIMAL(9,2)) AS d, id, CAST(b AS DECIMAL(20,3)) AS \\\"e \\\\\\\"f\\\" FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT k, count(*) AS n FROM " ++ k ++ " GROUP BY k ORDER BY k\",\"scan_all\":true}",
        "{\"sql\":\"SELECT i, count(*) AS n FROM " ++ k ++ " GROUP BY i ORDER BY i\",\"max_memory\":\"32MB\",\"parallelism\":4}",
        "{\"sql\":\"SELECT k FROM " ++ k ++ "\",\"max_result_bytes\":1000}",
        "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\"}",
        "{\"sql\":\"SELECT\"}",
        "{\"sql\":\"SELECT 1; SELECT 2\"}",
    }) |body| {
        const today = try ask(a, &pool, "ZPQ_ENGINE=today", body);
        const new = try ask(a, &pool, "ZPQ_ENGINE=spine", body);
        errdefer std.debug.print("{s}\n", .{body});
        try t.expectEqualStrings(today, new);
    }
}

test "what the new engine can't do of a request is refused by name" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_][2][]const u8{
        .{ "{\"sql\":\"SELECT id FROM " ++ f ++ "\",\"trust_stats\":true}", "\"message\":\"The option trust-stats can't be run here yet\"}" },
        .{ "{\"sql\":\"SELECT id FROM " ++ f ++ "\",\"profile\":true}", "\"message\":\"The option profile can't be run here yet\"}" },
        .{ "{\"inputs\":[\"a.parquet\"],\"aggregate\":\"count(*)\"}", "\"message\":\"A request without SQL can't be run here yet\"}" },
    }) |case| {
        const got = try ask(a, &pool, "ZPQ_ENGINE=spine", case[0]);
        try t.expectStringStartsWith(got, "{\"error\":\"engine\",\"reason\":\"UnsupportedQuery\"");
        errdefer std.debug.print("{s}\n", .{got});
        try t.expect(std.mem.indexOf(u8, got, case[1]) != null);
    }
    // One gap, one name: a part of an aggregate isn't also a request without SQL.
    const part = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"a\"],\"aggregate\":\"count(*) AS n\"}}";
    try t.expect(std.mem.indexOf(u8, try ask(a, &pool, "ZPQ_ENGINE=spine", part), "for a part of an aggregate can't") != null);
    const unknown = try ask(a, &pool, "ZPQ_ENGINE=other", "{\"sql\":\"SELECT id FROM " ++ f ++ "\"}");
    try t.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"UnknownEngine\"}", unknown);
}

/// The columns of an answer by name, and how many rows there are.
const Taken = struct {
    arena: std.mem.Allocator,
    names: []const u8 = "",
    rows: usize = 0,

    fn columns(taken: *Taken) service.Columns {
        return .{ .today = undefined, .spine = .{ .ctx = taken, .schema = begin, .batch = more } };
    }

    fn begin(ctx: *anyopaque, schema: spine.contract.Schema) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        var names: std.ArrayList([]const u8) = .empty;
        for (schema) |field| try names.append(taken.arena, field.name);
        taken.names = try std.mem.join(taken.arena, " ", names.items);
    }

    fn more(ctx: *anyopaque, batch: spine.arrow.Batch) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        taken.rows += batch.rows;
    }
};

test "the new engine answers in columns without SQL too" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
    const input = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"]";
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ "}", "SELECT * FROM " ++ f, "" },
        .{ ",\"columns\":[\"b\",\"id\"],\"filter\":\"id > 3\"}", "SELECT id, b FROM " ++ f ++ " WHERE id > 3", "id b" },
        .{ ",\"select\":\"id, id + 1 AS next\"}", "SELECT id, id + 1 AS next FROM " ++ f, "id next" },
        .{ ",\"group_by\":\"g\",\"aggregate\":\"count(*) AS n\"}", "SELECT g, count(*) AS n FROM " ++ f ++ " GROUP BY g", "g n" },
        .{ ",\"aggregate\":\"count(*) AS n\"}", "SELECT count(*) AS n FROM " ++ f, "n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var got: [2]Taken = @splat(.{ .arena = a });
        const by_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"{s}\"}}", .{case[1]});
        for ([_][]const u8{ by_sql, try std.mem.concat(a, u8, &.{ input, case[0] }) }, &got) |body, *taken|
            try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool, null, null, taken.columns()));
        try t.expect(got[0].rows > 0);
        try t.expectEqualDeep(got[0], got[1]);
        if (case[2].len > 0) try t.expectEqualStrings(case[2], got[1].names);
    }
}
