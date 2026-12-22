//! A plan's answers against the established scan's, over files written here.
const std = @import("std");
const testing = std.testing;
const core_memory = @import("../memory.zig");
const encode = @import("../consumer/encode.zig");
const execute = @import("../scan/execute.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const integration = @import("../scan/integration_support.zig");
const metadata = @import("../parquet/metadata.zig");
const plan_mod = @import("plan.zig");
const run = @import("run.zig").run;
const scan_types = @import("../scan/types.zig");
const schema = @import("../schema.zig");
const streaming = @import("../writer/streaming.zig");
const test_support = @import("../scan/test_support.zig");

/// Full row groups: the writer gives a short one no dictionary, and a key without one is declined.
const rows = 16 * rg_rows;
const rg_rows = 700;

/// Columns: `a` and `b` are keys with few values, `a` and `u` may be NULL. `v` and `w` come as values, and `u` has a
/// dictionary in some row groups only. `d` is no integer.
fn writeFile(a: std.mem.Allocator, sorted: bool) ![]u8 {
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const key = try a.alloc(i64, rows);
    const key_defs = try a.alloc(u32, rows);
    const small = try a.alloc(i32, rows);
    const wide = try a.alloc(i64, rows);
    const few = try a.alloc(i32, rows);
    const maybe = try a.alloc(i64, rows);
    const maybe_defs = try a.alloc(u32, rows);
    const real = try a.alloc(f64, rows);
    for (0..rows) |i| {
        // Keys recur from row group to row group, or numbering them would not pay. Some only turn up late.
        const late: u32 = if (i / rg_rows % 5 == 4) 4 else 0;
        key[i] = @as(i64, if (sorted) @intCast(i / 50 % 20) else r.uintLessThan(u32, 20 + late)) * 1_000_003 - 7;
        key_defs[i] = @intFromBool(r.uintLessThan(u32, 12) != 0);
        small[i] = @as(i32, r.uintLessThan(u8, 9)) - 4;
        wide[i] = r.int(i64) >> 20;
        few[i] = r.uintLessThan(u8, 100);
        // The group of `small == 3` has no value of `u` at all.
        maybe[i] = @as(i64, r.uintLessThan(u32, 50)) << 40;
        maybe_defs[i] = @intFromBool(small[i] != 3 and r.uintLessThan(u32, 5) != 0);
        real[i] = @floatFromInt(few[i]);
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "a", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = key, .def_levels = key_defs, .max_def = 1 } } },
        .{ .name = "b", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = small } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = wide } } },
        .{ .name = "w", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = few } } },
        .{ .name = "u", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = maybe, .def_levels = maybe_defs, .max_def = 1 } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = real } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, rows, rg_rows, .SNAPPY, .{}, .{});
    return sink.buffer.items;
}

fn argsFor(
    a: std.mem.Allocator,
    bytes: []const u8,
    metas: []const schema.FileMetaData,
    q: Query,
    threads: usize,
) !scan_types.MultiAggArgs {
    const inputs = try a.dupe(scan_types.Input, &.{.{ .bytes = bytes, .name = "t" }});
    return test_support.makeArgs(a, .{
        .inputs = inputs,
        .metas = metas,
        .aggregate = q.calls,
        .group_by = q.keys,
        .filter = q.filter,
        .parallelism = threads,
        .min_bytes_per_worker = 1,
        .scan_all = q.scan_all,
        .result_order = q.order,
    });
}

const Query = struct {
    calls: []const u8,
    keys: []const u8,
    filter: ?[]const u8 = null,
    scan_all: bool = false,
    order: expr_ast.ResultOrder = .{},
};

test "a plan's answer is the established scan's, row for row" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const queries = [_]Query{
        .{ .keys = "b", .calls = "sum(v) AS s" },
        .{ .keys = "a", .calls = "sum(v) AS s" },
        .{ .keys = "a", .calls = "sum(v) AS s", .scan_all = true },
        .{ .keys = "a", .calls = "sum(u) AS s, count(*) AS n, sum(w) AS t, sum(v) AS x, sum(u) AS again" },
        .{ .keys = "b", .calls = "sum(u) AS s", .filter = "w >= 95" },
        .{ .keys = "a,b", .calls = "count(*) AS n", .filter = "w >= 95" },
        .{ .keys = "b,a", .calls = "count(*) AS n, sum(u) AS s", .filter = "w < 60" },
        .{ .keys = "a,b", .calls = "sum(v) AS s", .filter = "v > 0" },
        // No row, and rows of some row groups only.
        .{ .keys = "a,b", .calls = "count(*) AS n", .filter = "w > 200" },
        .{ .keys = "a", .calls = "sum(w) AS s", .filter = "a > 17000100" },
    };
    for ([_]bool{ false, true }) |sorted| {
        const bytes = try writeFile(a, sorted);
        const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
        for (queries) |q| for ([_]usize{ 1, 3, 8 }) |threads| {
            errdefer std.debug.print("{s} by {s} where {?s}, {d} threads\n", .{ q.calls, q.keys, q.filter, threads });
            var query_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer query_arena.deinit();
            const qa = query_arena.allocator();
            const args = try argsFor(qa, bytes, metas, q, threads);
            const want = try execute.runMultiAggregate(testing.allocator, qa, args);
            defer integration.freeResult(want);
            const outcome = try run(testing.allocator, qa, &args);
            const got = switch (outcome) {
                .answered => |r| r,
                .declined => |why| {
                    std.debug.print("declined: {t}\n", .{why});
                    return error.TestUnexpectedResult;
                },
                .not_proven => |err| return err,
            };
            defer integration.freeResult(got);
            try integration.expectSameAnswer(want, got);
            try testing.expectEqual(want.rows_in, got.rows_in);
            try testing.expectEqual(want.rows_scanned, got.rows_scanned);
            try testing.expectEqual(want.rows_matched, got.rows_matched);
            try testing.expectEqual(want.row_groups_in, got.row_groups_in);
            try testing.expectEqual(want.row_groups_pruned, got.row_groups_pruned);
            try testing.expectEqual(want.row_groups_full_match, got.row_groups_full_match);
            try testing.expectEqual(want.bytes_in, got.bytes_in);
            for (want.output.group_cols.?, got.output.group_cols.?) |w, g| try testing.expectEqualStrings(w, g);
            for (want.state.group_col_types.?, got.state.group_col_types.?) |w, g| try testing.expectEqualDeep(w, g);
            if (got.output.rowCount() > 0) try testing.expect(got.timings.core.paths.has(.numbered_tiles));
        };
    }
}

test "a query the plan is not for is declined by name" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const bytes = try writeFile(a, false);
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    const cases = [_]struct { q: Query, threads: usize = 2, why: plan_mod.Decline }{
        .{ .q = .{ .keys = "b", .calls = "count(*) AS n" }, .why = .lone_count },
        .{ .q = .{ .keys = "b", .calls = "min(v) AS m" }, .why = .calls },
        .{ .q = .{ .keys = "b", .calls = "sum(d) AS s" }, .why = .calls },
        .{ .q = .{ .keys = "b", .calls = "sum(v + 1) AS s" }, .why = .calls },
        .{ .q = .{ .keys = "b", .calls = "sum(v) FILTER (WHERE w > 5) AS s" }, .why = .calls },
        .{ .q = .{ .keys = "d", .calls = "sum(v) AS s" }, .why = .keys },
        .{ .q = .{ .keys = "a,b,w", .calls = "sum(v) AS s" }, .why = .keys },
        .{ .q = .{ .keys = "v", .calls = "sum(w) AS s" }, .why = .not_all_coded },
        .{ .q = .{ .keys = "b", .calls = "sum(v) AS s", .order = .{ .limit = 3 } }, .why = .result },
        // More tables to merge than dictionary entries to read.
        .{ .q = .{ .keys = "a", .calls = "sum(v) AS s" }, .threads = 16, .why = .too_many_keys },
    };
    for (cases) |c| {
        errdefer std.debug.print("{s} by {s}\n", .{ c.q.calls, c.q.keys });
        const args = try argsFor(a, bytes, metas, c.q, c.threads);
        const outcome = try run(testing.allocator, a, &args);
        if (outcome == .answered) integration.freeResult(outcome.answered);
        try testing.expect(outcome == .declined);
        try testing.expectEqual(c.why, outcome.declined);
    }
}

test "a total past what the footers promised ends the attempt, and gives back what it held" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n = 512;
    const key = try a.alloc(i32, n);
    const big = try a.alloc(i64, n);
    for (key, big, 0..) |*k, *b, i| {
        k.* = @intCast(i % 3);
        b.* = std.math.maxInt(i64) - @as(i64, @intCast(i * 1000));
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = key } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = big } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, n, n, .SNAPPY, .{}, .{});
    const bytes = sink.buffer.items;
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    const q: Query = .{ .keys = "k", .calls = "sum(v) AS s" };

    // As the file is, its statistics call for the wider total, and that holds the sum.
    var ledger: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    var args = try argsFor(a, bytes, metas, q, 1);
    args.ledger = &ledger;
    const want = try execute.runMultiAggregate(testing.allocator, a, args);
    defer integration.freeResult(want);
    const before = ledger.used.load(.monotonic);
    {
        const outcome = try run(testing.allocator, a, &args);
        defer integration.freeResult(outcome.answered);
        try integration.expectSameAnswer(want, outcome.answered);
    }
    // Statistics that are not true.
    const st = &metas[0].row_groups.items[0].columns.items[1].meta_data.?.statistics.?;
    inline for (.{ "min", "max", "min_value", "max_value" }) |f| if (@field(st, f) != null) {
        @field(st, f) = try a.dupe(u8, std.mem.asBytes(&std.mem.nativeToLittle(i64, 1)));
    };
    const used = ledger.used.load(.monotonic);
    const outcome = try run(testing.allocator, a, &args);
    try testing.expectEqual(error.NotProven, outcome.not_proven);
    try testing.expectEqual(used, ledger.used.load(.monotonic));
    try testing.expect(used >= before);
}

test "a plan without room for its tables is declined before it reads a row" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const bytes = try writeFile(a, false);
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    var args = try argsFor(a, bytes, metas, .{ .keys = "a,b", .calls = "sum(v) AS s" }, 2);
    var ledger: core_memory.SharedBudget = .{ .limit = 8 << 10 };
    args.ledger = &ledger;
    const outcome = try run(testing.allocator, a, &args);
    try testing.expect(outcome == .declined);
    try testing.expectEqual(0, ledger.used.load(.monotonic));
}
