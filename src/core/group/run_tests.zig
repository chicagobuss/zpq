//! A plan's answers against the established scan's, over files written here.
const std = @import("std");
const testing = std.testing;
const core_memory = @import("../memory.zig");
const Diag = @import("../diag.zig").Diag;
const encode = @import("../consumer/encode.zig");
const execute = @import("../scan/execute.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const integration = @import("../scan/integration_support.zig");
const metadata = @import("../parquet/metadata.zig");
const MergedSlot = @import("../scan/count_cut.zig").MergedSlot;
const plan_mod = @import("plan.zig");
const run_mod = @import("run.zig");
const run = run_mod.run;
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

/// The plan answers the query, row for row and count for count as the established scan does.
fn expectEstablished(bytes: []const u8, metas: []const schema.FileMetaData, q: Query, threads: usize) !void {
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
}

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
            try expectEstablished(bytes, metas, q, threads);
        };
    }
}

test "rows that come as values, for a filter skips pages, have the numbers of their codes" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // `f` counts the rows of a row group, so a page of it tells which rows it holds, and `k` has several pages too.
    // `k` is spread over all of INT64; `f` is so narrow that its values are codes of their own for other folds.
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/filtered_records_indexed.parquet", a);
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    for ([_][]const u8{ "f >= 0", "f < 200", "f >= 200", "f >= 600 AND f < 640", "f > 5000" }) |filter| {
        for ([_]usize{ 1, 3, 8 }) |threads| {
            for ([_][]const u8{ "k", "f" }) |key| {
                const q: Query = .{ .keys = key, .calls = "sum(f) AS s, count(*) AS n", .filter = filter };
                errdefer std.debug.print("by {s} where {s}, {d} threads\n", .{ key, filter, threads });
                try expectEstablished(bytes, metas, q, threads);
            }
        }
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

test "a plan draws all that it holds, the merge's part too, before it reads a row" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // So many groups that their list and what sorts it are far more than what nobody counts. Two keys, whose
    // dictionaries stay small: those have a limit of their own.
    const groups = 100 * 200;
    const n = 6 * groups;
    const x = try a.alloc(i32, n);
    const y = try a.alloc(i32, n);
    const value = try a.alloc(i64, n);
    for (x, y, value, 0..) |*k, *l, *v, i| {
        k.* = @intCast(i % 100);
        l.* = @intCast(i / 100 % 200);
        v.* = @intCast(i);
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "x", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = x } } },
        .{ .name = "y", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = y } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = value } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, n, groups, .SNAPPY, .{}, .{});
    const bytes = sink.buffer.items;
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    for ([_]usize{ 1, 3 }) |threads| {
        errdefer std.debug.print("{d} threads\n", .{threads});
        var query_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer query_arena.deinit();
        const qa = query_arena.allocator();
        var args = try argsFor(qa, bytes, metas, .{ .keys = "x, y", .calls = "sum(v) AS s" }, threads);
        var ledger: core_memory.SharedBudget = .{ .limit = 1 << 30 };
        args.ledger = &ledger;
        const plan = (try run_mod.explain(testing.allocator, qa, &args)).?;
        try testing.expectEqual(0, ledger.used.load(.monotonic));
        const domain = ledger.peak.load(.monotonic);
        try testing.expectEqual(null, plan.max_input_reads);

        // What it asks the allocator for never passes what it drew, but for the workers' and the answer's few names.
        var asked: core_memory.SharedBudget = .{ .limit = 1 << 30 };
        var counted: core_memory.Charged = .{ .child = testing.allocator, .budget = &asked };
        ledger.peak.store(0, .monotonic);
        const outcome = try run(counted.allocator(), qa, &args);
        var got = outcome.answered;
        try testing.expectEqual(groups, got.output.rowCount());
        got.output.deinit(counted.allocator());
        try testing.expect(asked.peak.load(.monotonic) <= ledger.peak.load(.monotonic) + (256 << 10));

        // Room for the keys' values and the tables is not enough: the merge's part is asked for with them.
        const list = groups * @sizeOf(MergedSlot);
        var tight: core_memory.SharedBudget = .{ .limit = domain + plan.state_bytes - list };
        args.ledger = &tight;
        try testing.expectEqual(plan_mod.Decline.memory, (try run(testing.allocator, qa, &args)).declined);
        try testing.expectEqual(0, tight.used.load(.monotonic));
    }
}

test "a page that cannot be read ends the query, as and where the established scan says" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const good = try writeFile(a, false);
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, good)});
    const Fault = struct { rg: usize, column: usize };
    const cases = [_][]const Fault{
        &.{.{ .rg = 1, .column = 2 }},
        &.{ .{ .rg = 9, .column = 2 }, .{ .rg = 4, .column = 4 } },
        &.{ .{ .rg = 6, .column = 0 }, .{ .rg = 6, .column = 2 } },
    };
    for (cases) |faults| {
        const bytes = try a.dupe(u8, good);
        for (faults) |f| {
            const cm = &metas[0].row_groups.items[f.rg].columns.items[f.column].meta_data.?;
            bytes[@intCast(cm.data_page_offset)] = 0;
        }
        for ([_]usize{ 1, 3, 8 }) |threads| {
            errdefer std.debug.print("row group {d}, column {d}, {d} threads\n", .{ faults[0].rg, faults[0].column, threads });
            var query_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer query_arena.deinit();
            const qa = query_arena.allocator();
            var args = try argsFor(qa, bytes, metas, .{ .keys = "a", .calls = "sum(v) AS s, sum(u) AS t" }, threads);
            var want: Diag = .{};
            args.diag = &want;
            const err = if (execute.runMultiAggregate(testing.allocator, qa, args)) |_| return error.TestUnexpectedResult else |e| e;
            var got: Diag = .{};
            args.diag = &got;
            var ledger: core_memory.SharedBudget = .{ .limit = 1 << 30 };
            args.ledger = &ledger;
            try testing.expectError(err, run(testing.allocator, qa, &args));
            try testing.expectEqual(0, ledger.used.load(.monotonic));
            try expectSamePlace(&want, &got);
        }
    }
}

fn expectSamePlace(want: *const Diag, got: *const Diag) !void {
    try testing.expectEqualStrings(want.column.get(), got.column.get());
    const w = want.detail.decode;
    const g = got.detail.decode;
    try testing.expectEqualStrings(w.column.get(), g.column.get());
    const parts = @typeInfo(@TypeOf(w)).@"struct";
    inline for (parts.field_names, parts.field_types) |name, T| if (T != @TypeOf(w.column))
        try testing.expectEqualDeep(@field(w, name), @field(g, name));
    try testing.expectEqualDeep(want.input, got.input);
}

test "a page that cannot be read is named even where no memory is left to look for it" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const bytes = try writeFile(a, false);
    const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, bytes)});
    const cm = &metas[0].row_groups.items[11].columns.items[2].meta_data.?;
    bytes[@intCast(cm.data_page_offset)] = 0;
    var args = try argsFor(a, bytes, metas, .{ .keys = "a", .calls = "sum(v) AS s" }, 4);
    var want: Diag = .{};
    args.diag = &want;
    const err = if (execute.runMultiAggregate(testing.allocator, a, args)) |_|
        return error.TestUnexpectedResult
    else |e|
        e;
    // Refuse the query's arena one thing after another, up to where it gets all that it asks for.
    var met: usize = 0;
    var at: usize = 0;
    while (true) : (at += 1) {
        errdefer std.debug.print("from allocation {d} on\n", .{at});
        var query_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer query_arena.deinit();
        var refusing: std.testing.FailingAllocator = .init(query_arena.allocator(), .{ .fail_index = at });
        var got: Diag = .{};
        args.diag = &got;
        const e = if (run(testing.allocator, refusing.allocator(), &args)) |_|
            return error.TestUnexpectedResult
        else |e|
            e;
        if (e != error.OutOfMemory) {
            try testing.expectEqual(err, e);
            try expectSamePlace(&want, &got);
            met += 1;
        }
        if (!refusing.has_induced_failure) break;
    }
    // The last had all, and at least one before it had none for this.
    try testing.expect(met > 1);
}

test "what a plan lists for each row group is drawn, and none of it is left with the query" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // The writer makes no dictionary for fewer than 64 values.
    const per = 80;
    // What is left in the query's arena, and what stays drawn, which is the answer alone.
    var left: [2][2][2]usize = undefined;
    const many = [2]usize{ 4, 2000 };
    for (many, &left) |groups, *of| {
        const key = try a.alloc(i32, groups * per);
        const value = try a.alloc(i64, groups * per);
        for (key, value, 0..) |*k, *v, i| {
            k.* = @intCast(i % 3);
            v.* = @intCast(i);
        }
        const cols = [_]expr_agg.OutputCol{
            .{ .name = "k", .parquet_type = .INT32, .nullable = false, .col = .{ .i32 = .{ .values = key } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = value } } },
        };
        var sink: streaming.MemorySink = .{ .arena = a };
        _ = try encode.writeAggregateRowsEncoded(a, sink.sink(), &cols, @intCast(key.len), per, .SNAPPY, .{}, .{});
        const metas = try a.dupe(schema.FileMetaData, &.{try metadata.open(a, sink.buffer.items)});
        try testing.expectEqual(groups, metas[0].row_groups.items.len);
        var args = try argsFor(a, sink.buffer.items, metas, .{ .keys = "k", .calls = "sum(v) AS s" }, 2);
        // Room for everything, and for nothing.
        for ([2]usize{ 1 << 30, 1 << 10 }, of) |limit, *both| {
            errdefer std.debug.print("{d} row groups, {d} bytes\n", .{ groups, limit });
            var ledger: core_memory.SharedBudget = .{ .limit = limit };
            args.ledger = &ledger;
            var query_arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer query_arena.deinit();
            var counted: std.testing.FailingAllocator = .init(query_arena.allocator(), .{});
            const outcome = try run(testing.allocator, counted.allocator(), &args);
            if (limit < 1 << 30) {
                try testing.expectEqual(plan_mod.Decline.memory, outcome.declined);
                try testing.expectEqual(0, ledger.used.load(.monotonic));
            } else {
                integration.freeResult(outcome.answered);
                try testing.expect(ledger.peak.load(.monotonic) > groups * @sizeOf(scan_types.WorkItem));
            }
            both.* = .{ counted.allocated_bytes, ledger.used.load(.monotonic) };
        }
    }
    try testing.expectEqualDeep(left[0], left[1]);
}
