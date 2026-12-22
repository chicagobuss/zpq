//! What a scan promises a `GroupSink`: every group once, from the attempt that answers alone, and where the sink stops
//! at any step, the answer it has without one.

const std = @import("std");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const metadata = @import("../parquet/metadata.zig");
const core_memory = @import("../memory.zig");
const hw = @import("../hw.zig");
const expr_agg = @import("../expr/agg.zig");
const streaming = @import("../writer/streaming.zig");
const scan_execute = @import("execute.zig");
const runMultiAggregate = scan_execute.runMultiAggregate;
const integration_support = @import("integration_support.zig");
const freeResult = integration_support.freeResult;
const expectSameAnswer = integration_support.expectSameAnswer;
const scan_types = @import("types.zig");
const MultiAggResult = @import("result.zig").MultiAggResult;
const TypedAnswer = @import("typed_answer.zig").TypedAnswer;
const testing = std.testing;

/// Keeps the groups of `k, sum(v) AS s` it is given, and stops where it is told to.
const Recorder = struct {
    const Step = enum { never, begin, consume, finish };

    stop_at: Step = .never,
    takes_them: bool = true,
    lock: std.Io.Mutex = .init,
    groups: std.AutoHashMapUnmanaged(i64, i128) = .empty,
    str_groups: std.StringHashMapUnmanaged(i128) = .empty,
    ledger: ?*core_memory.SharedBudget = null,
    begins: usize = 0,
    /// Groups an attempt that stopped had handed over.
    dropped: usize = 0,
    repeated: bool = false,
    finished: bool = false,

    const held = 4096;

    fn sink(r: *Recorder) scan_types.GroupSink {
        return .{ .ctx = r, .takes = takes, .begin = begin, .consume = consume, .finish = finish, .reset = reset };
    }

    fn of(ctx: *anyopaque) *Recorder {
        return @ptrCast(@alignCast(ctx));
    }

    fn takes(
        ctx: *anyopaque,
        outputs: []const scan_types.BoundOutputColumn,
        _: []const scan_types.GroupColType,
        _: usize,
    ) ?[]const usize {
        std.debug.assert(std.mem.eql(u8, outputs[0].name, "k") and std.mem.eql(u8, outputs[1].name, "s"));
        return if (of(ctx).takes_them) &.{ 1, 0 } else null;
    }

    fn begin(ctx: *anyopaque, ledger: *core_memory.SharedBudget, _: usize) anyerror!void {
        const r = of(ctx);
        reset(ctx);
        r.begins += 1;
        if (r.stop_at == .begin) return error.OutOfMemory;
        if (ledger.drawExact(held) == null) return error.ExceededMemoryBudget;
        r.ledger = ledger;
    }

    fn deinit(r: *Recorder, a: std.mem.Allocator) void {
        r.groups.deinit(a);
        var it = r.str_groups.keyIterator();
        while (it.next()) |k| a.free(k.*);
        r.str_groups.deinit(a);
    }

    fn consume(ctx: *anyopaque, _: usize, groups: TypedAnswer, _: []const u32) anyerror!void {
        const r = of(ctx);
        r.lock.lockUncancelable(testing.io);
        defer r.lock.unlock(testing.io);
        switch (groups.columns[1]) {
            .i64 => |ks| for (ks.values, 0..) |k, i| {
                const s: i128 = switch (groups.columns[0]) {
                    .i64 => |c| c.values[i],
                    .dec => |c| c.values[i],
                    else => return error.UnexpectedLane,
                };
                if ((try r.groups.fetchPut(testing.allocator, k, s)) != null) r.repeated = true;
            },
            .string => |ks| for (ks.values, 0..) |k, i| {
                const s: i128 = switch (groups.columns[0]) {
                    .i64 => |c| c.values[i],
                    .dec => |c| c.values[i],
                    else => return error.UnexpectedLane,
                };
                const dup = try testing.allocator.dupe(u8, k);
                errdefer testing.allocator.free(dup);
                if (try r.str_groups.fetchPut(testing.allocator, dup, s)) |prev| {
                    testing.allocator.free(prev.key);
                    r.repeated = true;
                }
            },
            else => return error.UnexpectedLane,
        }
        if (r.stop_at == .consume and r.groups.count() + r.str_groups.count() > 1000) return error.ExceededMemoryBudget;
    }

    fn finish(ctx: *anyopaque) anyerror!void {
        const r = of(ctx);
        if (r.stop_at == .finish) return error.SumOverflow;
        r.finished = true;
        r.ledger.?.release(held);
        r.ledger = null;
    }

    fn reset(ctx: *anyopaque) void {
        const r = of(ctx);
        if (r.ledger) |l| l.release(held);
        r.ledger = null;
        r.dropped += r.groups.count() + r.str_groups.count();
        r.groups.clearRetainingCapacity();
        var it = r.str_groups.keyIterator();
        while (it.next()) |k| testing.allocator.free(k.*);
        r.str_groups.clearRetainingCapacity();
        r.finished = false;
    }
};

const rows = 5000;
const key_count = 4000;

/// Four row groups of `k, v`, where the five rows of the key `hot` have the values `hot_values` and every other row a
/// small one.
fn table(a: std.mem.Allocator, hot: i64, hot_values: [5]i64) ![]const u8 {
    const empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
    };
    var sink: streaming.MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    for (0..4) |rg| {
        const k = try a.alloc(i64, rows);
        const v = try a.alloc(i64, rows);
        for (k, v, rg * rows..) |*key, *val, i| {
            key.* = @intCast(i % key_count);
            val.* = if (key.* == hot) hot_values[i / key_count] else @intCast(i % 7);
        }
        var cols = empty;
        cols[0].col = .{ .i64 = .{ .values = k } };
        cols[1].col = .{ .i64 = .{ .values = v } };
        try file.append(&cols, rows, .SNAPPY, .{}, .{});
    }
    _ = try file.finish(&empty);
    return sink.buffer.items;
}

fn expectSameGroups(want: MultiAggResult, r: *const Recorder) !void {
    try testing.expect(r.finished and !r.repeated);
    const rows_want = want.output.group_rows.?;
    try testing.expectEqual(rows_want.len, r.groups.count() + r.str_groups.count());
    for (rows_want) |row| switch (row[0]) {
        .i => |k| try testing.expectEqual(row[1].i, r.groups.get(@intCast(k)).?),
        .s => |k| try testing.expectEqual(row[1].i, r.str_groups.get(k).?),
        else => unreachable,
    };
}

test "a sink is given every group once at any -j, and one that stops at any step leaves the answer it has without it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try table(a, -1, @splat(0));
    const inputs = [_]scan_types.Input{.{ .name = "t.parquet", .bytes = bytes }};
    var ledger: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    const meta = try metadata.open(a, bytes);
    var args: scan_types.MultiAggArgs = .{
        .inputs = &inputs,
        .metas = &.{meta},
        .bound_aggregate = try @import("test_support.zig").bindFlags(a, &meta, .{ .aggregate = "sum(v) AS s", .group_by = "k", .ledger = &ledger }),
        .ledger = &ledger,
        .direct_hash_fold = .force,
    };
    for ([_]usize{ 1, 4, 16 }) |jobs| {
        args.parallelism = jobs;
        args.group_sink = null;
        const want = try runMultiAggregate(testing.allocator, a, args);
        defer freeResult(want);
        const held = ledger.used.load(.monotonic);
        for (std.enums.values(Recorder.Step)) |step| {
            var r: Recorder = .{ .stop_at = step };
            defer r.deinit(testing.allocator);
            args.group_sink = r.sink();
            const got = try runMultiAggregate(testing.allocator, a, args);
            defer freeResult(got);
            try testing.expectEqual(step == .never, got.piped);
            try testing.expectEqual(1, r.begins);
            const attempts: usize = if (step == .never) 1 else 2;
            try testing.expectEqual(attempts, scan_execute.test_attempts.load(.monotonic));
            if (step == .never) {
                try expectSameGroups(want, &r);
                // All it left on the ledger is the empty answer's column names.
                try testing.expect(ledger.used.load(.monotonic) - held < Recorder.held);
            } else {
                try expectSameAnswer(want, got);
                try testing.expect(r.ledger == null and !r.finished and r.groups.count() == 0);
            }
        }
        // One that does not take these columns is never begun.
        var none: Recorder = .{ .takes_them = false };
        args.group_sink = none.sink();
        const got = try runMultiAggregate(testing.allocator, a, args);
        defer freeResult(got);
        try testing.expect(!got.piped and none.begins == 0);
        try testing.expectEqual(1, scan_execute.test_attempts.load(.monotonic));
        try expectSameAnswer(want, got);
    }
}

test "a sum that outgrows its lane after some groups were handed over hands every group over again" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Tables of a few dozen groups: the hot key's values meet in the merge, not in a worker's table.
    hw.test_cpu = .{ .l2 = .{ .bytes = 16 << 10, .max_sharing = 1 } };
    defer hw.test_cpu = null;
    var dropped: usize = 0;
    const big = 1 << 62;
    for ([_]i64{ 0, 7, 500, 1234, 3999 }) |hot| for ([_]bool{ true, false }) |fits| {
        // Two in a row pass an i64. Where all five do, no sink of i64s takes the sum, and the query has it without one.
        const bytes = try table(a, hot, .{ big, big, if (fits) -big else big, if (fits) -big else big, big });
        const honest = try metadata.open(a, bytes);
        // Every footer claims `v` lies in [0, 1], so its sum is given an i64.
        const lying = try metadata.open(a, bytes);
        for (lying.row_groups.items) |*rg| {
            const st = &rg.columns.items[1].meta_data.?.statistics.?;
            st.min_value = &std.mem.toBytes(@as(i64, 0));
            st.max_value = &std.mem.toBytes(@as(i64, 1));
            st.min = null;
            st.max = null;
        }
        const inputs = [_]scan_types.Input{.{ .name = "t.parquet", .bytes = bytes }};
        var args: scan_types.MultiAggArgs = .{
            .inputs = &inputs,
            .metas = &.{honest},
            .bound_aggregate = try @import("test_support.zig").bindFlags(a, &honest, .{ .aggregate = "sum(v) AS s", .group_by = "k" }),
            .direct_hash_fold = .off,
        };
        const want = try runMultiAggregate(testing.allocator, a, args);
        defer freeResult(want);
        args.metas = &.{lying};
        args.direct_hash_fold = .force;
        for ([_]usize{ 1, 4 }) |jobs| {
            var r: Recorder = .{};
            defer r.deinit(testing.allocator);
            args.parallelism = jobs;
            args.group_sink = r.sink();
            const got = try runMultiAggregate(testing.allocator, a, args);
            defer freeResult(got);
            try testing.expectEqual(fits, got.piped);
            const attempts = scan_execute.test_attempts.load(.monotonic);
            // Several workers may meet the values in an order whose sums all fit.
            if (jobs == 1) try testing.expectEqual(@as(usize, if (fits) 2 else 3), attempts);
            if (fits) {
                try testing.expectEqual(attempts, r.begins);
                try expectSameGroups(want, &r);
                dropped += r.dropped;
            } else try expectSameAnswer(want, got);
        }
    };
    try testing.expect(dropped > 0);
}

test "auto gives a sink the groups of a coded key where a run by codes would still hash three rows in ten" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const empty = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "t", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = &.{} } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = &.{} } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = &.{} } } },
    };
    const of = 20;
    const n = 2048;
    const Case = struct {
        /// Row groups, of `of`, whose keys have no dictionary; the rest hold 64 values each.
        plain: usize,
        group_by: []const u8 = "k",
        aggregate: []const u8 = "sum(v) AS s",
        filter: ?[]const u8 = null,
        limit: usize = 1 << 30,
        sink: enum { none, takes, declines } = .takes,
        piped: bool,
    };
    for ([_]Case{
        .{ .plain = 0, .piped = false },
        .{ .plain = 5, .piped = false },
        .{ .plain = 7, .piped = true },
        .{ .plain = 7, .filter = "v >= 0", .piped = true },
        .{ .plain = 7, .sink = .none, .piped = false },
        .{ .plain = 7, .sink = .declines, .piped = false },
        // A string key follows the same 3-in-10 rule; a DOUBLE sum keeps the digits it has without a sink.
        .{ .plain = 5, .group_by = "t AS k", .piped = false },
        .{ .plain = 7, .group_by = "t AS k", .piped = true },
        .{ .plain = 7, .aggregate = "sum(d) AS s", .piped = false },
        // Short of memory the query runs as it does without a sink.
        .{ .plain = 7, .limit = 3 << 20, .piped = false },
        // Without a dictionary the fold is the route with a sink or without.
        .{ .plain = of, .piped = true },
    }) |c| {
        var sink: streaming.MemorySink = .{ .arena = a };
        var file = try consumer.AggregateFile.init(a, sink.sink());
        defer file.deinit();
        for (0..of) |rg| {
            const k = try a.alloc(i64, n);
            const t = try a.alloc([]const u8, n);
            const v = try a.alloc(i64, n);
            const d = try a.alloc(f64, n);
            for (k, t, v, d, rg * n..) |*key, *text, *val, *dbl, i| {
                const id = if (rg < c.plain) i else i % 64;
                key.* = @as(i64, @intCast(id)) * 1_000_003;
                text.* = try std.fmt.allocPrint(a, "key {d}", .{id});
                val.* = @intCast(i % 7);
                dbl.* = 0.1;
            }
            var cols = empty;
            cols[0].col = .{ .i64 = .{ .values = k } };
            cols[1].col = .{ .string = .{ .values = t } };
            cols[2].col = .{ .i64 = .{ .values = v } };
            cols[3].col = .{ .f64 = .{ .values = d } };
            try file.append(&cols, n, .SNAPPY, .{}, .{});
        }
        _ = try file.finish(&empty);
        const bytes = sink.buffer.items;
        const inputs = [_]scan_types.Input{.{ .name = "t.parquet", .bytes = bytes }};
        const meta = try metadata.open(a, bytes);
        var args: scan_types.MultiAggArgs = .{
            .inputs = &inputs,
            .metas = &.{meta},
            .bound_aggregate = try @import("test_support.zig").bindFlags(a, &meta, .{
                .aggregate = c.aggregate,
                .group_by = c.group_by,
                .filter = c.filter,
            }),
            .max_memory = c.limit,
        };
        for ([_]usize{ 1, 4 }) |jobs| {
            errdefer std.debug.print("plain {d}, {s}, {s}, -j{d}\n", .{ c.plain, c.group_by, c.aggregate, jobs });
            args.parallelism = jobs;
            args.group_sink = null;
            const want = try runMultiAggregate(testing.allocator, a, args);
            defer freeResult(want);
            var r: Recorder = .{ .takes_them = c.sink != .declines };
            defer r.deinit(testing.allocator);
            if (c.sink != .none) args.group_sink = r.sink();
            const got = try runMultiAggregate(testing.allocator, a, args);
            defer freeResult(got);
            try testing.expectEqual(1, scan_execute.test_attempts.load(.monotonic));
            try testing.expectEqual(c.piped, got.piped);
            if (c.piped) {
                try expectSameGroups(want, &r);
            } else {
                try testing.expectEqual(0, r.begins);
                try testing.expectEqual(want.timings.core.paths.bits, got.timings.core.paths.bits);
                try expectSameAnswer(want, got);
            }
        }
    }
}
