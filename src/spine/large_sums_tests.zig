//! SUM and AVG of doubles that are too large for a moment, wherever the values stand and whoever adds them up.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const query = @import("query.zig");
const parquet = @import("output/parquet.zig");
const Settings = @import("choose.zig").Settings;

const io = std.Io.Threaded.global_single_threaded.io();
const max = std.math.floatMax(f64);

const Row = struct { k: i64, d: ?f64 };

/// A file with so many rows in each row group.
fn made(a: std.mem.Allocator, tmp: *t.TmpDir, rows: []const Row, size: usize) ![]const u8 {
    const fields: []const c.Field = &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "d", .meaning = .float64, .nullable = true },
    };
    const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
    defer sink.deinit();
    sink.options.cuts.rows = size;
    const to = sink.sink();
    const keys = try a.alloc(i64, rows.len);
    const values = try a.alloc(f64, rows.len);
    const valid = try a.alloc(u64, (rows.len + 63) / 64);
    @memset(valid, 0);
    for (rows, keys, values, 0..) |row, *key, *value, i| {
        key.* = row.k;
        value.* = row.d orelse 0;
        if (row.d != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    try to.write(to.ctx, .{ .tile = .{ .len = rows.len, .columns = &.{
        .{ .data = .{ .int = keys } },
        .{ .valid = valid, .data = .{ .double = values } },
    } } });
    try to.commit(to.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = sink.committed });
    return std.fmt.allocPrint(a, "'{s}/x.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
}

fn answer(a: std.mem.Allocator, sql: []const u8, settings: Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

const Said = struct { k: i64 = 0, s: f64, m: f64, n: i64 };

test "a sum of doubles that is too large for a moment is right in any order, with groups and with several workers" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var random = std.Random.DefaultPrng.init(1970);
    const r = random.random();
    // Each group has these once, some of them the other way round, and else nothing but zeros and NULLs.
    const four = [_]f64{ max, 0x1p968, 0x1.8p969, -max };
    const total = 0x1p970;
    const groups = 3;
    for (0..60) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        // From a row group for each value up to one for all of them.
        const size = ([_]usize{ 1, 3, 16, 100, 400 })[round % 5];
        var rows: [200]Row = undefined;
        var counts: [groups]i64 = @splat(0);
        for (&rows, 0..) |*row, i| {
            const k = i % groups;
            const sign: f64 = if (k == 1) -1 else 1;
            row.* = .{ .k = @intCast(k), .d = if (i < groups * four.len) sign * four[i / groups] else if (i % 7 == 0) null else 0 };
            counts[k] += @intFromBool(row.d != null);
        }
        // The first rounds keep the order in which adding them one by one goes past the largest double.
        if (round >= 5) r.shuffle(Row, &rows);
        const from = try made(a, &tmp, &rows, size);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("round {d}, {d} rows in a row group, {d} workers\n", .{ round, size, workers });
            const settings: Settings = .{ .workers = workers, .all_workers = true };
            const grouped = try std.fmt.allocPrint(a, "SELECT k, sum(d) AS s, avg(d) AS m, count(d) AS n FROM {s} GROUP BY k ORDER BY k", .{from});
            var lines = std.mem.tokenizeScalar(u8, try answer(a, grouped, settings), '\n');
            for (counts, 0..) |n, k| {
                const got = try std.json.parseFromSliceLeaky(Said, a, lines.next().?, .{});
                const right: f64 = if (k == 1) -total else total;
                try t.expectEqual(Said{ .k = @intCast(k), .s = right, .m = right / @as(f64, @floatFromInt(n)), .n = n }, got);
            }
            try t.expectEqual(null, lines.next());
            // Two groups cancel each other, so of all rows only one is left. With a WHERE they are asked for one by one too.
            const all = counts[0] + counts[1] + counts[2];
            for ([_][]const u8{ "", " WHERE k < 5 AND (d IS NULL OR d <> 12)", " WHERE k = 2" }, [_]i64{ all, all, counts[2] }) |where, n| {
                const sql = try std.fmt.allocPrint(a, "SELECT sum(d) AS s, avg(d) AS m, count(d) AS n FROM {s}{s}", .{ from, where });
                const got = try std.json.parseFromSliceLeaky(Said, a, std.mem.trimEnd(u8, try answer(a, sql, settings), "\n"), .{});
                try t.expectEqual(Said{ .s = total, .m = total / @as(f64, @floatFromInt(n)), .n = n }, got);
            }
        }
    }
}
