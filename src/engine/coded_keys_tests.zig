//! GROUP BY of several keys that a file has in dictionaries. By their codes they have to make the same groups, in the same
//! order, as by their values.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const shapes = @import("shapes.zig");

const io = std.Io.Threaded.global_single_threaded.io();

/// How many rows found their group in a grid.
const Said = struct { text: []const u8, in_grid: u64 };

fn ask(a: std.mem.Allocator, sql: []const u8, by_codes: bool, workers: usize, memory: ?usize) !Said {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = memory }, null, null);
    defer q.deinit();
    if (!by_codes) for (q.plan.attempts) |attempt| for (@constCast(attempt.steps)) |*step| {
        if (step.op == .group and step.op.group.loop == .coded) step.op.group.loop = .general;
    };
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    shapes.forget();
    _ = try q.run(t.allocator, lines.sink());
    return .{ .text = out.written(), .in_grid = shapes.rowsBy(.group_by_grid) + shapes.rowsBy(.group_counted_in_grid) };
}

/// Whether most rows go by the grid. Null if that may be so or not.
fn check(a: std.mem.Allocator, sql: []const u8, in_grid: ?bool) !void {
    errdefer std.debug.print("{s}\n", .{sql});
    const right = try ask(a, sql, false, 1, null);
    try t.expectEqual(0, right.in_grid);
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
        const got = try ask(a, sql, true, workers, memory);
        try t.expectEqualStrings(right.text, got.text);
        if (in_grid) |wanted| try t.expectEqual(wanted, got.in_grid > 0);
    };
}

const rows = 9_000;
const names = [_][]const u8{ "a", "b", "c", "d", "large", "plain", "x" };

/// Three row groups whose dictionaries have the same values in another order, and some that the others don't have. `a` to
/// `d` have few values and NULL, `large` has thousands, and `plain` is in no dictionary.
fn made(a: std.mem.Allocator, tmp: *t.TmpDir) ![]const u8 {
    const texts = [_][]const u8{ "", "MAIL", "a text that is too long to stand in its key", "AIR", "RAIL" };
    var fields: [names.len]c.Field = undefined;
    for (&fields, names) |*field, name| field.* = .{ .name = name, .nullable = true, .meaning = switch (name[0]) {
        'a', 'c' => .text,
        else => .int64,
    } };
    const sink = try parquet.ParquetSink.init(t.allocator, &fields, null);
    defer sink.deinit();
    sink.options.cuts.rows = rows;
    const to = sink.sink();
    var prng: std.Random.DefaultPrng = .init(3);
    const r = prng.random();
    for (0..3) |g| {
        var columns: [names.len]c.Column = undefined;
        for (&columns, names, 0..) |*column, name, at| {
            const valid = try a.alloc(u64, (rows + 63) / 64);
            for (valid) |*word| word.* = if (at < 5) r.int(u64) | r.int(u64) | r.int(u64) else ~@as(u64, 0);
            if (name[0] == 'a' or name[0] == 'c') {
                const values = try a.alloc([]const u8, rows);
                for (values) |*value| value.* = texts[@min(g + 2, r.uintLessThan(usize, texts.len))];
                column.* = .{ .valid = valid, .data = .{ .bytes = values } };
            } else {
                const values = try a.alloc(i64, rows);
                const most: u64 = switch (at) {
                    1 => 2 + g,
                    3 => 7,
                    4 => 900,
                    else => std.math.maxInt(u64),
                };
                // Far apart, so that a dictionary is the shortest way to write them.
                for (values) |*value| value.* = @as(i64, @bitCast((r.int(u64) % most) *% 0x9e3779b97f4a7c15)) >> 3;
                column.* = .{ .valid = valid, .data = .{ .int = values } };
            }
        }
        try to.write(to.ctx, .{ .tile = .{ .len = rows, .columns = &columns } });
    }
    try to.commit(to.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = sink.committed });
    return std.fmt.allocPrint(a, "'{s}/x.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
}

test "coded keys: three and four make the same groups by their codes as by their values" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const from = try made(a, &tmp);
    for ([_]struct { keys: []const u8, in_grid: ?bool }{
        .{ .keys = "a, b, c", .in_grid = true },
        .{ .keys = "d, c, b, a", .in_grid = true },
        // The rows of a small file may not pay for so large a grid.
        .{ .keys = "a, large, b", .in_grid = null },
        .{ .keys = "large, a, d, c", .in_grid = null },
        .{ .keys = "a, plain, b", .in_grid = false },
        .{ .keys = "a, b, c, d, large", .in_grid = false },
    }) |case| for ([_][]const u8{
        "SELECT {k}, count(*) AS n FROM {f} GROUP BY {k}",
        "SELECT {k}, sum(x) AS s, count(b) AS n, max(c) AS m FROM {f} GROUP BY {k}",
        "SELECT {k}, count(*) AS n FROM {f} WHERE x % 3 = 0 GROUP BY {k} ORDER BY n DESC LIMIT 5",
        "SELECT DISTINCT {k} FROM {f}",
    }, 0..) |form, i| {
        const sql = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, form, "{f}", from), "{k}", case.keys);
        try check(a, sql, if (i == 2) null else case.in_grid);
    };
}

test "coded keys: where a chunk's dictionary ends in the middle, its other rows go by their values" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const from = "'ci/fixtures/parquet/dictionary_fallback.parquet'";
    for ([_][]const u8{
        "SELECT k, k % 3 AS a, k % 5 AS b, count(*) AS n FROM " ++ from ++ " GROUP BY k, k % 3, k % 5",
        "SELECT k % 2 AS a, k % 3 AS b, k % 5 AS c, k % 7 AS d, sum(id) AS s FROM " ++ from ++ " GROUP BY k % 2, k % 3, k % 5, k % 7",
        "SELECT DISTINCT k % 7 AS a, k % 3 AS b, k % 5 AS c FROM " ++ from,
    }) |sql| try check(arena.allocator(), sql, null);
}
