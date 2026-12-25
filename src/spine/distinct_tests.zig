//! DISTINCT values of groups, in whole queries over files whose footers aren't true. What a footer says of the values may
//! choose how they are told apart, but never what comes out.

const std = @import("std");
const limits = @import("limit_tests.zig");
const parquet = @import("output/parquet.zig");
const shapes = @import("shapes.zig");
const t = std.testing;

const row_groups = 6;
const per_group = 2000;
/// The least and the largest value of every row group. Nothing else in the footer has the same eight bytes.
const least: i64 = 7_000_000_000_123;
const largest: i64 = least + 3000;

const Row = struct { few: i64, many: i64, v: i64 };

fn someRows(a: std.mem.Allocator) ![]Row {
    var prng: std.Random.DefaultPrng = .init(77);
    const r = prng.random();
    const all = try a.alloc(Row, row_groups * per_group);
    for (all, 0..) |*row, i| row.* = .{
        .few = r.intRangeLessThan(i64, 0, 8),
        // The first of these have more rows than the others.
        .many = @divTrunc(r.intRangeLessThan(i64, 0, 900), r.intRangeAtMost(i64, 1, 20)),
        .v = switch (i % per_group) {
            0 => least,
            1 => largest,
            else => r.intRangeAtMost(i64, least, largest),
        },
    };
    return all;
}

fn writeFile(a: std.mem.Allocator, all: []const Row) ![]const u8 {
    const out = try parquet.ParquetSink.init(a, &.{
        .{ .name = "few", .meaning = .{ .int = .{} } },
        .{ .name = "many", .meaning = .{ .int = .{} } },
        .{ .name = "v", .meaning = .{ .int = .{} } },
    }, null);
    defer out.deinit();
    out.options.cuts.rows = per_group;
    const sink = out.sink();
    var parts = std.mem.window(Row, all, per_group, per_group);
    while (parts.next()) |part| {
        const each = try a.alloc([per_group]i64, 3);
        for (part, 0..) |row, i| {
            each[0][i] = row.few;
            each[1][i] = row.many;
            each[2][i] = row.v;
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = part.len, .columns = &.{
            .{ .data = .{ .int = &each[0] } },
            .{ .data = .{ .int = &each[1] } },
            .{ .data = .{ .int = &each[2] } },
        } } });
    }
    try sink.commit(sink.ctx);
    return a.dupe(u8, out.committed);
}

/// What there is to say, by counting one row after the other.
fn expected(a: std.mem.Allocator, all: []const Row, comptime key: []const u8, limit: usize) ![]const u8 {
    const Of = struct { k: i64, first: usize, values: std.AutoHashMapUnmanaged(i64, void) = .empty, sum: i128 = 0, n: usize = 0 };
    var groups: std.AutoArrayHashMapUnmanaged(i64, Of) = .empty;
    for (all, 0..) |row, i| {
        const found = try groups.getOrPut(a, @field(row, key));
        if (!found.found_existing) found.value_ptr.* = .{ .k = @field(row, key), .first = i };
        found.value_ptr.n += 1;
        if (!(try found.value_ptr.values.getOrPut(a, row.v)).found_existing) found.value_ptr.sum += row.v;
    }
    std.mem.sort(Of, groups.values(), {}, struct {
        fn before(_: void, x: Of, y: Of) bool {
            const m, const n = .{ x.values.count(), y.values.count() };
            return m > n or m == n and x.first < y.first;
        }
    }.before);
    var out: std.Io.Writer.Allocating = .init(a);
    for (groups.values()[0..limit]) |of|
        try out.writer.print("{{\"k\":{d},\"d\":{d},\"s\":{d},\"n\":{d}}}\n", .{ of.k, of.values.count(), of.sum, of.n });
    return out.written();
}

test "distinct: what a footer says of the values changes no answer, whether or not it's true" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const all = try someRows(a);
    const good = try writeFile(a, all);
    const footer = good.len - 8 - std.mem.readInt(u32, good[good.len - 8 ..][0..4], .little);
    const Said = struct { lo: i64, hi: i64, bits: bool = false };
    for ([_]Said{
        .{ .lo = least, .hi = largest, .bits = true },
        .{ .lo = least + 1000, .hi = least + 2000, .bits = true },
        .{ .lo = least, .hi = least, .bits = true },
        .{ .lo = 5, .hi = 3000 },
        .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64) },
        .{ .lo = largest, .hi = least },
    }, 0..) |said, n| {
        const bytes = try a.dupe(u8, good);
        // Whether it's the least or the largest one says only its place, so both are found before either is changed.
        for (footer..good.len - 8) |at| {
            const x = std.mem.readInt(i64, good[at..][0..8], .little);
            if (x == least) std.mem.writeInt(i64, bytes[at..][0..8], said.lo, .little);
            if (x == largest) std.mem.writeInt(i64, bytes[at..][0..8], said.hi, .little);
        }
        try t.expectEqual(n == 0, std.mem.eql(u8, good, bytes));
        const name = try std.fmt.allocPrint(a, "{d}.parquet", .{n});
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = bytes });
        const path = try std.fs.path.join(a, &.{ tmp.path, name });
        inline for ([_][]const u8{ "few", "many" }) |key| {
            const want = try expected(a, all, key, 6);
            const sql = try std.fmt.allocPrint(a, "SELECT {s} AS k, count(DISTINCT v) AS d, sum(DISTINCT v) AS s, count(*) AS n " ++
                "FROM '{s}' GROUP BY {s} ORDER BY d DESC LIMIT 6", .{ key, path, key });
            const plain = try std.fmt.allocPrint(a, "SELECT k, d, s, n FROM ({s})", .{sql});
            errdefer std.debug.print("{d} to {d}, in {s}\n", .{ said.lo, said.hi, sql });
            var refused: usize = 0;
            for ([_]usize{ 1, 3, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
                errdefer std.debug.print("{d} workers, scan_all {}\n", .{ workers, scan_all });
                shapes.forget();
                try t.expectEqualStrings(want, try limits.answer(a, plain, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }));
                const bits = shapes.rowsBy(.distinct_bits) + shapes.rowsBy(.distinct_bits_shared);
                if (scan_all) try t.expectEqual(0, bits);
                if (!scan_all and said.bits and comptime std.mem.eql(u8, key, "few")) try t.expect(bits > 0);
                var memory: usize = 256 << 10;
                while (memory < 32 << 20) : (memory *= 2) {
                    errdefer std.debug.print("{d} bytes\n", .{memory});
                    const got = limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true, .scan_all = scan_all });
                    if (got) |text| try t.expectEqualStrings(want, text) else |err| {
                        try t.expectEqual(error.ExceededMemoryBudget, err);
                        refused += 1;
                    }
                }
            };
            try t.expect(refused < 3 * 2 * 7);
        }
    }
}

test "distinct: close values that a bit each has room for are answered under a limit that is too small for sets" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // A bit each takes 1.2 million bytes, and nearly every row has another pair, so sets would take twenty times as much.
    var prng: std.Random.DefaultPrng = .init(81);
    const r = prng.random();
    const all = try a.alloc(Row, 750 * per_group);
    for (all) |*row| row.* = .{ .few = 0, .many = r.uintLessThan(u16, 600), .v = r.uintLessThan(u16, 16_000) };
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = try writeFile(a, all) });
    const sql = try std.fmt.allocPrint(a, "SELECT many, count(DISTINCT v) AS d FROM '{s}/x.parquet' GROUP BY many ORDER BY d DESC, many LIMIT 9", .{tmp.path});
    const want = try limits.answer(a, sql, .{ .workers = 1 });
    for ([_]usize{ 1, 3, 8 }) |workers| {
        errdefer std.debug.print("{d} workers\n", .{workers});
        const memory = 3 << 20;
        try t.expectEqualStrings(want, try limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true }));
    }
}
