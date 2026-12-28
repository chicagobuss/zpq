//! DISTINCT values of groups, in whole queries over files whose footers aren't true. What a footer says of the values may
//! choose how they are told apart, but never what comes out.

const std = @import("std");
const limits = @import("limit_tests.zig");
const withBytes = @import("read/learn_tests.zig").withBytes;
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

/// The same file, but its footer says that the values lie between these.
fn saying(a: std.mem.Allocator, good: []const u8, lo: i64, hi: i64) ![]const u8 {
    const footer = good.len - 8 - std.mem.readInt(u32, good[good.len - 8 ..][0..4], .little);
    const bytes = try a.dupe(u8, good);
    // Whether it's the least or the largest one says only its place, so both are found before either is changed.
    for (footer..good.len - 8) |at| {
        const x = std.mem.readInt(i64, good[at..][0..8], .little);
        if (x == least) std.mem.writeInt(i64, bytes[at..][0..8], lo, .little);
        if (x == largest) std.mem.writeInt(i64, bytes[at..][0..8], hi, .little);
    }
    return bytes;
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
    const Said = struct { lo: i64, hi: i64, bits: bool = false };
    for ([_]Said{
        .{ .lo = least, .hi = largest, .bits = true },
        .{ .lo = least + 1000, .hi = least + 2000, .bits = true },
        .{ .lo = least, .hi = least, .bits = true },
        .{ .lo = 5, .hi = 3000 },
        .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64) },
        .{ .lo = largest, .hi = least },
    }, 0..) |said, n| {
        const bytes = try saying(a, good, said.lo, said.hi);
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

/// Which place each of the 900 keys is at, sorted by place. A third of the keys are at none.
fn writePlaces(a: std.mem.Allocator, places: usize) ![]const u8 {
    const out = try parquet.ParquetSink.init(a, &.{
        .{ .name = "id", .meaning = .{ .int = .{} } },
        .{ .name = "place", .meaning = .{ .int = .{} } },
    }, null);
    defer out.deinit();
    out.options.cuts.rows = 100;
    const sink = out.sink();
    var ids: [600]i64 = undefined;
    var at: [600]i64 = undefined;
    var n: usize = 0;
    for (0..places) |place| for (0..900) |id| if (placeOf(id, places) == place) {
        ids[n], at[n] = .{ @intCast(id), @intCast(place) };
        n += 1;
    };
    try t.expectEqual(ids.len, n);
    try sink.write(sink.ctx, .{ .tile = .{ .len = n, .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .int = &at } } } } });
    try sink.commit(sink.ctx);
    return a.dupe(u8, out.committed);
}

fn placeOf(id: usize, places: usize) ?usize {
    return if (id % 3 == 0) null else id * 7 % places;
}

test "distinct: a key from a joined table changes no answer, whatever the footers say of either" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const all = try someRows(a);
    const good = try writeFile(a, all);
    // How many places there are, and between which values the footer says that all lie.
    for ([_]struct { usize, i64, i64 }{
        .{ 8, least, largest },
        .{ 8, least + 1000, least + 1010 },
        .{ 400, least + 1000, least + 1010 },
        .{ 400, least, largest },
        .{ 8, std.math.minInt(i64), std.math.maxInt(i64) },
    }, 0..) |case, n| {
        const places, const lo, const hi = case;
        const rows = try std.fmt.allocPrint(a, "rows-{d}.parquet", .{n});
        const held = try std.fmt.allocPrint(a, "places-{d}.parquet", .{n});
        try tmp.dir.writeFile(t.io, .{ .sub_path = rows, .data = try saying(a, good, lo, hi) });
        try tmp.dir.writeFile(t.io, .{ .sub_path = held, .data = try writePlaces(a, places) });
        for ([_]struct { []const u8, []const u8, bool, usize }{
            .{ "JOIN", "", false, 0 },
            .{ "LEFT JOIN", "", true, 0 },
            .{ "JOIN", "WHERE p.place >= 5 ", false, 5 },
        }) |query| {
            const kind, const where, const without, const from = query;
            const had = try a.alloc(std.AutoHashMapUnmanaged(i64, void), places + 1);
            @memset(had, .empty);
            for (all) |row| {
                const place = placeOf(@intCast(row.many), places) orelse if (without) places else continue;
                if (place >= from) try had[place].put(a, row.v, {});
            }
            var want: std.Io.Writer.Allocating = .init(a);
            for (had[0..places], 0..) |own, k| if (own.count() > 0) try want.writer.print("{{\"k\":{d},\"d\":{d}}}\n", .{ k, own.count() });
            if (without) try want.writer.print("{{\"k\":null,\"d\":{d}}}\n", .{had[places].count()});
            const sql = try std.fmt.allocPrint(a, "SELECT p.place AS k, count(DISTINCT x.v) AS d FROM '{s}/{s}' x {s} '{s}/{s}' p " ++
                "ON x.many = p.id {s}GROUP BY p.place ORDER BY k NULLS LAST", .{ tmp.path, rows, kind, tmp.path, held, where });
            errdefer std.debug.print("{d} to {d}, {s}\n", .{ lo, hi, sql });
            for ([_]usize{ 1, 3, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
                errdefer std.debug.print("{d} workers, scan_all {}\n", .{ workers, scan_all });
                shapes.forget();
                try t.expectEqualStrings(want.written(), try limits.answer(a, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }));
                // So few places that each has a bit for every value, and no row waits.
                if (n == 0 and !scan_all) {
                    try t.expect(shapes.rowsBy(.distinct_bits) + shapes.rowsBy(.distinct_bits_shared) > 0);
                    try t.expectEqual(0, shapes.rowsBy(.distinct_waited));
                }
                var memory: usize = 256 << 10;
                while (memory < 32 << 20) : (memory *= 2) {
                    errdefer std.debug.print("{d} bytes\n", .{memory});
                    const ran = try limits.ranBy(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true, .scan_all = scan_all });
                    try t.expect(ran.peak <= memory);
                    if (ran.text) |text| try t.expectEqualStrings(want.written(), text) else |err| {
                        try t.expectEqual(error.ExceededMemoryBudget, err);
                    }
                }
            };
        }
    }
}

test "distinct: how many bytes a footer says all texts have changes no answer and lets nothing past the limit, whether or not it's true" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // One of twenty rows has a text, and there are thirty different ones. Long ones take more than the rows would to wait,
    // and in sets, where each group has its own, several times as much as here.
    for ([_]usize{ 10, 2000 }) |length| {
        const rows = 4096;
        const different = try a.alloc([]u8, 30);
        for (different, 0..) |*text, i| {
            text.* = try a.alloc(u8, length);
            @memset(text.*, 'x');
            _ = try std.fmt.bufPrint(text.*, "{d:0>4}", .{i});
        }
        const out = try parquet.ParquetSink.init(a, &.{
            .{ .name = "v", .meaning = .text, .nullable = true },
            .{ .name = "k", .meaning = .{ .int = .{} } },
        }, null);
        defer out.deinit();
        out.options.cuts.rows = rows;
        const sink = out.sink();
        var prng: std.Random.DefaultPrng = .init(83);
        const r = prng.random();
        var had: [40][30]bool = @splat(@splat(false));
        for (0..row_groups * rows / 1024) |_| {
            var texts: [1024][]const u8 = @splat("");
            var valid: [16]u64 = @splat(0);
            var keys: [1024]i64 = undefined;
            for (&texts, &keys, 0..) |*text, *key, i| {
                const k = r.uintLessThan(usize, had.len);
                key.* = @intCast(k);
                if (r.uintLessThan(u8, 20) > 0) continue;
                const v = r.uintLessThan(usize, different.len);
                text.* = different[v];
                valid[i / 64] |= @as(u64, 1) << @truncate(i);
                had[k][v] = true;
            }
            try sink.write(sink.ctx, .{ .tile = .{ .len = 1024, .columns = &.{
                .{ .data = .{ .bytes = &texts }, .valid = &valid },
                .{ .data = .{ .int = &keys } },
            } } });
        }
        try sink.commit(sink.ctx);
        var want: std.Io.Writer.Allocating = .init(a);
        for (had, 0..) |own, k| try want.writer.print("{{\"k\":{d},\"n\":{d}}}\n", .{ k, std.mem.countScalar(bool, &own, true) });

        const about: i64 = @intCast(rows / 20 * length);
        // Whether so many bytes let the values go to sets.
        for ([_]struct { [row_groups]?i64, bool }{
            .{ @splat(about), length == 10 },
            .{ @splat(null), false },
            .{ @splat(0), true },
            .{ @splat(1), true },
            .{ @splat(-1), false },
            .{ @splat(std.math.minInt(i64)), false },
            .{ @splat(std.math.maxInt(i64)), false }, // together more than there is a number for
            .{ .{ 0, 0, 0, null, 0, 0 }, false },
            .{ .{ 0, 0, 0, std.math.maxInt(i64), 0, 0 }, false },
        }, 0..) |case, n| {
            const sizes, const sets = case;
            const name = try std.fmt.allocPrint(a, "{d}-{d}.parquet", .{ length, n });
            try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = try withBytes(a, out.committed, &sizes) });
            const sql = try std.fmt.allocPrint(a, "SELECT k, count(DISTINCT v) AS n FROM '{s}/{s}' GROUP BY k ORDER BY k", .{ tmp.path, name });
            errdefer std.debug.print("texts of {d} bytes, {any}\n", .{ length, sizes });
            for ([_]usize{ 1, 3, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
                errdefer std.debug.print("{d} workers, scan_all {}\n", .{ workers, scan_all });
                shapes.forget();
                try t.expectEqualStrings(want.written(), try limits.answer(a, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }));
                // Values that go to sets don't wait.
                try t.expectEqual(!sets or scan_all, shapes.rowsBy(.distinct_waited) > 0);
                var memory: usize = 256 << 10;
                while (memory < 32 << 20) : (memory *= 2) {
                    errdefer std.debug.print("{d} bytes\n", .{memory});
                    const ran = try limits.ranBy(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true, .scan_all = scan_all });
                    try t.expect(ran.peak <= memory);
                    if (ran.text) |text| try t.expectEqualStrings(want.written(), text) else |err| {
                        try t.expectEqual(error.ExceededMemoryBudget, err);
                    }
                }
            };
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

/// Rows of which half have the same key, or none has many, or all of one key stand side by side.
const Spread = enum { half_in_one, even, sorted };

fn spreadRows(a: std.mem.Allocator, spread: Spread) ![]Row {
    var prng: std.Random.DefaultPrng = .init(78);
    const r = prng.random();
    const all = try a.alloc(Row, row_groups * per_group);
    for (all, 0..) |*row, i| row.* = .{
        .few = r.intRangeLessThan(i64, 0, 5),
        .many = switch (spread) {
            .half_in_one => if (r.boolean()) 7 else r.intRangeLessThan(i64, 0, 2000),
            .even => r.intRangeLessThan(i64, 0, 2000),
            .sorted => @intCast(i / 700),
        },
        // Far apart, so that nothing has bits, and many come again.
        .v = r.intRangeLessThan(i64, 0, 3000) * 1_000_000_007,
    };
    return all;
}

test "distinct: rows that don't wait after all give the same answer in the same order, whenever that is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    defer shapes.gives_up_after = null;
    var prng: std.Random.DefaultPrng = .init(79);
    var by: std.EnumArray(enum { waited, gave_up }, usize) = .initFill(0);
    for (std.enums.values(Spread)) |spread| {
        const name = try std.fmt.allocPrint(a, "{t}.parquet", .{spread});
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = try writeFile(a, try spreadRows(a, spread)) });
        const path = try std.fs.path.join(a, &.{ tmp.path, name });
        for ([_][]const u8{
            "SELECT many, count(DISTINCT v) AS d FROM '{s}' GROUP BY many",
            "SELECT many, count(DISTINCT v) AS d, sum(DISTINCT v) AS s, min(DISTINCT v) AS m FROM '{s}' GROUP BY many LIMIT 900",
            "SELECT many, count(DISTINCT v) AS d FROM '{s}' GROUP BY many ORDER BY d DESC LIMIT 7",
            "SELECT many, count(DISTINCT v) AS d, count(*) AS n FROM '{s}' GROUP BY many",
            // The rows of each key are counted first, and only those of the largest wait.
            "SELECT many, count(DISTINCT v) AS d, count(*) AS n FROM '{s}' GROUP BY many ORDER BY n DESC LIMIT 7",
            "SELECT many + few AS k, count(DISTINCT v) AS d FROM '{s}' GROUP BY k",
            "SELECT many, few, count(DISTINCT v) FILTER (WHERE few > 1) AS d, count(DISTINCT v + few) AS e FROM '{s}' WHERE v > 0 GROUP BY many, few",
            "SELECT few, count(DISTINCT v - few) AS d, avg(DISTINCT v - few) AS e FROM '{s}' GROUP BY few",
            "SELECT many, d FROM (SELECT many, count(DISTINCT v) AS d FROM '{s}' GROUP BY many) AS x " ++
                "UNION ALL SELECT few, d FROM (SELECT few, count(DISTINCT v) AS d FROM '{s}' GROUP BY few) AS y",
        }) |asked| {
            const sql = try std.mem.replaceOwned(u8, a, asked, "{s}", path);
            errdefer std.debug.print("{s}\n", .{sql});
            shapes.gives_up_after = null;
            const want = try limits.answer(a, sql, .{ .workers = 1, .scan_all = true });
            for ([_]?usize{ null, 0, 1, prng.random().uintLessThan(usize, 12), std.math.maxInt(usize) }) |after| {
                for ([_]?usize{ null, 24 << 20, 3 << 20 }) |memory| for ([_]usize{ 2, 5 }) |workers| {
                    errdefer std.debug.print("after {?d} blocks, {?d} bytes, {d} workers\n", .{ after, memory, workers });
                    shapes.gives_up_after = after;
                    shapes.forget();
                    const got = try limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
                    try t.expectEqualStrings(want, got);
                    by.getPtr(if (shapes.rowsBy(.distinct_waited) > 0) .waited else .gave_up).* += 1;
                };
            }
        }
    }
    try t.expect(by.get(.waited) > 20 and by.get(.gave_up) > 100);
}

test "distinct: calls beside count(DISTINCT value) say the same whether values are groups first or go to sets" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = try writeFile(a, try someRows(a)) });
    // Some rows have no key, some no value, and one group has no value at all. Nothing worked out has a bit.
    const from = try std.fmt.allocPrint(a, "(SELECT CASE WHEN few = 3 THEN NULL ELSE few END AS few, many + 0 AS many, v, " ++
        "CASE WHEN few = 5 OR v % 7 < 2 THEN NULL ELSE v % 1000 END AS x FROM '{s}/x.parquet')", .{tmp.path});
    for ([_][]const u8{ "few", "many", "few, many" }) |keys| for ([_][]const u8{
        "count(*) AS n",
        "count(*) AS n, sum(v) AS s, avg(v) AS m",
        "count(x) AS n, min(x) AS l, max(v) AS h, avg(x) AS m",
        "count(*) FILTER (WHERE v % 3 = 0) AS n, sum(x) FILTER (WHERE v % 5 = 0) AS s",
    }) |beside| {
        const both = try std.fmt.allocPrint(a, "SELECT {s}, count(DISTINCT x) AS d, {s}", .{ keys, beside });
        // Two different values can't be groups at once.
        const sets = try std.fmt.allocPrint(a, "SELECT * EXCLUDE (other) FROM ({s}, count(DISTINCT v + 1) AS other FROM {s} GROUP BY {s})", .{ both, from, keys });
        const sql = try std.fmt.allocPrint(a, "{s} FROM {s} GROUP BY {s}", .{ both, from, keys });
        errdefer std.debug.print("{s}\n", .{sql});
        // Without ORDER BY, so that each group also has to be where its first row is.
        const want = try limits.answer(a, sets, .{ .workers = 1 });
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 32 << 20, 4 << 20, 1 << 20 }) |memory| {
            errdefer std.debug.print("{d} workers, {?d} bytes\n", .{ workers, memory });
            const got = limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
            if (got) |text| try t.expectEqualStrings(want, text) else |err| {
                try t.expect(memory != null and err == error.ExceededMemoryBudget);
            }
        };
    };
}

test "distinct: a sum beside count(DISTINCT value) may be too large for one value if it isn't for the group" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // Two rows with the same value are too much for 38 digits, and as many with the other value take it all away.
    const all = try a.alloc(Row, per_group);
    for (all, 0..) |*row, i| row.* = .{ .few = @intCast(i % 5), .many = @intCast(i / 5 % 2), .v = 0 };
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = try writeFile(a, all) });
    const sql = try std.fmt.allocPrint(a, "SELECT few, count(DISTINCT many + 0) AS n FROM '{s}/x.parquet' GROUP BY few " ++
        "HAVING sum(CAST(CASE WHEN many = 0 THEN 9 ELSE -9 END AS DECIMAL(38,37))) = 0 ORDER BY few LIMIT 1", .{tmp.path});
    for ([_]usize{ 1, 3, 8 }) |workers| {
        errdefer std.debug.print("{d} workers\n", .{workers});
        const got = try limits.answer(a, sql, .{ .workers = workers, .all_workers = true });
        try t.expectEqualStrings("{\"few\":0,\"n\":2}\n", got);
    }
}
