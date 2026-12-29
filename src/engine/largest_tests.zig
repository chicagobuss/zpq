//! The groups with the most rows, by whatever way: all groups made, or only those that a look at the hashes of all keys
//! leaves. Which of those with the same number of rows come first must not say which way it was.
const std = @import("std");
const c = @import("contract.zig");
const limits = @import("limit_tests.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const shapes = @import("shapes.zig");
const t = std.testing;

const row_groups = 8;
const per_group = 400;
const rows = row_groups * per_group;

pub const Row = struct { s: ?[]const u8, v: i64 };

/// Most texts are there once, and many are long. One row in forty has the text of an earlier one, wherever that stands,
/// and one in a thousand has none. `v` is the number of the row.
fn someRows(a: std.mem.Allocator, seed: u64) ![]Row {
    var prng: std.Random.DefaultPrng = .init(seed);
    const r = prng.random();
    const all = try a.alloc(Row, rows);
    for (all, 0..) |*row, i| {
        const again = i > 0 and r.uintLessThan(u8, 40) == 0;
        row.* = .{ .v = @intCast(i), .s = if (r.uintLessThan(u16, 1000) == 0)
            null
        else if (again)
            all[r.uintLessThan(usize, i)].s
        else blk: {
            const text = try a.alloc(u8, 8 + r.uintLessThan(usize, if (r.boolean()) 500 else 12));
            @memset(text, '.');
            _ = try std.fmt.bufPrint(text, "{d}", .{i});
            break :blk text;
        } };
    }
    return all;
}

/// `none`: what stands for NULL in `v`.
pub fn writeFile(a: std.mem.Allocator, dir: std.Io.Dir, all: []const Row, per: usize, none: ?i64) !void {
    const out = try parquet.ParquetSink.init(a, &.{
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = none != null },
    }, null);
    defer out.deinit();
    out.options.cuts.rows = per;
    const sink = out.sink();
    var parts = std.mem.window(Row, all, per, per);
    while (parts.next()) |part| {
        const texts = try a.alloc(c.Text, part.len);
        const vs = try a.alloc(i64, part.len);
        const valid = try a.alloc(u64, (part.len + 63) / 64);
        @memset(valid, 0);
        const has = try a.alloc(u64, valid.len);
        @memset(has, 0);
        for (part, texts, vs, 0..) |row, *text, *v, i| {
            text.* = row.s orelse "";
            v.* = row.v;
            if (row.s != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            if (row.v != none) has[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = part.len, .columns = &.{
            .{ .valid = valid, .data = .{ .bytes = texts } },
            .{ .valid = if (none == null) &.{} else has, .data = .{ .int = vs } },
        } } });
    }
    try sink.commit(sink.ctx);
    try dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = out.committed });
}

/// What there is to say, by counting one row after the other.
fn expected(a: std.mem.Allocator, all: []const Row, leaves_out: bool, limit: usize, offset: usize) ![]const u8 {
    const Of = struct { s: ?[]const u8, n: u64 = 0, first: i64 };
    var groups: std.StringArrayHashMapUnmanaged(Of) = .empty;
    for (all) |row| {
        if (leaves_out and @mod(row.v, 7) == 6) continue;
        const found = try groups.getOrPut(a, row.s orelse "none");
        if (!found.found_existing) found.value_ptr.* = .{ .s = row.s, .first = row.v };
        found.value_ptr.n += 1;
    }
    std.mem.sort(Of, groups.values(), {}, struct {
        fn before(_: void, x: Of, y: Of) bool {
            return x.n > y.n or x.n == y.n and x.first < y.first;
        }
    }.before);
    var out: std.Io.Writer.Allocating = .init(a);
    const from = @min(offset, groups.count());
    for (groups.values()[from..@min(from + limit, groups.count())]) |of| {
        if (of.s) |s| try out.writer.print("{{\"s\":\"{s}\"", .{s}) else try out.writer.writeAll("{\"s\":null");
        try out.writer.print(",\"n\":{d},\"m\":{d}}}\n", .{ of.n, of.first });
    }
    return out.written();
}

test "engine: the largest groups are the same by every way, and among equal ones those that came first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const all = try someRows(a, 41);
    try writeFile(a, tmp.dir, all, per_group, null);
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    // So few rows need no more cells than these. With half as many, those that share one are still few.
    const cells: [2]usize = .{ 16 << 10, 8 << 10 };
    var by: std.EnumArray(enum { written, left_out, fewer_cells }, usize) = .initFill(0);
    var refused: usize = 0;
    // With an offset the last of those that are left are far behind the first. Then most are there only once.
    for ([_][2]usize{ .{ 1, 0 }, .{ 5, 2 }, .{ 10, 60 }, .{ 7, 300 } }) |page| for ([_]bool{ false, true }) |filter| {
        const sql = try std.fmt.allocPrint(a, "SELECT s, count(*) AS n, min(v) AS m FROM '{s}' {s} GROUP BY s ORDER BY n DESC " ++
            "LIMIT {d} OFFSET {d}", .{ path, if (filter) "WHERE v % 7 < 6" else "", page[0], page[1] });
        errdefer std.debug.print("in {s}\n", .{sql});
        const want = try expected(a, all, filter, page[0], page[1]);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true, .cells = cells }, null, null);
            defer q.deinit();
            for (q.plan.attempts, 0..) |attempt, n| {
                errdefer std.debug.print("attempt {d}, {d} workers\n", .{ n, workers });
                shapes.forget();
                const text = limits.alone(a, &q, n, 1 << 30).text catch |err| {
                    try t.expectEqual(error.NotProven, err);
                    continue;
                };
                try t.expectEqualStrings(want, text);
                if (shapes.rowsBy(.cells_written) > 0) by.getPtr(.written).* += 1;
                if (shapes.rowsBy(.group_leaves_out) > rows / 2) by.getPtr(.left_out).* += 1;
                for (attempt.steps) |step| if (step.op == .cells and std.meta.eql(step.op.cells.how, .{ .in_cells = cells[1] })) {
                    by.getPtr(.fewer_cells).* += 1;
                };
            }
        }
        var memory: usize = 200 << 10;
        var enough = [_]bool{ false, false, false };
        while (memory < 8 << 20) : (memory += memory / 3) {
            // Several workers hold some 3 KB more than one, however many they are. So they get that on top, and have to
            // answer wherever one does.
            var alone: ?bool = null;
            for ([_]usize{ 1, 3, 8 }, &enough) |workers, *was| {
                errdefer std.debug.print("{d} bytes, {d} workers\n", .{ memory, workers });
                const limit = if (workers == 1) memory else memory + (4 << 10);
                const said = limits.answer(a, sql, .{ .workers = workers, .memory = limit, .all_workers = true, .cells = cells });
                if (said) |text| try t.expectEqualStrings(want, text) else |err| try t.expectEqual(error.ExceededMemoryBudget, err);
                const answered = if (said) |_| true else |_| false;
                if (alone == null) alone = answered;
                try t.expect(answered or !alone.?);
                // What is answered at one limit is at every higher one.
                try t.expect(answered or !was.*);
                was.* = answered;
                refused += @intFromBool(!answered);
            }
        }
    };
    // Eight queries, three numbers of workers, and with fixed sizes again.
    try t.expectEqual(8 * 3 * 2, by.get(.written));
    try t.expect(by.get(.left_out) > by.get(.written));
    try t.expect(by.get(.fewer_cells) >= 3);
    try t.expect(refused > 0);
}

test "engine: a tile that comes in pieces has its rows in order, up to the one that fails" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // The filter hands on what it has when a block of lanes ends, and fails in the last.
    for ([_]usize{ 8, 700 }) |len| {
        const all = try a.alloc(Row, len);
        for (all, 0..) |*row, i| row.* = .{ .s = "x", .v = @intCast(i) };
        try writeFile(a, tmp.dir, all, len, null);
        const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
        for ([_][]const u8{ "", "ORDER BY 2 DESC LIMIT 2" }) |order| for ([_]bool{ false, true }) |scan_all| {
            const sql = try std.fmt.allocPrint(
                a,
                "SELECT v, count(*) FROM '{s}' WHERE 1 // (v - {d}) < 9 GROUP BY v {s}",
                .{ path, len - 1, order },
            );
            errdefer std.debug.print("in {s}, scan_all {}\n", .{ sql, scan_all });
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 2, .memory = 1 << 30, .scan_all = scan_all }, null, null);
            defer q.deinit();
            for (q.plan.attempts, 0..) |_, n| {
                errdefer std.debug.print("attempt {d}\n", .{n});
                try t.expectError(error.DivisionByZero, limits.alone(a, &q, n, 1 << 30).text);
            }
        };
    }
}

test "engine: a key that fails ends the query with the same error, whether or not its group is among the largest" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // Five values are there again and again, and all others once. With `bad`, one row has -7, a later one the smallest
    // value there is, and some after it nearly the largest. All of them could stand in the same tile.
    const n = 4000;
    const names = [_][]const u8{ "good.parquet", "bad.parquet" };
    for (names, [_]bool{ false, true }) |name, bad| {
        const ks = try a.alloc(i64, n);
        for (ks, 0..) |*k, i| k.* = @intCast(if (i % 10 == 0) i % 50 else 1000 + i);
        if (bad) {
            ks[2501] = -7;
            ks[2503] = std.math.minInt(i64);
            for ([_]usize{ 2504, 3100, 3999 }) |row| ks[row] = std.math.maxInt(i64) - @as(i64, @intCast(row));
        }
        const out = try parquet.ParquetSink.init(a, &.{.{ .name = "k", .meaning = .{ .int = .{} } }}, null);
        defer out.deinit();
        out.options.cuts.rows = 500;
        const sink = out.sink();
        var parts = std.mem.window(i64, ks, 500, 500);
        while (parts.next()) |part| try sink.write(sink.ctx, .{ .tile = .{ .len = part.len, .columns = &.{.{ .data = .{ .int = part } }} } });
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = out.committed });
    }
    var looks: usize = 0;
    for ([_]struct { []const u8, ?anyerror }{
        .{ "k, k - 1", error.IntegerOverflowSub },
        .{ "k - 1", error.IntegerOverflowSub },
        .{ "k, k * 10", error.IntegerOverflowMul },
        // The first key that fails in a row, and before that the first row.
        .{ "k - 1, k * 10, k", error.IntegerOverflowSub },
        .{ "k * 10, k - 1", error.IntegerOverflowMul },
        .{ "k * 10, 100 // (k + 7), k", error.DivisionByZero },
    }) |case| for (names, [_]bool{ false, true }) |name, bad| for ([_][]const u8{ "", "WHERE k > 0" }) |filter| {
        const keys, const fails = case;
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT {0s}, count(*) AS n FROM '{1s}/{2s}' {3s} GROUP BY {0s} ORDER BY n DESC LIMIT 7",
            .{ keys, tmp.path, name, filter },
        );
        errdefer std.debug.print("in {s}\n", .{sql});
        const want = limits.answer(a, sql, .{ .workers = 1, .scan_all = true });
        // The last ones alone are greater than zero.
        const mul = std.mem.indexOf(u8, keys, "* 10") != null;
        const err: ?anyerror = if (!bad) null else if (filter.len == 0) fails else if (mul) error.IntegerOverflowMul else null;
        if (err) |one| try t.expectError(one, want) else _ = try want;
        for ([_]usize{ 1, 3, 8 }) |workers| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true }, null, null);
            defer q.deinit();
            for (q.plan.attempts, 0..) |attempt, i| {
                errdefer std.debug.print("attempt {d}, {d} workers\n", .{ i, workers });
                for (attempt.steps) |step| looks += @intFromBool(step.op == .cells);
                const got = limits.alone(a, &q, i, 1 << 30).text;
                if (err) |one| {
                    try t.expectError(one, got);
                } else if (got) |text| try t.expectEqualStrings(try want, text) else |e| try t.expectEqual(error.NotProven, e);
            }
            for ([_]usize{ 200 << 10, 600 << 10, 4 << 20 }) |memory| {
                const got = limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
                if (got) |text| try t.expectEqualStrings(try want, text) else |e| if (e != error.ExceededMemoryBudget)
                    try t.expectEqual(err orelse return e, e);
            }
        }
    };
    // Written and in cells, for each query and number of workers.
    try t.expect(looks >= 6 * 2 * 2 * 3 * 2);
}

test "engine: the look at the keys reads nothing else, unless a value may have no place in its column" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // One file has integers where the other has DOUBLEs, and its last one isn't a DOUBLE.
    const n = 1000;
    const ints = try a.alloc(i64, n);
    for (ints, 0..) |*one, i| one.* = @intCast(i);
    const bad = try a.dupe(i64, ints);
    bad[n - 1] = (1 << 53) + 1;
    const doubles = try a.alloc(f64, n);
    @memset(doubles, 1.5);
    const int: c.Meaning = .{ .int = .{} };
    for ([_][]const u8{ "0.parquet", "1.parquet" }, [_]c.Meaning{ int, c.Meaning.float64 }, [_]@FieldType(c.Column, "data"){
        .{ .int = bad },
        .{ .double = doubles },
    }) |name, meaning, data| {
        const out = try parquet.ParquetSink.init(a, &.{
            .{ .name = "k", .meaning = int },
            .{ .name = "v", .meaning = meaning },
            .{ .name = "w", .meaning = int },
        }, null);
        defer out.deinit();
        const sink = out.sink();
        try sink.write(sink.ctx, .{ .tile = .{ .len = n, .columns = &.{
            .{ .data = .{ .int = ints } },
            .{ .data = data },
            .{ .data = .{ .int = ints } },
        } } });
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = out.committed });
    }
    // Which columns the look leaves out.
    for ([_]struct { []const u8, []const u8, bool, []const u8 }{
        .{ "SELECT k, count(*), min(v), min(w) FROM", "GROUP BY k", false, "vw" },
        .{ "SELECT k, count(*), min(v), min(w) FROM", "WHERE v >= 0 GROUP BY k", false, "w" },
        .{ "SELECT k, v, count(*), min(w) FROM", "GROUP BY k, v", false, "w" },
        .{ "SELECT x.k, count(*), min(x.y), min(x.w) FROM (SELECT w, k, v AS y FROM", ") x GROUP BY x.k", false, "vw" },
        .{ "SELECT x.k, count(*), count(x.y), min(x.w) FROM (SELECT w, k, v::DOUBLE AS y FROM", ") x GROUP BY x.k", false, "w" },
        .{ "SELECT k, count(*), min(v), min(w) FROM", "GROUP BY k", true, "w" },
        .{ "SELECT k, count(*), min(w) FROM", "GROUP BY k", true, "w" },
    }) |case| {
        const select, const rest, const both, const want = case;
        const sql = try std.fmt.allocPrint(a, "{s} '{s}/{s}.parquet' {s} ORDER BY count(*) DESC, 1 LIMIT 2", .{
            select, tmp.path, if (both) "*" else "0", rest,
        });
        errdefer std.debug.print("in {s}\n", .{sql});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 2, .memory = 1 << 30 }, null, null);
        defer q.deinit();
        var looks: usize = 0;
        for (q.plan.attempts) |attempt| for (attempt.phases) |phase| {
            if (attempt.steps[phase.into.index()].op != .cells) continue;
            looks += 1;
            var names: std.ArrayList(u8) = .empty;
            const plan = attempt.steps[phase.arms[0].read.index()].op.read;
            for (plan.unread) |id| try names.appendSlice(a, q.plan.bound.sources[plan.source.index()].schema[id.index()].name);
            try t.expectEqualStrings(want, names.items);
        };
        try t.expectEqual(4, looks); // all workers write down, count in cells, and then each of them with fixed sizes
        for (q.plan.attempts, 0..) |_, i| {
            errdefer std.debug.print("attempt {d}\n", .{i});
            const said = limits.alone(a, &q, i, 1 << 30).text;
            if (both and std.mem.indexOf(u8, select, "min(v)") != null)
                try t.expectError(error.IntegerNotDouble, said)
            else
                _ = said catch |err| try t.expectEqual(error.NotProven, err);
        }
    }
}

/// The groups with the most different values, by counting one row after the other. A value of -1 is none.
fn mostValues(a: std.mem.Allocator, all: []const Row, limit: usize, rows_too: bool) ![]const u8 {
    const Of = struct { s: ?[]const u8, values: std.AutoHashMapUnmanaged(i64, void) = .empty, n: usize = 0, first: usize };
    var groups: std.StringArrayHashMapUnmanaged(Of) = .empty;
    for (all, 0..) |row, i| {
        const found = try groups.getOrPut(a, row.s orelse "none");
        if (!found.found_existing) found.value_ptr.* = .{ .s = row.s, .first = i };
        found.value_ptr.n += 1;
        if (row.v != -1) try found.value_ptr.values.put(a, row.v, {});
    }
    std.mem.sort(Of, groups.values(), {}, struct {
        fn before(_: void, x: Of, y: Of) bool {
            const m, const n = .{ x.values.count(), y.values.count() };
            return m > n or m == n and x.first < y.first;
        }
    }.before);
    var out: std.Io.Writer.Allocating = .init(a);
    for (groups.values()[0..@min(limit, groups.count())]) |of| {
        if (of.s) |s| try out.writer.print("{{\"s\":\"{s}\"", .{s}) else try out.writer.writeAll("{\"s\":null");
        try out.writer.print(",\"d\":{d}", .{of.values.count()});
        if (rows_too) try out.writer.print(",\"n\":{d}", .{of.n});
        try out.writer.writeAll("}\n");
    }
    return out.written();
}

test "engine: the groups with the most different values are the same by every way and at every limit" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cells: [2]usize = .{ 32 << 10, 16 << 10 };
    // Whether counting rows first settles it.
    for ([_]enum { ties, repeated }{ .ties, .repeated }) |kind| {
        var tmp = @import("../test_scratch.zig").tmpDir(.{});
        defer tmp.cleanup();
        const all = try a.alloc(Row, rows);
        for (all, 0..) |*row, i| {
            const number: i64 = @intCast(i);
            row.* = .{ .s = try std.fmt.allocPrint(a, "alone {d}", .{i}), .v = number };
            switch (kind) {
                // Forty groups have twelve values each, all but the last of them twice.
                .ties => if (i < 40 * 23) {
                    row.* = .{ .s = try std.fmt.allocPrint(a, "tie {d}", .{i % 40}), .v = @intCast(i / 40 % 12) };
                } else if (i < 1500) {
                    // The most rows of all, but no value, or only one.
                    row.* = if (i % 2 == 0) .{ .s = null, .v = -1 } else .{ .s = "one", .v = 7 };
                } else if (i < 1600) {
                    row.* = .{ .s = try std.fmt.allocPrint(a, "two {d}", .{i % 50}), .v = if (i < 1550) -1 else 3 };
                },
                // No group has two values, but some have many rows.
                .repeated => if (i < 2000) {
                    row.* = .{ .s = try std.fmt.allocPrint(a, "often {d}", .{i % 40}), .v = @intCast(i % 40) };
                } else if (i % 5 == 0) {
                    row.v = -1;
                },
            }
        }
        var prng: std.Random.DefaultPrng = .init(5);
        prng.random().shuffle(Row, all);
        try writeFile(a, tmp.dir, all, per_group, -1);
        const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
        for ([_]struct { what: []const u8, rows: bool, may_count: bool = true, skip: usize = 0, take: usize = 10 }{
            .{ .what = "SELECT s, count(DISTINCT v) AS d", .rows = false },
            .{ .what = "SELECT s, count(DISTINCT v) AS d", .rows = false, .skip = 17, .take = 3 },
            // The last one that is wanted comes after all groups that have twelve.
            .{ .what = "SELECT s, count(DISTINCT v) AS d", .rows = false, .skip = 38, .take = 3 },
            .{ .what = "SELECT s, count(DISTINCT v) AS d, count(*) AS n", .rows = true },
            .{ .what = "SELECT s, count(DISTINCT v) FILTER (WHERE v >= 0) AS d, count(*) AS n", .rows = true },
            // A row that isn't read again could be one for which this fails, as far as the plan knows.
            .{ .what = "SELECT s, count(DISTINCT CASE WHEN v >= 0 THEN v END) AS d", .rows = false, .may_count = false },
        }) |case| {
            const upto = case.skip + case.take;
            const sql = try std.fmt.allocPrint(a, "{s} FROM '{s}' GROUP BY s ORDER BY d DESC LIMIT {d} OFFSET {d}", .{ case.what, path, case.take, case.skip });
            errdefer std.debug.print("in {s}\n", .{sql});
            const skipped = try mostValues(a, all, case.skip, case.rows);
            const want = (try mostValues(a, all, upto, case.rows))[skipped.len..];
            var proven: usize = 0;
            var failed: usize = 0;
            for ([_]usize{ 1, 3, 8 }) |workers| {
                var q: query.Query = undefined;
                try q.init(t.allocator, sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true, .cells = cells }, null, null);
                defer q.deinit();
                for (q.plan.attempts, 0..) |attempt, n| {
                    errdefer std.debug.print("attempt {d}, {d} workers\n", .{ n, workers });
                    const counts = for (attempt.steps) |step| {
                        if (step.op == .cells) break true;
                    } else false;
                    const text = limits.alone(a, &q, n, 1 << 30).text catch |err| {
                        try t.expectEqual(error.NotProven, err);
                        try t.expect(counts);
                        failed += 1;
                        continue;
                    };
                    try t.expectEqualStrings(want, text);
                    proven += @intFromBool(counts);
                }
            }
            // Two sizes, with all workers and with fixed sizes, by three numbers of workers.
            try t.expectEqual(@as(usize, if (case.may_count) 2 * 2 * 3 else 0), proven + failed);
            try t.expectEqual(case.may_count and kind == .ties and upto <= 40, proven > 0);
            var memory: usize = 200 << 10;
            var enough = false;
            while (memory < 8 << 20) : (memory += memory / 3) {
                var before: ?bool = null;
                for ([_]usize{ 1, 3, 8 }) |workers| {
                    errdefer std.debug.print("{d} bytes, {d} workers\n", .{ memory, workers });
                    const said = limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true, .cells = cells });
                    if (said) |text| try t.expectEqualStrings(want, text) else |err| try t.expectEqual(error.ExceededMemoryBudget, err);
                    const answered = if (said) |_| true else |_| false;
                    try t.expectEqual(before orelse answered, answered);
                    before = answered;
                }
                try t.expect(before.? or !enough);
                enough = before.?;
            }
            try t.expect(enough);
        }
    }
}

test "engine: row counts can rule out keys for distinct texts only if enough texts remain" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try a.alloc(Row, 4096);
    for ([_]bool{ false, true }) |repeated| {
        var tmp = @import("../test_scratch.zig").tmpDir(.{});
        defer tmp.cleanup();
        // Key 0 has the most rows. When its texts repeat, key 1 wins despite missing the row cut.
        for (all, 0..) |*row, i| {
            const key = if (i % 8 == 0) 0 else if (i % 16 == 1) 1 else 2 + i % 61;
            const number: u32 = @intCast(i);
            row.* = .{
                .v = @intCast(key),
                .s = if (key == 0 and repeated) "same" else try std.fmt.allocPrint(a, "{x}", .{@bitReverse(number)}),
            };
        }
        try writeFile(a, tmp.dir, all, 1024, null);
        const stmt = "SELECT v, count(DISTINCT s) AS n FROM '{s}/x.parquet' GROUP BY v ORDER BY n DESC, v LIMIT 1";
        const sql = try std.fmt.allocPrint(a, stmt, .{tmp.path});
        const settings: @import("choose.zig").Settings = .{ .workers = 3, .memory = 1 << 30, .all_workers = true };
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, settings, null, null);
        defer q.deinit();
        shapes.forget();
        const first = limits.alone(a, &q, 0, 1 << 30).text;
        if (repeated) {
            try t.expectError(error.NotProven, first);
            try t.expectEqualStrings("{\"v\":1,\"n\":256}\n", try limits.answer(a, sql, settings));
        } else {
            try t.expectEqualStrings("{\"v\":0,\"n\":512}\n", try first);
            try t.expectEqual(all.len, shapes.rowsBy(.cells_by_code));
            try t.expect(shapes.rowsBy(.group_leaves_out) > all.len / 2);
        }
        // By their rows the first groups are certain, however often a text repeats.
        const by_rows = try std.fmt.allocPrint(a, "SELECT v, count(*) AS n, count(DISTINCT s) AS d, count(DISTINCT v) AS e " ++
            "FROM '{s}/x.parquet' GROUP BY v ORDER BY n DESC, v LIMIT 1", .{tmp.path});
        var counted: query.Query = undefined;
        try counted.init(t.allocator, by_rows, settings, null, null);
        defer counted.deinit();
        const looks = for (counted.plan.attempts[0].steps) |step| {
            if (step.op == .group) break step.op.group.loop == .candidates;
        } else false;
        try t.expect(looks);
        try t.expectEqualStrings(
            if (repeated) "{\"v\":0,\"n\":512,\"d\":1,\"e\":1}\n" else "{\"v\":0,\"n\":512,\"d\":512,\"e\":1}\n",
            try limits.alone(a, &counted, 0, 1 << 30).text,
        );
    }
}

test "engine: keys that are counted before their values are right, whatever a footer says of them" {
    const metadata = @import("../core/parquet/metadata.zig");
    const tools = @import("read/footer_tools.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const all = try a.alloc(Row, 4096);
    for (all, 0..) |*row, i| row.* = .{
        .v = @intCast(if (i % 8 == 0) i / 8 % 2 else 2 + i % 61),
        .s = try std.fmt.allocPrint(a, "{x}", .{@bitReverse(@as(u32, @intCast(i)))}),
    };
    try writeFile(a, tmp.dir, all, 1024, null);
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    const sql = try std.fmt.allocPrint(a, "SELECT v, count(*) AS n, count(DISTINCT s) AS d, min(s) AS e FROM '{s}' GROUP BY v ORDER BY n DESC, v LIMIT 3", .{path});
    const want = try limits.answer(a, sql, .{ .workers = 1, .scan_all = true });
    const bytes = try tmp.dir.readFileAlloc(t.io, "x.parquet", a, .unlimited);
    const Lie = enum { elsewhere, no_value, few_values, small };
    for ([_]Lie{ .elsewhere, .no_value, .few_values, .small }) |lie| {
        var meta = try metadata.open(a, bytes);
        for (meta.row_groups.items, 0..) |*group, g| {
            const key = &group.columns.items[1].meta_data.?;
            const st = &key.statistics.?;
            switch (lie) {
                // No row group has any of the keys that are wanted, or only one has.
                .elsewhere => {
                    st.min_value = &comptime std.mem.toBytes(@as(i64, 1000));
                    st.max_value = &comptime std.mem.toBytes(@as(i64, 4000));
                },
                .no_value => if (g > 0) {
                    st.* = .{ .null_count = 1024 };
                },
                .few_values => st.distinct_count = 1,
                .small => {
                    key.total_uncompressed_size = 1;
                    group.columns.items[0].meta_data.?.total_uncompressed_size = 1 << 40;
                },
            }
        }
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = try tools.refooted(a, bytes, &.{}, &meta) });
        for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("{t}, {d} workers\n", .{ lie, workers });
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true }, null, null);
            defer q.deinit();
            const looks = for (q.plan.attempts[0].steps) |step| {
                if (step.op == .group) break step.op.group.loop == .candidates;
            } else false;
            try t.expect(looks);
            try t.expectEqualStrings(want, try limits.alone(a, &q, 0, 1 << 30).text);
            var answered: usize = 0;
            var memory: usize = 128 << 10;
            while (memory <= 8 << 20) : (memory += memory / 2) {
                errdefer std.debug.print("{d} bytes\n", .{memory});
                const said = limits.answer(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
                if (said) |text| try t.expectEqualStrings(want, text) else |err| try t.expectEqual(error.ExceededMemoryBudget, err);
                answered += @intFromBool(if (said) |_| true else |_| false);
            }
            try t.expect(answered > 5);
        }
    }
}

test "engine: sorted dictionary keys with a limit go by runs, even if a footer lies about how few" {
    const metadata = @import("../core/parquet/metadata.zig");
    const tools = @import("read/footer_tools.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const schema: c.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} } },
        .{ .name = "v", .meaning = .{ .int = .{} } },
    };
    const per = 4000;
    const ks = try a.alloc(i64, per);
    const vs = try a.alloc(i64, per);

    // Honest sorted dictionary file: 4 disjoint row groups, 300 distinct keys per row group (dictionary-encoded).
    {
        const out = try parquet.ParquetSink.init(a, schema, null);
        defer out.deinit();
        out.options.cuts.rows = per;
        const sink = out.sink();
        for (0..4) |g| {
            for (ks, vs, 0..) |*k, *v, i| {
                k.* = @intCast(g * 1000 + i * 300 / per);
                v.* = @intCast(g * per + i);
            }
            try sink.write(sink.ctx, .{ .tile = .{ .len = per, .columns = &.{
                .{ .data = .{ .int = ks } },
                .{ .data = .{ .int = vs } },
            } } });
        }
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "sorted_dict.parquet", .data = out.committed });
    }
    const dict_path = try std.fs.path.join(a, &.{ tmp.path, "sorted_dict.parquet" });
    // Dense filter on a low-cardinality sorted dictionary (300 keys / 4000 rows) is counted by code in the reader.
    const dict_sql = try std.fmt.allocPrint(
        a,
        "SELECT k, count(*) AS n FROM '{s}' WHERE v % 4 < 3 GROUP BY k ORDER BY n DESC LIMIT 5",
        .{dict_path},
    );
    const dict_want = try limits.answer(a, dict_sql, .{ .workers = 1, .scan_all = true });
    for ([_]usize{ 1, 4 }) |workers| {
        shapes.forget();
        const got = try limits.answer(a, dict_sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true });
        try t.expectEqualStrings(dict_want, got);
        try t.expect(shapes.rowsBy(.group_by_times) > 0);
    }
    // Once too few rows survive (or a dictionary has too many entries, like sorted10m), the reader declines and
    // sorted dictionary tiles go by runs.
    const run_sql = try std.fmt.allocPrint(
        a,
        "SELECT k, count(*) AS n FROM '{s}' WHERE v % 10 = 0 GROUP BY k ORDER BY n DESC LIMIT 5",
        .{dict_path},
    );
    const run_want = try limits.answer(a, run_sql, .{ .workers = 1, .scan_all = true });
    for ([_]usize{ 1, 4 }) |workers| {
        shapes.forget();
        const got = try limits.answer(a, run_sql, .{ .workers = workers, .memory = 1 << 30, .all_workers = true });
        try t.expectEqualStrings(run_want, got);
        try t.expect(shapes.rowsBy(.group_by_run) > 0);
    }
    // With payload aggregates beside top-k count, runs stay off so two-pass cells can skip unused payload columns.
    const pay_sql = try std.fmt.allocPrint(
        a,
        "SELECT k, count(*) AS n, sum(v) AS s FROM '{s}' GROUP BY k ORDER BY n DESC LIMIT 5",
        .{dict_path},
    );
    const pay_want = try limits.answer(a, pay_sql, .{ .workers = 1, .scan_all = true });
    shapes.forget();
    try t.expectEqualStrings(pay_want, try limits.answer(a, pay_sql, .{ .workers = 4, .memory = 1 << 30, .all_workers = true }));
    try t.expectEqual(@as(usize, 0), shapes.rowsBy(.group_by_run));

    // False footers claiming 8 disjoint row groups with 10 keys each (80 total), while actually holding 16,000 distinct
    // keys: either sorted in the first half and unsorted in the second, or all sorted.
    const rgs = 8;
    const false_per = 4000;
    const fks = try a.alloc(i64, false_per);
    const fvs = try a.alloc(i64, false_per);
    const bounds = try a.alloc([2]i64, rgs);
    for (bounds, 0..) |*b, g| b.* = .{ @intCast(g * 10), @intCast(g * 10 + 9) };
    for ([_]struct { name: []const u8, unsorted_tail: bool }{
        .{ .name = "lie_tail.parquet", .unsorted_tail = true },
        .{ .name = "lie_sorted.parquet", .unsorted_tail = false },
    }) |shape| {
        var prng: std.Random.DefaultPrng = .init(19);
        const out = try parquet.ParquetSink.init(a, schema, null);
        defer out.deinit();
        out.options.cuts.rows = false_per;
        const sink = out.sink();
        for (0..rgs) |g| {
            for (fks, fvs, 0..) |*k, *v, i| {
                k.* = @intCast(g * 2000 + i / 2);
                v.* = @intCast(g * false_per + i);
            }
            if (shape.unsorted_tail and g >= rgs / 2) prng.random().shuffle(i64, fks);
            try sink.write(sink.ctx, .{ .tile = .{ .len = false_per, .columns = &.{
                .{ .data = .{ .int = fks } },
                .{ .data = .{ .int = fvs } },
            } } });
        }
        try sink.commit(sink.ctx);
        var meta = try metadata.open(a, out.committed);
        for (meta.row_groups.items, 0..) |*rg, g| {
            var st = &rg.columns.items[0].meta_data.?.statistics.?;
            st.min_value = std.mem.asBytes(&bounds[g][0]);
            st.max_value = std.mem.asBytes(&bounds[g][1]);
            st.min = null;
            st.max = null;
        }
        const lied = try tools.refooted(a, out.committed, &.{}, &meta);
        try tmp.dir.writeFile(t.io, .{ .sub_path = shape.name, .data = lied });

        const path = try std.fs.path.join(a, &.{ tmp.path, shape.name });
        for ([_][]const u8{ "", "WHERE v % 4 < 3" }) |filter| {
            const sql = try std.fmt.allocPrint(
                a,
                "SELECT k, count(*) AS n FROM '{s}' {s} GROUP BY k ORDER BY n DESC LIMIT 5",
                .{ path, filter },
            );
            errdefer std.debug.print("in {s}\n", .{sql});
            const want = try limits.answer(a, sql, .{ .workers = 1, .scan_all = true });
            const cells: [2]usize = .{ 64 << 10, 16 << 10 };
            for ([_]usize{ 1, 4 }) |workers| {
                var enough = false;
                var refused: usize = 0;
                var memory: usize = 128 << 10;
                while (memory <= 8 << 20) : (memory += memory / 3) {
                    errdefer std.debug.print("{s}, {d} workers, {d} bytes\n", .{ shape.name, workers, memory });
                    const said = limits.answer(a, sql, .{
                        .workers = workers,
                        .memory = memory,
                        .all_workers = true,
                        .cells = cells,
                    });
                    if (said) |text| try t.expectEqualStrings(want, text) else |err| try t.expectEqual(error.ExceededMemoryBudget, err);
                    const answered = if (said) |_| true else |_| false;
                    try t.expect(answered or !enough);
                    enough = answered;
                    refused += @intFromBool(!answered);
                }
                try t.expect(enough and refused > 0);
            }
        }
    }
}
