const std = @import("std");
const t = std.testing;
const query = @import("query.zig");

const CountingAllocator = struct {
    child: std.mem.Allocator,
    lock: std.Io.Mutex = .init,
    live_bytes: usize = 0,
    peak_bytes: usize = 0,

    fn allocator(self: *CountingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.lock.lockUncancelable(t.io);
        defer self.lock.unlock(t.io);
        const ptr = self.child.rawAlloc(len, alignment, ret) orelse return null;
        self.live_bytes += len;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return ptr;
    }

    fn resize(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.lock.lockUncancelable(t.io);
        defer self.lock.unlock(t.io);
        if (!self.child.rawResize(buf, alignment, new_len, ret)) return false;
        self.live_bytes = self.live_bytes - buf.len + new_len;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return true;
    }

    fn remap(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.lock.lockUncancelable(t.io);
        defer self.lock.unlock(t.io);
        const ptr = self.child.rawRemap(buf, alignment, new_len, ret) orelse return null;
        self.live_bytes = self.live_bytes - buf.len + new_len;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return ptr;
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.lock.lockUncancelable(t.io);
        defer self.lock.unlock(t.io);
        self.live_bytes -= buf.len;
        self.child.rawFree(buf, alignment, ret);
    }
};

fn runJsonl(alloc: std.mem.Allocator, sql: []const u8, workers: usize, mem: ?usize) ![]u8 {
    var q: query.Query = undefined;
    try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .memory = mem }, null, null);
    defer q.deinit();
    var aw: std.Io.Writer.Allocating = .init(t.allocator);
    errdefer aw.deinit();
    var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
    _ = try q.run(alloc, sink.sink());
    return aw.toOwnedSlice();
}

fn expectAtWorkers(sql: []const u8, want: []const u8) !void {
    for ([_]usize{ 1, 3, 8 }) |workers| {
        var counting: CountingAllocator = .{ .child = t.allocator };
        const got = try runJsonl(counting.allocator(), sql, workers, 64 << 20);
        defer t.allocator.free(got);
        try t.expectEqual(@as(usize, 0), counting.live_bytes);
        try t.expectEqualStrings(want, got);
    }
}

test "engine outer: RIGHT JOIN preserves B order (frozen db97b030 check) and A-within-B across 1, 3, 8 workers" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // A = 1..100, B = [101, 1]: LIMIT 1 must emit (101, NULL) at 1, 3, 8 workers (docs/capabilities.md:60).
    var a_csv: std.Io.Writer.Allocating = .init(a);
    try a_csv.writer.writeAll("k,av\n");
    for (1..101) |i| try a_csv.writer.print("{d},{d}\n", .{ i, i * 10 });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "a100.csv", .data = a_csv.written() });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "b2.csv", .data = "k,bv\n101,x\n1,y\n" });

    const a100 = try std.fs.path.join(a, &.{ tmp.path, "a100.csv" });
    const b2 = try std.fs.path.join(a, &.{ tmp.path, "b2.csv" });

    const sql_lim1 = try std.fmt.allocPrint(a, "SELECT b.k AS bk, a.k AS ak FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k LIMIT 1", .{ a100, b2 });
    try expectAtWorkers(sql_lim1, "{\"bk\":101,\"ak\":null}\n");

    const sql_all = try std.fmt.allocPrint(a, "SELECT b.k AS bk, a.k AS ak, a.av, b.bv FROM '{s}' AS a RIGHT OUTER JOIN '{s}' AS b ON a.k = b.k", .{ a100, b2 });
    try expectAtWorkers(sql_all, "{\"bk\":101,\"ak\":null,\"av\":null,\"bv\":\"x\"}\n{\"bk\":1,\"ak\":1,\"av\":10,\"bv\":\"y\"}\n");

    // SELECT * keeps [A..., B...] column order with DuckDB duplicate-name suffixing (k, av, k_1, bv).
    const sql_star = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ a100, b2 });
    try expectAtWorkers(sql_star, "{\"k\":null,\"av\":null,\"k_1\":101,\"bv\":\"x\"}\n{\"k\":1,\"av\":10,\"k_1\":1,\"bv\":\"y\"}\n");
}

test "engine outer: RIGHT JOIN duplicates, NULL/NaN/-0.0 keys, residuals, WHERE, pruned sides, LIMIT, chains, tight memory" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Multi-match keys, NULL keys on both sides, unmatched on both sides.
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "a.csv",
        .data = "k,av\n1,10\n1,20\n2,30\n,40\n9,90\n",
    });
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "b.csv",
        .data = "k,bv\n3,300\n1,100\n,500\n2,200\n",
    });
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "c.csv",
        .data = "k,cv\n1,1000\n4,4000\n",
    });
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "empty.csv",
        .data = "k,v\n",
    });
    // Float keys: NaN = NaN and -0.0 = +0.0 match; NULL does not.
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "fa.csv",
        .data = "k,av\nNaN,1\n-0.0,2\n,3\n5.0,4\n",
    });
    try tmp.dir.writeFile(t.io, .{
        .sub_path = "fb.csv",
        .data = "k,bv\n0.0,10\nNaN,20\n,30\n7.0,40\n",
    });

    const pa = try std.fs.path.join(a, &.{ tmp.path, "a.csv" });
    const pb = try std.fs.path.join(a, &.{ tmp.path, "b.csv" });
    const pc = try std.fs.path.join(a, &.{ tmp.path, "c.csv" });
    const pempty = try std.fs.path.join(a, &.{ tmp.path, "empty.csv" });
    const pfa = try std.fs.path.join(a, &.{ tmp.path, "fa.csv" });
    const pfb = try std.fs.path.join(a, &.{ tmp.path, "fb.csv" });

    // 1. Multi-match + NULL keys: B order (3, 1, NULL, 2), A within B (10, 20 for k=1).
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.k AS ak, a.av, b.k AS bk, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"ak\":null,\"av\":null,\"bk\":3,\"bv\":300}\n" ++
            "{\"ak\":1,\"av\":10,\"bk\":1,\"bv\":100}\n" ++
            "{\"ak\":1,\"av\":20,\"bk\":1,\"bv\":100}\n" ++
            "{\"ak\":null,\"av\":null,\"bk\":null,\"bv\":500}\n" ++
            "{\"ak\":2,\"av\":30,\"bk\":2,\"bv\":200}\n",
    );

    // 2. Residual ON: A-only (a.av > 15) filters A before join; B-only (b.bv < 150) keeps failing B rows NULL-padded!
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.k AS bk, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k AND a.av > 15 AND b.bv < 150", .{ pa, pb }),
        "{\"av\":null,\"bk\":3,\"bv\":300}\n" ++
            "{\"av\":20,\"bk\":1,\"bv\":100}\n" ++
            "{\"av\":null,\"bk\":null,\"bv\":500}\n" ++
            "{\"av\":null,\"bk\":2,\"bv\":200}\n",
    );

    // 3. Cross-side non-equi ON residual + WHERE on NULL-padded A (a.k IS NULL must NOT push into A!).
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.k AS bk, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k AND a.av * 10 > b.bv WHERE a.k IS NULL", .{ pa, pb }),
        "{\"av\":null,\"bk\":3,\"bv\":300}\n" ++
            "{\"av\":null,\"bk\":null,\"bv\":500}\n",
    );

    // 4. WHERE on preserved side B (b.k >= 2).
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.k AS bk FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k WHERE b.k >= 2", .{ pa, pb }),
        "{\"av\":null,\"bk\":3}\n{\"av\":30,\"bk\":2}\n",
    );

    // 5. NaN = NaN and -0.0 = +0.0 match; NULL does not.
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pfa, pfb }),
        "{\"av\":2,\"bv\":10}\n{\"av\":1,\"bv\":20}\n{\"av\":null,\"bv\":30}\n{\"av\":null,\"bv\":40}\n",
    );

    // 6. Pruned sides with 0 output columns: left-only, right-only, and count(*) (both sides pruned).
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"bv\":300}\n{\"bv\":100}\n{\"bv\":100}\n{\"bv\":500}\n{\"bv\":200}\n",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"av\":null}\n{\"av\":10}\n{\"av\":20}\n{\"av\":null}\n{\"av\":30}\n",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"n\":5}\n",
    );

    // 7. Empty sides (0-row filtered input and LIMIT 0 inside each side).
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM (SELECT k, av FROM '{s}' WHERE k < 0) AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"av\":null,\"bv\":300}\n{\"av\":null,\"bv\":100}\n{\"av\":null,\"bv\":500}\n{\"av\":null,\"bv\":200}\n",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM '{s}' AS a RIGHT JOIN (SELECT k, bv FROM '{s}' WHERE k < 0) AS b ON a.k = b.k", .{ pa, pb }),
        "",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM (SELECT k, av FROM '{s}' LIMIT 0) AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pb }),
        "{\"av\":null,\"bv\":300}\n{\"av\":null,\"bv\":100}\n{\"av\":null,\"bv\":500}\n{\"av\":null,\"bv\":200}\n",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM '{s}' AS a RIGHT JOIN (SELECT k, bv FROM '{s}' LIMIT 0) AS b ON a.k = b.k", .{ pa, pb }),
        "",
    );

    // 7b. Composite key with partial NULLs ((1, NULL) != (1, NULL)) and mixed-type key (INT = DOUBLE).
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ca.csv", .data = "k1,k2,av\n1,10,1\n1,,2\n2,20,3\n" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "cb.csv", .data = "k1,k2,bv\n1,,10\n1,10,20\n2,20,30\n" });
    const pca = try std.fs.path.join(a, &.{ tmp.path, "ca.csv" });
    const pcb = try std.fs.path.join(a, &.{ tmp.path, "cb.csv" });
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k1 = b.k1 AND a.k2 = b.k2", .{ pca, pcb }),
        "{\"av\":null,\"bv\":10}\n{\"av\":1,\"bv\":20}\n{\"av\":3,\"bv\":30}\n",
    );
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pfb }),
        "{\"av\":null,\"bv\":10}\n{\"av\":null,\"bv\":20}\n{\"av\":null,\"bv\":30}\n{\"av\":null,\"bv\":40}\n",
    );
    // Unused helper file placeholder cleanup not needed; pempty unused.
    _ = pempty;

    // 8. Chained RIGHT JOINs: (A RIGHT JOIN B) RIGHT JOIN C.
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv, c.k AS ck, c.cv FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.k = b.k RIGHT JOIN '{s}' AS c ON b.k = c.k", .{ pa, pb, pc }),
        "{\"av\":10,\"bv\":100,\"ck\":1,\"cv\":1000}\n" ++
            "{\"av\":20,\"bv\":100,\"ck\":1,\"cv\":1000}\n" ++
            "{\"av\":null,\"bv\":null,\"ck\":4,\"cv\":4000}\n",
    );

    // 9. RIGHT JOIN over UNION ALL on both left and right sides.
    try expectAtWorkers(
        try std.fmt.allocPrint(a, "SELECT a.av, b.bv FROM (SELECT k, av FROM '{s}' WHERE k = 1 UNION ALL SELECT k, av FROM '{s}' WHERE k = 2) AS a RIGHT JOIN '{s}' AS b ON a.k = b.k", .{ pa, pa, pb }),
        "{\"av\":null,\"bv\":300}\n{\"av\":10,\"bv\":100}\n{\"av\":20,\"bv\":100}\n{\"av\":null,\"bv\":500}\n{\"av\":30,\"bv\":200}\n",
    );

    // 10. Tight memory sweep on Parquet RIGHT JOIN: either exact answer or clean ExceededMemoryBudget, 0 bytes leaked.
    const bloom = "ci/fixtures/parquet/bloom_keys.parquet";
    const sql_tight = try std.fmt.allocPrint(a, "SELECT b.k AS bk, count(*) AS n FROM '{s}' AS a RIGHT JOIN '{s}' AS b ON a.id = b.k GROUP BY b.k ORDER BY b.k", .{ bloom, pb });
    const want_tight = "{\"bk\":1,\"n\":1}\n{\"bk\":2,\"n\":1}\n{\"bk\":3,\"n\":1}\n{\"bk\":null,\"n\":1}\n";
    for ([_]usize{ 1, 3, 8 }) |workers| {
        var succeeded: usize = 0;
        var refused: usize = 0;
        var limit: usize = 4 << 20;
        while (limit > 0) : (limit = if (limit > 256 << 10) limit - (256 << 10) else if (limit > 32 << 10) limit - (32 << 10) else 0) {
            var counting: CountingAllocator = .{ .child = t.allocator };
            if (runJsonl(counting.allocator(), sql_tight, workers, limit)) |got| {
                defer t.allocator.free(got);
                try t.expectEqual(@as(usize, 0), counting.live_bytes);
                try t.expectEqualStrings(want_tight, got);
                succeeded += 1;
            } else |err| {
                try t.expectEqual(@as(usize, 0), counting.live_bytes);
                try t.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
                refused += 1;
            }
        }
        try t.expect(succeeded > 0 and refused > 0);
    }
}

test "engine outer: NOT (x OR y) in ON is asked of pairs, so a row without a match can't fail in y" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "l.csv", .data = "k\n1\n" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "r.csv", .data = "k,d\n2,0\n" });
    const l = try std.fs.path.join(a, &.{ tmp.path, "l.csv" });
    const r = try std.fs.path.join(a, &.{ tmp.path, "r.csv" });
    const on = "l.k = r.k AND NOT (l.k = 9 OR 1 // r.d > 0)";
    try expectAtWorkers(try std.fmt.allocPrint(a, "SELECT l.k FROM '{s}' AS l LEFT JOIN '{s}' AS r ON {s}", .{ l, r, on }), "{\"k\":1}\n");
    try expectAtWorkers(try std.fmt.allocPrint(a, "SELECT l.k FROM '{s}' AS r RIGHT JOIN '{s}' AS l ON {s}", .{ r, l, on }), "{\"k\":1}\n");
}

test "engine outer: UNION ALL left side into INNER and LEFT JOIN at 1 and 8 workers under counting allocator" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    try tmp.dir.writeFile(t.io, .{
        .sub_path = "dim.csv",
        .data = "k,v\n0,10\n0,20\n2,30\n16,40\n999999,50\n,60\n",
    });
    const dim = try std.fs.path.join(a, &.{ tmp.path, "dim.csv" });
    const bloom = "ci/fixtures/parquet/bloom_keys.parquet";

    const sqls = [_][]const u8{
        try std.fmt.allocPrint(a, "SELECT u.id, d.v FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') AS u INNER JOIN '{s}' AS d ON u.id = d.k", .{ bloom, bloom, dim }),
        try std.fmt.allocPrint(a, "SELECT u.id, d.v FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') AS u LEFT JOIN '{s}' AS d ON u.id = d.k AND u.id + d.v > 15", .{ bloom, bloom, dim }),
        try std.fmt.allocPrint(a, "SELECT u.id, d.v FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') AS u LEFT JOIN '{s}' AS d ON u.id = d.k LIMIT 5", .{ bloom, bloom, dim }),
        try std.fmt.allocPrint(a, "SELECT u.id, d.v FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') AS u LEFT JOIN '{s}' AS d ON u.id = d.k LIMIT 4050", .{ bloom, bloom, dim }),
        try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(d.v) AS sv FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') AS u LEFT JOIN '{s}' AS d ON u.id = d.k", .{ bloom, bloom, bloom, dim }),
    };

    for (sqls) |sql| {
        var c1: CountingAllocator = .{ .child = t.allocator };
        const r1 = try runJsonl(c1.allocator(), sql, 1, 64 << 20);
        defer t.allocator.free(r1);
        try t.expectEqual(@as(usize, 0), c1.live_bytes);

        var c8: CountingAllocator = .{ .child = t.allocator };
        const r8 = try runJsonl(c8.allocator(), sql, 8, 64 << 20);
        defer t.allocator.free(r8);
        try t.expectEqual(@as(usize, 0), c8.live_bytes);

        try t.expectEqualStrings(r1, r8);
    }
}
