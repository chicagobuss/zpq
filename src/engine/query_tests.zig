//! SQL to rows, through the real readers and steps. Here memory ends once the first rows are out.

const std = @import("std");
const c = @import("contract.zig");
const query = @import("query.zig");
const parquet = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const fs = @import("../local_fs.zig");
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;
const t = std.testing;

/// Takes the rows for good, like standard output. After the first of them there is no memory until the attempt has
/// ended, and `meanwhile` something else may happen.
const Out = struct {
    rows: std.ArrayList(i64) = .empty,
    meanwhile: ?*const fn (*World) anyerror!void,
    world: *World,
    /// Whether memory ends then.
    ends: bool = true,
    failed: bool = false,
    full: std.atomic.Value(bool) = .init(false),

    fn sink(out: *Out) c.Sink {
        return .{ .ctx = out, .mode = .resumable, .write = write, .commit = commit, .abort = abort };
    }
    fn write(ctx: *anyopaque, offer: c.Offer) !void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        for (offer.tile.columns[0].data.int, 0..) |row, lane| {
            if (c.isSet(offer.tile.keep, lane)) try out.rows.append(t.allocator, row);
        }
        if (out.failed or out.full.load(.monotonic)) return;
        // First the memory: until it runs out, the other workers go on, and may be done before anything else happens.
        if (out.ends) out.full.store(true, .monotonic);
        if (out.meanwhile) |happens| try happens(out.world);
        if (!out.ends) out.meanwhile = null;
    }
    fn commit(_: *anyopaque) !void {}
    fn abort(ctx: *anyopaque) void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        out.failed = true;
        out.full.store(false, .monotonic);
    }

    fn allocator(out: *Out) std.mem.Allocator {
        return .{ .ptr = out, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn refuses(ctx: *anyopaque) bool {
        const out: *Out = @ptrCast(@alignCast(ctx));
        return out.full.load(.monotonic);
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        return if (refuses(ctx)) null else t.allocator.rawAlloc(len, alignment, ret);
    }
    fn resize(ctx: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) bool {
        return !(refuses(ctx) and len > old.len) and t.allocator.rawResize(old, alignment, len, ret);
    }
    fn remap(ctx: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return if (refuses(ctx) and len > old.len) null else t.allocator.rawRemap(old, alignment, len, ret);
    }
    fn free(_: *anyopaque, old: []u8, alignment: std.mem.Alignment, ret: usize) void {
        t.allocator.rawFree(old, alignment, ret);
    }
};

/// Where the rows come from, and what can happen to them.
/// A file or an object, and what becomes of it while a query reads it.
const World = struct {
    path: []const u8,
    old: []const u8,
    new: []const u8,
    /// Where a file waits that takes the place of the other one.
    next: []const u8 = "",
    server: ?*FakeS3 = null,
    sql: ?[]const u8 = null,

    fn reset(w: *World) !void {
        if (w.server) |server| return server.serveBytes("obj", w.old);
        try std.Io.Dir.cwd().writeFile(t.io, .{ .sub_path = w.path, .data = w.old });
    }
    fn replaced(w: *World) !void {
        if (w.server) |server| return server.serveBytes("obj", w.new);
        try std.Io.Dir.cwd().writeFile(t.io, .{ .sub_path = w.next, .data = w.new });
        try fs.rename(w.next, w.path);
    }
    fn deleted(w: *World) !void {
        try std.Io.Dir.cwd().deleteFile(t.io, w.path);
    }
};

/// Run it, and expect all of `want`, or `failure` after a first part of `want`.
fn runs(world: *World, transport: ?*query.Transport, meanwhile: ?*const fn (*World) anyerror!void, want: []const i64, failure: ?anyerror) !void {
    var buffer: [512]u8 = undefined;
    const sql = world.sql orelse try std.fmt.bufPrint(&buffer, "SELECT * FROM '{s}'", .{world.path});
    for ([_]usize{ 2, 8 }) |workers| {
        // If everything is decoded before the first row is written, nothing asks for memory any more. Then the first
        // attempt is enough and has the whole answer, and another try has to show what the second one does.
        for (0..100) |_| {
            try world.reset();
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, transport, null);
            defer q.deinit();
            var out: Out = .{ .world = world, .meanwhile = meanwhile };
            defer out.rows.deinit(t.allocator);
            const ran = q.run(out.allocator(), out.sink());
            if (!out.failed) {
                try t.expectEqual(0, try ran);
                try t.expectEqualSlices(i64, want, out.rows.items);
                continue;
            }
            try t.expect(out.rows.items.len > 0);
            if (failure) |err| {
                try t.expectError(err, ran);
                try t.expect(out.rows.items.len <= want.len); // all, if they were waiting by then
                try t.expectEqualSlices(i64, want[0..out.rows.items.len], out.rows.items);
            } else {
                try t.expect(try ran > 0);
                try t.expectEqualSlices(i64, want, out.rows.items);
            }
            break;
        } else return error.OneAttemptWasAlwaysEnough;
    }
}

test "engine query: a frame that goes as far as an INTERVAL holds where a time is less than minus infinity" {
    // Nothing that is added moves an infinite time. All others move, also the one before the first of them.
    const least = std.math.minInt(i64);
    for ([_]c.Meaning.TimeUnit{ .micros, .nanos }, [_]i64{ 1_000_000, 1_000_000_000 }) |unit, second| {
        const later = least + second + @divExact(second, 2);
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const made = try parquet.ParquetSink.init(a, &.{
            .{ .name = "k", .meaning = .{ .int = .{} } },
            .{ .name = "at", .meaning = .{ .timestamp = .{ .unit = unit, .utc = false } } },
        }, null);
        defer made.deinit();
        const into = made.sink();
        try into.write(into.ctx, .{ .tile = .{ .len = 5, .columns = &.{
            .{ .data = .{ .int = &.{ 100, 10_000, 1, 10, 1_000 } } },
            .{ .data = .{ .int = &.{ least + 2, std.math.maxInt(i64), least, least + 1, later } } },
        } } });
        try into.commit(into.ctx);
        const files = [_]query.MemoryFile{.{ .name = "t.parquet", .bytes = made.committed }};
        for ([_][]const u8{
            "at RANGE BETWEEN CURRENT ROW AND INTERVAL 1 SECOND FOLLOWING",
            "at DESC RANGE BETWEEN INTERVAL 1 SECOND PRECEDING AND CURRENT ROW",
        }) |over| {
            errdefer std.debug.print("{t}, {s}\n", .{ unit, over });
            const form = "SELECT sum(k) OVER (ORDER BY {s}) AS s FROM 't.parquet' ORDER BY k";
            const sql = try std.fmt.allocPrint(a, form, .{over});
            var q: query.Query = undefined;
            try q.initMemory(t.allocator, sql, &files, .{}, null);
            defer q.deinit();
            var said: std.Io.Writer.Allocating = .init(a);
            var lines = query.jsonl.Sink.init(q.schema(), &said.writer, null);
            _ = try q.run(t.allocator, lines.sink());
            const want = "{\"s\":111}\n{\"s\":10}\n{\"s\":100}\n{\"s\":1000}\n{\"s\":10000}\n";
            try t.expectEqualStrings(want, said.written());
        }
    }
}

test "engine query: files in the caller's memory are read from there, whatever their names look like" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const made = try parquet.ParquetSink.init(a, &.{.{ .name = "k", .meaning = .{ .int = .{} } }}, null);
    defer made.deinit();
    const into = made.sink();
    try into.write(into.ctx, .{ .tile = .{ .len = 3, .columns = &.{.{ .data = .{ .int = &.{ 5, 7, 9 } } }} } });
    try into.commit(into.ctx);
    const files = [_]query.MemoryFile{
        .{ .name = "t.parquet", .bytes = made.committed },
        .{ .name = "s3://b/t.parquet", .bytes = made.committed },
        .{ .name = "https://example.com/t.csv", .bytes = "k\n5\n7\n9\n" },
    };
    for (files) |file| {
        errdefer std.debug.print("in {s}\n", .{file.name});
        const sql = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' WHERE k > 5", .{file.name});
        var q: query.Query = undefined;
        try q.initMemory(t.allocator, sql, &files, .{}, null);
        defer q.deinit();
        var said: std.Io.Writer.Allocating = .init(a);
        var lines = query.jsonl.Sink.init(q.schema(), &said.writer, null);
        _ = try q.run(t.allocator, lines.sink());
        try t.expectEqualStrings("{\"k\":7}\n{\"k\":9}\n", said.written());
    }
}

test "engine query: wherever a query names a column of a CSV file, all of its values are looked at for its type" {
    const files = [_]query.MemoryFile{
        .{ .name = "t.csv", .bytes = "k,v,W,a.b,k\n1,2,x,4,5\n2,3.5,y,5,6\n3,,,6,7\n" },
        .{ .name = "o.csv", .bytes = "k,z\n1,1\n2,2\n" },
        .{ .name = "none.csv", .bytes = "1,2.5\n2,3.5\n" },
    };
    // The columns of the first file that are asked for, by letter, in the file's order.
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT count(*) AS n FROM 't.csv'", "" },
        .{ "SELECT count(*) OVER () AS n FROM 't.csv'", "" },
        .{ "SELECT max(V) AS v FROM 't.csv' WHERE k > 1", "kv" },
        .{ "SELECT \"w\" FROM 't.csv'", "w" },
        .{ "SELECT t.k_1 FROM 't.csv' t", "2" },
        .{ "SELECT \"a.b\" FROM 't.csv'", "b" },
        .{ "SELECT a.b FROM 't.csv'", "b" },
        .{ "SELECT max(A.B) AS n FROM 't.csv'", "b" },
        .{ "SELECT * FROM 't.csv'", "kvwb2" },
        .{ "SELECT t.* FROM 't.csv' t WHERE k = 1", "kvwb2" },
        .{ "SELECT k FROM (SELECT * FROM 't.csv')", "kvwb2" },
        .{ "SELECT count(*) AS n FROM 't.csv' GROUP BY v HAVING max(w) > 'a'", "vw" },
        .{ "SELECT sum(k) FILTER (WHERE v > 1) AS n FROM 't.csv'", "kv" },
        .{ "SELECT k FROM 't.csv' ORDER BY v DESC LIMIT 1", "kv" },
        .{ "SELECT CASE WHEN w = 'x' THEN CAST(v AS DOUBLE) END AS c FROM 't.csv'", "vw" },
        .{ "SELECT rank() OVER (PARTITION BY w ORDER BY v) AS r FROM 't.csv'", "vw" },
        .{ "SELECT k FROM 't.csv' QUALIFY rank() OVER (ORDER BY v) = 1", "kv" },
        .{ "SELECT sum(z) AS s FROM 't.csv' t JOIN 'o.csv' o USING (k)", "k" },
        .{ "SELECT sum(z) AS s FROM 't.csv' t JOIN 'o.csv' o ON t.k = o.k", "k" },
        .{ "WITH c AS (SELECT v AS n FROM 't.csv') SELECT max(n) AS n FROM c", "v" },
        .{ "SELECT v FROM 't.csv' t WHERE EXISTS (SELECT 1 FROM 'o.csv' o WHERE o.k = t.k)", "kv" },
        .{ "SELECT v FROM 't.csv' WHERE k IN (SELECT k FROM 'o.csv')", "kv" },
        .{ "SELECT w FROM 't.csv' WHERE v BETWEEN 1 AND 3 UNION ALL SELECT w FROM 't.csv'", "vw" },
        .{ "SELECT column1 FROM 'none.csv'", "v" },
        .{ "SELECT max(column0) AS n FROM 'none.csv'", "k" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var q: query.Query = undefined;
        try q.initMemory(t.allocator, case[0], &files, .{}, null);
        defer q.deinit();
        const asked = @import("read/snapshot.zig").file(q.bound.sources[0], 0).?.format.csv.asked;
        const letters = "kvwb2";
        for (letters[0..q.bound.sources[0].schema.len], 0..) |letter, i|
            try t.expectEqual(std.mem.indexOfScalar(u8, case[1], letter) != null, if (asked) |some| some[i] else true);
        var said: std.Io.Writer.Allocating = .init(t.allocator);
        defer said.deinit();
        var lines = query.jsonl.Sink.init(q.schema(), &said.writer, null);
        _ = try q.run(t.allocator, lines.sink());
        try t.expect(said.written().len > 0);
    }
}

test "engine query: another attempt goes on after the rows that are out, but not into another file" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const want = try a.alloc(i64, 60_000);
    var old: std.Io.Writer.Allocating = .init(a);
    var new: std.Io.Writer.Allocating = .init(a);
    try old.writer.writeAll("k\n");
    try new.writer.writeAll("k\n");
    for (want, 100_000..) |*row, k| {
        row.* = @intCast(k);
        try old.writer.print("{d}\n", .{k});
        try new.writer.print("{d}\n", .{k + 1});
    }
    var world: World = .{
        .path = try std.fs.path.join(a, &.{ tmp.path, "x.csv" }),
        .next = try std.fs.path.join(a, &.{ tmp.path, "new" }),
        .old = old.written(),
        .new = new.written(),
    };
    // Windows refuses to rename over or unlink a file while a mapping is held open.
    const actions: []const ?*const fn (*World) anyerror!void = if (comptime @import("builtin").os.tag == .windows)
        &.{null}
    else
        &.{ null, World.replaced, World.deleted };
    for (actions) |meanwhile| {
        try runs(&world, null, meanwhile, want, if (meanwhile == null) null else error.SourceChanged);
    }
}

test "engine query: another attempt goes on after rows of a join with the largest groups, whose keys were counted first" {
    const largest = @import("largest_tests.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try a.alloc(largest.Row, 4096);
    for (all, 0..) |*row, i| row.* = .{
        .v = @intCast(if (i % 8 == 0) i / 8 % 2 else 2 + i % 61),
        .s = try std.fmt.allocPrint(a, "{x}", .{@bitReverse(@as(u32, @intCast(i)))}),
    };
    try largest.writeFile(a, tmp.dir, all, 1024, null);
    const want = try a.alloc(i64, 60_000);
    var rows: std.Io.Writer.Allocating = .init(a);
    try rows.writer.writeAll("k\n");
    for (want, 100_000..) |*row, k| {
        row.* = @intCast(k);
        try rows.writer.print("{d}\n", .{k});
    }
    const path = try std.fs.path.join(a, &.{ tmp.path, "k.csv" });
    var world: World = .{ .path = path, .old = rows.written(), .new = "", .sql = try std.fmt.allocPrint(
        a,
        "SELECT k.k, l.d FROM '{s}' k JOIN (SELECT v, count(*) AS n, count(DISTINCT s) AS d FROM '{s}/x.parquet' " ++
            "GROUP BY v ORDER BY n DESC LIMIT 3) l ON k.k // 100000 = l.v",
        .{ path, tmp.path },
    ) };
    var q: query.Query = undefined;
    try world.reset();
    try q.init(t.allocator, world.sql.?, .{ .workers = 2, .all_workers = true, .memory = 64 << 20 }, null, null);
    defer q.deinit();
    const looks = for (q.plan.attempts[0].steps) |step| {
        if (step.op == .group) break step.op.group.loop == .candidates;
    } else false;
    try t.expect(looks);
    try runs(&world, null, null, want, null);
}

test "engine query: a file that is read twice has to be the same one both times" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const want = try a.alloc(i64, 2 * 20_000);
    var old: std.Io.Writer.Allocating = .init(a);
    try old.writer.writeAll("k\n");
    for (0..want.len / 2) |k| {
        want[k] = @intCast(k);
        want[want.len / 2 + k] = @intCast(k + 1);
        try old.writer.print("{d}\n", .{k});
    }
    var world: World = .{
        .path = try std.fs.path.join(a, &.{ tmp.path, "x.csv" }),
        .next = try std.fs.path.join(a, &.{ tmp.path, "new" }),
        .old = old.written(),
        .new = "k\n7\n",
    };
    const twice = "WITH x AS (SELECT k FROM '{s}') SELECT k FROM x UNION ALL SELECT k + 1 AS k FROM x";
    const sql = try std.fmt.allocPrint(a, twice, .{world.path});
    // Windows refuses to rename over or unlink a file while a mapping is held open.
    const actions: []const ?*const fn (*World) anyerror!void = if (comptime @import("builtin").os.tag == .windows)
        &.{null}
    else
        &.{ null, World.replaced, World.deleted };
    for (actions) |meanwhile| {
        try world.reset();
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 3, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        // Only the attempt that keeps nothing it can read again.
        q.plan.attempts = q.plan.attempts[q.plan.attempts.len - 1 ..];
        var out: Out = .{ .world = &world, .meanwhile = meanwhile, .ends = false };
        defer out.rows.deinit(t.allocator);
        const ran = q.run(t.allocator, out.sink());
        if (meanwhile == null) {
            _ = try ran;
            try t.expectEqualSlices(i64, want, out.rows.items);
        } else {
            try t.expectError(error.SourceChanged, ran);
            // The first reading had begun, so it comes to its end.
            try t.expectEqualSlices(i64, want[0..out.rows.items.len], out.rows.items);
            try t.expect(out.rows.items.len <= want.len / 2);
        }
    }
}

test "engine query: nor into another version of an object" {
    const bytes = try fs.readFile(t.allocator, "ci/fixtures/parquet/bloom_keys.parquet");
    defer t.allocator.free(bytes);
    var server: FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();
    var endpoint: [64]u8 = undefined;
    var env = [4:null]?[*:0]const u8{
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
        "AWS_REGION=us-east-1",
        try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    var transport: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = @import("../core/system.zig").testEnv(&env) };
    defer transport.deinit();
    transport.tail = 8; // or all of the object comes with its footer, and nothing is asked for again
    var want: [4000]i64 = undefined;
    for (&want, 0..) |*row, n| row.* = @intCast(16 * (n % 500) + 2 * (n / 500));
    var world: World = .{ .path = "s3://bkt/obj", .old = bytes, .new = bytes[1..], .server = &server };
    for ([_]?*const fn (*World) anyerror!void{ null, World.replaced }) |meanwhile| {
        try runs(&world, &transport, meanwhile, &want, if (meanwhile == null) null else error.SourceChanged);
    }
}

test "engine query: nor again at all if a store can't tell two versions of an object apart" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tools = @import("read/footer_tools.zig");
    const path = "ci/fixtures/parquet/bloom_keys.parquet";
    const bytes = try fs.readFile(a, path);
    const meta = @constCast(try tools.whole(a, path));
    const old = try tools.refooted(a, bytes, "", meta);
    // The same row groups the other way round, so in as many bytes.
    std.mem.reverse(@TypeOf(meta.row_groups.items[0]), meta.row_groups.items);
    const new = try tools.refooted(a, bytes, "", meta);
    try t.expect(old.len == new.len and !std.mem.eql(u8, old, new));
    var server: FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();
    server.modified = "Tue, 22 Dec 2026 10:00:00 GMT";
    var endpoint: [64]u8 = undefined;
    var env = [4:null]?[*:0]const u8{
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
        "AWS_REGION=us-east-1",
        try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    var transport: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = @import("../core/system.zig").testEnv(&env) };
    defer transport.deinit();
    var want: [4000]i64 = undefined;
    for (&want, 0..) |*row, n| row.* = @intCast(16 * (n % 500) + 2 * (n / 500));
    var world: World = .{ .path = "s3://bkt/obj", .old = old, .new = new, .server = &server };
    for ([_]@FieldType(FakeS3, "get_etag"){ .omit, .weak }) |kind| for ([_]usize{ 2, 8 }) |workers| for (0..10) |_| {
        server.get_etag = kind;
        try world.reset();
        var q: query.Query = undefined;
        const sql = "SELECT * FROM 's3://bkt/obj'";
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, &transport, null);
        defer q.deinit();
        var out: Out = .{ .world = &world, .meanwhile = World.replaced };
        defer out.rows.deinit(t.allocator);
        const ran = q.run(out.allocator(), out.sink());
        // It may come through in the memory that it has. If not, that is the end.
        if (ran) |_| try t.expect(!out.failed and out.rows.items.len == want.len) else |err| switch (err) {
            error.OutOfMemory, error.ExceededMemoryBudget => {},
            else => return err,
        }
        try t.expectEqualSlices(i64, want[0..out.rows.items.len], out.rows.items);
    };
}

/// Writes one row of integers with these elements, a group before its own.
fn writeWithIds(dir: std.Io.Dir, name: []const u8, elements: []const parquet.Element, leaves: []const parquet.Layout.Leaf) !void {
    const one: [1]i64 = .{7};
    const every: c.Column = .{ .data = .{ .int = &one } };
    const field: c.Field = .{ .name = "", .meaning = c.Meaning.int64, .nullable = false };
    var fields: [4]c.Field = @splat(field);
    const columns: [4]c.Column = @splat(every);
    for (leaves) |leaf| fields[leaf.slot].name = leaf.path[leaf.path.len - 1];
    const made = try parquet.ParquetSink.init(t.allocator, fields[0..leaves.len], .{ .elements = elements, .leaves = leaves });
    defer made.deinit();
    const sink = made.sink();
    try sink.write(sink.ctx, .{ .tile = .{ .len = 1, .columns = columns[0..leaves.len] } });
    try sink.commit(sink.ctx);
    try dir.writeFile(t.io, .{ .sub_path = name, .data = made.committed });
}

test "field IDs: a file has those of one table, each once, or none" {
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const group: parquet.Element = .{ .type = null, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = 2, .converted_type = null, .scale = null, .precision = null, .field_id = 2 };
    const Of = struct {
        fn column(name: []const u8, id: ?i32) parquet.Element {
            return .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = name, .num_children = null, .converted_type = null, .scale = null, .precision = null, .field_id = id };
        }
        fn root(columns: i32) parquet.Element {
            var e = group;
            e.repetition_type = null;
            e.name = "schema";
            e.num_children = columns;
            e.field_id = null;
            return e;
        }
        const two = [_]parquet.Layout.Leaf{
            .{ .slot = 0, .element = 1, .path = &.{"k"}, .nullable = false },
            .{ .slot = 1, .element = 2, .path = &.{"v"}, .nullable = false },
        };
    };
    try writeWithIds(tmp.dir, "a", &.{ Of.root(3), Of.column("k", 1), group, Of.column("x", 3), Of.column("y", 4), Of.column("w", null) }, &.{
        .{ .slot = 0, .element = 1, .path = &.{"k"}, .nullable = false },
        .{ .slot = 1, .element = 3, .path = &.{ "s", "x" }, .nullable = false },
        .{ .slot = 2, .element = 4, .path = &.{ "s", "y" }, .nullable = false },
        .{ .slot = 3, .element = 5, .path = &.{"w"}, .nullable = false },
    });
    try writeWithIds(tmp.dir, "b", &.{ Of.root(2), Of.column("k", 1), Of.column("v", 9) }, &Of.two);
    try writeWithIds(tmp.dir, "none", &.{ Of.root(2), Of.column("k", null), Of.column("v", null) }, &Of.two);
    try writeWithIds(tmp.dir, "same", &.{ Of.root(2), Of.column("k", 1), Of.column("v", 1) }, &Of.two);
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    defer a.free(dir);

    // Each element after the root with its ID, and 0 for none. `$` stands for the folder.
    const cases = [_]struct { sql: []const u8, ids: []const i32 }{
        .{ .sql = "SELECT * FROM '$/a'", .ids = &.{ 1, 2, 3, 4, 0 } },
        .{ .sql = "SELECT * FROM '$/a' WHERE k = 7 ORDER BY w LIMIT 3", .ids = &.{ 1, 2, 3, 4, 0 } },
        .{ .sql = "SELECT s, k AS renamed FROM '$/a'", .ids = &.{ 2, 3, 4, 1 } },
        .{ .sql = "SELECT k, w + 1 AS more FROM '$/a'", .ids = &.{ 1, 0 } },
        // One column twice, a group twice, and a file that says it itself.
        .{ .sql = "SELECT k, k AS again FROM '$/a'", .ids = &.{ 0, 0 } },
        .{ .sql = "SELECT s, k, s AS again FROM '$/a'", .ids = &.{ 0, 0, 0, 0, 0, 0, 0 } },
        .{ .sql = "SELECT * FROM '$/same'", .ids = &.{ 0, 0 } },
        // Two tables, also where their IDs differ, and a table with itself.
        .{ .sql = "SELECT * FROM '$/a' CROSS JOIN '$/b'", .ids = &.{ 0, 0, 0, 0, 0, 0, 0 } },
        .{ .sql = "SELECT l.k, r.v FROM '$/a' l JOIN '$/b' r ON l.k = r.k", .ids = &.{ 0, 0 } },
        .{ .sql = "SELECT l.s, r.v FROM '$/a' l JOIN '$/b' r ON l.k = r.k", .ids = &.{ 0, 0, 0, 0 } },
        .{ .sql = "SELECT l.*, r.v AS other FROM '$/b' l JOIN '$/b' r ON l.k = r.k", .ids = &.{ 0, 0, 0 } },
        // One side alone, or the other has none.
        .{ .sql = "SELECT r.* FROM '$/a' l JOIN '$/b' r ON l.k = r.k", .ids = &.{ 1, 9 } },
        .{ .sql = "SELECT l.k, r.v FROM '$/a' l LEFT JOIN '$/none' r ON l.k = r.k", .ids = &.{ 1, 0 } },
        .{ .sql = "SELECT * FROM '$/b' WHERE k IN (SELECT k FROM '$/a')", .ids = &.{ 1, 9 } },
        // A column of groups isn't the table's.
        .{ .sql = "SELECT max(k) AS k, 7 AS v FROM '$/b'", .ids = &.{ 0, 0 } },
        .{ .sql = "SELECT k, max(v) AS v FROM '$/b' GROUP BY k", .ids = &.{ 0, 0 } },
        .{ .sql = "SELECT k FROM '$/b' UNION ALL SELECT k FROM '$/a'", .ids = &.{0} },
    };
    for (cases) |case| for ([_]bool{ false, true }) |scan_all| {
        const sql = try std.mem.replaceOwned(u8, a, case.sql, "$", dir);
        defer a.free(sql);
        errdefer std.debug.print("{s}, scan_all {}\n", .{ case.sql, scan_all });
        var q: query.Query = undefined;
        try q.init(a, sql, .{ .workers = 2, .all_workers = true, .copies = true, .scan_all = scan_all }, null, null);
        defer q.deinit();
        const made = try parquet.ParquetSink.init(a, q.schema(), q.parquetLayout());
        defer made.deinit();
        _ = try q.runInto(a, made.sink(), true);
        var meta = try metadata.open(a, made.committed);
        defer meta.deinit(a);
        var got: [8]i32 = undefined;
        const elements = meta.schema.items[1..];
        for (got[0..elements.len], elements) |*to, element| to.* = element.field_id orelse 0;
        try t.expectEqualSlices(i32, case.ids, got[0..elements.len]);
        try t.expectEqual(@as(i64, 1) + @intFromBool(std.mem.indexOf(u8, case.sql, "UNION") != null), meta.num_rows);
    };
}

test "parquet nullability: non-null scalars stay REQUIRED and outer joins or mixed UNION ALL turn OPTIONAL" {
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const t_fields = [_]c.Field{
        .{ .name = "id", .meaning = c.Meaning.int64, .nullable = false },
        .{ .name = "ni", .meaning = c.Meaning.int64, .nullable = true },
        .{ .name = "ns", .meaning = .text, .nullable = true },
    };
    const ids = [_]i64{ 1, 2 };
    const nis = [_]i64{ 10, 0 };
    const nss = [_]c.Text{ "x", "" };
    const one_null = [_]u64{0b01};
    {
        const made = try parquet.ParquetSink.init(a, &t_fields, null);
        defer made.deinit();
        const sink = made.sink();
        try sink.write(sink.ctx, .{ .tile = .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .int = &ids } },
                .{ .valid = &one_null, .data = .{ .int = &nis } },
                .{ .valid = &one_null, .data = .{ .bytes = &nss } },
            },
        } });
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "t.parquet", .data = made.committed });
    }
    const dim_fields = [_]c.Field{
        .{ .name = "id", .meaning = c.Meaning.int64, .nullable = false },
        .{ .name = "v", .meaning = c.Meaning.int64, .nullable = true },
    };
    const dim_id = [_]i64{1};
    const dim_v = [_]i64{100};
    {
        const made = try parquet.ParquetSink.init(a, &dim_fields, null);
        defer made.deinit();
        const sink = made.sink();
        try sink.write(sink.ctx, .{ .tile = .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &dim_id } },
                .{ .data = .{ .int = &dim_v } },
            },
        } });
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "dim.parquet", .data = made.committed });
    }
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    defer a.free(dir);

    const cases = [_]struct { sql: []const u8, optional: []const bool }{
        .{ .sql = "SELECT coalesce(ni, 0) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT coalesce(ni, ni) AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT ifnull(ni, 0) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT ifnull(ni, ni) AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT least(ni, 25) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT least(ni, ni) AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT greatest(ni, 25) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT greatest(ni, ni) AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT CASE WHEN ni > 5 THEN 'hi' ELSE 'lo' END AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT CASE WHEN ni > 5 THEN 'hi' END AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT CASE WHEN ni > 5 THEN 'hi' ELSE ns END AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT CASE WHEN ni > 5 THEN ns ELSE 'lo' END AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT CASE ni WHEN 10 THEN 'ten' ELSE 'other' END AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT concat(ns, '-', ns) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT concat_ws('-', ns, ns) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT a.id, b.c FROM '$/t.parquet' a LEFT JOIN (SELECT id, coalesce(v, 0) AS c FROM '$/dim.parquet') b ON a.id = b.id ORDER BY a.id", .optional = &.{ false, true } },
        .{ .sql = "SELECT a.c, b.id FROM (SELECT id, coalesce(v, 0) AS c FROM '$/dim.parquet') a RIGHT JOIN '$/t.parquet' b ON a.id = b.id ORDER BY b.id", .optional = &.{ true, false } },
        .{ .sql = "SELECT coalesce(ni, 0) AS c FROM '$/t.parquet' UNION ALL SELECT ni AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT ni AS c FROM '$/t.parquet' UNION ALL SELECT coalesce(ni, 0) AS c FROM '$/t.parquet'", .optional = &.{true} },
        .{ .sql = "SELECT coalesce(ni, 0) AS c FROM '$/t.parquet' UNION ALL SELECT ifnull(ni, 1) AS c FROM '$/t.parquet'", .optional = &.{false} },
        .{ .sql = "SELECT coalesce(ni, 0) AS c, count(*) AS n FROM '$/t.parquet' GROUP BY ROLLUP(coalesce(ni, 0))", .optional = &.{ true, false } },
    };
    for (cases) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case.sql, "$", dir);
        defer a.free(sql);
        errdefer std.debug.print("{s}\n", .{case.sql});
        var q: query.Query = undefined;
        try q.init(a, sql, .{ .workers = 2, .all_workers = true }, null, null);
        defer q.deinit();
        const made = try parquet.ParquetSink.init(a, q.schema(), q.parquetLayout());
        defer made.deinit();
        _ = try q.runInto(a, made.sink(), true);
        var meta = try metadata.open(a, made.committed);
        defer meta.deinit(a);
        const elements = meta.schema.items[1..];
        try t.expectEqual(case.optional.len, elements.len);
        for (case.optional, elements) |want_opt, element| {
            const want: @TypeOf(element.repetition_type) = if (want_opt) .OPTIONAL else .REQUIRED;
            try t.expectEqual(want, element.repetition_type);
        }
    }
}
