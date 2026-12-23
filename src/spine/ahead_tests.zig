//! Many remote files whose footers are asked for side by side. The same files on the disk, which are read one after
//! another, say what has to come out: the rows, or the error.
const std = @import("std");
const query = @import("query.zig");
const c = @import("contract.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const metadata = @import("../core/parquet/metadata.zig");
const spawn = @import("../core/spawn.zig");
const Diag = @import("../core/diag.zig").Diag;
const fs = @import("../local_fs.zig");
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;
const MetaCache = @import("../io/meta_cache.zig").MetaCache;
const test_skip = @import("../test_skip.zig");
const t = std.testing;

const small = "ci/fixtures/parquet/dictionary_fallback.parquet"; // 17 KB

const World = struct {
    server: FakeS3,
    arena: std.heap.ArenaAllocator,
    tmp: std.testing.TmpDir,
    folder: []const u8,
    files: usize = 0,
    endpoint: [64]u8,
    env: [4:null]?[*:0]const u8,
    transport: query.Transport,

    fn start(w: *World) !void {
        if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
        try w.server.start(t.allocator);
        errdefer w.server.deinit();
        w.arena = .init(t.allocator);
        errdefer w.arena.deinit();
        w.tmp = t.tmpDir(.{});
        w.files = 0;
        w.folder = try w.tmp.dir.realPathFileAlloc(t.io, ".", w.arena.allocator());
        w.env = .{
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            try std.fmt.bufPrintSentinel(&w.endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{w.server.port}, 0),
        };
        w.transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &w.env } } };
    }
    fn deinit(w: *World) void {
        w.transport.deinit();
        w.server.deinit();
        w.tmp.cleanup();
        w.arena.deinit();
    }

    /// One more file. Their names are in the order in which they come.
    fn add(w: *World, bytes: []const u8) !void {
        const name = try std.fmt.allocPrint(w.arena.allocator(), "{d:0>4}.parquet", .{w.files});
        w.files += 1;
        try w.tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = bytes });
        try w.server.serveBytes(name, bytes);
    }

    const Out = struct {
        failed: ?anyerror = null,
        /// Of which file, and what is the matter with it.
        file: []const u8 = "",
        cause: ?anyerror = null,
        text: []const u8 = "",
        /// Whether a sink saw anything of it.
        written: bool = false,
    };

    /// `select` and `rest` stand around the name of all files.
    fn run(w: *World, far: bool, select: []const u8, rest: []const u8, memory: ?usize, mode: c.Sink.Mode) !Out {
        const a = w.arena.allocator();
        const folder = if (far) "s3://bkt" else w.folder;
        const sql = try std.fmt.allocPrint(a, "{s} FROM '{s}/*.parquet' {s}", .{ select, folder, rest });
        var out: std.Io.Writer.Allocating = .init(a);
        var q: query.Query = undefined;
        var diag: Diag = .{};
        q.init(t.allocator, sql, .{ .memory = memory }, &w.transport, &diag) catch |err| return .{
            .failed = err,
            .file = try a.dupe(u8, std.fs.path.basename(diag.input orelse "")),
            .cause = diag.cause,
        };
        defer q.deinit();
        var to: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        var sink = to.sink();
        sink.mode = mode;
        const failed: ?anyerror = if (q.run(t.allocator, sink)) |_| null else |err| err;
        return .{ .failed = failed, .text = out.written(), .written = out.written().len > 0 };
    }

    fn same(w: *World, select: []const u8, rest: []const u8, memory: ?usize) !Out {
        const near = try w.run(false, select, rest, memory, .resumable);
        const far = try w.run(true, select, rest, memory, .resumable);
        errdefer std.debug.print("{s} {s}: {?} is {?}\n", .{ select, rest, near.failed, far.failed });
        try t.expectEqual(near.failed, far.failed);
        // A lack of memory is of no one file.
        if (near.failed == null or near.failed.? != error.OutOfMemory) {
            try t.expectEqualStrings(near.file, far.file);
            try t.expectEqual(near.cause, far.cause);
        }
        if (near.failed == null) try t.expectEqualStrings(near.text, far.text);
        return far;
    }
};

const Case = struct { []const u8, []const u8 };
const cases = [_]Case{
    .{ "SELECT count(*) AS n", "" },
    .{ "SELECT sum(id) AS s, max(k) AS m", "" },
    .{ "SELECT id, k", "LIMIT 1" },
};

test "ahead: one request for each small file, and as many at once as there are connections" {
    var w: World = undefined;
    try w.start();
    defer w.deinit();
    const bytes = try fs.readFile(w.arena.allocator(), small);
    for (0..100) |_| try w.add(bytes);
    for (cases) |case| {
        const before = w.server.gets;
        _ = try w.same(case[0], case[1], null);
        try t.expectEqual(100, w.server.gets - before);
        // With little memory there are fewer at once, and what doesn't fit is asked for again.
        _ = try w.same(case[0], case[1], 24 << 20);
    }

    const Other = struct {
        w: *World,
        out: anyerror!World.Out = error.NotRun,
        fn run(o: *@This()) void {
            o.out = o.w.run(true, cases[0][0], cases[0][1], null, .resumable);
        }
        fn await(o: *@This(), n: u32) !void {
            for (0..5000) |_| {
                if (o.w.server.gets_waiting.load(.acquire) >= n) return;
                try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
            }
            return error.TooFewAtOnce;
        }
    };
    w.server.hold_gets = true;
    var other: Other = .{ .w = &w };
    const thread = try std.Thread.spawn(.{}, Other.run, .{&other});
    {
        // Whatever happens, the thread has to end.
        defer thread.join();
        defer w.server.release_gets.store(true, .release);
        try other.await(1); // the list of the files
        w.server.release_one_get.store(true, .release);
        try other.await(64);
        try std.Io.sleep(t.io, .fromMilliseconds(30), .awake);
    }
    try t.expectEqual(64, w.server.max_waiting.load(.acquire));
    try t.expectEqual(null, (try other.out).failed);
}

test "ahead: in which order the answers come decides neither the rows nor the error" {
    var w: World = undefined;
    try w.start();
    defer w.deinit();
    const a = w.arena.allocator();
    const bytes = try fs.readFile(a, small);
    for (0..12) |_| try w.add(bytes);
    for (cases) |case| {
        w.server.backwards.store(12, .release);
        const out = try w.same(case[0], case[1], null);
        try t.expectEqual(null, out.failed);
        try t.expectEqual(0, w.server.backwards.load(.acquire));
    }

    // The last file has none of the columns. No row goes out before that is known.
    try w.add(try fs.readFile(a, "ci/fixtures/parquet/bloom_keys.parquet"));
    for ([_]Case{ .{ "SELECT k", "LIMIT 1" }, .{ "SELECT sum(k) AS s", "" } }) |case| {
        w.server.backwards.store(13, .release);
        const out = try w.same(case[0], case[1], null);
        try t.expect(out.failed != null and !out.written);
    }

    // Two of them are damaged, each in its own way. The first one is reported.
    var first: World = undefined;
    try first.start();
    defer first.deinit();
    const magic = try a.dupe(u8, bytes);
    magic[magic.len - 1] = 'X';
    const length = try a.dupe(u8, bytes);
    @memset(length[length.len - 8 ..][0..4], 0xff);
    for (0..12) |i| try first.add(if (i == 4) magic else if (i == 9) length else bytes);
    var second: World = undefined;
    try second.start();
    defer second.deinit();
    for (0..12) |i| try second.add(if (i == 4) length else if (i == 9) magic else bytes);
    for (cases) |case| {
        for ([_]*World{ &first, &second }) |one| one.server.backwards.store(12, .release);
        const one = try first.same(case[0], case[1], null);
        const two = try second.same(case[0], case[1], null);
        for ([_]World.Out{ one, two }) |out| try t.expectEqual(error.NotParquet, out.failed.?);
        try t.expectEqual(error.BadMagic, one.cause.?);
        try t.expectEqual(error.FooterTooLarge, two.cause.?);
        try t.expectEqualStrings(one.file, two.file);
    }
}

test "ahead: without threads, or with a few, the same comes out" {
    var w: World = undefined;
    try w.start();
    defer w.deinit();
    const bytes = try fs.readFile(w.arena.allocator(), small);
    for (0..12) |_| try w.add(bytes);
    for ([_]usize{ 0, 1, 3 }) |n| for (cases) |case| {
        const near = try w.run(false, case[0], case[1], null, .resumable);
        spawn.injectFailureAfter(n);
        defer spawn.resetFailure();
        const before = w.server.gets;
        const far = try w.run(true, case[0], case[1], null, .resumable);
        try t.expect(spawn.failuresInjected() > 0);
        try t.expectEqualStrings(near.text, far.text);
        try t.expectEqual(12, w.server.gets - before);
    };
}

test "ahead: what is kept of the files never costs a query its memory" {
    var w: World = undefined;
    try w.start();
    defer w.deinit();
    const a = w.arena.allocator();
    const bytes = try fs.readFile(a, small);
    for (0..12) |_| try w.add(bytes);
    // The last footer is a large one, and comes when the others are here.
    var meta = try metadata.open(a, bytes);
    const name = try a.alloc(u8, 300 << 10);
    @memset(name, 'x');
    meta.created_by = name;
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(out.bytes().len), .little);
    const data = bytes[0 .. bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little)];
    try w.add(try std.mem.concat(a, u8, &.{ data, out.bytes(), &len, "PAR1" }));

    const usual = .{ w.transport.room, w.transport.tail };
    var cache: MetaCache = undefined;
    cache.init(t.allocator, 100);
    defer cache.deinit();
    // Usually small files come whole. With less asked for at first, all of them are among what earlier queries knew.
    for ([_]usize{ usual[1], 6 << 10 }) |tail|
        // Rows that can't be taken back go straight to the attempt that needs least.
        for (cases) |case| for ([_]c.Sink.Mode{ .resumable, .irreversible }) |mode| {
            w.transport.tail = tail;
            // The least that is enough if nothing is kept.
            w.transport.room = 0;
            w.transport.known = null;
            var too_little: usize = 0;
            var enough: usize = 64 << 20;
            const want = try w.run(true, case[0], case[1], enough, mode);
            try t.expectEqual(null, want.failed);
            while (enough - too_little > 1) {
                const middle = too_little + (enough - too_little) / 2;
                const ran = try w.run(true, case[0], case[1], middle, mode);
                if (ran.failed) |err| {
                    try t.expect(err == error.ExceededMemoryBudget);
                    too_little = middle;
                } else enough = middle;
            }
            w.transport.room = usual[0];
            for ([_]?*MetaCache{ null, &cache }) |known| {
                w.transport.known = known;
                errdefer std.debug.print("{s} {s}, {t}, {d} at first, known {}: {d}\n", .{ case[0], case[1], mode, tail, known != null, enough });
                if (known) |all| {
                    _ = try w.run(true, case[0], case[1], null, mode);
                    try t.expectEqual(@as(usize, if (tail == usual[1]) 1 else w.files), all.len);
                } else {
                    const less = try w.run(true, case[0], case[1], too_little, mode);
                    try t.expect(less.failed.? == error.ExceededMemoryBudget);
                }
                for ([_]usize{ 0, 1, 1 << 10, 40 << 10, 200 << 10, 1 << 20, 5 << 20 }) |more| {
                    const ran = try w.run(true, case[0], case[1], enough + more, mode);
                    try t.expectEqual(null, ran.failed);
                    try t.expectEqualStrings(want.text, ran.text);
                }
                // Short of memory it may end either way, but it ends.
                for (1..9) |part| {
                    const ran = try w.run(true, case[0], case[1], enough / 9 * part, mode);
                    if (ran.failed) |err| try t.expect(err == error.ExceededMemoryBudget) else try t.expectEqualStrings(want.text, ran.text);
                }
            }
        };
}
