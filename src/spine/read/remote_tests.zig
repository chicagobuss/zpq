const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const read = @import("../read.zig");
const drive = @import("../drive.zig");

const url = "s3://bkt/obj";
const Fixture = struct {
    server: @import("../../io/fake_s3.zig").FakeS3,
    bytes: []u8,
    endpoint: [64]u8,
    env: [4:null]?[*:0]const u8,
    transport: read.Transport,

    fn start(f: *Fixture) !void {
        return f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    }
    fn serve(f: *Fixture, path: []const u8) !void {
        f.bytes = try @import("../../local_fs.zig").readFile(t.allocator, path);
        errdefer t.allocator.free(f.bytes);
        try f.server.start(t.allocator);
        errdefer f.server.deinit();
        try f.server.serveBytes("obj", f.bytes);
        f.env = .{
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            try std.fmt.bufPrintSentinel(&f.endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{f.server.port}, 0),
        };
        f.transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &f.env } } };
        f.transport.tail = 8; // most tests count what comes after the footers
    }
    fn deinit(f: *Fixture) void {
        f.transport.deinit();
        f.server.deinit();
        t.allocator.free(f.bytes);
    }
};

const fields: C.Schema = &.{.{ .name = "id", .meaning = .{ .int = .{} } }};
const source = C.Source{ .name = url, .schema = fields, .replayable = true };
fn plan(segments: usize) C.ReadPlan {
    return .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{ .segments = segments, .jobs = 2, .bytes = 128 << 10 } };
}

// The file has eight groups. In group g, row j holds 16*j + 2*g.
// Check each physical position, then publish the row count on the last arrival.
const Count = struct {
    const Reply = @import("../stage.zig").Reply(@This());

    a: std.mem.Allocator,
    workers: []Worker,
    seen: std.atomic.Value(u32) = .init(0),
    count: std.atomic.Value(i64) = .init(0),
    result: [1]i64 = undefined,
    columns: [1]C.Column = undefined,

    pub const Worker = struct {
        owner: *Count,

        pub fn tile(w: *Worker, x: C.Tile) !Reply {
            if (x.first != 0 or x.len != 500 or x.segment >= 8) return error.BadPosition;
            const values = x.columns[0].data.int;
            for (values, 0..) |v, j| if (v != 16 * j + 2 * x.segment) return error.WrongRow;
            const bit = @as(u32, 1) << @intCast(x.segment);
            const s = w.owner;
            _ = s.count.fetchAdd(@intCast(x.len), .monotonic);
            const seen = s.seen.fetchOr(bit, .acq_rel);
            if (seen & bit != 0) return error.Replayed;
            if (seen | bit != 255) return .{};
            s.result[0] = s.count.load(.monotonic);
            s.columns[0] = .{ .data = .{ .int = &s.result } };
            return .{ .output = .{ .tile = .{ .len = 1, .columns = &s.columns } } };
        }
    };
    fn start(_: C.Step, _: []const C.Product, lease: C.Lease, workers: usize, _: C.Evaluator) !C.RunningStep {
        const a = lease.allocator;
        const s = try a.create(Count);
        errdefer a.destroy(s);
        s.* = .{ .a = a, .workers = try a.alloc(Worker, workers) };
        for (s.workers) |*w| w.* = .{ .owner = s };
        return @import("../stage.zig").running(Count, s);
    }
    pub fn seal(_: *Count) !C.Outcome {
        return .streamed;
    }
    pub fn deinit(s: *Count) void {
        s.a.free(s.workers);
        s.a.destroy(s);
    }
    fn evaluate(_: *const anyopaque, _: C.ProgramId, _: C.Tile, _: C.Lease) !C.Column {
        unreachable;
    }
    fn write(ctx: *anyopaque, x: C.Offer) !void {
        const total: *i64 = @ptrCast(@alignCast(ctx));
        total.* += x.tile.columns[0].data.int[0];
    }
    fn commit(_: *anyopaque) !void {}
    fn abort(_: *anyopaque) void {}
};

test "spine read: driver pauses S3 with one segment of credit, joins pumps and resumes once" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const bound: C.Bound = .{ .sources = &.{source}, .relations = &.{}, .root = .of(0), .evaluator = .{ .ctx = "", .evaluate = Count.evaluate } };
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const steps = [_]C.Step{
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .read = plan(1) } },
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .group = .{ .keys = &.{}, .totals = &.{} } } },
        };
        const attempt: C.Attempt = .{
            .steps = &steps,
            .workers = workers,
            .budget = .{ .peak = 4 << 20 },
            .phases = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) }},
        };
        const spec: C.Plan = .{ .bound = &bound, .attempts = &.{attempt} };
        var run: C.Run = .{ .plan = &spec };
        var total: i64 = 0;
        try drive.run(.{ .allocator = t.allocator, .open = read.open, .transport = &f.transport, .start = Count.start }, &run, .{ .ctx = &total, .write = Count.write, .commit = Count.commit, .abort = Count.abort, .mode = .staged });
        try t.expectEqual(4000, total);
    }
}

test "spine read: S3 workers without room to decode side by side take turns and fetch nothing twice" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const bound: C.Bound = .{ .sources = &.{source}, .relations = &.{}, .root = .of(0), .evaluator = .{ .ctx = "", .evaluate = Count.evaluate } };
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const steps = [_]C.Step{
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .read = plan(8) } },
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .group = .{ .keys = &.{}, .totals = &.{} } } },
        };
        var peak: usize = 256 << 10;
        var least = peak;
        while (peak > 0) : (peak -= 4 << 10) {
            const attempt: C.Attempt = .{
                .steps = &steps,
                .workers = workers,
                .budget = .{ .peak = peak },
                .phases = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) }},
            };
            const spec: C.Plan = .{ .bound = &bound, .attempts = &.{attempt} };
            var run: C.Run = .{ .plan = &spec };
            var total: i64 = 0;
            const before = f.server.gets;
            if (drive.run(.{ .allocator = t.allocator, .open = read.open, .transport = &f.transport, .start = Count.start }, &run, .{ .ctx = &total, .write = Count.write, .commit = Count.commit, .abort = Count.abort, .mode = .staged })) {
                try t.expectEqual(4000, total);
                // The footer in two requests, and each row group in one. With less room, what was fetched ahead of
                // time may have to go and be fetched again.
                if (peak >= 128 << 10) try t.expectEqual(10, f.server.gets - before);
                least = peak;
            } else |err| {
                try t.expectEqual(error.ExceededMemoryBudget, err);
                try t.expectEqual(0, total);
            }
        }
        try t.expect(least <= 128 << 10);
    }
}

test "spine read: empty projection counts S3 rows with no data GET" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var p = plan(8);
    p.columns = &.{};
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, source, p, 1, &.{});
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    try t.expectEqual(2, before); // trailer and footer
    r.pump();
    var rows: usize = 0;
    for (0..8) |i| {
        try t.expect(try r.segment(0, i, 0));
        const x = (try r.nextTile(0, .{})).?.tile;
        try t.expectEqual(0, x.columns.len);
        rows += x.len;
        try t.expect(try r.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4000, rows);
    try t.expectEqual(before, f.server.gets);
}

test "spine read: S3 fetches only the row groups that every cut leaves" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    // Group g holds 2g to 7984 + 2g: the first cut leaves 1 to 7, the second 0 to 5, and the third 2 to 7.
    const all = [_]C.Cut{ within(7986, null), within(null, 11), within(7988, null) };
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    const r = try read.open(&f.transport, lease, source, plan(8), 1, &all);
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    for (0..8) |i| {
        try t.expect(try r.segment(0, i, 0));
        const got = try r.nextTile(0, .{});
        try t.expectEqual(i >= 2 and i <= 5, got != null);
        if (got) |x| try t.expectEqual(@as(i64, @intCast(2 * i)), x.tile.columns[0].data.int[0]);
        try t.expect(try r.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4, f.server.gets - before);
}

test "spine read: S3 goes best first, and last where the cuts leave nothing" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), url);
    // Group g holds 2g to 7984 + 2g, and the cut leaves 0 to 5.
    const cuts = [_]C.Cut{within(null, 11)};
    var p = plan(1);
    p.window.jobs = 1; // else a row group comes in two parts
    p.best_first = .{ .column = .of(0), .direction = .desc, .nulls = .last };
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 1, &cuts);
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    for (0..8) |n| {
        try t.expect(try r.segment(0, n, 0));
        const offer = try r.nextTile(0, .{});
        try t.expectEqual(n < 6, offer != null);
        if (offer) |o| {
            try t.expectEqual(5 - n, o.tile.segment);
            try t.expectEqual(@as(i64, @intCast(2 * (5 - n))), o.tile.columns[0].data.int[0]);
            try t.expect(try r.nextTile(0, .{}) == null);
            // One segment at a time: nobody has asked for those the sort may not need.
            try t.expectEqual(n + 1, f.server.gets - before);
        }
        const best = r.vtable.rest.?(r.ctx, n).best;
        const left: ?i64 = if (n < 5) @intCast(7984 + 2 * (4 - n)) else null;
        try t.expectEqual(left, if (best) |one| one.data.int[0] else null);
    }
    try t.expect(!try r.segment(0, 8, 0));
}

test "spine read: S3 fetches nothing ahead of time that may not be needed, and all of it once it is" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), url);
    var claims: [8][2]i64 = undefined;
    for (&claims, 0..) |*one, g| one.* = @splat(@intCast(10 * g));
    @import("best_tests.zig").claim(src, 0, &claims);
    for ([_]struct { usize, ?usize }{ .{ 1, 1 }, .{ 500, 1 }, .{ 501, 2 }, .{ 1500, 3 }, .{ 3501, null } }) |case| {
        const wanted, const promising = case;
        var p = plan(8);
        p.window.jobs = 1;
        p.best_first = .{ .column = .of(0), .direction = .asc, .nulls = .last, .wanted = wanted };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 1, &.{});
        defer r.deinit();
        try t.expectEqual(promising, r.promising);
        const before = f.server.gets;
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        errdefer {
            r.close();
            pump.join();
        }
        for (0..8) |n| {
            try t.expect(try r.segment(0, n, 0));
            try t.expectEqual(n, (try r.nextTile(0, .{})).?.tile.segment);
            try t.expect(try r.nextTile(0, .{}) == null);
            if (n + 1 == promising) {
                std.Io.sleep(t.io, .fromMilliseconds(20), .awake) catch {};
                try t.expectEqual(n + 1, f.server.gets - before);
            }
        }
        pump.join(); // it has asked for all there is, so it has woken up
        try t.expectEqual(8, f.server.gets - before);
        r.close();
    }
}
fn within(lower: ?i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = .of(0), .set = .{ .range = range }, .keep_null = false } };
}

test "spine read: every S3 open sends the described ETag on the trailer GET" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var src = try read.describe(&f.transport, arena.allocator(), url);
    try t.expect(src.remote and src.canReplayPinned());
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    // A source that comes without its footers reads them at the version it names.
    src.opened = null;
    for (0..2) |_| {
        const r = try read.open(&f.transport, lease, src, plan(2), 1, &.{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0, 0));
        try t.expectEqual(500, (try r.nextTile(0, .{})).?.tile.len);
    }
    // The fake server uses object length as its ETag. A 412 must cost no payload.
    try f.server.serveBytes("obj", f.bytes[1..]);
    const before = f.server.get_bytes;
    try t.expectError(error.SourceChanged, read.open(&f.transport, lease, src, plan(2), 1, &.{}));
    try t.expectEqual(before, f.server.get_bytes);
    // An endpoint that ignores If-Match must still return the same validator.
    f.server.lock();
    f.server.ignore_if_match = true;
    f.server.unlock();
    try t.expectError(error.SourceChanged, read.open(&f.transport, lease, src, plan(2), 1, &.{}));
}

test "spine read: a described S3 source opens without a request and never mixes versions" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), url);
    try t.expectEqual(2, f.server.gets);
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    var count = plan(8);
    count.columns = &.{};
    const rows = try read.open(&f.transport, lease, src, count, 1, &.{});
    defer rows.deinit();
    defer rows.close();
    const r = try read.open(&f.transport, lease, src, plan(8), 1, &.{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(2, f.server.gets);
    try t.expect(try r.segment(0, 0, 0));
    try t.expectEqual(500, (try r.nextTile(0, .{})).?.tile.len);
    try t.expectEqual(3, f.server.gets);
    try t.expect(try r.nextTile(0, .{}) == null);

    // The object is replaced between two ranges, and then between describe and the first range.
    try f.server.serveBytes("obj", f.bytes[1..]);
    try t.expect(try r.segment(0, 1, 0));
    try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
    const late = try read.open(&f.transport, lease, src, plan(8), 1, &.{});
    defer late.deinit();
    defer late.close();
    try t.expect(try late.segment(0, 0, 0));
    try t.expectError(error.SourceChanged, late.nextTile(0, .{}));

    // The footer is one version whole: what it alone answers needs no request, before or after.
    const before = f.server.gets;
    var n: usize = 0;
    for (0..8) |i| {
        try t.expect(try rows.segment(0, i, 0));
        n += (try rows.nextTile(0, .{})).?.tile.len;
        try t.expect(try rows.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4000, n);
    try t.expectEqual(before, f.server.gets);
}

/// Every value of a source as text, one line per row, read by one worker. Also how many tiles it took.
const Dump = struct {
    text: std.ArrayList(u8) = .empty,
    tiles: usize = 0,

    fn add(d: *Dump, a: std.mem.Allocator, x: C.Tile, from: usize) !void {
        d.tiles += 1;
        try t.expectEqual(from, x.first);
        for (0..x.len) |i| {
            for (x.columns) |col| {
                if (col.valid.len != 0 and col.valid[i / 64] >> @intCast(i % 64) & 1 == 0) {
                    try d.text.appendSlice(a, "NULL|");
                    continue;
                }
                switch (col.data) {
                    .bytes => |v| try d.text.print(a, "{x}|", .{v[i]}),
                    .double => |v| try d.text.print(a, "{x}|", .{@as(u64, @bitCast(v[i]))}),
                    .dictionary => |dict| switch (dict.values) {
                        .bytes => |v| try d.text.print(a, "{x}|", .{v[dict.codes[i]]}),
                        .double => |v| try d.text.print(a, "{x}|", .{@as(u64, @bitCast(v[dict.codes[i]]))}),
                        inline else => |v| try d.text.print(a, "{}|", .{v[dict.codes[i]]}),
                    },
                    .omitted => return error.BadColumn,
                    inline else => |v| try d.text.print(a, "{}|", .{v[i]}),
                }
            }
            try d.text.append(a, '\n');
        }
    }
    /// `again`: pause after each tile, and come back to the row after it.
    fn all(a: std.mem.Allocator, ctx: ?*anyopaque, src: C.Source, p: C.ReadPlan, again: bool) !Dump {
        const room = if (p.window.bytes > 0) p.window.bytes else 64 << 20;
        const r = try read.open(ctx, .{ .allocator = t.allocator, .bytes = room }, src, p, 1, &.{});
        defer r.deinit();
        defer r.close();
        var d: Dump = .{};
        var n: usize = 0;
        while (try r.segment(0, n, 0)) : (n += 1) {
            var row: usize = 0;
            while (try r.nextTile(0, .{})) |offer| {
                try d.add(a, offer.tile, row);
                row += offer.tile.len;
                if (!again) continue;
                r.pause(true);
                try t.expectEqual(null, try r.nextTile(0, .{}));
                r.pause(false);
                try t.expect(try r.segment(0, n, row));
            }
        }
        return d;
    }
};

test "spine read: only wanted chunks are fetched, and a gap between them only to save requests" {
    const parquet = @import("parquet.zig");
    var f: Fixture = undefined;
    try f.start(); // 8 row groups with chunks of about 2064, 2624, 95 and 2027 bytes
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const near = try read.describe(null, a, "ci/fixtures/parquet/bloom_keys.parquet");
    const src = try read.describe(&f.transport, a, url);
    const meta = @import("snapshot.zig").file(src, 0).?.meta.?;
    const Case = struct { columns: []const C.ColumnId, jobs: usize, gets: usize, gaps: bool = false };
    for ([_]Case{
        // The first and the last column: two requests for each row group.
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 16, .gets = 16 },
        // Neighbours come together.
        .{ .columns = &.{ .of(0), .of(1) }, .jobs = 16, .gets = 8 },
        // With more requests than go out at once, what lies between is read along.
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 1, .gets = 8, .gaps = true },
        // But not everywhere if that came to more than what is wanted.
        .{ .columns = &.{ .of(2), .of(0) }, .jobs = 1, .gets = 10, .gaps = true },
    }) |case| {
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = case.columns,
            .window = .{ .bytes = 1 << 20, .segments = 8, .jobs = case.jobs },
        };
        var wanted: usize = 0;
        for (meta.row_groups.items, 0..) |*rg, i| {
            wanted += (try parquet.RowGroup.init(a, meta, i, rg, f.bytes.len, p)).size();
        }
        const gets = f.server.gets;
        const bytes = f.server.get_bytes;
        const want: Dump = try .all(a, null, near, p, false);
        const got: Dump = try .all(a, &f.transport, src, p, false);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expectEqual(case.gets, f.server.gets - gets);
        const read_bytes = f.server.get_bytes - bytes;
        try t.expect(read_bytes <= 2 * wanted and read_bytes >= wanted);
        try t.expectEqual(case.gaps, read_bytes > wanted);
    }
}

test "spine read: a row group too large to hold comes in strips with every value in place" {
    var whole_tiles: usize = 0;
    var strip_tiles: [2]usize = @splat(0);
    // They differ in codec, page version, dictionaries and NULLs.
    for ([_][]const u8{
        "census_dictionary_review",
        "count_certificate_dict",
        "duckdb_v1_dictionary",
        "duckdb_v2_dictionary",
        "census_widefilter",
        "topn_descending",
    }) |name| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
        var f: Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        const near = try read.describe(null, a, path);
        const far = try read.describe(&f.transport, a, url);
        const columns = try a.alloc(C.ColumnId, near.schema.len);
        for (columns, 0..) |*id, i| id.* = .of(columns.len - 1 - i);
        const whole = try Dump.all(a, null, near, .{ .source = .of(0), .columns = columns }, false);
        for ([_]usize{ 1, 700, 5000 }) |bytes| for ([_]bool{ false, true }) |codes| {
            var p: C.ReadPlan = .{ .source = .of(0), .columns = columns, .window = .{ .bytes = bytes } };
            if (codes) p.mode = .codes;
            for ([_]C.Source{ far, near }) |src| {
                const strips = try Dump.all(a, &f.transport, src, p, false);
                try t.expectEqualStrings(whole.text.items, strips.text.items);
                whole_tiles += whole.tiles;
                strip_tiles[@intFromBool(src.remote)] += strips.tiles;
                if (bytes == 700) {
                    const paused = try Dump.all(a, &f.transport, src, p, true);
                    try t.expectEqualStrings(whole.text.items, paused.text.items);
                }
            }
        };
    }
    for (strip_tiles) |n| try t.expect(n > whole_tiles / 2);
}

test "spine read: DECIMAL and INT96 columns come in strips too" {
    const parquet = @import("parquet.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Each of the nine columns has a page of 1024 rows and one of 476 in each row group.
    const path = "ci/fixtures/parquet/decimal_int96_page_index.parquet";
    const bytes = try std.Io.Dir.cwd().readFileAlloc(std.Io.Threaded.global_single_threaded.io(), path, a, .limited(1 << 20));
    const src = try read.describe(null, a, path);
    const meta = @import("snapshot.zig").file(src, 0).?.meta.?;
    const columns = try a.alloc(C.ColumnId, src.schema.len);
    for (columns, 0..) |*id, i| id.* = .of(i);
    for ([_]bool{ false, true }) |codes| {
        const p: C.ReadPlan = .{ .source = .of(0), .columns = columns, .mode = if (codes) .codes else .decoded };
        const want: Dump = try .all(a, null, src, p, false);
        var got: Dump = .{};
        for (meta.row_groups.items, 0..) |*rg, n| {
            const group: parquet.RowGroup = try .init(a, meta, n, rg, bytes.len, p);
            const s = try @import("strip.zig").Strip.init(t.allocator, .{ .mapped = bytes }, group, p, 1);
            defer s.deinit();
            _ = try s.offer(a, p, 0, &.{});
            try t.expect(s.shrink(0)); // to a page of each
            for ([_]usize{ 0, 1024 }, [_]usize{ 1024, 476 }) |from, len| {
                const x = (try s.offer(a, p, from, &.{})).tile;
                try t.expectEqual(len, x.len);
                try got.add(a, x, from);
            }
        }
        try t.expectEqualStrings(want.text.items, got.text.items);
    }
}

test "spine read: a strip that ran out of memory at any point is asked for again from the same row" {
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/count_certificate_dict.parquet");
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const src = try read.describe(&f.transport, a, url);
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2) }, .window = .{ .bytes = 5000 } };
    const want: Dump = try .all(a, &f.transport, src, p, false);
    var failed: usize = 0;
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = std.testing.FailingAllocator.init(t.allocator, .{});
        const r = try read.open(&f.transport, .{ .allocator = short.allocator(), .bytes = 64 << 20 }, src, p, 1, &.{});
        defer r.deinit();
        defer r.close();
        if (after % 2 == 1) {
            // Alone after a pause, the reader first tries with less.
            r.pause(true);
            r.pause(false);
        }
        short.fail_index = short.alloc_index + after / 2;
        var got: Dump = .{};
        var row: usize = 0;
        try t.expect(try r.segment(0, 0, 0));
        while (true) {
            const offer = r.nextTile(0, .{}) catch |err| {
                try t.expectEqual(error.OutOfMemory, err);
                short.fail_index = std.math.maxInt(usize);
                r.pause(true);
                r.pause(false);
                try t.expect(try r.segment(0, 0, row));
                continue;
            } orelse break;
            try got.add(a, offer.tile, row);
            row += offer.tile.len;
        }
        try t.expectEqual(2048, row);
        try t.expectEqualStrings(want.text.items[0..got.text.items.len], got.text.items);
        if (!short.has_induced_failure) break;
        failed += 1;
    }
    try t.expect(failed > 20);
}

test "spine read: short of memory, a row group comes in strips, and none of it is fetched over and over" {
    const ledger = @import("../../core/ledger.zig");
    var f: Fixture = undefined;
    const path = "ci/fixtures/parquet/topn_descending.parquet";
    try f.serve(path);
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ url, path }) |name| {
        const src = try read.describe(&f.transport, a, name);
        const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{ .bytes = 64 << 20 } };
        const want: Dump = try .all(a, &f.transport, src, p, false);
        var whole: usize = 0;
        var strips: usize = 0;
        var refused: usize = 0;
        var enough: usize = 0; // the smallest limit that was
        var need: usize = 0; // the most a refusal asked for
        // From plenty down to nothing. The window always has room for the whole row group.
        var limit: usize = 4 << 20;
        while (limit > 0) : (limit -= 128 << 10) {
            var budget: ledger.SharedBudget = .{ .limit = limit };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            const before = f.server.get_bytes;
            defer std.debug.assert(budget.used.load(.monotonic) == 0);
            const lease: C.Lease = .{ .allocator = charged.allocator(), .bytes = limit };
            const r = read.open(&f.transport, lease, src, p, 1, &.{}) catch |err| {
                try t.expectEqual(error.OutOfMemory, err);
                refused += 1;
                continue;
            };
            defer r.deinit();
            defer r.close();
            r.pause(true);
            r.pause(false);
            var got: Dump = .{};
            var row: usize = 0;
            try t.expect(try r.segment(0, 0, 0));
            const full = while (r.nextTile(0, .{})) |offer| {
                const x = (offer orelse break true).tile;
                try got.add(a, x, row);
                row += x.len;
                // What uses the tile needs memory too.
                if (limit >= 1 << 20) try t.expect(budget.used.load(.monotonic) <= limit - limit / 8);
            } else |err| blk: {
                try t.expectEqual(error.OutOfMemory, err);
                // The driver asks when everybody has let go.
                try t.expect(try r.nextTile(0, .{ .stop = true }) == null);
                r.close();
                need = @max(need, r.need(0));
                break :blk false;
            };
            try t.expectEqualStrings(want.text.items[0..got.text.items.len], got.text.items);
            try t.expect(f.server.get_bytes - before <= 3 * f.bytes.len);
            if (!full) refused += 1 else if (got.tiles == 1) whole += 1 else strips += 1;
            if (full) try t.expectEqual(100_000, row);
            if (full) enough = limit;
        }
        try t.expect(need <= enough and need >= 80_000); // a page of 10,000 values
        try t.expect(whole > 0 and strips > 0 and refused > 0);
    }
}

test "spine read: a column only the filter needs is not fetched where the whole row group passes" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), url);
    // Column 0 of group g begins at 2g: this passes groups 3 to 7 whole, and the others in part.
    const cuts = [_]C.Cut{within(6, null)};
    const await0: C.Cut = .{ .keys_of = .{ .producer = .of(0), .column = .of(0) } };
    for ([_]bool{ false, true }) |strips| for ([_]bool{ false, true }) |awaited| {
        var p = plan(8);
        p.columns = &.{ .of(1), .of(0) };
        p.cuts = if (awaited) &.{ cuts[0], await0 } else &cuts;
        p.filter = .{ .program = .of(9), .only = &.{.of(0)} };
        if (strips) p.window.bytes = 100;
        const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
        const r = try read.open(&f.transport, lease, src, p, 1, &cuts);
        defer r.deinit();
        defer r.close();
        for (0..8) |g| {
            const before = f.server.get_bytes;
            try t.expect(try r.segment(0, g, 0));
            var rows: usize = 0;
            while (try r.nextTile(0, .{})) |offer| {
                const x = offer.tile;
                rows += x.len;
                try t.expectEqual(500, x.columns[0].data.bytes.len);
                try t.expectEqual(@as(?C.ProgramId, if (g >= 3) .of(9) else null), x.passed_filter);
                try t.expectEqual(g >= 3 and !awaited, x.columns[1].data == .omitted);
            }
            try t.expectEqual(500, rows);
            const fetched = f.server.get_bytes - before;
            try t.expectEqual(g >= 3 and !awaited, fetched < 3000); // column 1 alone; with column 0 it is over 4000
        }
    };
}

test "spine read: connections and keys are asked for when a source needs them" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var transport: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    defer transport.deinit();
    _ = try read.describe(&transport, a, "ci/fixtures/parquet/bloom_keys.parquet");
    try t.expect(transport.pool == null);
    // Without keys the store says so itself.
    try t.expectError(error.NoCredentials, read.describe(&transport, a, url));
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try t.expect(f.transport.pool == null);
    _ = try read.describe(&f.transport, a, url);
    try t.expect(f.transport.pool != null);
}

test "spine read: a pattern is listed and its files are read over one shared connection" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    // Not wanted: another ending, a file in a folder below, a name that differs before the star.
    for ([_][]const u8{ "d/y b.parquet", "d/x.parquet", "d/x.csv", "d/below/x.parquet", "e/x.parquet" }) |key|
        try f.server.serveBytes(key, f.bytes);
    const src = try read.describe(&f.transport, arena.allocator(), "s3://bkt/d/*.parquet");
    try t.expectEqual(2, src.paths.len);
    try t.expectEqualStrings("s3://bkt/d/x.parquet", src.paths[0]);
    try t.expectEqualStrings("s3://bkt/d/y b.parquet", src.paths[1]);
    try t.expectEqual(8000, src.facts.?.rows.?);
    try t.expectEqual(1, f.server.conns);
    try t.expectError(error.NoFiles, read.describe(&f.transport, arena.allocator(), "s3://bkt/q/*.parquet"));
}

test "spine read: no more tiles are lent at once than leave room for the steps" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), url);
    const p = plan(8);
    const meta = @import("snapshot.zig").file(src, 0).?.meta.?;
    const rg = &meta.row_groups.items[0];
    const g: @import("parquet.zig").RowGroup = try .init(arena.allocator(), meta, 0, rg, f.bytes.len, p);
    const one = g.size() + g.decoded(p);
    const Other = struct {
        reader: C.Reader,
        done: std.atomic.Value(bool) = .init(false),
        got: anyerror!?C.Offer = null,

        fn run(o: *@This()) void {
            o.got = o.reader.nextTile(1, .{});
            o.done.store(true, .release);
        }
    };
    // Room for one with something to spare, and for all.
    for ([_]usize{ one * 2, one * 100 }, [_]bool{ true, false }) |free, waits| {
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = free }, src, p, 2, &.{});
        defer r.deinit();
        defer r.close();
        for (0..2) |w| try t.expect(try r.segment(w, w, 0));
        try t.expect(try r.nextTile(0, .{}) != null);
        var other: Other = .{ .reader = r };
        const thread = try std.Thread.spawn(.{}, Other.run, .{&other});
        if (waits) {
            try std.Io.sleep(t.io, .fromMilliseconds(50), .awake);
            try t.expect(!other.done.load(.acquire));
            try t.expect(try r.nextTile(0, .{}) == null); // through with the first
        }
        thread.join();
        try t.expect(try other.got != null);
    }
}

test "spine read: a footer takes one request, and a small object no other" {
    const Case = struct { tail: usize, open: usize, all: usize };
    for ([_]Case{
        // Larger than what is asked for at first, but not its footer.
        .{ .tail = 64 << 10, .open = 1, .all = 1 + 8 },
        .{ .tail = 100, .open = 2, .all = 2 + 8 },
        .{ .tail = 1 << 20, .open = 1, .all = 1 },
    }) |case| {
        var f: Fixture = undefined;
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        try f.start();
        defer f.deinit();
        f.transport.tail = case.tail;
        const src = try read.describe(&f.transport, a, url);
        try t.expectEqual(case.open, f.server.gets);
        var p = plan(8);
        p.window.jobs = 1;
        const file = try read.describe(null, a, "ci/fixtures/parquet/bloom_keys.parquet");
        const near: Dump = try .all(a, null, file, p, false);
        const far: Dump = try .all(a, &f.transport, src, p, false);
        try t.expectEqualStrings(near.text.items, far.text.items);
        try t.expectEqual(case.all, f.server.gets);
    }
}
