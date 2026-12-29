const std = @import("std");
const t = std.testing;
const ledger = @import("../../core/ledger.zig");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const none = @import("tiles_tests.zig").none;
const all_pass = @import("tiles_tests.zig").all_pass;
const drive = @import("../drive.zig");
const query = @import("../query.zig");
const MetaCache = @import("../../io/meta_cache.zig").MetaCache;
const Diag = @import("../../core/diag.zig").Diag;
const profile = @import("../../profile.zig");
const profile_summary = @import("../../profile_summary.zig");

const FakeS3 = @import("../../io/fake_s3.zig").FakeS3;

const url = "s3://bkt/obj";
pub const Fixture = struct {
    server: FakeS3,
    bytes: []u8,
    endpoint: [64]u8,
    env: [4:null]?[*:0]const u8,
    transport: read.Transport,
    budget: ledger.SharedBudget,
    endings: read.Endings,

    fn start(f: *Fixture) !void {
        return f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    }
    pub fn serve(f: *Fixture, path: []const u8) !void {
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
        f.transport = .{ .gpa = t.allocator, .io = t.io, .env = @import("../../core/system.zig").testEnv(&f.env) };
        f.budget = .{ .limit = std.math.maxInt(usize) };
        f.endings = .init(t.allocator, &f.budget, read.Endings.usual);
        f.transport.tail = 8; // most tests count what comes after the footers
    }
    pub fn deinit(f: *Fixture) void {
        f.endings.deinit();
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

test "engine read: a driver reads S3 with room for one segment ahead" {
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

test "engine read: S3 workers short of memory fetch nothing twice and never count too few rows" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const bound: C.Bound = .{ .sources = &.{source}, .relations = &.{}, .root = .of(0), .evaluator = .{ .ctx = "", .evaluate = Count.evaluate } };
    // One worker with fixed sizes gets by with little, and at every limit from there on. Side by side it is up to chance
    // whether the memory lasts.
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const fixed = workers == 1;
        var p = plan(8);
        if (fixed) p.window = .{ .jobs = 0, .segments = 1, .bytes = p.window.bytes };
        const steps = [_]C.Step{
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .read = p } },
            .{ .relation = .of(0), .schema = fields, .inputs = &.{}, .op = .{ .group = .{ .keys = &.{}, .totals = &.{} } } },
        };
        var peak: usize = 256 << 10;
        var least = peak;
        var refused = false;
        while (peak > 0) : (peak -= 4 << 10) {
            const attempt: C.Attempt = .{
                .steps = &steps,
                .workers = workers,
                .budget = .{ .peak = peak, .fixed = fixed },
                .phases = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) }},
            };
            const spec: C.Plan = .{ .bound = &bound, .attempts = &.{attempt} };
            var run: C.Run = .{ .plan = &spec };
            var total: i64 = 0;
            const before = f.server.gets;
            if (drive.run(.{ .allocator = t.allocator, .open = read.open, .transport = &f.transport, .start = Count.start }, &run, .{ .ctx = &total, .write = Count.write, .commit = Count.commit, .abort = Count.abort, .mode = .staged })) {
                try t.expectEqual(4000, total);
                // The footer in two requests, and each row group in one.
                try t.expectEqual(10, f.server.gets - before);
                try t.expect(!fixed or !refused);
                least = peak;
            } else |err| {
                try t.expectEqual(error.ExceededMemoryBudget, err);
                try t.expectEqual(0, total);
                refused = true;
            }
        }
        if (fixed) try t.expect(least <= 128 << 10);
    }
}

test "engine read: empty projection counts S3 rows with no data GET" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var p = plan(8);
    p.columns = &.{};
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, source, p, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    try t.expectEqual(2, before); // trailer and footer
    try t.expectEqual(0, r.pumps);
    r.pump();
    var rows: usize = 0;
    for (0..8) |i| {
        try t.expect(try r.segment(0, i));
        const x = (try r.nextTile(0, .{})).?.offer.tile;
        try t.expectEqual(0, x.columns.len);
        rows += x.len;
        try t.expect(try r.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4000, rows);
    try t.expectEqual(before, f.server.gets);
}

test "engine read: S3 fetches only the row groups that every cut leaves" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    // Group g holds 2g to 7984 + 2g: the first cut leaves 1 to 7, the second 0 to 5, and the third 2 to 7.
    const all = [_]C.Cut{ within(7986, null), within(null, 11), within(7988, null) };
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    const r = try read.open(&f.transport, lease, source, plan(8), 1, &all, none, .{});
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    for (0..8) |i| {
        try t.expect(try r.segment(0, i));
        const got = try r.nextTile(0, .{});
        try t.expectEqual(i >= 2 and i <= 5, got != null);
        if (got) |x| try t.expectEqual(@as(i64, @intCast(2 * i)), x.offer.tile.columns[0].data.int[0]);
        try t.expect(try r.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4, f.server.gets - before);
}

test "engine read: S3 goes best first, and last where the cuts leave nothing" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    // Group g holds 2g to 7984 + 2g, and the cut leaves 0 to 5.
    const cuts = [_]C.Cut{within(null, 11)};
    var p = plan(1);
    p.window.jobs = 1; // else a row group comes in two parts
    p.best_first = .{ .column = .of(0), .direction = .desc, .nulls = .last };
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 1, &cuts, none, .{});
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    for (0..8) |n| {
        try t.expect(try r.segment(0, n));
        const offer = try r.nextTile(0, .{});
        try t.expectEqual(n < 6, offer != null);
        if (offer) |o| {
            try t.expectEqual(5 - n, o.offer.tile.segment);
            try t.expectEqual(@as(i64, @intCast(2 * (5 - n))), o.offer.tile.columns[0].data.int[0]);
            try t.expect(try r.nextTile(0, .{}) == null);
            // One segment at a time: nobody has asked for those the sort may not need.
            try t.expectEqual(n + 1, f.server.gets - before);
        }
        const best = r.vtable.rest.?(r.ctx, n).best;
        const left: ?i64 = if (n < 5) @intCast(7984 + 2 * (4 - n)) else null;
        try t.expectEqual(left, if (best) |one| one.data.int[0] else null);
    }
    try t.expect(!try r.segment(0, 8));
}

test "engine read: S3 fetches nothing ahead of time that may not be needed, and all of it once it is" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    var claims: [8][2]i64 = undefined;
    for (&claims, 0..) |*one, g| one.* = @splat(@intCast(10 * g));
    try @import("best_tests.zig").claim(&f.transport, arena.allocator(), src, 0, &claims);
    // With a cut even disjoint ranges cannot tell how many rows will pass.
    for ([_]struct { usize, ?usize, []const C.Cut }{
        .{ 1, 1, &.{} },    .{ 500, 1, &.{} },     .{ 501, 2, &.{} },
        .{ 1500, 3, &.{} }, .{ 3501, null, &.{} }, .{ 1, null, &.{within(0, null)} },
    }) |case| {
        const wanted, const promising, const cuts = case;
        var p = plan(8);
        p.window.jobs = 1;
        p.best_first = .{ .column = .of(0), .direction = .asc, .nulls = .last, .wanted = wanted };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 1, cuts, none, .{});
        defer r.deinit();
        try t.expectEqual(if (promising) |m| C.Reader.Promising{ .segments = m } else null, r.promising);
        const before = f.server.gets;
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        errdefer {
            r.close();
            pump.join();
        }
        for (0..8) |n| {
            try t.expect(try r.segment(0, n));
            try t.expectEqual(n, (try r.nextTile(0, .{})).?.offer.tile.segment);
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
test "engine read: a reader says after how many row groups a LIMIT may be met, those counted that it passes over" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    // The second leaves nothing of the first row group.
    const none_cut: []const C.Cut = &.{};
    const first_cut: []const C.Cut = &.{within(7986, null)};
    for ([_][]const u8{ url, "ci/fixtures/parquet/bloom_keys.parquet" }) |name| {
        const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, name);
        for ([_]struct { ?usize, []const C.Cut, ?usize }{
            .{ null, none_cut, null },
            .{ 1, none_cut, 1 },
            .{ 500, none_cut, 1 },
            .{ 501, none_cut, 2 },
            .{ 4000, none_cut, 8 },
            .{ 4001, none_cut, null },
            .{ 1, first_cut, 2 },
            .{ 501, first_cut, 3 },
        }) |case| {
            const wanted, const cuts, const promising = case;
            errdefer std.debug.print("{s}, {?d} rows\n", .{ name, wanted });
            var p = plan(8);
            p.wanted = if (wanted) |rows| .{ .rows = rows } else null;
            const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };
            const r = try read.open(&f.transport, lease, src, p, 1, cuts, none, .{});
            defer r.deinit();
            defer r.close();
            try t.expectEqual(if (promising) |m| C.Reader.Promising{ .segments = m } else null, r.promising);
            try t.expectEqual(@as(u64, if (cuts.len > 0) 3500 else 4000), r.rows);
            // It is a hint: all of them can still be read.
            for (0..8) |n| {
                try t.expect(try r.segment(0, n));
                while (try r.nextTile(0, .{})) |_| {}
            }
            try t.expect(!try r.segment(0, 8));
        }
    }
    // Local `first_tile` picks the first surviving nonempty piece's arm-local index + 1 regardless of `wanted.rows`.
    {
        const all_pruned: []const C.Cut = &.{within(999_999_999, null)};
        const local_src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, "ci/fixtures/parquet/bloom_keys.parquet");
        for ([_]struct { usize, []const C.Cut, ?C.Reader.Promising }{
            .{ 1, none_cut, .{ .first_tile = 1 } },
            .{ 4001, none_cut, .{ .first_tile = 1 } },
            .{ 1, first_cut, .{ .first_tile = 2 } },
            .{ 4001, first_cut, .{ .first_tile = 2 } },
            .{ 1, all_pruned, null },
        }) |case| {
            const rows, const cuts, const expected = case;
            var p = plan(8);
            p.wanted = .{ .rows = rows, .first_tile = true };
            const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, local_src, p, 1, cuts, none, .{});
            defer r.deinit();
            defer r.close();
            try t.expectEqual(expected, r.promising);
        }
    }
}

test "engine read: a LIMIT asks S3 at first for the row groups that may be enough, and for more if they weren't" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const from = "FROM '" ++ url ++ "' ";
    // With how many requests for data, if that is certain.
    for ([_]struct { []const u8, ?usize, []const u8 }{
        .{ "SELECT id " ++ from ++ "LIMIT 2", 1, "{\"id\":0}\n{\"id\":16}\n" },
        .{ "SELECT id " ++ from ++ "LIMIT 2 OFFSET 498", 1, "{\"id\":7968}\n{\"id\":7984}\n" },
        .{ "SELECT id " ++ from ++ "LIMIT 2 OFFSET 499", 2, "{\"id\":7984}\n{\"id\":2}\n" },
        // The footer rules the first row group out, and those after it have one such row each.
        .{ "SELECT id " ++ from ++ "WHERE id >= 7986 LIMIT 1", 1, "{\"id\":7986}\n" },
        .{ "SELECT id " ++ from ++ "WHERE id >= 7986 LIMIT 3", null, "{\"id\":7986}\n{\"id\":7988}\n{\"id\":7990}\n" },
        // Only the sixth has any.
        .{ "SELECT id " ++ from ++ "WHERE id >= 7986 AND id % 16 = 10 LIMIT 2", null, "{\"id\":7994}\n" },
        .{ "SELECT id " ++ from ++ "WHERE id % 16 = 10 LIMIT 2", null, "{\"id\":10}\n{\"id\":26}\n" },
        .{
            "SELECT x.id FROM '" ++ url ++ "' x " ++
                "JOIN (SELECT id " ++ from ++ "WHERE id % 16 = 10) y ON x.id = y.id LIMIT 2",
            null,
            "{\"id\":10}\n{\"id\":26}\n",
        },
    }) |case| for ([_]usize{ 1, 3, 8 }) |workers| {
        const sql, const gets, const want = case;
        errdefer std.debug.print("{d} workers: {s}\n", .{ workers, sql });
        const Settings = @import("../choose.zig").Settings;
        const settings: Settings = .{ .workers = workers, .all_workers = true, .memory = 64 << 20 };
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, settings, &f.transport, null);
        defer q.deinit();
        for (0..10) |_| {
            const before = f.server.gets;
            var out: std.Io.Writer.Allocating = .init(a);
            var lines: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
            _ = try q.run(t.allocator, lines.sink());
            try t.expectEqualStrings(want, out.written());
            if (gets) |n| try t.expectEqual(n, f.server.gets - before);
        }
    };
}

fn within(lower: ?i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = .of(0), .set = .{ .range = range }, .keep_null = false } };
}

test "engine read: every S3 open compares the version of the trailer GET with the described one" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    try t.expect(src.remote and src.canReplayPinned());
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    // A source that comes without its footers reads them at the version it names.
    src.opened = null;
    for (0..2) |_| {
        const r = try read.open(&f.transport, lease, src, plan(2), 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(500, (try r.nextTile(0, .{})).?.offer.tile.len);
    }
    // The fake server uses object length as its ETag.
    try f.server.serveBytes("obj", f.bytes[1..]);
    try t.expectError(error.SourceChanged, read.open(&f.transport, lease, src, plan(2), 1, &.{}, none, .{}));
}

test "engine read: learning asks for a footer again only if there was no room for it, and only at its version" {
    for ([_]bool{ true, false }) |room| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        const a = arena.allocator();
        if (!room) f.endings.most = 0;
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const described = f.server.gets;
        const known = try read.learn(&f.transport, a, t.allocator, src, &.{.of(0)}, null);
        try t.expectEqual(described + @intFromBool(!room), f.server.gets);
        try t.expectEqual(8000 / 2, known.facts.?.rows.?);
        // Nobody needs it any more.
        try t.expectEqual(0, f.budget.used.load(.monotonic));
        const learned = f.server.gets;
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, known, plan(2), 1, &.{}, none, .{});
        r.close();
        r.deinit();
        try t.expectEqual(learned, f.server.gets);
        // A footer that is asked for again has to be the one that was described.
        try f.server.serveBytes("obj", f.bytes[1..]);
        try t.expectError(error.SourceChanged, read.learn(&f.transport, a, t.allocator, src, &.{.of(0)}, null));
    }
}

test "engine read: a remote footer takes little more memory than it has bytes" {
    const learn_tests = @import("learn_tests.zig");
    const snapshot = @import("snapshot.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const groups: [2000]learn_tests.Most = @splat(1);
    try learn_tests.write(a, tmp.dir, "0.parquet", .signed, &groups);
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "0.parquet" });
    try f.server.serveBytes("obj", try @import("../../local_fs.zig").readFile(a, path));
    for ([_]bool{ true, false }) |kept| {
        const footer = f.server.object("obj").?.len - 12;
        var budget: ledger.SharedBudget = .{ .limit = 1 << 30 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var endings: read.Endings = .init(t.allocator, &budget, read.Endings.usual);
        defer endings.deinit();
        budget.spare = endings.spare();
        budget.limit = footer + footer / 8;
        const src = try read.describe(&f.transport, a, charged.allocator(), if (kept) &endings else null, url);
        try t.expectEqual(footer, snapshot.file(src, 0).?.format.parquet.footer_len);
        const known = try read.learn(&f.transport, a, charged.allocator(), src, &.{.of(0)}, null);
        try t.expectEqual(groups.len, known.facts.?.segments.?);
        try t.expect(footer > 200 << 10);
        try t.expectEqual(0, budget.used.load(.monotonic));
    }
}

test "engine read: a described S3 source opens without a request and never mixes versions" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    try t.expectEqual(2, f.server.gets);
    const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
    var count = plan(8);
    count.columns = &.{};
    const rows = try read.open(&f.transport, lease, src, count, 1, &.{}, none, .{});
    defer rows.deinit();
    defer rows.close();
    const r = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(2, f.server.gets);
    try t.expect(try r.segment(0, 0));
    try t.expectEqual(500, (try r.nextTile(0, .{})).?.offer.tile.len);
    try t.expectEqual(3, f.server.gets);
    try t.expect(try r.nextTile(0, .{}) == null);

    // The object is replaced between two ranges, and then between describe and the first range.
    try f.server.serveBytes("obj", f.bytes[1..]);
    try t.expect(try r.segment(0, 1));
    try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
    const late = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
    defer late.deinit();
    defer late.close();
    try t.expect(try late.segment(0, 0));
    try t.expectError(error.SourceChanged, late.nextTile(0, .{}));

    // The footer is one version whole: what it alone answers needs no request, before or after.
    const before = f.server.gets;
    var n: usize = 0;
    for (0..8) |i| {
        try t.expect(try rows.segment(0, i));
        n += (try rows.nextTile(0, .{})).?.offer.tile.len;
        try t.expect(try rows.nextTile(0, .{}) == null);
    }
    try t.expectEqual(4000, n);
    try t.expectEqual(before, f.server.gets);
}

test "engine read: S3 is asked whether a file changed, not for its end again" {
    // The end alone in one request or in two, or the whole object. What the second query asks for after that is the same.
    const Case = struct { tail: usize, first: u32, second: u32 };
    for ([_]Case{
        .{ .tail = 8, .first = 2, .second = 1 },
        .{ .tail = 64 << 10, .first = 1, .second = 1 },
        .{ .tail = 1 << 20, .first = 1, .second = 1 },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        var cache: MetaCache = .init(t.allocator, 1 << 20);
        defer cache.deinit();
        f.transport.known = &cache;
        f.transport.tail = case.tail;
        const near: Dump = try .all(a, null, try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet"), plan(8));
        var for_rows: [2]u32 = undefined;
        for (&for_rows, [_]u32{ case.first, case.second }, 0..) |*rows, asked, n| {
            const before = f.server.gets;
            const bytes = f.server.get_bytes;
            var endings: read.Endings = .init(t.allocator, &f.budget, read.Endings.usual);
            defer endings.deinit();
            const src = try read.describe(&f.transport, a, t.allocator, &endings, url);
            try t.expectEqual(asked, f.server.gets - before);
            if (n == 1) try t.expectEqual(bytes, f.server.get_bytes);
            const described = f.server.gets;
            const far: Dump = try .all(a, &f.transport, src, plan(8));
            try t.expectEqualStrings(near.text.items, far.text.items);
            rows.* = f.server.gets - described;
        }
        try t.expectEqual(for_rows[0], for_rows[1]);
        try t.expectEqual(1, cache.by_key.count());
        // A limit that has no room for what is known refuses the query, and nothing stays behind.
        var none_left: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = 0 });
        try t.expectError(error.OutOfMemory, read.describe(&f.transport, a, none_left.allocator(), null, url));
    }
}

test "engine read: what is known of an S3 file is never mixed with another version of it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var cache: MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    const old = try read.describe(&f.transport, a, t.allocator, null, url);

    // Replaced between two queries: the second reads the new file, and the third knows it.
    const other_path = "ci/fixtures/parquet/count_certificate_plain.parquet";
    const other = try @import("../../local_fs.zig").readFile(a, other_path);
    try f.server.serveBytes("obj", other);
    const local = try read.describe(null, a, t.allocator, null, other_path);
    for ([_]u32{ 2, 1 }) |asked| {
        const before = f.server.gets;
        const new = try read.describe(&f.transport, a, t.allocator, null, url);
        try t.expectEqual(asked, f.server.gets - before);
        try t.expect(!std.mem.eql(u8, old.versions[0], new.versions[0]));
        try t.expectEqual(local.schema.len, new.schema.len);
        for (local.schema, new.schema) |x, y| try t.expectEqualStrings(x.name, y.name);
    }
    try t.expectEqual(1, cache.by_key.count());

    // Replaced between the answer that nothing changed and the first rows.
    try f.server.serveBytes("obj", f.bytes);
    _ = try read.describe(&f.transport, a, t.allocator, null, url);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    try f.server.serveBytes("obj", f.bytes[1..]);
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, plan(8), 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    try t.expectError(error.SourceChanged, r.nextTile(0, .{}));

    // Some stores send a changed object whole. A large one isn't read through, and a small one replaces what was known.
    f.server.lock();
    f.server.changed_comes_whole = true;
    f.server.unlock();
    f.transport.tail = 64 << 10;
    // An end that is shorter than what a query asks for is no use to it. So one of this length has to be known.
    try f.server.serveBytes("obj", f.bytes);
    _ = try read.describe(&f.transport, a, t.allocator, null, url);
    const large = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/census_widefilter.parquet");
    const small = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/dict_index_ok.parquet");
    for ([_][]const u8{ large, small, f.bytes }) |bytes| {
        try f.server.serveBytes("obj", bytes);
        for ([_]u32{ 2, 1 }) |asked| {
            const before = f.server.gets;
            const new = try read.describe(&f.transport, a, t.allocator, null, url);
            try t.expectEqual(asked, f.server.gets - before);
            try t.expectEqual(bytes.len, @import("snapshot.zig").file(new, 0).?.len);
        }
        try t.expectEqual(1, cache.by_key.count());
    }

    // The same name at another endpoint is another file, even if its version looks the same.
    var elsewhere: Fixture = undefined;
    try elsewhere.start();
    defer elsewhere.deinit();
    elsewhere.transport.known = &cache;
    _ = try read.describe(&elsewhere.transport, a, t.allocator, null, url);
    try t.expectEqual(2, elsewhere.server.gets);
    try t.expectEqual(2, cache.by_key.count());
}

/// Every value of a source as text, one line per row, read by one worker. Also how many tiles it took.
pub const Dump = struct {
    text: std.ArrayList(u8) = .empty,
    tiles: usize = 0,

    pub fn add(d: *Dump, a: std.mem.Allocator, x: C.Tile, from: usize) !void {
        d.tiles += 1;
        try t.expectEqual(from, x.first);
        for (0..x.len) |i| {
            if (x.keep.len != 0 and x.keep[i / 64] >> @intCast(i % 64) & 1 == 0) continue;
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
    pub fn all(a: std.mem.Allocator, ctx: ?*anyopaque, src: C.Source, p: C.ReadPlan) !Dump {
        const room = if (p.window.bytes > 0) p.window.bytes else 64 << 20;
        var d: Dump = .{};
        try d.one(a, ctx, .{ .allocator = t.allocator, .bytes = room }, src, p);
        return d;
    }
    pub fn one(
        d: *Dump,
        a: std.mem.Allocator,
        ctx: ?*anyopaque,
        lease: C.Lease,
        src: C.Source,
        p: C.ReadPlan,
    ) !void {
        const r = try read.open(ctx, lease, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        var n: usize = 0;
        while (try r.segment(0, n)) : (n += 1) {
            var row: usize = 0;
            while (try r.nextTile(0, .{})) |next| {
                const offer = next.offer;
                try d.add(a, offer.tile, row);
                row += offer.tile.len;
            }
        }
    }
};

test "engine read: only wanted chunks are fetched, and a gap between them only to save requests" {
    const parquet = @import("parquet.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start(); // 8 row groups with chunks of about 2064, 2624, 95 and 2027 bytes
    defer f.deinit();
    const a = arena.allocator();
    const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const meta = try @import("footer_tools.zig").whole(a, "ci/fixtures/parquet/bloom_keys.parquet");
    const Case = struct { columns: []const C.ReadSlot, jobs: usize, gets: usize, gaps: bool = false };
    for ([_]Case{
        // The first and the last column of each row group. What lies between is read along if that takes less time than
        // a request of its own costs, and the more are under way, the less one costs. How many it takes has no say.
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 1, .gets = 8, .gaps = true },
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 16, .gets = 8, .gaps = true },
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 500, .gets = 8, .gaps = true }, // 4000 bytes
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 1000, .gets = 16 }, // 2000 bytes
        // Neighbours come together.
        .{ .columns = &.{ .of(0), .of(1) }, .jobs = 16, .gets = 8 },
        .{ .columns = &.{ .of(0), .of(1) }, .jobs = 1000, .gets = 8 },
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
        const want: Dump = try .all(a, null, near, p);
        const got: Dump = try .all(a, &f.transport, src, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expectEqual(case.gets, f.server.gets - gets);
        const read_bytes = f.server.get_bytes - bytes;
        try t.expect(read_bytes <= 2 * wanted and read_bytes >= wanted);
        try t.expectEqual(case.gaps, read_bytes > wanted);
    }
}

test "engine read: a row group too large to hold comes page by page with every value in place" {
    var whole_tiles: usize = 0;
    var fed_tiles: usize = 0;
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
        const near = try read.describe(null, a, t.allocator, null, path);
        const far = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const columns = try a.alloc(C.ReadSlot, near.schema.len);
        for (columns, 0..) |*id, i| id.* = .of(columns.len - 1 - i);
        const whole = try Dump.all(a, null, near, .{ .source = .of(0), .columns = columns });
        for ([_]usize{ 1, 700, 5000 }) |bytes| for ([_]bool{ false, true }) |codes| {
            var p: C.ReadPlan = .{ .source = .of(0), .columns = columns, .window = .{ .bytes = bytes } };
            if (codes) p.mode = .codes;
            const fed = try Dump.all(a, &f.transport, far, p);
            try t.expectEqualStrings(whole.text.items, fed.text.items);
            whole_tiles += whole.tiles;
            fed_tiles += fed.tiles;
        };
    }
    try t.expect(fed_tiles > whole_tiles / 2);
}

test "engine read: a read that runs out of memory at any point says so and gives all of it back" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/count_certificate_dict.parquet");
    defer f.deinit();
    const a = arena.allocator();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    // Page by page, and whole.
    for ([_]usize{ 5000, 64 << 20 }) |bytes| {
        const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2) }, .window = .{ .bytes = bytes } };
        const want: Dump = try .all(a, &f.transport, src, p);
        var after: usize = 0;
        while (true) : (after += 1) {
            var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
            var got: Dump = .{};
            const err = got.one(a, &f.transport, .{ .allocator = short.allocator(), .bytes = 64 << 20 }, src, p);
            try t.expectEqualStrings(want.text.items[0..got.text.items.len], got.text.items);
            if (!short.has_induced_failure) {
                try err;
                break;
            }
            try t.expectError(error.OutOfMemory, err);
        }
        try t.expect(after > 20);
    }
}

test "engine read: what a read needs with fixed sizes is the same at every limit, whole and page by page" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/topn_descending.parquet");
    defer f.deinit();
    const a = arena.allocator();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    var peaks: [2]usize = undefined;
    // Whole, and page by page.
    for ([_]usize{ 64 << 20, 100 << 10 }, &peaks) |bytes, *peak| {
        const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{ .bytes = bytes } };
        const want: Dump = try .all(a, &f.transport, src, p);
        var fetched: ?usize = null;
        peak.* = 64 << 20;
        for (0..3) |round| {
            const limit = if (round < 2) peak.* else peak.* - 1;
            var budget: ledger.SharedBudget = .{ .limit = limit };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            const before = f.server.get_bytes;
            var got: Dump = .{};
            const ran = got.one(a, &f.transport, .{
                .allocator = charged.allocator(),
                .bytes = C.Lease.least_bytes,
                .rows = C.Lease.least_rows,
            }, src, p);
            try t.expectEqual(0, budget.used.load(.monotonic));
            if (round == 2) {
                try t.expectError(error.OutOfMemory, ran);
                continue;
            }
            try ran;
            try t.expectEqualStrings(want.text.items, got.text.items);
            if (fetched) |n| try t.expectEqual(n, f.server.get_bytes - before);
            fetched = f.server.get_bytes - before;
            try t.expect(fetched.? <= f.bytes.len); // nothing twice
            if (round == 1) try t.expectEqual(limit, budget.peak.load(.monotonic));
            peak.* = budget.peak.load(.monotonic);
        }
    }
    try t.expect(peaks[1] < peaks[0] / 2);
}

test "engine read: a column only the filter needs is not fetched where the whole row group passes" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    // Column 0 of group g begins at 2g: this passes groups 3 to 7 whole, and the others in part.
    const cuts = [_]C.Cut{within(6, null)};
    const await0: C.Cut = .{ .keys_of = .{ .producer = .of(0), .at = .{ .column = .of(0) } } };
    for ([_]bool{ false, true }) |fed| for ([_]bool{ false, true }) |awaited| {
        var p = plan(8);
        p.columns = &.{ .of(1), .of(0) };
        p.cuts = if (awaited) &.{ cuts[0], await0 } else &cuts;
        p.filter = .{ .program = .of(9), .reads = &.{.of(0)}, .only = &.{.of(0)}, .implied = true };
        if (fed) p.window.bytes = 100;
        const lease = C.Lease{ .allocator = t.allocator, .bytes = 4 << 20 };
        const r = try read.open(&f.transport, lease, src, p, 1, &cuts, all_pass, .{});
        defer r.deinit();
        defer r.close();
        for (0..8) |g| {
            const before = f.server.get_bytes;
            try t.expect(try r.segment(0, g));
            var rows: usize = 0;
            while (try r.nextTile(0, .{})) |next| {
                const offer = next.offer;
                const x = offer.tile;
                rows += x.len;
                const n0 = switch (x.columns[0].data) {
                    .bytes => |b| b.len,
                    .dictionary => |d| d.codes.len,
                    else => 0,
                };
                try t.expectEqual(500, n0);
                try t.expectEqual(@as(?C.ProgramId, .of(9)), x.passed_filter);
                try t.expectEqual(g >= 3, x.keep.len == 0); // else it was evaluated
                try t.expectEqual(g >= 3 and !awaited, x.columns[1].data == .omitted);
            }
            try t.expectEqual(500, rows);
            const fetched = f.server.get_bytes - before;
            try t.expectEqual(g >= 3 and !awaited, fetched < 3000); // column 1 alone; with column 0 it is over 4000
        }
    };
}

test "engine read: connections and keys are asked for when a source needs them" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var transport: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    defer transport.deinit();
    _ = try read.describe(&transport, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    try t.expect(transport.pool == null);
    // Without keys the store says so itself.
    try t.expectError(error.NoCredentials, read.describe(&transport, a, t.allocator, null, url));
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try t.expect(f.transport.pool == null);
    _ = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    try t.expect(f.transport.pool != null);
}

test "engine read: a profile counts the requests and bytes that the store saw, and what was tried again" {
    if (!profile.enabled) return error.SkipZigTest;
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    f.server.fail_status = 503;
    f.server.fail_after_gets = 1; // the footer comes at once
    for ([_]u32{ 0, 1 }) |fails| {
        f.server.gets = 0;
        f.server.get_bytes = 0;
        f.server.fail = if (fails > 0) "GET /bkt/obj" else null;
        f.server.fails_left = fails;
        const p = try profile.Profiler.create(t.allocator, .{ .sample_interval_ns = 0 }, .{});
        defer p.destroy();
        var q: query.Query = undefined;
        try q.initSourceProfiled(t.allocator, .{ .sql = "SELECT sum(id) AS s FROM '" ++ url ++ "'" }, null, .{ .workers = 2 }, &f.transport, null, p);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.runIntoProfiled(t.allocator, sink.sink(), false, p);
        p.finish();
        const summary = try profile_summary.compute(t.allocator, p);
        const io = summary.io;
        try t.expect(f.server.gets > 1);
        try t.expectEqual(f.server.gets, io.gets);
        try t.expectEqual(f.server.get_bytes, io.bytes);
        try t.expectEqual(fails, io.retries);
        try t.expectEqual(0, io.errors);
        try t.expectEqual(8, io.ranges); // the column of each row group
        try t.expect(io.merged <= io.fetch_jobs and io.fetch_jobs < io.gets);
        out.clearRetainingCapacity();
        try profile_summary.writeJson(summary, p, &out.writer);
        const said = try std.json.parseFromSlice(std.json.Value, t.allocator, out.written(), .{});
        defer said.deinit();
        const told = said.value.object.get("io").?.object;
        try t.expectEqual(@as(i64, @intCast(io.gets)), told.get("gets").?.integer);
        try t.expectEqual(@as(i64, @intCast(io.bytes)), told.get("bytes").?.integer);
        try t.expect(told.get("peak_in_flight").?.integer > 0);
        try t.expect(told.get("local_bytes") == null);
        // Who asks without a profile afterwards isn't recorded in this one.
        const before = io.gets;
        _ = try q.runInto(t.allocator, sink.sink(), false);
        try t.expectEqual(before, (try profile_summary.compute(t.allocator, p)).io.gets);
    }
}

test "engine read: a pattern is listed and its files are read over one shared connection" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    // Not wanted: another ending, a file in a folder below, a name that differs before the star.
    for ([_][]const u8{ "d/y b.parquet", "d/x.parquet", "d/x.csv", "d/below/x.parquet", "e/x.parquet" }) |key|
        try f.server.serveBytes(key, f.bytes);
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, null, "s3://bkt/d/*.parquet");
    try t.expectEqual(2, src.paths.len);
    try t.expectEqualStrings("s3://bkt/d/x.parquet", src.paths[0]);
    try t.expectEqualStrings("s3://bkt/d/y b.parquet", src.paths[1]);
    const known = try @import("footer_tools.zig").learned(&f.transport, arena.allocator(), src);
    try t.expectEqual(8000, known.facts.?.rows.?);
    try t.expectEqual(1, f.server.conns);
    try t.expectError(error.NoFiles, read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, "s3://bkt/q/*.parquet"));
}

test "engine read: what S3 says when it refuses something is told of the file that is due" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    for ([_][]const u8{ "d/a.parquet", "d/b.parquet", "d/c.parquet", "d/d.parquet" }) |key| try f.server.serveBytes(key, f.bytes);
    f.server.fail_status = 403;
    f.server.fail_code = "AccessDenied";
    f.server.fail_body = "<Error><Code>AccessDenied</Code><Message>Not for you</Message></Error>";
    const sql = "SELECT sum(id) AS s FROM 's3://bkt/d/*.parquet'";
    const Case = struct { fail: []const u8, name: []const u8, said: []const u8 };
    for ([_]Case{
        .{ .fail = "GET /bkt/d/b.", .name = "s3://bkt/d/b.parquet", .said = "GET s3://bkt/d/b.parquet: 403 AccessDenied: Not for you" },
        // More than one is refused, and the first of them is due first.
        .{ .fail = "GET /bkt/d/", .name = "s3://bkt/d/a.parquet", .said = "GET s3://bkt/d/a.parquet: 403 AccessDenied: Not for you" },
        .{ .fail = "list-type=2", .name = "s3://bkt/d/*.parquet", .said = "LIST s3://bkt/d/: 403 AccessDenied: Not for you" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.fail});
        f.server.fail = case.fail;
        f.server.fails_left = 1000;
        defer f.server.fail = null;
        var diag: Diag = .{};
        var q: query.Query = undefined;
        try t.expectError(error.AccessDenied, q.init(t.allocator, sql, .{ .workers = 1 }, &f.transport, &diag));
        try t.expectEqualStrings(case.name, diag.input.?);
        try t.expectEqualStrings(case.said, try std.fmt.allocPrint(a, "{f}", .{diag.detail.s3_request}));
    }
    // The footers are here, and then a file is refused.
    var diag: Diag = .{};
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 1 }, &f.transport, &diag);
    defer q.deinit();
    f.server.fail = "GET /bkt/d/c.";
    f.server.fails_left = 1000;
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    try t.expectError(error.AccessDenied, q.run(t.allocator, sink.sink()));
    try t.expectEqualStrings("s3://bkt/d/c.parquet", diag.input.?);
    try t.expectEqualStrings(
        "GET s3://bkt/d/c.parquet: 403 AccessDenied: Not for you",
        try std.fmt.allocPrint(a, "{f}", .{diag.detail.s3_request}),
    );
    // One that an earlier query read is refused when it is asked whether it changed.
    var cache: MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    f.server.fail = null;
    _ = try read.describe(&f.transport, a, t.allocator, null, "s3://bkt/d/a.parquet");
    try t.expectEqual(1, cache.by_key.count());
    f.server.fail = "GET /bkt/d/a.";
    f.server.fails_left = 1000;
    var known: Diag = .{};
    var third: query.Query = undefined;
    const one = "SELECT sum(id) AS s FROM 's3://bkt/d/a.parquet'";
    try t.expectError(error.AccessDenied, third.init(t.allocator, one, .{ .workers = 1 }, &f.transport, &known));
    try t.expectEqualStrings(
        "GET s3://bkt/d/a.parquet: 403 AccessDenied: Not for you",
        try std.fmt.allocPrint(a, "{f}", .{known.detail.s3_request}),
    );
    // An error of another kind isn't explained by what was said before.
    var other: Diag = .{};
    Diag.keepInput(&other, "s3://bkt/d/c.parquet", null);
    read.explain(&f.transport, error.BadPage, &other);
    try t.expect(other.detail == .none);
}

test "engine read: once a row group can't be had, S3 isn't asked for any behind it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, plan(1), 2, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    try t.expect(try r.nextTile(0, .{}) != null);
    try t.expect(try r.segment(1, 1));
    f.server.fail_status = 403;
    f.server.fail_code = "AccessDenied";
    f.server.fail = "GET /bkt/obj";
    f.server.fails_left = 1000;
    // The first worker still has its row group, so the window has no room for the second.
    try t.expectEqual(null, try r.nextTile(0, .{ .stop = true }));
    try t.expectError(error.AccessDenied, r.nextTile(1, .{}));
    const asked = f.server.fails_left;
    try t.expectEqual(999, asked);
    // Whoever has gone on to a later one doesn't wait, and nobody fetches one ahead.
    try t.expect(try r.segment(0, 2));
    try t.expectError(error.AccessDenied, r.nextTile(0, .{}));
    r.pump();
    try t.expectEqual(asked, f.server.fails_left);
}

test "engine read: no more tiles are lent at once than leave room for the steps" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    const p = plan(8);
    const meta = try @import("footer_tools.zig").whole(arena.allocator(), "ci/fixtures/parquet/bloom_keys.parquet");
    const rg = &meta.row_groups.items[0];
    const g: @import("parquet.zig").RowGroup = try .init(arena.allocator(), meta, 0, rg, f.bytes.len, p);
    const one = g.size() + g.decoded(p);
    const Other = struct {
        reader: C.Reader,
        done: std.atomic.Value(bool) = .init(false),
        got: anyerror!?C.Next = null,

        fn run(o: *@This()) void {
            o.got = o.reader.nextTile(1, .{});
            o.done.store(true, .release);
        }
    };
    // Room for one with something to spare, and for all.
    for ([_]usize{ one * 2, one * 100 }, [_]bool{ true, false }) |free, waits| {
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = free }, src, p, 2, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        for (0..2) |w| try t.expect(try r.segment(w, w));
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

test "engine read: a footer takes one request, and a small object no other" {
    const Case = struct { tail: usize, open: usize, all: usize };
    for ([_]Case{
        // Larger than what is asked for at first, but not its footer. The last six row groups come along with that.
        .{ .tail = 64 << 10, .open = 1, .all = 1 + 2 },
        .{ .tail = 100, .open = 2, .all = 2 + 8 },
        .{ .tail = 1 << 20, .open = 1, .all = 1 },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        const a = arena.allocator();
        try f.start();
        defer f.deinit();
        f.transport.tail = case.tail;
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        try t.expectEqual(case.open, f.server.gets);
        var p = plan(8);
        p.window.jobs = 1;
        const file = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
        const near: Dump = try .all(a, null, file, p);
        const far: Dump = try .all(a, &f.transport, src, p);
        try t.expectEqualStrings(near.text.items, far.text.items);
        try t.expectEqual(case.all, f.server.gets);
    }
}

/// Runs one of a query's attempts by itself and without pumps, over `bytes` of window. Returns the most memory it held.
fn runOne(a: std.mem.Allocator, q: *const query.Query, n: usize, bytes: usize, out: *std.Io.Writer) !usize {
    var one = q.plan.attempts[n];
    one.edges = &.{};
    const steps = try a.dupe(C.Step, one.steps);
    for (steps) |*step| if (step.op == .read) {
        step.op.read.window = .{ .jobs = 0, .segments = 1, .bytes = bytes };
    };
    one.steps = steps;
    const spec: C.Plan = .{ .bound = q.plan.bound, .attempts = &.{one} };
    var run: C.Run = .{ .plan = &spec };
    var sink: query.jsonl.Sink = .init(q.schema(), out, null);
    const start = @import("../work.zig").start;
    try drive.run(
        .{ .allocator = t.allocator, .open = read.open, .transport = q.transport, .start = start },
        &run,
        sink.sink(),
    );
    return run.peak;
}

test "engine read: an attempt with fixed sizes needs the same memory every time" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const a = arena.allocator();
    var q: query.Query = undefined;
    const sql = "SELECT count(*) AS n, sum(id) AS s FROM '" ++ url ++ "' WHERE id % 3 = 1";
    try q.init(t.allocator, sql, .{ .memory = 64 << 20 }, &f.transport, null);
    defer q.deinit();
    var seen: usize = 0;
    // Row groups whole, and page by page.
    for (q.plan.attempts, 0..) |one, n| if (one.budget.fixed) for ([_]usize{ 1 << 20, 100 }) |bytes| {
        var first: ?usize = null;
        for (0..20) |_| {
            var out: std.Io.Writer.Discarding = .init(&.{});
            const peak = try runOne(a, &q, n, bytes, &out.writer);
            if (first) |x| try t.expectEqual(x, peak);
            first = peak;
            seen += 1;
        }
    };
    try t.expect(seen > 0);
}

test "engine read: without pumps nothing is fetched before a worker comes to it" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var p = plan(1);
    p.window = .{ .jobs = 0, .segments = 1, .bytes = 1 << 20 };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = C.Lease.least_bytes, .rows = C.Lease.least_rows };
    const r = try read.open(&f.transport, lease, source, p, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    const before = f.server.gets;
    for (0..8) |n| {
        try t.expect(try r.segment(0, n));
        const tile = (try r.nextTile(0, .{})).?.offer.tile;
        try t.expectEqual(500, tile.len);
        // One request for this row group, and none for the next while its tile is lent.
        try t.expectEqual(n + 1, f.server.gets - before);
        try t.expectEqual(null, try r.nextTile(0, .{}));
        try t.expectEqual(n + 1, f.server.gets - before);
    }
    try t.expect(!try r.segment(0, 8));
}

test "engine read: a reader says how many pumps can have a request to send" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const all = std.math.maxInt(usize);
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };
    // How much of the file's end comes with its footer, the part, the row groups that are left, and the pumps.
    for ([_]struct { usize, usize, []const C.Cut, usize, usize }{
        .{ 8, 0, &.{}, 8, 8 },
        .{ 8, 1 << 10, &.{}, 8, 16 }, // each has between 2 and 3 KiB
        .{ 8, 0, &.{within(7986, null)}, 7, 7 },
        .{ 8, 0, &.{within(9000, null)}, 0, 0 },
        .{ 1 << 20, 0, &.{}, 8, 0 }, // all of it
    }) |case| {
        const tail, const part, const cuts, const groups, const pumps = case;
        errdefer std.debug.print("{d} bytes of the end, parts of {d}\n", .{ tail, part });
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        f.transport.tail = tail;
        const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
        var p = plan(8);
        p.window.part = part;
        const r = try read.open(&f.transport, lease, src, p, 1, cuts, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(pumps, r.pumps);
        // Without them every row comes, and nothing is asked for that they wouldn't have asked for.
        const before = f.server.gets;
        var rows: usize = 0;
        for (0..8) |n| {
            try t.expect(try r.segment(0, n));
            while (try r.nextTile(0, .{})) |x| rows += x.offer.tile.len;
        }
        try t.expectEqual(500 * groups, rows);
        try t.expectEqual(pumps, f.server.gets - before);
    }
    // One that comes page by page can have work for all.
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var p = plan(8);
    p.window.bytes = 1 << 10;
    const r = try read.open(&f.transport, lease, source, p, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(all, r.pumps);
}

/// One row group of 16,384 rows. Its pages of texts end after 2,000 and 5,000 rows, and p * r is too large for an INT32
/// in the row after that.
const overflow = "ci/fixtures/parquet/limit_before_overflow.parquet";

test "engine read: a limit is met before a row that fails, wherever a tile ends" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.serve(overflow);
    defer f.deinit();
    const a = arena.allocator();
    var fixed: usize = 0;
    for ([_][]const u8{ url, overflow }) |name| for ([_]usize{ 5000, 5001 }) |limit| {
        const sql = try std.fmt.allocPrint(a, "SELECT txt, p * r AS m FROM '{s}' LIMIT {d}", .{ name, limit });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .memory = 64 << 20 }, &f.transport, null);
        defer q.deinit();
        // The usual attempts have tiles of 16K rows, those with fixed sizes of 1K. The row group comes whole, and page
        // by page.
        for (q.plan.attempts, 0..) |one, n| for ([_]usize{ 1 << 20, 1 }) |bytes| {
            errdefer std.debug.print("{s} limit {d} attempt {d} window {d}\n", .{ name, limit, n, bytes });
            var out: std.Io.Writer.Allocating = .init(a);
            const ran = runOne(a, &q, n, bytes, &out.writer);
            fixed += @intFromBool(one.budget.fixed);
            if (limit == 5001) {
                try t.expectError(error.IntegerOverflowMul, ran);
                continue;
            }
            _ = try ran;
            try t.expectEqual(5000, std.mem.countScalar(u8, out.written(), '\n'));
        };
    };
    try t.expect(fixed > 0);
}

test "engine read: S3 comes back after each tile without a wanted row, and stops when it is told to" {
    const Rejects = @import("filter_tests.zig").Rejects;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    var p = Rejects.plan;
    p.window = plan(1).window;
    var rejects: Rejects = .{};
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20, .rows = 64 };
    const r = try read.open(&f.transport, lease, src, p, 1, &.{}, rejects.evaluator(), .{});
    defer r.deinit();
    defer r.close();
    try rejects.check(r, 8);
}

test "engine read: S3 counts the rows that it goes on by, and those that the filter keeps" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, url);
    const evaluator = @import("local_tests.zig").AllButFirst.evaluator;
    for ([_]enum { decoded, filtered, raw }{ .decoded, .filtered, .raw }) |how| for ([_]usize{ 1, 128 << 10 }) |bytes| {
        errdefer std.debug.print("{t}, window of {d}\n", .{ how, bytes });
        var p = plan(1);
        p.window.bytes = bytes;
        if (how == .raw) p.mode = .raw;
        if (how == .filtered) p.filter = .{ .program = .of(0), .reads = &.{.of(0)}, .only = &.{}, .implied = false };
        var seen: [2]C.Seen = @splat(.{});
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20, .rows = 64 };
        const r = try read.open(&f.transport, lease, src, p, 2, &.{}, evaluator, .{ .seen = &seen });
        defer r.deinit();
        defer r.close();
        var rows: usize = 0;
        var kept: usize = 0;
        var n: usize = 0;
        while (try r.segment(1, n)) : (n += 1) while (try r.nextTile(1, .{})) |next| switch (next.offer) {
            .tile => |tile| {
                rows += tile.len;
                if (how == .filtered) kept += tile.len - 1;
            },
            .frame => |frame| {
                rows += @intCast(frame.rows);
                kept += @intCast(frame.rows);
            },
        };
        try t.expectEqual(4000, rows);
        // A copy is one however small the window is.
        try t.expectEqual(how != .decoded, kept > 0);
        try t.expectEqual([2]C.Seen{ .{}, .{ .scanned = rows, .matched = kept } }, seen);
    };
}

test "engine read: a summary counts the row groups on S3 that a footer or a dictionary decides" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/skew_filter.parquet");
    defer f.deinit();
    try @import("filter_tests.zig").expectRowGroupsCounted(arena.allocator(), url, &f.transport);
}

test "engine read: a dictionary that rules a row group out costs S3 no request more" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/skew_filter.parquet");
    defer f.deinit();
    const a = arena.allocator();
    const counts = @import("counts.zig");
    // Every row group has the first value, and one has the second.
    for ([_]usize{ 0, 1 }) |window| {
        var gets: [2]usize = undefined;
        for ([_][]const u8{ "3", "553607021793" }, &gets, [_]usize{ 0, 23 }) |value, *n, spared| {
            const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' WHERE k = {s}", .{ url, value });
            errdefer std.debug.print("{s} window {d}\n", .{ sql, window });
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 2, .all_workers = true, .memory = 64 << 20 }, &f.transport, null);
            defer q.deinit();
            const before = f.server.gets;
            _ = counts.take(.ruled_out_by_dictionary);
            var out: std.Io.Writer.Allocating = .init(a);
            _ = try runOne(a, &q, 0, if (window == 0) 1 << 20 else 1, &out.writer);
            n.* = f.server.gets - before;
            try t.expectEqual(spared, counts.take(.ruled_out_by_dictionary));
        }
        // Whole row groups cost the same, and page by page the rest of the spared ones is never asked for.
        if (window == 0) try t.expectEqual(gets[0], gets[1]) else try t.expect(gets[1] < gets[0]);
    }
}

test "engine read: S3 says where a page is damaged, also if its pages come one at a time" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const a = arena.allocator();
    const meta = try @import("../../core/parquet/metadata.zig").open(a, f.bytes);
    const chunk = meta.row_groups.items[3].columns.items[0].meta_data.?;
    const page = f.bytes[@intCast(chunk.data_page_offset)..];
    var header: @import("../../core/thrift.zig").Reader = .init(page);
    const size = (try @import("../../core/schema.zig").PageHeader.read(&header)).compressed_page_size;
    @memset(page[header.pos..][0..@intCast(size)], 0xff);
    try f.server.serveBytes("obj", f.bytes);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    for ([_]usize{ 128 << 10, 1000 }) |bytes| {
        var p = plan(1);
        p.window.bytes = bytes;
        var failed: [2]?C.Place = .{ null, null };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 2, &.{}, none, .{ .failed = &failed });
        defer r.deinit();
        defer r.close();
        for (0..3) |n| {
            try t.expect(try r.segment(1, n));
            while (try r.nextTile(1, .{})) |_| {}
        }
        try t.expect(failed[1] == null);
        try t.expect(try r.segment(1, 3));
        if (r.nextTile(1, .{})) |_| return error.TestUnexpectedResult else |_| {}
        try t.expect(failed[0] == null);
        const at = failed[1].?;
        try t.expectEqual(0, at.file);
        try t.expectEqual(3, at.row_group);
        try t.expectEqual(C.ColumnId.of(0), at.column);
        try t.expectEqual(@as(u32, @intFromBool(chunk.dictionary_page_offset != null)), at.page);
    }
}

test "engine read: to find the first keys that appear S3 is asked for the first rows alone" {
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const keys = "{\"id\":0}\n{\"id\":16}\n{\"id\":32}\n";
    const groups_ = "{\"id\":0,\"n\":1}\n{\"id\":16,\"n\":1}\n{\"id\":32,\"n\":1}\n";
    for ([_]struct { []const u8, []const u8, usize }{
        // Where the groups are nothing but keys, that is all.
        .{ "SELECT DISTINCT id FROM '" ++ url ++ "' LIMIT 3", keys, 1 },
        .{ "SELECT id FROM '" ++ url ++ "' GROUP BY id LIMIT 3", keys, 1 },
        // All eight row groups may have more rows of these.
        .{ "SELECT id, count(*) AS n FROM '" ++ url ++ "' GROUP BY id LIMIT 3", groups_, 1 + 8 },
    }) |case| {
        const sql, const want, const gets = case;
        errdefer std.debug.print("{s}\n", .{sql});
        for ([_]bool{ false, true }) |ahead| {
            var q: query.Query = undefined;
            const workers: usize = if (ahead) 3 else 1;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, &f.transport, null);
            defer q.deinit();
            const before = f.server.gets;
            var out: std.Io.Writer.Allocating = .init(a);
            if (ahead) {
                var lines: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
                _ = try q.run(t.allocator, lines.sink());
            } else _ = try runOne(a, &q, 0, 1 << 20, &out.writer);
            try t.expectEqualStrings(want, out.written());
            // The next row group may be on its way before a worker has seen that the first is enough. A column comes in
            // more than one part if several requests may be under way.
            const cost = f.server.gets - before;
            if (ahead) try t.expect(cost <= 3 * gets) else try t.expectEqual(gets, cost);
        }
    }
}

test "engine read: a list leaves S3 only in its whole row group, also one larger than the window" {
    const parquet = @import("../output/parquet.zig");
    const File = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const w: *@This() = @ptrCast(@alignCast(ctx));
            try w.bytes.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const w: *@This() = @ptrCast(@alignCast(ctx));
            w.bytes.clearRetainingCapacity();
        }
        /// Every attempt with this window, and the first with so much memory.
        fn run(w: *@This(), a: std.mem.Allocator, q: *const query.Query, window: ?C.Window, peak: ?usize) !usize {
            const attempts = try a.dupe(C.Attempt, q.plan.attempts);
            for (attempts, 0..) |*one, n| {
                const steps = try a.dupe(C.Step, one.steps);
                for (steps) |*step| if (step.op == .read) {
                    step.op.read.window = window orelse step.op.read.window;
                };
                one.steps = steps;
                if (n == 0) one.budget.peak = peak orelse one.budget.peak;
            }
            const spec: C.Plan = .{ .bound = q.plan.bound, .attempts = attempts };
            var state: C.Run = .{ .plan = &spec };
            var sink = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = w, .write = write, .reset = reset });
            defer sink.deinit();
            const start = @import("../work.zig").start;
            try drive.run(.{ .allocator = t.allocator, .open = read.open, .transport = q.transport, .start = start }, &state, sink.sink());
            try t.expectEqual(2, sink.raw_rgs_copied);
            return state.attempt;
        }
    };
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/format_repeated_group.parquet"); // a row group of 205 bytes
    defer f.deinit();
    try f.server.serveBytes("obj2", f.bytes);
    const both = "s3://bkt/obj*";
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, both);
    const columns = try a.alloc(C.ReadSlot, src.schema.len);
    for (columns, 0..) |*slot, i| slot.* = .of(i);
    for ([_]usize{ 1, 100, 300, 1 << 20 }) |bytes| for ([_]usize{ 1, 4 }) |segments| {
        var p: C.ReadPlan = .{
            .source = .of(0),
            .columns = columns,
            .mode = .raw,
            .window = .{ .bytes = bytes, .segments = segments, .jobs = 2 },
        };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 64 << 20 }, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        for (0..2) |n| {
            try t.expect(try r.segment(0, n));
            const frame = (try r.nextTile(0, .{})).?.offer.frame;
            try t.expectEqual(6, frame.rows);
            try t.expect(std.mem.indexOf(u8, f.bytes, frame.bytes) != null);
            try t.expect(try r.nextTile(0, .{}) == null);
        }
        // No other read may touch such a column.
        p.mode = .decoded;
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
        try t.expect(if (read.open(&f.transport, lease, src, p, 1, &.{}, none, .{})) |_| false else |err| err == error.UnsupportedColumn);
        // Too little memory at any point says so.
        p.mode = .raw;
        var after: usize = 0;
        while (true) : (after += 1) {
            var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
            const failed: ?anyerror = if (oneFrame(&f.transport, short.allocator(), src, p)) |_| null else |err| err;
            if (!short.has_induced_failure) {
                try t.expect(failed == null);
                break;
            }
            try t.expect(failed.? == error.OutOfMemory);
        }
    };

    // The same from the plan of a query, whose first attempt is short of memory.
    var q: query.Query = undefined;
    try q.init(t.allocator, "SELECT * FROM '" ++ both ++ "'", .{ .copies = true, .memory = 64 << 20 }, &f.transport, null);
    defer q.deinit();
    var want: File = .{};
    defer want.bytes.deinit(t.allocator);
    try t.expectEqual(0, try want.run(a, &q, null, null));
    var got: File = .{};
    defer got.bytes.deinit(t.allocator);
    try t.expect(try got.run(a, &q, .{ .segments = 1, .bytes = 100 }, 4 << 10) > 0);
    try t.expectEqualSlices(u8, want.bytes.items, got.bytes.items);

    // A flat row group leaves whole too, however small the window. One that a cut goes through comes in tiles.
    var flat: Fixture = undefined;
    try flat.start();
    defer flat.deinit();
    const other = try read.describe(&flat.transport, a, t.allocator, &flat.endings, url);
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .mode = .raw, .window = .{ .bytes = 100 } };
    const some: C.KeySet = .{ .range = .{ .int = .{ .lower = 16 } } };
    for ([_][]const C.Cut{ &.{}, &.{.{ .column = .{ .id = .of(0), .set = some, .keep_null = false } }} }, 0..) |cuts, cut| {
        const r = try read.open(&flat.transport, .{ .allocator = t.allocator, .bytes = 64 << 20 }, other, p, 1, cuts, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0));
        const offer = (try r.nextTile(0, .{})).?.offer;
        try t.expect(if (cut == 0) offer == .frame else offer == .tile);
    }
}

test "engine read: a copy from S3 is the same file with little memory, with its Bloom filters" {
    const same = @import("copies_tests.zig").sameWithFixedSizes;
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try t.expectEqual(16, try same(&f.transport, url, f.bytes));
    // INT96 is only ever copied. INT64 has no room for the nanoseconds up to year 9999, which this has.
    var times: Fixture = undefined;
    try times.serve("ci/fixtures/parquet/int96_from_spark.parquet");
    defer times.deinit();
    try t.expectEqual(0, try same(&times.transport, url, times.bytes));
}

test "engine read: a row group from S3 that is too large to copy is refused, whatever the workers do" {
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/mixed_text_join.parquet");
    defer f.deinit();
    try @import("copies_tests.zig").copiedOrRefused(&f.transport, url, f.bytes, 751_162);
}

test "engine read: a raw copy from S3 has the same chunks, indexes and filters as one from a local file" {
    const frames = @import("../../core/parquet/frame.zig");
    const files = "ci/fixtures/parquet/";
    for ([_][]const u8{ files ++ "bloom_keys.parquet", files ++ "filtered_records_indexed.parquet" }) |path| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var f: Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
        const there = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const all = try a.alloc(C.ReadSlot, there.schema.len);
        for (all, 0..) |*slot, i| slot.* = .of(i);
        for ([_][]const C.ReadSlot{ all, &.{ .of(2), .of(0) } }) |columns| {
            const p: C.ReadPlan = .{
                .source = .of(0),
                .columns = columns,
                .mode = .raw,
                .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 2 },
            };
            const far = try read.open(&f.transport, lease, there, p, 1, &.{}, none, .{});
            defer far.deinit();
            defer far.close();
            const near = try read.open(null, lease, .{ .name = path, .schema = &.{} }, p, 1, &.{}, none, .{});
            defer near.deinit();
            defer near.close();
            var n: usize = 0;
            while (try near.segment(0, n)) : (n += 1) {
                try t.expect(try far.segment(0, n));
                const x = (try far.nextTile(0, .{})).?.offer.frame;
                const y = (try near.nextTile(0, .{})).?.offer.frame;
                try t.expectEqualSlices(u8, y.bytes, x.bytes);
                const got: *const frames.RawRowGroup = @ptrCast(@alignCast(x.metadata.?));
                const want: *const frames.RawRowGroup = @ptrCast(@alignCast(y.metadata.?));
                try t.expectEqual(null, got.fd);
                try t.expectEqual(want.byte_origin, got.byte_origin);
                try t.expectEqual(columns.len, got.chunks.len);
                try t.expectEqualDeep(want.chunks, got.chunks);
                try t.expect(try far.nextTile(0, .{}) == null);
                try t.expect(try near.nextTile(0, .{}) == null);
            }
            try t.expect(n > 0);
        }
    }
}

fn oneFrame(ctx: ?*anyopaque, a: std.mem.Allocator, src: C.Source, p: C.ReadPlan) !void {
    const r = try read.open(ctx, .{ .allocator = a, .bytes = 64 << 20 }, src, p, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    try t.expect((try r.nextTile(0, .{})).?.offer == .frame);
}

test "engine read: S3 may write its ETag in any way or send none, and is never asked for a version" {
    for ([_]struct { tag: @FieldType(FakeS3, "get_etag"), modified: ?[]const u8 = null }{
        .{ .tag = .always },
        .{ .tag = .weak },
        .{ .tag = .bare },
        .{ .tag = .omit, .modified = "Tue, 22 Dec 2026 10:00:00 GMT" },
        .{ .tag = .omit },
    }) |case| {
        errdefer std.debug.print("{t} {s}\n", .{ case.tag, case.modified orelse "" });
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        var cache: MetaCache = .init(t.allocator, 1 << 20);
        defer cache.deinit();
        f.transport.known = &cache;
        f.server.get_etag = case.tag;
        f.server.modified = case.modified;
        f.server.reject_if_match = 501;
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        // Any other tag than a strong one may be shared by files that differ.
        try t.expect(src.replayable and src.canReplayPinned() == (case.tag == .always));
        try t.expectEqual(@intFromBool(case.tag == .always), cache.by_key.count());
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };
        const r = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(500, (try r.nextTile(0, .{})).?.offer.tile.len);
        try t.expect(try r.nextTile(0, .{}) == null);
        // Another length is another version whatever the store says of it. So is another date.
        f.server.lock();
        if (case.modified != null) f.server.modified = "Tue, 22 Dec 2026 10:00:01 GMT";
        f.server.unlock();
        if (case.modified == null) try f.server.serveBytes("obj", f.bytes[1..]);
        try t.expect(try r.segment(0, 1));
        try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
        // It is so short now that nothing is left where the range begins.
        try f.server.serveBytes("obj", f.bytes[0..2]);
        const late = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
        defer late.deinit();
        defer late.close();
        try t.expect(try late.segment(0, 0));
        try t.expectError(error.SourceChanged, late.nextTile(0, .{}));
    }
}

test "engine read: local files and those of S3 are read as one list, in its order" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const file = "ci/fixtures/parquet/bloom_keys.parquet";
    const near = try Dump.all(a, null, try read.describe(null, a, t.allocator, null, file), plan(8));
    const twice = try std.mem.concat(a, u8, &.{ near.text.items, near.text.items });
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = f.bytes });
    const own = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    for ([_]usize{ 8, 1 << 20 }) |tail| for ([_][2][]const u8{ .{ own, url }, .{ url, own } }) |inputs| {
        f.transport.tail = tail;
        const src = try read.describeMany(&f.transport, a, t.allocator, &f.endings, &inputs, .{}, null);
        try t.expect(src.remote and src.canReplayPinned());
        for (inputs, src.paths) |input, path| try t.expectEqualStrings(input, path);
        try t.expectEqualStrings(twice, (try Dump.all(a, &f.transport, src, plan(8))).text.items);
    };
    var missing: Diag = .{};
    const gone: []const []const u8 = &.{ url, "ci/fixtures/parquet/not_there.parquet" };
    try t.expectError(
        error.OpenFailed,
        read.describeMany(&f.transport, a, t.allocator, &f.endings, gone, .{}, &missing),
    );
    try t.expectEqualStrings(gone[1], missing.input.?);
    const csv: []const []const u8 = &.{ url, "x.csv" };
    try t.expectError(
        error.CsvRemoteInput,
        read.describeMany(&f.transport, a, t.allocator, &f.endings, csv, .{}, null),
    );
    // The local one is replaced after it was described.
    f.transport.tail = 8;
    const src = try read.describeMany(&f.transport, a, t.allocator, &f.endings, &.{ url, own }, .{}, null);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = f.bytes[1..] });
    try t.expectError(error.SourceChanged, Dump.all(a, &f.transport, src, plan(8)));
}

test "engine read: footers that S3 wouldn't send all at once are asked for again, fewer at a time" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    for ([_][]const u8{ "d/a.parquet", "d/b.parquet", "d/c.parquet", "d/d.parquet" }) |key|
        try f.server.serveBytes(key, f.bytes);
    // One file is refused until its request gives up.
    f.server.fail = "GET /bkt/d/b.";
    f.server.fails_left = @import("../../io/retry.zig").max_attempts;
    const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, "s3://bkt/d/*.parquet");
    try t.expectEqual(4, src.paths.len);
    try t.expectEqual(0, f.server.fails_left);
}

test "engine read: an S3 file is another one if its ETag comes, goes, or turns weak or bare" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    f.server.modified = "Tue, 22 Dec 2026 10:00:00 GMT";
    const Kind = @FieldType(FakeS3, "get_etag");
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };
    for ([_][2]Kind{ .{ .always, .weak }, .{ .weak, .always }, .{ .always, .omit }, .{ .omit, .always }, .{ .always, .bare } }) |kinds| {
        errdefer std.debug.print("{t} then {t}\n", .{ kinds[0], kinds[1] });
        f.server.get_etag = kinds[0];
        const src = try read.describe(&f.transport, a, t.allocator, null, url);
        const r = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        f.server.get_etag = kinds[1];
        try t.expect(try r.segment(0, 0));
        try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
    }
}

test "engine read: a footer that was read is known only by a strong ETag" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var cache: MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    f.transport.tail = 8;
    const other = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/count_certificate_plain.parquet");
    // The store answers each time that nothing changed, if it is asked. It may not say what that means.
    for ([_][2][]const u8{
        .{ "*", "*" },
        .{ "a", "a" },
        .{ "W/\"a\"", "W/\"a\"" },
        .{ "\"a\", \"b\"", "\"a\", \"b\"" },
        .{ "\"a\"", "W/\"a\"" },
        .{ "\"a\"", "a" },
        .{ "\"b\"", "\"b\"" },
    }) |tags| {
        f.server.silent_304 = tags[0][0] == '"' and tags[0][1] == 'b';
        errdefer std.debug.print("{s} then {s}\n", .{ tags[0], tags[1] });
        for ([_][]const u8{ f.bytes, other }, tags) |bytes, tag| {
            try f.server.serveBytes("obj", bytes);
            f.server.tag = tag;
            const src = try read.describe(&f.transport, a, t.allocator, null, url);
            const facts = (try read.learn(&f.transport, a, t.allocator, src, &.{.of(0)}, null)).facts.?;
            const meta = try @import("../../core/parquet/metadata.zig").open(a, bytes);
            try t.expectEqual(@as(usize, @intCast(meta.num_rows)), facts.rows.?);
        }
    }
}

test "engine read: remote stays deadlock-free with a slow head under can_run_ahead and reports segment 0 errors" {
    const stage = @import("../stage.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();

    // Serve 4 copies of bloom_keys.parquet (4 * 8 = 32 row groups > 2 * 4 workers).
    for ([_][]const u8{ "d/a.parquet", "d/b.parquet", "d/c.parquet", "d/d.parquet" }) |key|
        try f.server.serveBytes(key, f.bytes);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, "s3://bkt/d/*.parquet");
    const meta = try @import("../../core/parquet/metadata.zig").open(a, f.bytes);
    const total_rows: usize = 4 * @as(usize, @intCast(meta.num_rows));

    const SlowWrap = struct {
        const Self = @This();
        const io = @import("../../core/blocking.zig").io;
        inner: C.Reader,
        alloc: std.mem.Allocator,
        lock: std.Io.Mutex = .init,
        moved: std.Io.Condition = .init,
        closed: usize = 0,
        worker_seg: []?usize,
        slow_target: usize,
        fail_seg0: bool,
        finished_early: *std.atomic.Value(usize),

        fn segment(ctx: *anyopaque, w: usize, n: usize) anyerror!bool {
            const self: *Self = @ptrCast(@alignCast(ctx));
            const ok = try self.inner.segment(w, n);
            self.worker_seg[w] = if (ok) n else null;
            return ok;
        }
        fn nextTile(ctx: *anyopaque, w: usize, fb: C.Feedback) anyerror!?C.Next {
            const self: *Self = @ptrCast(@alignCast(ctx));
            if (self.worker_seg[w] == 0 and !fb.stop) {
                if (self.slow_target > 0) {
                    self.lock.lockUncancelable(io);
                    while (self.closed < self.slow_target) {
                        self.moved.waitUncancelable(io, &self.lock);
                    }
                    const done = self.closed;
                    self.lock.unlock(io);
                    _ = self.finished_early.fetchMax(done, .monotonic);
                }
                if (self.fail_seg0) return error.DamagedPage;
            }
            const res = try self.inner.nextTile(w, fb);
            if (res == null) {
                if (self.worker_seg[w] != null) {
                    self.worker_seg[w] = null;
                    self.lock.lockUncancelable(io);
                    self.closed += 1;
                    self.moved.broadcast(io);
                    self.lock.unlock(io);
                }
            }
            return res;
        }
        fn pump(ctx: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            self.inner.pump();
        }
        fn close(ctx: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            self.inner.close();
        }
        fn deinit(ctx: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            self.inner.deinit();
            self.alloc.free(self.worker_seg);
            self.alloc.destroy(self);
        }
        const vtable: C.Reader.VTable = .{ .segment = segment, .nextTile = nextTile, .pump = pump, .close = close, .deinit = deinit };
    };

    const CountKeeper = struct {
        const Self = @This();
        const Reply = stage.Reply(@This());
        pub const can_run_ahead = true;
        alloc: std.mem.Allocator,
        workers: []Worker,
        out_count: *std.atomic.Value(usize),
        pub const Worker = struct {
            parent: *Self,
            n: usize = 0,
            pub fn tile(w: *Worker, input: C.Tile) !Reply {
                w.n += input.len;
                return .{};
            }
            pub fn drain(w: *Worker) !C.Drained {
                _ = w.parent.out_count.fetchAdd(w.n, .monotonic);
                return .done;
            }
        };
        pub fn seal(_: *Self) !C.Outcome {
            return .streamed;
        }
        pub fn deinit(s: *Self) void {
            s.alloc.free(s.workers);
            s.alloc.destroy(s);
        }
    };

    const Cfg = struct {
        transport: *read.Transport,
        slow_target: usize,
        fail_seg0: bool,
        finished_early: *std.atomic.Value(usize),
        out_count: *std.atomic.Value(usize),
    };
    const Hooks = struct {
        fn open(ctx: ?*anyopaque, lease: C.Lease, s: C.Source, p: C.ReadPlan, workers: usize, cuts: []const C.Cut, ev: C.Evaluator, lent: C.Lent) anyerror!C.Reader {
            const cfg: *Cfg = @ptrCast(@alignCast(ctx.?));
            const inner = try read.open(cfg.transport, lease, s, p, workers, cuts, ev, lent);
            const w = try lease.allocator.create(SlowWrap);
            const ws = try lease.allocator.alloc(?usize, workers);
            @memset(ws, null);
            w.* = .{
                .inner = inner,
                .alloc = lease.allocator,
                .worker_seg = ws,
                .slow_target = cfg.slow_target,
                .fail_seg0 = cfg.fail_seg0,
                .finished_early = cfg.finished_early,
            };
            return .{ .ctx = w, .vtable = &SlowWrap.vtable, .promising = inner.promising };
        }
        fn start(s: C.Step, _: []const C.Product, lease: C.Lease, workers: usize, _: C.Evaluator) anyerror!C.RunningStep {
            _ = s;
            const k = try lease.allocator.create(CountKeeper);
            const ws = try lease.allocator.alloc(CountKeeper.Worker, workers);
            k.* = .{ .alloc = lease.allocator, .workers = ws, .out_count = current_out.? };
            for (ws) |*w| w.* = .{ .parent = k };
            return stage.running(CountKeeper, k);
        }
        var current_out: ?*std.atomic.Value(usize) = null;
    };

    const cases = [_]struct { segs: usize, bytes: usize, target: usize, fail0: bool }{
        .{ .segs = 4, .bytes = 1 << 20, .target = 12, .fail0 = false },
        .{ .segs = 1, .bytes = 1 << 20, .target = 0, .fail0 = false },
        .{ .segs = 4, .bytes = 100, .target = 0, .fail0 = false }, // piece larger than window
        .{ .segs = 4, .bytes = 1 << 20, .target = 12, .fail0 = true }, // segment 0 error after later ones finish
    };
    const bnd: C.Bound = .{ .sources = &.{src}, .relations = &.{}, .evaluator = none, .root = .of(0) };
    const sink_noop = struct {
        fn write(_: *anyopaque, _: C.Offer) anyerror!void {}
        fn commit(_: *anyopaque) anyerror!void {}
        fn abort(_: *anyopaque) void {}
    };
    for (cases) |tc| {
        var finished_early: std.atomic.Value(usize) = .init(0);
        var out_count: std.atomic.Value(usize) = .init(0);
        var cfg: Cfg = .{
            .transport = &f.transport,
            .slow_target = tc.target,
            .fail_seg0 = tc.fail0,
            .finished_early = &finished_early,
            .out_count = &out_count,
        };
        Hooks.current_out = &out_count;
        const rp: C.ReadPlan = .{
            .source = .of(0),
            .columns = &.{.of(0)},
            .window = .{ .segments = tc.segs, .bytes = tc.bytes, .jobs = 2 },
        };
        const st = [_]C.Step{
            .{ .relation = .of(0), .inputs = &.{}, .schema = src.schema[0..1], .op = .{ .read = rp } },
            .{ .relation = .of(0), .inputs = &.{}, .schema = src.schema[0..1], .op = .{ .limit = .{} } },
        };
        const ph = [_]C.Phase{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) }};
        const att = [_]C.Attempt{.{
            .steps = &st,
            .phases = &ph,
            .workers = 4,
            .budget = .{ .peak = 16 << 20 },
            .edges = &.{},
        }};
        const p_plan: C.Plan = .{ .bound = &bnd, .attempts = &att };
        var run_state: C.Run = .{ .plan = &p_plan };
        const sink: C.Sink = .{ .ctx = @constCast(&cfg), .mode = .staged, .write = sink_noop.write, .commit = sink_noop.commit, .abort = sink_noop.abort };
        const host: drive.Host = .{
            .allocator = t.allocator,
            .transport = &cfg,
            .open = Hooks.open,
            .start = Hooks.start,
        };
        if (tc.fail0) {
            try t.expectError(error.DamagedPage, drive.run(host, &run_state, sink));
        } else {
            try drive.run(host, &run_state, sink);
            try t.expectEqual(total_rows, out_count.load(.monotonic));
            if (tc.target > 0) try t.expect(finished_early.load(.monotonic) >= tc.target);
        }
    }
}

test "engine read: touching ranges across row groups share one GET" {
    const remote = @import("remote.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start(); // 8 row groups x 4 columns (~6.8 KiB each, ~54.5 KiB total)
    defer f.deinit();
    const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1), .of(2), .of(3) };
    const two_ends = [_]C.ReadSlot{ .of(0), .of(3) };

    // All columns, whole file after the footer in one joined GET, and sliced across 16 KiB parts.
    const want_all = try Dump.all(a, null, near, .{ .source = .of(0), .columns = &all_cols });
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const shapes = [_]struct { part: usize, gets: u32 }{
        .{ .part = 1 << 20, .gets = 1 },
        .{ .part = 16 << 10, .gets = 4 },
    };
    for (shapes) |c| {
        const before = .{ f.server.gets, f.server.get_bytes };
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = &all_cols,
            .window = .{ .bytes = 1 << 20, .segments = 8, .jobs = 2, .part = c.part },
        };
        const got = try Dump.all(a, &f.transport, src, p);
        try t.expectEqualStrings(want_all.text.items, got.text.items);
        try t.expectEqual(c.gets, f.server.gets - before[0]);
        try t.expect(f.server.get_bytes - before[1] < f.bytes.len);
    }

    // Two ends with gap bridging off: RG[g].col3 joins RG[g+1].col0, so 8 groups take 9 data GETs instead of 16.
    const want_ends = try Dump.all(a, null, near, .{ .source = .of(0), .columns = &two_ends });
    remote.gap_here = 0;
    defer remote.gap_here = null;
    {
        const before = f.server.gets;
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = &two_ends,
            .window = .{ .bytes = 1 << 20, .segments = 8, .jobs = 2, .part = 1 << 20 },
        };
        const got = try Dump.all(a, &f.transport, src, p);
        try t.expectEqualStrings(want_ends.text.items, got.text.items);
        try t.expectEqual(@as(u32, 9), f.server.gets - before);
    }

    // A joined GET that reaches into bytes kept with the footer fetches only the missing prefix.
    remote.gap_here = null;
    f.transport.tail = 32 << 10;
    const before_tail = .{ f.server.gets, f.server.get_bytes };
    const src_tail = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const p_tail: C.ReadPlan = .{
        .source = .of(0),
        .columns = &all_cols,
        .window = .{ .bytes = 1 << 20, .segments = 8, .jobs = 2, .part = 1 << 20 },
    };
    const got_tail = try Dump.all(a, &f.transport, src_tail, p_tail);
    try t.expectEqualStrings(want_all.text.items, got_tail.text.items);
    try t.expectEqual(@as(u32, 2), f.server.gets - before_tail[0]); // 1 tail GET + 1 prefix GET
    try t.expect(f.server.get_bytes - before_tail[1] <= f.bytes.len);
}

test "engine read: small columns near each other share one GET page by page, if there is memory for what lies between" {
    const remote = @import("remote.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start(); // 8 row groups, the columns of each about 2,060, 2,620, 130 and 2,030 bytes
    defer f.deinit();
    const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    var p: C.ReadPlan = .{ .source = .of(0), .columns = &.{} };
    p.window = .{ .bytes = 2 << 10, .segments = 8, .jobs = 2, .part = 1 << 20 };
    defer remote.gap_here = null;
    const Case = struct { columns: []const C.ReadSlot, gap: ?u64 = null, part: usize = 1 << 20, gets: u32 };
    for ([_]Case{
        .{ .columns = &.{ .of(0), .of(1), .of(3) }, .gets = 1 },
        .{ .columns = &.{ .of(0), .of(1), .of(3) }, .gap = 0, .gets = 2 },
        .{ .columns = &.{ .of(0), .of(1), .of(3) }, .part = 4 << 10, .gets = 3 },
        // More would lie between the first two than is wanted of them.
        .{ .columns = &.{ .of(0), .of(2), .of(3) }, .gets = 2 },
    }) |c| {
        p.columns = c.columns;
        p.window.part = c.part;
        remote.gap_here = c.gap;
        const want = try Dump.all(a, null, near, .{ .source = .of(0), .columns = c.columns });
        const before = f.server.gets;
        var got: Dump = .{};
        try got.one(a, &f.transport, lease, src, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expectEqual(8 * c.gets, f.server.gets - before);
    }
    // Memory that ends anywhere: an error, or every value in place.
    p.columns = &.{ .of(0), .of(1), .of(3) };
    p.window.part = 1 << 20;
    remote.gap_here = null;
    const want = try Dump.all(a, null, near, .{ .source = .of(0), .columns = p.columns });
    var errors: usize = 0;
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
        var got: Dump = .{};
        if (got.one(a, &f.transport, .{ .allocator = short.allocator(), .bytes = 64 << 20 }, src, p)) {
            try t.expectEqualStrings(want.text.items, got.text.items);
            if (!short.has_induced_failure) break;
        } else |err| {
            try t.expectEqual(error.OutOfMemory, err);
            errors += 1;
        }
    }
    try t.expect(errors > 20);
}

test "engine read: a store that fails or changes on a joined GET fails every group in it, and a dropped GET retries" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1), .of(2), .of(3) };
    const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const want = try Dump.all(a, null, near, .{ .source = .of(0), .columns = &all_cols });
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const p: C.ReadPlan = .{
        .source = .of(0),
        .columns = &all_cols,
        .window = .{ .bytes = 1 << 20, .segments = 8, .jobs = 1, .part = 16 << 10 },
    };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };

    // 1. A dropped connection or 503 on a joined GET retries and writes every joined slice intact.
    f.server.drop = "GET /bkt/obj";
    f.server.apply_dropped = false;
    defer f.server.drop = null;
    const retried = try Dump.all(a, &f.transport, src, p);
    try t.expectEqualStrings(want.text.items, retried.text.items);
    try t.expectEqual(@as(u32, 1), f.server.dropped);

    // 2. 403 failure or ETag change on the second joined GET (which completes group 2 and brings groups 3..4).
    for ([_]enum { denied, changed }{ .denied, .changed }) |fault| {
        const r = try read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        const before = f.server.gets;
        // Group 0's GET also carries group 1 whole and the start of group 2.
        for (0..2) |g| {
            try t.expect(try r.segment(0, g));
            try t.expectEqual(@as(usize, 500), (try r.nextTile(0, .{})).?.offer.tile.len);
            try t.expectEqual(@as(?C.Next, null), try r.nextTile(0, .{}));
        }
        try t.expectEqual(@as(u32, 1), f.server.gets - before);
        switch (fault) {
            .denied => {
                f.server.fail = "GET /bkt/obj";
                f.server.fail_status = 403;
                f.server.fail_code = "AccessDenied";
                f.server.fails_left = 10;
            },
            .changed => try f.server.serveVersion("obj", f.bytes, "replaced-version"),
        }
        defer {
            f.server.fail = null;
            f.server.serveBytes("obj", f.bytes) catch unreachable;
        }
        const expected = if (fault == .denied) error.AccessDenied else error.SourceChanged;
        try t.expect(try r.segment(0, 2));
        try t.expectError(expected, r.nextTile(0, .{}));
        const after_fail = f.server.gets;
        // Groups 3 and 4 shared that failed GET and must fail without sending another request.
        try t.expect(try r.segment(0, 3));
        try t.expectError(expected, r.nextTile(0, .{}));
        try t.expectEqual(after_fail, f.server.gets);
    }
}

test "engine read: joined GETs stop at LIMIT and keep fixed-size least memory unchanged" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();

    // LIMIT 2 stops at row group 0 (1 group); LIMIT 2 OFFSET 499 joins groups 0 and 1 into 1 GET and stops before 2.
    for ([_]struct { sql: []const u8, max_bytes: u64 }{
        .{ .sql = "SELECT * FROM '" ++ url ++ "' LIMIT 2", .max_bytes = 8_000 },
        .{ .sql = "SELECT * FROM '" ++ url ++ "' LIMIT 2 OFFSET 499", .max_bytes = 15_000 },
    }) |case| {
        var q: query.Query = undefined;
        const opts: @import("../choose.zig").Settings = .{ .workers = 3, .all_workers = true, .memory = 64 << 20 };
        try q.init(t.allocator, case.sql, opts, &f.transport, null);
        defer q.deinit();
        const before = .{ f.server.gets, f.server.get_bytes };
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqual(@as(usize, 2), std.mem.countScalar(u8, out.written(), '\n'));
        try t.expectEqual(@as(u32, 1), f.server.gets - before[0]);
        try t.expect(f.server.get_bytes - before[1] < case.max_bytes);
    }

    // With fixed sizes (segments=1, jobs=0), touching all-column groups never join, keeping peak memory minimal.
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1), .of(2), .of(3) };
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const p: C.ReadPlan = .{
        .source = .of(0),
        .columns = &all_cols,
        .window = .{ .bytes = 1 << 20, .segments = 1, .jobs = 0, .part = 0 },
    };
    const before = f.server.gets;
    var got: Dump = .{};
    var budget: ledger.SharedBudget = .{ .limit = 64 << 20 };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    try got.one(a, &f.transport, .{
        .allocator = charged.allocator(),
        .bytes = C.Lease.least_bytes,
        .rows = C.Lease.least_rows,
    }, src, p);
    try t.expectEqual(@as(u32, 8), f.server.gets - before);
    try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    const least = budget.peak.load(.monotonic);
    // Exact peak succeeds; one byte less is refused cleanly.
    for ([_]usize{ least, least - 1 }, [_]bool{ true, false }) |limit, ok| {
        var b: ledger.SharedBudget = .{ .limit = limit };
        var ch: ledger.Charged = .{ .child = t.allocator, .budget = &b };
        var d: Dump = .{};
        const res = d.one(a, &f.transport, .{
            .allocator = ch.allocator(),
            .bytes = C.Lease.least_bytes,
            .rows = C.Lease.least_rows,
        }, src, p);
        try t.expectEqual(@as(usize, 0), b.used.load(.monotonic));
        if (ok) try res else try t.expectError(error.OutOfMemory, res);
    }
}

fn writeManyGroups(a: std.mem.Allocator, groups: usize, per_group: usize) ![]u8 {
    const parquet = @import("../output/parquet.zig");
    const fields_two = [_]C.Field{
        .{ .name = "id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const out: *parquet.ParquetSink = try .init(t.allocator, &fields_two, null);
    defer out.deinit();
    out.options.codec = .UNCOMPRESSED;
    out.options.cuts.rows = per_group;
    const sink = out.sink();
    const ids = try a.alloc(i64, per_group);
    const vals = try a.alloc(i64, per_group);
    for (0..groups) |g| {
        for (0..per_group) |i| {
            const x: i64 = @intCast(g * per_group + i);
            ids[i] = x;
            vals[i] = x;
        }
        try sink.write(sink.ctx, .{ .tile = .{
            .len = per_group,
            .columns = &.{
                .{ .data = .{ .int = ids } },
                .{ .data = .{ .int = vals } },
            },
        } });
    }
    try sink.commit(sink.ctx);
    return a.dupe(u8, out.committed);
}

fn countsOf(server: *FakeS3) struct { u32, u64 } {
    server.lock();
    defer server.unlock();
    return .{ server.gets, server.get_bytes };
}

test "engine read: best-first and approximate first_rows reads hold at most window.segments ahead" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const groups = 48;
    const per_group = 16;
    const file_bytes = try writeManyGroups(a, groups, per_group);
    const group_bytes = file_bytes.len / groups;

    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try f.server.serveBytes("obj", file_bytes);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1) };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };

    // 1. Best-first read (plan.best_first != null, wanted = null -> r.ahead = maxInt): pump stops at window.segments.
    {
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = &all_cols,
            .best_first = .{ .column = .of(1), .direction = .asc, .nulls = .last },
            .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 2, .part = 1 << 20 },
        };
        const r = try read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        const before = countsOf(&f.server);
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        var joined = false;
        errdefer {
            r.close();
            if (!joined) pump.join();
        }
        var waited: usize = 0;
        while (countsOf(&f.server)[0] - before[0] < 4 and waited < 2500) : (waited += 1) {
            std.Io.sleep(t.io, .fromMilliseconds(2), .awake) catch {};
        }
        std.Io.sleep(t.io, .fromMilliseconds(20), .awake) catch {};
        r.close();
        pump.join();
        joined = true;
        try t.expectEqual(@as(u32, 4), countsOf(&f.server)[0] - before[0]);
    }

    // 2. Approximate first_rows (.about) read: holds at most window.segments even when a larger window is given.
    {
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = &all_cols,
            .first_rows = .{ .about = 500 },
            .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 2, .part = 1 << 20 },
        };
        const r = try read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        const before = countsOf(&f.server);
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        var joined = false;
        errdefer {
            r.close();
            if (!joined) pump.join();
        }
        var waited: usize = 0;
        while (countsOf(&f.server)[0] == before[0] and waited < 2500) : (waited += 1) {
            std.Io.sleep(t.io, .fromMilliseconds(2), .awake) catch {};
        }
        std.Io.sleep(t.io, .fromMilliseconds(20), .awake) catch {};
        r.close();
        pump.join();
        joined = true;
        const after = countsOf(&f.server);
        try t.expectEqual(@as(u32, 1), after[0] - before[0]);
        try t.expect(after[1] - before[1] <= 4 * group_bytes + 512);
    }

    // 3. End-to-end ORDER BY ... LIMIT with a filter over 48 small row groups stays within the window.
    {
        var env_in_flight: [5:null]?[*:0]const u8 = .{
            f.env[0], f.env[1], f.env[2], f.env[3], "ZPQ_S3_IN_FLIGHT=4",
        };
        var transport: read.Transport = .{
            .gpa = t.allocator,
            .io = t.io,
            .env = @import("../../core/system.zig").testEnv(&env_in_flight),
        };
        defer transport.deinit();
        transport.tail = 8;
        var q: query.Query = undefined;
        const sql = "SELECT id, v FROM '" ++ url ++ "' WHERE v >= 0 ORDER BY v DESC LIMIT 5";
        const opts: @import("../choose.zig").Settings = .{ .workers = 1, .memory = 64 << 20 };
        try q.init(t.allocator, sql, opts, &transport, null);
        defer q.deinit();
        const segs = q.plan.attempts[0].steps[0].op.read.window.segments;
        try t.expectEqual(@as(usize, 5), segs);
        const before = countsOf(&f.server);
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqual(@as(usize, 5), std.mem.countScalar(u8, out.written(), '\n'));
        try t.expect(std.mem.startsWith(u8, out.written(), "{\"id\":767,\"v\":767}\n"));
        try t.expect(countsOf(&f.server)[0] - before[0] <= segs + 1);
    }
}

test "engine read: S3 lets go of the row groups behind the last that matters, whole or page by page" {
    const Remote = @import("remote.zig").Remote;
    const io = @import("../../core/blocking.zig").io;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    // 16 row groups of 26 KB in small pages.
    try f.serve("ci/fixtures/parquet/filtered_records_seams.parquet");
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    var p: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{ .of(0), .of(1), .of(2) },
        .best_first = .{ .column = .of(2), .direction = .asc, .nulls = .last },
        .window = .{ .bytes = 16 << 20, .segments = 5, .jobs = 200, .part = 1000 },
    };
    for ([_]bool{ false, true }) |by_page| {
        if (by_page) {
            const r = try read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
            defer r.deinit();
            const its: *Remote = @ptrCast(@alignCast(r.ctx));
            p.window.bytes = 4 * its.pieces[0].least;
        }
        const r = try read.open(&f.transport, lease, src, p, 3, &.{}, none, .{});
        defer r.deinit();
        const its: *Remote = @ptrCast(@alignCast(r.ctx));
        try t.expectEqual(by_page, its.pieces[0].share != null);
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        var joined = false;
        defer if (!joined) {
            r.close();
            pump.join();
        };
        for (0..3) |n| try t.expect(try r.segment(n, n));
        // Until some is there that no worker has come to.
        for (0..2500) |_| {
            its.lock.lockUncancelable(io);
            const there = its.pieces[3].paid > 0;
            its.lock.unlock(io);
            if (there) break;
            std.Io.sleep(t.io, .fromMilliseconds(2), .awake) catch {};
        } else return error.NothingAhead;

        r.vtable.until(r.ctx, 1);
        r.vtable.until(r.ctx, 6); // too late to count
        try t.expectEqual(null, try r.nextTile(2, .{}));
        for (0..2) |n| {
            var rows: usize = 0;
            while (try r.nextTile(n, .{})) |one| rows += one.offer.tile.len;
            try t.expectEqual(its.pieces[n].rows, rows);
        }
        pump.join(); // it ends by itself, as nothing is due any more
        joined = true;
        r.close();
        for (its.pieces) |*piece| try t.expectEqual(.gone, piece.state);
        try t.expectEqual(0, its.held + its.paid + its.fed + its.unbegun + its.tiles);
    }

    // A worker that comes to one behind it doesn't have the others fetched, as it would where a LIMIT needs more.
    p.window.bytes = 16 << 20;
    p.best_first.?.wanted = 1;
    const r = try read.open(&f.transport, lease, src, p, 2, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(C.Reader.Promising{ .segments = 1 }, r.promising);
    const its: *Remote = @ptrCast(@alignCast(r.ctx));
    r.vtable.until(r.ctx, 0);
    try t.expect(try r.segment(1, 1));
    try t.expectEqual(1, its.ahead);
    try t.expectEqual(null, try r.nextTile(1, .{}));
}

test "engine read: filtered LIMIT holds at most window.segments after openAhead while still joining within it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const groups = 48;
    const per_group = 16;
    const file_bytes = try writeManyGroups(a, groups, per_group);
    const group_bytes = file_bytes.len / groups;

    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try f.server.serveBytes("obj", file_bytes);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1) };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };

    // 1. After segment 0 fails to satisfy LIMIT 1, segment 1 opens r.ahead. Pump must hold at most window.segments (4)
    // and join those four touching groups into one GET instead of fetching all 47 remaining groups.
    {
        const p: C.ReadPlan = .{
            .source = .of(0),
            .columns = &all_cols,
            .wanted = .{ .rows = 1, .keeps_all = false },
            .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 2, .part = 1 << 20 },
        };
        const r = try read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
        defer r.deinit();
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(@as(usize, per_group), (try r.nextTile(0, .{})).?.offer.tile.len);
        try t.expectEqual(@as(?C.Next, null), try r.nextTile(0, .{}));
        // Entering segment 1 opens r.ahead; the pump then fetches groups 1..4 in one joined GET and stops.
        const before = countsOf(&f.server);
        try t.expect(try r.segment(0, 1));
        const pump = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
        var joined = false;
        errdefer {
            r.close();
            if (!joined) pump.join();
        }
        var waited: usize = 0;
        while (countsOf(&f.server)[0] == before[0] and waited < 2500) : (waited += 1) {
            std.Io.sleep(t.io, .fromMilliseconds(2), .awake) catch {};
        }
        std.Io.sleep(t.io, .fromMilliseconds(20), .awake) catch {};
        r.close();
        pump.join();
        joined = true;
        const after = countsOf(&f.server);
        try t.expectEqual(@as(u32, 1), after[0] - before[0]);
        try t.expect(after[1] - before[1] <= 4 * group_bytes + 512);
    }

    // 2. End-to-end filtered LIMIT 1 whose first match is in group 1 stays bounded in bytes and requests.
    {
        var env_in_flight: [5:null]?[*:0]const u8 = .{
            f.env[0], f.env[1], f.env[2], f.env[3], "ZPQ_S3_IN_FLIGHT=4",
        };
        var transport: read.Transport = .{
            .gpa = t.allocator,
            .io = t.io,
            .env = @import("../../core/system.zig").testEnv(&env_in_flight),
        };
        defer transport.deinit();
        transport.tail = 8;
        var q: query.Query = undefined;
        const sql = "SELECT id, v FROM '" ++ url ++ "' WHERE id % 1000000 = 17 LIMIT 1";
        const opts: @import("../choose.zig").Settings = .{ .workers = 1, .memory = 64 << 20 };
        try q.init(t.allocator, sql, opts, &transport, null);
        defer q.deinit();
        const segs = q.plan.attempts[0].steps[0].op.read.window.segments;
        try t.expectEqual(@as(usize, 5), segs);
        const before = countsOf(&f.server);
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("{\"id\":17,\"v\":17}\n", out.written());
        const after = countsOf(&f.server);
        try t.expect(after[0] - before[0] <= segs + 2);
        try t.expect(after[1] - before[1] <= (segs + 2) * group_bytes + 4096);
    }
}

test "engine read: exact first_rows stops at the row limit, joins touching groups, and skips later groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
    const described = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const src = try read.learn(&f.transport, a, t.allocator, described, &.{.of(0)}, null);
    // bloom_keys.parquet has 8 row groups of 500 rows; in group g, row j holds 16*j + 2*g.
    const want_rows: usize = 1234;
    var p = plan(4);
    p.first_rows = .{ .exact = want_rows };
    const gets_before = f.server.gets;
    const reader = try read.open(&f.transport, lease, src, p, 2, &.{}, none, .{});
    defer reader.deinit();
    defer reader.close();
    var seen_rows: usize = 0;
    var seg: usize = 0;
    while (try reader.segment(0, seg)) : (seg += 1) {
        while (try reader.nextTile(0, .{})) |next| switch (next) {
            .offer => |offer| {
                const tile = offer.tile;
                const vals = tile.columns[0].data.int;
                for (vals, 0..) |v, i| try t.expectEqual(@as(i64, @intCast(16 * (tile.first + i) + 2 * seg)), v);
                seen_rows += tile.len;
            },
            .passed => {},
            .counted, .values => return error.Unexpected,
        };
    }
    try t.expectEqual(want_rows, seen_rows);
    try t.expectEqual(@as(usize, 3), seg); // only row groups 0, 1, 2; groups 3..7 untouched
    try t.expect(f.server.gets - gets_before <= 4);

    // Zero-column count(*) over exact first_rows sends no data requests and yields exact row count.
    const gets_zero = f.server.gets;
    var p0 = p;
    p0.columns = &.{};
    const r0 = try read.open(&f.transport, lease, src, p0, 2, &.{}, none, .{});
    defer r0.deinit();
    defer r0.close();
    var zero_rows: usize = 0;
    seg = 0;
    while (try r0.segment(0, seg)) : (seg += 1) {
        while (try r0.nextTile(0, .{})) |next| switch (next) {
            .offer => |offer| zero_rows += offer.tile.len,
            .passed => {},
            .counted, .values => return error.Unexpected,
        };
    }
    try t.expectEqual(want_rows, zero_rows);
    try t.expectEqual(gets_zero, f.server.gets);

    // Exact first_rows reads every remaining piece, so touching small row groups join past window.segments (4).
    const groups = 48;
    const per_group = 16;
    const many = try writeManyGroups(a, groups, per_group);
    try f.server.serveBytes("obj", many);
    const many_src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const all_cols = [_]C.ReadSlot{ .of(0), .of(1) };
    const want_many: usize = groups * per_group - 5;
    const p_many: C.ReadPlan = .{
        .source = .of(0),
        .columns = &all_cols,
        .first_rows = .{ .exact = want_many },
        .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 2, .part = 1 << 20 },
    };
    const before_many = countsOf(&f.server);
    const r_many = try read.open(&f.transport, lease, many_src, p_many, 1, &.{}, none, .{});
    defer r_many.deinit();
    defer r_many.close();
    var many_rows: usize = 0;
    seg = 0;
    while (try r_many.segment(0, seg)) : (seg += 1) {
        while (try r_many.nextTile(0, .{})) |next| switch (next) {
            .offer => |offer| many_rows += offer.tile.len,
            .passed => {},
            .counted, .values => return error.Unexpected,
        };
    }
    try t.expectEqual(want_many, many_rows);
    try t.expectEqual(@as(usize, groups), seg);
    // 48 touching groups with most_joined = 32 take 2 joined GETs, not 12 capped at window.segments = 4.
    try t.expectEqual(@as(u32, 2), countsOf(&f.server)[0] - before_many[0]);
}
