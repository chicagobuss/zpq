const std = @import("std");
const learned = @import("footer_tools.zig").learned;
const t = std.testing;
const ledger = @import("../../core/ledger.zig");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const none = @import("tiles_tests.zig").none;
const all_pass = @import("tiles_tests.zig").all_pass;
const drive = @import("../drive.zig");
const query = @import("../query.zig");
const azure = @import("azure.zig");
const FakeAzure = @import("../../io/fake_azure.zig").FakeAzure;
const FakeS3 = @import("../../io/fake_s3.zig").FakeS3;
const fs = @import("../../local_fs.zig");
const test_skip = @import("../../test_skip.zig");
const frontend = @import("../../frontend.zig");
const Diag = @import("../../core/diag.zig").Diag;
const profile = @import("../../profile.zig");
const profile_summary = @import("../../profile_summary.zig");

const az_url = "az://ctr/obj";

pub const Fixture = struct {
    server: FakeAzure,
    bytes: []u8,
    endpoint: [64]u8,
    env: [3:null]?[*:0]const u8,
    transport: read.Transport,
    budget: ledger.SharedBudget,
    endings: read.Endings,

    fn start(f: *Fixture) !void {
        return f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    }

    pub fn serve(f: *Fixture, path: []const u8) !void {
        f.bytes = try fs.readFile(t.allocator, path);
        errdefer t.allocator.free(f.bytes);
        try f.server.start(t.allocator);
        errdefer f.server.deinit();
        f.server.account = "exampleaccount";
        f.server.auth_mode = .shared_key;
        f.server.expected_shared_key = "dGVzdC1zZWNyZXQta2V5LTAxMjM0NTY3ODlhYmNkZWY=";
        try f.server.putBlob("ctr", "obj", f.bytes, null);
        f.env = .{
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_KEY=dGVzdC1zZWNyZXQta2V5LTAxMjM0NTY3ODlhYmNkZWY=",
            try std.fmt.bufPrintSentinel(&f.endpoint, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{f.server.port}, 0),
        };
        f.transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &f.env } } };
        f.budget = .{ .limit = std.math.maxInt(usize) };
        f.endings = .init(t.allocator, &f.budget, read.Endings.usual);
        f.transport.tail = 8; // most tests count what comes after the footers, matching remote_tests.zig
    }

    fn requests(f: *const Fixture) u32 {
        return f.server.heads + f.server.gets;
    }

    pub fn deinit(f: *Fixture) void {
        f.endings.deinit();
        f.transport.deinit();
        f.server.deinit();
        t.allocator.free(f.bytes);
    }
};

const fields: C.Schema = &.{.{ .name = "id", .meaning = .{ .int = .{} } }};
const source = C.Source{ .name = az_url, .schema = fields, .replayable = true };
fn plan(segments: usize) C.ReadPlan {
    return .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{ .segments = segments, .jobs = 2, .bytes = 128 << 10 } };
}

fn within(lower: ?i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = .of(0), .set = .{ .range = range }, .keep_null = false } };
}

// Same verifier as remote_tests.zig: 8 row groups, row j in group g holds 16*j + 2*g.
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

    fn all(a: std.mem.Allocator, ctx: ?*anyopaque, src: C.Source, p: C.ReadPlan) !Dump {
        const room = if (p.window.bytes > 0) p.window.bytes else 64 << 20;
        var d: Dump = .{};
        try d.one(a, ctx, .{ .allocator = t.allocator, .bytes = room }, src, p);
        return d;
    }
    fn one(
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

test "engine azure: a driver reads with room for one segment ahead at 1, 3 and 8 workers" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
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
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }
}

test "engine azure: workers short of memory make the requests of S3 and one HEAD" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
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
            const before_heads = f.server.heads;
            const before_gets = f.server.gets;
            if (drive.run(.{ .allocator = t.allocator, .open = read.open, .transport = &f.transport, .start = Count.start }, &run, .{ .ctx = &total, .write = Count.write, .commit = Count.commit, .abort = Count.abort, .mode = .staged })) {
                try t.expectEqual(4000, total);
                // With tail = 8: 1 HEAD + 2 footer GETs + 8 row-group GETs (S3's 10 GETs + 1 HEAD).
                try t.expectEqual(@as(u32, 1), f.server.heads - before_heads);
                try t.expectEqual(@as(u32, 10), f.server.gets - before_gets);
                try t.expect(!fixed or !refused);
                least = peak;
            } else |err| {
                try t.expectEqual(error.ExceededMemoryBudget, err);
                try t.expectEqual(0, total);
                refused = true;
            }
        }
        if (fixed) try t.expect(least <= 128 << 10);
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }
}

test "engine azure: empty projection, cuts, best_first, coalescing, and filter-only omission match S3" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    const parquet = @import("parquet.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const a = arena.allocator();

    // Empty projection: 1 HEAD + 2 GETs on open (tail = 8), 0 data GETs.
    {
        var p = plan(8);
        p.columns = &.{};
        const before_heads = f.server.heads;
        const before_gets = f.server.gets;
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, source, p, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(u32, 1), f.server.heads - before_heads);
        try t.expectEqual(@as(u32, 2), f.server.gets - before_gets);
        const after_open = f.requests();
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
        try t.expectEqual(after_open, f.requests());
    }

    // Cuts leave row groups 2..5: exactly 4 data GETs.
    {
        const all = [_]C.Cut{ within(7986, null), within(null, 11), within(7988, null) };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, source, plan(8), 1, &all, none, .{});
        defer r.deinit();
        defer r.close();
        const before = f.requests();
        for (0..8) |i| {
            try t.expect(try r.segment(0, i));
            const got = try r.nextTile(0, .{});
            try t.expectEqual(i >= 2 and i <= 5, got != null);
            if (got) |x| try t.expectEqual(@as(i64, @intCast(2 * i)), x.offer.tile.columns[0].data.int[0]);
            try t.expect(try r.nextTile(0, .{}) == null);
        }
        try t.expectEqual(@as(u32, 4), f.requests() - before);
    }

    // best_first reads one segment at a time in descending bound order, leaving pruned segments last.
    const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
    {
        const cuts = [_]C.Cut{within(null, 11)};
        var p = plan(1);
        p.window.jobs = 1;
        p.best_first = .{ .column = .of(0), .direction = .desc, .nulls = .last };
        const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, p, 1, &cuts, none, .{});
        defer r.deinit();
        defer r.close();
        const before = f.requests();
        for (0..8) |n| {
            try t.expect(try r.segment(0, n));
            const offer = try r.nextTile(0, .{});
            try t.expectEqual(n < 6, offer != null);
            if (offer) |o| {
                try t.expectEqual(5 - n, o.offer.tile.segment);
                try t.expectEqual(@as(i64, @intCast(2 * (5 - n))), o.offer.tile.columns[0].data.int[0]);
                try t.expect(try r.nextTile(0, .{}) == null);
                try t.expectEqual(@as(u32, @intCast(n + 1)), f.requests() - before);
            }
            const best = r.vtable.rest.?(r.ctx, n).best;
            const left: ?i64 = if (n < 5) @intCast(7984 + 2 * (4 - n)) else null;
            try t.expectEqual(left, if (best) |one| one.data.int[0] else null);
        }
        try t.expect(!try r.segment(0, 8));
    }

    // Coalescing and gap bridging match S3 GET counts and byte bounds.
    const meta = try @import("footer_tools.zig").whole(a, "ci/fixtures/parquet/bloom_keys.parquet");
    const Case = struct { columns: []const C.ReadSlot, jobs: usize, gets: u32, gaps: bool = false };
    for ([_]Case{
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 1000, .gets = 16 },
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 16, .gets = 8, .gaps = true },
        .{ .columns = &.{ .of(0), .of(1) }, .jobs = 16, .gets = 8 },
        .{ .columns = &.{ .of(3), .of(0) }, .jobs = 1, .gets = 8, .gaps = true },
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
        const reqs = f.requests();
        const bytes = f.server.get_bytes;
        const want: Dump = try .all(a, null, near, p);
        const got: Dump = try .all(a, &f.transport, src, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expectEqual(case.gets, f.requests() - reqs);
        const read_bytes = f.server.get_bytes - bytes;
        try t.expect(read_bytes <= 2 * wanted and read_bytes >= wanted);
        try t.expectEqual(case.gaps, read_bytes > wanted);
    }

    // Filter-only column omitted when row group passes whole.
    const cuts = [_]C.Cut{within(6, null)};
    var pf = plan(8);
    pf.columns = &.{ .of(1), .of(0) };
    pf.cuts = &cuts;
    pf.filter = .{ .program = .of(9), .reads = &.{.of(0)}, .only = &.{.of(0)}, .implied = true };
    const rf = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, pf, 1, &cuts, all_pass, .{});
    defer rf.deinit();
    defer rf.close();
    for (0..8) |g| {
        const before = f.server.get_bytes;
        try t.expect(try rf.segment(0, g));
        while (try rf.nextTile(0, .{})) |next| {
            const offer = next.offer;
            try t.expectEqual(@as(?C.ProgramId, .of(9)), offer.tile.passed_filter);
            try t.expectEqual(g >= 3, offer.tile.keep.len == 0); // else it was evaluated
            try t.expectEqual(g >= 3, offer.tile.columns[1].data == .omitted);
        }
        try t.expectEqual(g >= 3, f.server.get_bytes - before < 3000);
    }
    try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
}

test "engine azure: a file that didn't change takes one HEAD, and a replaced one is read anew" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var cache: @import("../../io/meta_cache.zig").MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    const other = try fs.readFile(a, "ci/fixtures/parquet/count_certificate_plain.parquet");
    for ([_]struct { new: ?[]const u8 = null, gets: u32 }{
        .{ .gets = 2 }, .{ .gets = 0 }, .{ .new = other, .gets = 2 }, .{ .gets = 0 },
    }) |case| {
        if (case.new) |bytes| try f.server.putBlob("ctr", "obj", bytes, null);
        const heads = f.server.heads;
        const gets = f.server.gets;
        const src = try read.describe(&f.transport, a, t.allocator, null, az_url);
        try t.expectEqual(@as(u32, 1), f.server.heads - heads);
        try t.expectEqual(case.gets, f.server.gets - gets);
        const len = f.server.gets;
        _ = try read.learn(&f.transport, a, t.allocator, src, &.{.of(0)}, null);
        try t.expectEqual(@as(u32, 1), f.server.gets - len); // without `endings` the footer is asked for again
    }
    try t.expectEqual(@as(usize, 1), cache.by_key.count());
}

test "engine azure: a profile counts the requests and bytes that the store saw" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    if (!profile.enabled) return error.SkipZigTest;
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const p = try profile.Profiler.create(t.allocator, .{ .sample_interval_ns = 0 }, .{});
    defer p.destroy();
    var q: query.Query = undefined;
    try q.initSourceProfiled(t.allocator, .{ .sql = "SELECT count(DISTINCT id) AS n FROM '" ++ az_url ++ "'" }, null, .{ .workers = 2 }, &f.transport, null, p);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    defer out.deinit();
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.runIntoProfiled(t.allocator, sink.sink(), false, p);
    p.finish();
    const io = (try profile_summary.compute(t.allocator, p)).io;
    try t.expect(f.server.heads == 1 and f.server.gets > 1);
    try t.expectEqual(f.requests(), io.gets);
    try t.expectEqual(f.server.get_bytes, io.bytes);
    try t.expectEqual(0, io.errors);
}

test "engine azure: tail read, small object kept whole (< t.tail), and empty blob" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");

    // 1. Mirror remote_tests.zig: footer takes 1 HEAD + 1 GET and brings the last six row groups along, short tail
    // takes 1 HEAD + 2 GETs. An object that isn't longer than what is asked for at first comes whole, as from S3.
    const Case = struct { tail: usize, open_heads: u32, open_gets: u32, all_gets: u32 };
    for ([_]Case{
        .{ .tail = 64 << 10, .open_heads = 1, .open_gets = 1, .all_gets = 1 + 2 },
        .{ .tail = 100, .open_heads = 1, .open_gets = 2, .all_gets = 2 + 8 },
        .{ .tail = 1 << 20, .open_heads = 1, .open_gets = 1, .all_gets = 1 },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        const a = arena.allocator();
        try f.start();
        defer f.deinit();
        f.transport.tail = case.tail;
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
        try t.expectEqual(case.open_heads, f.server.heads);
        try t.expectEqual(case.open_gets, f.server.gets);
        var p = plan(8);
        p.window.jobs = 1;
        const file = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
        const near: Dump = try .all(a, null, file, p);
        const far: Dump = try .all(a, &f.transport, src, p);
        try t.expectEqualStrings(near.text.items, far.text.items);
        try t.expectEqual(case.open_heads, f.server.heads);
        try t.expectEqual(case.all_gets, f.server.gets);
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }

    // 2. Object strictly smaller than what is asked for at first (64 KiB or more): dict_index_ok.parquet (217 bytes).
    {
        const small_path = "ci/fixtures/parquet/dict_index_ok.parquet";
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.serve(small_path);
        defer f.deinit();
        f.transport.tail = (read.Transport{ .gpa = t.allocator, .io = t.io, .env = .empty }).tail;
        try t.expect(f.bytes.len < f.transport.tail);

        const a = arena.allocator();
        const near = try read.describe(null, a, t.allocator, null, small_path);
        const far = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
        try t.expectEqual(@as(u32, 1), f.server.heads);
        try t.expectEqual(@as(u32, 1), f.server.gets);
        try t.expectEqual(@as(u64, f.bytes.len), f.server.get_bytes);
        const snap = @import("snapshot.zig").file(far, 0).?;
        try t.expectEqual(f.bytes.len, snap.format.parquet.kept.?.ending.bytes.len);

        const cols = try a.alloc(C.ReadSlot, near.schema.len);
        for (cols, 0..) |*id, i| id.* = .of(i);
        const p: C.ReadPlan = .{ .source = .of(0), .columns = cols, .window = .{ .bytes = 1 << 20, .segments = 4, .jobs = 1 } };
        const want: Dump = try .all(a, null, near, p);
        const got: Dump = try .all(a, &f.transport, far, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        // Zero additional requests: all of it came with the footer.
        try t.expectEqual(@as(u32, 1), f.server.heads);
        try t.expectEqual(@as(u32, 1), f.server.gets);
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }

    // 3. Empty blob (0 bytes): no underflow, no doomed 416 GET, clean NotParquet on describe and SourceChanged when pinned.
    {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        f.transport.tail = 64 << 10;
        try f.server.putBlob("ctr", "empty.parquet", "", null);

        const a = arena.allocator();

        const before_heads = f.server.heads;
        const before_gets = f.server.gets;
        try t.expectError(error.NotParquet, read.describe(&f.transport, a, t.allocator, &f.endings, "az://ctr/empty.parquet"));
        try t.expectEqual(@as(u32, 1), f.server.heads - before_heads);
        try t.expectEqual(@as(u32, 0), f.server.gets - before_gets);

        // Direct azure.Object.get(.last) on an empty blob returns an empty Part with total = 0, and .last = 0 is BadRange.
        const obj = try azure.Object.open(&f.transport, .of("az://ctr/empty.parquet"));
        const part = try obj.get(a, .{ .last = 64 << 10 }, null, &.{});
        try t.expectEqual(@as(usize, 0), part.total);
        try t.expectEqual(@as(usize, 0), part.start);
        try t.expectEqual(@as(usize, 0), part.bytes.len);
        try t.expectError(error.BadRange, obj.get(a, .{ .last = 0 }, null, &.{}));
        try t.expectError(error.BadRange, obj.get(a, .{ .span = .{ .start = 0, .len = 0 } }, null, &.{}));

        // Replacing a described blob with an empty blob triggers SourceChanged on pinned reopen without footer snapshot.
        var src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
        src.opened = null;
        try f.server.putBlob("ctr", "obj", "", null);
        try t.expectError(error.SourceChanged, read.open(&f.transport, .{ .allocator = t.allocator, .bytes = 4 << 20 }, src, plan(2), 1, &.{}, none, .{}));
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }
}

test "engine azure: row groups page by page match local output across codecs and dictionaries" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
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
        const far = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
        const columns = try a.alloc(C.ReadSlot, near.schema.len);
        for (columns, 0..) |*id, i| id.* = .of(columns.len - 1 - i);
        const whole = try Dump.all(a, null, near, .{ .source = .of(0), .columns = columns });
        for ([_]usize{ 1, 700, 5000 }) |bytes| for ([_]bool{ false, true }) |codes| {
            var p: C.ReadPlan = .{ .source = .of(0), .columns = columns, .window = .{ .bytes = bytes } };
            if (codes) p.mode = .codes;
            const fed = try Dump.all(a, &f.transport, far, p);
            try t.expectEqualStrings(whole.text.items, fed.text.items);
        };
        try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
    }
}

test "engine azure: version (ETag) pinning across describe, open, ranges, and query attempts" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    const a = arena.allocator();

    // With tail = 8: describe takes 1 HEAD + 2 GETs = 3 requests; open with snapshot takes 0.
    var src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
    try t.expect(src.remote and src.canReplayPinned());
    try t.expectEqual(@as(u32, 1), f.server.heads);
    try t.expectEqual(@as(u32, 2), f.server.gets);

    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20 };
    const r = try read.open(&f.transport, lease, src, plan(8), 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(@as(u32, 3), f.requests());
    try t.expect(try r.segment(0, 0));
    try t.expectEqual(500, (try r.nextTile(0, .{})).?.offer.tile.len);
    try t.expectEqual(@as(u32, 4), f.requests());
    try t.expect(try r.nextTile(0, .{}) == null);

    // Replace blob mid-query: next range fails with SourceChanged.
    try f.server.putBlob("ctr", "obj", f.bytes[1..], null);
    try t.expect(try r.segment(0, 1));
    try t.expectError(error.SourceChanged, r.nextTile(0, .{}));

    // Open without cached footers compares the described ETag with that of its HEAD, and asks for no bytes.
    const before_bytes = f.server.get_bytes;
    src.opened = null;
    try t.expectError(error.SourceChanged, read.open(&f.transport, lease, src, plan(2), 1, &.{}, none, .{}));
    try t.expectEqual(before_bytes, f.server.get_bytes);

    // Full engine.Query retry between two attempts (like query_tests.zig): unchanged succeeds on attempt 1,
    // replaced between attempts fails with SourceChanged.
    const Out = struct {
        rows: std.ArrayList(i64) = .empty,
        replace: bool,
        server: *FakeAzure,
        next_bytes: []const u8,
        failed: bool = false,
        full: std.atomic.Value(bool) = .init(false),

        fn sink(out: *@This()) C.Sink {
            return .{ .ctx = out, .mode = .resumable, .write = write, .commit = commit, .abort = abort };
        }
        fn write(ctx: *anyopaque, offer: C.Offer) !void {
            const out: *@This() = @ptrCast(@alignCast(ctx));
            for (offer.tile.columns[0].data.int, 0..) |row, lane| {
                if (C.isSet(offer.tile.keep, lane)) try out.rows.append(t.allocator, row);
            }
            if (out.failed or out.full.load(.monotonic)) return;
            // First the memory: until it runs out, the other workers go on, and may be done before the object changes.
            out.full.store(true, .monotonic);
            if (out.replace) try out.server.putBlob("ctr", "obj", out.next_bytes, null);
        }
        fn commit(_: *anyopaque) !void {}
        fn abort(ctx: *anyopaque) void {
            const out: *@This() = @ptrCast(@alignCast(ctx));
            out.failed = true;
            out.full.store(false, .monotonic);
        }
        fn allocator(out: *@This()) std.mem.Allocator {
            return .{ .ptr = out, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
        }
        fn refuses(ctx: *anyopaque) bool {
            const out: *@This() = @ptrCast(@alignCast(ctx));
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

    var want: [4000]i64 = undefined;
    for (&want, 0..) |*row, n| row.* = @intCast(16 * (n % 500) + 2 * (n / 500));

    for ([_]bool{ false, true }) |replace| for ([_]usize{ 2, 8 }) |workers| {
        // If every row group is decoded before the first row is written, nothing asks for memory any more. Then the
        // first attempt is enough and has the whole answer, and another try has to show what the second one does.
        for (0..100) |_| {
            try f.server.putBlob("ctr", "obj", f.bytes, null);
            var q: query.Query = undefined;
            try q.init(t.allocator, "SELECT * FROM 'az://ctr/obj'", .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, &f.transport, null);
            defer q.deinit();
            var out: Out = .{ .replace = replace, .server = &f.server, .next_bytes = f.bytes[1..] };
            defer out.rows.deinit(t.allocator);
            const ran = q.run(out.allocator(), out.sink());
            if (!out.failed) {
                try t.expectEqual(@as(usize, 0), try ran);
                try t.expectEqualSlices(i64, &want, out.rows.items);
                continue;
            }
            try t.expect(out.rows.items.len > 0);
            if (replace) {
                try t.expectError(error.SourceChanged, ran);
                try t.expect(out.rows.items.len <= want.len); // all, if they were waiting by then
                try t.expectEqualSlices(i64, want[0..out.rows.items.len], out.rows.items);
            } else {
                try t.expectEqual(@as(usize, 1), try ran);
                try t.expectEqualSlices(i64, &want, out.rows.items);
            }
            break;
        } else return error.OneAttemptWasAlwaysEnough;
    };
}

test "engine azure: az://, abfss://, https:// with SAS, * globs, shared connection, and zero SAS leaks (P1-1)" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    const bytes = try fs.readFile(t.allocator, "ci/fixtures/parquet/bloom_keys.parquet");
    defer t.allocator.free(bytes);

    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Lazy transport: local describe opens no pool; Azure without account/credentials refuses before opening a pool.
    {
        var empty_tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
        defer empty_tr.deinit();
        _ = try read.describe(&empty_tr, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
        try t.expect(empty_tr.pool == null);
        try t.expectError(error.BadS3Url, read.describe(&empty_tr, a, t.allocator, null, az_url));
        try t.expect(empty_tr.pool == null);
    }

    // 2. SharedKey: az:// and abfss:// single + * glob share one connection and match S3 answers and GET counts
    // (with +1 HEAD per opened file at t.tail = 64 KiB).
    {
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        f.transport.tail = 64 << 10;
        f.server.list_page_size = 2; // exercise <NextMarker> pagination
        for ([_][]const u8{ "d/y b.parquet", "d/x.parquet", "d/x.csv", "d/below/x.parquet", "e/x.parquet" }) |key|
            try f.server.putBlob("ctr", key, f.bytes, null);

        // Without anything kept they are asked for one after another.
        const src_az = try read.describe(&f.transport, a, t.allocator, null, "az://ctr/d/*.parquet");
        try t.expectEqual(@as(usize, 2), src_az.paths.len);
        try t.expectEqualStrings("az://ctr/d/x.parquet", src_az.paths[0]);
        try t.expectEqualStrings("az://ctr/d/y b.parquet", src_az.paths[1]);
        try t.expectEqual(@as(u64, 8000), (try learned(&f.transport, a, src_az)).facts.?.rows.?);
        try t.expectEqual(@as(usize, 1), f.server.conns);
        try t.expectError(error.NoFiles, read.describe(&f.transport, a, t.allocator, &f.endings, "az://ctr/q/*.parquet"));

        const src_abfs = try read.describe(&f.transport, a, t.allocator, &f.endings, "abfss://ctr@exampleaccount.dfs.core.windows.net/d/*.parquet");
        try t.expectEqual(@as(usize, 2), src_abfs.paths.len);
        try t.expectEqualStrings("abfss://ctr@exampleaccount.dfs.core.windows.net/d/x.parquet", src_abfs.paths[0]);
        try t.expectEqualStrings("abfss://ctr@exampleaccount.dfs.core.windows.net/d/y b.parquet", src_abfs.paths[1]);
        try t.expectEqual(@as(u64, 8000), (try learned(&f.transport, a, src_abfs)).facts.?.rows.?);

        // Compare SQL query answers and request counts directly against FakeS3 on the same 2 files at 1, 3, 8 workers
        // using default Transport.tail (64 KiB).
        var s3_srv: FakeS3 = undefined;
        try s3_srv.start(t.allocator);
        defer s3_srv.deinit();
        try s3_srv.serveBytes("d/x.parquet", bytes);
        try s3_srv.serveBytes("d/y b.parquet", bytes);
        var s3_ep: [64]u8 = undefined;
        var s3_env = [4:null]?[*:0]const u8{
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            try std.fmt.bufPrintSentinel(&s3_ep, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{s3_srv.port}, 0),
        };
        var s3_tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &s3_env } } };
        defer s3_tr.deinit();

        for ([_]usize{ 1, 3, 8 }) |workers| {
            const s3_before = s3_srv.gets;
            const az_before_heads = f.server.heads;
            const az_before_gets = f.server.gets;
            var q_s3: query.Query = undefined;
            try q_s3.init(t.allocator, "SELECT count(*) AS n, sum(id) AS s FROM 's3://bkt/d/*.parquet' WHERE id < 200", .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, &s3_tr, null);
            defer q_s3.deinit();
            var s3_out: std.Io.Writer.Allocating = .init(t.allocator);
            defer s3_out.deinit();
            var s3_sink = query.jsonl.Sink.init(q_s3.schema(), &s3_out.writer, null);
            _ = try q_s3.run(t.allocator, s3_sink.sink());

            var q_az: query.Query = undefined;
            try q_az.init(t.allocator, "SELECT count(*) AS n, sum(id) AS s FROM 'abfss://ctr@exampleaccount.dfs.core.windows.net/d/*.parquet' WHERE id < 200", .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, &f.transport, null);
            defer q_az.deinit();
            var az_out: std.Io.Writer.Allocating = .init(t.allocator);
            defer az_out.deinit();
            var az_sink = query.jsonl.Sink.init(q_az.schema(), &az_out.writer, null);
            _ = try q_az.run(t.allocator, az_sink.sink());

            try t.expectEqualStrings(s3_out.written(), az_out.written());
            // Exact same GET count as S3 (tail GETs + data GETs), plus 1 HEAD per opened file (2 files).
            try t.expectEqual(s3_srv.gets - s3_before, f.server.gets - az_before_gets);
            try t.expectEqual(@as(u32, 2), f.server.heads - az_before_heads);
        }
    }

    // 3. Inline SAS over https:// (with spr=https,http before sig=): query, glob, explain, and errors never leak marker.
    {
        const marker = "SAS_MARKER_DO_NOT_PRINT";
        const sas = "sv=2023-11-03&sp=rl&spr=https,http&sig=" ++ marker;
        const base = "https://exampleaccount.blob.core.windows.net/ctr/";
        const single_clean = base ++ "d/x.parquet";
        const single_url = single_clean ++ "?" ++ sas;
        const glob_clean = base ++ "d/*.parquet";
        const glob_url = glob_clean ++ "?" ++ sas;

        var fake: FakeAzure = undefined;
        try fake.start(t.allocator);
        defer fake.deinit();
        fake.account = "exampleaccount";
        fake.auth_mode = .sas;
        fake.expected_sas = sas;
        try fake.putBlob("ctr", "d/x.parquet", bytes, null);
        try fake.putBlob("ctr", "d/y.parquet", bytes, null);

        var ep: [64]u8 = undefined;
        var env = [2:null]?[*:0]const u8{
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            try std.fmt.bufPrintSentinel(&ep, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0),
        };
        var tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &env } } };
        defer tr.deinit();

        // Source name and paths are secret-free for both single URL and * glob.
        const src_glob = try read.describe(&tr, a, t.allocator, null, glob_url);
        try t.expectEqualStrings(glob_clean, src_glob.name);
        try t.expectEqual(@as(usize, 2), src_glob.paths.len);
        try t.expectEqualStrings(base ++ "d/x.parquet", src_glob.paths[0]);
        try t.expectEqualStrings(base ++ "d/y.parquet", src_glob.paths[1]);
        try t.expect(std.mem.indexOf(u8, src_glob.name, marker) == null);
        for (src_glob.paths) |p| try t.expect(std.mem.indexOf(u8, p, marker) == null);

        // Full query + Explain + JSONL answer over https:// glob with SAS.
        const sql_ok = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(id) AS s FROM '{s}' WHERE id < 100", .{glob_url});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql_ok, .{ .workers = 3, .all_workers = true, .memory = 64 << 20 }, &tr, null);
        defer q.deinit();

        var exp_aw: std.Io.Writer.Allocating = .init(t.allocator);
        defer exp_aw.deinit();
        const explain: query.Explain = .{ .out = &exp_aw.writer, .programs = &q.programs };
        try explain.meaning(q.bound);
        try explain.planned(q.plan);
        try t.expect(std.mem.indexOf(u8, exp_aw.written(), glob_clean) != null);
        try t.expect(std.mem.indexOf(u8, exp_aw.written(), marker) == null);

        var ans_aw: std.Io.Writer.Allocating = .init(t.allocator);
        defer ans_aw.deinit();
        var sink = query.jsonl.Sink.init(q.schema(), &ans_aw.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("{\"n\":100,\"s\":4900}\n", ans_aw.written());
        try t.expect(std.mem.indexOf(u8, ans_aw.written(), marker) == null);

        // Error cases with signed URL in SQL: syntax error right after URL, syntax error quoting URL, unknown column.
        var said: frontend.Said = .{};

        for ([_][]const u8{
            try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE", .{single_url}),
            try std.fmt.allocPrint(a, "SELECT * '{s}'", .{single_url}),
            try std.fmt.allocPrint(a, "SELECT no_such_col FROM '{s}'", .{single_url}),
        }) |bad_sql| {
            var diag: Diag = .{};
            var bad_q: query.Query = undefined;
            const err = if (bad_q.init(t.allocator, bad_sql, .{ .workers = 1 }, &tr, &diag)) |_|
                return error.TestUnexpectedResult
            else |e|
                e;
            said.len = 0;
            frontend.queryError(said.report(), err, &diag);
            const msg = said.text();
            try t.expect(msg.len > 0);
            try t.expect(std.mem.indexOf(u8, msg, marker) == null);
        }
    }
}

test "engine azure: running out of memory, what a read needs, and tile lending backpressure match S3" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");

    // 1. Memory that runs out at any point.
    {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.serve("ci/fixtures/parquet/count_certificate_dict.parquet");
        defer f.deinit();
        const a = arena.allocator();
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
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

    // 2. What a read needs with fixed sizes, at every limit.
    {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.serve("ci/fixtures/parquet/topn_descending.parquet");
        defer f.deinit();
        const a = arena.allocator();
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, az_url);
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

    // 3. Tile lending backpressure between 2 workers.
    {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        const src = try read.describe(&f.transport, arena.allocator(), t.allocator, &f.endings, az_url);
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
                try t.expect(try r.nextTile(0, .{}) == null);
            }
            thread.join();
            try t.expect(try other.got != null);
        }
    }
}

test "engine azure: percent-encoded HTTPS names, literal `?` in az:// names, and HEAD-to-GET replacement" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");

    const sas = "sv=2023-11-03&spr=https,http&sig=REVIEW_FINDING_SAS_MARKER";
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const target_bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/bloom_keys.parquet", t.allocator, .limited(64 << 20));
    defer t.allocator.free(target_bytes);
    const decoy_bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/dict_index_ok.parquet", t.allocator, .limited(64 << 20));
    defer t.allocator.free(decoy_bytes);

    // 1. Percent-encoded HTTPS blob name (single file + glob) is not double-encoded and never leaks SAS.
    {
        var fake: FakeAzure = undefined;
        try fake.start(t.allocator);
        defer fake.deinit();
        fake.auth_mode = .sas;
        fake.expected_sas = sas;
        try fake.putBlob("ctr", "my dir/part +100%?v.parquet", target_bytes, null);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
        var tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &lines } } };
        defer tr.deinit();

        const https_clean = "https://testacct.blob.core.windows.net/ctr/my%20dir/part%20%2B100%25%3Fv.parquet";
        const https_signed = try std.fmt.allocPrint(a, "{s}?{s}", .{ https_clean, sas });
        const glob_signed = try std.fmt.allocPrint(a, "https://testacct.blob.core.windows.net/ctr/my%20dir/part%20*.parquet?{s}", .{sas});

        const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
        const far_single = try read.describe(&tr, a, t.allocator, null, https_signed);
        try t.expectEqualStrings(https_clean, far_single.name);
        try t.expectEqual((try learned(null, a, near)).facts.?.rows, (try learned(&tr, a, far_single)).facts.?.rows);

        const far_glob = try read.describe(&tr, a, t.allocator, null, glob_signed);
        try t.expectEqual(@as(usize, 1), far_glob.paths.len);
        try t.expectEqualStrings(https_clean, far_glob.paths[0]);
        const p = plan(8);
        const want: Dump = try .all(a, null, near, p);
        const got: Dump = try .all(a, &tr, far_glob, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expectEqual(@as(u32, 0), fake.suffix_rejections);
    }

    // 2. Literal `?` in `az://` blob names opens the exact blob rather than truncating to a decoy blob,
    //    and an inline SAS after a literal `?` still authenticates and is stripped from the public name.
    {
        var fake: FakeAzure = undefined;
        try fake.start(t.allocator);
        defer fake.deinit();
        try fake.putBlob("ctr", "report", decoy_bytes, null);
        try fake.putBlob("ctr", "report?v2.parquet", target_bytes, null);
        try fake.putBlob("ctr", "report?version=2.parquet", target_bytes, null);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        const anon_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct", "AZURE_STORAGE_ANONYMOUS=1" };
        var anon_tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &anon_lines } } };
        defer anon_tr.deinit();

        const near = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
        const near_rows = (try learned(null, a, near)).facts.?.rows;
        const want: Dump = try .all(a, null, near, plan(8));

        for ([_][]const u8{ "az://ctr/report?v2.parquet", "az://ctr/report?version=2.parquet" }) |az_q| {
            const far = try read.describe(&anon_tr, a, t.allocator, null, az_q);
            try t.expectEqualStrings(az_q, far.name);
            try t.expectEqual(near_rows, (try learned(&anon_tr, a, far)).facts.?.rows);
            const got: Dump = try .all(a, &anon_tr, far, plan(8));
            try t.expectEqualStrings(want.text.items, got.text.items);
        }

        // With SAS auth enabled, `az://ctr/report?v2.parquet?<sas>` strips only the SAS and opens `report?v2.parquet`.
        fake.auth_mode = .sas;
        fake.expected_sas = sas;
        const sas_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
        var sas_tr: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &sas_lines } } };
        defer sas_tr.deinit();
        const az_both = try std.fmt.allocPrint(a, "az://ctr/report?v2.parquet?{s}", .{sas});
        const far_sas = try read.describe(&sas_tr, a, t.allocator, null, az_both);
        // Generous hiding cuts `Source.name` at the first `?` when `sig=` follows; `paths[0]` keeps the clean blob path.
        try t.expectEqualStrings("az://ctr/report", far_sas.name);
        try t.expectEqualStrings("az://ctr/report?v2.parquet", far_sas.paths[0]);
        try t.expectEqual(near_rows, (try learned(&sas_tr, a, far_sas)).facts.?.rows);
        const got_sas: Dump = try .all(a, &sas_tr, far_sas, plan(8));
        try t.expectEqualStrings(want.text.items, got_sas.text.items);

        // 2b. Damaged SAS queries (all five forms) are refused with DamagedAzureSas with zero requests to Azure,
        //     and hidden by publicName, SQL diagnostics, and engine Explain (each prints the clean prefix, never marker).
        const dmg_marker = "DAMAGED_SAS_MARKER_991";
        const dmg_clean = "az://ctr/f.parquet";
        const damaged_forms = [_][]const u8{
            dmg_clean ++ "?sv=2023-11-03/bad&sig=" ++ dmg_marker,
            dmg_clean ++ "?sv=2023-11-03&sig=" ++ dmg_marker ++ "&",
            dmg_clean ++ "?sv=2023-11-03&&sig=" ++ dmg_marker,
            dmg_clean ++ "?sv=2023-11-03&sp=&sig=" ++ dmg_marker,
            dmg_clean ++ "?sig=" ++ dmg_marker,
        };
        var said: frontend.Said = .{};

        const heads0 = fake.heads;
        const gets0 = fake.gets;
        const lists0 = fake.lists;
        for (damaged_forms) |bad_url| {
            try t.expectEqualStrings(dmg_clean, azure.Object.publicName(bad_url));
            try t.expectError(error.DamagedAzureSas, read.describe(&sas_tr, a, t.allocator, null, bad_url));

            var q_bad: query.Query = undefined;
            const sql_open = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{bad_url});
            var diag: Diag = .{};
            try t.expectError(error.DamagedAzureSas, q_bad.init(t.allocator, sql_open, .{ .workers = 1 }, &sas_tr, &diag));
            said.len = 0;
            frontend.queryError(said.report(), error.DamagedAzureSas, &diag);
            try t.expect(std.mem.indexOf(u8, said.text(), "damaged Azure SAS") != null);
            try t.expect(std.mem.indexOf(u8, said.text(), dmg_marker) == null);

            // Engine Explain prints the publicName (clean address), never the marker.
            var exp_aw: std.Io.Writer.Allocating = .init(t.allocator);
            defer exp_aw.deinit();
            var dummy_progs: @import("../meaning/programs.zig").Programs = .{ .arena = a, .parse = undefined, .diag = null };
            const explain: query.Explain = .{ .out = &exp_aw.writer, .programs = &dummy_progs };
            const rels = [_]C.Bound.Relation{.{
                .inputs = &.{},
                .schema = &.{},
                .does = .{ .source = .{ .id = .of(0), .columns = &.{} } },
            }};
            const srcs = [_]C.Source{.{ .name = azure.Object.publicName(bad_url), .schema = &.{} }};
            try explain.meaning(.{
                .sources = &srcs,
                .relations = &rels,
                .evaluator = .{ .ctx = undefined, .evaluate = undefined },
                .root = .of(0),
            });
            try t.expect(std.mem.indexOf(u8, exp_aw.written(), dmg_clean) != null);
            try t.expect(std.mem.indexOf(u8, exp_aw.written(), dmg_marker) == null);
        }
        try t.expectEqual(heads0, fake.heads);
        try t.expectEqual(gets0, fake.gets);
        try t.expectEqual(lists0, fake.lists);
    }

    // 3. Blob replaced between HEAD and the first GET fails with SourceChanged, whether the replacement is smaller (416)
    //    or same size (206 with mismatched ETag).
    const same_size_alt = try a.dupe(u8, target_bytes);
    same_size_alt[0] ^= 0xff;
    for ([_][]const u8{ decoy_bytes, same_size_alt }) |replacement| {
        {
            var f: Fixture = undefined;
            try f.start();
            defer f.deinit();
            f.transport.tail = 64 << 10;
            f.server.replace_after_head = .{
                .container = "ctr",
                .name = "obj",
                .data = replacement,
                .etag = "\"0xREPLACED_AFTER_HEAD\"",
            };

            try t.expectError(error.SourceChanged, read.describe(&f.transport, a, t.allocator, &f.endings, az_url));
            try t.expectEqual(@as(u32, 1), f.server.heads);
            try t.expectEqual(@as(u32, 1), f.server.gets);
            try t.expectEqual(@as(u32, 0), f.server.suffix_rejections);
        }
    }

    // 4. Snapshot and versionid query parameters on `https://` are forwarded and signed with key, token, and SAS
    //    (reading the snapshot/version blob rather than the current blob).
    {
        var fake: FakeAzure = undefined;
        try fake.start(t.allocator);
        defer fake.deinit();
        fake.account = "testacct";

        const snap_ts = "2026-01-01T00:00:00.0000000Z";
        const ver_ts = "2026-01-02T00:00:00.0000000Z";
        // Current blob is `target_bytes` (bloom_keys), while snapshot/versionid hold `decoy_bytes` (dict_index_ok).
        try fake.putBlob("ctr", "dir/plain.parquet", target_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap_ts, decoy_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?versionid=" ++ ver_ts, decoy_bytes, null);

        const near_snap = try learned(null, a, try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/dict_index_ok.parquet"));
        const near_cur = try learned(null, a, try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet"));
        try t.expect(near_snap.facts.?.rows != near_cur.facts.?.rows);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        const snap_url = "https://testacct.blob.core.windows.net/ctr/dir/plain.parquet?snapshot=" ++ snap_ts;
        const ver_url = "https://testacct.blob.core.windows.net/ctr/dir/plain.parquet?versionid=" ++ ver_ts;

        // SharedKey
        fake.auth_mode = .shared_key;
        fake.expected_shared_key = "dGVzdGtleQ==";
        {
            const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct", "AZURE_STORAGE_KEY=dGVzdGtleQ==" };
            var tr_s: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &lines } } };
            defer tr_s.deinit();
            const far_s = try learned(&tr_s, a, try read.describe(&tr_s, a, t.allocator, null, snap_url));
            try t.expectEqual(near_snap.facts.?.rows, far_s.facts.?.rows);

            var tr_v: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &lines } } };
            defer tr_v.deinit();
            const far_v = try learned(&tr_v, a, try read.describe(&tr_v, a, t.allocator, null, ver_url));
            try t.expectEqual(near_snap.facts.?.rows, far_v.facts.?.rows);
        }

        // Bearer token
        fake.auth_mode = .bearer;
        fake.expected_bearer = "engine-snap-bearer";
        {
            const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct", "AZURE_STORAGE_ACCESS_TOKEN=engine-snap-bearer" };
            var tr_s: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &lines } } };
            defer tr_s.deinit();
            const far_s = try learned(&tr_s, a, try read.describe(&tr_s, a, t.allocator, null, snap_url));
            try t.expectEqual(near_snap.facts.?.rows, far_s.facts.?.rows);
        }

        // Inline SAS alongside snapshot=
        fake.auth_mode = .sas;
        fake.expected_sas = sas;
        {
            const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
            var tr_s: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &lines } } };
            defer tr_s.deinit();
            const snap_sas_url = try std.fmt.allocPrint(a, "{s}&{s}", .{ snap_url, sas });
            const far_s = try learned(&tr_s, a, try read.describe(&tr_s, a, t.allocator, null, snap_sas_url));
            try t.expectEqual(near_snap.facts.?.rows, far_s.facts.?.rows);
        }
    }
}

fn makeKvParquet(a: std.mem.Allocator, key: i64, val: i64, pad_bytes: usize) ![]u8 {
    const schema_mod = @import("../../core/schema.zig");
    const thrift = @import("../../core/thrift.zig");
    const encoder = @import("../../core/writer/encoder.zig");

    const k_elem: schema_mod.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "k",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const v_elem: schema_mod.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const pad_elem: schema_mod.SchemaElement = .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "pad",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var root = k_elem;
    root.type = null;
    root.repetition_type = null;
    root.name = "root";
    root.num_children = if (pad_bytes > 0) 3 else 2;

    var meta: schema_mod.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 1,
        .row_groups = .empty,
        .created_by = null,
    };
    try meta.schema.append(a, root);
    try meta.schema.append(a, k_elem);
    try meta.schema.append(a, v_elem);
    if (pad_bytes > 0) try meta.schema.append(a, pad_elem);

    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "PAR1");

    const ks = [_]i64{key};
    const vs = [_]i64{val};
    const k_enc = try encoder.encodeColumn(a, .{
        .values = .{ .i64 = .{ .values = &ks } },
        .schema_elem = &k_elem,
        .path_in_schema = &.{"k"},
        .codec = .UNCOMPRESSED,
    });
    const v_enc = try encoder.encodeColumn(a, .{
        .values = .{ .i64 = .{ .values = &vs } },
        .schema_elem = &v_elem,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
    });

    var rg: schema_mod.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 1 };

    const k_off = out.items.len;
    try out.appendSlice(a, k_enc.bytes);
    var k_cm = k_enc.meta;
    k_cm.path_in_schema = .empty;
    try k_cm.path_in_schema.append(a, "k");
    k_cm.data_page_offset += @intCast(k_off);
    try rg.columns.append(a, .{ .file_path = null, .file_offset = k_cm.data_page_offset, .meta_data = k_cm });
    rg.total_byte_size += k_cm.total_uncompressed_size;

    const v_off = out.items.len;
    try out.appendSlice(a, v_enc.bytes);
    var v_cm = v_enc.meta;
    v_cm.path_in_schema = .empty;
    try v_cm.path_in_schema.append(a, "v");
    v_cm.data_page_offset += @intCast(v_off);
    try rg.columns.append(a, .{ .file_path = null, .file_offset = v_cm.data_page_offset, .meta_data = v_cm });
    rg.total_byte_size += v_cm.total_uncompressed_size;

    if (pad_bytes > 0) {
        const pad = try a.alloc(u8, pad_bytes);
        @memset(pad, 'p');
        const pads = [_][]const u8{pad};
        const p_enc = try encoder.encodeColumn(a, .{
            .values = .{ .string = .{ .values = &pads } },
            .schema_elem = &pad_elem,
            .path_in_schema = &.{"pad"},
            .codec = .UNCOMPRESSED,
            .dictionary_bloom = false,
        });
        const p_off = out.items.len;
        try out.appendSlice(a, p_enc.bytes);
        var p_cm = p_enc.meta;
        p_cm.path_in_schema = .empty;
        try p_cm.path_in_schema.append(a, "pad");
        p_cm.data_page_offset += @intCast(p_off);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = p_cm.data_page_offset, .meta_data = p_cm });
        rg.total_byte_size += p_cm.total_uncompressed_size;
    }

    try meta.row_groups.append(a, rg);
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    try out.appendSlice(a, footer.bytes());
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(footer.bytes().len), .little);
    try out.appendSlice(a, &len_buf);
    try out.appendSlice(a, "PAR1");
    return out.items;
}

fn runEngineJsonl(a: std.mem.Allocator, tr: *read.Transport, sql: []const u8, leak_marker: ?[]const u8) ![]u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 2, .memory = 64 << 20 }, tr, null);
    defer q.deinit();
    if (leak_marker) |marker| {
        var exp_aw: std.Io.Writer.Allocating = .init(t.allocator);
        defer exp_aw.deinit();
        const explain: query.Explain = .{ .out = &exp_aw.writer, .programs = &q.programs };
        try explain.meaning(q.bound);
        try explain.planned(q.plan);
        try t.expect(std.mem.indexOf(u8, exp_aw.written(), marker) == null);
    }
    var out_aw: std.Io.Writer.Allocating = .init(t.allocator);
    defer out_aw.deinit();
    var sink = query.jsonl.Sink.init(q.schema(), &out_aw.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    if (leak_marker) |marker| try t.expect(std.mem.indexOf(u8, out_aw.written(), marker) == null);
    return a.dupe(u8, out_aw.written());
}

test "engine azure: same-blob snapshots and current version do not collide across JOIN, UNION ALL, reopen, and footer cache" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const snap1_ts = "2026-01-01T00:00:00.0000000Z";
    const snap2_ts = "2026-01-02T00:00:00.0000000Z";
    const marker = "MULTI_SNAP_SAS_MARKER";
    const sas = "sv=2023-11-03&sp=rl&spr=https,http&sig=" ++ marker;
    const base = "https://exampleaccount.blob.core.windows.net/ctr/dir/plain.parquet";

    // Small blobs, which come whole with their footers, and some of more than 2 MiB.
    for ([_]usize{ 0, 2_200_000 }) |pad_bytes| {
        const cur_bytes = try makeKvParquet(a, 1, 1, pad_bytes);
        const snap1_bytes = try makeKvParquet(a, 1, 7, pad_bytes);
        const snap2_bytes = try makeKvParquet(a, 1, 13, pad_bytes);
        if (pad_bytes > 0) try t.expect(cur_bytes.len > (2 << 20));

        var fake: FakeAzure = undefined;
        try fake.start(t.allocator);
        defer fake.deinit();
        fake.account = "exampleaccount";
        try fake.putBlob("ctr", "dir/plain.parquet", cur_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap1_ts, snap1_bytes, null);
        try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap2_ts, snap2_bytes, null);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);

        const AuthCase = struct { use_sas: bool, room: usize };
        for ([_]AuthCase{
            .{ .use_sas = true, .room = 16 << 20 },
            .{ .use_sas = false, .room = 16 << 20 },
            // Nothing is kept, so every footer is asked for twice.
            .{ .use_sas = true, .room = 0 },
            .{ .use_sas = false, .room = 0 },
        }) |ac| {
            const cur_url = if (ac.use_sas)
                try std.fmt.allocPrint(a, "{s}?{s}", .{ base, sas })
            else
                base;
            const snap1_url = if (ac.use_sas)
                try std.fmt.allocPrint(a, "{s}?snapshot={s}&{s}", .{ base, snap1_ts, sas })
            else
                try std.fmt.allocPrint(a, "{s}?snapshot={s}", .{ base, snap1_ts });
            const snap2_url = if (ac.use_sas)
                try std.fmt.allocPrint(a, "{s}?snapshot={s}&{s}", .{ base, snap2_ts, sas })
            else
                try std.fmt.allocPrint(a, "{s}?snapshot={s}", .{ base, snap2_ts });

            if (ac.use_sas) {
                fake.auth_mode = .sas;
                fake.expected_sas = sas;
            } else {
                fake.auth_mode = .shared_key;
                fake.expected_shared_key = "dGVzdGtleQ==";
            }
            const sas_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
            const key_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount", "AZURE_STORAGE_KEY=dGVzdGtleQ==" };
            var tr: read.Transport = .{
                .gpa = t.allocator,
                .io = t.io,
                .env = .{ .block = .{ .slice = if (ac.use_sas) &sas_env else &key_env } },
                .room = ac.room,
            };
            defer tr.deinit();

            const check_marker: ?[]const u8 = if (ac.use_sas) marker else null;

            // 1. snap1 JOIN cur (both FROM orders)
            const q_s1_cur = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap1_url, cur_url });
            try t.expectEqualStrings("{\"a\":7,\"b\":1}\n", try runEngineJsonl(a, &tr, q_s1_cur, check_marker));

            const q_cur_s1 = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ cur_url, snap1_url });
            try t.expectEqualStrings("{\"a\":1,\"b\":7}\n", try runEngineJsonl(a, &tr, q_cur_s1, check_marker));

            // 2. snap1 JOIN snap2 (both FROM orders)
            const q_s1_s2 = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap1_url, snap2_url });
            try t.expectEqualStrings("{\"a\":7,\"b\":13}\n", try runEngineJsonl(a, &tr, q_s1_s2, check_marker));

            const q_s2_s1 = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap2_url, snap1_url });
            try t.expectEqualStrings("{\"a\":13,\"b\":7}\n", try runEngineJsonl(a, &tr, q_s2_s1, check_marker));

            // 3. UNION ALL of snap1 + cur, and snap1 + snap2
            const q_u_cur = try std.fmt.allocPrint(a, "SELECT sum(v) AS s FROM (SELECT v FROM '{s}' UNION ALL SELECT v FROM '{s}')", .{ snap1_url, cur_url });
            try t.expectEqualStrings("{\"s\":8}\n", try runEngineJsonl(a, &tr, q_u_cur, check_marker));

            const q_u_s2 = try std.fmt.allocPrint(a, "SELECT sum(v) AS s FROM (SELECT v FROM '{s}' UNION ALL SELECT v FROM '{s}')", .{ snap1_url, snap2_url });
            try t.expectEqualStrings("{\"s\":20}\n", try runEngineJsonl(a, &tr, q_u_s2, check_marker));
        }

        // 4. Two versions of the same blob happen to share an ETag. What is kept of one isn't the other's.
        if (pad_bytes > 0) {
            const ver1_ts = "2026-01-03T00:00:00.0000000Z";
            try fake.putBlob("ctr", "dir/plain.parquet", cur_bytes, "\"0xSHARED_ETAG\"");
            try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap1_ts, snap1_bytes, "\"0xSHARED_ETAG\"");
            try fake.putBlob("ctr", "dir/plain.parquet?versionid=" ++ ver1_ts, snap2_bytes, "\"0xSHARED_ETAG\"");
            fake.auth_mode = .sas;
            fake.expected_sas = sas;
            const sas_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
            var mc: @import("../../io/meta_cache.zig").MetaCache = .init(t.allocator, 16 << 20);
            defer mc.deinit();
            var tr: read.Transport = .{
                .gpa = t.allocator,
                .io = t.io,
                .env = .{ .block = .{ .slice = &sas_env } },
                .known = &mc,
            };
            defer tr.deinit();

            const cur_url = try std.fmt.allocPrint(a, "{s}?{s}", .{ base, sas });
            const snap1_url = try std.fmt.allocPrint(a, "{s}?snapshot={s}&{s}", .{ base, snap1_ts, sas });
            const ver1_url = try std.fmt.allocPrint(a, "{s}?versionid={s}&{s}", .{ base, ver1_ts, sas });
            const only_1 = try std.fmt.allocPrint(a, "SELECT v FROM '{s}' WHERE v = 1", .{cur_url});
            try t.expectEqualStrings("{\"v\":1}\n", try runEngineJsonl(a, &tr, only_1, marker));
            const only_7 = try std.fmt.allocPrint(a, "SELECT v FROM '{s}' WHERE v = 7", .{snap1_url});
            try t.expectEqualStrings("{\"v\":7}\n", try runEngineJsonl(a, &tr, only_7, marker));
            const only_13 = try std.fmt.allocPrint(a, "SELECT v FROM '{s}' WHERE v = 13", .{ver1_url});
            try t.expectEqualStrings("{\"v\":13}\n", try runEngineJsonl(a, &tr, only_13, marker));
            try t.expectEqual(@as(usize, 3), mc.by_key.count());
            const q_same_etag = try std.fmt.allocPrint(a, "SELECT a.v AS a, b.v AS b FROM '{s}' a JOIN '{s}' b ON a.k = b.k", .{ snap1_url, cur_url });
            try t.expectEqualStrings("{\"a\":7,\"b\":1}\n", try runEngineJsonl(a, &tr, q_same_etag, marker));

            // Formatting or JSON-stringifying a store.Address always writes only the secret-free public face.
            const store_mod = @import("object.zig");
            const addr = store_mod.Address.of(snap1_url);
            const formatted = try std.fmt.allocPrint(a, "{f}", .{addr});
            try t.expectEqualStrings(base, formatted);
            try t.expect(std.mem.indexOf(u8, formatted, marker) == null);
            const jsoned = try std.json.Stringify.valueAlloc(a, addr, .{});
            try t.expectEqualStrings("\"" ++ base ++ "\"", jsoned);
            try t.expect(std.mem.indexOf(u8, jsoned, marker) == null);
        }
    }
}

test "engine azure: a copy is the same file with little memory, with its Bloom filters" {
    const same = @import("copies_tests.zig").sameWithFixedSizes;
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    try t.expectEqual(16, try same(&f.transport, az_url, f.bytes));
    // INT96 is only ever copied. INT64 has no room for the nanoseconds up to year 9999, which this has.
    var times: Fixture = undefined;
    try times.serve("ci/fixtures/parquet/int96_from_spark.parquet");
    defer times.deinit();
    try t.expectEqual(0, try same(&times.transport, az_url, times.bytes));
}

test "engine azure: a row group that is too large to copy is refused, whatever the workers do" {
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/mixed_text_join.parquet");
    defer f.deinit();
    try @import("copies_tests.zig").copiedOrRefused(&f.transport, az_url, f.bytes, 751_162);
}

test "engine azure: any ETag or none will do, no request asks for a version, and local files may be in the list" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const date = "Tue, 22 Dec 2026 10:00:00 GMT";
    const file = "ci/fixtures/parquet/bloom_keys.parquet";
    const near = try Dump.all(a, null, try read.describe(null, a, t.allocator, null, file), plan(8));
    const twice = try std.mem.concat(a, u8, &.{ near.text.items, near.text.items });
    for ([_]struct { tag: []const u8 = "\"unused\"", modified: ?[]const u8 = null }{
        .{ .tag = "0x8D1" },
        .{ .tag = "W/\"0x8D1\"" },
        .{ .modified = date },
        .{ .modified = "" },
    }) |case| {
        errdefer std.debug.print("{s} {s}\n", .{ case.tag, case.modified orelse "tagged" });
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        try f.server.putBlob("ctr", "obj", f.bytes, case.tag);
        f.server.untagged = case.modified;
        const src = try read.describeMany(&f.transport, a, t.allocator, &f.endings, &.{ az_url, file }, .{}, null);
        // None of these is a strong tag, and one such file is enough.
        try t.expect(src.remote and src.replayable and !src.canReplayPinned());
        try t.expectEqualStrings(twice, (try Dump.all(a, &f.transport, src, plan(8))).text.items);
        try t.expectEqual(0, f.server.if_matches);
        // Another length is another version whatever the store says of it.
        try f.server.putBlob("ctr", "obj", f.bytes[1..], if (case.modified == null) "0x8D2" else null);
        try t.expectError(error.SourceChanged, Dump.all(a, &f.transport, src, plan(8)));
    }
}

test "engine azure: a footer is known only as long as its blob has the same length and the same strong ETag" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.start();
    defer f.deinit();
    var cache: @import("../../io/meta_cache.zig").MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    f.transport.tail = 8;
    const other = try fs.readFile(a, "ci/fixtures/parquet/count_certificate_plain.parquet");
    for ([_][2][]const u8{ .{ "\"a\"", "\"a\"" }, .{ "\"a\"", "W/\"a\"" }, .{ "\"a\"", "a" }, .{ "W/\"a\"", "W/\"a\"" }, .{ "*", "*" } }) |tags| {
        errdefer std.debug.print("{s} then {s}\n", .{ tags[0], tags[1] });
        for ([_][]const u8{ f.bytes, other }, tags) |bytes, tag| {
            try f.server.putBlob("ctr", "obj", bytes, tag);
            const src = try read.describe(&f.transport, a, t.allocator, null, az_url);
            const facts = (try read.learn(&f.transport, a, t.allocator, src, &.{.of(0)}, null)).facts.?;
            const meta = try @import("../../core/parquet/metadata.zig").open(a, bytes);
            try t.expectEqual(@as(usize, @intCast(meta.num_rows)), facts.rows.?);
        }
    }
    // Nor may the tag turn into a lesser one between the request for the length and the one for the bytes.
    for ([_][]const u8{ "a", "W/\"a\"" }) |later| {
        try f.server.putBlob("ctr", "obj", f.bytes, "\"a\"");
        f.server.replace_after_head = .{ .container = "ctr", .name = "obj", .data = f.bytes, .etag = later };
        try t.expectError(error.SourceChanged, read.describe(&f.transport, a, t.allocator, null, az_url));
    }
}

test "engine azure: IMDS Managed Identity token exchange and caching across queries" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = t.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try fs.readFile(a, "ci/fixtures/parquet/bloom_keys.parquet");
    var fake: FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "imds-cached-bearer-token";
    fake.imds_token = "imds-cached-bearer-token";
    try fake.putBlob("ctr", "f.parquet", pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const imds = try std.fmt.allocPrintSentinel(a, "AZURE_IMDS_ENDPOINT=http://127.0.0.1:{d}/metadata/identity/oauth2/token", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        imds,
        "AZURE_STORAGE_ACCOUNT=testacct",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };

    for (0..2) |_| {
        var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
        defer tr.deinit();
        var q: query.Query = undefined;
        var dg: Diag = .{};
        try q.init(gpa, "SELECT count(*) AS n FROM 'az://ctr/f.parquet'", .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(gpa);
        defer aw.deinit();
        var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
        _ = try q.run(gpa, sink.sink());
        try t.expectEqualStrings("{\"n\":4000}\n", aw.written());
    }
    // Cached process-wide: two full queries hit IMDS only once.
    try t.expectEqual(@as(u32, 1), fake.imds_calls);
}

test "engine azure: retries 503 ServerBusy, maps BlobNotFound, and redacts Azure secrets" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const s3 = @import("../../io/s3.zig");
    const gpa = t.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try fs.readFile(a, "ci/fixtures/parquet/bloom_keys.parquet");
    var fake: FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "super-secret-azure-token-999";
    try fake.putBlob("ctr", "ok.parquet", pq, null);
    fake.fail_next_status = 503;
    fake.fail_next_code = "ServerBusy";
    fake.fail_next_count = 1;

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=super-secret-azure-token-999",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };

    // Transient 503 ServerBusy is retried automatically and succeeds.
    {
        var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
        defer tr.deinit();
        var q: query.Query = undefined;
        var dg: Diag = .{};
        try q.init(gpa, "SELECT count(*) AS n FROM 'az://ctr/ok.parquet'", .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(gpa);
        defer aw.deinit();
        var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
        _ = try q.run(gpa, sink.sink());
        try t.expectEqualStrings("{\"n\":4000}\n", aw.written());
    }

    // Missing blob maps Azure `BlobNotFound` to `error.NoSuchKey` and formats `az://` diagnostic.
    {
        var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
        defer tr.deinit();
        var q: query.Query = undefined;
        var dg: Diag = .{};
        try t.expectError(error.NoSuchKey, q.init(gpa, "SELECT count(*) AS n FROM 'az://ctr/missing.parquet'", .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg));
        try t.expect(dg.detail == .s3_request);
        const formatted = try std.fmt.allocPrint(a, "{f}", .{dg.detail.s3_request});
        try t.expect(std.mem.indexOf(u8, formatted, "az://ctr/missing.parquet") != null);
        try t.expect(std.mem.indexOf(u8, formatted, "BlobNotFound") != null);
    }

    // Verify secret redaction in `s3.refusal` for Azure Bearer tokens and SAS signatures.
    const url = try s3.Url.parse("az://ctr/secret.parquet");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, url);
    const r = s3.refusal(.GetObject, "ctr", "secret.parquet", .{
        .status = 403,
        .headers = &.{.{ .name = "x-ms-error-code", .value = "AuthenticationFailed" }},
        .body = "<Error><Code>AuthenticationFailed</Code><Message>bad Bearer super-secret-azure-token-999 sig=mysecret</Message></Error>",
    }, creds);
    try t.expectEqual(error.AccessDenied, r.err);
    try t.expect(std.mem.indexOf(u8, r.failure.message.get(), "super-secret-azure-token-999") == null);
    try t.expect(std.mem.indexOf(u8, r.failure.message.get(), "mysecret") == null);
}

fn expectNoSigPiece(output: []const u8, sig: []const u8) !void {
    try t.expect(std.mem.indexOf(u8, output, sig) == null);
    var slash_it = std.mem.splitScalar(u8, sig, '/');
    while (slash_it.next()) |piece| {
        if (piece.len < 3) continue;
        try t.expect(std.mem.indexOf(u8, output, piece) == null);
    }
}

test "engine azure: SAS with literal slash in sig opens across schemes and operations without leaking pieces" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const s3 = @import("../../io/s3.zig");
    const MetaCache = @import("../../io/meta_cache.zig").MetaCache;
    const update = @import("../update.zig");
    const admit = @import("../meaning/admit.zig");
    const gpa = t.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try fs.readFile(a, "ci/fixtures/parquet/nullable_mix.parquet");
    var fake: FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .sas;
    try fake.putBlob("ctr", "a.parquet", pq, "\"etag-a\"");
    try fake.putBlob("ctr", "b.parquet", pq, "\"etag-b\"");
    try fake.putBlob("ctr", "dir/p1.parquet", pq, "\"etag-p1\"");
    try fake.putBlob("ctr", "dir/p2.parquet", pq, "\"etag-p2\"");
    try fake.putBlob("ctr", "q?sv=1/f.parquet", pq, "\"etag-qf\"");
    try fake.putBlob("ctr", "a?b.parquet", pq, "\"etag-ab\"");

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const anon_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct", "AZURE_STORAGE_ANONYMOUS=1" };
    const anon_env: std.process.Environ = .{ .block = .{ .slice = &anon_lines } };

    const sigs = [_][]const u8{
        "Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=",
        "Hd4/vTnYq/Wm9RzKc/Pf6LsXb/Gj2QtNe8/UwBoZaVE=",
        "/Zp5RxCvLm7TqWnYd3KsHfBg8JtPzUeNoAwXiQr6MbE=",
        "Vb3NkTz//Rq8WxYmLd5PsCf/HgJt7UeZoAaQwKi2M/E=",
        "T9+kVz/Wq2%2BRmXp%2FYd7LnCs5/HfGbJt8+UeZoAwQi1E=",
    };
    const bases = [_][]const u8{
        "https://testacct.blob.core.windows.net/ctr/a.parquet",
        "az://ctr/a.parquet",
        "abfss://ctr@testacct.dfs.core.windows.net/a.parquet",
    };
    const glob_bases = [_][]const u8{
        "https://testacct.blob.core.windows.net/ctr/dir/*.parquet",
        "az://ctr/dir/*.parquet",
        "abfss://ctr@testacct.dfs.core.windows.net/dir/*.parquet",
    };

    var cache: MetaCache = .init(gpa, 8 << 20);
    defer cache.deinit();

    for (sigs, 0..) |sig, si| {
        const sas = try std.fmt.allocPrint(a, "sv=2023-11-03&sp=r&sig={s}", .{sig});
        fake.expected_sas = sas;

        // 1. Plain read, unaliased table qualification (`SELECT a.id`), Explain JSON, and remoteFooter (`schema`)
        //    across https://, az://, and abfss://.
        for (bases) |base| {
            const url = try std.fmt.allocPrint(a, "{s}?{s}", .{ base, sas });
            var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env, .known = &cache };
            defer tr.deinit();
            var q: query.Query = undefined;
            var dg: Diag = .{};
            const sql = try std.fmt.allocPrint(a, "SELECT count(a.id) AS n FROM '{s}'", .{url});
            try q.init(gpa, sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
            defer q.deinit();

            var aw: std.Io.Writer.Allocating = .init(gpa);
            defer aw.deinit();
            var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(gpa, sink.sink());
            try t.expectEqualStrings("{\"n\":6}\n", aw.written());

            // Explain JSON must show the clean address and zero pieces of `sig`.
            var exp_aw: std.Io.Writer.Allocating = .init(gpa);
            defer exp_aw.deinit();
            const explain: query.Explain = .{ .out = &exp_aw.writer, .programs = &q.programs, .held = q.keeps() };
            try explain.json(gpa, q.plan);
            try t.expect(std.mem.indexOf(u8, exp_aw.written(), base) != null);
            try expectNoSigPiece(exp_aw.written(), sig);

            // `schema` footer path (`read.remoteFooter`) opens with slash-in-sig SAS.
            var foot_arena = std.heap.ArenaAllocator.init(gpa);
            defer foot_arena.deinit();
            const meta = try read.remoteFooter(&tr, foot_arena.allocator(), url);
            try t.expectEqual(@as(i64, 6), meta.num_rows);
        }

        // 2. Glob across https://, az://, and abfss://.
        for (glob_bases) |gbase| {
            const gurl = try std.fmt.allocPrint(a, "{s}?{s}", .{ gbase, sas });
            var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
            defer tr.deinit();
            var q: query.Query = undefined;
            var dg: Diag = .{};
            const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{gurl});
            try q.init(gpa, sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(gpa);
            defer aw.deinit();
            var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(gpa, sink.sink());
            try t.expectEqualStrings("{\"n\":12}\n", aw.written());
            try expectNoSigPiece(q.bound.sources[0].name, sig);
            for (q.bound.sources[0].paths) |p| try expectNoSigPiece(p, sig);
        }

        // 3. Unaliased JOIN succeeds AND unaliased AmbiguousColumn names `a.id` / `b.id`, never a piece of `sig`.
        {
            const url_a = try std.fmt.allocPrint(a, "https://testacct.blob.core.windows.net/ctr/a.parquet?{s}", .{sas});
            const url_b = try std.fmt.allocPrint(a, "az://ctr/b.parquet?{s}", .{sas});
            var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
            defer tr.deinit();

            var q_join: query.Query = undefined;
            var dg_join: Diag = .{};
            const join_sql = try std.fmt.allocPrint(
                a,
                "SELECT count(*) AS n FROM '{s}' JOIN '{s}' ON a.id = b.id",
                .{ url_a, url_b },
            );
            try q_join.init(gpa, join_sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg_join);
            defer q_join.deinit();
            var aw: std.Io.Writer.Allocating = .init(gpa);
            defer aw.deinit();
            var sink = query.jsonl.Sink.init(q_join.schema(), &aw.writer, null);
            _ = try q_join.run(gpa, sink.sink());
            try t.expectEqualStrings("{\"n\":6}\n", aw.written());

            var q_amb: query.Query = undefined;
            var dg_amb: Diag = .{};
            const amb_sql = try std.fmt.allocPrint(
                a,
                "SELECT id FROM '{s}' JOIN '{s}' ON a.id = b.id",
                .{ url_a, url_b },
            );
            try t.expectError(
                error.AmbiguousColumn,
                q_amb.init(gpa, amb_sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg_amb),
            );
            var said: frontend.Said = .{};
            frontend.queryError(said.report(), error.AmbiguousColumn, &dg_amb);
            try t.expect(std.mem.indexOf(u8, said.text(), "a.id") != null);
            try t.expect(std.mem.indexOf(u8, said.text(), "b.id") != null);
            try expectNoSigPiece(said.text(), sig);
        }

        // 4. `az://` blobs with literal `?` keep their table names (`f` and `"a?b"`) with `/` SAS, `%2F` SAS, and
        //    without a key, while hiding the SAS in `Source.name` and diagnostics.
        if (si == 0) {
            const pct_sas = "sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv%2FNy8LhGcTf5JsQw2BkUeAzVoIxMrE%3D";
            for ([_]struct { blob: []const u8, table: []const u8 }{
                .{ .blob = "q?sv=1/f.parquet", .table = "f" },
                .{ .blob = "a?b.parquet", .table = "\"a?b\"" },
            }) |qcase| {
                // Without a key (anonymous).
                fake.auth_mode = .any;
                {
                    var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = anon_env };
                    defer tr.deinit();
                    var q: query.Query = undefined;
                    var dg: Diag = .{};
                    const sql = try std.fmt.allocPrint(
                        a,
                        "SELECT count({s}.id) AS n FROM 'az://ctr/{s}'",
                        .{ qcase.table, qcase.blob },
                    );
                    try q.init(gpa, sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
                    defer q.deinit();
                    var aw: std.Io.Writer.Allocating = .init(gpa);
                    defer aw.deinit();
                    var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
                    _ = try q.run(gpa, sink.sink());
                    try t.expectEqualStrings("{\"n\":6}\n", aw.written());
                }
                // With `%2F` and with literal `/` SAS.
                fake.auth_mode = .sas;
                for ([_][]const u8{ pct_sas, sas }) |key_qs| {
                    fake.expected_sas = key_qs;
                    var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
                    defer tr.deinit();
                    var q: query.Query = undefined;
                    var dg: Diag = .{};
                    const sql = try std.fmt.allocPrint(
                        a,
                        "SELECT count({s}.id) AS n FROM 'az://ctr/{s}?{s}'",
                        .{ qcase.table, qcase.blob, key_qs },
                    );
                    try q.init(gpa, sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg);
                    defer q.deinit();
                    var aw: std.Io.Writer.Allocating = .init(gpa);
                    defer aw.deinit();
                    var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
                    _ = try q.run(gpa, sink.sink());
                    try t.expectEqualStrings("{\"n\":6}\n", aw.written());
                    try expectNoSigPiece(q.bound.sources[0].name, sig);
                    try expectNoSigPiece(q.bound.sources[0].paths[0], sig);
                }
            }
            fake.expected_sas = sas;

            // Damaged slash keys (cut after first `/`, or `/f.parquet` behind the key) are refused with
            // DamagedAzureSas with zero requests to Azure and zero leaked pieces.
            const heads0 = fake.heads;
            const gets0 = fake.gets;
            for ([_][]const u8{
                "https://testacct.blob.core.windows.net/ctr/a.parquet?sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv/",
                "https://testacct.blob.core.windows.net/ctr/a.parquet?sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv/Ny8Lh",
                "https://testacct.blob.core.windows.net/ctr/a.parquet" ++
                    "?sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/f.parquet",
                "az://ctr/a.parquet?sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=/f.parquet",
            }) |dmg_url| {
                var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
                defer tr.deinit();
                var q_dmg: query.Query = undefined;
                var dg_dmg: Diag = .{};
                const dmg_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{dmg_url});
                try t.expectError(
                    error.DamagedAzureSas,
                    q_dmg.init(gpa, dmg_sql, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg_dmg),
                );
                var said: frontend.Said = .{};
                frontend.queryError(said.report(), error.DamagedAzureSas, &dg_dmg);
                try t.expect(std.mem.indexOf(u8, said.text(), "damaged Azure SAS") != null);
                try expectNoSigPiece(said.text(), sig);
            }
            try t.expectEqual(heads0, fake.heads);
            try t.expectEqual(gets0, fake.gets);
        }

        // 5. UPDATE still refuses remote URLs with slash-bearing SAS without leaking any piece.
        {
            const url = try std.fmt.allocPrint(a, "https://testacct.blob.core.windows.net/ctr/a.parquet?{s}", .{sas});
            const upd_sql = try std.fmt.allocPrint(a, "UPDATE '{s}' SET id = 1 WHERE id = 1", .{url});
            var stmt: update.Statement = undefined;
            try t.expect(try stmt.init(gpa, upd_sql, .{}));
            defer stmt.deinit();
            var problem: update.Problem = .{};
            try t.expectError(error.UpdateRefused, update.run(&stmt, t.io, .{}, &problem));
            try expectNoSigPiece(problem.text(), sig);
        }

        // 6. Error paths (404, 403 body echoing `sig=`, SQL parse error) never leak any piece of `sig`.
        {
            const miss_url = try std.fmt.allocPrint(a, "az://ctr/missing.parquet?{s}", .{sas});
            var tr: read.Transport = .{ .gpa = gpa, .io = t.io, .env = env };
            defer tr.deinit();
            var q_miss: query.Query = undefined;
            var dg_miss: Diag = .{};
            const sql_miss = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{miss_url});
            try t.expectError(
                error.NoSuchKey,
                q_miss.init(gpa, sql_miss, .{ .workers = 1, .memory = 64 << 20 }, &tr, &dg_miss),
            );
            var said: frontend.Said = .{};
            frontend.queryError(said.report(), error.NoSuchKey, &dg_miss);
            try t.expect(std.mem.indexOf(u8, said.text(), "az://ctr/missing.parquet") != null);
            try expectNoSigPiece(said.text(), sig);

            const parsed_url = try s3.Url.parse(miss_url);
            const creds = try s3.Credentials.fromEnvForUrl(a, env, parsed_url);
            const err_body = try std.fmt.allocPrint(
                a,
                "<Error><Code>AuthenticationFailed</Code><Message>bad sig={s} end</Message></Error>",
                .{sig},
            );
            const ref = s3.refusal(.GetObject, "ctr", "missing.parquet", .{
                .status = 403,
                .headers = &.{.{ .name = "x-ms-error-code", .value = "AuthenticationFailed" }},
                .body = err_body,
            }, creds);
            try expectNoSigPiece(ref.failure.message.get(), sig);

            var parse_said: frontend.Said = .{};
            const lp_arena = @import("liteparser_c").arena_create(16384) orelse return error.OutOfMemory;
            defer @import("liteparser_c").arena_destroy(lp_arena);
            const bad_sql = try std.fmt.allocPrint(a, "SELECT * '{s}'", .{miss_url});
            try t.expectError(
                error.SqlParseError,
                admit.parseOne(a, lp_arena, bad_sql, .{ .report = parse_said.report() }),
            );
            try t.expect(std.mem.indexOf(u8, parse_said.text(), "az://ctr/missing.parquet") != null);
            try expectNoSigPiece(parse_said.text(), sig);
        }

        // Across distinct slash-bearing SAS tokens, MetaCache reuses the cached entry for `a.parquet`.
        if (si > 0) try t.expect(cache.snapshotStats().revalidations > 0);
    }
}

test "Azure list pagination: multi-page returns every blob once; cut-off reply and repeated marker fail" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // 1. Ordinary multi-page listing (5 blobs, 2 per page -> 3 requests, every blob once in order).
    {
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        f.server.list_page_size = 2;
        const names = [_][]const u8{ "d/01.parquet", "d/02.parquet", "d/03.parquet", "d/04.parquet", "d/05.parquet" };
        for (names) |name| try f.server.putBlob("ctr", name, f.bytes, null);

        const src = try read.describe(&f.transport, a, t.allocator, null, "az://ctr/d/*.parquet");
        try t.expectEqual(@as(u32, 3), f.server.lists);
        try t.expectEqual(names.len, src.paths.len);
        for (names, src.paths) |want, got| {
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "az://ctr/{s}", .{want}), got);
        }

        // Empty match fails with NoFiles in 1 request.
        f.server.lists = 0;
        try t.expectError(error.NoFiles, read.describe(&f.transport, a, t.allocator, null, "az://ctr/none/*.parquet"));
        try t.expectEqual(@as(u32, 1), f.server.lists);
    }

    // 2. Cut-off unframed reply and repeated <NextMarker> both fail with BadResponse on pooled and Client.listAll paths.
    const cases = [_]struct { body: []const u8, unframed: bool, want_calls: u32 }{
        .{
            .body = "<?xml version=\"1.0\"?><EnumerationResults><Blobs><Blob><Name>d/01.parquet</Name><Properties><Content-Length>10</Content-Length></Properties></Blob><Blob><Name>d/02.par",
            .unframed = true,
            .want_calls = 1,
        },
        .{
            .body = "<?xml version=\"1.0\"?><EnumerationResults><Blobs><Blob><Name>d/01.parquet</Name><Properties><Content-Length>10</Content-Length></Properties></Blob></Blobs><NextMarker>m1</NextMarker></EnumerationResults>",
            .unframed = false,
            .want_calls = 2,
        },
    };
    for (cases) |case| {
        var f: Fixture = undefined;
        try f.start();
        defer f.deinit();
        f.server.list_body = case.body;
        f.server.list_unframed = case.unframed;

        var dg: Diag = .{};
        var q: query.Query = undefined;
        try t.expectError(
            error.BadResponse,
            q.init(t.allocator, "SELECT count(*) FROM 'az://ctr/d/*.parquet'", .{ .workers = 1, .memory = 64 << 20 }, &f.transport, &dg),
        );
        try t.expectEqual(case.want_calls, f.server.lists);
        try t.expect(dg.detail == .s3_request);
        try t.expectEqual(error.BadResponse, dg.detail.s3_request.err.?);

        f.server.lists = 0;
        const s3 = @import("../../io/s3.zig");
        const parsed = try s3.Url.parse("az://ctr/d/placeholder");
        const creds = try s3.Credentials.fromEnvForUrl(a, f.transport.env, parsed);
        var client = try s3.Client.init(a, creds, parsed.bucket);
        defer client.deinit();
        try t.expectError(error.BadResponse, s3.listAll(a, &client, "d/"));
        try t.expectEqual(case.want_calls, f.server.lists);
    }
}
