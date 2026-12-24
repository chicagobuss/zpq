//! Several queries at once in one process, as a program that embeds zpq runs them. Each has to give the answer that it
//! gives alone, or the same error about the same thing.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const shapes = @import("shapes.zig");
const reached = @import("reached_tests.zig");
const Diag = @import("../core/diag.zig").Diag;
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;

const at_once = 8;

const Asked = struct {
    sql: []const u8,
    workers: usize = 2,
    memory: ?usize = null,
    /// This one writes a Parquet file, and what counts is what is in there.
    writes: ?reached.Case = null,
    /// What it says alone.
    alone: []const u8 = "",
};

const F = "'ci/fixtures/parquet/";
const T = "'src/engine/rebuild/testdata/seven/";

/// Those that go through every fast loop there is, and some that fail: while they are read, bound, planned and run.
fn everything(a: std.mem.Allocator) ![]Asked {
    var all: std.ArrayList(Asked) = .empty;
    for (std.enums.values(shapes.Path)) |path| switch (reached.reached(path)) {
        .by => |case| try all.append(a, .{
            .sql = case.sql,
            .workers = case.workers,
            .memory = case.memory,
            .writes = if (case.written == null) null else case,
            .alone = case.answer,
        }),
        .not_yet => {},
    };
    const right = all.items.len;
    try all.appendSlice(a, &.{
        .{ .sql = "SELECT k FROM " ++ F ++ "group_order.parquet' WHERE" },
        .{ .sql = "SELECT nobody FROM " ++ F ++ "group_order.parquet'" },
        .{ .sql = "SELECT somebody FROM " ++ F ++ "census_topk.parquet'" },
        .{ .sql = "SELECT k + 1 FROM " ++ F ++ "group_order.parquet'" },
        .{ .sql = "SELECT sum(u * u * u * u) AS s FROM " ++ F ++ "census_topk.parquet'", .workers = 4 },
        .{ .sql = "SELECT CAST(k AS INTEGER) AS n FROM " ++ F ++ "group_order.parquet'", .workers = 4 },
        .{ .sql = "SELECT k, sum(v) AS s FROM " ++ F ++ "ordered_budget.parquet' GROUP BY k ORDER BY s, k", .workers = 4, .memory = 1 << 20 },
        .{ .sql = "SELECT count(*) AS n FROM " ++ F ++ "no such file.parquet'" },
    });
    for (all.items[right..]) |*one| {
        one.alone = try outcome(a, one.*, null);
        try t.expect(std.mem.startsWith(u8, one.alone, "error."));
    }
    return all.items;
}

fn outcome(a: std.mem.Allocator, asked: Asked, transport: ?*query.Transport) ![]const u8 {
    if (asked.writes) |case| return reached.answer(a, case);
    var diag: Diag = .{};
    var q: query.Query = undefined;
    q.init(t.allocator, asked.sql, .{
        .workers = asked.workers,
        .memory = asked.memory,
        .all_workers = true,
    }, transport, &diag) catch |err| return failure(a, err, &diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return failure(a, err, &diag);
    return std.mem.trimEnd(u8, out.written(), "\n");
}

/// How much memory was in use when it ran out depends on the workers, so only the limit is compared.
fn failure(a: std.mem.Allocator, err: anyerror, diag: *const Diag) ![]const u8 {
    return std.fmt.allocPrint(a, "error.{t} {t} column '{s}' unknown '{s}' input '{s}' limit {d}", .{
        err,
        diag.detail,
        diag.column.get(),
        diag.unknown.get(),
        diag.input orelse "",
        if (diag.detail == .memory) diag.detail.memory.limit else 0,
    });
}

const Round = struct {
    all: []const Asked,
    /// How far behind the one before it each thread begins. None means that all ask the same at the same time.
    apart: usize,
    transports: []query.Transport = &.{},
    ready: std.atomic.Value(usize) = .init(0),
    unlike: std.atomic.Value(usize) = .init(0),

    fn run(round: *Round) !void {
        var threads: [at_once]std.Thread = undefined;
        var started: usize = 0;
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads, 0..) |*thread, i| {
            thread.* = try .spawn(.{}, ask, .{ round, i });
            started += 1;
        }
    }

    fn ask(round: *Round, me: usize) void {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const transport = if (round.transports.len == 0) null else &round.transports[me % round.transports.len];
        for (0..round.all.len) |i| {
            _ = arena.reset(.retain_capacity);
            const one = round.all[(i + me * round.apart) % round.all.len];
            // Nobody goes on before all are there, so that what is asked at once stays at once.
            const before = round.ready.fetchAdd(1, .acq_rel);
            while (round.ready.load(.acquire) < (before / at_once + 1) * at_once) std.Thread.yield() catch {};
            const got = outcome(arena.allocator(), one, transport) catch |err| @errorName(err);
            if (std.mem.eql(u8, one.alone, got)) continue;
            _ = round.unlike.fetchAdd(1, .monotonic);
            std.debug.print("{s}\nsays alone\n{s}\nand beside others\n{s}\n", .{ one.sql, one.alone, got });
        }
    }
};

test "a query says the same beside others as it does alone" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const all = try everything(arena.allocator());
    for ([_]usize{ 0, 1, all.len / at_once }) |apart| {
        var round: Round = .{ .all = all, .apart = apart };
        try round.run();
        try t.expectEqual(@as(usize, 0), round.unlike.load(.monotonic));
    }
}

test "queries over a store say the same beside others, whether they share their connections or not" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var server: FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();

    const all = try everything(a);
    for (all) |*one| {
        var rest: []const u8 = one.sql;
        while (std.mem.indexOf(u8, rest, ".parquet'")) |end| {
            const start = std.mem.lastIndexOfScalar(u8, rest[0..end], '\'').? + 1;
            const path = rest[start .. end + ".parquet".len];
            rest = rest[end + ".parquet'".len ..];
            const bytes = std.Io.Dir.cwd().readFileAlloc(t.io, path, a, .limited(16 << 20)) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => |e| return e,
            };
            try server.serveBytes(std.fs.path.basename(path), bytes);
        }
        const without = try std.mem.replaceOwned(u8, a, one.sql, T, "'s3://bkt/");
        one.sql = try std.mem.replaceOwned(u8, a, without, F, "'s3://bkt/");
    }

    var endpoint: [64]u8 = undefined;
    var env = [5:null]?[*:0]const u8{
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
        "AWS_REGION=us-east-1",
        // Both ends of every connection are open files of this process, and all queries have theirs at once.
        "ZPQ_S3_IN_FLIGHT=16",
        try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    for ([_]usize{ 1, at_once }) |pools| {
        var transports: [at_once]query.Transport = @splat(.{
            .gpa = t.allocator,
            .io = t.io,
            .env = .{ .block = .{ .slice = &env } },
        });
        defer for (transports[0..pools]) |*one| one.deinit();
        // Those that fail name the file as it was asked for, so here they are asked alone once more.
        for (all) |*one| if (std.mem.startsWith(u8, one.alone, "error.")) {
            one.alone = try outcome(a, one.*, &transports[0]);
            try t.expect(std.mem.startsWith(u8, one.alone, "error."));
        };
        for ([_]usize{ 0, 1 }) |apart| {
            var round: Round = .{ .all = all, .apart = apart, .transports = transports[0..pools] };
            try round.run();
            try t.expectEqual(@as(usize, 0), round.unlike.load(.monotonic));
        }
    }
}
