//! The same requests on both engines: what a program gets back doesn't show which one it was.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const zpq = @import("zpq");
const spine = zpq.spine;

const f = "'ci/fixtures/parquet/nullable_mix.parquet'";
const k = "'ci/fixtures/parquet/group_order.parquet'";

fn ask(a: std.mem.Allocator, pool: *service.PersistentPool, engine: [*:0]const u8, body: []const u8) ![]u8 {
    const env = [1:null]?[*:0]const u8{engine};
    return service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, pool, null);
}

test "a SQL request gets the same response from both engines" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_][]const u8{
        "{\"sql\":\"SELECT id, a, b, g FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT id FROM " ++ f ++ " WHERE id < 0\"}",
        "{\"sql\":\"SELECT count(*) AS n FROM " ++ f ++ "\",\"parallelism\":3}",
        "{\"sql\":\"SELECT CAST(id AS DECIMAL(9,2)) AS d, id, CAST(b AS DECIMAL(20,3)) AS \\\"e \\\\\\\"f\\\" FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT k, count(*) AS n FROM " ++ k ++ " GROUP BY k ORDER BY k\",\"scan_all\":true}",
        "{\"sql\":\"SELECT i, count(*) AS n FROM " ++ k ++ " GROUP BY i ORDER BY i\",\"max_memory\":\"32MB\",\"parallelism\":4}",
        "{\"sql\":\"SELECT k FROM " ++ k ++ "\",\"max_result_bytes\":1000}",
        "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\"}",
        "{\"sql\":\"SELECT\"}",
        "{\"sql\":\"SELECT 1; SELECT 2\"}",
    }) |body| {
        const today = try ask(a, &pool, "ZPQ_ENGINE=today", body);
        const new = try ask(a, &pool, "ZPQ_ENGINE=spine", body);
        errdefer std.debug.print("{s}\n", .{body});
        try t.expectEqualStrings(today, new);
    }
}

test "what the new engine can't do of a request is refused by name" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_][2][]const u8{
        .{ "{\"sql\":\"SELECT id FROM " ++ f ++ "\",\"trust_stats\":true}", "\"message\":\"The option trust-stats can't be run here yet\"}" },
        .{ "{\"sql\":\"SELECT id FROM " ++ f ++ "\",\"profile\":true}", "\"message\":\"The option profile can't be run here yet\"}" },
        .{ "{\"inputs\":[\"a.parquet\"],\"aggregate\":\"count(*)\"}", "\"message\":\"A request without SQL can't be run here yet\"}" },
    }) |case| {
        const got = try ask(a, &pool, "ZPQ_ENGINE=spine", case[0]);
        try t.expectStringStartsWith(got, "{\"error\":\"engine\",\"reason\":\"UnsupportedQuery\"");
        errdefer std.debug.print("{s}\n", .{got});
        try t.expect(std.mem.indexOf(u8, got, case[1]) != null);
    }
    // One gap, one name: a part of an aggregate isn't also a request without SQL.
    const part = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"a\"],\"aggregate\":\"count(*) AS n\"}}";
    try t.expect(std.mem.indexOf(u8, try ask(a, &pool, "ZPQ_ENGINE=spine", part), "for a part of an aggregate can't") != null);
    const unknown = try ask(a, &pool, "ZPQ_ENGINE=other", "{\"sql\":\"SELECT id FROM " ++ f ++ "\"}");
    try t.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"UnknownEngine\"}", unknown);
}

/// The columns of an answer by name, and how many rows there are.
const Taken = struct {
    arena: std.mem.Allocator,
    names: []const u8 = "",
    rows: usize = 0,

    fn columns(taken: *Taken) service.Columns {
        return .{ .today = undefined, .spine = .{ .ctx = taken, .schema = begin, .batch = more } };
    }

    fn begin(ctx: *anyopaque, schema: spine.contract.Schema) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        var names: std.ArrayList([]const u8) = .empty;
        for (schema) |field| try names.append(taken.arena, field.name);
        taken.names = try std.mem.join(taken.arena, " ", names.items);
    }

    fn more(ctx: *anyopaque, batch: spine.arrow.Batch) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        taken.rows += batch.rows;
    }
};

test "the new engine answers in columns without SQL too" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
    const input = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"]";
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ "}", "SELECT * FROM " ++ f, "" },
        .{ ",\"columns\":[\"b\",\"id\"],\"filter\":\"id > 3\"}", "SELECT id, b FROM " ++ f ++ " WHERE id > 3", "id b" },
        .{ ",\"select\":\"id, id + 1 AS next\"}", "SELECT id, id + 1 AS next FROM " ++ f, "id next" },
        .{ ",\"group_by\":\"g\",\"aggregate\":\"count(*) AS n\"}", "SELECT g, count(*) AS n FROM " ++ f ++ " GROUP BY g", "g n" },
        .{ ",\"aggregate\":\"count(*) AS n\"}", "SELECT count(*) AS n FROM " ++ f, "n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var got: [2]Taken = @splat(.{ .arena = a });
        const by_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"{s}\"}}", .{case[1]});
        for ([_][]const u8{ by_sql, try std.mem.concat(a, u8, &.{ input, case[0] }) }, &got) |body, *taken|
            try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool, null, null, taken.columns()));
        try t.expect(got[0].rows > 0);
        try t.expectEqualDeep(got[0], got[1]);
        if (case[2].len > 0) try t.expectEqualStrings(case[2], got[1].names);
    }
}

/// A store with one file that can be replaced, and what a query says of either version.
const Replaced = struct {
    server: zpq.io.fake_s3.FakeS3,
    pool: service.PersistentPool,
    versions: [2][]const u8,
    answers: [2][]const u8,
    env: [5:null]?[*:0]const u8,

    const query = "SELECT count(*) AS n, sum(k) AS k, sum(f) AS f FROM ";
    const remote = "{\"sql\":\"" ++ query ++ "'s3://bkt/one.parquet'\",\"parallelism\":2}";

    fn start(r: *Replaced, a: std.mem.Allocator) !void {
        r.pool = .sized(256 << 20);
        errdefer r.pool.deinit();
        for ([_][]const u8{ "filtered_records_ordered", "count_certificate_plain" }, &r.versions, &r.answers) |name, *bytes, *answer| {
            const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
            bytes.* = try std.Io.Dir.cwd().readFileAlloc(t.io, path, a, .unlimited);
            const local = try std.fmt.allocPrint(a, "{{\"sql\":\"" ++ query ++ "'{s}'\"}}", .{path});
            answer.* = try ask(a, &r.pool, "ZPQ_ENGINE=today", local);
            try t.expectStringStartsWith(answer.*, "{\"ok\":true");
        }
        try t.expect(!std.mem.eql(u8, r.answers[0], r.answers[1]));
        try r.server.start(t.allocator);
        errdefer r.server.deinit();
        r.env = .{
            "ZPQ_ENGINE=spine",
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{r.server.port}, 0),
        };
        try r.server.serveBytes("one.parquet", r.versions[0]);
    }

    fn deinit(r: *Replaced) void {
        r.pool.deinit();
        r.server.deinit();
    }

    fn askRemote(r: *Replaced, a: std.mem.Allocator) ![]u8 {
        return service.handle(t.io, a, .{ .block = .{ .slice = &r.env } }, remote, &r.pool, null);
    }

    const Asked = struct { answers: [2]u32 = @splat(0), changed: u32 = 0, failed: u32 = 0 };

    fn askOften(r: *Replaced, asked: *Asked) void {
        for (0..12) |_| {
            const got = r.askRemote(t.allocator) catch {
                asked.failed += 1;
                continue;
            };
            defer t.allocator.free(got);
            if (std.mem.eql(u8, got, r.answers[0])) {
                asked.answers[0] += 1;
            } else if (std.mem.eql(u8, got, r.answers[1])) {
                asked.answers[1] += 1;
            } else if (std.mem.indexOf(u8, got, "\"reason\":\"SourceChanged\"") != null) {
                asked.changed += 1;
            } else {
                std.debug.print("{s}\n", .{got});
                asked.failed += 1;
            }
        }
    }
};

test "a second query on the same pool reads a remote file's footer only if the file changed" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const tail = 64 << 10;
    for (r.versions, r.answers) |bytes, answer| {
        try r.server.serveBytes("one.parquet", bytes);
        var sent: [2]u64 = undefined;
        var gets: [2]u32 = undefined;
        for (&sent, &gets) |*b, *n| {
            const before = .{ r.server.get_bytes, r.server.gets };
            try t.expectEqualStrings(answer, try r.askRemote(a));
            b.* = r.server.get_bytes - before[0];
            n.* = r.server.gets - before[1];
        }
        try t.expectEqual(gets[0], gets[1]);
        try t.expectEqual(tail, sent[0] - sent[1]);
    }
    try t.expectEqual(2, r.pool.metaCache().?.snapshotStats().revalidations);
}

test "queries that overlap with a file's replacement answer for one version of it or refuse" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var r: Replaced = undefined;
    try r.start(arena.allocator());
    defer r.deinit();
    var asked: [4]Replaced.Asked = @splat(.{});
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads, &asked) |*thread, *own| {
            thread.* = try std.Thread.spawn(.{}, Replaced.askOften, .{ &r, own });
            started += 1;
        }
        for (0..20) |n| {
            std.Io.sleep(t.io, .fromMilliseconds(5), .awake) catch {};
            try r.server.serveBytes("one.parquet", r.versions[(n + 1) % 2]);
        }
    }
    for (asked) |own| {
        try t.expectEqual(0, own.failed);
        try t.expectEqual(12, own.answers[0] + own.answers[1] + own.changed);
    }
    try t.expectEqualStrings(r.answers[0], try r.askRemote(arena.allocator()));
}

/// Requests at the same time on one context, over a store that says nothing more once their footer is there.
const Silent = struct {
    r: Replaced,
    engine: [*:0]const u8,
    /// What each of them is told, and what one is told once the store answers again.
    told: [3][]const u8 = @splat(""),
    after: []const u8 = "",
    failure: ?anyerror = null,

    const reason = "\"reason\":\"";

    fn run(s: *Silent, a: std.mem.Allocator) !void {
        try s.r.start(a);
        defer s.r.deinit();
        const env = [_:null]?[*:0]const u8{ s.engine, "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50", "ZPQ_S3_IDLE_TIMEOUT_MS=50" } ++ s.r.env[1..].*;
        const environ: std.process.Environ = .{ .block = .{ .slice = &env } };
        s.r.server.lock();
        s.r.server.stall = "GET /bkt/one.parquet";
        s.r.server.stall_at = .mid_body;
        s.r.server.stall_min_len = 1024; // the end is asked for without a length
        s.r.server.stalls_left = std.math.maxInt(u32);
        s.r.server.unlock();
        {
            var threads: [s.told.len]std.Thread = undefined;
            var started: usize = 0;
            defer for (threads[0..started]) |thread| thread.join();
            for (&threads, &s.told) |*thread, *told| {
                thread.* = try .spawn(.{}, askOnce, .{ s, environ, a, told });
                started += 1;
            }
        }
        s.r.server.lock();
        s.r.server.stall = null;
        s.r.server.unlock();
        s.askOnce(environ, a, &s.after);
        if (!std.mem.eql(u8, s.after, s.r.answers[0])) return error.UnlikeBefore;
    }

    fn askOnce(s: *Silent, env: std.process.Environ, a: std.mem.Allocator, told: *[]const u8) void {
        told.* = service.handle(t.io, a, env, Replaced.remote, &s.r.pool, null) catch |err| @errorName(err);
    }

    fn runBeside(s: *Silent, a: std.mem.Allocator) void {
        s.run(a) catch |err| {
            s.failure = err;
        };
    }

    fn reasonOf(told: []const u8) []const u8 {
        const from = (std.mem.indexOf(u8, told, reason) orelse return told) + reason.len;
        return told[from..std.mem.indexOfScalarPos(u8, told, from, '"').?];
    }
};

test "requests over a store that goes silent end with today's reason, and the context goes on" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var both: [2]Silent = .{ .{ .r = undefined, .engine = "ZPQ_ENGINE=spine" }, .{ .r = undefined, .engine = "ZPQ_ENGINE=today" } };
    var arenas: [2]std.heap.ArenaAllocator = @splat(.init(t.allocator));
    defer for (&arenas) |*arena| arena.deinit();
    {
        const other = try std.Thread.spawn(.{}, Silent.runBeside, .{ &both[1], arenas[1].allocator() });
        defer other.join();
        both[0].runBeside(arenas[0].allocator());
    }
    for (both) |one| {
        errdefer std.debug.print("{s}\n{s}\n{s}\n", .{ one.engine, one.told[0], one.after });
        try t.expectEqual(null, one.failure);
        for (one.told) |told| try t.expectEqualStrings("ReadTimeout", Silent.reasonOf(told));
    }
}

test "a request over a store that goes silent makes one round of attempts" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    // 24 row groups, so that there is more to ask for when the first requests fail.
    const many = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/skew_filter.parquet", a, .unlimited);
    try r.server.serveBytes("many.parquet", many);
    r.server.lock();
    r.server.stall = "GET /bkt/many.parquet";
    r.server.stall_at = .before_headers;
    r.server.stall_min_len = 1024; // the end is asked for without a length
    r.server.stalls_left = std.math.maxInt(u32);
    r.server.unlock();
    const env = [_:null]?[*:0]const u8{ "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50", "ZPQ_S3_IDLE_TIMEOUT_MS=50" } ++ r.env;
    const body = "{\"sql\":\"SELECT sum(k) AS s FROM 's3://bkt/many.parquet'\",\"parallelism\":8}";
    const told = try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, &r.pool, null);
    errdefer std.debug.print("{s}\n{d} requests\n", .{ told, r.server.stalled });
    try t.expectEqualStrings("FirstByteTimeout", Silent.reasonOf(told));
    // Eight workers have at most eight requests under way.
    try t.expect(r.server.stalled > 0);
    try t.expect(r.server.stalled <= 8 * @as(u32, zpq.io.retry.max_attempts));
}
