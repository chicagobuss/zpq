//! Several queries at once in one process, as a program that embeds zpq runs them. Each has to give the answer that it
//! gives alone, or the same error about the same thing.
const std = @import("std");
const builtin = @import("builtin");
const t = std.testing;
const query = @import("query.zig");
const shapes = @import("shapes.zig");
const reached = @import("reached_tests.zig");
const blocking = @import("../core/blocking.zig");
const Diag = @import("../core/diag.zig").Diag;
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;

const at_once = 8;

/// Each concurrent query, transport and fake store keeps its own `SafeAllocator` backed by the C heap rather than
/// sharing `t.allocator`. `SafeAllocator` caps its internal lock table at `getCpuCount()` and spins in `acquireThread`,
/// so 80+ worker threads sharing one `t.allocator` on 4 cores spend >95% of their time spinning on 4 locks and
/// kernel `mmap_lock` instead of running queries. Separate instances keep leak, footer-checksum, double-free and
/// cross-query canary checks without turning a concurrency test into an allocator-spinlock benchmark.
const safe_backing: std.mem.Allocator = if (builtin.link_libc) std.heap.c_allocator else std.heap.page_allocator;

fn initSafe(salt: u32) std.heap.SafeAllocator {
    return .init(safe_backing, .{
        .canary = 0x85dff10f +% salt,
        .stack_trace_frames = 0,
    });
}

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
const T = "'ci/fixtures/seven/";

fn sameAsked(a: Asked, b: Asked) bool {
    const same_writes = if (a.writes == null and b.writes == null)
        true
    else if (a.writes != null and b.writes != null)
        std.mem.eql(u8, a.writes.?.written.?, b.writes.?.written.?)
    else
        false;
    return std.mem.eql(u8, a.sql, b.sql) and a.workers == b.workers and a.memory == b.memory and same_writes;
}

/// Those that go through every fast loop there is, and some that fail: while they are read, bound, planned and run.
fn everything(a: std.mem.Allocator) ![]Asked {
    var all: std.ArrayList(Asked) = .empty;
    for (std.enums.values(shapes.Path)) |path| switch (reached.reached(path)) {
        .by => |case| {
            const cand: Asked = .{
                .sql = case.sql,
                .workers = case.workers,
                .memory = case.memory,
                .writes = if (case.written == null) null else case,
                .alone = case.answer,
            };
            const dup = for (all.items) |prev| {
                if (sameAsked(prev, cand)) break true;
            } else false;
            if (!dup) try all.append(a, cand);
        },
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
        one.alone = try outcome(t.allocator, a, one.*, null);
        try t.expect(std.mem.startsWith(u8, one.alone, "error."));
    }
    return all.items;
}

fn outcome(gpa: std.mem.Allocator, a: std.mem.Allocator, asked: Asked, transport: ?*query.Transport) ![]const u8 {
    if (asked.writes) |case| {
        const what = case.written.?;
        var q: query.Query = undefined;
        try q.init(gpa, asked.sql, .{
            .workers = asked.workers,
            .memory = asked.memory,
            .all_workers = true,
        }, transport, null);
        defer q.deinit();
        const sink = try query.parquet.ParquetSink.init(gpa, q.schema(), q.parquetLayout());
        defer sink.deinit();
        _ = try q.run(gpa, sink.sink());
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(t.io, .{ .sub_path = "a.parquet", .data = sink.committed });
        const path = try std.fmt.allocPrint(a, "'{s}/a.parquet'", .{try tmp.dir.realPathFileAlloc(t.io, ".", a)});
        const check_sql = try std.mem.replaceOwned(u8, a, what, "$", path);
        var rq: query.Query = undefined;
        try rq.init(gpa, check_sql, .{}, null, null);
        defer rq.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var jsink = query.jsonl.Sink.init(rq.schema(), &out.writer, null);
        _ = try rq.run(gpa, jsink.sink());
        return std.mem.trimEnd(u8, out.written(), "\n");
    }
    var diag: Diag = .{};
    var q: query.Query = undefined;
    q.init(gpa, asked.sql, .{
        .workers = asked.workers,
        .memory = asked.memory,
        .all_workers = true,
    }, transport, &diag) catch |err| return failure(a, err, &diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(gpa, sink.sink()) catch |err| return failure(a, err, &diag);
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
    arrived: std.atomic.Value(u32) = .init(0),
    phase: std.atomic.Value(u32) = .init(0),
    aborted: std.atomic.Value(bool) = .init(false),
    unlike: std.atomic.Value(usize) = .init(0),
    leaks: std.atomic.Value(usize) = .init(0),

    fn run(round: *Round) !void {
        var threads: [at_once]std.Thread = undefined;
        var started: usize = 0;
        defer for (threads[0..started]) |thread| thread.join();
        // LIFO: wake any already-started threads before `join()` if a later spawn fails.
        errdefer {
            round.aborted.store(true, .release);
            _ = round.phase.fetchAdd(1, .acq_rel);
            blocking.io.futexWake(u32, &round.phase.raw, at_once);
        }
        for (&threads, 0..) |*thread, i| {
            thread.* = try .spawn(.{}, ask, .{ round, i });
            started += 1;
        }
    }

    fn sync(round: *Round) bool {
        const cur = round.phase.load(.acquire);
        if (round.aborted.load(.acquire)) return false;
        if (round.arrived.fetchAdd(1, .acq_rel) + 1 == at_once) {
            round.arrived.store(0, .monotonic);
            round.phase.store(cur +% 1, .release);
            blocking.io.futexWake(u32, &round.phase.raw, at_once);
            return !round.aborted.load(.acquire);
        }
        while (round.phase.load(.acquire) == cur) {
            if (round.aborted.load(.acquire)) return false;
            blocking.io.futexWaitUncancelable(u32, &round.phase.raw, cur);
        }
        return !round.aborted.load(.acquire);
    }

    fn ask(round: *Round, me: usize) void {
        var safe = initSafe(@intCast(me + 1));
        defer if (safe.deinit() != 0) {
            _ = round.leaks.fetchAdd(1, .monotonic);
        };
        const gpa = safe.allocator();
        var arena: std.heap.ArenaAllocator = .init(gpa);
        defer arena.deinit();
        const transport = if (round.transports.len == 0) null else &round.transports[me % round.transports.len];
        for (0..round.all.len) |i| {
            _ = arena.reset(.retain_capacity);
            const one = round.all[(i + me * round.apart) % round.all.len];
            // Nobody goes on before all are there, so that what is asked at once stays at once.
            if (!round.sync()) return;
            const got = outcome(gpa, arena.allocator(), one, transport) catch |err| @errorName(err);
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
        try t.expectEqual(@as(usize, 0), round.leaks.load(.monotonic));
    }
}

test "queries over a store say the same beside others, whether they share their connections or not" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var server_safe = initSafe(100);
    var server_leaks: ?usize = null;
    errdefer if (server_leaks == null) {
        _ = server_safe.deinit();
    };
    {
        var server: FakeS3 = undefined;
        try server.start(server_safe.allocator());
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
            var transport_safes: [at_once]std.heap.SafeAllocator = undefined;
            for (0..pools) |k| transport_safes[k] = initSafe(@intCast(200 + k));
            var transport_leaks: ?usize = null;
            errdefer if (transport_leaks == null) {
                for (0..pools) |k| _ = transport_safes[k].deinit();
            };
            {
                var transports: [at_once]query.Transport = undefined;
                for (0..pools) |k| {
                    transports[k] = .{
                        .gpa = transport_safes[k].allocator(),
                        .io = t.io,
                        .env = try @import("../core/system.zig").testEnv(&env),
                    };
                }
                defer for (0..pools) |k| transports[k].deinit();
                // Those that fail name the file as it was asked for, so here they are asked alone once more.
                for (all) |*one| if (std.mem.startsWith(u8, one.alone, "error.")) {
                    one.alone = try outcome(t.allocator, a, one.*, &transports[0]);
                    try t.expect(std.mem.startsWith(u8, one.alone, "error."));
                };
                for ([_]usize{ 0, 1 }) |apart| {
                    var round: Round = .{ .all = all, .apart = apart, .transports = transports[0..pools] };
                    try round.run();
                    try t.expectEqual(@as(usize, 0), round.unlike.load(.monotonic));
                    try t.expectEqual(@as(usize, 0), round.leaks.load(.monotonic));
                }
            }
            var leaks: usize = 0;
            for (0..pools) |k| leaks += transport_safes[k].deinit();
            transport_leaks = leaks;
            try t.expectEqual(@as(usize, 0), leaks);
        }
    }
    server_leaks = server_safe.deinit();
    try t.expectEqual(@as(usize, 0), server_leaks.?);
}
