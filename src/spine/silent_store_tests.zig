//! A store that stops answering but keeps its connections open. A query over it ends, with the error that today's
//! engine gives, and doesn't begin another round of attempts for what nobody needs any more.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const retry = @import("../io/retry.zig");
const today = @import("../engine/test_query.zig");
const clock = @import("../clock.zig");
const Diag = @import("../core/diag.zig").Diag;
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;

const workers = 8;

/// So many requests are under way together.
const at_once = 8;

const Case = struct {
    engine: enum { spine, today },
    /// Whether the end of the file still comes, and only its row groups don't.
    footer: bool,
    at: FakeS3.StallAt,
    bytes: []const u8,
    failed: ?anyerror = null,
    requests: u32 = 0,
    ms: i64 = 0,

    fn run(case: *Case) void {
        case.failed = if (case.ask()) error.Answered else |err| err;
    }

    fn ask(case: *Case) !void {
        var server: FakeS3 = undefined;
        try server.start(t.allocator);
        defer server.deinit();
        try server.serveBytes("obj", case.bytes);
        server.stall = "GET /bkt/obj";
        server.stall_at = case.at;
        server.stalls_left = std.math.maxInt(u32);
        if (case.footer) server.stall_min_len = 1024; // the end is asked for without a length
        var endpoint: [64]u8 = undefined;
        var env = [_:null]?[*:0]const u8{
            "ZPQ_S3_FOOTER_PROBE=65536", // for today's engine, as much as the new one asks for
            std.fmt.comptimePrint("ZPQ_S3_IN_FLIGHT={d}", .{at_once}),
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            // Only the silence in question ends soon. The other wait keeps its 10 s, which a server on a busy machine meets.
            if (case.at == .before_headers) "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50" else "ZPQ_S3_IDLE_TIMEOUT_MS=50",
            try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
        };
        const environ: std.process.Environ = .{ .block = .{ .slice = &env } };
        const start = clock.monoNs();
        defer {
            case.ms = @divTrunc(clock.monoNs() - start, std.time.ns_per_ms);
            case.requests = server.stalled;
        }
        switch (case.engine) {
            .today => {
                var result = try today.runQuery(.{ .gpa = t.allocator, .env = environ, .io = t.io }, .{
                    .inputs = &.{"s3://bkt/obj"},
                    .aggregate = "sum(k) AS s",
                    .parallelism = workers,
                });
                result.deinit(t.allocator);
            },
            .spine => {
                var transport: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = environ };
                defer transport.deinit();
                var diag: Diag = .{};
                var q: query.Query = undefined;
                try q.init(t.allocator, "SELECT sum(k) AS s FROM 's3://bkt/obj'", .{
                    .workers = workers,
                    .all_workers = true,
                }, &transport, &diag);
                defer q.deinit();
                var none: std.Io.Writer.Discarding = .init(&.{});
                var sink = query.jsonl.Sink.init(q.schema(), &none.writer, null);
                _ = try q.run(t.allocator, sink.sink());
            },
        }
    }
};

test "a query over a store that goes silent ends with today's error and no attempt too many" {
    if (comptime @import("../test_skip.zig").lacks(.linux)) return @import("../test_skip.zig").skipNeeding(.linux, "today's S3 fetch window");
    // 24 row groups, so that there is one more to ask for when the first requests fail.
    const bytes = try @import("../local_fs.zig").readFile(t.allocator, "ci/fixtures/parquet/skew_filter.parquet");
    defer t.allocator.free(bytes);
    const places = [_]FakeS3.StallAt{ .before_headers, .mid_headers, .mid_body };
    var cases: [places.len * 4]Case = undefined;
    for (&cases, 0..) |*case, i| case.* = .{
        .engine = if (i % 2 == 0) .spine else .today,
        .footer = i % 4 >= 2,
        .at = places[i / 4],
        .bytes = bytes,
    };
    {
        // All at once: most of the time goes into waiting before the next attempt.
        var threads: [cases.len]std.Thread = undefined;
        var started: usize = 0;
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads, &cases) |*thread, *case| {
            thread.* = try .spawn(.{}, Case.run, .{case});
            started += 1;
        }
    }
    errdefer for (cases) |case| std.debug.print("{t}, footer {}, {t}: {?t} after {d} requests and {d} ms\n", .{
        case.engine, case.footer, case.at, case.failed, case.requests, case.ms,
    });
    for (0..cases.len / 2) |i| {
        const new = cases[2 * i];
        const old = cases[2 * i + 1];
        try t.expectEqual(old.failed, new.failed);
        try t.expectEqual(if (new.at == .before_headers) error.FirstByteTimeout else error.ReadTimeout, new.failed.?);
        try t.expect(new.requests > 0);
        // The end of the file is asked for alone.
        const most: u32 = if (new.footer) at_once else 1;
        try t.expect(new.requests <= most * retry.max_attempts);
    }
}
