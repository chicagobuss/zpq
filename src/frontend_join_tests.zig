//! The SQL binder's remote footers (`frontend.JoinSchemas`): one batch for a join's tables, one listing per glob, and
//! the same errors as reading them one by one. A fake S3 counts what the binder sends.
const std = @import("std");
const test_skip = @import("test_skip.zig");
const frontend = @import("frontend.zig");
const fake_s3 = @import("io/fake_s3.zig");
const metadata = @import("core/parquet/metadata.zig");
const s3_fetch = @import("engine/s3_fetch.zig");
const Diag = @import("core/diag.zig").Diag;
const engine = @import("engine.zig");

const fixtures = "ci/fixtures/parquet/";

/// The environment a client of `fake` runs in, kept in `a`.
fn fakeEnv(a: std.mem.Allocator, fake: *const fake_s3.FakeS3) !std.process.Environ {
    const lines = try a.allocSentinel(?[*:0]const u8, 4, null);
    lines[0] = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
    lines[1] = "AWS_REGION=us-east-1";
    const keys = [_][*:0]const u8{ "AWS_ACCESS_KEY_ID=ak", "AWS_SECRET_ACCESS_KEY=sk" };
    lines[2] = keys[0];
    lines[3] = keys[1];
    return .{ .block = .{ .slice = lines } };
}

fn schemasFor(a: std.mem.Allocator, env: std.process.Environ, diag: *Diag) frontend.JoinSchemas {
    return .{
        .arena = a,
        .io = std.testing.io,
        .env = env,
        .diag = diag,
        .local = .{ .arena = a, .pin_remote = true, .ctx = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = env, .diag = diag } },
    };
}

/// Serve `name` from the fixture of that file name, and return its rows and row groups for comparison.
fn serve(fake: *fake_s3.FakeS3, a: std.mem.Allocator, key: []const u8, name: []const u8) !struct { rows: i64, groups: usize } {
    const bytes = try metadata.readFileSlice(try std.fmt.allocPrint(a, "{s}{s}", .{ fixtures, name }), a);
    try fake.serveBytes(key, bytes);
    const meta = try metadata.open(a, bytes);
    return .{ .rows = meta.num_rows, .groups = meta.row_groups.items.len };
}

test "binder: a join's footers come in one GET each, whatever their size, and are read once" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Smaller than the probe (the whole object is the tail), larger than it with a footer that fits, and a footer
    // larger than the probe, which costs the one extra GET for the part it missed.
    const tiny = try serve(&fake, a, "t/tiny.parquet", "decimal_precision40.parquet");
    const mid = try serve(&fake, a, "t/mid.parquet", "group_order.parquet");
    const wide = try serve(&fake, a, "t/wide.parquet", "many_tiny.parquet");
    const wide_bytes = try metadata.readFileSlice(fixtures ++ "many_tiny.parquet", a);
    try std.testing.expect(std.mem.readInt(u32, wide_bytes[wide_bytes.len - 8 ..][0..4], .little) > s3_fetch.FOOTER_PROBE_MIN);

    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    const paths = [_][]const u8{ "s3://bkt/t/tiny.parquet", "s3://bkt/t/mid.parquet", "s3://bkt/t/wide.parquet" };
    try frontend.JoinSchemas.prefetch(&schemas, &paths);
    try std.testing.expectEqual(@as(u32, 4), fake.gets);
    const want = [_]@TypeOf(tiny){ tiny, mid, wide };
    for (paths, want) |path, expect| {
        const meta = try frontend.JoinSchemas.footer(&schemas, path);
        try std.testing.expectEqual(expect.rows, meta.num_rows);
        try std.testing.expectEqual(expect.groups, meta.row_groups.items.len);
    }
    try std.testing.expectEqual(@as(u32, 4), fake.gets);
    try std.testing.expect(schemas.local.remote_seen);
}

test "binder: a footer read alone is also one GET, and its objects are not tailed beyond the footer" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const mid = try serve(&fake, a, "t/mid.parquet", "group_order.parquet");
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    const meta = try frontend.JoinSchemas.footer(&schemas, "s3://bkt/t/mid.parquet");
    try std.testing.expectEqual(mid.rows, meta.num_rows);
    try std.testing.expectEqual(@as(u32, 1), fake.gets);
    // 64 KiB of an object that is larger than that: the footer and what precedes it, not the whole file.
    try std.testing.expect(fake.get_bytes <= s3_fetch.FOOTER_PROBE_MIN);
}

test "binder: a glob is listed once, a one-file glob works, and an empty one fails as it did" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const only = try serve(&fake, a, "g/only.parquet", "group_order.parquet");
    const Capture = struct {
        var bytes: [2048]u8 = undefined;
        var len: usize = 0;
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };
    const saved = frontend.diagnostic_fn;
    frontend.diagnostic_fn = Capture.write;
    defer frontend.diagnostic_fn = saved;
    Capture.len = 0;

    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    const pattern = "s3://bkt/g/*.parquet";
    try frontend.JoinSchemas.prefetch(&schemas, &.{pattern});
    const meta = try frontend.JoinSchemas.footer(&schemas, pattern);
    try std.testing.expectEqual(only.rows, meta.num_rows);
    const again = try schemas.listing(pattern);
    try std.testing.expectEqual(@as(usize, 1), again.len);
    // One LIST and one GET; the binder asked for neither twice.
    try std.testing.expectEqual(@as(u32, 2), fake.requests_seen.load(.monotonic));

    const none = "s3://bkt/nothing/*.parquet";
    try frontend.JoinSchemas.prefetch(&schemas, &.{none});
    try std.testing.expectError(error.NoMatches, frontend.JoinSchemas.footer(&schemas, none));
    const said = Capture.bytes[0..Capture.len];
    const listed_empty = std.mem.count(u8, said, "matched no objects");
    try std.testing.expectEqual(@as(usize, 1), listed_empty);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, said, "no files matched FROM table"));
}

test "binder: a missing object in a batch is the same named error, on the same object, as reading one at a time" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const ok = try serve(&fake, a, "t/ok.parquet", "group_order.parquet");
    const env = try fakeEnv(a, &fake);
    const good = "s3://bkt/t/ok.parquet";
    const missing = "s3://bkt/t/missing.parquet";

    var plain_diag: Diag = .{};
    var plain = schemasFor(a, env, &plain_diag);
    defer plain.deinit();
    const plain_err = frontend.JoinSchemas.footer(&plain, missing);
    try std.testing.expect(std.meta.isError(plain_err));

    var batch_diag: Diag = .{};
    var batched = schemasFor(a, env, &batch_diag);
    defer batched.deinit();
    try frontend.JoinSchemas.prefetch(&batched, &.{ good, missing });
    // The batch failed as a whole; the good table is still read, singly, and the bad one reports itself.
    const meta = try frontend.JoinSchemas.footer(&batched, good);
    try std.testing.expectEqual(ok.rows, meta.num_rows);
    const batch_err = frontend.JoinSchemas.footer(&batched, missing);
    try std.testing.expectEqual(plain_err, batch_err);
    try std.testing.expectEqualStrings(plain_diag.input.?, batch_diag.input.?);
    try std.testing.expectEqualStrings(missing, batch_diag.input.?);
    try std.testing.expectEqual(plain_diag.detail.s3_request.status, batch_diag.detail.s3_request.status);
    try std.testing.expectEqualStrings(plain_diag.detail.s3_request.key.get(), batch_diag.detail.s3_request.key.get());
}

test "binder: a local table in a join reads as it did, and only the S3 table goes to the batch" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const remote = try serve(&fake, a, "t/mid.parquet", "group_order.parquet");
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    const local_path = fixtures ++ "decimal_precision40.parquet";
    const local_bytes = try metadata.readFileSlice(local_path, a);
    const local_rows = (try metadata.open(a, local_bytes)).num_rows;

    const local = try frontend.JoinSchemas.footer(&schemas, local_path);
    try std.testing.expectEqual(local_rows, local.num_rows);
    try std.testing.expect(!schemas.local.remote_seen);
    try std.testing.expectEqual(@as(u32, 0), fake.gets);
    try std.testing.expectEqual(@as(usize, 1), schemas.local.seen.count());

    try frontend.JoinSchemas.prefetch(&schemas, &.{ local_path, "s3://bkt/t/mid.parquet" });
    try std.testing.expectEqual(@as(u32, 1), fake.gets);
    try std.testing.expectEqual(@as(usize, 1), schemas.local.seen.count());
    try std.testing.expectEqual(@as(usize, 1), schemas.local.remote.count());
    const meta = try frontend.JoinSchemas.footer(&schemas, "s3://bkt/t/mid.parquet");
    try std.testing.expectEqual(remote.rows, meta.num_rows);
    try std.testing.expect(schemas.local.remote_seen);
}

test "binder: the retry's bind reads nothing, lists nothing, and still reports a remote join" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const first = try serve(&fake, a, "g/a.parquet", "group_order.parquet");
    const env = try fakeEnv(a, &fake);
    var memo: frontend.JoinMemo = .{ .remote_arena = .init(std.testing.allocator) };
    defer memo.remote_arena.deinit();
    {
        var diag: Diag = .{};
        var attempt = schemasFor(a, env, &diag);
        attempt.restore(&memo);
        defer attempt.save(&memo);
        defer attempt.deinit();
        try frontend.JoinSchemas.prefetch(&attempt, &.{"s3://bkt/g/*.parquet"});
        _ = try frontend.JoinSchemas.footer(&attempt, "s3://bkt/g/*.parquet");
    }
    const requests = fake.requests_seen.load(.monotonic);
    try std.testing.expectEqual(@as(u32, 2), requests);
    var diag: Diag = .{};
    var retry = schemasFor(a, env, &diag);
    retry.restore(&memo);
    defer retry.deinit();
    try frontend.JoinSchemas.prefetch(&retry, &.{"s3://bkt/g/*.parquet"});
    const meta = try frontend.JoinSchemas.footer(&retry, "s3://bkt/g/*.parquet");
    try std.testing.expectEqual(first.rows, meta.num_rows);
    try std.testing.expectEqual(requests, fake.requests_seen.load(.monotonic));
    try std.testing.expect(retry.local.remote_seen);
}

/// A path as the parser hands one to the binder: bytes of its own arena, gone when the parse ends. Under
/// `-Dparser-guard` a later read of them faults; in every build they are overwritten first, so a map that kept the
/// slice no longer finds it.
const ParsedPath = struct {
    const c = @import("liteparser_c");
    arena: *c.arena_t,
    path: []u8,

    fn init(path: [:0]const u8) !ParsedPath {
        const arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
        errdefer c.arena_destroy(arena);
        const copy = c.arena_strdup(arena, path) orelse return error.OutOfMemory;
        return .{ .arena = arena, .path = copy[0..path.len] };
    }

    fn deinit(self: ParsedPath) void {
        @memset(self.path, '#');
        c.arena_destroy(self.arena);
    }
};

test "binder: a local footer is found again after the parse that named its file has gone" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const LocalSchemas = engine.join.LocalSchemas;
    var schemas: LocalSchemas = .{ .arena = arena_state.allocator() };
    defer schemas.deinit();
    var found: [2]*const @import("core/schema.zig").FileMetaData = undefined;
    for (&found) |*meta| {
        const parsed: ParsedPath = try .init(fixtures ++ "decimal_precision40.parquet");
        defer parsed.deinit();
        meta.* = try LocalSchemas.footer(&schemas, parsed.path);
    }
    try std.testing.expectEqual(found[0], found[1]);
    try std.testing.expectEqual(@as(usize, 1), schemas.maps.items.len);
}

test "binder: an S3 footer and its read policy are found again after the parse, the footer after its binder too" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const served = try serve(&fake, a, "t/mid.parquet", "group_order.parquet");
    const env = try fakeEnv(a, &fake);
    const url = "s3://bkt/t/mid.parquet";
    const LocalSchemas = engine.join.LocalSchemas;
    var remote_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer remote_arena.deinit();
    var diag: Diag = .{};
    var remote: engine.types.RemoteFooters = .empty;
    {
        var bind_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer bind_arena.deinit();
        var first = schemasFor(bind_arena.allocator(), env, &diag).local;
        first.remote_arena = remote_arena.allocator();
        for (0..2) |_| {
            const parsed: ParsedPath = try .init(url);
            defer parsed.deinit();
            const meta = try LocalSchemas.footer(&first, parsed.path);
            try std.testing.expectEqual(served.rows, meta.num_rows);
        }
        try std.testing.expectEqualStrings(url, first.read_policies.get(url).?.path);
        try std.testing.expectEqual(@as(u32, 1), first.read_policies.count());
        // An object that changes between its footer's two reads is named in the diagnostic.
        _ = try serve(&fake, a, "t/wide.parquet", "many_tiny.parquet");
        fake.get_etag = .omit_conditional;
        const changed: ParsedPath = try .init("s3://bkt/t/wide.parquet");
        const failed = LocalSchemas.footer(&first, changed.path);
        changed.deinit();
        try std.testing.expectError(error.AlignedJoinSnapshotChanged, failed);
        try std.testing.expectEqualStrings("s3://bkt/t/wide.parquet", diag.input orelse "unnamed");
        remote = first.remote;
    }
    const gets = fake.gets;
    var next = schemasFor(a, env, &diag).local;
    next.remote = remote;
    try std.testing.expectEqual(served.rows, (try LocalSchemas.footer(&next, url)).num_rows);
    try std.testing.expectEqual(gets, fake.gets);
}

test "binder: a listing is found again, and a failed file named, after the parse" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    _ = try serve(&fake, a, "g/a.parquet", "group_order.parquet");
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    for ([_][:0]const u8{ "s3://bkt/g/*.parquet", "s3://bkt/g/a.parquet" }) |pattern| for (0..2) |_| {
        const parsed: ParsedPath = try .init(pattern);
        defer parsed.deinit();
        try frontend.JoinSchemas.prefetch(&schemas, &.{parsed.path});
        _ = try frontend.JoinSchemas.footer(&schemas, parsed.path);
    };
    try std.testing.expectEqual(@as(u32, 2), schemas.listed.count());
    try std.testing.expectEqualStrings("s3://bkt/g/a.parquet", (try schemas.listing("s3://bkt/g/a.parquet"))[0]);
    // One LIST and one footer read.
    try std.testing.expectEqual(@as(u32, 2), fake.requests_seen.load(.monotonic));

    const missing: ParsedPath = try .init(fixtures ++ "no_such_file.parquet");
    const failed = frontend.JoinSchemas.footer(&schemas, missing.path);
    missing.deinit();
    try std.testing.expect(std.meta.isError(failed));
    try std.testing.expectEqualStrings(fixtures ++ "no_such_file.parquet", diag.input orelse "unnamed");
}

test "binder: a glob of many files keeps no more footer reads in flight than the pool has connections" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const limit = engine.POOL_SIZE;
    const files = limit + 2 * s3_fetch.READ_CONCURRENCY;
    const bytes = try metadata.readFileSlice(fixtures ++ "group_order.parquet", a);
    var names: [files][]const u8 = undefined;
    for (&names, 0..) |*name, i| {
        const key = try std.fmt.allocPrint(a, "many/f{d:0>3}.parquet", .{i});
        try fake.serveBytes(key, bytes);
        name.* = try std.fmt.allocPrint(a, "s3://bkt/{s}", .{key});
    }
    // Every GET waits at the server; a watcher counts how many wait at once before it lets them go.
    fake.hold_gets = true;
    const Watch = struct {
        fn run(f: *fake_s3.FakeS3, peak: *u32) void {
            var waited: u32 = 0;
            // Until the cap is reached, then a moment longer to see whether anything goes past it.
            while (waited < 5000 and f.max_waiting.load(.acquire) < limit) : (waited += 5) {
                std.testing.io.sleep(.fromMilliseconds(5), .awake) catch {};
            }
            std.testing.io.sleep(.fromMilliseconds(300), .awake) catch {};
            peak.* = f.max_waiting.load(.acquire);
            f.release_gets.store(true, .release);
        }
    };
    var peak: u32 = 0;
    const watcher = try std.Thread.spawn(.{}, Watch.run, .{ &fake, &peak });
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    try frontend.JoinSchemas.prefetch(&schemas, &names);
    watcher.join();
    try std.testing.expectEqual(@as(u32, limit), peak);
    try std.testing.expectEqual(@as(u32, files), fake.gets);
    try std.testing.expectEqual(@as(usize, files), schemas.local.remote.count());
}

test "binder: a batch of footer reads holds the footers, not the 64 KiB tails they came from" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const files = 2 * engine.POOL_SIZE;
    const bytes = try metadata.readFileSlice(fixtures ++ "group_order.parquet", a);
    var names: [files][]const u8 = undefined;
    for (&names, 0..) |*name, i| {
        const key = try std.fmt.allocPrint(a, "many/f{d:0>3}.parquet", .{i});
        try fake.serveBytes(key, bytes);
        name.* = try std.fmt.allocPrint(a, "s3://bkt/{s}", .{key});
    }
    var diag: Diag = .{};
    const ctx: @import("engine/types.zig").Context = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = try fakeEnv(a, &fake), .diag = &diag };
    const window: s3_fetch.FetchWindow = .{ .limit = 1 << 30, .footer_only = true, .footer_probe = s3_fetch.FOOTER_PROBE_MIN };
    var opened = try @import("engine/input.zig").openInputs(ctx, a, .{ .inputs = &names, .diag = &diag }, window);
    defer opened.deinit();
    // In flight at most one probe per connection, and a retained tail would add up to one more per file.
    try std.testing.expect(opened.footer_resident_peak < files * s3_fetch.FOOTER_PROBE_MIN);
}

/// `names` as paths below `base`, sorted.
fn below(a: std.mem.Allocator, base: []const u8, names: []const []const u8) ![]const []const u8 {
    const out = try a.alloc([]const u8, names.len);
    for (names, out) |name, *o| {
        try std.testing.expect(std.mem.startsWith(u8, name, base));
        o.* = name[base.len..];
    }
    std.sort.pdq([]const u8, out, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    return out;
}

test "glob: an S3 pattern names the files the same pattern names locally, and none from a subdirectory" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    // The tree, as keys and as files. The keys after the first group have no local twin: a directory marker, a key
    // that ends in `/`, and an empty path component.
    const tree = [_][]const u8{
        "top.parquet",        "dir/p1.parquet",            "dir/p2.parquet",  "dir/q1.parquet",
        "dir/sub/p1.parquet", "dir/sub/deeper/p9.parquet", "dirx/p1.parquet",
    };
    const s3_only = [_][]const u8{ "dir/", "dir/p3.parquet/", "dir//p4.parquet", "dir/sub/" };
    for (tree ++ s3_only) |key| try fake.serveBytes(key, "x");
    try tmp.dir.createDirPath(std.testing.io, "dir/sub/deeper");
    try tmp.dir.createDirPath(std.testing.io, "dirx");
    for (tree) |name| {
        const fd = try @import("local_fs.zig").createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, name }));
        @import("local_fs.zig").close(fd);
    }

    const env = try fakeEnv(a, &fake);
    const Capture = struct {
        fn write(_: []const u8) void {}
    };
    const saved = frontend.diagnostic_fn;
    frontend.diagnostic_fn = Capture.write;
    defer frontend.diagnostic_fn = saved;
    var diag: Diag = .{};
    const cases = [_]struct { pattern: []const u8, want: []const []const u8 }{
        .{ .pattern = "dir/p*.parquet", .want = &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        // A prefix that is also the start of another directory's name: `dirx/p1` is not under `dir/`.
        .{ .pattern = "dir/p*", .want = &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        .{ .pattern = "dir/*.parquet", .want = &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ .pattern = "dir/*", .want = &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ .pattern = "dir/sub/p*.parquet", .want = &.{"dir/sub/p1.parquet"} },
        .{ .pattern = "dirx/p*", .want = &.{"dirx/p1.parquet"} },
        .{ .pattern = "*.parquet", .want = &.{"top.parquet"} },
        // Only `*` is a wildcard, once. `?` is a plain character, so a pattern without `*` is one path, as it is
        // locally; a second `*` is a plain character too, and matches no file here or there.
        .{ .pattern = "dir/p?.parquet", .want = &.{"dir/p?.parquet"} },
        .{ .pattern = "dir/p**.parquet", .want = &.{} },
    };
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    for (cases) |c| {
        const remote = try frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c.pattern}), env, &diag);
        const local = try frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c.pattern }), env, &diag);
        const remote_names = try below(a, "s3://bkt/", remote);
        const local_names = try below(a, local_base, local);
        try std.testing.expectEqual(c.want.len, remote_names.len);
        for (c.want, remote_names) |w, got| try std.testing.expectEqualStrings(w, got);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    // A wildcard in a directory is refused in both places.
    for ([_][]const u8{ "d*/p*.parquet", "dir/*/p*.parquet" }) |pattern| {
        try std.testing.expectError(error.BadArgs, frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{pattern}), env, &diag));
        try std.testing.expectError(error.BadArgs, frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, pattern }), env, &diag));
    }
}

test "glob: keys the listing escapes come back as they were written, and read" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    // `&`, `<`, `>`, `"`, `'`, an entity written out in the name, UTF-8, a directory with `&` in its name, and a tab
    // (S3 lists it as `&#9;`; a control byte in a key is refused when it is read, so that one is only listed). Each is
    // a real object, so a wrong key is a 404 on the footer read.
    const keys = [_][]const u8{
        "amp/p&1.parquet",       "amp/p<2>.parquet", "amp/p\"3'.parquet", "amp/p&amp;4.parquet", "amp/t\t1.parquet",
        "amp/p\xc3\xa9.parquet", "amp/q1.parquet",   "a&b/p1.parquet",    "a&b/p2.parquet",      "amp/sub&/p1.parquet",
    };
    var rows: i64 = 0;
    for (keys) |key| {
        rows = (try serve(&fake, a, key, "group_order.parquet")).rows;
        const slash = std.mem.lastIndexOfScalar(u8, key, '/').?;
        try tmp.dir.createDirPath(std.testing.io, key[0..slash]);
        const fd = try @import("local_fs.zig").createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, key }));
        @import("local_fs.zig").close(fd);
    }
    const env = try fakeEnv(a, &fake);
    var diag: Diag = .{};
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    const patterns = [_]struct { pattern: []const u8, count: usize }{
        .{ .pattern = "amp/p*.parquet", .count = 5 },
        .{ .pattern = "amp/t*", .count = 1 },
        .{ .pattern = "amp/*", .count = 7 },
        .{ .pattern = "amp/q*", .count = 1 },
        .{ .pattern = "a&b/p*.parquet", .count = 2 },
    };
    for (patterns) |c| {
        const remote = try frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c.pattern}), env, &diag);
        const local = try frontend.expandGlob(a, std.testing.io, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c.pattern }), env, &diag);
        const remote_names = try below(a, "s3://bkt/", remote);
        const local_names = try below(a, local_base, local);
        try std.testing.expectEqual(c.count, remote_names.len);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    // The binder reads every one of them: the footers' rows add up, with no 404.
    var schemas = schemasFor(a, env, &diag);
    defer schemas.deinit();
    try frontend.JoinSchemas.prefetch(&schemas, &.{"s3://bkt/amp/p*.parquet"});
    const meta = try frontend.JoinSchemas.footer(&schemas, "s3://bkt/amp/p*.parquet");
    try std.testing.expectEqual(5 * rows, meta.num_rows);
}

test "binder: execution reuses its footer and a replaced object needs a fresh footer" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const input = @import("engine/input.zig");
    const path = "s3://bkt/t/input.parquet";
    const key = "t/input.parquet";
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();

    const old = try serve(&fake, a, key, "group_order.parquet");
    const raw = try frontend.JoinSchemas.footer(&schemas, path);
    const offset = raw.row_groups.items[0].columns.items[0].meta_data.?.data_page_offset;
    const ctx = schemas.local.ctx.?;
    const args: @import("engine/types.zig").QueryArgs = .{
        .inputs = &.{path},
        .remote_footers = &schemas.local.remote,
    };

    // Explain/metadata-only opens need no requests at all after binding.
    var only = try input.openInputs(ctx, a, args, .{ .limit = 1 << 24, .footer_only = true });
    defer only.deinit();
    try std.testing.expectEqual(@as(u32, 1), fake.gets);
    try std.testing.expectEqual(old.rows, only.metas[0].num_rows);

    var opened = try input.openInputs(ctx, a, args, .{ .limit = 1 << 24 });
    defer opened.deinit();
    try std.testing.expect(opened.inputs[0].bytes.len > 0);
    try std.testing.expectEqual(offset, raw.row_groups.items[0].columns.items[0].meta_data.?.data_page_offset);

    const replacement = try serve(&fake, a, key, "decimal_precision40.parquet");
    try std.testing.expect(old.rows != replacement.rows);
    try std.testing.expectError(error.AlignedJoinSnapshotChanged, input.openInputs(ctx, a, args, .{ .limit = 1 << 24 }));

    // The CLI's retry clears the memo and binds again before opening the new generation.
    schemas.local.remote = .empty;
    const before = fake.gets;
    const fresh = try frontend.JoinSchemas.footer(&schemas, path);
    try std.testing.expectEqual(before + 1, fake.gets);
    try std.testing.expectEqual(replacement.rows, fresh.num_rows);
    var reopened = try input.openInputs(ctx, a, args, .{ .limit = 1 << 24 });
    defer reopened.deinit();
    try std.testing.expectEqual(replacement.rows, reopened.metas[0].num_rows);
    // The binder received this smaller replacement whole, so neither planning nor data needs another GET.
    try std.testing.expectEqual(before + 1, fake.gets);
    try std.testing.expect(reopened.inputs[0].bytes.len > 0);
}

test "binder: a partial suffix serves selected chunks from its pinned generation" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const input = @import("engine/input.zig");
    const types = @import("engine/types.zig");
    const key = "t/tail.parquet";
    const path = "s3://bkt/" ++ key;
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();

    const old = try serve(&fake, a, key, "group_order.parquet");
    const end: u32 = @intCast(old.groups);
    var args: types.QueryArgs = .{ .inputs = &.{path}, .row_groups = &.{.{ .start = end - 1, .end = end }} };
    const ctx = schemas.local.ctx.?;
    const window: s3_fetch.FetchWindow = .{ .limit = 1 << 24 };
    var original = try input.openInputs(ctx, a, args, window);
    defer original.deinit();
    _ = try frontend.JoinSchemas.footer(&schemas, path);
    const remote = schemas.local.remote.get(path).?;
    try std.testing.expectEqual(s3_fetch.FOOTER_PROBE_MIN, remote.tail.len);
    try std.testing.expect(remote.tail.len < remote.snapshot.size);
    _ = try serve(&fake, a, key, "decimal_precision40.parquet");

    const before = fake.gets;
    args.remote_footers = &schemas.local.remote;
    var opened = try input.openInputs(ctx, a, args, window);
    defer opened.deinit();
    try std.testing.expectEqual(before, fake.gets);
    try std.testing.expectEqualSlices(u8, original.inputs[0].bytes, opened.inputs[0].bytes);
}

test "binder: If-Match requires the response ETag even if fake S3 ignores the precondition or omits the tag" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const input = @import("engine/input.zig");
    const types = @import("engine/types.zig");
    const key = "t/input.parquet";
    const path = "s3://bkt/" ++ key;

    for ([_]enum { ignores_match, omits_conditional_tag, omits_all_tags }{
        .ignores_match, .omits_conditional_tag, .omits_all_tags,
    }) |mode| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(std.testing.allocator);
        defer fake.deinit();
        fake.ignore_if_match = mode == .ignores_match;
        fake.get_etag = switch (mode) {
            .ignores_match => .always,
            .omits_conditional_tag => .omit_conditional,
            .omits_all_tags => .omit,
        };
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var diag: Diag = .{};
        var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
        defer schemas.deinit();

        // Keep the old byte offsets in bounds in the larger replacement so the unchecked range GET succeeds.
        const old = try serve(&fake, a, key, "group_order.parquet");
        _ = try frontend.JoinSchemas.footer(&schemas, path);
        const ctx = schemas.local.ctx.?;
        const args: types.QueryArgs = .{ .inputs = &.{path}, .remote_footers = &schemas.local.remote };
        if (mode == .ignores_match) _ = try serve(&fake, a, key, "many_tiny.parquet");

        if (mode == .omits_all_tags) {
            // No ETag at bind time means the memo is ineligible, so the engine fetches its own footer.
            var opened = try input.openInputs(ctx, a, args, .{
                .limit = 1 << 24,
                .footer_only = true,
                .footer_probe = s3_fetch.FOOTER_PROBE_MIN,
            });
            defer opened.deinit();
            try std.testing.expectEqual(@as(u32, 2), fake.gets);
            try std.testing.expectEqual(old.rows, opened.metas[0].num_rows);
        } else {
            try std.testing.expectError(error.AlignedJoinSnapshotChanged, input.openInputs(ctx, a, args, .{ .limit = 1 << 24 }));
            try std.testing.expect(fake.gets > 1);
        }
    }
}

test "binder: If-Match rejects a split footer with a missing ETag in the second response" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const key = "t/wide.parquet";
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    fake.get_etag = .omit_conditional;

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();

    _ = try serve(&fake, a, key, "many_tiny.parquet");
    try std.testing.expectError(error.AlignedJoinSnapshotChanged, frontend.JoinSchemas.prefetch(&schemas, &.{"s3://bkt/" ++ key}));
    try std.testing.expectEqual(@as(u32, 2), fake.gets);
    try std.testing.expectEqual(@as(usize, 0), schemas.local.remote.count());
}

test "binder: rejected If-Match reopens the object with the ordinary footer and data path" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const input = @import("engine/input.zig");
    const types = @import("engine/types.zig");
    const key = "t/input.parquet";
    const path = "s3://bkt/" ++ key;
    for ([_]u16{ 400, 405, 501 }) |status| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(std.testing.allocator);
        defer fake.deinit();
        fake.reject_if_match = status;
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var diag: Diag = .{};
        var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
        defer schemas.deinit();

        _ = try serve(&fake, a, key, "group_order.parquet");
        _ = try frontend.JoinSchemas.footer(&schemas, path);
        const ctx = schemas.local.ctx.?;
        const window: s3_fetch.FetchWindow = .{ .limit = 1 << 24 };
        const row_groups: []const ?types.RowGroupRange = &.{.{ .start = 0, .end = 1 }};
        const before = fake.gets;
        var base = try input.openInputs(ctx, a, .{ .inputs = &.{path}, .row_groups = row_groups }, window);
        defer base.deinit();
        const base_gets = fake.gets - before;
        const args: types.QueryArgs = .{
            .inputs = &.{path},
            .row_groups = row_groups,
            .remote_footers = &schemas.local.remote,
            .remote_read_policies = &schemas.local.read_policies,
        };
        const before_reject = fake.gets;
        try std.testing.expectError(error.S3IfMatchRejected, input.openInputs(ctx, a, args, window));
        var reopened = try input.openInputs(ctx, a, args, window);
        defer reopened.deinit();
        try std.testing.expectEqualSlices(u8, base.inputs[0].bytes, reopened.inputs[0].bytes);
        try std.testing.expectEqual(base.metas[0].num_rows, reopened.metas[0].num_rows);
        try std.testing.expectEqual(base_gets + 1, fake.gets - before_reject);
    }
}

test "binder: rejected If-Match on a split footer retries once without the header" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const key = "t/wide.parquet";
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    fake.reject_if_match = 501;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();

    const wide = try serve(&fake, a, key, "many_tiny.parquet");
    const path = "s3://bkt/" ++ key;
    const bound = try frontend.JoinSchemas.footer(&schemas, path);
    try std.testing.expectEqual(wide.rows, bound.num_rows);
    try std.testing.expectEqual(@as(u32, 3), fake.gets);
    // Reopen through the normal path, even when the binder still has a footer in its memo.
    const input = @import("engine/input.zig");
    var reopened = try input.openInputs(schemas.local.ctx.?, a, .{
        .inputs = &.{path},
        .remote_footers = &schemas.local.remote,
        .remote_read_policies = &schemas.local.read_policies,
    }, .{ .limit = 1 << 24, .footer_only = true, .footer_probe = s3_fetch.FOOTER_PROBE_MIN });
    defer reopened.deinit();
    try std.testing.expectEqual(wide.rows, reopened.metas[0].num_rows);
    try std.testing.expectEqual(@as(u32, 5), fake.gets);
}

test "binder: If-Match accepts a weakened response ETag and detects a real replacement" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const input = @import("engine/input.zig");
    const types = @import("engine/types.zig");
    const key = "t/weak.parquet";
    const path = "s3://bkt/t/weak.parquet";
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    fake.ignore_if_match = true;
    fake.get_etag = .weak_range;

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diag = .{};
    var schemas = schemasFor(a, try fakeEnv(a, &fake), &diag);
    defer schemas.deinit();
    const old = try serve(&fake, a, key, "group_order.parquet");
    _ = try frontend.JoinSchemas.footer(&schemas, path);
    const ctx = schemas.local.ctx.?;
    const args: types.QueryArgs = .{
        .inputs = &.{path},
        .remote_footers = &schemas.local.remote,
        .remote_read_policies = &schemas.local.read_policies,
    };
    var opened = try input.openInputs(ctx, a, args, .{ .limit = 1 << 24 });
    defer opened.deinit();
    try std.testing.expect(opened.inputs[0].bytes.len > 0);
    try std.testing.expectEqual(old.rows, opened.metas[0].num_rows);
    _ = try serve(&fake, a, key, "many_tiny.parquet");
    try std.testing.expectError(error.AlignedJoinSnapshotChanged, input.openInputs(ctx, a, args, .{ .limit = 1 << 24 }));
    try std.testing.expectEqualStrings(path, diag.input orelse return error.TestUnexpectedResult);
}

test "windowed S3 join with joined columns does not read past rg.columns" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    if (comptime !@import("io/s3_window.zig").supported) return error.SkipZigTest;
    const sql_parser = @import("core/expr/sql_parser.zig");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fact_info = try serve(&fake, a, "w/fact.parquet", "full_match.parquet");
    _ = try serve(&fake, a, "w/dim.parquet", "full_match.parquet");

    // Force s3_windowed (!input.rescannable) so streamProbeBytes inspects the extended join read mask.
    const lines = try a.allocSentinel(?[*:0]const u8, 5, null);
    lines[0] = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
    lines[1] = "AWS_REGION=us-east-1";
    lines[2] = "AWS_ACCESS_KEY_ID=ak";
    lines[3] = "AWS_SECRET_ACCESS_KEY=sk" ;
    lines[4] = "ZPQ_S3_WINDOW_KIB=1";
    const env: std.process.Environ = .{ .block = .{ .slice = lines } };

    const queries = [_][]const u8{
        "SELECT d.b, count(*) FROM 's3://bkt/w/fact.parquet' f " ++
            "JOIN 's3://bkt/w/dim.parquet' d ON f.ts = d.ts WHERE d.b IS NOT NULL GROUP BY d.b",
        "SELECT f.ts, d.b FROM 's3://bkt/w/fact.parquet' f JOIN 's3://bkt/w/dim.parquet' d ON f.ts = d.ts ORDER BY f.ts",
    };
    for (queries) |sql| {
        var diag: Diag = .{};
        var schemas = schemasFor(a, env, &diag);
        defer schemas.deinit();
        const js: sql_parser.Schemas = .{
            .ctx = &schemas,
            .footer = frontend.JoinSchemas.footer,
            .prefetch = frontend.JoinSchemas.prefetch,
        };
        const pq = (try sql_parser.parseSqlJoinPlanRoot(a, sql, js, null, .{})).?;
        const ctx = schemas.local.ctx.?;
        const qa: engine.QueryArgs = .{
            .inputs = &.{"s3://bkt/w/fact.parquet"},
            .plan_source = try engine.meaning_plan.sqlSource(a, pq.syntax.?, pq.result_order),
            .remote_footers = &schemas.local.remote,
            .remote_read_policies = &schemas.local.read_policies,
            .filter = pq.filter_str,
            .select = pq.select_str,
            .aggregate = pq.aggregate_str,
            .group_by = pq.group_by_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = 1,
            .diag = &diag,
        };
        const exp = try engine.explainAggregate(ctx, a, qa);
        try std.testing.expectEqual(.s3_windowed, exp.io_mode);
        var res = try engine.runQuery(ctx, qa);
        defer res.deinit(std.testing.allocator);
        try std.testing.expectEqual(fact_info.rows, res.aggregate.rows_matched);
    }
    // Unordered plain join rows stream directly through runPrintSink over windowed S3 without reading past rg.columns.
    {
        var diag: Diag = .{};
        var schemas = schemasFor(a, env, &diag);
        defer schemas.deinit();
        const js: sql_parser.Schemas = .{
            .ctx = &schemas,
            .footer = frontend.JoinSchemas.footer,
            .prefetch = frontend.JoinSchemas.prefetch,
        };
        const sql = "SELECT f.ts, d.b FROM 's3://bkt/w/fact.parquet' f JOIN 's3://bkt/w/dim.parquet' d ON f.ts = d.ts";
        const pq = (try sql_parser.parseSqlJoinPlanRoot(a, sql, js, null, .{})).?;
        const ctx = schemas.local.ctx.?;
        const qa: engine.QueryArgs = .{
            .inputs = &.{"s3://bkt/w/fact.parquet"},
            .plan_source = try engine.meaning_plan.sqlSource(a, pq.syntax.?, pq.result_order),
            .remote_footers = &schemas.local.remote,
            .remote_read_policies = &schemas.local.read_policies,
            .filter = pq.filter_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = 1,
            .diag = &diag,
        };
        var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer out.deinit();
        const pr = try engine.runPrintSink(ctx, qa, .jsonl, null, 0, 0, &out.writer);
        try std.testing.expectEqual(@as(usize, @intCast(fact_info.rows)), pr.rows);
    }
}

test "binder: a rebind frees the first bind's footers and the tails it kept for the scan" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    _ = try serve(&fake, a, "r/a.parquet", "topn_gather_a.parquet");
    const env = try fakeEnv(a, &fake);
    var memo: frontend.JoinMemo = .{ .remote_arena = .init(std.testing.allocator) };
    defer memo.remote_arena.deinit();
    var kept: [2]u64 = undefined;
    for (&kept, 0..) |*tail, attempt| {
        if (attempt == 1) {
            memo.resetRemote();
            try std.testing.expectEqual(@as(u64, 0), memo.tail_bytes);
            try std.testing.expectEqual(@as(u32, 0), memo.remote.count());
            try std.testing.expectEqual(@as(usize, 0), memo.remote_arena.queryCapacity());
        }
        var diag: Diag = .{};
        var schemas = schemasFor(a, env, &diag);
        schemas.restore(&memo);
        defer schemas.save(&memo);
        defer schemas.deinit();
        try frontend.JoinSchemas.prefetch(&schemas, &.{"s3://bkt/r/a.parquet"});
        tail.* = schemas.local.tail_bytes;
        try std.testing.expect(tail.* > 0);
    }
    // The second bind read the footer again and kept as much of the file as the first.
    try std.testing.expectEqual(kept[0], kept[1]);
    try std.testing.expectEqual(@as(u32, 2), fake.gets);
}

const sql_open = engine.sql_open;

/// One query's S3 connections, shared by its bind, its scan and its retries, as the CLI's and the service's are.
const TestPool = struct {
    const Pool = @import("io/s3.zig").Pool(engine.POOL_SIZE);
    pool: ?*Pool = null,

    fn deinit(self: *TestPool) void {
        if (self.pool) |p| {
            p.deinit();
            std.testing.allocator.destroy(p);
        }
    }

    const Credentials = @import("io/s3.zig").Credentials;
    fn ensure(raw: *anyopaque, _: std.mem.Allocator, _: Credentials, _: []const u8) anyerror!*Pool {
        const self: *TestPool = @ptrCast(@alignCast(raw));
        if (self.pool) |p| return p;
        const p = try std.testing.allocator.create(Pool);
        errdefer std.testing.allocator.destroy(p);
        try p.init(std.testing.allocator);
        self.pool = p;
        return p;
    }
};

/// Runs `sql` through `sql_open.run` as an aggregate and returns the rows it matched. `rotate` replaces objects before
/// the scan of the attempts it names (1 the first), as a table replaced between bind and read is.
const Opened = struct {
    fake: *fake_s3.FakeS3,
    ctx: engine.Context,
    max_memory: usize,
    attempts: *u32,
    rotate: []const Rotation = &.{},

    const Rotation = struct { attempt: u32, key: []const u8, bytes: []const u8 };

    fn exec(self: Opened, b: sql_open.Bound) anyerror!u64 {
        self.attempts.* += 1;
        for (self.rotate) |r| if (r.attempt == self.attempts.*) try self.fake.serveBytes(r.key, r.bytes);
        const qa: engine.QueryArgs = .{
            .inputs = b.inputs,
            .plan_source = b.plan_source,
            .replicated_join_limit = if (b.remote_join) self.max_memory else null,
            .remote_footers = b.remote_footers,
            .remote_read_policies = b.remote_read_policies,
            .filter = b.pq.filter_str,
            .select = b.pq.select_str,
            .aggregate = b.pq.aggregate_str,
            .group_by = b.pq.group_by_str,
            .select_cols = b.pq.select_cols,
            .result_order = b.pq.result_order,
            .parallelism = 1,
            .max_memory = self.max_memory,
            .diag = self.ctx.diag,
        };
        var res = try engine.runQuery(self.ctx, qa);
        defer res.deinit(std.testing.allocator);
        return @intCast(res.aggregate.rows_matched);
    }

    fn run(self: Opened, a: std.mem.Allocator, sql: []const u8) !u64 {
        self.attempts.* = 0;
        self.ctx.diag.?.* = .{};
        return sql_open.run(u64, .{
            .ctx = self.ctx,
            .arena = a,
            .sql = sql,
            .admit = .{},
            .max_memory = self.max_memory,
            .output = .shared,
        }, self, exec);
    }
};

/// Serves copy `i` of `topn_gather_a.parquet` at the key `fmt` names with it.
fn serveCopy(fake: *fake_s3.FakeS3, a: std.mem.Allocator, comptime fmt: []const u8, i: usize) !void {
    _ = try serve(fake, a, try std.fmt.allocPrint(a, fmt, .{i}), "topn_gather_a.parquet");
}

/// A star of `n` copies of `topn_gather_a.parquet` (3000 rows, unique `id`; larger than the binder's footer read)
/// joined on `id`, the first the probe.
fn star(a: std.mem.Allocator, prefix: []const u8, n: usize) ![]const u8 {
    var sql: std.ArrayList(u8) = .empty;
    try sql.print(a, "SELECT count(*) FROM '{s}0.parquet' t0", .{prefix});
    for (1..n) |i| try sql.print(a, " JOIN '{s}{d}.parquet' t{d} ON t0.id = t{d}.id", .{ prefix, i, i, i });
    return sql.items;
}

/// `topn_gather_a.parquet`'s rows that pass `filter`, written by zpq: a replacement of another length, so another ETag.
fn rewrite(a: std.mem.Allocator, filter: []const u8) ![]const u8 {
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const out = try std.fs.path.join(a, &.{ tmp.path, "half.parquet" });
    const ctx: engine.Context = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io };
    const qa: engine.QueryArgs = .{
        .inputs = &.{fixtures ++ "topn_gather_a.parquet"},
        .filter = filter,
        .output = out,
    };
    var res = try engine.runQuery(ctx, qa);
    res.deinit(std.testing.allocator);
    return metadata.readFileSlice(out, a);
}

test "sql_open: a four-table S3 join reads each footer once and lists each glob once, with or without a warm pool" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for (0..4) |i| try serveCopy(&fake, a, "s/t{d}.parquet", i);
    _ = try serve(&fake, a, "g/t0.parquet", "topn_gather_a.parquet");
    var diag: Diag = .{};
    var pool: TestPool = .{};
    defer pool.deinit();
    var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = TestPool.ensure };
    var attempts: u32 = 0;
    const opened: Opened = .{
        .fake = &fake,
        .ctx = .{
            .gpa = std.testing.allocator,
            .env = try fakeEnv(a, &fake),
            .io = std.testing.io,
            .diag = &diag,
            .pool_registry = &registry,
        },
        .max_memory = 64 << 20,
        .attempts = &attempts,
    };
    const exact = try star(a, "s3://bkt/s/t", 4);
    // Only the probe may be a glob.
    const globbed = try std.mem.replaceOwned(u8, a, exact, "s3://bkt/s/t0.parquet", "s3://bkt/g/*.parquet");
    var first_gets: u32 = 0;
    for ([_][]const u8{ exact, globbed }, 0..) |sql, round| {
        const gets = fake.gets;
        const requests = fake.requests_seen.load(.monotonic);
        try std.testing.expectEqual(@as(u64, 3000), try opened.run(a, sql));
        try std.testing.expectEqual(@as(u32, 1), attempts);
        const sent_gets = fake.gets - gets;
        const lists = fake.requests_seen.load(.monotonic) - requests - sent_gets;
        std.debug.print("sql_open four-table round {d}: {d} GETs, {d} LISTs\n", .{ round, sent_gets, lists });
        // The cold round's every request is a GET, and the glob adds one LIST. A warm pool opens another socket
        // when every connection it already holds is still busy, and that socket carries one of these same GETs,
        // so the connection count moves with the machine and the GET count does not.
        try std.testing.expectEqual(@as(u32, @intCast(round)), lists);
        if (round == 0) first_gets = sent_gets;
        try std.testing.expectEqual(first_gets, sent_gets);
    }
}

test "sql_open: an S3 table replaced before the scan answers from the new table, and twice is InputChanged" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const half = try rewrite(a, "id < 1500");
    const whole = try metadata.readFileSlice(fixtures ++ "topn_gather_a.parquet", a);
    var diag: Diag = .{};
    var pool: TestPool = .{};
    defer pool.deinit();
    var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = TestPool.ensure };
    var attempts: u32 = 0;
    var opened: Opened = .{
        .fake = &fake,
        .ctx = .{
            .gpa = std.testing.allocator,
            .env = try fakeEnv(a, &fake),
            .io = std.testing.io,
            .diag = &diag,
            .pool_registry = &registry,
        },
        .max_memory = 64 << 20,
        .attempts = &attempts,
    };
    const sql = try star(a, "s3://bkt/r/t", 2);
    for (0..2) |i| try fake.serveBytes(try std.fmt.allocPrint(a, "r/t{d}.parquet", .{i}), whole);
    opened.rotate = &.{.{ .attempt = 1, .key = "r/t1.parquet", .bytes = half }};
    try std.testing.expectEqual(@as(u64, 1500), try opened.run(a, sql));
    try std.testing.expectEqual(@as(u32, 2), attempts);
    // Both versions are larger than the footer read, so each scan reads past what its bind kept, and sees the change.
    const other = try metadata.readFileSlice(fixtures ++ "topn_gather_b.parquet", a);
    try std.testing.expect(other.len > s3_fetch.FOOTER_PROBE_MIN and other.len != whole.len);
    try fake.serveBytes("r/t1.parquet", whole);
    opened.rotate = &.{
        .{ .attempt = 1, .key = "r/t1.parquet", .bytes = other },
        .{ .attempt = 2, .key = "r/t1.parquet", .bytes = whole },
    };
    try std.testing.expectError(error.InputChanged, opened.run(a, sql));
    try std.testing.expectEqual(@as(u32, 2), attempts);
}

test "sql_open: an object that refuses If-Match is read without it, once per object, and answers" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    for ([_]u16{ 400, 501 }) |status| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(std.testing.allocator);
        defer fake.deinit();
        var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        for (0..2) |i| try serveCopy(&fake, a, "m/t{d}.parquet", i);
        fake.reject_if_match = status;
        var diag: Diag = .{};
        var pool: TestPool = .{};
        defer pool.deinit();
        var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = TestPool.ensure };
        var attempts: u32 = 0;
        const opened: Opened = .{
            .fake = &fake,
            .ctx = .{
                .gpa = std.testing.allocator,
                .env = try fakeEnv(a, &fake),
                .io = std.testing.io,
                .diag = &diag,
                .pool_registry = &registry,
            },
            .max_memory = 64 << 20,
            .attempts = &attempts,
        };
        try std.testing.expectEqual(@as(u64, 3000), try opened.run(a, try star(a, "s3://bkt/m/t", 2)));
        std.debug.print("sql_open If-Match {d}: {d} attempts, {d} GETs\n", .{ status, attempts, fake.gets });
        try std.testing.expectEqual(@as(u32, 3), attempts);
    }
}

test "sql_open: a seven-table rebind under a small budget sends the GETs it sends under a large one" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    var gets: [2]u32 = undefined;
    for ([_]usize{ 2 << 20, 8 << 20 }, &gets) |budget, *sent| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(std.testing.allocator);
        defer fake.deinit();
        var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const half = try rewrite(a, "id < 1500");
        for (0..7) |i| try serveCopy(&fake, a, "z/t{d}.parquet", i);
        var diag: Diag = .{};
        var pool: TestPool = .{};
        defer pool.deinit();
        var registry: engine.PoolRegistry = .{ .ctx = &pool, .ensure_for_bucket = TestPool.ensure };
        var attempts: u32 = 0;
        const opened: Opened = .{
            .fake = &fake,
            .ctx = .{
                .gpa = std.testing.allocator,
                .env = try fakeEnv(a, &fake),
                .io = std.testing.io,
                .diag = &diag,
                .pool_registry = &registry,
            },
            .max_memory = budget,
            .attempts = &attempts,
            .rotate = &.{.{ .attempt = 1, .key = "z/t6.parquet", .bytes = half }},
        };
        try std.testing.expectEqual(@as(u64, 1500), try opened.run(a, try star(a, "s3://bkt/z/t", 7)));
        try std.testing.expectEqual(@as(u32, 2), attempts);
        sent.* = fake.gets;
    }
    std.debug.print("sql_open seven-table rebind: {d} GETs at 2 MiB, {d} at 8 MiB\n", .{ gets[0], gets[1] });
    // The first bind's tails are freed with its footers: the second keeps as many under 2 MiB as under 8 MiB.
    try std.testing.expectEqual(gets[1], gets[0]);
}

test "sql_open: a row query that failed after it began to publish to a shared output is not run again" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const Failing = struct {
        attempts: *u32,
        fn exec(self: @This(), _: sql_open.Bound) anyerror!void {
            self.attempts.* += 1;
            return error.AlignedJoinSnapshotChanged;
        }
    };
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    for ([_]sql_open.Output{ .shared, .own }) |output| {
        var diag: Diag = .{};
        var attempts: u32 = 0;
        const result = sql_open.run(void, .{
            .ctx = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io, .diag = &diag },
            .arena = arena_state.allocator(),
            .sql = "SELECT ts FROM '" ++ fixtures ++ "full_match.parquet'",
            .admit = .{},
            .max_memory = null,
            .output = output,
        }, Failing{ .attempts = &attempts }, Failing.exec);
        // Rows on stdout are out: no second attempt. Into the attempt's own file, the one rebind there is.
        try std.testing.expectError(error.InputChanged, result);
        try std.testing.expectEqual(@as(u32, if (output == .shared) 1 else 2), attempts);
    }
}
