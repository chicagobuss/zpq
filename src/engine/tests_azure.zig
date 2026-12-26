//! End-to-end tests for native Azure Blob Storage support in zpq.

const std = @import("std");
const s3 = @import("../io/s3.zig");
const multipart_sink = @import("../io/multipart_sink.zig");
const fake_azure = @import("../io/fake_azure.zig");
const test_skip = @import("../test_skip.zig");
const testing = std.testing;

test "Azure Blob: concurrent writers to one blob never mix blocks (P0-2)" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "tok";

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const url = try s3.Url.parse("az://ctr/out/raced.bin");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, url);
    const criteria = try s3.poolCriteria(a, creds, url.bucket);

    var pool: s3.Pool(8) = undefined;
    try pool.init(gpa);
    defer pool.deinit();

    var sink_a = multipart_sink.MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_a.deinit();
    var sink_b = multipart_sink.MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_b.deinit();

    const body_a = try a.alloc(u8, 2048);
    @memset(body_a, 'A');
    const body_b = try a.alloc(u8, 2048);
    @memset(body_b, 'B');

    // A stages both blocks, B stages its first block to the same blob before A commits.
    try sink_a.push(body_a);
    try sink_b.push(body_b[0..1024]);
    while (true) {
        fake.lock();
        const staged_blocks = fake.put_blocks;
        fake.unlock();
        if (staged_blocks >= 3) break;
        std.atomic.spinLoopHint();
    }
    try sink_a.close();

    // A's committed blob must contain only A's bytes (never B's first block mixed with A's second).
    const stored = (try fake.getBlobCopy(gpa, "ctr", "out/raced.bin")).?;
    defer gpa.free(stored);
    try testing.expectEqualSlices(u8, body_a, stored);

    // B's earlier uncommitted block was discarded by A's commit, so B fails visibly instead of committing a mix.
    try sink_b.push(body_b[1024..]);
    try testing.expectError(error.CompleteMultipartFailed, sink_b.close());
}
