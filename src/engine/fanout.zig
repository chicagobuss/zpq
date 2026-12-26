//! Coordinator primitives. Transport owns connections; query arenas own every decoded value.
const std = @import("std");
const V = std.json.Value;
const A = std.mem.Allocator;

const shares = @import("../fanout_split.zig");
pub const Run = shares.Run;
pub const split = shares.split;
const width = shares.width;
const unreadWidth = shares.unreadWidth;
const totalOf = shares.totalOf;

pub fn parse(a: A, bytes: []const u8) !V {
    return std.json.parseFromSliceLeaky(V, a, bytes, .{ .parse_numbers = false });
}

// Preserve decimal JSON numbers rather than round each partial through f64. Bounded arithmetic refuses overflow.
test "fanout: fractional split is contiguous, balanced and includes empty inputs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const runs = try split(arena.allocator(), &.{ 3, 0, 2 }, null, 2);
    try std.testing.expectEqual(2, runs.len);
    try std.testing.expectEqualDeep(Run{ .input = 0, .start = 0, .end = 3, .of = 3 }, runs[0].runs[0]);
    try std.testing.expectEqual(2, runs[1].runs.len);
    try std.testing.expectEqual(1, runs[1].runs[0].of);
    // Planning huge footer hints must not allocate or iterate once per row group.
    try std.testing.expectEqual(3, (try split(arena.allocator(), &.{1 << 50}, null, 3)).len);
}

test "fanout: a weighted split balances bytes, leaves no worker empty and covers every row group once" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // One file holds as much as the other three: by row groups the second worker would read three quarters of the bytes.
    const even = try split(a, &.{ 2, 2, 2, 6 }, &.{ 100, 100, 100, 300 }, 2);
    try std.testing.expectEqualDeep(&[_]Run{.{ .input = 3, .start = 0, .end = 6, .of = 6 }}, even[1].runs);
    const cases = [_]struct { counts: []const u64, weights: []const u64 }{
        .{ .counts = &.{ 1, 1, 1, 1, 1, 1 }, .weights = &.{ 1 << 40, 1, 1, 1, 1, 1 } },
        .{ .counts = &.{ 1, 1, 1, 1, 1, 1 }, .weights = &.{ 1, 1, 1, 1, 1, 1 << 40 } },
        .{ .counts = &.{ 5, 0, 3, 1 }, .weights = &.{ 0, 0, 0, 0 } },
        .{ .counts = &.{ 40, 0, 7 }, .weights = &.{ 11, 1 << 62, 13 } },
    };
    for (cases) |c| for (1..60) |workers| {
        const parts = try split(a, c.counts, c.weights, workers);
        try std.testing.expectEqual(@min(workers, try totalOf(c.counts, 1)), parts.len);
        var input: usize = 0;
        var next: u64 = 0;
        for (parts) |part| {
            try std.testing.expect(part.runs.len > 0);
            for (part.runs) |r| {
                if (r.input != input) {
                    try std.testing.expectEqual(@max(1, c.counts[input]), next);
                    try std.testing.expectEqual(input + 1, r.input);
                    input = r.input;
                    next = 0;
                }
                try std.testing.expectEqual(next, r.start);
                try std.testing.expect(r.end > r.start);
                next = r.end;
            }
        }
        try std.testing.expectEqual(c.counts.len - 1, input);
        try std.testing.expectEqual(@max(1, c.counts[input]), next);
    };
    try std.testing.expectError(error.InvalidCounts, split(a, &.{ 1, 1 }, &.{1}, 1));
}

test "fanout: the width follows the bytes, stays within the concurrency and is small for a small query" {
    for ([_]struct { bytes: u64, concurrency: usize, workers: usize }{
        .{ .bytes = 0, .concurrency = 128, .workers = 1 },
        .{ .bytes = 31 << 20, .concurrency = 128, .workers = 1 },
        .{ .bytes = 160 << 20, .concurrency = 128, .workers = 10 },
        .{ .bytes = 1 << 30, .concurrency = 128, .workers = 32 },
        .{ .bytes = 4 << 30, .concurrency = 128, .workers = 32 },
        .{ .bytes = 8 << 30, .concurrency = 128, .workers = 64 },
        .{ .bytes = 24 << 30, .concurrency = 128, .workers = 128 },
        .{ .bytes = 24 << 30, .concurrency = 256, .workers = 192 },
        .{ .bytes = 24 << 30, .concurrency = 4, .workers = 32 },
    }) |c| try std.testing.expectEqual(c.workers, width(c.bytes, c.concurrency));
    try std.testing.expectEqual(32, unreadWidth(1, 128));
    try std.testing.expectEqual(100, unreadWidth(1600, 128));
    try std.testing.expectEqual(128, unreadWidth(std.math.maxInt(u64), 128));
}

test "fanout: splits preserve coverage for every footer count and malformed hints refuse" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    for ([_]u64{ 0, 1, 3, 8, 100 }) |hint| {
        const parts = try split(alloc, &.{hint}, null, 16);
        for (0..33) |actual| {
            var covered: [33]u8 = @splat(0);
            for (parts) |part| for (part.runs) |r| {
                const lo: usize = @intCast(r.start * actual / r.of);
                const hi: usize = @intCast(r.end * actual / r.of);
                for (covered[lo..hi]) |*n| n.* += 1;
            };
            for (covered[0..actual]) |n| try std.testing.expectEqual(1, n);
        }
    }
    try std.testing.expectError(error.NoWorkersOrInputs, split(alloc, &.{1}, null, 0));
    try std.testing.expectError(error.Overflow, split(alloc, &.{ std.math.maxInt(u64), 1 }, null, 1));
}
