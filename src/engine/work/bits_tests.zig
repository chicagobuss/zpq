//! What a worker does to the bits of DISTINCT values that it has in common with others (`distinct.zig`).

const std = @import("std");
const t = std.testing;
const distinct = @import("distinct.zig");
const rows = @import("rows.zig");
const test_skip = @import("../../test_skip.zig");

const Values = struct {
    first: i64 = 0,

    pub fn at(from: Values, i: usize) ?i64 {
        return from.first + @as(i64, @intCast(i));
    }
};

/// One block of rows, each with another value. Their groups come in turns, so none has many.
fn take(bits: *distinct.Bits, many: usize, first: i64) !void {
    var lanes: [rows.block]u32 = undefined;
    var groups: [rows.block]u32 = undefined;
    for (&lanes, &groups, 0..) |*lane, *group, i| {
        lane.* = @intCast(i);
        group.* = @intCast(i % many);
    }
    try t.expectEqual(0, bits.take(Values{ .first = first }, &lanes, &groups));
}

test "distinct: a worker finds out whether most bits are there" {
    const near = distinct.Near.of(.{ .lo = 0, .hi = 4 * rows.block - 1 }, 1 << 20).?;
    var bits: distinct.Bits = .{ .near = near, .left = 0, .shared = true };
    defer bits.deinit(t.allocator);
    const memory = try t.allocator.alloc(u64, 64 * near.words());
    defer t.allocator.free(memory);
    @memset(memory, 0);
    const expected = try t.allocator.alloc(u64, memory.len);
    defer t.allocator.free(expected);
    @memset(expected, 0);
    for (0..64) |group| try bits.by_group.list.append(t.allocator, memory[group * near.words() ..].ptr);
    for ([_]struct { i64, bool }{
        .{ 0, false },          .{ 0, true },          .{ 0, true }, // all new, and then the same again
        .{ rows.block, false }, .{ rows.block, true }, .{ 2 * rows.block, false },
    }) |case| {
        const first, const there = case;
        try take(&bits, 64, first);
        try t.expectEqual(there, bits.there);
        // Each value has its bit and no other has one, whichever way they were set.
        for (0..rows.block) |i| {
            const x = @as(usize, @intCast(first)) + i;
            expected[i % 64 * near.words() + x / 64] |= @as(u64, 1) << @truncate(x);
        }
        try t.expectEqualSlices(u64, expected, memory);
    }
}

test "distinct: where most bits are there they are only read" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "memory that can't be written");
    const linux = std.os.linux;
    const size = std.heap.pageSize();
    const memory = try std.posix.mmap(null, size, .{ .READ = true, .WRITE = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    defer std.posix.munmap(memory);
    const words: []u64 = @ptrCast(memory);
    @memset(words, std.math.maxInt(u64));
    const near = distinct.Near.of(.{ .lo = 0, .hi = rows.block - 1 }, 1 << 20).?;
    const many = words.len / near.words();
    var bits: distinct.Bits = .{ .near = near, .left = 0, .shared = true };
    defer bits.deinit(t.allocator);
    for (0..many) |group| try bits.by_group.list.append(t.allocator, words[group * near.words() ..].ptr);
    // The first block may still write.
    try take(&bits, many, 0);
    // From here on a write ends the test program.
    try t.expectEqual(.SUCCESS, linux.errno(linux.mprotect(memory.ptr, size, .{ .READ = true })));
    for (0..3) |_| try take(&bits, many, 0);
}
