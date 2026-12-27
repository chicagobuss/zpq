//! Memory for one tile, in a reader or in a step. Small pieces come from an arena. Large ones, such as a decompressed
//! page or a column of values, are taken by themselves: with each block an arena takes half of all it has once more,
//! which can be what a memory limit has no room for.
//!
//! The next tile mostly needs as many large blocks, though not of the same sizes: the last one of a row group is short,
//! and texts vary. So the blocks are kept for it, unless that is more than the holder may keep. Taken from the system
//! each time, every page of them would be a fault again. A block is only replaced by a larger one, so after a few tiles
//! there is nothing left to ask for.
const std = @import("std");
const builtin = @import("builtin");
const Alignment = std.mem.Alignment;
const A = std.mem.Allocator;

/// How many blocks a test has looked at to find one that fits.
threadlocal var looked_at: usize = 0;

pub const Scratch = struct {
    a: A,
    /// The most that is kept from one tile to the next, in small pieces and large blocks together.
    most: usize,
    small: std.heap.ArenaAllocator,
    large: std.ArrayList(Block) = .empty,
    /// What the large blocks have together.
    held: usize = 0,
    /// How many large blocks nobody has.
    idle: usize = 0,
    /// The block after the last one that was taken. Most tiles ask for the same sizes in the same order, and with one for
    /// each of many columns it would take long to look through all of them each time.
    turn: usize = 0,

    const Block = struct { bytes: []u8, alignment: Alignment, lent: bool };
    /// A column of 512 integers. What is smaller is too small for the arena's extra to matter.
    const least = 4 << 10;
    /// What an arena takes beside what it says it keeps: the heads of up to two pieces.
    const heads = 128;

    pub fn init(a: A, most: usize) Scratch {
        return .{ .a = a, .most = most, .small = .init(a) };
    }
    /// For one of `workers` that share `bytes`: together they keep no more than a small part of it between tiles.
    ///
    /// With little to share they keep nothing. What is kept is given back when memory runs out, so how much a query needs
    /// would depend on when it does. The attempts whose sizes are fixed have to need the same at every limit.
    pub fn of(a: A, bytes: usize, workers: usize) Scratch {
        const most = bytes / 16 / @max(1, workers);
        return .init(a, if (most > least) most else 0);
    }
    pub fn deinit(s: *Scratch) void {
        s.release();
    }
    /// The tile is done with.
    pub fn clear(s: *Scratch) void {
        const kept = s.held + s.large.capacity * @sizeOf(Block);
        if (kept > s.most) return s.release();
        for (s.large.items) |*b| b.lent = false;
        s.idle = s.large.items.len;
        s.turn = 0;
        // The small pieces have what room the large blocks leave.
        _ = s.small.reset(.{ .retain_with_limit = s.most - kept -| heads });
    }
    /// Give everything back.
    pub fn release(s: *Scratch) void {
        while (s.large.items.len > 0) s.drop(s.large.items.len - 1);
        s.large.clearAndFree(s.a);
        _ = s.small.reset(.free_all);
    }
    fn drop(s: *Scratch, n: usize) void {
        const b = s.large.swapRemove(n);
        s.held -= b.bytes.len;
        if (!b.lent) s.idle -= 1;
        s.a.rawFree(b.bytes, b.alignment, @returnAddress());
    }

    pub fn allocator(s: *Scratch) A {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret: usize) ?[*]u8 {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        if (len < least) return s.small.allocator().rawAlloc(len, alignment, ret);
        if (s.idle > 0) {
            // None can fit better than one of the same size.
            if (s.turn < s.large.items.len) {
                const b = &s.large.items[s.turn];
                if (!b.lent and b.bytes.len == len and alignment.check(@intFromPtr(b.bytes.ptr))) return s.lend(s.turn);
            }
            if (builtin.is_test) looked_at += s.large.items.len;
            var fits: ?usize = null;
            var smallest: ?usize = null;
            for (s.large.items, 0..) |b, n| if (!b.lent) {
                const size = b.bytes.len;
                if (smallest == null or size < s.large.items[smallest.?].bytes.len) smallest = n;
                if (size < len or !alignment.check(@intFromPtr(b.bytes.ptr))) continue;
                if (fits == null or size < s.large.items[fits.?].bytes.len) fits = n;
            };
            if (fits) |n| return s.lend(n);
            // The new one takes its place, so there are never more than some tile needed.
            s.drop(smallest.?);
        }
        s.large.ensureUnusedCapacity(s.a, 1) catch return null;
        const p = s.a.rawAlloc(len, alignment, ret) orelse again: {
            var n = s.large.items.len;
            while (n > 0 and s.idle > 0) : (n -= 1) if (!s.large.items[n - 1].lent) s.drop(n - 1);
            break :again s.a.rawAlloc(len, alignment, ret) orelse return null;
        };
        s.large.appendAssumeCapacity(.{ .bytes = p[0..len], .alignment = alignment, .lent = true });
        s.held += len;
        return p;
    }
    fn lend(s: *Scratch, n: usize) [*]u8 {
        const b = &s.large.items[n];
        b.lent = true;
        s.idle -= 1;
        s.turn = n + 1;
        return b.bytes.ptr;
    }
    /// The large block that `memory` is; null if it is a small one.
    fn find(s: *Scratch, memory: []u8) ?usize {
        var n = s.large.items.len; // most often it is one of the last
        while (n > 0) : (n -= 1) {
            const b = s.large.items[n - 1];
            if (b.lent and b.bytes.ptr == memory.ptr) return n - 1;
        }
        return null;
    }
    /// The block may be larger than what was asked for. It stays as it is for the next tile, unless there is too much.
    fn keeps(s: *const Scratch, b: *const Block, len: usize) bool {
        return len <= b.bytes.len and s.held <= s.most;
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) bool {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const n = s.find(memory) orelse return s.small.allocator().rawResize(memory, alignment, len, ret);
        const b = &s.large.items[n];
        if (s.keeps(b, len)) return true;
        if (!s.a.rawResize(b.bytes, b.alignment, len, ret)) return false;
        s.held = s.held - b.bytes.len + len;
        b.bytes.len = len;
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) ?[*]u8 {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const n = s.find(memory) orelse return s.small.allocator().rawRemap(memory, alignment, len, ret);
        const b = &s.large.items[n];
        if (s.keeps(b, len)) return b.bytes.ptr;
        const p = s.a.rawRemap(b.bytes, b.alignment, len, ret) orelse return null;
        s.held = s.held - b.bytes.len + len;
        b.bytes = p[0..len];
        return p;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: Alignment, ret: usize) void {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const n = s.find(memory) orelse return s.small.allocator().rawFree(memory, alignment, ret);
        s.large.items[n].lent = false;
        s.idle += 1;
        if (s.held > s.most) s.drop(n);
    }
};

test "scratch memory takes no more for a large block than its size, and gives all of it back" {
    const t = std.testing;
    const ledger = @import("ledger.zig");
    // Whether it keeps nothing or as much as it likes.
    for ([_]usize{ 0, 1 << 30 }) |most| {
        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var s: Scratch = .init(charged.allocator(), most);
        defer s.deinit();
        const a = s.allocator();
        for (0..3) |_| {
            _ = try a.alloc(u8, 100);
            const page = try a.alignedAlloc(u8, .@"64", 600 << 10);
            @memset(page, 1);
            var list: std.ArrayList(u64) = .empty;
            for (0..20_000) |i| try list.append(a, i);
            for (list.items, 0..) |v, i| try t.expectEqual(i, v);
            a.free(page);
            _ = try a.alloc(u8, 600 << 10); // fits only where the first one was
            s.clear();
            if (most == 0) try t.expectEqual(0, budget.used.load(.monotonic));
        }
        s.release();
        try t.expectEqual(0, budget.used.load(.monotonic));
    }
}

test "scratch memory keeps no more than it may, in small pieces and large blocks together" {
    const t = std.testing;
    const ledger = @import("ledger.zig");
    for ([_]usize{ 0, 100, 5 << 10, 64 << 10, 65 << 10, 66 << 10, 80 << 10, 200 << 10 }) |most| {
        errdefer std.debug.print("at most {d}\n", .{most});
        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var s: Scratch = .init(charged.allocator(), most);
        defer s.deinit();
        const a = s.allocator();
        for (0..4) |round| {
            const block = try a.alloc(u8, 64 << 10);
            for (0..12) |_| _ = try a.alloc(u8, 3000);
            // A block that was given back leaves its place in the list.
            if (round % 2 == 1) a.free(block);
            s.clear();
            try t.expect(budget.used.load(.monotonic) <= most);
        }
    }
}

test "scratch memory lends a block again for the next tile, and to only one at a time" {
    const t = std.testing;
    var s: Scratch = .init(t.allocator, 1 << 20);
    defer s.deinit();
    const a = s.allocator();
    const first = try a.alloc(u8, 100 << 10);
    const second = try a.alloc(u8, 200 << 10);
    s.clear();
    // The smallest that is large enough.
    const third = try a.alloc(u8, 190 << 10);
    const fourth = try a.alloc(u8, 50 << 10);
    try t.expectEqual(second.ptr, third.ptr);
    try t.expectEqual(first.ptr, fourth.ptr);
    const fifth = try a.alloc(u8, 99 << 10);
    try t.expect(fifth.ptr != fourth.ptr);
    // As large as it was taken, not as it was lent.
    const grown = try a.realloc(third, 210 << 10);
    // Without remap, realloc borrows a fourth block and gives the old one back.
    const blocks = s.large.items.len;
    try t.expectEqual(3, blocks - s.idle);
    try t.expect(s.idle <= 1);
    @memset(grown, 1);
    @memset(fourth, 2);
    @memset(fifth, 3);
    for (grown) |byte| try t.expectEqual(1, byte);
    s.clear();
    // One more is made in place of the smallest.
    _ = try a.alloc(u8, 500 << 10);
    try t.expectEqual(blocks, s.large.items.len);
    s.clear();
    // Too much to keep.
    _ = try a.alloc(u8, 900 << 10);
    s.clear();
    try t.expectEqual(0, s.large.items.len);
}

test "scratch memory asks for nothing more once it has had the largest tile" {
    const t = std.testing;
    var under: t.FailingAllocator = .init(t.allocator, .{});
    var s: Scratch = .init(under.allocator(), 1 << 30);
    defer s.deinit();
    const a = s.allocator();
    var asked: usize = 0;
    for (0..20) |round| {
        // Full tiles and a short one, and texts of any length.
        for ([_]usize{ 16 << 10, 16 << 10, 1700 }, 0..) |rows, n| {
            const codes = try a.alloc(u32, rows);
            const texts = try a.alloc(u8, rows * (20 - (round + n) % 7));
            const values = try a.alloc(u64, rows);
            var list: std.ArrayList(u64) = .empty;
            for (0..rows / 2) |i| try list.append(a, i);
            @memset(codes, 1);
            @memset(texts, 2);
            @memset(values, 3);
            for (list.items, 0..) |v, i| try t.expectEqual(i, v);
            a.free(try list.toOwnedSlice(a));
            for (codes) |v| try t.expectEqual(1, v);
            for (texts) |v| try t.expectEqual(2, v);
            s.clear();
        }
        if (round == 9) asked = under.alloc_index;
    }
    try t.expectEqual(asked, under.alloc_index);
}

test "scratch memory finds the blocks of a tile like the last one without looking for them" {
    const t = std.testing;
    var s: Scratch = .init(t.allocator, 1 << 30);
    defer s.deinit();
    const a = s.allocator();
    var blocks: [300][]u8 = undefined;
    looked_at = 0;
    for (0..3) |_| {
        // Three sizes in turns, as of columns with values, codes and bits.
        for (&blocks, 0..) |*block, i| block.* = try a.alloc(u8, (5 + i % 3) << 10);
        for (blocks, 0..) |block, i| @memset(block, @truncate(i));
        for (blocks, 0..) |block, i| try t.expect(std.mem.allEqual(u8, block, @as(u8, @truncate(i))));
        s.clear();
    }
    try t.expectEqual(0, looked_at);
    // After one of another size it goes on from there.
    _ = try a.alloc(u8, 6 << 10);
    for (blocks[2..], 2..) |_, i| _ = try a.alloc(u8, (5 + i % 3) << 10);
    try t.expectEqual(blocks.len, looked_at);
    try t.expectEqual(blocks.len, s.large.items.len);
}
