//! Memory for one tile, in a reader or in a step. Small pieces come from an arena. Large ones, such as a decompressed
//! page or a column of values, are taken by themselves: with each block an arena takes half of all it has once more,
//! which can be what a memory limit has no room for.
//!
//! The next tile mostly needs large blocks of about the same sizes. So they are kept for it, unless that is more than
//! the holder may keep. Taken from the system each time, every page of them would be a fault again.
const std = @import("std");
const Alignment = std.mem.Alignment;
const A = std.mem.Allocator;

pub const Scratch = struct {
    a: A,
    /// The most that is kept from one tile to the next.
    most: usize,
    small: std.heap.ArenaAllocator,
    large: std.ArrayList(Block) = .empty,
    /// What the large blocks have together.
    held: usize = 0,
    /// How many large blocks nobody has.
    idle: usize = 0,

    const Block = struct { bytes: []u8, alignment: Alignment, lent: bool };
    /// A column of 512 integers. What is smaller is too small for the arena's extra to matter.
    const least = 4 << 10;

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
        if (s.held > s.most) return s.release();
        for (s.large.items) |*b| b.lent = false;
        s.idle = s.large.items.len;
        _ = s.small.reset(.{ .retain_with_limit = s.most });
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
        if (s.nearest(len)) |n| {
            const b = &s.large.items[n];
            // One that is much larger would be missing where it is needed.
            if (b.bytes.len >= len and b.bytes.len - len <= len / 4 and alignment.check(@intFromPtr(b.bytes.ptr))) {
                b.lent = true;
                s.idle -= 1;
                return b.bytes.ptr;
            }
            // The new one takes its place, so there are never more than some tile needed.
            s.drop(n);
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
    /// The block nobody has whose size is closest to `len`.
    fn nearest(s: *const Scratch, len: usize) ?usize {
        var best: ?usize = null;
        var off: usize = std.math.maxInt(usize);
        if (s.idle > 0) for (s.large.items, 0..) |b, n| if (!b.lent) {
            const by = @max(b.bytes.len, len) - @min(b.bytes.len, len);
            if (by < off) {
                best = n;
                off = by;
            }
        };
        return best;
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
    fn resize(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) bool {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const n = s.find(memory) orelse return s.small.allocator().rawResize(memory, alignment, len, ret);
        const b = &s.large.items[n];
        if (!s.a.rawResize(b.bytes, b.alignment, len, ret)) return false;
        s.held = s.held - b.bytes.len + len;
        b.bytes.len = len;
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) ?[*]u8 {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const n = s.find(memory) orelse return s.small.allocator().rawRemap(memory, alignment, len, ret);
        const b = &s.large.items[n];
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

test "scratch memory lends a block again for the next tile, and to only one at a time" {
    const t = std.testing;
    var s: Scratch = .init(t.allocator, 1 << 20);
    defer s.deinit();
    const a = s.allocator();
    const first = try a.alloc(u8, 100 << 10);
    const second = try a.alloc(u8, 200 << 10);
    s.clear();
    // Close to the size of the one or the other.
    const third = try a.alloc(u8, 190 << 10);
    const fourth = try a.alloc(u8, 99 << 10);
    try t.expectEqual(second.ptr, third.ptr);
    try t.expectEqual(first.ptr, fourth.ptr);
    const fifth = try a.alloc(u8, 99 << 10);
    try t.expect(fifth.ptr != fourth.ptr);
    // As large as it was taken, not as it was lent.
    const grown = try a.realloc(third, 210 << 10);
    @memset(grown, 1);
    @memset(fourth, 2);
    @memset(fifth, 3);
    for (grown) |byte| try t.expectEqual(1, byte);
    s.clear();
    // One more is made in place of the closest.
    _ = try a.alloc(u8, 500 << 10);
    try t.expectEqual(3, s.large.items.len);
    s.clear();
    // Too much to keep.
    _ = try a.alloc(u8, 900 << 10);
    s.clear();
    try t.expectEqual(0, s.large.items.len);
}
