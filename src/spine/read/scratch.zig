//! Memory for one tile. Small pieces come from an arena. Large ones, such as a decompressed page, are taken by
//! themselves: an arena adds half again to each block, which for a page can be what a memory limit has no room for.
const std = @import("std");
const Alignment = std.mem.Alignment;
const A = std.mem.Allocator;

pub const Scratch = struct {
    small: std.heap.ArenaAllocator,
    large: ?*Block = null,

    const Block = struct { bytes: []u8, alignment: Alignment, next: ?*Block };
    const least = 32 << 10;

    pub fn init(a: A) Scratch {
        return .{ .small = .init(a) };
    }
    pub fn deinit(s: *Scratch) void {
        s.freeLarge();
        s.small.deinit();
    }
    /// Give everything back.
    pub fn clear(s: *Scratch) void {
        s.freeLarge();
        _ = s.small.reset(.free_all);
    }
    fn freeLarge(s: *Scratch) void {
        while (s.large) |b| {
            s.large = b.next; // `b` itself lies in the arena
            s.small.child_allocator.rawFree(b.bytes, b.alignment, @returnAddress());
        }
    }

    pub fn allocator(s: *Scratch) A {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret: usize) ?[*]u8 {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const small = s.small.allocator();
        if (len < least) return small.rawAlloc(len, alignment, ret);
        const b = small.create(Block) catch return null;
        const p = s.small.child_allocator.rawAlloc(len, alignment, ret) orelse return null;
        b.* = .{ .bytes = p[0..len], .alignment = alignment, .next = s.large };
        s.large = b;
        return p;
    }
    /// The link that leads to a large block; null for a small one.
    fn find(s: *Scratch, memory: []u8) ?*?*Block {
        if (memory.len == 0) return null;
        var link = &s.large;
        while (link.*) |b| : (link = &b.next) if (b.bytes.ptr == memory.ptr) return link;
        return null;
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) bool {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const link = s.find(memory) orelse return s.small.allocator().rawResize(memory, alignment, len, ret);
        if (!s.small.child_allocator.rawResize(memory, alignment, len, ret)) return false;
        link.*.?.bytes.len = len;
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: Alignment, len: usize, ret: usize) ?[*]u8 {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const link = s.find(memory) orelse return s.small.allocator().rawRemap(memory, alignment, len, ret);
        const p = s.small.child_allocator.rawRemap(memory, alignment, len, ret) orelse return null;
        link.*.?.bytes = p[0..len];
        return p;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: Alignment, ret: usize) void {
        const s: *Scratch = @ptrCast(@alignCast(ctx));
        const link = s.find(memory) orelse return s.small.allocator().rawFree(memory, alignment, ret);
        link.* = link.*.?.next;
        s.small.child_allocator.rawFree(memory, alignment, ret);
    }
};

test "spine read: scratch memory takes no more for a large block than its size, and gives all of it back" {
    const t = std.testing;
    const ledger = @import("../../core/ledger.zig");
    var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    var s: Scratch = .init(charged.allocator());
    defer s.deinit();
    const a = s.allocator();
    for (0..2) |_| {
        _ = try a.alloc(u8, 100);
        const page = try a.alignedAlloc(u8, .@"64", 600 << 10);
        @memset(page, 1);
        var list: std.ArrayList(u64) = .empty;
        for (0..20_000) |i| try list.append(a, i);
        for (list.items, 0..) |v, i| try t.expectEqual(i, v);
        a.free(page);
        _ = try a.alloc(u8, 600 << 10); // fits only where the first one was
        s.clear();
        try t.expectEqual(0, budget.used.load(.monotonic));
    }
}
