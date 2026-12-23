//! Something in many shares that several workers add to at the same time: who gets to a share when.
const std = @import("std");
const io = std.Io.Threaded.global_single_threaded.io();

/// Of one share. Apart, so that a worker who takes one doesn't slow down who holds another.
pub const Lock = struct {
    mutex: std.Io.Mutex align(std.atomic.cache_line) = .init,

    pub fn take(lock: *Lock) void {
        lock.mutex.lockUncancelable(io);
    }
    pub fn give(lock: *Lock) void {
        lock.mutex.unlock(io);
    }
};

/// One worker's way through some of the shares, each once.
pub const Turns = struct {
    locks: []Lock,
    /// Those it has yet to go to.
    left: []u32,
    at: usize = 0,

    /// The next share, which is the worker's until it gives the lock back: one that is free, and only if there is none
    /// it waits.
    pub fn next(turns: *Turns) ?u32 {
        if (turns.left.len == 0) return null;
        for (0..turns.left.len) |_| {
            if (turns.at >= turns.left.len) turns.at = 0;
            if (turns.locks[turns.left[turns.at]].mutex.tryLock()) break;
            turns.at += 1;
        } else {
            turns.at = 0;
            turns.locks[turns.left[0]].take();
        }
        const share = turns.left[turns.at];
        turns.left[turns.at] = turns.left[turns.left.len - 1];
        turns.left.len -= 1;
        return share;
    }
};

test "turns: a worker gets to each share once, to those first that nobody holds" {
    const t = std.testing;
    var locks: [5]Lock = @splat(.{});
    locks[0].take();
    locks[3].take();
    var left = [_]u32{ 0, 1, 2, 3, 4 };
    var turns: Turns = .{ .locks = &locks, .left = &left };
    var seen: [5]bool = @splat(false);
    for (0..5) |n| {
        if (n == 3) for ([_]usize{ 0, 3 }) |held| locks[held].give();
        const share = turns.next().?;
        try t.expect(!seen[share] and (n >= 3 or (share != 0 and share != 3)));
        seen[share] = true;
        locks[share].give();
    }
    try t.expectEqual(null, turns.next());
}
