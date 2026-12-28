//! Blocks of whole pages, and those that were freed, kept for whoever asks next. The system clears each page that it
//! hands out, one page fault at a time, and takes them back while other threads wait. A kept one costs neither.
//!
//! What is kept is nobody's: a budget makes room for its draws here (`makeRoom`), so together with the pages that a
//! query holds it is never more than the query held already at its most, or than may stay between queries (`idle`).
//! Freeing a block changes nothing about that sum.
//!
//! A block is as long as was asked for, in whole pages, and a kept one that is longer is cut. So what is kept is known
//! to the page. Kept blocks aren't cleared.
const std = @import("std");
const builtin = @import("builtin");
const blocking = @import("blocking.zig");
const spawn = @import("spawn.zig");
const system = std.heap.PageAllocator;
const Allocator = std.mem.Allocator;

pub const works = builtin.os.tag == .linux and !builtin.single_threaded;

pub const allocator: Allocator = if (works)
    .{ .ptr = undefined, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } }
else
    std.heap.page_allocator;

const Count = std.atomic.Value(usize);

/// In bytes. Read with every draw of every budget, so it has a cache line of its own.
var kept: Count align(std.atomic.cache_line) = .init(0);
/// What the blocks in use take beyond what was asked for, up to whole pages. No budget knows of it.
var padding: Count = .init(0);
/// Queries that are running. While there is none, no more than `idle` is kept.
var running: Count align(std.atomic.cache_line) = .init(0);
/// So much may stay between queries: what all who called `keepMore` said.
var idle: Count = .init(0);

/// Smaller ones go back to the system: they aren't worth a place in a list.
const least_kept = 8;
/// In bytes: whoever asks for less doesn't ask here, or so little that it doesn't matter.
pub const least = least_kept * std.heap.page_size_min;
/// At least so much goes back at a time, or a query that grows by little would make a system call for each step.
const least_given = 1 << 20;

// ---- Lists ----

/// Sizes in pages: eight for each doubling. A block is in the list of the largest size that it has.
const bins = 8 * 40;

fn binOf(pages: usize) usize {
    if (pages < 8) return pages;
    const shift = std.math.log2_int(usize, pages) - 3;
    return @min(bins - 1, 8 * @as(usize, shift) + (pages >> shift));
}

/// At the beginning of a kept block.
const Block = struct {
    pages: usize,
    in_bin: Links,
    by_age: Links,

    const Links = struct { before: ?*Block = null, after: ?*Block = null };

    fn bytes(b: *Block) []align(std.heap.page_size_min) u8 {
        return @as([*]align(std.heap.page_size_min) u8, @ptrCast(@alignCast(b)))[0 .. b.pages * std.heap.pageSize()];
    }
};

fn List(comptime field: []const u8) type {
    return struct {
        first: ?*Block = null,
        last: ?*Block = null,

        fn append(l: *@This(), b: *Block) void {
            @field(b, field) = .{ .before = l.last };
            if (l.last) |last| @field(last, field).after = b else l.first = b;
            l.last = b;
        }

        fn remove(l: *@This(), b: *Block) void {
            const links = @field(b, field);
            if (links.before) |other| @field(other, field).after = links.after else l.first = links.after;
            if (links.after) |other| @field(other, field).before = links.before else l.last = links.before;
        }
    };
}

const Shard = struct {
    lock: std.Io.Mutex align(std.atomic.cache_line) = .init,
    by_bin: [bins]List("in_bin") = @splat(.{}),
    /// The oldest first.
    by_age: List("by_age") = .{},
    /// Which bins have any: for those who look without the lock.
    some: [bins / 64]std.atomic.Value(u64) = @splat(.init(0)),

    fn put(s: *Shard, bytes: []align(std.heap.page_size_min) u8) void {
        const b: *Block = @ptrCast(@alignCast(bytes.ptr));
        b.* = .{ .pages = bytes.len / std.heap.pageSize(), .in_bin = .{}, .by_age = .{} };
        const bin = binOf(b.pages);
        s.by_bin[bin].append(b);
        s.by_age.append(b);
        s.some[bin / 64].store(s.some[bin / 64].raw | @as(u64, 1) << @intCast(bin % 64), .monotonic);
    }

    fn remove(s: *Shard, b: *Block) void {
        const bin = binOf(b.pages);
        s.by_bin[bin].remove(b);
        s.by_age.remove(b);
        if (s.by_bin[bin].first == null)
            s.some[bin / 64].store(s.some[bin / 64].raw & ~(@as(u64, 1) << @intCast(bin % 64)), .monotonic);
    }

    /// The first bin from `from` on, and before `to`, that has any.
    fn binFrom(s: *const Shard, from: usize, to: usize) ?usize {
        var word = from / 64;
        var mask: u64 = @as(u64, std.math.maxInt(u64)) << @intCast(from % 64);
        while (word < s.some.len) : (word += 1) {
            const found = s.some[word].load(.monotonic) & mask;
            if (found != 0) {
                const bin = 64 * word + @ctz(found);
                return if (bin < to) bin else null;
            }
            mask = std.math.maxInt(u64);
        }
        return null;
    }

    /// One of at least `pages` from the bins before `to`, taken out. With the lock.
    fn find(s: *Shard, pages: usize, alignment: usize, to: usize) ?*Block {
        var from = binOf(pages);
        while (s.binFrom(from, to)) |bin| : (from = bin + 1) {
            // The last ones freed are the likeliest to be in a cache. Few are asked, so that nobody waits long.
            var next = s.by_bin[bin].last;
            for (0..8) |_| {
                const b = next orelse break;
                if (b.pages >= pages and std.mem.isAligned(@intFromPtr(b), alignment)) {
                    s.remove(b);
                    return b;
                }
                next = b.in_bin.before;
            }
            if (bin + 1 == bins) break;
        }
        return null;
    }
};

const most_shards = 64;
var shards: [most_shards]Shard = @splat(.{});
var shard_count: Count = .init(0);
var threads: Count = .init(0);
threadlocal var own: ?usize = null;

fn shardCount() usize {
    const n = shard_count.load(.monotonic);
    if (n > 0) return n;
    return agreeOn(std.math.clamp(std.Thread.getCpuCount() catch 1, 1, most_shards));
}

/// Threads that may run on different processors count differently. The first count holds: with a smaller one later,
/// nobody would look into the last shards any more.
fn agreeOn(n: usize) usize {
    return shard_count.cmpxchgStrong(0, n, .monotonic, .monotonic) orelse n;
}

fn ownShard(n: usize) usize {
    if (own == null) own = threads.fetchAdd(1, .monotonic);
    return own.? % n;
}

// ---- Taking and keeping ----

fn pagesOf(len: usize) usize {
    return std.mem.alignForward(usize, len, std.heap.pageSize()) / std.heap.pageSize();
}

fn take(len: usize, alignment: usize) ?[*]u8 {
    const pages = pagesOf(len);
    if (kept.load(.monotonic) < pages * std.heap.pageSize()) return null;
    const n = shardCount();
    const mine = ownShard(n);
    // One that is hardly longer, first here and then elsewhere. Only then a longer one is cut, the shortest of those.
    const near = @min(bins, binOf(pages) + 3);
    for (0..n) |i| {
        const s = &shards[(mine + i) % n];
        if (s.binFrom(binOf(pages), near) == null) continue;
        if (i == 0) s.lock.lockUncancelable(blocking.io) else if (!s.lock.tryLock()) continue;
        const found = s.find(pages, alignment, near);
        s.lock.unlock(blocking.io);
        if (found) |b| return cut(b, pages);
    }
    var tries: usize = 0;
    while (tries < 4) : (tries += 1) {
        var best: usize = bins;
        var where: usize = 0;
        for (0..n) |i| if (shards[(mine + i) % n].binFrom(near, best)) |bin| {
            best = bin;
            where = (mine + i) % n;
        };
        if (best == bins) return null;
        const s = &shards[where];
        if (!s.lock.tryLock()) continue;
        const found = s.find(pages, alignment, @min(bins, best + 1));
        s.lock.unlock(blocking.io);
        if (found) |b| return cut(b, pages);
    }
    return null;
}

/// The first `pages` of a block that is in no list any more. The others are kept as a block of their own.
fn cut(b: *Block, pages: usize) [*]u8 {
    const all = b.bytes();
    const len = pages * std.heap.pageSize();
    _ = kept.fetchSub(all.len, .monotonic);
    if (all.len > len) release(@alignCast(all[len..]));
    return all.ptr;
}

/// Nobody uses these pages any more.
fn release(bytes: []align(std.heap.page_size_min) u8) void {
    const n = bytes.len;
    if (n < least_kept * std.heap.pageSize()) return system.unmap(bytes);
    _ = kept.fetchAdd(n, .seq_cst);
    const s = &shards[ownShard(shardCount())];
    s.lock.lockUncancelable(blocking.io);
    s.put(bytes);
    s.lock.unlock(blocking.io);
    // Between queries no budget makes room. If the last one is just ending, `end` sees this block, or this sees that.
    if (running.load(.seq_cst) == 0) shrinkTo(idle.load(.monotonic));
}

/// Give back up to `most` bytes, the oldest of a shard first. How much, or 0 if there is nothing.
fn give(most: usize) usize {
    const n = shardCount();
    const mine = ownShard(n);
    for (0..n) |i| {
        const s = &shards[(mine + i) % n];
        const gone = blk: {
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            const b = s.by_age.first orelse continue;
            const all = b.bytes();
            const some = std.mem.alignForward(usize, @max(most, least_given), std.heap.pageSize());
            s.remove(b);
            if (all.len < some + least_kept * std.heap.pageSize()) break :blk all;
            // It isn't the oldest any more, but what is left of it will do for others.
            s.put(@alignCast(all[0 .. all.len - some]));
            break :blk @as([]align(std.heap.page_size_min) u8, @alignCast(all[all.len - some ..]));
        };
        const len = gone.len;
        // Unmapping takes the address space for itself, but this doesn't.
        if (len >= least_given) _ = std.os.linux.madvise(gone.ptr, len, std.os.linux.MADV.DONTNEED);
        system.unmap(gone);
        _ = kept.fetchSub(len, .monotonic);
        return len;
    }
    return 0;
}

noinline fn shrinkTo(most: usize) void {
    while (true) {
        const now = kept.load(.monotonic);
        if (now <= most or give(now - most) == 0) return;
    }
}

// ---- For budgets and queries ----

/// A budget now has `used` bytes drawn, had `peak` at its most and may have `limit`: keep no more than fits beside it
/// and the padding.
pub inline fn makeRoom(used: usize, peak: usize, limit: usize) void {
    if (!works) return;
    const now = kept.load(.monotonic);
    if (now == 0) return;
    const most = @min(limit, @max(peak, idle.load(.monotonic))) -| (used + padding.load(.monotonic));
    if (now > most) shrinkTo(most);
}

/// A query begins. `end` has to follow, once all that it held is free.
pub fn begin() void {
    if (!works) return;
    _ = running.fetchAdd(1, .monotonic);
}

pub fn end() void {
    if (!works) return;
    if (running.fetchSub(1, .seq_cst) == 1) trim(idle.load(.monotonic));
}

/// So much more may stay between queries, until `keepLess` takes it back. An error if all together is no number.
pub fn keepMore(bytes: usize) error{KeepMemoryTooLarge}!void {
    if (!works) return;
    var now = idle.load(.monotonic);
    while (true) {
        const all = std.math.add(usize, now, bytes) catch return error.KeepMemoryTooLarge;
        now = idle.cmpxchgWeak(now, all, .monotonic, .monotonic) orelse return;
    }
}

pub fn keepLess(bytes: usize) void {
    if (!works) return;
    const left = idle.fetchSub(bytes, .monotonic) - bytes;
    if (running.load(.monotonic) == 0) trim(left);
}

/// What is kept now. For tests.
pub fn keptBytes() usize {
    return kept.load(.monotonic);
}

/// Keep no more than `most`. `munmap` holds the whole address space while it clears a block's pages, so one thread
/// alone took 40 ms for 512 MiB. `give` lets go of the pages first, which many threads can do side by side.
fn trim(most: usize) void {
    const over = kept.load(.seq_cst) -| most;
    if (over == 0) return;
    const slice = 8 << 20;
    const Task = struct {
        left: *Count,

        fn run(t: *@This()) void {
            while (true) {
                const left = t.left.load(.monotonic);
                if (left == 0) return;
                const n = @min(left, slice);
                if (t.left.cmpxchgWeak(left, left - n, .monotonic, .monotonic) != null) continue;
                const gone = give(n);
                if (gone == 0) return;
                // It may have been a smaller one.
                if (gone < n) _ = t.left.fetchAdd(n - gone, .monotonic);
            }
        }
    };
    var left: Count = .init(over);
    var tasks: [32]Task = @splat(.{ .left = &left });
    const n = @min(tasks.len, shardCount(), over / (2 * slice));
    if (n > 1) _ = spawn.runTree(Task, tasks[0..n], .{ .stack_size = 1 << 20 }, Task.run);
    shrinkTo(most);
}

// ---- The allocator ----

fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, _: usize) ?[*]u8 {
    const p = take(len, alignment.toByteUnits()) orelse system.map(len, alignment) orelse return null;
    countPadding(0, len);
    return p;
}

fn free(_: *anyopaque, memory: []u8, _: std.mem.Alignment, _: usize) void {
    release(whole(memory));
    countPadding(memory.len, 0);
}

/// A block is now `after` bytes long instead of `before`.
fn countPadding(before: usize, after: usize) void {
    const page = std.heap.pageSize();
    const more = (0 -% after) % page;
    const less = (0 -% before) % page;
    if (more != less) _ = padding.fetchAdd(more -% less, .monotonic);
}

fn whole(memory: []u8) []align(std.heap.page_size_min) u8 {
    const start: [*]align(std.heap.page_size_min) u8 = @alignCast(memory.ptr);
    return start[0..std.mem.alignForward(usize, memory.len, std.heap.pageSize())];
}

fn resize(_: *anyopaque, memory: []u8, _: std.mem.Alignment, len: usize, _: usize) bool {
    const all = whole(memory);
    const now = std.mem.alignForward(usize, len, std.heap.pageSize());
    if (now > all.len) return false;
    if (now < all.len) release(@alignCast(all[now..]));
    countPadding(memory.len, len);
    return true;
}

fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
    if (resize(ctx, memory, alignment, len, ret)) return memory.ptr;
    // Its pages move. A copy into a kept block would save the page faults of what is new, but it costs more than those.
    const p = system.realloc(memory, alignment, len, true) orelse return null;
    countPadding(memory.len, len);
    return p;
}

// ---- Tests ----

const testing = std.testing;

/// As if a query ran in a process that keeps `most`, and at the end nothing is left.
fn tested(most: usize) void {
    keepMore(most) catch unreachable;
    begin();
}
fn testOver() void {
    keepLess(idle.load(.monotonic));
    end();
    testing.expectEqual(0, padding.load(.monotonic)) catch @panic("the padding of freed blocks still counts");
}

test "sizes are in order, and each has its list" {
    var last: usize = 0;
    for (1..200_000) |pages| {
        const bin = binOf(pages);
        try testing.expect(bin == last or bin == last + 1);
        last = bin;
    }
    try testing.expect(binOf(1 << 30) < bins);
}

test "a freed block comes back, whole or cut, and what is kept is known to the page" {
    if (!works) return;
    const page = std.heap.pageSize();
    tested(0);
    defer testOver();
    const before = kept.load(.monotonic);
    const a = try allocator.alloc(u8, 100 * page - 5);
    @memset(a, 7);
    const at = a.ptr;
    allocator.free(a);
    try testing.expectEqual(before + 100 * page, kept.load(.monotonic));
    const b = try allocator.alloc(u8, 60 * page);
    try testing.expectEqual(at, b.ptr);
    try testing.expectEqual(before + 40 * page, kept.load(.monotonic));
    const c = try allocator.alloc(u8, 40 * page);
    try testing.expectEqual(before, kept.load(.monotonic));
    allocator.free(b);
    allocator.free(c);
    makeRoom(0, 30 * page, 1 << 40);
    try testing.expect(kept.load(.monotonic) <= 30 * page);
}

test "a block that grows keeps its contents, and one that shrinks leaves its end" {
    if (!works) return;
    const page = std.heap.pageSize();
    tested(0);
    defer testOver();
    allocator.free(try allocator.alloc(u8, 300 * page));
    var list: std.ArrayList(u32) = .empty;
    defer list.deinit(allocator);
    for (0..400 * page / 4) |i| try list.append(allocator, @intCast(i));
    for (list.items, 0..) |x, i| try testing.expectEqual(i, x);
    list.shrinkAndFree(allocator, 20 * page / 4);
    for (list.items, 0..) |x, i| try testing.expectEqual(i, x);
}

test "an aligned block is aligned, also a kept one" {
    if (!works) return;
    tested(0);
    defer testOver();
    const large = 2 << 20;
    allocator.free(try allocator.alloc(u8, 5 * large));
    for (0..3) |_| {
        const a = try allocator.alignedAlloc(u8, .fromByteUnits(large), large);
        try testing.expect(std.mem.isAligned(@intFromPtr(a.ptr), large));
        allocator.free(a);
    }
}

test "all threads look into the same shards" {
    if (!works) return;
    const before = shard_count.swap(0, .monotonic);
    defer shard_count.store(before, .monotonic);
    try testing.expectEqual(3, agreeOn(3));
    for ([_]usize{ 1, 2, 64 }) |other| try testing.expectEqual(3, agreeOn(other));
    try testing.expectEqual(3, shardCount());
}

test "what may stay is a number, and what doesn't fit into one changes nothing" {
    if (!works) return;
    const large = std.math.maxInt(usize) / 2;
    try keepMore(large);
    try keepMore(large);
    try testing.expectError(error.KeepMemoryTooLarge, keepMore(large));
    keepLess(large);
    keepLess(large);
    try testing.expectEqual(0, idle.load(.monotonic));
}

test "many threads take, grow and free at once, and nobody has another's block" {
    if (!works) return;
    tested(0);
    defer testOver();
    const Task = struct {
        n: u64,
        failed: bool = false,

        fn run(task: *@This()) void {
            task.work() catch {
                task.failed = true;
            };
        }
        fn work(task: *@This()) !void {
            var random: std.Random.DefaultPrng = .init(task.n);
            const r = random.random();
            var held: [8][]u64 = @splat(&.{});
            defer for (held) |some| allocator.free(some);
            for (0..3000) |_| {
                const one = &held[r.uintLessThan(usize, held.len)];
                for (one.*, 0..) |x, i| if (i % 512 == 0 and x != task.n) return error.NotMine;
                const len = 512 * (1 + r.uintLessThan(usize, 64));
                if (one.len > 0 and r.boolean()) {
                    one.* = try allocator.realloc(one.*, len);
                } else {
                    allocator.free(one.*);
                    one.* = &.{};
                    one.* = try allocator.alloc(u64, len);
                }
                var i: usize = 0;
                while (i < one.len) : (i += 512) one.*[i] = task.n;
                if (r.uintLessThan(usize, 50) == 0) makeRoom(0, r.uintLessThan(usize, 8 << 20), 1 << 40);
            }
        }
    };
    var tasks: [16]Task = undefined;
    for (&tasks, 1..) |*task, n| task.* = .{ .n = n };
    try testing.expect(spawn.runTree(Task, &tasks, .{ .stack_size = 1 << 20 }, Task.run));
    for (tasks) |task| try testing.expect(!task.failed);
}

test "between queries no more stays than may" {
    if (!works) return;
    const large = 1 << 20;
    tested(3 * large);
    var some: [20][]u8 = undefined;
    for (&some) |*one| one.* = try allocator.alloc(u8, large);
    for (some) |one| allocator.free(one);
    try testing.expect(kept.load(.monotonic) >= 20 * large);
    end();
    try testing.expect(kept.load(.monotonic) <= 3 * large);
    allocator.free(try allocator.alloc(u8, 8 * large));
    try testing.expect(kept.load(.monotonic) <= 3 * large);
    begin();
    testOver();
    try testing.expectEqual(0, kept.load(.monotonic));
}
