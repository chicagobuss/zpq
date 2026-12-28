//! Blocks of whole pages, and those that were freed, kept for whoever asks next. The system clears each page that it
//! hands out, one page fault at a time, and takes them back while other threads wait. A kept one costs neither.
//!
//! What is kept is nobody's: a budget makes room for its draws here (`makeRoom`), so together with the pages that a
//! query holds it is never more than the query held already at its most, or than may stay between queries (`idle`).
//!
//! For that, every page is counted at any moment: as drawn from a budget, as `padding` (what a block's last page has
//! beyond the bytes that were drawn), or as `kept`. Whoever moves one adds to the new count before taking from the old,
//! so for a moment it counts twice, which only keeps less. Kept pages are in a list, but for those on their way from it
//! to a block or to the system: they count until they are there.
//!
//! - A block is drawn and its padding added, then the pages are looked for, and what was found stops being kept.
//! - A freed block's pages are listed and kept, then its padding goes, then what was drawn. The sum stays the same.
//! - What a block has beyond what is taken from it stays in the list, or goes to the system if it's too little.
//!
//! Whoever makes room reads what is drawn, the padding and what is kept, in this order: pages that are freed meanwhile
//! are seen twice, not missed. Pages that are taken meanwhile can be missed, but then their taker has drawn later, and
//! makes room itself. Small draws do that before they have their block, so up to a page of padding for each thread that
//! is just drawing one may come on top until the next draw.
//!
//! A block is as long as was asked for, in whole pages, and a kept one that is longer is cut. So what is kept is known
//! to the page. Kept blocks aren't cleared.
const std = @import("std");
const builtin = @import("builtin");
const blocking = @import("blocking.zig");
const spawn = @import("spawn.zig");
const system = std.heap.PageAllocator;
const Allocator = std.mem.Allocator;

pub const works = (builtin.os.tag == .linux or builtin.os.tag == .windows) and !builtin.single_threaded;

/// Round a Windows block's page count up to its bin boundary so `VirtualFree` can return whole allocations without cutting.
/// Up to 12.5% of a block of 8 pages or more is committed beyond what the budget counts; it is tracked in `padding`, so less is kept.
fn winCapPages(pages: usize) usize {
    if (pages < 8) return pages;
    const shift = std.math.log2_int(usize, pages) - 3;
    return ((pages + (@as(usize, 1) << shift) - 1) >> shift) << shift;
}

fn blockLen(len: usize) usize {
    if (comptime builtin.os.tag == .windows) return winCapPages(pagesOf(len)) * std.heap.pageSize();
    return std.mem.alignForward(usize, len, std.heap.pageSize());
}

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

/// In pages. With a small limit every block that fills a page is one of these (`limitedAllocator`): none is too small.
const least_kept = 1;
/// In bytes: whoever asks for less makes room before it has its block, and for a page more, as that may be its padding.
pub const least = 8 * std.heap.page_size_min;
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

    /// At least `pages` from a block in the bins before `to`, taken out. With the lock. What the block has beyond that
    /// stays here, or comes along if it's too little to keep: whoever makes room meanwhile has to find it.
    fn find(s: *Shard, pages: usize, alignment: usize, to: usize) ?[]align(std.heap.page_size_min) u8 {
        var from = binOf(pages);
        while (s.binFrom(from, to)) |bin| : (from = bin + 1) {
            // The last ones freed are the likeliest to be in a cache. Few are asked, so that nobody waits long.
            var next = s.by_bin[bin].last;
            for (0..8) |_| {
                const b = next orelse break;
                if (comptime builtin.os.tag == .windows) {
                    if (b.pages == pages and std.mem.isAligned(@intFromPtr(b), alignment)) {
                        s.remove(b);
                        return b.bytes();
                    }
                } else if (b.pages >= pages and std.mem.isAligned(@intFromPtr(b), alignment)) {
                    s.remove(b);
                    const all = b.bytes();
                    if (b.pages - pages < least_kept) return all;
                    const len = pages * std.heap.pageSize();
                    s.put(@alignCast(all[len..]));
                    return all[0..len];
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
    const pages = if (comptime builtin.os.tag == .windows) winCapPages(pagesOf(len)) else pagesOf(len);
    if (kept.load(.monotonic) < pages * std.heap.pageSize()) return null;
    const n = shardCount();
    const mine = ownShard(n);
    // One that is hardly longer, first here and then elsewhere. Only then a longer one is cut, the shortest of those.
    const near = @min(bins, binOf(pages) + if (comptime builtin.os.tag == .windows) @as(usize, 1) else @as(usize, 3));
    for (0..n) |i| {
        const s = &shards[(mine + i) % n];
        if (s.binFrom(binOf(pages), near) == null) continue;
        if (i == 0) s.lock.lockUncancelable(blocking.io) else if (!s.lock.tryLock()) continue;
        const found = s.find(pages, alignment, near);
        s.lock.unlock(blocking.io);
        if (found) |some| return leave(some, pages);
    }
    if (comptime builtin.os.tag == .windows) return null;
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
        if (found) |some| return leave(some, pages);
    }
    return null;
}

/// What was found isn't kept any more. Until now it counted as both kept and drawn, so nobody could count too little.
fn leave(found: []align(std.heap.page_size_min) u8, pages: usize) [*]u8 {
    const len = pages * std.heap.pageSize();
    if (found.len > len) system.unmap(@alignCast(found[len..]));
    _ = kept.fetchSub(found.len, .monotonic);
    return found.ptr;
}

/// Nobody uses these pages any more.
fn release(bytes: []align(std.heap.page_size_min) u8) void {
    const n = bytes.len;
    if (n < least_kept * std.heap.pageSize()) return system.unmap(bytes);
    const s = &shards[ownShard(shardCount())];
    s.lock.lockUncancelable(blocking.io);
    s.put(bytes);
    _ = kept.fetchAdd(n, .seq_cst);
    s.lock.unlock(blocking.io);
    // Between queries no budget makes room. If the last one is just ending, `end` sees this block, or this sees that.
    if (running.load(.seq_cst) == 0) shrinkTo(idle.load(.seq_cst));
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
            if (comptime builtin.os.tag == .windows) break :blk all;
            if (all.len < some + least_kept * std.heap.pageSize()) break :blk all;
            // It isn't the oldest any more, but what is left of it will do for others.
            s.put(@alignCast(all[0 .. all.len - some]));
            break :blk @as([]align(std.heap.page_size_min) u8, @alignCast(all[all.len - some ..]));
        };
        const len = gone.len;
        // Unmapping takes the address space for itself, but this doesn't.
        if (comptime builtin.os.tag == .linux) {
            if (len >= least_given) _ = std.os.linux.madvise(gone.ptr, len, std.os.linux.MADV.DONTNEED);
        }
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
/// and the padding. `used` has to be read before this, with `.acquire`.
pub inline fn makeRoom(used: usize, peak: usize, limit: usize) void {
    if (!works) return;
    // Where these see pages of a freed block gone, `kept` has them.
    const pad = padding.load(.acquire);
    const now = kept.load(.monotonic);
    if (now == 0) return;
    const most = @min(limit, @max(peak, idle.load(.monotonic))) -| (used + pad);
    if (now > most) shrinkTo(most);
}

/// A query begins. `end` has to follow, once all that it held is free.
pub fn begin() void {
    if (!works) return;
    _ = running.fetchAdd(1, .monotonic);
}

pub fn end() void {
    if (!works) return;
    if (running.fetchSub(1, .seq_cst) == 1) trim(idle.load(.seq_cst));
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
    const left = idle.fetchSub(bytes, .seq_cst) - bytes;
    if (running.load(.seq_cst) == 0) trim(left);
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
    if (comptime builtin.os.tag == .windows) {
        if (alignment.toByteUnits() > 64 * 1024) return system.map(len, alignment);
        const cap = blockLen(len);
        const pad = cap - len;
        if (pad > 0) _ = padding.fetchAdd(pad, .monotonic);
        return take(cap, alignment.toByteUnits()) orelse system.map(cap, alignment) orelse {
            if (pad > 0) _ = padding.fetchSub(pad, .release);
            return null;
        };
    }
    addPadding(len);
    return take(len, alignment.toByteUnits()) orelse system.map(len, alignment) orelse {
        dropPadding(len);
        return null;
    };
}

fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, _: usize) void {
    if (comptime builtin.os.tag == .windows) {
        if (alignment.toByteUnits() > 64 * 1024) return system.unmap(whole(memory));
        const cap = blockLen(memory.len);
        const start: [*]align(std.heap.page_size_min) u8 = @alignCast(memory.ptr);
        release(start[0..cap]);
        const pad = cap - memory.len;
        if (pad > 0) _ = padding.fetchSub(pad, .release);
        return;
    }
    release(whole(memory));
    dropPadding(memory.len);
}

/// Of a block that is `len` bytes long. Most have none, and then nobody has to wait for the count.
fn addPadding(len: usize) void {
    const n = (0 -% len) % std.heap.pageSize();
    if (n > 0) _ = padding.fetchAdd(n, .monotonic);
}

fn dropPadding(len: usize) void {
    const n = (0 -% len) % std.heap.pageSize();
    if (n > 0) _ = padding.fetchSub(n, .release);
}

fn whole(memory: []u8) []align(std.heap.page_size_min) u8 {
    const start: [*]align(std.heap.page_size_min) u8 = @alignCast(memory.ptr);
    return start[0..std.mem.alignForward(usize, memory.len, std.heap.pageSize())];
}

fn resize(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, _: usize) bool {
    if (comptime builtin.os.tag == .windows) {
        if (alignment.toByteUnits() > 64 * 1024) return system.realloc(memory, alignment, len, false) != null;
        const old_cap = blockLen(memory.len);
        const new_cap = blockLen(len);
        if (new_cap != old_cap) return false;
        const new_pad = new_cap - len;
        const old_pad = old_cap - memory.len;
        if (new_pad > 0) _ = padding.fetchAdd(new_pad, .monotonic);
        if (old_pad > 0) _ = padding.fetchSub(old_pad, .release);
        return true;
    }
    const all = whole(memory);
    const now = std.mem.alignForward(usize, len, std.heap.pageSize());
    if (now > all.len) return false;
    addPadding(len);
    if (now < all.len) release(@alignCast(all[now..]));
    dropPadding(memory.len);
    return true;
}

fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
    if (comptime builtin.os.tag == .windows) {
        if (alignment.toByteUnits() > 64 * 1024) return system.realloc(memory, alignment, len, true);
        if (resize(ctx, memory, alignment, len, ret)) return memory.ptr;
        const p = alloc(ctx, len, alignment, ret) orelse return null;
        @memcpy(p[0..@min(memory.len, len)], memory[0..@min(memory.len, len)]);
        free(ctx, memory, alignment, ret);
        return p;
    }
    if (resize(ctx, memory, alignment, len, ret)) return memory.ptr;
    // Its pages move. A copy into a kept block would save the page faults of what is new, but it costs more than those.
    addPadding(len);
    const p = system.realloc(memory, alignment, len, true);
    dropPadding(if (p == null) len else memory.len);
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
    if (comptime builtin.os.tag == .windows) {
        const cap = blockLen(100 * page - 5);
        try testing.expectEqual(before + cap, kept.load(.monotonic));
        const b = try allocator.alloc(u8, 100 * page);
        try testing.expectEqual(at, b.ptr);
        try testing.expectEqual(before, kept.load(.monotonic));
        allocator.free(b);
    } else {
        try testing.expectEqual(before + 100 * page, kept.load(.monotonic));
        const b = try allocator.alloc(u8, 60 * page);
        try testing.expectEqual(at, b.ptr);
        try testing.expectEqual(before + 40 * page, kept.load(.monotonic));
        const c = try allocator.alloc(u8, 40 * page);
        try testing.expectEqual(before, kept.load(.monotonic));
        allocator.free(b);
        allocator.free(c);
    }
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
    const large: usize = if (builtin.os.tag == .windows) 64 << 10 else 2 << 20;
    allocator.free(try allocator.alloc(u8, 5 * large));
    for (0..3) |_| {
        const a = try allocator.alignedAlloc(u8, .fromByteUnits(large), large);
        try testing.expect(std.mem.isAligned(@intFromPtr(a.ptr), large));
        allocator.free(a);
    }
}

test "while a block is cut, its rest still counts as kept" {
    if (!works) return;
    if (comptime builtin.os.tag == .windows) return @import("../test_skip.zig").skipNeeding(.linux, "VirtualAlloc blocks are reused whole without cutting");
    const len = 4 * std.heap.pageSize();
    const n = 4000;
    tested(0);
    defer testOver();
    const before = kept.load(.monotonic);
    allocator.free(try allocator.alloc(u8, (n + 100) * len));
    const all = kept.load(.monotonic);
    try testing.expectEqual(before + (n + 100) * len, all);
    const Cutter = struct {
        len: usize,
        begun: Count = .init(0),
        failed: std.atomic.Value(bool) = .init(false),
        parts: [n][]u8 = undefined,

        fn run(c: *@This()) void {
            for (&c.parts, 1..) |*part, i| {
                c.begun.store(i, .seq_cst);
                part.* = allocator.alloc(u8, c.len) catch {
                    part.* = &.{};
                    c.failed.store(true, .monotonic);
                    continue;
                };
            }
        }
    };
    const c = try testing.allocator.create(Cutter);
    defer testing.allocator.destroy(c);
    c.* = .{ .len = len };
    const thread = try std.Thread.spawn(.{}, Cutter.run, .{c});
    var least_seen: usize = std.math.maxInt(usize);
    while (true) {
        // In this order: what is begun later may only add to the sum.
        const now = kept.load(.seq_cst);
        const begun = c.begun.load(.seq_cst);
        least_seen = @min(least_seen, now + begun * len);
        if (begun == n) break;
    }
    thread.join();
    for (c.parts) |part| if (part.len > 0) allocator.free(part);
    try testing.expect(!c.failed.load(.monotonic));
    try testing.expect(least_seen >= all);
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
