//! The ledger of a query's memory ceiling, and the allocator that draws on it. `memory.zig` says how a query uses them.

const std = @import("std");
const builtin = @import("builtin");
const blocking = @import("blocking.zig");
const page_store = @import("pages.zig");

/// One `max_memory` shared by every worker, so required headroom stops scaling with `-j`. What is drawn never exceeds
/// `limit`; only `force` can.
pub const SharedBudget = struct {
    used: std.atomic.Value(usize) = .init(0),
    limit: usize,
    /// The most `used` has been: what the query held at once by the ledger's count (`--profile-summary`).
    peak: std.atomic.Value(usize) = .init(0),
    /// The budget that this one is a part of: what is drawn here is drawn there as well.
    parent: ?*SharedBudget = null,
    /// Blocking, not spun on: every draw and release of a child with a parent takes it. Others use atomics.
    lock: std.Io.Mutex = .init,
    /// What is taken back, piece by piece, before anybody is refused. A child with a parent has none of its own.
    spare: ?Spare = null,

    /// What is not drawn now: a hint for sizing work to fit, not a promise (other holders draw concurrently).
    pub fn available(self: *const SharedBudget) usize {
        if (self.parent) |parent| return parent.available();
        const back = if (self.spare) |spare| spare.bytes(spare.ctx) else 0;
        return self.limit -| (self.used.load(.monotonic) -| back);
    }

    /// `need`, or null and nothing. What is `spare` is given back before anybody is refused.
    pub fn drawExact(self: *SharedBudget, need: usize) ?usize {
        defer self.makeRoom(need);
        return self.drawUnsettled(need);
    }

    /// Pages that others freed may lie beside what is drawn, but never so many that both are more than this budget held
    /// already. `drawFree` sees to that for small draws, of which there are millions: it has just read all that takes.
    /// Whoever draws `drawn` for a block that may be one of those pages has the block first, and then calls this.
    fn makeRoom(self: *const SharedBudget, drawn: usize) void {
        if (drawn < page_store.least) return;
        var root = self;
        while (root.parent) |parent| root = parent;
        page_store.makeRoom(root.used.load(.acquire), root.peak.load(.monotonic), root.limit);
    }

    /// `drawExact`, and `makeRoom` has to follow.
    fn drawUnsettled(self: *SharedBudget, need: usize) ?usize {
        const spare = self.spare orelse return self.drawFree(need);
        if (need > self.limit) return null;
        while (true) {
            if (self.drawFree(need)) |n| return n;
            // Somebody else may just have got the last of it back.
            if (spare.give(spare.ctx) == 0) return self.drawFree(need);
        }
    }

    /// `drawExact` from what is free now. Nobody has to give anything back for it. `makeRoom` has to follow.
    fn drawFree(self: *SharedBudget, need: usize) ?usize {
        if (self.parent) |parent| {
            self.lock.lockUncancelable(blocking.io);
            defer self.lock.unlock(blocking.io);
            const cur = self.used.load(.monotonic);
            if (need > self.limit -| cur) return null;
            if (need > 0) _ = parent.drawUnsettled(need) orelse return null;
            self.used.store(cur + need, .monotonic);
            return need;
        }
        var cur = self.used.load(.monotonic);
        while (cur + need <= self.limit) {
            cur = self.used.cmpxchgWeak(cur, cur + need, .acquire, .monotonic) orelse {
                self.notePeak(cur + need);
                if (need < page_store.least)
                    page_store.makeRoom(cur + need + std.heap.pageSize(), self.peak.load(.monotonic), self.limit);
                return need;
            };
        }
        return null;
    }

    /// Hold `n` whatever the limit: for what is already resident, or must go ahead alone for the query to progress.
    pub fn force(self: *SharedBudget, n: usize) void {
        const now = self.used.fetchAdd(n, .acquire) + n;
        self.notePeak(now);
        page_store.makeRoom(now, self.peak.load(.monotonic), self.limit);
    }

    fn notePeak(self: *SharedBudget, now: usize) void {
        if (now > self.peak.load(.monotonic)) _ = self.peak.fetchMax(now, .monotonic);
    }

    pub fn release(self: *SharedBudget, bytes: usize) void {
        if (bytes == 0) return;
        if (self.parent) |parent| {
            self.lock.lockUncancelable(blocking.io);
            defer self.lock.unlock(blocking.io);
            const cur = self.used.load(.monotonic);
            std.debug.assert(cur >= bytes);
            parent.release(bytes);
            self.used.store(cur - bytes, .monotonic);
            return;
        }
        _ = self.used.fetchSub(bytes, .release); // Whoever sees that they're gone sees where they went: `pages.zig`.
    }
};

/// Memory that only saves work, such as bytes that could be fetched again. A budget that knows of it refuses nobody
/// before all of it is gone, so what fits doesn't depend on it.
pub const Spare = struct {
    ctx: *anyopaque,
    /// Free some and return how much. Zero means that there is nothing left, and that all that others freed is back in
    /// the budget.
    give: *const fn (ctx: *anyopaque) usize,
    /// How much there is now.
    bytes: *const fn (ctx: *anyopaque) usize,
};

/// Spare memory that belongs to one budget and has to count in another one too while that is in use.
pub const Loan = struct {
    spare: Spare,
    budget: *SharedBudget,
    lock: std.Io.Mutex = .init,
    counted: usize = 0,

    /// Count it in `budget`, less what doesn't fit.
    pub fn begin(l: *Loan) void {
        while (true) {
            const n = l.spare.bytes(l.spare.ctx);
            if (n == 0) return;
            if (l.budget.drawFree(n) != null) {
                l.budget.makeRoom(n);
                l.counted = n;
                break;
            }
            _ = l.spare.give(l.spare.ctx);
        }
        l.budget.spare = .{ .ctx = l, .give = give, .bytes = bytes };
    }

    pub fn end(l: *Loan) void {
        l.budget.spare = null;
        l.budget.release(l.counted);
        l.counted = 0;
    }

    fn give(ctx: *anyopaque) usize {
        const l: *Loan = @ptrCast(@alignCast(ctx));
        l.lock.lockUncancelable(blocking.io);
        defer l.lock.unlock(blocking.io);
        const freed = l.spare.give(l.spare.ctx);
        // If it's all gone, so is what somebody else made it free.
        const n = if (freed == 0) l.counted else @min(freed, l.counted);
        l.counted -= n;
        l.budget.release(n);
        return n;
    }

    fn bytes(ctx: *anyopaque) usize {
        const l: *Loan = @ptrCast(@alignCast(ctx));
        l.lock.lockUncancelable(blocking.io);
        defer l.lock.unlock(blocking.io);
        return l.counted;
    }
};

/// The last request that was refused among all who share this. It is for a message, and nothing is decided by it.
pub const Refusal = struct {
    lock: std.Io.Mutex = .init,
    last: ?Request = null,

    pub const Request = struct {
        who: *const Charged,
        /// What the budget held then, what `who` itself held if it knows (`knows_own`), and what was asked for on top.
        held: usize,
        own: usize = 0,
        requested: usize,
    };

    fn set(self: *Refusal, who: *const Charged, requested: usize) void {
        self.lock.lockUncancelable(blocking.io);
        defer self.lock.unlock(blocking.io);
        const held = who.budget.used.load(.monotonic);
        const own = who.used.load(.monotonic);
        // Once something was counted past the limit, every request is refused, and that something is the reason.
        if (self.last != null and held > who.budget.limit) return;
        self.last = .{ .who = who, .held = held, .own = own, .requested = requested };
    }
};

/// An allocator that draws every byte it hands out from `budget` before asking `child`, and gives it back when the
/// memory is freed: for memory whose size is only known as it is allocated (a merge's maps and lists, a sliced row
/// group's pages). A refusal fails the allocation (`OutOfMemory`) and sets `refused`, which its owner turns into
/// `error.ExceededMemoryBudget`: the query's refusal, not the host's. Thread-safe when `child` is.
///
/// Every byte allocated through it must be freed through it, and nothing else freed through it: a free gives back
/// what an allocation drew.
pub const Charged = struct {
    child: std.mem.Allocator,
    budget: *SharedBudget,
    /// Whether it keeps `used`. All who allocate through it write that one number then, for every block. Many workers who
    /// take a small block per group would spend more time waiting for it than working, so it's for few, large blocks.
    knows_own: bool = false,
    /// Live bytes allocated through `allocator()` (does not include `count()`), or 0 if it doesn't keep them.
    used: std.atomic.Value(usize) = .init(0),
    refused: std.atomic.Value(bool) = .init(false),
    /// Where to note a refusal, for an owner who tells what memory ran out for. Several can share it.
    refusal_note: ?*Refusal = null,
    /// Set by the first draw, and kept: whether this allocator has held any of the budget.
    drew: std.atomic.Value(bool) = .init(false),
    /// Whether a block of `large` bytes or more is a mapping of its own instead of a part of `child`. On Linux it grows
    /// by moving its pages, so the old one and the new one are never there together, and only the difference is drawn.
    /// On Windows `pages.zig` reuses whole `VirtualAlloc` blocks and `remap` draws the new size before copying.
    /// Set it before the first allocation.
    maps_large: bool = false,
    /// Whether what it holds is spare. Then nobody gives anything back for it, and it's refused instead.
    is_spare: bool = false,

    /// Heaps map blocks of this size anyway, but none says which ones, or whether growing one made a copy.
    const large = 1 << 20;
    const moves_pages = std.posix.MREMAP != void;

    /// Every block begins at a multiple of this. An arena pads for alignment by where its block begins, so otherwise the
    /// same work could take a few bytes more one time than another, or a whole block.
    const start: std.mem.Alignment = .@"16";

    pub fn allocator(self: *Charged) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    /// `err`, or `error.ExceededMemoryBudget` when it is the out-of-memory this allocator's refusal raised.
    pub fn refusal(self: *const Charged, err: anytype) (@TypeOf(err) || error{ExceededMemoryBudget}) {
        return if (err == error.OutOfMemory and self.refused.load(.monotonic)) error.ExceededMemoryBudget else err;
    }

    fn draw(self: *Charged, n: usize) bool {
        return (if (self.is_spare) self.budget.drawFree(n) else self.budget.drawUnsettled(n)) != null;
    }

    fn take(self: *Charged, n: usize) bool {
        if (self.draw(n)) {
            if (!self.drew.load(.monotonic)) self.drew.store(true, .monotonic);
            return true;
        }
        if (self.refusal_note) |note| note.set(self, n);
        self.refused.store(true, .monotonic);
        return false;
    }

    /// Count `n` bytes that somebody else allocated and that can't be refused any more. False if the budget has no room
    /// for them: a refusal like any other, but the bytes count all the same. `budget.release` gives them back.
    pub fn count(self: *Charged, n: usize) bool {
        defer self.budget.makeRoom(n);
        if (self.take(n)) return true;
        self.budget.force(n);
        return false;
    }

    fn noteOwn(self: *Charged, before: usize, after: usize) void {
        if (self.knows_own) _ = self.used.fetchAdd(after -% before, .monotonic);
    }

    fn isMapped(self: *const Charged, len: usize) bool {
        return (moves_pages or builtin.os.tag == .windows) and self.maps_large and len >= large;
    }

    fn home(self: *const Charged, len: usize) std.mem.Allocator {
        return if (self.isMapped(len)) page_store.allocator else self.child;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *Charged = @ptrCast(@alignCast(ctx));
        if (!self.take(len)) return null;
        defer self.budget.makeRoom(len);
        const p = self.home(len).rawAlloc(len, alignment.max(start), ret) orelse {
            self.budget.release(len);
            return null;
        };
        self.noteOwn(0, len);
        return p;
    }

    /// Never grows a block, although the heap may have room behind it: that depends on what the heap did before, and an
    /// arena sizes its next block by what it could grow. So the same work draws the same.
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *Charged = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len or self.isMapped(new_len) != self.isMapped(memory.len)) return false;
        if (!self.home(new_len).rawResize(memory, alignment.max(start), new_len, ret)) return false;
        self.noteOwn(memory.len, new_len);
        self.budget.release(memory.len - new_len);
        return true;
    }

    /// A block that isn't mapped draws all of its new size before it gives back the old one, whether or not the heap
    /// makes a copy: as much as a new block would take, for the same reason.
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *Charged = @ptrCast(@alignCast(ctx));
        const mapped = self.isMapped(memory.len);
        if (self.isMapped(new_len) != mapped) return null;
        const more = if (new_len <= memory.len) 0 else if (mapped and moves_pages) new_len - memory.len else new_len;
        // Whoever is refused here asks for a new block next, which isn't smaller. That one is noted.
        if (more > 0 and !self.draw(more)) return null;
        defer self.budget.makeRoom(more);
        const p = self.home(new_len).rawRemap(memory, alignment.max(start), new_len, ret) orelse {
            self.budget.release(more);
            return null;
        };
        self.noteOwn(memory.len, new_len);
        self.budget.release(memory.len + more - new_len);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *Charged = @ptrCast(@alignCast(ctx));
        self.home(memory.len).rawFree(memory, alignment.max(start), ret);
        self.noteOwn(memory.len, 0);
        self.budget.release(memory.len);
    }
};

test "blocks in use and kept ones never take more pages than those in use did already" {
    if (!page_store.works) return;
    page_store.begin();
    defer page_store.end();
    const page = std.heap.pageSize();
    const n = 256;
    var budget: SharedBudget = .{ .limit = n * 8 * page };
    var c: Charged = .{ .child = page_store.allocator, .budget = &budget };
    var blocks: [n][]u8 = undefined;
    var most: usize = 0;
    // None of the first ones is long enough for the second ones, each of which leaves most of its last page empty.
    for ([_][2]usize{ .{ n, 8 * page }, .{ n / 8 * 7, 8 * page + 1 }, .{ n, 2 * page }, .{ n, page + 1 } }) |phase| {
        const count, const len = phase;
        var pages: usize = 0;
        for (blocks[0..count]) |*b| {
            b.* = try c.allocator().alloc(u8, len);
            pages += std.mem.alignForward(usize, len, page);
            most = @max(most, pages);
            try std.testing.expect(pages + page_store.keptBytes() <= most);
        }
        for (blocks[0..count]) |b| c.allocator().free(b);
        try std.testing.expect(page_store.keptBytes() <= most);
        try std.testing.expect(page_store.keptBytes() > 0);
    }
}

test "Charged keeps what it holds itself only where that is asked for" {
    for ([_]bool{ false, true }) |knows| {
        var budget: SharedBudget = .{ .limit = 8 << 20 };
        var note: Refusal = .{};
        var c: Charged = .{ .child = std.testing.allocator, .budget = &budget, .refusal_note = &note, .maps_large = true, .knows_own = knows };
        var other: Charged = .{ .child = std.testing.allocator, .budget = &budget };
        const a = c.allocator();
        const beside = try other.allocator().alloc(u8, 1000);
        var list: std.ArrayList(u8) = .empty;
        for ([_]usize{ 100, 5000, 1 << 20, 3 << 20, 2 << 20 }) |n| {
            if (n > list.capacity) try list.ensureTotalCapacityPrecise(a, n) else list.shrinkAndFree(a, n);
            list.items.len = @min(n, list.capacity);
            // The budget counts in any case.
            try std.testing.expectEqual(1000 + list.capacity, budget.used.load(.monotonic));
            try std.testing.expectEqual(if (knows) list.capacity else 0, c.used.load(.monotonic));
        }
        try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 7 << 20));
        try std.testing.expectEqual(if (knows) list.capacity else 0, note.last.?.own);
        try std.testing.expectEqual(1000 + list.capacity, note.last.?.held);
        list.deinit(a);
        other.allocator().free(beside);
        try std.testing.expectEqual(0, c.used.load(.monotonic));
        try std.testing.expectEqual(0, budget.used.load(.monotonic));
    }
}

test "Charged draws what it hands out, gives it back on free, and refuses past the budget" {
    var budget: SharedBudget = .{ .limit = 2000 };
    var note: Refusal = .{};
    var c: Charged = .{ .child = std.testing.allocator, .budget = &budget, .refusal_note = &note, .knows_own = true };
    const a = c.allocator();
    const x = try a.alloc(u8, 600);
    try std.testing.expectEqual(null, note.last);
    try std.testing.expectEqual(@as(usize, 600), budget.used.load(.monotonic));
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 1500));
    try std.testing.expect(c.refused.load(.monotonic));
    try std.testing.expectEqual(&c, note.last.?.who);
    try std.testing.expectEqual(600, note.last.?.held);
    try std.testing.expectEqual(600, note.last.?.own);
    try std.testing.expectEqual(1500, note.last.?.requested);
    try std.testing.expectEqual(error.ExceededMemoryBudget, c.refusal(error.OutOfMemory));
    try std.testing.expectEqual(error.Overflow, c.refusal(error.Overflow));
    try std.testing.expectEqual(@as(usize, 600), budget.used.load(.monotonic));
    // What is there already counts even where it doesn't fit, and then nothing else does.
    try std.testing.expect(c.count(1400));
    try std.testing.expect(!c.count(50));
    try std.testing.expectEqual(2050, budget.used.load(.monotonic));
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 1));
    try std.testing.expectEqual(2000, note.last.?.held);
    try std.testing.expectEqual(50, note.last.?.requested);
    budget.release(1450);
    // A list grown and shrunk through it holds exactly its capacity.
    var list: std.ArrayList(u8) = .empty;
    try list.appendNTimes(a, 7, 300);
    try std.testing.expectEqual(600 + list.capacity, budget.used.load(.monotonic));
    list.shrinkAndFree(a, 10);
    try std.testing.expectEqual(600 + list.capacity, budget.used.load(.monotonic));
    list.deinit(a);
    a.free(x);
    try std.testing.expectEqual(@as(usize, 0), c.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

test "an arena over Charged without growth in place draws the same whatever its child can grow" {
    // A fixed buffer grows its newest allocation in place while it has room; page mappings only within a page.
    const buf = try std.testing.allocator.alloc(u8, 4 << 20);
    defer std.testing.allocator.free(buf);
    var peaks: [2]usize = undefined;
    for (&peaks, 0..) |*peak, i| {
        var fixed: std.heap.FixedBufferAllocator = .init(buf);
        var budget: SharedBudget = .{ .limit = std.math.maxInt(usize) };
        var c: Charged = .{ .child = if (i == 0) fixed.allocator() else std.heap.page_allocator, .budget = &budget };
        var arena = std.heap.ArenaAllocator.init(c.allocator());
        for (0..400) |k| _ = try arena.allocator().alloc(u8, 64 + k * 37 % 3000);
        arena.deinit();
        try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        peak.* = budget.peak.load(.monotonic);
    }
    try std.testing.expectEqual(peaks[0], peaks[1]);
}

test "an arena over Charged draws the same wherever its child's blocks begin" {
    const t = std.testing;
    // One block after another without a gap, from a different place each time.
    var drawn: [8]usize = undefined;
    var memory: [64 << 10]u8 align(64) = undefined;
    for (&drawn, 0..) |*most, k| {
        var room: std.heap.FixedBufferAllocator = .init(memory[8 * k ..]);
        var budget: SharedBudget = .{ .limit = 1 << 20 };
        var charged: Charged = .{ .child = room.allocator(), .budget = &budget };
        var arena: std.heap.ArenaAllocator = .init(charged.allocator());
        defer arena.deinit();
        for (0..200) |i| {
            _ = try arena.allocator().alloc(u8, 1 + i % 23);
            _ = try arena.allocator().create(i128);
        }
        most.* = budget.peak.load(.monotonic);
    }
    for (drawn) |most| try t.expectEqual(drawn[0], most);
}

test "ArrayList over Charged draws identical peak bytes over fresh and fragmented allocators" {
    const H = struct {
        const Outcome = struct {
            peak: usize,
            kept_ptr: bool,
        };

        fn growArrayList(buf: []u8, limit: usize, fragmented: bool) !Outcome {
            var fixed: std.heap.FixedBufferAllocator = .init(buf);
            var budget: SharedBudget = .{ .limit = limit };
            var c: Charged = .{ .child = fixed.allocator(), .budget = &budget };
            const a = c.allocator();
            var list: std.ArrayList(u64) = .empty;
            defer list.deinit(a);
            var prev_cap: usize = 0;
            var first_ptr: ?[*]u64 = null;
            var kept_ptr = true;
            for (0..4096) |i| {
                list.append(a, @intCast(i)) catch |err| return c.refusal(err);
                if (first_ptr == null) first_ptr = list.items.ptr;
                if (list.items.ptr != first_ptr.?) kept_ptr = false;
                if (fragmented and list.capacity != prev_cap) {
                    prev_cap = list.capacity;
                    _ = try fixed.allocator().alloc(u8, 1);
                }
            }
            list.deinit(a);
            list = .empty;
            try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            return .{ .peak = budget.peak.load(.monotonic), .kept_ptr = kept_ptr };
        }
    };
    const buf = try std.testing.allocator.alloc(u8, 1 << 20);
    defer std.testing.allocator.free(buf);

    const fresh = try H.growArrayList(buf, std.math.maxInt(usize), false);
    const frag = try H.growArrayList(buf, std.math.maxInt(usize), true);
    // Fresh child still remapped in place (`kept_ptr == true`), yet both drew the exact same peak (`old + new`).
    try std.testing.expect(fresh.kept_ptr);
    try std.testing.expect(!frag.kept_ptr);
    try std.testing.expectEqual(frag.peak, fresh.peak);

    try std.testing.expectError(error.ExceededMemoryBudget, H.growArrayList(buf, frag.peak - 1, false));
    try std.testing.expectError(error.ExceededMemoryBudget, H.growArrayList(buf, frag.peak - 1, true));
    const exact_fresh = try H.growArrayList(buf, frag.peak, false);
    const exact_frag = try H.growArrayList(buf, frag.peak, true);
    try std.testing.expectEqual(frag.peak, exact_fresh.peak);
    try std.testing.expectEqual(frag.peak, exact_frag.peak);
}

test "a large block over Charged grows by what is new, and by nothing else" {
    if (comptime !Charged.moves_pages) return @import("../test_skip.zig").skipNeeding(.linux, "mremap page growth");
    const t = std.testing;
    for ([_]bool{ true, false }) |maps_large| {
        var budget: SharedBudget = .{ .limit = 20 << 20 };
        var charged: Charged = .{ .child = t.allocator, .budget = &budget, .maps_large = maps_large };
        const a = charged.allocator();
        var list: std.ArrayList(u64) = .empty;
        defer list.deinit(a);
        // It ends at 12 MiB. Beside that, 8 MiB and a half have no room in 20.
        for ([_]usize{ 1 << 10, 1 << 16, 1 << 17, 3 << 17, 17 << 16, 3 << 19 }, 1..) |cells, step| {
            const before = list.items.len;
            const grown = list.ensureTotalCapacityPrecise(a, cells);
            if (step == 6 and !maps_large) {
                try t.expectError(error.OutOfMemory, grown);
                try t.expectEqual(8 * before, budget.used.load(.monotonic));
                break;
            }
            try grown;
            try t.expectEqual(8 * cells, budget.used.load(.monotonic));
            for (list.items, 0..) |x, i| try t.expectEqual(i, x);
            for (before..cells) |i| list.appendAssumeCapacity(i);
        } else {
            try t.expectEqual(12 << 20, budget.peak.load(.monotonic));
            try t.expect(!charged.refused.load(.monotonic));
            // Down again, past the size where it goes back to the heap.
            for ([_]usize{ 1 << 18, 1 << 17, 100 }) |cells| {
                list.shrinkAndFree(a, cells);
                try t.expectEqual(8 * cells, budget.used.load(.monotonic));
                for (list.items, 0..) |x, i| try t.expectEqual(i, x);
            }
        }
    }
}

test "Charged gives back the draw when its child fails" {
    var budget: SharedBudget = .{ .limit = 1 << 20 };
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var c: Charged = .{ .child = failing.allocator(), .budget = &budget };
    try std.testing.expectError(error.OutOfMemory, c.allocator().alloc(u8, 4096));
    try std.testing.expect(!c.refused.load(.monotonic));
    try std.testing.expectEqual(error.OutOfMemory, c.refusal(error.OutOfMemory));
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

test "a budget takes spare memory back before it refuses, and only then" {
    const t = std.testing;
    const Pile = struct {
        budget: *SharedBudget,
        left: usize,
        fn give(ctx: *anyopaque) usize {
            const p: *@This() = @ptrCast(@alignCast(ctx));
            const n = @min(10, p.left);
            p.left -= n;
            p.budget.release(n);
            return n;
        }
        fn bytes(ctx: *anyopaque) usize {
            return @as(*@This(), @ptrCast(@alignCast(ctx))).left;
        }
    };
    var budget: SharedBudget = .{ .limit = 100 };
    var pile: Pile = .{ .budget = &budget, .left = 40 };
    const spare: Spare = .{ .ctx = &pile, .give = Pile.give, .bytes = Pile.bytes };
    budget.force(40);
    budget.spare = spare;
    try t.expectEqual(100, budget.available());
    try t.expectEqual(null, budget.drawFree(61));
    try t.expectEqual(60, budget.drawExact(60));
    try t.expectEqual(40, pile.left);
    try t.expectEqual(5, budget.drawExact(5));
    try t.expectEqual(30, pile.left);
    // More than there can ever be costs nobody anything.
    try t.expectEqual(null, budget.drawExact(101));
    try t.expectEqual(30, pile.left);

    // Counted in a second budget, it's freed in both. What another loan freed is noticed too.
    var second: SharedBudget = .{ .limit = 50 };
    var third: SharedBudget = .{ .limit = 50 };
    var loan: Loan = .{ .spare = spare, .budget = &second };
    var other: Loan = .{ .spare = spare, .budget = &third };
    loan.begin();
    other.begin();
    try t.expectEqual(50, second.available());
    try t.expectEqual(50, second.drawExact(50));
    try t.expectEqual(0, pile.left);
    try t.expectEqual(50, third.drawExact(50));
    try t.expectEqual(null, third.drawExact(1));
    for ([_]*Loan{ &loan, &other }) |one| {
        one.budget.release(50);
        one.end();
        try t.expectEqual(0, one.budget.used.load(.monotonic));
    }
    try t.expectEqual(null, budget.drawExact(36));
    try t.expectEqual(35, budget.drawExact(35));

    // One with too much of it already starts without.
    pile.left = 40;
    budget.used.store(40, .monotonic);
    var small: SharedBudget = .{ .limit = 25 };
    loan = .{ .spare = spare, .budget = &small };
    loan.begin();
    try t.expectEqual(20, small.used.load(.monotonic));
    loan.end();
}

test "a budget within a budget counts its own draws alone, and has no more than the outer one has left" {
    var outer: SharedBudget = .{ .limit = 64 << 10 };
    _ = outer.drawExact(8 << 10).?;
    defer outer.release(8 << 10);

    var inner: SharedBudget = .{ .limit = outer.limit, .parent = &outer };
    var charged: Charged = .{ .child = std.testing.allocator, .budget = &inner };
    const ca = charged.allocator();

    const a1 = try ca.alloc(u8, 16 << 10);
    // Somebody else draws from the outer one meanwhile.
    _ = outer.drawExact(12 << 10).?;
    try std.testing.expectEqual(@as(usize, 36 << 10), outer.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 16 << 10), inner.used.load(.monotonic));
    try std.testing.expectError(error.OutOfMemory, ca.alloc(u8, 40 << 10));
    try std.testing.expect(charged.refused.load(.monotonic));

    ca.free(a1);
    try std.testing.expectEqual(@as(usize, 0), inner.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 20 << 10), outer.used.load(.monotonic));
    outer.release(12 << 10);
    try std.testing.expect(outer.peak.load(.monotonic) >= 36 << 10);
}
