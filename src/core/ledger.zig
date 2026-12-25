//! The ledger of a query's memory ceiling, and the allocator that draws on it. `memory.zig` says how a query uses them.

const std = @import("std");
const blocking = @import("blocking.zig");

/// One `max_memory` shared by every group table filling in parallel, so required headroom stops scaling with `-j`
/// (see `scan.zig`). Usage never exceeds `limit`, but admission near it is approximate — tables draw in blocks and can
/// sit on part of one — because exact per-entry accounting would put a contended atomic on every insertion. Stranded
/// residue is at most ~5% of the budget in aggregate regardless of worker count (see `blockFor`).
pub const SharedBudget = struct {
    // 16-aligned so an inline distinct acc can use bit 3 of this pointer as a flag (`DistinctAcc.table_flag`).
    used: std.atomic.Value(usize) align(16) = .init(0),
    limit: usize,
    block: usize = 64 * 1024,
    /// The last serial grouping pass cannot strand speculative credit in per-group DISTINCT sets.
    exact_sets: bool = false,
    /// The most `used` has been: what the query held at once by the ledger's count (`--profile-summary`).
    peak: std.atomic.Value(usize) = .init(0),
    /// A private scan's funded floor. Its parent holds max(funded, used); room past the floor is borrowed exactly.
    /// The lock serializes cancellation against the owning worker's draws and frees. Ordinary ledgers use atomics.
    parent: ?*SharedBudget = null,
    funded: usize = 0,
    /// Blocking, not spun on: every draw and release of a child with a parent takes it.
    funding_lock: std.Io.Mutex = .init,
    /// What is taken back, piece by piece, before anybody is refused. A child with a parent has none of its own.
    spare: ?Spare = null,

    fn lockFunding(self: *SharedBudget) void {
        self.funding_lock.lockUncancelable(blocking.io);
    }

    fn unlockFunding(self: *SharedBudget) void {
        self.funding_lock.unlock(blocking.io);
    }

    /// Stop protecting the floor, preserving the parent's charge for every live allocation. Future draws use
    /// whatever the parent has available, just as they did before the private plan was offered.
    pub fn releaseFloor(self: *SharedBudget) void {
        const parent = self.parent orelse return;
        self.lockFunding();
        defer self.unlockFunding();
        parent.release(self.funded -| self.used.load(.monotonic));
        self.funded = 0;
    }

    /// Return an empty child's floor to prepaid credit on the same parent, without exposing it to borrowers.
    /// Publish credit before dropping the floor; the child's lock prevents a draw against both representations.
    pub fn transferIdleFloor(self: *SharedBudget, credit: *std.atomic.Value(usize)) void {
        if (self.parent == null) return;
        self.lockFunding();
        defer self.unlockFunding();
        std.debug.assert(self.used.load(.monotonic) == 0);
        _ = credit.fetchAdd(self.funded, .monotonic);
        self.funded = 0;
    }

    /// Slices use protected room rather than competing for borrowed headroom needed by whole row groups.
    /// A cancelled private plan has no floor and falls through to the ordinary ledger.
    pub fn sliceAvailable(self: *const SharedBudget) usize {
        if (self.parent != null) {
            const mutable = @constCast(self);
            mutable.lockFunding();
            defer mutable.unlockFunding();
            if (self.funded > 0) return self.funded -| self.used.load(.monotonic);
        }
        return self.available();
    }

    /// Blocks keep the shared counter off the per-group path: the counter is cheap, but many workers invalidating one
    /// cache line is not. The cap stops a barely-grouping worker from stranding quota an active table needs.
    const BlockMax: usize = 64 * 1024;

    /// Caps blocks so all tables together strand at most ~5% of the budget. A per-worker fraction would be far wider:
    /// early workers can reserve most of the pool between them.
    pub fn blockFor(limit: usize, n_tables: usize) usize {
        return @max(1, @min(BlockMax, limit / @max(1, n_tables) / 20));
    }

    fn blockSize(self: *const SharedBudget) usize {
        return self.block;
    }

    /// Near the ceiling, held slack can fail a table while total use is under the limit, so blocks are dropped once
    /// the pool is tight — exact admission where it is observable, atomic off the hot path elsewhere.
    pub fn tight(self: *const SharedBudget) bool {
        if (self.parent) |parent| return parent.tight();
        return self.used.load(.monotonic) >= self.limit - self.limit / 4;
    }

    /// What is not drawn now: a hint for sizing work to fit, not a promise (other holders draw concurrently).
    pub fn available(self: *const SharedBudget) usize {
        if (self.parent) |parent| {
            const mutable = @constCast(self);
            mutable.lockFunding();
            defer mutable.unlockFunding();
            return (self.funded -| self.used.load(.monotonic)) + parent.available();
        }
        const back = if (self.spare) |spare| spare.bytes(spare.ctx) else 0;
        return self.limit -| (self.used.load(.monotonic) -| back);
    }

    /// `draw` of exactly `need`, never a block: for holders too many to each strand a block's slack, such as the
    /// per-partition lists of every worker.
    pub fn drawExact(self: *SharedBudget, need: usize) ?usize {
        const spare = self.spare orelse return self.drawFree(need);
        if (need > self.limit) return null;
        while (true) {
            if (self.drawFree(need)) |n| return n;
            // Somebody else may just have got the last of it back.
            if (spare.give(spare.ctx) == 0) return self.drawFree(need);
        }
    }

    /// `drawExact` from what is free now. Nobody has to give anything back for it.
    pub fn drawFree(self: *SharedBudget, need: usize) ?usize {
        if (self.parent) |parent| {
            self.lockFunding();
            defer self.unlockFunding();
            const cur = self.used.load(.monotonic);
            if (need > self.limit -| cur) return null;
            const extra = @max(cur + need, self.funded) - @max(cur, self.funded);
            if (extra > 0) _ = parent.drawExact(extra) orelse return null;
            self.used.store(cur + need, .monotonic);
            return need;
        }
        var cur = self.used.load(.monotonic);
        while (cur + need <= self.limit) {
            cur = self.used.cmpxchgWeak(cur, cur + need, .monotonic, .monotonic) orelse {
                self.notePeak(cur + need);
                return need;
            };
        }
        return null;
    }

    /// Hold `n` whatever the limit: for what is already resident, or must go ahead alone for the query to progress.
    pub fn force(self: *SharedBudget, n: usize) void {
        self.notePeak(self.used.fetchAdd(n, .monotonic) + n);
    }

    fn notePeak(self: *SharedBudget, now: usize) void {
        if (now > self.peak.load(.monotonic)) _ = self.peak.fetchMax(now, .monotonic);
    }

    pub fn draw(self: *SharedBudget, need: usize) ?usize {
        if (self.parent) |parent| {
            const first = if (parent.tight()) need else @max(need, parent.blockSize());
            return self.drawExact(first) orelse self.drawExact(need);
        }
        const first: usize = if (self.tight()) need else @max(need, self.blockSize());
        for ([_]usize{ first, need }) |want| {
            var cur = self.used.load(.monotonic);
            while (cur + want <= self.limit) {
                if (self.used.cmpxchgWeak(cur, cur + want, .monotonic, .monotonic)) |actual| {
                    cur = actual;
                    continue;
                }
                self.notePeak(cur + want);
                return want;
            }
        }
        return if (self.spare == null) null else self.drawExact(need);
    }

    pub fn release(self: *SharedBudget, bytes: usize) void {
        if (bytes == 0) return;
        if (self.parent) |parent| {
            self.lockFunding();
            defer self.unlockFunding();
            const cur = self.used.load(.monotonic);
            std.debug.assert(cur >= bytes);
            parent.release(@max(cur, self.funded) - @max(cur - bytes, self.funded));
            self.used.store(cur - bytes, .monotonic);
            return;
        }
        _ = self.used.fetchSub(bytes, .monotonic);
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
    /// Whether a block of `large` bytes or more is a mapping of its own instead of a part of `child`. It grows by
    /// moving its pages, so the old one and the new one are never there together, and only the difference is drawn.
    /// Set it before the first allocation. Without `mremap` it changes nothing.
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
        return (if (self.is_spare) self.budget.drawFree(n) else self.budget.drawExact(n)) != null;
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
        if (self.take(n)) return true;
        self.budget.force(n);
        return false;
    }

    fn noteOwn(self: *Charged, before: usize, after: usize) void {
        if (self.knows_own) _ = self.used.fetchAdd(after -% before, .monotonic);
    }

    fn isMapped(self: *const Charged, len: usize) bool {
        return moves_pages and self.maps_large and len >= large;
    }

    fn home(self: *const Charged, len: usize) std.mem.Allocator {
        return if (self.isMapped(len)) std.heap.page_allocator else self.child;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *Charged = @ptrCast(@alignCast(ctx));
        if (!self.take(len)) return null;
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
        const more = if (new_len <= memory.len) 0 else if (mapped) new_len - memory.len else new_len;
        // Whoever is refused here asks for a new block next, which isn't smaller. That one is noted.
        if (more > 0 and !self.draw(more)) return null;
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

test "a decoder borrows above its floor and cancellation preserves every live charge" {
    var parent: SharedBudget = .{ .limit = 1000 };
    _ = parent.drawExact(200).?;
    var worker: SharedBudget = .{ .limit = parent.limit, .parent = &parent, .funded = 200 };
    _ = worker.drawExact(600).?;
    try std.testing.expectEqual(@as(usize, 600), parent.used.load(.monotonic));
    try std.testing.expect(worker.drawExact(401) == null);
    try std.testing.expectEqual(@as(usize, 600), worker.used.load(.monotonic));
    worker.release(550);
    try std.testing.expectEqual(@as(usize, 200), parent.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 150), worker.sliceAvailable());
    worker.releaseFloor();
    try std.testing.expectEqual(@as(usize, 50), parent.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 950), worker.sliceAvailable());
    _ = worker.draw(300).?;
    try std.testing.expectEqual(@as(usize, 350), parent.used.load(.monotonic));
    worker.release(350);
    worker.releaseFloor();
    try std.testing.expectEqual(@as(usize, 0), parent.used.load(.monotonic));
}

test "a borrowed decode refusal leaves the other worker's sliced room protected" {
    var parent: SharedBudget = .{ .limit = 1000 };
    _ = parent.drawExact(400).?;
    var workers = [_]SharedBudget{
        .{ .limit = parent.limit, .parent = &parent, .funded = 200 },
        .{ .limit = parent.limit, .parent = &parent, .funded = 200 },
    };
    _ = workers[0].drawExact(800).?;
    try std.testing.expect(workers[1].drawExact(201) == null);
    _ = workers[1].drawExact(workers[1].sliceAvailable()).?;
    try std.testing.expectEqual(parent.limit, parent.used.load(.monotonic));
    for (&workers) |*w| {
        w.release(w.used.load(.monotonic));
        w.releaseFloor();
    }
    try std.testing.expectEqual(@as(usize, 0), parent.used.load(.monotonic));
}

test "cancelling a decoder floor while its worker holds memory refunds only unused room" {
    const Context = struct {
        budget: *SharedBudget,
        live: std.atomic.Value(bool) = .init(false),
        cancelled: std.atomic.Value(bool) = .init(false),

        fn run(ctx: *@This()) void {
            _ = ctx.budget.drawExact(4096).?;
            ctx.live.store(true, .release);
            while (!ctx.cancelled.load(.acquire)) std.Thread.yield() catch {};
            ctx.budget.release(4096);
        }
    };
    var parent: SharedBudget = .{ .limit = 1 << 20 };
    defer std.debug.assert(parent.used.load(.monotonic) == 0);
    _ = parent.drawExact(1 << 18).?;
    var worker: SharedBudget = .{ .limit = parent.limit, .parent = &parent, .funded = 1 << 18 };
    defer worker.releaseFloor();
    var ctx: Context = .{ .budget = &worker };
    const thread = try std.Thread.spawn(.{}, Context.run, .{&ctx});
    defer thread.join();
    while (!ctx.live.load(.acquire)) std.Thread.yield() catch {};
    worker.releaseFloor();
    const charged = parent.used.load(.monotonic);
    ctx.cancelled.store(true, .release);
    try std.testing.expectEqual(@as(usize, 4096), charged);
}

test "a child drops table slack when its parent is tight" {
    var parent: SharedBudget = .{ .limit = 1000 };
    _ = parent.drawExact(200).?;
    var child: SharedBudget = .{ .limit = parent.limit, .parent = &parent, .funded = 200 };
    const rest = parent.drawExact(600).?;
    try std.testing.expect(child.tight());
    parent.release(rest);
    try std.testing.expect(!child.tight());
    child.releaseFloor();
    try std.testing.expectEqual(@as(usize, 0), parent.used.load(.monotonic));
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
