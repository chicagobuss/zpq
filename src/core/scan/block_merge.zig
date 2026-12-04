const std = @import("std");
const testing = std.testing;
const expr_agg = @import("../expr/agg.zig");
const blocking = @import("../blocking.zig");
const mergeOwnedAccumulator = @import("owned_merge.zig").mergeOwnedAccumulator;

/// Ordered GROUP BY whose results depend on the order partials meet in (`orderSensitive`): each finished block merges
/// into the answer strictly in block order, as soon as every block before it has, and its own table is freed. A worker
/// starts block `b` only once `b` is fewer than `ahead` blocks past the first unmerged one, so at most `ahead` block
/// tables are alive beside the merged ones, about what one table per worker holds.
///
/// The answer is `parts`, split by key hash so every key is in one part only. Each part takes the blocks in block
/// order, one worker at a time, so a key's partials meet in block order however many parts there are, and finishing
/// workers merge different parts at once: one merged table made the merge serial, the whole query's wall with
/// millions of groups. A worker leaves a part another is merging to it, and goes back to its rows: waiting on a part
/// lock queued the workers behind whichever had the longest run of blocks to merge.
///
/// With one merged table, a block past the first unmerged one starts only when the ledger can hold it beside the
/// blocks before it and the merge's next growth (`roomFor`): a scan that cannot be read again after a refusal (a
/// windowed S3 read) must not need more than the loaded host's `ahead` blocks alive at once would. The first unmerged
/// block always starts, so a tight budget narrows the scan toward one block at a time and never stalls it.
///
/// A worker ahead of the window sleeps on `moved` rather than spinning: with more workers than free CPUs (an
/// oversubscribed or virtualised host) a yielding waiter takes the CPU the merging worker needs to let it go.
pub const BlockMerge = struct {
    tables: []expr_agg.GroupTable,
    parts: []expr_agg.GroupTable,
    calls: []const expr_agg.AggCall,
    gpa: std.mem.Allocator,
    done: []std.atomic.Value(bool),
    /// Per block, written before its `done`: its groups in part order (`Split`).
    splits: []Split,
    /// Per block, where each part's groups start in its split: `parts.len + 1` entries a block.
    starts: []u32,
    /// Per block, the parts that have yet to merge it; the part that takes it to zero frees the block.
    left: []std.atomic.Value(u32),
    retired: []std.atomic.Value(bool),
    /// Per part, owned by its drainer: the next block it merges.
    part_next: []usize,
    /// Per part, the finishes asking it to merge since its drainer last looked; the one that raises it from zero
    /// drains the part (`request`).
    want: []std.atomic.Value(u32),
    /// Charged for the splits; a refused split leaves each part to pick its keys from the whole block.
    budget: ?*expr_agg.SharedBudget,
    /// The first block not yet merged by every part.
    next: std.atomic.Value(usize) = .init(0),
    ahead: usize,
    lock: std.Io.Mutex = .init,
    /// Held by a finisher merging into the one part, when there is one (`request`).
    merge_lock: std.Io.Mutex = .init,
    failed: std.atomic.Value(bool) = .init(false),
    failed_from: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// A part's merge failed part-way: no part merges again, as the query fails.
    merge_failed: std.atomic.Value(bool) = .init(false),
    /// Bumped whenever `next` advances or a worker fails: the word `awaitTurn` sleeps on.
    moved: std.atomic.Value(u32) = .init(0),
    /// What the ledger gave the biggest finished block's table, and the one merged table after the last block merged
    /// into it: the sizes `roomFor` plans the next block and the merge's growth by.
    block_charge: std.atomic.Value(usize) = .init(0),
    merged_charge: std.atomic.Value(usize) = .init(0),

    const Split = struct {
        /// The block's groups, by part; empty with one part, or when the budget refused it.
        ids: []u32 = &.{},
        /// Each group's `insertHash`, by group.
        hashes: []u64 = &.{},
        charge: usize = 0,
    };

    /// How many parts the merge of an ordered GROUP BY on `workers` workers splits into under a ledger of `limit`
    /// bytes: a few per worker, so a busy part leaves others free, and one for one worker. A part's fixed cost (its
    /// first key-arena chunk and a block of slack) stays within a twentieth of the ledger, as `SharedBudget.blockFor`
    /// keeps the tables' slack, so a small budget that fits one table is not spent on empty parts.
    pub fn partsFor(workers: usize, limit: usize) usize {
        if (workers <= 1) return 1;
        var n: usize = @min(parts_max, std.math.ceilPowerOfTwoAssert(usize, workers * 4));
        while (n > 1 and n * part_cost > limit / 20) n /= 2;
        return n;
    }

    pub const parts_max = 64;
    const part_cost = 2 * expr_agg.KeyArena.chunk_size;

    /// `parts` is a power of two at most `parts_max`, each part empty and set up as the answer's table.
    pub fn init(
        arena: std.mem.Allocator,
        gpa: std.mem.Allocator,
        tables: []expr_agg.GroupTable,
        parts: []expr_agg.GroupTable,
        calls: []const expr_agg.AggCall,
        ahead: usize,
        budget: ?*expr_agg.SharedBudget,
    ) !BlockMerge {
        std.debug.assert(std.math.isPowerOfTwo(parts.len) and parts.len <= parts_max);
        const n = tables.len;
        const m: BlockMerge = .{
            .tables = tables,
            .parts = parts,
            .calls = calls,
            .gpa = gpa,
            .done = try arena.alloc(std.atomic.Value(bool), n),
            .splits = try arena.alloc(Split, n),
            .starts = try arena.alloc(u32, n * (parts.len + 1)),
            .left = try arena.alloc(std.atomic.Value(u32), n),
            .retired = try arena.alloc(std.atomic.Value(bool), n),
            .part_next = try arena.alloc(usize, parts.len),
            .want = try arena.alloc(std.atomic.Value(u32), parts.len),
            .budget = budget,
            .ahead = ahead,
        };
        @memset(m.done, .init(false));
        @memset(m.splits, .{});
        @memset(m.left, .init(@intCast(parts.len)));
        @memset(m.retired, .init(false));
        @memset(m.part_next, 0);
        @memset(m.want, .init(0));
        return m;
    }

    /// Frees what a failed scan left split.
    pub fn deinit(self: *BlockMerge) void {
        for (self.splits) |*s| self.freeSplit(s);
    }

    /// Wait until block `b` may start; false once another worker has failed.
    pub fn awaitTurn(self: *BlockMerge, b: usize) bool {
        while (true) {
            // Read `moved` before the condition: a merge or failure between the two changes it, and the wait returns.
            const seen = self.moved.load(.acquire);
            if (self.failed.load(.acquire) and b >= self.failed_from.load(.acquire)) return false;
            if (b < self.next.load(.acquire) + self.ahead and self.roomFor(b)) return true;
            blocking.io.futexWaitUncancelable(u32, &self.moved.raw, seen);
        }
    }

    /// Whether block `b` may start. A block past the first unmerged one needs the ledger's room for itself and each
    /// block between, as big as the biggest finished so far, and for the merged table to grow by about its own size
    /// (the old and new arrays it holds together while it does). One part only: a scan with parts can run again.
    fn roomFor(self: *const BlockMerge, b: usize) bool {
        const budget = self.budget orelse return true;
        const first = self.next.load(.acquire);
        if (self.parts.len != 1 or b <= first) return true;
        const need = (b - first + 1) * self.block_charge.load(.monotonic) + self.merged_charge.load(.monotonic);
        return budget.used.load(.monotonic) +| need <= budget.limit;
    }

    /// Block `b` is complete: split it by part, then ask every part to merge each block ready for it.
    pub fn finish(self: *BlockMerge, b: usize) !void {
        _ = self.block_charge.fetchMax(self.tables[b].max_memory_bytes, .monotonic);
        self.split(b);
        self.done[b].store(true, .release);
        for (0..self.parts.len) |i| try self.request((b + i) & (self.parts.len - 1));
    }

    fn partOf(self: *const BlockMerge, hash: u64) usize {
        // The top bits: a part's own slots and fingerprints come from the low ones.
        return @intCast(@as(u128, hash) * self.parts.len >> 64);
    }

    fn split(self: *BlockMerge, b: usize) void {
        const np = self.parts.len;
        const starts = self.starts[b * (np + 1) ..][0 .. np + 1];
        const src = &self.tables[b];
        const n = src.groupCount();
        @memset(starts, 0);
        if (np == 1 or n == 0) return;
        const bytes = n * (@sizeOf(u32) + @sizeOf(u64));
        const charge = if (self.budget) |budget| budget.drawExact(bytes) orelse return else 0;
        const s = &self.splits[b];
        s.charge = charge;
        s.hashes = self.gpa.alloc(u64, n) catch return self.freeSplit(s);
        s.ids = self.gpa.alloc(u32, n) catch return self.freeSplit(s);
        for (s.hashes, 0..) |*h, g| {
            h.* = self.parts[0].insertHash(src.keyAt(g));
            starts[self.partOf(h.*) + 1] += 1;
        }
        for (1..np + 1) |p| starts[p] += starts[p - 1];
        var at: [parts_max]u32 = undefined;
        @memcpy(at[0..np], starts[0..np]);
        for (s.hashes, 0..) |h, g| {
            const p = self.partOf(h);
            s.ids[at[p]] = @intCast(g);
            at[p] += 1;
        }
    }

    fn freeSplit(self: *BlockMerge, s: *Split) void {
        self.gpa.free(s.ids);
        self.gpa.free(s.hashes);
        if (self.budget) |budget| budget.release(s.charge);
        s.* = .{};
    }

    /// Part `p` merges every block ready for it: here, unless a worker is merging to it already. That worker takes
    /// the request too, as it leaves only once no request came while it merged.
    ///
    /// One part is the single merged table, merged as it always was: a finisher waits its turn on `merge_lock` instead
    /// of starting another block beside the merge, so the blocks alive at once, and the budget the query needs, are
    /// the single table's.
    fn request(self: *BlockMerge, p: usize) !void {
        if (self.parts.len == 1) {
            self.merge_lock.lockUncancelable(blocking.io);
            defer self.merge_lock.unlock(blocking.io);
            return self.drain(p);
        }
        // The 0 -> 1 increment owns the part; each later one is a request its owner sees in the CAS below, which
        // fails and drains again. acq_rel on both sides orders `part_next` and the part's table between owners, and a
        // block's `done` (release in `finish`) before the drain that reads it.
        var seen = self.want[p].fetchAdd(1, .acq_rel) + 1;
        if (seen != 1) return;
        while (true) {
            try self.drain(p);
            if (self.merge_failed.load(.acquire)) return;
            seen = self.want[p].cmpxchgStrong(seen, 0, .acq_rel, .acquire) orelse return;
        }
    }

    /// Merge into part `p` every block ready for it, in block order. Its caller owns the part.
    fn drain(self: *BlockMerge, p: usize) !void {
        var n = self.part_next[p];
        while (n < self.tables.len and self.done[n].load(.acquire)) : (n += 1) {
            if (self.merge_failed.load(.acquire)) return;
            errdefer self.merge_failed.store(true, .release);
            try self.mergePart(n, p);
            if (self.parts.len == 1) self.merged_charge.store(self.parts[0].max_memory_bytes, .monotonic);
            self.part_next[p] = n + 1;
            // acq_rel: every part's reads of block `n` happen before the last part's free of it.
            if (self.left[n].fetchSub(1, .acq_rel) == 1) self.retire(n);
        }
    }

    fn mergePart(self: *BlockMerge, b: usize, p: usize) !void {
        const src = &self.tables[b];
        const s = &self.splits[b];
        if (self.parts.len == 1) {
            for (0..src.groupCount()) |g| try self.mergeGroup(p, src, g, null);
        } else if (s.ids.len == 0) {
            for (0..src.groupCount()) |g| {
                const h = self.parts[p].insertHash(src.keyAt(g));
                if (self.partOf(h) == p) try self.mergeGroup(p, src, g, h);
            }
        } else {
            const starts = self.starts[b * (self.parts.len + 1) ..];
            for (s.ids[starts[p]..starts[p + 1]]) |g| try self.mergeGroup(p, src, g, s.hashes[g]);
        }
    }

    fn mergeGroup(self: *BlockMerge, p: usize, src: *expr_agg.GroupTable, g: usize, hash: ?u64) !void {
        const dst = &self.parts[p];
        const key = src.keyAt(g);
        const id = if (hash) |h|
            try dst.getOrInsertHashed(key, self.calls, src.first.items[g], h)
        else
            try dst.getOrInsert(key, self.calls, src.first.items[g]);
        const len = self.calls.len;
        const d = dst.accumulators.items[@as(usize, id) * len ..][0..len];
        for (d, src.accumulators.items[g * len ..][0..len]) |*x, *sa| {
            try expr_agg.mergePersistent(x, sa, self.gpa, mergeOwnedAccumulator);
        }
    }

    /// Every part has merged block `b`: free it, and move `next` past every block freed by now.
    fn retire(self: *BlockMerge, b: usize) void {
        self.freeSplit(&self.splits[b]);
        const src = &self.tables[b];
        src.deinit();
        src.* = expr_agg.GroupTable.init(self.gpa, 0);
        self.retired[b].store(true, .release);
        self.lock.lockUncancelable(blocking.io);
        defer self.lock.unlock(blocking.io);
        var n = self.next.load(.monotonic);
        const was = n;
        while (n < self.tables.len and self.retired[n].load(.acquire)) n += 1;
        if (n == was) return;
        self.next.store(n, .release);
        self.wake();
    }

    pub fn fail(self: *BlockMerge) void {
        self.failFrom(0);
    }

    pub fn failFrom(self: *BlockMerge, b: usize) void {
        _ = self.failed_from.fetchMin(b, .acq_rel);
        self.failed.store(true, .release);
        self.wake();
    }

    fn wake(self: *BlockMerge) void {
        _ = self.moved.fetchAdd(1, .release);
        blocking.io.futexWake(u32, &self.moved.raw, std.math.maxInt(u32));
    }
};

test "an ordered merge's waiting worker sleeps until the block before its window merges, and wakes on failure" {
    const gpa = testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var tables: [3]expr_agg.GroupTable = .{ .init(gpa, 0), .init(gpa, 0), .init(gpa, 0) };
    defer for (&tables) |*t| t.deinit();
    var merged = [_]expr_agg.GroupTable{.init(gpa, 0)};
    defer merged[0].deinit();
    var m: BlockMerge = try .init(arena.allocator(), gpa, &tables, &merged, &.{}, 1, null);
    defer m.deinit();
    const Waiter = struct {
        fn run(merge: *BlockMerge, b: usize, got: *std.atomic.Value(u8)) void {
            got.store(if (merge.awaitTurn(b)) 1 else 2, .release);
        }
    };
    try testing.expect(m.awaitTurn(0));
    var got: std.atomic.Value(u8) = .init(0);
    const t = try std.Thread.spawn(.{}, Waiter.run, .{ &m, 1, &got });
    // Block 1 may not start while block 0 is unmerged.
    for (0..20) |_| {
        try testing.io.sleep(.fromMilliseconds(1), .awake);
        try testing.expectEqual(@as(u8, 0), got.load(.acquire));
    }
    try m.finish(0);
    t.join();
    try testing.expectEqual(@as(u8, 1), got.load(.acquire));
    try testing.expectEqual(@as(usize, 1), m.next.load(.acquire));

    var failed: std.atomic.Value(u8) = .init(0);
    const t2 = try std.Thread.spawn(.{}, Waiter.run, .{ &m, 2, &failed });
    try testing.io.sleep(.fromMilliseconds(2), .awake);
    try testing.expectEqual(@as(u8, 0), failed.load(.acquire));
    m.fail();
    t2.join();
    try testing.expectEqual(@as(u8, 2), failed.load(.acquire));
}

test "a later failed ordered block cannot cancel an earlier block before it starts" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var tables: [3]expr_agg.GroupTable = undefined;
    var merged: [1]expr_agg.GroupTable = undefined;
    var m: BlockMerge = try .init(arena.allocator(), testing.allocator, &tables, &merged, &.{}, 3, null);
    m.failFrom(2);
    try testing.expect(m.awaitTurn(0));
    try testing.expect(m.awaitTurn(1));
    try testing.expect(!m.awaitTurn(2));
    m.failFrom(1);
    m.failFrom(2);
    try testing.expect(!m.awaitTurn(1));
    try testing.expect(m.awaitTurn(0));
}

test "with one merged table, a block past the first unmerged starts only where the ledger holds it and the merge's growth" {
    const gpa = testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var tables: [4]expr_agg.GroupTable = @splat(.init(gpa, 0));
    defer for (&tables) |*t| t.deinit();
    var merged = [_]expr_agg.GroupTable{.init(gpa, 0)};
    defer merged[0].deinit();
    var budget: expr_agg.SharedBudget = .{ .limit = 1000 };
    var m: BlockMerge = try .init(arena.allocator(), gpa, &tables, &merged, &.{}, tables.len, &budget);
    defer m.deinit();
    // Nothing finished yet: no sizes to plan by.
    try testing.expect(m.roomFor(3));
    m.block_charge.store(100, .monotonic);
    m.merged_charge.store(300, .monotonic);
    // Block 1 needs itself and block 0 (200 bytes) beside the merged table's growth (300); block 2 one block more.
    budget.used.store(500, .monotonic);
    try testing.expect(m.roomFor(1));
    budget.used.store(501, .monotonic);
    try testing.expect(!m.roomFor(1));
    budget.used.store(400, .monotonic);
    try testing.expect(m.roomFor(2));
    budget.used.store(401, .monotonic);
    try testing.expect(!m.roomFor(2));
    // The first unmerged block always starts, however full the ledger is.
    budget.used.store(5000, .monotonic);
    try testing.expect(m.awaitTurn(0));
    // And a scan of parts, which can run again after a refusal, is not held back.
    var parts = [_]expr_agg.GroupTable{ .init(gpa, 0), .init(gpa, 0) };
    defer for (&parts) |*t| t.deinit();
    var many: BlockMerge = try .init(arena.allocator(), gpa, &tables, &parts, &.{}, tables.len, &budget);
    defer many.deinit();
    many.block_charge.store(100, .monotonic);
    try testing.expect(many.roomFor(3));
}

/// Merges `blocks` blocks of float sums over overlapping keys into `n_parts` parts, finishing the blocks in reverse,
/// and returns each key's merged sum bits and first position, by key.
fn mergedSums(n_parts: usize, budget: ?*expr_agg.SharedBudget, out: []?[2]u64) !void {
    const gpa = testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const calls = [_]expr_agg.AggCall{.{ .func = .sum, .arg = null, .where = null, .alias = "s", .result = .f64 }};
    var tables: [5]expr_agg.GroupTable = @splat(.init(gpa, 1 << 30));
    defer for (&tables) |*t| t.deinit();
    var parts: [8]expr_agg.GroupTable = @splat(.init(gpa, 1 << 30));
    defer for (parts[0..n_parts]) |*t| t.deinit();
    var key: [24]u8 = undefined;
    for (&tables, 0..) |*t, b| for (0..out.len) |i| {
        // Each block holds a different subset of the keys, inserted in a different order.
        const k = (i * 7 + b * 13) % out.len;
        if ((k + b) % 3 == 0) continue;
        const name = try std.fmt.bufPrint(&key, "key-{d:0>16}-{d}", .{ k * 2654435761 % 1000003, k });
        const id = try t.getOrInsert(name, &calls, b * 1000 + i);
        t.accumulators.items[id] = .{ .sum_f = expr_agg.F64Sum.init(@as(f64, @floatFromInt(k + 1)) / 7.0 + @as(f64, @floatFromInt(b)) * 1e-3) };
    };
    var m: BlockMerge = try .init(arena.allocator(), gpa, &tables, parts[0..n_parts], &calls, tables.len, budget);
    defer m.deinit();
    var b: usize = tables.len;
    while (b > 0) {
        b -= 1;
        try m.finish(b);
    }
    try testing.expectEqual(tables.len, m.next.load(.acquire));
    @memset(out, null);
    for (parts[0..n_parts]) |*p| for (0..p.groupCount()) |g| {
        const k = try std.fmt.parseInt(usize, p.keyAt(g)[std.mem.lastIndexOfScalar(u8, p.keyAt(g), '-').? + 1 ..], 10);
        try testing.expect(out[k] == null);
        out[k] = .{ @bitCast(p.accumulators.items[g].sum_f.?.result()), p.first.items[g] };
    };
}

test "an ordered merge splits into a few parts a worker, one on one worker, and few where the budget is small" {
    try testing.expectEqual(@as(usize, 1), BlockMerge.partsFor(1, 12 << 30));
    try testing.expectEqual(@as(usize, 8), BlockMerge.partsFor(2, 12 << 30));
    try testing.expectEqual(@as(usize, 64), BlockMerge.partsFor(16, 12 << 30));
    try testing.expectEqual(@as(usize, 32), BlockMerge.partsFor(16, 100 << 20));
    try testing.expectEqual(@as(usize, 1), BlockMerge.partsFor(2, 2300 << 10));
}

test "parts merge every key's partials in block order, whatever the parts, and without a split the budget refuses" {
    var one: [300]?[2]u64 = undefined;
    var many: [300]?[2]u64 = undefined;
    try mergedSums(1, null, &one);
    for ([_]usize{ 2, 8 }) |n| {
        try mergedSums(n, null, &many);
        try testing.expectEqualSlices(?[2]u64, &one, &many);
    }
    var none: expr_agg.SharedBudget = .{ .limit = 0 };
    try mergedSums(8, &none, &many);
    try testing.expectEqualSlices(?[2]u64, &one, &many);
    try testing.expectEqual(@as(usize, 0), none.used.load(.monotonic));
}
