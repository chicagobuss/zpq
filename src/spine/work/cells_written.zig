//! Which keys have the most rows? Answered by all workers, in eight bytes for each row and none for its key.
//!
//! Each worker writes down the hash of every row's key, in a list for each share of the hashes. When all rows have come,
//! the shares are counted one by one, each in a table that fits into a worker's cache. So it is known how many rows each
//! hash has, and what the smallest number is that enough of them reach. Whoever groups the rows after this leaves out
//! those that have fewer (`contract.Cells`).
//!
//! `cells.zig` does this for one worker in a fixed amount of memory, which is enough only if some keys have many rows.
const std = @import("std");
const c = @import("../contract.zig");
const cells = @import("cells.zig");
const hw = @import("../../core/hw.zig");
const lists_of = @import("lists.zig");
const rows = @import("rows.zig");
const stage = @import("../stage.zig");
const Lists = lists_of.Lists;
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;

/// A row in a list is its hash.
const form: lists_of.Form = .hashes;
/// What an entry of the table says besides the hash, in its lowest bits: how many rows had that, as far as it counts.
const full = std.math.maxInt(u8);
/// With more than one group of so many it takes no longer to make all of them.
const part = 8;
/// A worker's own cache counts as at least so large, and as no larger in an attempt with fixed sizes. That takes the most
/// shares and the smallest chunks, so no other attempt with one worker needs less.
const least_cache = 256 << 10;

pub const Sizes = struct {
    lists: Lists.Plan,

    /// `n`: about how many rows come, if the files say so.
    pub fn of(n: ?u64, workers: usize, cache: usize) Sizes {
        // A share's table has two entries for each row, and the ends of the lists have to be at hand all the time.
        const bytes = (n orelse 1 << 27) *| (2 * @sizeOf(u64));
        const most = std.math.floorPowerOfTwo(usize, @max(256, cache / 1024));
        const wanted = std.math.cast(usize, bytes / @max(1, cache)) orelse most;
        const shares = std.math.ceilPowerOfTwo(usize, std.math.clamp(wanted, 16, most)) catch unreachable;
        // Half of a list's last chunk stays empty, which should be little beside the others.
        const each = std.math.cast(usize, bytes / 2 / workers / shares / 8) orelse Lists.largest;
        const chunk = std.math.floorPowerOfTwo(usize, std.math.clamp(each, Lists.smallest, Lists.largest));
        return .{ .lists = .{ .shares = shares, .chunk = chunk } };
    }
};

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const cache = if (lease.least) least_cache else @max(least_cache, hw.l2BytesPerWorkerOrDefault());
    return startWith(step, lease, workers, evaluator, .of(step.op.cells.rows, workers, cache));
}

/// `sizes`: for a test, so that few rows are many shares.
pub fn startWith(step: c.Step, lease: c.Lease, workers: usize, evaluator: c.Evaluator, sizes: Sizes) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Writing);
    errdefer a.destroy(s);
    s.* = .{ .plan = step.op.cells, .evaluator = evaluator, .lease = lease, .workers = undefined };
    s.workers = try a.alloc(Writing.Worker, workers);
    errdefer a.free(s.workers);
    for (s.workers, 0..) |*w, n| {
        errdefer for (s.workers[0..n]) |*other| other.free();
        w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers), .lists = undefined, .hasher = undefined };
        w.lists = try .init(a, &form, sizes.lists, 0);
        errdefer w.lists.deinit();
        w.hasher = try .init(a, s.plan.keys.len);
    }
    return stage.running(Writing, s);
}

const Writing = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    plan: c.CellsPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    workers: []Worker,
    /// The shares that somebody counts or has counted.
    begun: std.atomic.Value(usize) = .init(0),
    /// Over all shares that are counted: how many hashes had so many rows. They can't be more than there are addresses,
    /// because the lists hold them all until the end, in eight bytes each.
    by_count: [full + 1]std.atomic.Value(usize) = @splat(.init(0)),
    heavy: []u64 = &.{},

    pub const Worker = struct {
        shared: *Writing,
        scratch: Scratch,
        lists: Lists,
        hasher: cells.Hasher,
        /// Entries of the tables whose hash may have enough rows.
        found: std.ArrayList(u64) = .empty,
        /// None of those had fewer when they were last gone through.
        least: u64 = 2,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
                var room: [rows.block]u64 = undefined;
                const hashes = room[0..lanes.each.len];
                try w.hasher.of(keys, input, lanes, hashes);
                try w.lists.addHashes(hashes);
                mark(.cells_written, hashes.len);
            }
            return .{};
        }

        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            const a = s.lease.allocator;
            w.scratch.release();
            w.hasher.deinit();
            w.hasher = .{ .a = a, .seen = &.{} };
            const shares = w.lists.ends.len;
            var table: []u64 = &.{};
            defer a.free(table);
            while (true) {
                const share = s.begun.fetchAdd(1, .monotonic);
                if (share >= shares) return .done;
                var n: usize = 0;
                for (s.workers) |*from| {
                    var walk = from.lists.of(share);
                    while (walk.next()) |some| n += some.len;
                }
                if (n == 0) continue;
                const len = try std.math.ceilPowerOfTwo(usize, 2 * n);
                if (table.len < len) {
                    a.free(table);
                    table = &.{};
                    table = try a.alloc(u64, len);
                }
                try w.count(share, table[0..len]);
            }
        }

        fn count(w: *Worker, share: usize, table: []u64) !void {
            const s = w.shared;
            @memset(table, 0);
            // The first bits are the same in all of a share.
            const known: u6 = @intCast(std.math.log2_int(usize, w.lists.ends.len));
            const shift: u6 = @intCast(64 - @as(u7, std.math.log2_int(usize, table.len)));
            for (s.workers) |*from| {
                var walk = from.lists.of(share);
                while (walk.next()) |some| for (some.first[0..some.len]) |hash| {
                    var at: usize = @intCast(hash << known >> shift);
                    // The last bits, where the number goes, tell no two hashes apart. If two had all others in common,
                    // both would count as one with more rows than either has, and the groups would show it.
                    const own = hash & ~@as(u64, full);
                    while (true) : (at = (at + 1) & (table.len - 1)) {
                        const entry = table[at];
                        if (entry & full == 0) {
                            table[at] = own | 1;
                        } else if (entry & ~@as(u64, full) == own) {
                            table[at] = entry + @intFromBool(entry & full != full);
                        } else continue;
                        break;
                    }
                };
            }
            var by_count: [full + 1]usize = @splat(0);
            for (table) |entry| by_count[@intCast(entry & full)] += 1;
            for (by_count[1..], s.by_count[1..]) |more, *all| {
                if (more > 0) _ = all.fetchAdd(more, .monotonic);
            }
            // It only gets larger as more shares are counted. So most of those that can't have enough go right away.
            const least = s.leastFor();
            for (table) |entry| if (entry & full >= least) try w.found.append(s.lease.allocator, entry);
            if (least == w.least) return;
            w.least = least;
            var kept: usize = 0;
            for (w.found.items) |entry| {
                w.found.items[kept] = entry;
                kept += @intFromBool(entry & full >= least);
            }
            w.found.items.len = kept;
        }

        fn free(w: *Worker) void {
            w.found.deinit(w.shared.lease.allocator);
            w.hasher.deinit();
            w.lists.deinit();
            w.scratch.deinit();
        }
    };

    /// The largest number of rows that as many hashes as wanted have had so far, and never less than two.
    fn leastFor(s: *const Writing) u64 {
        var n: usize = 0;
        var least: u64 = full;
        while (least > 2) : (least -= 1) {
            n += s.by_count[@intCast(least)].load(.monotonic);
            if (n >= s.plan.wanted) break;
        }
        return least;
    }

    pub fn seal(s: *Writing) !c.Outcome {
        const a = s.lease.allocator;
        const least = s.leastFor();
        var all: usize = 0;
        var left: usize = 0;
        for (s.by_count[1..], 1..) |*n, rows_each| {
            all += n.load(.monotonic);
            if (rows_each >= least) left += n.load(.monotonic);
        }
        if (left > all / part or s.plan.must_repeat and left < s.plan.wanted) return .{ .not_proven = .proof };
        // So many bits that hardly any other key shares one with those that are left.
        const bits = std.math.ceilPowerOfTwo(u64, @as(u64, @max(1, left)) *| 256) catch return error.OutOfMemory;
        const heavy = try a.alloc(u64, @intCast(std.math.clamp(bits, 1 << 12, 1 << 30) / 64));
        @memset(heavy, 0);
        for (s.workers) |*w| for (w.found.items) |entry| if (entry & full >= least) {
            const cell = cells.cellOf(entry, heavy.len * 64);
            heavy[@intCast(cell >> 6)] |= @as(u64, 1) << @truncate(cell);
        };
        for (s.workers) |*w| w.free();
        a.free(s.workers);
        s.workers = &.{};
        s.heavy = heavy;
        return .{ .sealed = .{ .cells = .{ .heavy = heavy, .least = least } } };
    }

    pub fn deinit(s: *Writing) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| w.free();
        a.free(s.workers);
        a.free(s.heavy);
        a.destroy(s);
    }
};

test "a share's table fits into the cache, and the ends of all lists do" {
    const t = std.testing;
    for ([_]?u64{ 0, 1, 1000, 1 << 20, 100_000_000, 1 << 40, null }) |n| for ([_]usize{ 1, 8, 64 }) |workers| {
        for ([_]usize{ 256 << 10, 1 << 20, 3 << 20 }) |cache| {
            const plan = Sizes.of(n, workers, cache).lists;
            try t.expect(std.math.isPowerOfTwo(plan.shares) and plan.shares >= 16 and plan.shares * 1024 <= 2 * cache);
            try t.expect(std.math.isPowerOfTwo(plan.chunk) and plan.chunk >= Lists.smallest and plan.chunk <= Lists.largest);
        }
    };
    try t.expectEqual(1024, Sizes.of(100_000_000, 8, 1 << 20).lists.shares);
}
