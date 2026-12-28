//! Which keys have the most rows? Answered by all workers, in eight bytes for each row and none for its key.
//!
//! Each worker writes down the hash of every row's key, in a list for each share of the hashes. When all rows have come,
//! the shares are counted one by one, each in a table that fits into a worker's cache. So it is known how many rows each
//! hash has, and what the smallest number is that enough of them reach. Whoever groups the rows after this leaves out
//! those that have fewer (`contract.Cells`).
//!
//! If there is only one key and it comes as codes, the rows are counted by their codes first, and what is written down
//! is the hash of each value and its number, once for all rows with the same dictionary.
//!
//! `cells.zig` does this for one worker in a fixed amount of memory, which is enough only if some keys have many rows.
const std = @import("std");
const c = @import("../contract.zig");
const cells = @import("cells.zig");
const hw = @import("../../core/hw.zig");
const lists_of = @import("lists.zig");
const rows = @import("rows.zig");
const Codes = @import("block.zig").Codes;
const countRows = @import("group_coded.zig").countRows;
const stage = @import("../stage.zig");
const Lists = lists_of.Lists;
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;

/// An entry in a list is a hash, but for its last bits.
const form: lists_of.Form = .hashes;
/// What an entry says besides the hash, in its lowest bits: how many rows had that, as far as it counts.
const full = std.math.maxInt(u16);
/// With more than one group of so many it takes no longer to make all of them.
const part = 8;
/// A worker's own cache counts as at least so large, and as no larger in an attempt with fixed sizes. That takes the most
/// shares and the smallest chunks, so no other attempt with one worker needs less.
const least_cache = 256 << 10;

fn entryOf(hash: u64, n: u64) u64 {
    return hash & ~@as(u64, full) | @min(n, full);
}

/// Up to that every number of rows is a step of its own. From there on there are half as many up to each number twice as
/// large, so those of a step are nearly the same.
const exact = 16;
const steps = stepOf(full) + 1;

pub fn stepOf(n: u64) usize {
    if (n < exact) return @intCast(n);
    const half = exact / 2;
    const twice = std.math.log2_int(u64, n / exact); // how often it is twice as large as `exact`
    const high: usize = @intCast(n >> twice + 1); // from `half` to just below `exact`
    return exact + @as(usize, twice) * half + (high - half);
}

/// The smallest number that has this step.
pub fn firstOf(step: usize) u64 {
    if (step < exact) return step;
    const half = exact / 2;
    const of = step - exact;
    return @as(u64, half + of % half) << @intCast(1 + of / half);
}

pub const Sizes = struct {
    lists: Lists.Plan,

    /// `n`: about how many rows come, if the files say so.
    pub fn of(n: ?u64, memory: usize, workers: usize, cache: usize) Sizes {
        // A share's table has two entries for each row, and the ends of the lists have to be at hand all the time.
        const bytes = (n orelse 1 << 27) *| (2 * @sizeOf(u64));
        const most = Lists.maxShares(cache, memory, workers, true);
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
    return startWith(step, lease, workers, evaluator, .of(step.op.cells.rows, lease.bytes, workers, cache));
}

/// `sizes`: for a test, so that few rows are many shares.
pub fn startWith(step: c.Step, lease: c.Lease, workers: usize, evaluator: c.Evaluator, sizes: Sizes) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Writing);
    errdefer a.destroy(s);
    s.* = .{ .plan = step.op.cells, .lease = lease, .workers = undefined };
    s.workers = try a.alloc(Writing.Worker, workers);
    errdefer a.free(s.workers);
    for (s.workers, 0..) |*w, n| {
        errdefer for (s.workers[0..n]) |*other| other.free();
        w.* = .{
            .shared = s,
            .scratch = .of(a, lease.bytes, workers),
            .asked = undefined,
            .lists = undefined,
            .hasher = undefined,
            .hashes = .{ .a = a },
        };
        w.lists = try .init(a, &form, sizes.lists, 0);
        errdefer w.lists.deinit();
        w.hasher = try .init(a, s.plan.keys.len);
        errdefer w.hasher.deinit();
        w.asked = try .init(a, evaluator, s.plan, lease.bytes, workers);
    }
    return stage.running(Writing, s);
}

const Writing = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    plan: c.CellsPlan,
    lease: c.Lease,
    workers: []Worker,
    /// The shares that somebody counts or has counted.
    begun: std.atomic.Value(usize) = .init(0),
    /// Over all shares that are counted: how many hashes had about so many rows (`stepOf`). They can't be more than there
    /// are addresses, because the lists hold them all until the end, in eight bytes each.
    by_count: [steps]std.atomic.Value(usize) = @splat(.init(0)),
    heavy: []u64 = &.{},

    pub const Worker = struct {
        shared: *Writing,
        scratch: Scratch,
        asked: cells.Asked,
        lists: Lists,
        hasher: cells.Hasher,
        /// Of the values in the dictionary that the only key has now.
        hashes: cells.ByCode(u64),
        /// By the same code: how many rows have come since these were last written down, and how many those are in all.
        counts: std.ArrayList(u32) = .empty,
        counted: usize = 0,
        /// Whether all of that is in the lists.
        written: bool = false,
        /// Entries of the tables whose hash may have enough rows.
        found: std.ArrayList(u64) = .empty,
        /// None of those had fewer when they were last gone through.
        least: u64 = 2,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const keys = try w.asked.keys(s.plan, input, .{ .allocator = a, .bytes = s.lease.bytes });
            if (cells.codesOf(keys)) |codes| {
                try w.countCodes(keys[0], codes, input);
                return .{};
            }
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
                var room: [rows.block]u64 = undefined;
                const hashes = room[0..lanes.each.len];
                try w.hasher.of(keys, input, lanes, hashes);
                for (hashes) |*hash| hash.* = entryOf(hash.*, 1);
                try w.lists.addHashes(hashes);
                mark(.cells_written, hashes.len);
            }
            return .{};
        }

        fn countCodes(w: *Worker, key: c.Column, codes: Codes, input: c.Tile) !void {
            const most = std.math.maxInt(u32);
            const same = w.hashes.has(codes, input.segment);
            if (!same or input.len > most - w.counted) try w.writeCounts();
            if (!same) {
                w.counts.clearRetainingCapacity();
                try w.counts.appendNTimes(w.shared.lease.allocator, 0, codes.len() + 1);
                try w.hashes.begin(codes, input.segment);
            }
            w.counted += input.len;
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
                var buffer: [rows.block]u32 = undefined;
                const places = codes.places(lanes, &buffer);
                if (countRows(w.counts.items, places)) w.hashes.learn(key, places, lanes, Itself{});
                mark(.cells_by_code, places.len);
            }
        }

        const Itself = struct {
            pub fn of(_: Itself, hash: u64) u64 {
                return hash;
            }
        };

        /// The dictionary may end, so what was counted by its codes goes to the lists.
        fn writeCounts(w: *Worker) !void {
            if (w.counted == 0) return;
            w.counted = 0;
            var room: [rows.block]u64 = undefined;
            var n: usize = 0;
            for (w.counts.items, w.hashes.known.of) |*count_, hash| {
                if (count_.* == 0) continue;
                room[n] = entryOf(hash, count_.*);
                count_.* = 0;
                n += 1;
                if (n < room.len) continue;
                try w.lists.addHashes(&room);
                n = 0;
            }
            if (n > 0) try w.lists.addHashes(room[0..n]);
        }

        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            const a = s.lease.allocator;
            if (!w.written) {
                try w.writeCounts();
                w.freeKeys();
                w.written = true;
                return .again; // a share can't be counted before all of its entries are there
            }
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
                while (walk.next()) |some| for (some.first[0..some.len]) |more| {
                    var at: usize = @intCast(more << known >> shift);
                    // The last bits, where the number is, tell no two hashes apart. If two had all others in common,
                    // both would count as one with more rows than either has, and the groups would show it.
                    while (true) : (at = (at + 1) & (table.len - 1)) {
                        const entry = table[at];
                        if (entry == 0) {
                            table[at] = more;
                        } else if ((entry ^ more) & ~@as(u64, full) == 0) {
                            table[at] = entryOf(entry, (entry & full) + (more & full));
                        } else continue;
                        break;
                    }
                };
            }
            // Most entries have the same few numbers, or nothing. In one list each would wait for the one before it.
            var by_count: [4][steps]usize = @splat(@splat(0));
            for (table, 0..) |entry, i| by_count[i % by_count.len][stepOf(entry & full)] += 1;
            for (s.by_count[1..], 1..) |*all, step| {
                var more: usize = 0;
                for (&by_count) |*some| more += some[step];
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

        /// What only rows need that are still to come.
        fn freeKeys(w: *Worker) void {
            const a = w.shared.lease.allocator;
            w.scratch.release();
            w.asked.deinit(a);
            w.hasher.deinit();
            w.hasher = .{ .a = a, .seen = &.{} };
            w.hashes.deinit();
            w.counts.deinit(a);
            w.counts = .empty;
        }

        fn free(w: *Worker) void {
            w.found.deinit(w.shared.lease.allocator);
            w.freeKeys();
            w.lists.deinit();
            w.scratch.deinit();
        }
    };

    /// About the largest number of rows that as many hashes as wanted have had so far, and never less than two.
    fn leastFor(s: *const Writing) u64 {
        var n: usize = 0;
        var step: usize = steps - 1;
        while (step > 2) : (step -= 1) {
            n += s.by_count[step].load(.monotonic);
            if (n >= s.plan.wanted) break;
        }
        return firstOf(step);
    }

    pub fn seal(s: *Writing) !c.Outcome {
        const a = s.lease.allocator;
        const least = s.leastFor();
        var all: usize = 0;
        var left: usize = 0;
        for (s.by_count[1..], 1..) |*n, step| {
            all += n.load(.monotonic);
            if (step >= stepOf(least)) left += n.load(.monotonic);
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
        for ([_]usize{ 256 << 10, 512 << 10, 1 << 20, 3 << 20 }) |cache| for ([_]usize{ 512 << 20, 3 << 30 }) |memory| {
            const plan = Sizes.of(n, memory, workers, cache).lists;
            try t.expect(std.math.isPowerOfTwo(plan.shares) and plan.shares >= 16 and plan.shares <= Lists.maxShares(cache, memory, workers, true));
            try t.expect(std.math.isPowerOfTwo(plan.chunk) and plan.chunk >= Lists.smallest and plan.chunk <= Lists.largest);
        };
    };
    try t.expectEqual(2048, Sizes.of(100_000_000, 3 << 30, 8, 512 << 10).lists.shares);
    try t.expectEqual(2048, Sizes.of(100_000_000, 3 << 30, 8, 1 << 20).lists.shares);
    try t.expectEqual(512, Sizes.of(100_000_000, 1 << 30, 16, 512 << 10).lists.shares);
    try t.expectEqual(512, Sizes.of(100_000_000, 3 << 30, 128, 512 << 10).lists.shares);
}

test "each number of rows has a step, and no step before it has a larger one" {
    const t = std.testing;
    var last: usize = 0;
    for (1..full + 1) |n| {
        const step = stepOf(n);
        try t.expect(step == last or step == last + 1);
        try t.expectEqual(if (step == last) firstOf(last) else n, firstOf(step));
        try t.expect(n - firstOf(step) <= n / 8);
        last = step;
    }
    try t.expectEqual(steps, last + 1);
}
