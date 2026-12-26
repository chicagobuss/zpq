//! Where many rows are cut into pieces that follow each other in some order, so that several workers can each put one
//! in order.
//!
//! The cuts are rows of the set itself, picked by where they stand in the input. So they don't depend on the workers.
//! Where many rows are equal, their places in the input decide, and no piece gets all of them.
const std = @import("std");
const C = @import("../contract.zig");
const heads = @import("heads.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");
const Allocator = std.mem.Allocator;

/// So many rows are looked at to find a cut.
const samples = 16;
/// Into so many slots of the same width the numbers from the first cut to the last one fall.
const slots = 4096;

/// What puts rows in order: first the partition, which so many columns in front are the key of, then the keys.
pub const By = struct { partition: usize = 0, keys: []const heads.Key };

/// Where a row belongs among others: by partition, then by the keys, then by its place in the input. If two have the
/// same hash or the same head, what they were made of can still differ.
pub const Mark = struct {
    /// Of the partition.
    hash: u64 = 0,
    /// Of the first key.
    head: u64 = 0,
    /// The run that the row is in, in the order of the input, and its place in the chunk.
    at: u64,
    of: *const kept.Rows,
    row: u32,

    /// Whether rows are equal if these are.
    const Exact = struct { hash: bool, head: bool };

    pub fn placeOf(run: usize, place: usize) u64 {
        return @as(u64, run) << 32 | place;
    }

    fn order(a: Mark, b: Mark, by: By, exact: Exact) std.math.Order {
        if (a.hash != b.hash) return std.math.order(a.hash, b.hash);
        if (!exact.hash) {
            const found = a.partitionOrder(b, by);
            if (found != .eq) return found;
        }
        if (a.head != b.head) return std.math.order(a.head, b.head);
        if (!exact.head) {
            const found = heads.order(by.keys, a.of, a.row, b.of, b.row);
            if (found != .eq) return found;
        }
        return std.math.order(a.at, b.at);
    }

    pub fn partitionOrder(a: Mark, b: Mark, by: By) std.math.Order {
        return for (0..by.partition) |column| {
            const found = rows.order(a.of.value(column, a.row), b.of.value(column, b.row), false, true);
            if (found != .eq) break found;
        } else .eq;
    }

    fn both(a: Mark) u128 {
        return @as(u128, a.hash) << 64 | a.head;
    }
};

/// The rows where the pieces begin, without the first piece.
pub const Cuts = struct {
    by: By,
    /// Copies of them.
    rows: kept.Rows,
    marks: []Mark = &.{},
    /// By cut, for the search: its hash and head. Behind the last one follow `most` that nothing is more than.
    both: []u128 = &.{},
    exact: Mark.Exact = .{ .hash = false, .head = false },
    /// By slot: how many cuts lie in those before it. A row's slot is found from its hash if there are partitions, and
    /// from its head if not. So only the few cuts of one slot have to be searched, of which none has more than `most`.
    before: []u16 = &.{},
    most: u32 = 0,
    low: u64 = 0,
    width: u6 = 0,

    /// There are none yet.
    pub fn init(a: Allocator, of: *const kept.Rows, by: By) !Cuts {
        const lanes = try a.alloc(C.Lane, of.columns.len);
        defer a.free(lanes);
        for (lanes, of.columns) |*lane, column| lane.* = column.lane;
        return .{ .by = by, .rows = try .init(a, lanes, of.shift) };
    }

    pub fn deinit(cuts: *Cuts) void {
        const a = cuts.rows.a;
        a.free(cuts.marks);
        a.free(cuts.both);
        a.free(cuts.before);
        cuts.rows.deinit();
    }

    /// Find rows that cut `all` into so many pieces of about the same size, or fewer if there are fewer rows.
    pub fn find(cuts: *Cuts, scratch: Allocator, all: *const kept.Rows, pieces: usize) !void {
        const by = cuts.by;
        cuts.exact = .{
            .hash = by.partition == 0 or by.partition == 1 and !all.columns[0].nulls and switch (all.columns[0].lane) {
                .boolean, .int, .double => true,
                .wide, .bytes => false,
            },
            .head = heads.sayAll(all, by.keys),
        };
        // One row from each of so many stretches of the input, not always the same one, or rows that repeat could all
        // be picked from one spot.
        const picked = try scratch.alloc(Mark, @min(pieces * samples, all.len));
        const items = try scratch.alloc(heads.Item, picked.len);
        const numbers = try scratch.alloc(u32, picked.len);
        var random: std.Random.DefaultPrng = .init(all.len);
        var run: usize = 0;
        var before: usize = 0;
        for (picked, items, numbers, 0..) |*mark, *item, *number, i| {
            const from = i * all.len / picked.len;
            const to = (i + 1) * all.len / picked.len;
            const n = from + random.random().uintLessThan(usize, to - from);
            while (n - before >= all.runs.items[run].len) : (run += 1) before += all.runs.items[run].len;
            const place = all.runs.items[run].place + n - before;
            number.* = all.number(all.runs.items[run].chunk, place);
            item.* = .{ .head = 0, .row = number.* };
            mark.* = .{ .at = Mark.placeOf(run, place), .of = all, .row = number.* };
        }
        if (by.keys.len > 0) heads.fill(all, by.keys[0], items);
        for (picked, items) |*mark, item| mark.head = item.head;
        if (by.partition > 0) {
            const hashes = try scratch.alloc(u64, picked.len);
            const tile = try all.gather(scratch, numbers);
            const every: rows.Indices = .{ .range = .{ .start = 0, .len = picked.len } };
            rows.hash(.{ .columns = tile.columns[0..by.partition] }, every, .equal, hashes, null);
            for (picked, hashes) |*mark, hash| mark.hash = hash;
        }
        std.mem.sortUnstable(Mark, picked, cuts.*, earlier);

        const count = @min(pieces, picked.len) - 1;
        const chosen = try scratch.alloc(Mark, count);
        const lanes = try scratch.alloc(u32, count);
        for (chosen, lanes, numbers[0..count], 1..) |*mark, *lane, *number, i| {
            mark.* = picked[i * picked.len / (count + 1)];
            lane.* = @intCast(i - 1);
            number.* = mark.row;
        }
        const a = cuts.rows.a;
        cuts.marks = try a.alloc(Mark, count);
        const copies = try all.gather(scratch, numbers[0..count]);
        const names = try scratch.alloc(u32, count);
        try cuts.rows.append(copies, copies.columns, .of(lanes), names);
        for (cuts.marks, chosen, names) |*mark, one, name| {
            mark.* = one;
            mark.of = &cuts.rows;
            mark.row = name;
        }

        cuts.low = cuts.firstOf(cuts.marks[0]);
        const range = cuts.firstOf(cuts.marks[count - 1]) - cuts.low;
        cuts.width = @intCast(64 - @as(u7, @clz(range)) -| std.math.log2_int(usize, slots));
        cuts.before = try a.alloc(u16, slots + 1);
        @memset(cuts.before, 0);
        for (cuts.marks) |mark| cuts.before[cuts.slotOf(cuts.firstOf(mark)) + 1] += 1;
        for (cuts.before[0..slots], cuts.before[1..]) |sum, *some| {
            cuts.most = @max(cuts.most, some.*);
            some.* += sum;
        }
        cuts.both = try a.alloc(u128, count + cuts.most);
        @memset(cuts.both[count..], std.math.maxInt(u128));
        for (cuts.both[0..count], cuts.marks) |*both, mark| both.* = mark.both();
    }

    fn firstOf(cuts: *const Cuts, mark: Mark) u64 {
        return if (cuts.by.partition > 0) mark.hash else mark.head;
    }

    inline fn slotOf(cuts: *const Cuts, first: u64) usize {
        return @intCast(@min(first -| cuts.low >> cuts.width, slots - 1));
    }

    fn earlier(cuts: Cuts, x: Mark, y: Mark) bool {
        return x.order(y, cuts.by, cuts.exact) == .lt;
    }

    /// How many cuts have less than each of these rows by hash and head. All rows take a step of the search before any
    /// takes the next one: which way a row goes can't be guessed, so there must be no branch on it. Only partitions
    /// have hashes.
    pub fn countLess(cuts: *const Cuts, hashes: ?[]const u64, items: []const heads.Item, counts: []u32) void {
        std.debug.assert((hashes == null) == (cuts.by.partition == 0));
        if (hashes) |some| {
            for (counts, some) |*from, hash| from.* = cuts.before[cuts.slotOf(hash)];
        } else for (counts, items) |*from, item| from.* = cuts.before[cuts.slotOf(item.head)];
        var left = cuts.most;
        while (left > 0) {
            const half = (left + 1) / 2;
            if (hashes) |some| {
                for (counts, some, items) |*from, hash, item| cuts.step(from, half, @as(u128, hash) << 64 | item.head);
            } else for (counts, items) |*from, item| cuts.step(from, half, item.head);
            left -= half;
        }
    }

    inline fn step(cuts: *const Cuts, from: *u32, half: u32, row: u128) void {
        const less = cuts.both[from.* + half - 1] < row;
        from.* += half & (0 -% @as(u32, @intFromBool(less)));
    }

    /// Which piece a row belongs to: the one that begins with the last cut that doesn't come after it. So many cuts
    /// have less by hash and head.
    pub fn pieceOf(cuts: *const Cuts, row: Mark, less: u32) usize {
        const wanted = row.both();
        var from: usize = less;
        const both = cuts.both[0..cuts.marks.len];
        if (from == both.len or both[from] != wanted) return from;
        shapes.mark(.window_cut_by_value, 1);
        var to = std.sort.upperBound(u128, both, wanted, orderOf);
        while (from < to) {
            const middle = from + (to - from) / 2;
            if (cuts.marks[middle].order(row, cuts.by, cuts.exact) == .gt) to = middle else from = middle + 1;
        }
        return from;
    }

    fn orderOf(x: u128, y: u128) std.math.Order {
        return std.math.order(x, y);
    }
};
