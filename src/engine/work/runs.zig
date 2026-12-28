//! Groups found by the row before. As long as the keys of a row group don't go down, a row whose key is that of the
//! last one belongs to the same group, and any other begins a new one. So nothing is looked up, and no hash table is
//! made.
//!
//! What the rows of a row group have shown of each other, they haven't of all others. Its first and its last group may
//! go on elsewhere, so these two go to the worker's own table. Those between are complete if no other row can have
//! their key: if no two row groups overlap by the lowest and the highest key that was read. So those are noted of row
//! groups that go another way, too. If any overlap, all groups go to the worker's own table in the end. The footers only
//! say whether to try: see `GroupPlan.apart`.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const turns_of = @import("turns.zig");
const Block = @import("block.zig").Block;
const groups_of = @import("group_table.zig");
const Part = groups_of.Part;

/// The lowest and the highest key that the rows of a row group had.
const Stretch = struct {
    low: i64,
    high: i64,
};

/// The stretches of all workers.
pub const Stretches = struct {
    lock: turns_of.Lock = .{},
    /// Sorted, as long as none overlap.
    all: std.ArrayList(Stretch) = .empty,
    /// Whether no row comes this way any more, because two have more in common than an end, or because some rows went
    /// by without saying what keys they have. The groups that are there aren't whole then.
    over: std.atomic.Value(bool) = .init(false),
    /// Whether a group was left out before all rows were there (`GroupPlan.having`). Another row can only belong to it if
    /// it's over. Both together, and the proof has failed.
    left_out: std.atomic.Value(bool) = .init(false),

    pub fn deinit(s: *Stretches, a: std.mem.Allocator) void {
        s.all.deinit(a);
    }

    fn add(s: *Stretches, a: std.mem.Allocator, new: Stretch) !void {
        s.lock.take();
        defer s.lock.give();
        if (s.over.load(.monotonic)) return;
        const at = std.sort.lowerBound(Stretch, s.all.items, new, order);
        const after = at == 0 or s.all.items[at - 1].high <= new.low;
        const before = at == s.all.items.len or new.high <= s.all.items[at].low;
        if (!after or !before) return s.over.store(true, .monotonic);
        try s.all.insert(a, at, new);
    }

    fn order(new: Stretch, other: Stretch) std.math.Order {
        const low = std.math.order(new.low, other.low);
        return if (low == .eq) std.math.order(new.high, other.high) else low;
    }
};

/// One worker's.
pub const Runs = struct {
    /// Its complete groups, and those of the stretch at hand from `first` on. It never has slots.
    part: Part,
    first: usize = 0,
    /// How many rows have found their group here.
    found: u64 = 0,
    rg_found: u64 = 0,
    /// How many scanned rows belong to the groups still held here.
    read: u64 = 0,
    rg_read: u64 = 0,
    /// The keys of the row group at hand so far. Null if it has had none but NULL.
    now: ?Stretch = null,
    segment: ?u64 = null,
    way: Way = .none,
    /// Whether a key went down or was NULL. Then it's likely to happen again, so this worker only `notes` from then on.
    failed: bool = false,

    /// What the rows of a row group do.
    const Way = enum {
        /// They find their group by the row before.
        find,
        /// They go another way, but which keys they have still matters to the groups of others.
        note,
        none,
    };

    pub fn deinit(r: *Runs) void {
        r.part.deinit();
    }

    /// The group of each row. Returns the rows that begin one, or null if a key goes down or is NULL. Then nothing has
    /// changed.
    pub fn find(r: *Runs, key: c.Column, lanes: rows.Lanes, groups: []u32, new: []u32) ?[]u32 {
        if (key.valid.len > 0) for (lanes.each) |lane| if (!c.isSet(key.valid, lane)) return null;
        var room: [rows.block]i64 = undefined;
        const keys: []const i64 = switch (Block(i64).of(key, lanes)) {
            .plain => |all| all.each,
            inline else => |some| blk: {
                for (room[0..lanes.each.len], 0..) |*x, i| x.* = some.at(i).?;
                break :blk room[0..lanes.each.len];
            },
        };
        var down = if (r.now) |now| keys[0] < now.high else false;
        for (keys[0 .. keys.len - 1], keys[1..]) |x, y| down = down or y < x;
        if (down) return null;
        if (r.now == null) r.first = r.part.len();
        // Before the first group of all this is the one before zero, which no row gets.
        const before = @as(u32, @intCast(r.part.len())) -% 1;
        var last = if (r.now) |now| now.high else ~keys[0];
        var n: u32 = 0;
        for (keys, lanes.each, groups) |x, lane, *group| {
            new[n] = lane;
            n += @intFromBool(x != last);
            group.* = before +% n;
            last = x;
        }
        const low = if (r.now) |now| now.low else keys[0];
        r.now = .{ .low = low, .high = last };
        r.found += keys.len;
        r.rg_found += keys.len;
        return new[0..n];
    }

    /// Rows from `first` on go another way.
    pub fn note(r: *Runs, key: c.Column, input: c.Tile, first: usize) void {
        var from = first;
        var buffer: [rows.block]u32 = undefined;
        while (rows.nextBlock(input, &from, &buffer)) |lanes| switch (Block(i64).of(key, lanes)) {
            inline else => |some| for (0..lanes.each.len) |i| {
                const x = some.at(i) orelse continue;
                const now = r.now orelse Stretch{ .low = x, .high = x };
                r.now = .{ .low = @min(now.low, x), .high = @max(now.high, x) };
            },
        };
    }

    /// A row can't find its group here. Those of its row group go to `own`, where the next rows may add to them.
    pub fn fail(r: *Runs, own: *Part) !void {
        r.failed = true;
        r.way = .note;
        r.found -= r.rg_found;
        r.read -= r.rg_read;
        r.rg_found = 0;
        r.rg_read = 0;
        if (r.now == null) return;
        try own.takeRange(&r.part, r.first, r.part.len());
        r.part.dropFrom(r.first);
    }

    /// No more rows come of the row group at hand. The first and the last group of a stretch go to `own`.
    pub fn end(r: *Runs, stretches: *Stretches, own: *Part) !void {
        const rg_read = r.rg_read;
        r.rg_found = 0;
        r.rg_read = 0;
        const now = r.now orelse {
            r.read -= rg_read;
            return;
        };
        r.now = null;
        if (r.way == .find) {
            const last = r.part.len() - 1;
            if (last > r.first) {
                try own.takeRange(&r.part, last, last + 1);
                r.part.drop(last);
            }
            try own.takeRange(&r.part, r.first, r.first + 1);
            r.part.drop(r.first);
            if (r.part.len() == r.first) r.read -= rg_read;
        }
        try stretches.add(r.part.a, now);
    }
};

test "runs: stretches may have an end in common, and nothing else" {
    const t = std.testing;
    const Case = struct { all: []const [2]i64, overlap: bool };
    for ([_]Case{
        .{ .all = &.{ .{ 5, 9 }, .{ 1, 5 }, .{ 5, 5 }, .{ 9, 9 }, .{ 9, 12 }, .{ 5, 5 } }, .overlap = false },
        .{ .all = &.{ .{ 1, 5 }, .{ 3, 3 } }, .overlap = true },
        .{ .all = &.{ .{ 3, 3 }, .{ 1, 5 } }, .overlap = true },
        .{ .all = &.{ .{ 1, 5 }, .{ 7, 9 }, .{ 5, 8 } }, .overlap = true },
        .{ .all = &.{ .{ 1, 5 }, .{ 1, 5 } }, .overlap = true },
        .{ .all = &.{ .{ 5, 9 }, .{ 5, 7 } }, .overlap = true },
    }) |case| {
        var s: Stretches = .{};
        defer s.deinit(t.allocator);
        for (case.all) |one| try s.add(t.allocator, .{ .low = one[0], .high = one[1] });
        try t.expectEqual(case.overlap, s.over.load(.monotonic));
    }
}
