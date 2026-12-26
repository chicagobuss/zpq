//! The rows of a block, one group after the other.
//!
//! A total that takes row after row, each for another group, waits: with few groups a row nearly always adds to what one
//! of the last few rows has just written. And it can't use vectors. Once the rows of a group stand together, a group is
//! like a query without groups, and its totals take all of them at once.
const std = @import("std");
const rows = @import("rows.zig");

pub const Split = struct {
    /// The rows' lanes, sorted by group and ascending in each. The last ones written may be more than there are.
    lanes: [rows.block + step]u32,
    /// Where the lanes of a group end. Those of the first one begin at 0.
    ends: [most]u32,

    /// Every group is looked for in the whole block, so there may only be so many.
    pub const most = 8;
    /// With fewer rows for each it isn't worth it.
    const least = 32;
    const step = 8;

    /// Null if the block has too many groups. `groups` says which one each of `lanes` belongs to.
    pub fn of(split: *Split, groups: []const u32, lanes: rows.Lanes) ?Groups {
        const low, const high = range(groups);
        if (low == high) return .{ .first = low, .len = 1, .split = null, .all = lanes };
        if (high - low >= most) return null;
        const n = high - low + 1;
        if (groups.len < n * least) return null;
        const whole = groups.len - groups.len % step;
        var to: usize = 0;
        for (split.ends[0..n], low..) |*end, group| {
            const begin = to;
            const wanted: Some = @splat(@intCast(group));
            var from: usize = 0;
            while (from < whole) : (from += step) {
                const some: Some = groups[from..][0..step].*;
                to = rows.listSet(&split.lanes, to, @bitCast(some == wanted), @intCast(from));
            }
            for (groups[whole..], whole..) |other, i| if (other == group) {
                split.lanes[to] = @intCast(i);
                to += 1;
            };
            if (lanes.run) {
                for (split.lanes[begin..to]) |*lane| lane.* += lanes.each[0];
            } else for (split.lanes[begin..to]) |*lane| lane.* = lanes.each[lane.*];
            end.* = @intCast(to);
        }
        std.debug.assert(to == groups.len);
        return .{ .first = low, .len = n, .split = split, .all = lanes };
    }

    const Some = @Vector(step, u32);

    /// The lowest and the highest.
    fn range(groups: []const u32) struct { u32, u32 } {
        var low: Some = @splat(groups[0]);
        var high = low;
        const whole = groups.len - groups.len % step;
        var from: usize = 0;
        while (from < whole) : (from += step) {
            const some: Some = groups[from..][0..step].*;
            low = @min(low, some);
            high = @max(high, some);
        }
        var lowest = @reduce(.Min, low);
        var highest = @reduce(.Max, high);
        for (groups[whole..]) |group| {
            lowest = @min(lowest, group);
            highest = @max(highest, group);
        }
        return .{ lowest, highest };
    }

    pub const Groups = struct {
        first: u32,
        len: u32,
        split: ?*const Split,
        all: rows.Lanes,

        /// The rows of group `first + i`, null if it has none here.
        pub fn lanes(g: Groups, i: usize) ?rows.Lanes {
            const split = g.split orelse return g.all;
            const from = if (i == 0) 0 else split.ends[i - 1];
            if (from == split.ends[i]) return null;
            return .of(split.lanes[from..split.ends[i]]);
        }
    };
};

test "every row stands with its group, in the order it came" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(70);
    const r = random.random();
    var split: Split = undefined;
    var seen: [3]usize = @splat(0); // left alone, one group, several
    for (0..2_000) |_| {
        var lanes: [rows.block]u32 = undefined;
        var groups: [rows.block]u32 = undefined;
        const len = 1 + r.uintLessThan(usize, rows.block);
        const first: u32 = if (r.boolean()) r.int(u16) else std.math.maxInt(u32) - Split.most - 2;
        const spread = 1 + r.uintLessThan(u32, Split.most + 3);
        const gaps = r.boolean();
        var lane: u32 = r.uintLessThan(u32, 5_000);
        for (lanes[0..len], groups[0..len]) |*l, *g| {
            l.* = lane;
            lane += 1 + if (gaps) r.uintLessThan(u32, 3) else 0;
            g.* = first + r.uintLessThan(u32, spread);
        }
        // As far apart as two can be.
        if (r.uintLessThan(u8, 20) == 0 and len > 1) groups[0..2].* = .{ 0, std.math.maxInt(u32) };
        const all: rows.Lanes = .of(lanes[0..len]);
        const low = std.mem.min(u32, groups[0..len]);
        const n = @as(u64, std.mem.max(u32, groups[0..len])) - low + 1;
        const few = split.of(groups[0..len], all) orelse {
            try t.expect(n > Split.most or len < n * Split.least);
            seen[0] += 1;
            continue;
        };
        try t.expect(n <= Split.most and few.first == low and few.len == n);
        seen[if (n == 1) 1 else 2] += 1;
        for (0..n) |i| {
            var wanted: std.ArrayList(u32) = .empty;
            defer wanted.deinit(t.allocator);
            for (lanes[0..len], groups[0..len]) |l, g| if (g == low + i) try wanted.append(t.allocator, l);
            const got: []const u32 = if (few.lanes(i)) |theirs| theirs.each else &.{};
            try t.expectEqualSlices(u32, wanted.items, got);
        }
    }
    for (seen) |times| try t.expect(times > 50);
}
