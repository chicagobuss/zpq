//! Rows that bring a DISTINCT call nothing new, found before they wait for the others of their group: the same keys and
//! values as a row shortly before. Where rows of a kind stand together these are most of them. To remember more than one
//! tile finds hardly any more.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");

/// What one worker has seen of the tile at hand. A row that isn't found makes more work, but no other answer.
pub const Repeats = struct {
    slots: []Slot = &.{},
    /// What the tile's first lane is called in the slots, and how many there are. What has a lower number is of a tile before.
    first: u32 = 1,
    len: u32 = 0,
    looked: usize = 0,
    found: usize = 0,
    /// So many rows go by before it looks again.
    rest: usize = 0,

    /// Of so many DISTINCT calls at most.
    pub const most_values = 8;

    /// The last row with some hash, and a part of that.
    const Slot = struct { tag: u32, row: u32 };
    const bits = 13;
    /// To look at a row takes about a tenth of what it takes to let it wait.
    const worth = 8;
    const enough = 4 * rows.block;
    const pause = 128 * rows.block;

    pub fn deinit(seen: *Repeats, a: std.mem.Allocator) void {
        a.free(seen.slots);
        seen.* = .{};
    }

    /// The next rows are of another tile, which has `len`.
    pub fn next(seen: *Repeats, len: usize) void {
        const first = @as(u64, seen.first) + seen.len;
        seen.len = @intCast(len);
        if (first + len <= std.math.maxInt(u32)) {
            seen.first = @intCast(first);
        } else {
            @memset(seen.slots, .{ .tag = 0, .row = 0 });
            seen.first = 1;
        }
    }

    /// Of the rows `lanes` with the `hashes` of their keys, move those that aren't found to the front, in their order, and
    /// the others behind them. How many aren't found.
    pub fn sort(
        seen: *Repeats,
        a: std.mem.Allocator,
        keys: []const c.Column,
        args: []const ?c.Column,
        lanes: []u32,
        hashes: []u64,
    ) !usize {
        if (seen.rest > 0) {
            seen.rest -|= lanes.len;
            return lanes.len;
        }
        if (seen.slots.len == 0) {
            seen.slots = try a.alloc(Slot, 1 << bits);
            @memset(seen.slots, .{ .tag = 0, .row = 0 });
        }
        var pair_room: [rows.block]u64 = undefined;
        const pairs = pair_room[0..lanes.len];
        @memcpy(pairs, hashes);
        for (args) |arg| if (arg) |column| rows.hashNext(false, column, .of(lanes), pairs);

        // Each row is compared with the last one before it that has its hash. If they are the same, that one stays or is the
        // same as one before it.
        var which_room: [rows.block]u32 = undefined;
        var before_room: [rows.block]u32 = undefined;
        var n: usize = 0;
        for (lanes, pairs, 0..) |lane, pair, i| {
            const slot = &seen.slots[@intCast(pair >> (64 - bits))];
            const had = slot.*;
            const now: Slot = .{ .tag = @truncate(pair), .row = seen.first + lane };
            slot.* = now;
            which_room[n] = @intCast(i);
            before_room[n] = had.row -% seen.first;
            n += @intFromBool(had.tag == now.tag) & @intFromBool(had.row >= seen.first);
        }
        var drops: [rows.block]bool = @splat(false);
        const which = which_room[0..n];
        for (which) |i| drops[i] = true;
        for (keys) |key| compare(key, lanes, which, before_room[0..n], &drops);
        for (args) |arg| if (arg) |column| compare(column, lanes, which, before_room[0..n], &drops);

        const left = if (n > 0) part(lanes, hashes, &drops) else lanes.len;
        seen.looked += lanes.len;
        return left;
    }

    /// Of the rows `sort` looked at last, `n` don't wait. If that is few for a while, it rests.
    pub fn learn(seen: *Repeats, n: usize) void {
        seen.found += n;
        if (seen.looked < enough) return;
        if (seen.found < seen.looked / worth) seen.rest = pause;
        seen.looked = 0;
        seen.found = 0;
    }

    /// Of the rows from `left` on, those with `goes` move behind the others, and their `groups` to the front. The others
    /// join the rows before `left`, and all of these are in order again. How many these are.
    pub fn keep(lanes: []u32, hashes: []u64, left: usize, groups: []u32, goes: []const bool) usize {
        var drops: [rows.block]bool = @splat(false);
        var n: usize = 0;
        for (groups, goes, left..) |group, one, i| {
            drops[i] = one;
            groups[n] = group;
            n += @intFromBool(one);
        }
        if (n == goes.len) return left;
        const all = part(lanes, hashes, &drops);
        // Two runs, each in order.
        var lane_room: [rows.block]u32 = undefined;
        var hash_room: [rows.block]u64 = undefined;
        var a: usize = 0;
        var b: usize = left;
        for (lane_room[0..all], hash_room[0..all]) |*lane, *hash| {
            const first = b == all or a < left and lanes[a] < lanes[b];
            const from = if (first) &a else &b;
            lane.* = lanes[from.*];
            hash.* = hashes[from.*];
            from.* += 1;
        }
        @memcpy(lanes[0..all], lane_room[0..all]);
        @memcpy(hashes[0..all], hash_room[0..all]);
        return all;
    }

    /// Those that it `drops` go behind the others. How many others there are.
    fn part(lanes: []u32, hashes: []u64, drops: *const [rows.block]bool) usize {
        var lane_room: [rows.block]u32 = undefined;
        var hash_room: [rows.block]u64 = undefined;
        var left: usize = 0;
        for (lanes, hashes, drops[0..lanes.len], 0..) |lane, hash, dropped, i| {
            lanes[left] = lane;
            hashes[left] = hash;
            lane_room[i - left] = lane;
            hash_room[i - left] = hash;
            left += @intFromBool(!dropped);
        }
        const n = lanes.len - left;
        @memcpy(lanes[left..], lane_room[0..n]);
        @memcpy(hashes[left..], hash_room[0..n]);
        return left;
    }

    /// Those of the lanes `which` that have something else in `column` than the lane `before` them aren't dropped.
    fn compare(column: c.Column, lanes: []const u32, which: []const u32, before: []const u32, drops: *[rows.block]bool) void {
        switch (column.data) {
            .dictionary => |dictionary| compareEach(u32, dictionary.codes, column.valid, lanes, which, before, drops),
            .int => |ints| compareEach(i64, ints, column.valid, lanes, which, before, drops),
            else => for (which, before) |i, x| {
                const one = rows.value(column, x);
                const other = rows.value(column, lanes[i]);
                const same = if (one != null and other != null) one.?.equal(other.?) else one == null and other == null;
                drops[i] = drops[i] and same;
            },
        }
    }

    fn compareEach(
        comptime T: type,
        values: []const T,
        valid: []const u64,
        lanes: []const u32,
        which: []const u32,
        before: []const u32,
        drops: *[rows.block]bool,
    ) void {
        for (which, before) |i, x| {
            const y = lanes[i];
            const is_set = c.isSet(valid, x);
            // A NULL has some value too, whatever it is.
            const same = @intFromBool(is_set == c.isSet(valid, y)) &
                (@intFromBool(!is_set) | @intFromBool(values[x] == values[y]));
            drops[i] = @intFromBool(drops[i]) & same == 1;
        }
    }
};

test "repeats: only a row with the same keys and values as an earlier one of its tile is found" {
    const t = std.testing;
    var seen: Repeats = .{};
    defer seen.deinit(t.allocator);
    const key: c.Column = .{ .data = .{ .int = &.{ 1, 1, 2, 1, 1, 2, 1, 1 } } };
    // The last two are NULL, whatever stands there.
    const value: c.Column = .{ .data = .{ .int = &.{ 5, 6, 5, 5, 7, 5, 5, 6 } }, .valid = &.{0b00111111} };
    const keys: []const c.Column = &.{key};
    for (0..2) |_| {
        seen.next(8);
        var lanes = [_]u32{ 0, 1, 2, 3, 4, 5, 6, 7 };
        var hashes: [8]u64 = undefined;
        rows.hash(.{ .columns = keys }, .{ .lanes = &lanes }, .equal, &hashes, null);
        const before = hashes;
        // In a new tile all of it is new again.
        try t.expectEqual(5, try seen.sort(t.allocator, keys, &.{value}, &lanes, &hashes));
        try t.expectEqualSlices(u32, &.{ 0, 1, 2, 4, 6, 3, 5, 7 }, &lanes);
        for (lanes, hashes) |lane, hash| try t.expectEqual(before[lane], hash);
    }
}

test "repeats: each row that is found has the same as one before it in its tile, whatever its columns are made of" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng: std.Random.DefaultPrng = .init(71);
    const r = prng.random();
    const len = 3 * rows.block + 17;
    const texts = [_]c.Text{ "", "a", "a text that is too long to stand in its key", "b" };
    var seen: Repeats = .{};
    defer seen.deinit(t.allocator);
    // The rows' numbers begin anew before the last of these tiles.
    seen.first = std.math.maxInt(u32) - 9 * len;
    for (0..12) |_| {
        const of = r.intRangeAtMost(u32, 1, 40);
        const numbers = try a.alloc(i64, len);
        const doubles = try a.alloc(f64, len);
        const words = try a.alloc(c.Text, len);
        const codes = try a.alloc(u32, len);
        for (numbers, doubles, words, codes) |*number, *double, *word, *code| {
            number.* = r.uintLessThan(u32, of);
            double.* = @floatFromInt(r.uintLessThan(u32, of));
            word.* = texts[r.uintLessThan(usize, texts.len)];
            code.* = r.uintLessThan(u32, texts.len);
        }
        const valid = try a.alloc(u64, len / 64 + 1);
        for (valid) |*word| word.* = r.int(u64) | r.int(u64);
        const all = [_]c.Column{
            .{ .data = .{ .int = numbers } },
            .{ .data = .{ .int = numbers }, .valid = valid },
            .{ .data = .{ .double = doubles }, .valid = valid },
            .{ .data = .{ .bytes = words }, .valid = valid },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &texts }, .codes = codes } }, .valid = valid },
        };
        const keys = [_]c.Column{ all[r.uintLessThan(usize, all.len)], all[r.uintLessThan(usize, all.len)] };
        const args = [_]?c.Column{ all[r.uintLessThan(usize, all.len)], null };
        const both = [_]c.Column{ keys[0], keys[1], args[0].? };
        const matcher: rows.Source.Matcher = .init(.{ .columns = &both }, .{ .columns = &both }, .equal);
        seen.next(len);
        seen.rest = 0;
        seen.looked = 0;
        var from: usize = 0;
        while (from < len) {
            const n = @min(rows.block, len - from);
            var lanes: [rows.block]u32 = undefined;
            var hashes: [rows.block]u64 = undefined;
            for (lanes[0..n], from..) |*lane, row| lane.* = @intCast(row);
            rows.hash(.{ .columns = &keys }, .{ .lanes = lanes[0..n] }, .equal, hashes[0..n], null);
            const left = try seen.sort(t.allocator, &keys, &args, lanes[0..n], hashes[0..n]);
            try t.expect(std.sort.isSorted(u32, lanes[0..left], {}, std.sort.asc(u32)));
            try t.expect(std.sort.isSorted(u32, lanes[left..n], {}, std.sort.asc(u32)));
            seen.learn(n - left);
            seen.rest = 0;
            for (lanes[left..n]) |lane| {
                for (0..lane) |row| {
                    if (matcher.equal(row, lane)) break;
                } else return error.NothingLikeIt;
            }
            // So few different ones hardly ever have the same place.
            if (of == 1 and from > 0) try t.expect(left < n);
            // Those that then have to stay go back to their places.
            var groups: [rows.block]u32 = undefined;
            var goes: [rows.block]bool = undefined;
            for (groups[0 .. n - left], goes[0 .. n - left], lanes[left..n]) |*group, *one, lane| {
                group.* = lane;
                one.* = r.uintLessThan(u8, 3) > 0;
            }
            const stay = Repeats.keep(lanes[0..n], hashes[0..n], left, groups[0 .. n - left], goes[0 .. n - left]);
            try t.expectEqual(std.mem.count(bool, goes[0 .. n - left], &.{true}), n - stay);
            try t.expect(std.sort.isSorted(u32, lanes[0..stay], {}, std.sort.asc(u32)));
            try t.expectEqualSlices(u32, groups[0 .. n - stay], lanes[stay..n]);
            for (lanes[0..n], hashes[0..n]) |lane, hash| {
                var again: [1]u64 = undefined;
                rows.hash(.{ .columns = &keys }, .{ .lanes = &.{lane} }, .equal, &again, null);
                try t.expectEqual(again[0], hash);
            }
            from += n;
        }
    }
    try t.expect(seen.first < 12 * len);
}
