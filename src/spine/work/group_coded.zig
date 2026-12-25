//! GROUP BY over keys that come as codes: which group each row belongs to, without looking up every row's key.
//! Integers that are close together need no dictionary for that. Each is a code by itself.
//!
//! A code means something only in its own dictionary, so for each of those it is looked up once, at the first row that
//! has it. Tiles with the same dictionary share what is known. With one key that gives the group. With more, it gives a
//! number that this value of this key has in every dictionary, and the keys' numbers together are a place in a grid
//! that knows the group. It has all groups there are, so a pair that it doesn't know is a new one, and no pair is ever
//! looked up by its keys.

const std = @import("std");
const c = @import("../contract.zig");
const groups_of = @import("groups.zig");
const Part = groups_of.Part;
const rows = @import("rows.zig");
const block = @import("block.zig");
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

/// The most keys a grid is made for.
pub const most_keys = c.GroupPlan.most_coded;
/// How many places each row pays for that has come, in all of the worker's grids together. A place costs a cycle or two
/// to make, and what a row saves if its pair is known is a hundred times that.
const places_a_row = 16;
/// Up to so many pairs of codes are looked up before their numbers. Each has to be, once in every dictionary.
const most_pairs = 64;

/// Integers next to each other, `low` the first of them. Each is a code: how far it is from `low`.
const Window = struct {
    low: i64,
    len: usize,

    /// Later tiles of a segment make it as large as this at most. By then one place for each costs what a hash table
    /// does that is too large for the cache.
    const most = 64 << 10;

    /// The one from `low` to `high`, if it has no more than `room`.
    fn from(low: i64, high: i64, room: usize) ?Window {
        const more: u64 = @bitCast(high -% low);
        return if (more < room) .{ .low = low, .len = @intCast(more + 1) } else null;
    }

    fn last(w: Window) i64 {
        return w.low + @as(i64, @intCast(w.len - 1));
    }

    /// One for the integers from `low` to `high`, which this one hasn't all, and for those that it has. It gets twice
    /// as large at least, if it may, so that a segment whose integers grow doesn't make another one for every tile.
    fn widened(w: Window, low: i64, high: i64) ?Window {
        const both = from(@min(low, w.low), @max(high, w.last()), most) orelse return null;
        const more: i64 = @intCast(both.len);
        return from(
            if (low < w.low) both.low -| more else both.low,
            if (high > w.last()) both.last() +| more else both.last(),
            most,
        ) orelse both;
    }

    test widened {
        const t = std.testing;
        const w: Window = .{ .low = 10, .len = 10 };
        try t.expectEqual(Window{ .low = 10, .len = 22 }, w.widened(12, 20).?);
        try t.expectEqual(Window{ .low = -2, .len = 22 }, w.widened(9, 19).?);
        try t.expectEqual(Window{ .low = 10, .len = most }, w.widened(10, 9 + most).?);
        try t.expectEqual(null, w.widened(10, 10 + most));
        // At either end of all integers there are none beyond.
        const least = std.math.minInt(i64);
        const largest = std.math.maxInt(i64);
        try t.expectEqual(Window{ .low = least, .len = 12 }, (Window{ .low = least + 2, .len = 10 }).widened(least, least + 5).?);
        try t.expectEqual(Window{ .low = largest - 11, .len = 12 }, (Window{ .low = largest - 11, .len = 10 }).widened(largest, largest).?);
        try t.expectEqual(null, from(least, largest, most));
        try t.expectEqual(null, w.widened(least, largest));
    }
};

/// A key whose rows have codes: those of its dictionary, or, if it comes as integers that are close together, these.
const Coded = union(enum) {
    dictionary: block.Codes,
    integers: struct { window: Window, column: c.Column },

    /// Null if it has none. `fresh`: how many a window may have that begins with this tile. Zero: there is to be none.
    /// So it is where there are other keys. One that grows from row to row has new values in every window, and each of
    /// them would be looked up by itself and then once more with the others.
    fn of(key: c.Column, input: c.Tile, known: *Codes.Known, fresh: usize) !?Coded {
        if (block.Codes.of(key)) |codes| return .{ .dictionary = codes };
        // Rows with places of their own can come before those that their group is known by.
        if (fresh == 0 or key.data != .int or input.positions.len > 0) return null;
        const low, const high = ends(key.data.int[0..input.len], key.valid, input.keep) orelse return null;
        const now = if (known.dictionary) |last| last.segment == input.segment and last.id == .window else false;
        known.window = found: {
            if (known.window) |window| if (now or window.len <= fresh) {
                if (low >= window.low and high <= window.last()) break :found window;
                if (now) if (window.widened(low, high)) |wider| break :found wider;
            };
            break :found .from(low, high, fresh);
        };
        return .{ .integers = .{ .window = known.window orelse return null, .column = key } };
    }

    /// The smallest and the largest integer in a row that is there. Null if there is none.
    fn ends(values: []const i64, valid: []const u64, keep: []const u64) ?struct { i64, i64 } {
        var low: i64 = std.math.maxInt(i64);
        var high: i64 = std.math.minInt(i64);
        var first: usize = 0;
        while (first < values.len) : (first += 64) {
            const some = values[first..@min(values.len, first + 64)];
            const all = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - some.len);
            var bits = all;
            if (valid.len > 0) bits &= valid[first / 64];
            if (keep.len > 0) bits &= keep[first / 64];
            if (bits == all) {
                for (some) |x| {
                    low = @min(low, x);
                    high = @max(high, x);
                }
            } else while (bits != 0) : (bits &= bits - 1) {
                const x = some[@ctz(bits)];
                low = @min(low, x);
                high = @max(high, x);
            }
        }
        return if (low <= high) .{ low, high } else null;
    }

    /// The dictionary's name within its segment. Null if it has none.
    fn id(coded: Coded) ?Codes.Id {
        return switch (coded) {
            .dictionary => |codes| if (codes.dictionary.id) |name| .{ .named = name } else null,
            .integers => |integers| .{ .window = integers.window },
        };
    }

    /// How many codes there are.
    fn len(coded: Coded) usize {
        return switch (coded) {
            .dictionary => |codes| codes.len(),
            .integers => |integers| integers.window.len,
        };
    }

    /// Each row's code, and the place after the last one for NULL.
    fn places(coded: Coded, lanes: rows.Lanes, buffer: *[rows.block]u32) []const u32 {
        const integers = switch (coded) {
            .dictionary => |codes| return codes.places(lanes, buffer),
            .integers => |integers| integers,
        };
        const low = integers.window.low;
        const all = buffer[0..lanes.each.len];
        switch (block.Block(i64).of(integers.column, lanes)) {
            .plain => |plain| for (all, plain.each) |*place, x| {
                place.* = @truncate(@as(u64, @bitCast(x -% low)));
            },
            .some_plain => |some| for (all, 0..) |*place, i| {
                place.* = if (some.at(i)) |x| @truncate(@as(u64, @bitCast(x -% low))) else @intCast(integers.window.len);
            },
            .coded, .some_coded => unreachable,
        }
        return all;
    }

    /// The hash of the value that each code stands for.
    fn hashValues(coded: Coded, out: []u64) void {
        const window = switch (coded) {
            .dictionary => |codes| return rows.hashValues(codes.dictionary.values, out),
            .integers => |integers| integers.window,
        };
        var first: usize = 0;
        while (first < out.len) : (first += rows.block) {
            var room: [rows.block]i64 = undefined;
            const some = room[0..@min(rows.block, out.len - first)];
            for (some, first..) |*x, i| x.* = window.low + @as(i64, @intCast(i));
            rows.hashValues(.{ .int = some }, out[first..][0..some.len]);
        }
    }
};

/// One worker's.
pub const Codes = struct {
    pub threadlocal var test_places: usize = 0;
    a: Allocator,
    /// How many places a grid or a dictionary's codes may take.
    most: usize,
    /// By key: what is known of the codes in the dictionary it has now.
    known: [most_keys]Known = @splat(.{}),
    /// Whether the numbers are of groups that all workers have together, in the part that the key's hash belongs to.
    /// Then each code's hash is known too.
    together: bool = false,
    /// Whether nothing is wanted but how many rows each group has. Then a row whose code is known is only counted, and
    /// the groups get the counts when the dictionary ends, or the grid.
    only_counts: bool = false,
    /// With more than one key, the values of each.
    numbers: []Number = &.{},
    /// By the keys' numbers: the group plus one, or zero if there is none.
    grid: []u32 = &.{},
    /// By the codes of a row's keys together, in the dictionaries that they have now: the group plus one, or zero if it
    /// isn't known yet. The grid says the same, but only once each key of the row has got its number. So many there are
    /// of these pairs, or none if there would be too many.
    pairs: [most_pairs]u32 = undefined,
    pairs_len: usize = 0,
    /// So many of the worker's groups are in the grid. Rows that didn't come as codes may have made more.
    placed: usize = 0,
    /// By the same, the rows counted since the groups last got them, and at most how many those are in all.
    grid_counts: []u32 = &.{},
    counted: usize = 0,
    /// How many rows have come, as whoever has the tiles counts them.
    seen: usize = 0,
    /// With one key, how many of them were looked up by it all the same: the first ones with a code in each dictionary,
    /// and those that had none.
    asked: usize = 0,
    /// About how many come in all, and how many with the same dictionary. Zero if nobody knows.
    coming: struct { rows: usize = 0, alike: usize = 0 } = .{},
    /// So many places have been made so far, also those in grids that were too small later on.
    made: usize = 0,
    /// How many rows have to come before there can be a grid again. If they couldn't pay for one, twice as many may.
    /// Until then nobody numbers their keys for nothing.
    try_at: usize = 0,
    /// Whether a grid would take more memory than there is for it. The numbers never get fewer, so that is final.
    no_grid: bool = false,

    const Known = struct {
        /// The key in this tile.
        codes: Coded = undefined,
        /// The last integers that were codes themselves. The next segment begins with these if its own are among them.
        window: ?Window = null,
        /// By code and with NULL as the last one: the number plus one, or zero if none is known yet.
        by_code: []u32 = &.{},
        hashes: []u64 = &.{},
        counts: []u64 = &.{},
        /// Room for more codes than this dictionary may have.
        room: []u32 = &.{},
        hash_room: []u64 = &.{},
        count_room: []u64 = &.{},
        /// Which dictionary that is. A name holds only within a segment: the next arm of a UNION ALL can use it again.
        dictionary: ?struct { segment: u64, id: Id } = null,
        /// Whether a tile before this one had it. If none had, no code is known yet.
        again: bool = false,
    };

    const Id = union(enum) { named: u64, window: Window };

    const Number = struct {
        /// Which of the grouping's keys that is.
        key: u32,
        layout: groups_of.Layout,
        values: Part,
        /// How many of them the grid has room for.
        side: usize = 0,
    };

    /// All workers' places take no more than an eighth of the memory, and each has a number of 32 bits. `by`: which of
    /// the keys tell the groups apart, if not all are needed for that.
    pub fn init(a: Allocator, keys: c.Schema, by: ?[]const u32, workers: usize, memory: usize) !Codes {
        var codes: Codes = .{ .a = a, .most = @min(std.math.maxInt(u32), memory / 8 / workers / @sizeOf(u32)) };
        const n = if (by) |some| some.len else keys.len;
        std.debug.assert(n <= most_keys);
        if (n < 2) return codes;
        codes.numbers = try a.alloc(Number, n);
        errdefer a.free(codes.numbers);
        for (codes.numbers, 0..) |*number, i| {
            errdefer for (codes.numbers[0..i]) |other| other.layout.deinit(a);
            const key = if (by) |some| some[i] else i;
            number.* = .{
                .key = @intCast(key),
                .layout = try .init(a, keys[key..][0..1], &.{}, &.{}, false),
                .values = undefined,
            };
            number.values = .init(a, &number.layout);
        }
        return codes;
    }

    pub fn deinit(codes: *Codes) void {
        for (codes.numbers) |*number| {
            number.values.deinit();
            number.layout.deinit(codes.a);
        }
        for (codes.known) |known| {
            codes.a.free(known.room);
            codes.a.free(known.hash_room);
            codes.a.free(known.count_room);
        }
        codes.a.free(codes.numbers);
        codes.a.free(codes.grid);
        codes.a.free(codes.grid_counts);
        codes.* = .{ .a = codes.a, .most = 0 };
    }

    /// Whether the rows cost so little by their codes that the worker had better keep even more groups than its cache
    /// has room for. In the end each has to be found once more in its share, for every worker, so not if nearly every
    /// row makes one, or if most codes aren't seen again before their dictionary ends. The first rows make more groups
    /// than the later ones, but never more than there are places for. `now`: whether this tile came as codes. If not,
    /// the dictionary of an earlier one says nothing of the rows to come.
    pub fn pays(codes: *const Codes, now: bool, groups: usize) bool {
        const all = codes.coming;
        if (codes.numbers.len == 0)
            return codes.asked < codes.seen / 4 or now and codes.known[0].by_code.len < all.alike / 4;
        if (codes.grid.len > 0) return groups / 3 < codes.seen / 4 or codes.grid.len / 3 < all.rows / 4;
        // There is a grid once enough rows have come, with places for all values that the keys have codes for.
        if (!now or codes.no_grid) return false;
        var places: usize = 1;
        for (codes.known[0..codes.numbers.len]) |known| places *|= known.by_code.len;
        return places <= codes.most and places / 3 < all.rows / 4;
    }

    /// Get ready for a tile. False if a key doesn't come as codes, or if it has so many that forgetting what each was
    /// is more work than the tile. Only a dictionary that has a name goes on in the next tile, and is worth more.
    /// `own` are the worker's groups, for what was counted in the last dictionary. `by`, here and below, are the keys
    /// that tell the groups apart.
    pub fn start(codes: *Codes, own: *Part, by: []const c.Column, input: c.Tile) !bool {
        const pairs = codes.pairs_len;
        codes.pairs_len = 0;
        var again = true;
        for (by, codes.known[0..by.len]) |key, *known| {
            // What a new dictionary may have if nobody knows whether the next tile has it too.
            const fresh = @max(input.len, rows.block);
            known.codes = try Coded.of(key, input, known, if (by.len == 1) fresh else 0) orelse return false;
            const id = known.codes.id();
            known.again = if (id != null and known.dictionary != null)
                known.dictionary.?.segment == input.segment and std.meta.eql(known.dictionary.?.id, id.?)
            else
                false;
            again = again and known.again;
            if (known.again) continue;
            const n = 1 + known.codes.len();
            const worth = if (id == null) fresh else codes.most;
            const counts = codes.only_counts and by.len == 1;
            if (n > @min(if (codes.together or counts) codes.most / 3 else codes.most, worth)) return false;
            if (counts) codes.settle(own);
            known.dictionary = null;
            known.by_code = try roomFor(u32, codes.a, &known.room, n);
            @memset(known.by_code, 0);
            if (codes.together) {
                known.hashes = try roomFor(u64, codes.a, &known.hash_room, n);
                known.codes.hashValues(known.hashes[0 .. n - 1]);
                known.hashes[n - 1] = rows.hashOfNull();
            }
            if (counts) {
                known.counts = try roomFor(u64, codes.a, &known.count_room, n);
                @memset(known.counts, 0);
            }
            if (id) |name| known.dictionary = .{ .segment = input.segment, .id = name };
        }
        if (by.len < 2) return true;
        var n: usize = 1;
        for (codes.known[0..by.len]) |known| n *|= known.by_code.len;
        if (n > most_pairs) return true;
        if (!again or pairs == 0) @memset(codes.pairs[0..n], 0);
        codes.pairs_len = n;
        return true;
    }

    fn roomFor(comptime T: type, a: Allocator, room: *[]T, n: usize) ![]T {
        if (n > room.len) {
            a.free(room.*);
            room.* = &.{};
            room.* = try a.alloc(T, n);
        }
        return room.*[0..n];
    }

    /// From here on the workers have their groups together. False if codes don't help with that: a pair's place in the
    /// grid doesn't say what its hash is.
    pub fn share(codes: *Codes) bool {
        if (codes.numbers.len > 0) return false;
        codes.known[0].dictionary = null;
        codes.together = true;
        // Counts would have to wait for every share's lock.
        codes.only_counts = false;
        codes.known[0].counts = &.{};
        codes.a.free(codes.known[0].count_room);
        codes.known[0].count_room = &.{};
        return true;
    }

    /// Count the rows whose group is known, and return the tile with only the others, if there are any.
    pub fn countKnown(codes: *Codes, a: Allocator, own: *Part, by: []const c.Column, input: c.Tile) !?c.Tile {
        // What is only counted can't have begun before the rows that its group is known by.
        std.debug.assert(input.positions.len == 0);
        if (if (by.len == 1) !codes.known[0].again else codes.grid.len == 0) return input;
        // One place can't have been counted more often than all rows were. No word holds more than that everywhere, so
        // this asks before it adds.
        if (input.len > std.math.maxInt(u32) - codes.counted) {
            codes.settle(own);
            codes.counted = 0;
        }
        codes.counted += input.len;
        const others = try a.alloc(u64, (input.len + 63) / 64);
        @memset(others, 0);
        var any = false;
        var lanes_buffer: [rows.block]u32 = undefined;
        var buffer: [rows.block]u32 = undefined;
        var from: usize = 0;
        while (rows.nextBlock(input, &from, &lanes_buffer)) |lanes| {
            const only = &codes.known[0];
            const left = if (by.len == 1)
                count(only.by_code, only.counts, only.codes.places(lanes, &buffer), lanes, others)
            else if (try codes.placesInGrid(own, by, input, lanes, &buffer)) |places|
                count(codes.grid, codes.grid_counts, places, lanes, others)
            else left: {
                for (lanes.each) |lane| others[lane >> 6] |= @as(u64, 1) << @truncate(lane);
                break :left lanes.each.len;
            };
            any = any or left > 0;
            mark(if (by.len == 1) .group_counted else .group_counted_in_grid, lanes.each.len - left);
        }
        if (!any) return null;
        var rest = input;
        rest.keep = others;
        return rest;
    }

    /// Count each place whose group is known. The lanes of the rest go to `others`. Returns how many those are.
    fn count(known: []const u32, counts: anytype, places: []const u32, lanes: rows.Lanes, others: []u64) usize {
        // A group that isn't known has no count to begin with, so it is among those that had none.
        var left: usize = 0;
        if (countRows(counts, places)) for (places, lanes.each) |place, lane| if (known[place] == 0) {
            counts[place] -= 1;
            others[lane >> 6] |= @as(u64, 1) << @truncate(lane);
            left += 1;
        };
        return left;
    }

    /// Give the worker's groups what was counted by code.
    pub fn settle(codes: *Codes, own: *Part) void {
        settleThose(codes.known[0].by_code, codes.known[0].counts, own);
        settleThose(codes.grid, codes.grid_counts, own);
    }

    fn settleThose(known: []const u32, counts: anytype, own: *Part) void {
        for (counts, 0..) |*n, place| if (n.* > 0) {
            for (0..own.layout.totals.len) |which| own.total(.count, which, known[place] - 1).n += n.*;
            n.* = 0;
        };
    }

    /// The hashes of some rows' only key.
    pub fn hashAll(codes: *const Codes, lanes: rows.Lanes, out: []u64) void {
        const known = &codes.known[0];
        var buffer: [rows.block]u32 = undefined;
        var from: usize = 0;
        while (from < lanes.each.len) : (from += rows.block) {
            const some = lanes.each[from..@min(lanes.each.len, from + rows.block)];
            const places = known.codes.places(.of(some), &buffer);
            for (places, out[from..][0..some.len]) |place, *hash| hash.* = known.hashes[place];
        }
    }

    /// The groups of some rows, as `Part.findAll` has them. False if there is no grid, since it would be too large for
    /// the rows that have come so far. Then whoever asks has to look these up by their keys.
    pub fn findAll(
        codes: *Codes,
        part: *Part,
        keys: []const c.Column,
        by: []const c.Column,
        input: c.Tile,
        lanes: rows.Lanes,
        groups: []u32,
    ) !bool {
        var buffer: [rows.block]u32 = undefined;
        if (by.len == 1) {
            const known = &codes.known[0];
            const of_key: ByKey = .{ .part = part, .keys = keys, .by = by };
            codes.asked +|= (try lookUp(known.by_code, known.codes.places(lanes, &buffer), of_key, input, lanes, groups)).?;
            return true;
        }
        const in_grid: InGrid = .{ .codes = codes, .part = part, .keys = keys, .by = by };
        if (codes.pairs_len == 0) return in_grid.find(input, lanes, groups);
        const places = pairsOf(codes.known[0..by.len], lanes, &buffer);
        const asked = try lookUp(codes.pairs[0..codes.pairs_len], places, in_grid, input, lanes, groups);
        if (asked != null) mark(.group_by_pair, groups.len);
        return asked != null;
    }

    /// Where each row is in `pairs`. Of several keys each has a dictionary, see `Coded.of`.
    fn pairsOf(known: []const Known, lanes: rows.Lanes, buffer: *[rows.block]u32) []const u32 {
        const places = buffer[0..lanes.each.len];
        const first = lanes.each[0];
        const span = lanes.each[places.len - 1] - first + 1;
        var all: [rows.block + rows.block / 2]u32 = undefined;
        const any_null = for (known) |key| {
            if (key.codes.dictionary.valid.len > 0) break true;
        } else false;
        if (span <= all.len and !any_null) {
            // Quicker for all lanes with vectors than for each row. One that is left out can have any code.
            @memset(all[0..span], 0);
            for (known) |key| for (all[0..span], key.codes.dictionary.dictionary.codes[first..][0..span]) |*place, code| {
                place.* = place.* *% @as(u32, @intCast(key.codes.len() + 1)) +% code;
            };
            for (places, lanes.each) |*place, lane| place.* = all[lane - first];
            return places;
        }
        @memset(places, 0);
        for (known) |key| {
            const none: u32 = @intCast(key.codes.len());
            switch (key.codes.dictionary.block(lanes)) {
                inline else => |from| for (places, 0..) |*place, i| {
                    place.* = place.* * (none + 1) + (from.at(i) orelse none);
                },
            }
        }
        return places;
    }

    fn findInGrid(
        codes: *Codes,
        part: *Part,
        keys: []const c.Column,
        by: []const c.Column,
        input: c.Tile,
        lanes: rows.Lanes,
        groups: []u32,
    ) !bool {
        var buffer: [rows.block]u32 = undefined;
        const places = try codes.placesInGrid(part, by, input, lanes, &buffer) orelse return false;
        var missing: u32 = 0;
        for (places, groups) |place, *group| {
            const known = codes.grid[place];
            missing |= @intFromBool(known == 0);
            group.* = known -% 1;
        }
        if (missing == 0) return true;
        var new_lanes: [rows.block]u32 = undefined;
        var hashes: [rows.block]u64 = undefined;
        var n: u32 = 0;
        const first: u32 = @intCast(part.len());
        for (places, groups, lanes.each) |place, *group, lane| {
            const own = &codes.grid[place];
            if (own.* == 0) {
                new_lanes[n] = lane;
                hashes[n] = codes.hashAt(place);
                n += 1;
                own.* = first + n;
            }
            group.* = own.* - 1;
        }
        try part.addNew(keys, input, new_lanes[0..n], hashes[0..n]);
        codes.placed = part.len();
        return true;
    }

    /// The hash of the pair that has this place, as its keys together have it.
    fn hashAt(codes: *const Codes, place: u32) u64 {
        var numbers: [most_keys]u32 = undefined;
        var left = place;
        var i = codes.numbers.len;
        while (i > 1) {
            i -= 1;
            const side: u32 = @intCast(codes.numbers[i].side);
            numbers[i] = left % side;
            left /= side;
        }
        var hash = codes.numbers[0].values.hashOf(left);
        for (codes.numbers[1..], numbers[1..codes.numbers.len]) |*number, n| hash = rows.hashWith(hash, number.values.hashOf(n));
        return hash;
    }

    /// Each row's place in a grid that has room for all of them. Null if there is none now.
    fn placesInGrid(
        codes: *Codes,
        own: *Part,
        by: []const c.Column,
        input: c.Tile,
        lanes: rows.Lanes,
        buffer: *[rows.block]u32,
    ) !?[]const u32 {
        if (codes.grid.len == 0 and codes.seen < codes.try_at) return null;
        var numbers: [most_keys][rows.block]u32 = undefined;
        var fits = true;
        for (codes.numbers, codes.known[0..by.len], numbers[0..by.len], 0..) |*number, *known, *into, i| {
            const of_code = known.codes.places(lanes, buffer);
            const theirs = into[0..lanes.each.len];
            const its = by[i..][0..1];
            _ = try lookUp(known.by_code, of_code, ByKey{ .part = &number.values, .keys = its, .by = its }, input, lanes, theirs);
            fits = fits and number.values.len() <= number.side;
        }
        if (!(fits and try codes.placeGroups(own)) and !try codes.widen(own)) return null;
        const places = buffer[0..lanes.each.len];
        @memcpy(places, numbers[0][0..lanes.each.len]);
        for (codes.numbers[1..], numbers[1..by.len]) |number, *more| {
            const side: u32 = @intCast(number.side);
            for (places, more[0..lanes.each.len]) |*place, n| place.* = place.* * side + n;
        }
        return places;
    }

    /// Put the groups into the grid that it doesn't have. False if a key has more values than it has room for, and then
    /// all of them have numbers.
    fn placeGroups(codes: *Codes, own: *const Part) !bool {
        if (codes.placed == own.len()) return true;
        var arena: std.heap.ArenaAllocator = .init(codes.a);
        defer arena.deinit();
        var each: [rows.block]u32 = undefined;
        for (&each, 0..) |*lane, i| lane.* = @intCast(i);
        var fits = true;
        while (codes.placed < own.len()) {
            _ = arena.reset(.retain_capacity);
            const len = @min(rows.block, own.len() - codes.placed);
            const lanes: rows.Lanes = .of(each[0..len]);
            var places: [rows.block]u32 = @splat(0);
            for (codes.numbers) |*number| {
                const key: []const c.Column = &.{try own.keyColumn(arena.allocator(), number.key, codes.placed, len)};
                var hashes: [rows.block]u64 = undefined;
                var numbers: [rows.block]u32 = undefined;
                rows.hash(.{ .columns = key }, lanes.indices(), .equal, hashes[0..len], null);
                try number.values.findAll(key, .{ .columns = key, .len = len }, lanes, hashes[0..len], numbers[0..len]);
                fits = fits and number.values.len() <= number.side;
                if (fits) for (places[0..len], numbers[0..len]) |*place, n| {
                    place.* = place.* * @as(u32, @intCast(number.side)) + n;
                };
            }
            if (fits) for (places[0..len], codes.placed..) |place, group| {
                codes.grid[place] = @intCast(group + 1);
            };
            codes.placed += len;
        }
        return fits;
    }

    /// Make a grid with more room for each key than its numbers need now: for all the values of the dictionary it has,
    /// and some that others may bring, but for no more than twice as many as rows have had. If each dictionary brings
    /// others, it is half as many again, or the next ones would need another grid at once. False if that is more than
    /// the rows so far have paid for, and then there is no grid at all.
    fn widen(codes: *Codes, own: *Part) !bool {
        if (codes.grid.len > 0) codes.settle(own);
        while (true) {
            codes.a.free(codes.grid);
            codes.a.free(codes.grid_counts);
            codes.grid = &.{};
            codes.grid_counts = &.{};
            var n: usize = 1;
            for (codes.numbers, codes.known[0..codes.numbers.len]) |*number, known| {
                const now = number.values.len();
                const all = known.by_code.len;
                if (now > number.side) number.side = std.math.clamp(all + all / 4, now + now / 2, now * 2);
                n = std.math.mul(usize, n, number.side) catch std.math.maxInt(usize);
            }
            const most = if (codes.only_counts) codes.most / 2 else codes.most;
            codes.no_grid = n > most;
            if (codes.no_grid or codes.made +| n > @max(codes.seen, rows.block) *| places_a_row) {
                for (codes.numbers) |*number| number.side = 0;
                codes.try_at = codes.seen *| 2;
                return false;
            }
            codes.made += n;
            if (@import("builtin").is_test) test_places += n;
            codes.grid = try codes.a.alloc(u32, n);
            @memset(codes.grid, 0);
            if (codes.only_counts) {
                codes.grid_counts = try codes.a.alloc(u32, n);
                @memset(codes.grid_counts, 0);
            }
            codes.placed = 0;
            if (try codes.placeGroups(own)) break;
            // Groups that didn't come as codes had other values. Now those are numbered too.
        }
        own.dropSlots();
        return true;
    }
};

/// Count one row more at each of these places. Whether one of them had none so far.
pub fn countRows(counts: anytype, places: []const u32) bool {
    var first = false;
    for (places) |place| {
        const n = counts[place];
        first = first or n == 0;
        counts[place] = n + 1;
    }
    return first;
}

/// Who says what a code stands for that isn't known yet: the part, by the row's keys.
const ByKey = struct {
    part: *Part,
    keys: []const c.Column,
    by: []const c.Column,

    fn find(s: ByKey, input: c.Tile, lanes: rows.Lanes, out: []u32) !bool {
        var room: [rows.block]u64 = undefined;
        const hashes = room[0..lanes.each.len];
        rows.hash(.{ .columns = s.by }, lanes.indices(), .equal, hashes, null);
        try s.part.findAll(s.keys, input, lanes, hashes, out);
        return true;
    }
};

/// The same for the codes of several keys together: the grid, if there is one.
const InGrid = struct {
    codes: *Codes,
    part: *Part,
    keys: []const c.Column,
    by: []const c.Column,

    fn find(s: InGrid, input: c.Tile, lanes: rows.Lanes, out: []u32) !bool {
        return s.codes.findInGrid(s.part, s.keys, s.by, input, lanes, out);
    }
};

/// The number that `known` has for each row's place. Where it has none yet, `who` is asked about the first row there.
/// Returns how many those are, or null if there is no answer now.
fn lookUp(known: []u32, places: []const u32, who: anytype, input: c.Tile, lanes: rows.Lanes, out: []u32) !?usize {
    var missing: u32 = 0;
    for (places, out) |place, *number| {
        const known_as = known[place];
        missing |= @intFromBool(known_as == 0);
        number.* = known_as -% 1;
    }
    if (missing == 0) return 0;

    var new_places: [rows.block]u32 = undefined;
    var new_lanes: [rows.block]u32 = undefined;
    var n: usize = 0;
    for (places, lanes.each) |place, lane| if (known[place] == 0) {
        known[place] = std.math.maxInt(u32); // so that a second row doesn't ask for it too
        new_places[n] = place;
        new_lanes[n] = lane;
        n += 1;
    };
    var found: [rows.block]u32 = undefined;
    if (!try who.find(input, .of(new_lanes[0..n]), found[0..n])) {
        for (new_places[0..n]) |place| known[place] = 0;
        return null;
    }
    for (new_places[0..n], found[0..n]) |place, number| known[place] = number + 1;
    for (places, out) |place, *number| number.* = known[place] - 1;
    return n;
}

test "a pair of codes has the same place however its rows lie" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(26);
    const r = random.random();
    const len = 3 * rows.block;
    var codes: [2][len]u32 = undefined;
    var valid: [2][len / 64]u64 = undefined;
    var known: [2]Codes.Known = undefined;
    const zeros: [7]i64 = @splat(0);
    for ([_]u32{ 1, 3, 7 }, [_]u32{ 7, 5, 1 }) |one, other| for ([_]bool{ false, true }) |nulls| {
        for (&known, &codes, &valid, [_]u32{ one, other }) |*key, *of, *bits, n| {
            for (bits) |*word| word.* = if (nulls) r.int(u64) else std.math.maxInt(u64);
            // Nobody may look at the code of a NULL, but whoever has all lanes at once does.
            for (of, 0..) |*code, i| code.* = if (c.isSet(bits, i)) r.uintLessThan(u32, n) else std.math.maxInt(u32);
            const values: c.Plain = .{ .int = zeros[0..n] };
            key.* = .{ .codes = .{ .dictionary = .{
                .dictionary = .{ .values = values, .codes = of },
                .valid = if (nulls) bits else &.{},
            } } };
        }
        // Side by side, a few left out, and most of them.
        for ([_]u8{ 0, 20, 200 }) |left_out| {
            var lanes: [rows.block]u32 = undefined;
            var n: usize = 0;
            for (0..len) |lane| if (n < lanes.len and r.uintLessThan(u8, 255) >= left_out) {
                lanes[n] = @intCast(lane);
                n += 1;
            };
            var buffer: [rows.block]u32 = undefined;
            for (Codes.pairsOf(&known, .of(lanes[0..n]), &buffer), lanes[0..n]) |place, lane| {
                const x = if (c.isSet(&valid[0], lane)) codes[0][lane] else one;
                const y = if (c.isSet(&valid[1], lane)) codes[1][lane] else other;
                try t.expectEqual(x * (other + 1) + y, place);
            }
        }
    };
}
