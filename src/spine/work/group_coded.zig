//! GROUP BY over keys that come as codes: which group each row belongs to, without looking up every row's key.
//!
//! A code means something only in its own dictionary, so for each of those it is looked up once, at the first row that
//! has it. Tiles with the same dictionary share what is known. With one key that gives the group. With more, it gives a
//! number that this value of this key has in every dictionary, and the keys' numbers together are a place in a grid
//! that knows the group. So a pair of keys is looked up once, not once in every row group, where it may stand in only a
//! row or two.

const std = @import("std");
const c = @import("../contract.zig");
const groups_of = @import("groups.zig");
const Part = groups_of.Part;
const rows = @import("rows.zig");
const block = @import("block.zig");
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

/// The most keys a grid is made for.
pub const most_keys = 4;

/// One worker's.
pub const Codes = struct {
    a: Allocator,
    /// How many places a grid or a dictionary's codes may take.
    most: usize,
    /// By key: what is known of the codes in the dictionary it has now.
    known: [most_keys]Known = @splat(.{}),
    /// Whether the numbers are of groups that all workers have together, in the part that the key's hash belongs to.
    /// Then each code's hash is known too.
    together: bool = false,
    /// Whether nothing is wanted but how many rows each group has. Then a row whose code is known is only counted, and
    /// the groups get the counts when the dictionary ends.
    only_counts: bool = false,
    /// With more than one key, the values of each.
    numbers: []Number = &.{},
    /// By the keys' numbers: the group plus one, or zero if none is known yet.
    grid: []u32 = &.{},

    const Known = struct {
        /// The key in this tile.
        codes: block.Codes = undefined,
        /// By code and with NULL as the last one: the number plus one, or zero if none is known yet.
        by_code: []u32 = &.{},
        hashes: []u64 = &.{},
        counts: []u64 = &.{},
        /// Room for more codes than this dictionary may have.
        room: []u32 = &.{},
        hash_room: []u64 = &.{},
        count_room: []u64 = &.{},
        /// Which dictionary that is. A name holds only within a segment: the next arm of a UNION ALL can use it again.
        dictionary: ?struct { segment: u64, id: u64 } = null,
        /// Whether a tile before this one had it. If none had, no code is known yet.
        again: bool = false,
    };

    const Number = struct {
        layout: groups_of.Layout,
        values: Part,
        /// How many of them the grid has room for.
        side: usize = 0,
    };

    /// All workers' places take no more than an eighth of the memory.
    pub fn init(a: Allocator, keys: c.Schema, workers: usize, memory: usize) !Codes {
        var codes: Codes = .{ .a = a, .most = memory / 8 / workers / @sizeOf(u32) };
        if (keys.len < 2) return codes;
        codes.numbers = try a.alloc(Number, keys.len);
        errdefer a.free(codes.numbers);
        for (codes.numbers, 0..) |*number, i| {
            errdefer for (codes.numbers[0..i]) |other| other.layout.deinit(a);
            number.* = .{ .layout = try .init(a, keys[i..][0..1], &.{}, &.{}, false), .values = undefined };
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
        codes.* = .{ .a = codes.a, .most = 0 };
    }

    /// Get ready for a tile. False if a key doesn't come as codes, or if it has so many that forgetting what each was
    /// is more work than the tile. Only a dictionary that has a name goes on in the next tile, and is worth more.
    /// `own` are the worker's groups, for what was counted in the last dictionary.
    pub fn start(codes: *Codes, own: *Part, keys: []const c.Column, input: c.Tile) !bool {
        for (keys, codes.known[0..keys.len]) |key, *known| {
            known.codes = block.Codes.of(key) orelse return false;
            const dictionary = known.codes.dictionary;
            known.again = if (known.dictionary) |last| last.segment == input.segment and last.id == dictionary.id else false;
            if (known.again) continue;
            const n = 1 + switch (dictionary.values) {
                inline else => |values| values.len,
            };
            const worth = if (dictionary.id == null) @max(input.len, rows.block) else codes.most;
            if (n > @min(if (codes.together or codes.only_counts) codes.most / 3 else codes.most, worth)) return false;
            codes.settle(own);
            known.dictionary = null;
            known.by_code = try roomFor(u32, codes.a, &known.room, n);
            @memset(known.by_code, 0);
            if (codes.together) {
                known.hashes = try roomFor(u64, codes.a, &known.hash_room, n);
                rows.hashValues(dictionary.values, known.hashes[0 .. n - 1]);
                known.hashes[n - 1] = rows.hashOfNull();
            }
            if (codes.only_counts) {
                known.counts = try roomFor(u64, codes.a, &known.count_room, n);
                @memset(known.counts, 0);
            }
            if (dictionary.id) |id| known.dictionary = .{ .segment = input.segment, .id = id };
        }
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
    pub fn countKnown(codes: *Codes, a: Allocator, input: c.Tile) !?c.Tile {
        const known = &codes.known[0];
        if (!known.again) return input;
        const others = try a.alloc(u64, (input.len + 63) / 64);
        @memset(others, 0);
        var any = false;
        var lanes_buffer: [rows.block]u32 = undefined;
        var buffer: [rows.block]u32 = undefined;
        var from: usize = 0;
        while (rows.nextBlock(input, &from, &lanes_buffer)) |lanes| {
            const places = placesOf(known, lanes, &buffer);
            var first = false;
            var counted = places.len;
            for (places) |place| {
                const n = known.counts[place];
                first = first or n == 0;
                known.counts[place] = n + 1;
            }
            // A group that isn't known has no count to begin with, so it is among these.
            if (first) for (places, lanes.each) |place, lane| if (known.by_code[place] == 0) {
                known.counts[place] -= 1;
                others[lane >> 6] |= @as(u64, 1) << @truncate(lane);
                counted -= 1;
                any = true;
            };
            mark(.group_counted, counted);
        }
        if (!any) return null;
        var rest = input;
        rest.keep = others;
        return rest;
    }

    /// Give the worker's groups what was counted by code.
    pub fn settle(codes: *Codes, own: *Part) void {
        const known = &codes.known[0];
        for (known.counts, 0..) |*n, code| if (n.* > 0) {
            for (0..own.layout.totals.len) |which| own.total(.count, which, known.by_code[code] - 1).n += n.*;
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
            const places = placesOf(known, .of(some), &buffer);
            for (places, out[from..][0..some.len]) |place, *hash| hash.* = known.hashes[place];
        }
    }

    /// The groups of some rows, as `Part.findAll` has them. False if the grid would become too large: then whoever
    /// asks has to look the rows up, and those of all later tiles.
    pub fn findAll(
        codes: *Codes,
        part: *Part,
        keys: []const c.Column,
        input: c.Tile,
        lanes: rows.Lanes,
        groups: []u32,
    ) !bool {
        var buffer: [rows.block]u32 = undefined;
        if (keys.len == 1) {
            const known = &codes.known[0];
            try lookUp(known.by_code, placesOf(known, lanes, &buffer), part, keys, input, lanes, groups);
            return true;
        }
        var numbers: [most_keys][rows.block]u32 = undefined;
        var fits = true;
        for (codes.numbers, codes.known[0..keys.len], numbers[0..keys.len], 0..) |*number, *known, *into, i| {
            const places = placesOf(known, lanes, &buffer);
            try lookUp(known.by_code, places, &number.values, keys[i..][0..1], input, lanes, into[0..lanes.each.len]);
            fits = fits and number.values.len() <= number.side;
        }
        if (!fits and !try codes.widen(input.len)) return false;
        const places = buffer[0..lanes.each.len];
        @memcpy(places, numbers[0][0..lanes.each.len]);
        for (codes.numbers[1..], numbers[1..keys.len]) |number, *more| {
            const side: u32 = @intCast(number.side);
            for (places, more[0..lanes.each.len]) |*place, n| place.* = place.* * side + n;
        }
        try lookUp(codes.grid, places, part, keys, input, lanes, groups);
        return true;
    }

    /// Make a grid with twice the room that the numbers need now. Its groups are found again as rows ask for them.
    fn widen(codes: *Codes, len: usize) !bool {
        var n: usize = 1;
        for (codes.numbers) |*number| {
            if (number.values.len() > number.side) number.side = number.values.len() * 2;
            n = std.math.mul(usize, n, number.side) catch return false;
        }
        if (n > @min(codes.most, @max(4 * len, rows.block))) return false;
        codes.a.free(codes.grid);
        codes.grid = &.{};
        codes.grid = try codes.a.alloc(u32, n);
        @memset(codes.grid, 0);
        return true;
    }

    /// Each row's code, and the place after the last one for NULL.
    fn placesOf(known: *const Known, lanes: rows.Lanes, buffer: *[rows.block]u32) []const u32 {
        switch (known.codes.block(lanes)) {
            .all => |all| return all.each,
            .some => |some| {
                const none: u32 = @intCast(known.by_code.len - 1);
                const places = buffer[0..lanes.each.len];
                for (places, 0..) |*place, i| place.* = some.at(i) orelse none;
                return places;
            },
        }
    }
};

/// The number that `known` has for each row's place. Where it has none yet, the first row there is looked up in `part`.
fn lookUp(
    known: []u32,
    places: []const u32,
    part: *Part,
    keys: []const c.Column,
    input: c.Tile,
    lanes: rows.Lanes,
    out: []u32,
) !void {
    var missing: u32 = 0;
    for (places, out) |place, *number| {
        const known_as = known[place];
        missing |= @intFromBool(known_as == 0);
        number.* = known_as -% 1;
    }
    if (missing == 0) return;

    var new_places: [rows.block]u32 = undefined;
    var new_lanes: [rows.block]u32 = undefined;
    var n: usize = 0;
    for (places, lanes.each) |place, lane| if (known[place] == 0) {
        known[place] = std.math.maxInt(u32); // so that a second row doesn't ask for it too
        new_places[n] = place;
        new_lanes[n] = lane;
        n += 1;
    };
    var hashes: [rows.block]u64 = undefined;
    var found: [rows.block]u32 = undefined;
    const new: rows.Lanes = .of(new_lanes[0..n]);
    rows.hash(.{ .columns = keys }, new.indices(), .equal, hashes[0..n], null);
    try part.findAll(keys, input, new, hashes[0..n], found[0..n]);
    for (new_places[0..n], found[0..n]) |place, number| known[place] = number + 1;
    for (places, out) |place, *number| number.* = known[place] - 1;
}
