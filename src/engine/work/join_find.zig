//! Which rows of a tile have a key that the other side has too, a block at a time, and what number that key has there.
//!
//! How a key is found depends on it and on the form it comes in:
//!
//!     by number   one whole number, and there is a bit for each: nothing has to be searched
//!     by code     one key in codes: each code is looked up when the first row asks for it, once for the dictionary
//!     by hash     all others
//!
//! Whoever asks gets only the rows that found something. Often those are few, and then nothing is done for the others.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const K = @import("keys.zig");
const KeyIndex = @import("key_index.zig").KeyIndex;
const Table = @import("key_table.zig").Table;
const block = @import("block.zig");
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

/// The rows of a block whose key is there, in their order.
pub const Hits = struct {
    len: usize = 0,
    lanes: [rows.block]u32 = undefined,
    /// Of each one's key, if they were asked for.
    numbers: [rows.block]u32 = undefined,

    /// Keeps the lanes whose number, at the same place, isn't `none`.
    fn onlyFound(hits: *Hits, lanes: []const u32) void {
        var n: usize = 0;
        for (lanes, hits.numbers[0..lanes.len]) |lane, number| {
            hits.lanes[n] = lane;
            hits.numbers[n] = number;
            n += @intFromBool(number != K.none);
        }
        hits.len = n;
    }
};

/// One worker's.
pub const Finder = struct {
    a: Allocator,
    index: *const KeyIndex,
    /// The most codes of a dictionary that are remembered.
    most: usize,
    /// The keys of this tile.
    keys: []const c.Column = &.{},
    /// The key, if it is looked up by code.
    codes: ?block.Codes = null,
    by_code: []u32 = &.{},
    room: []u32 = &.{},
    /// Whose codes those are. A name holds only within a segment: the next arm of a UNION ALL can use it again.
    dictionary: ?struct { segment: u64, id: u64 } = null,

    /// The number of a code that no row has asked for. A table never has so many keys.
    const unasked = K.none - 1;

    /// What all workers remember takes no more than an eighth of the memory.
    pub fn init(a: Allocator, index: *const KeyIndex, workers: usize, memory: usize) Finder {
        return .{ .a = a, .index = index, .most = memory / 8 / workers / @sizeOf(u32) };
    }

    pub fn deinit(f: *Finder) void {
        f.a.free(f.room);
        f.* = undefined;
    }

    /// Get ready for a tile of `len` rows from `segment`. `keys` have to stay until its last block is looked up.
    pub fn start(f: *Finder, keys: []const c.Column, len: usize, segment: u64) !void {
        const held = f.index.keys;
        if (held.len > 0) {
            if (held.len != keys.len) return error.KeyCountMismatch;
            for (held, keys) |one, other| if (rows.columnType(one) != rows.columnType(other)) return error.KeyTypeMismatch;
        }
        f.keys = keys;
        f.codes = null;
        if (keys.len != 1 or f.index.finder != .table) return;
        const codes = block.Codes.of(keys[0]) orelse return;
        const id = codes.dictionary.id;
        const known = if (f.dictionary) |last| last.segment == segment and last.id == id else false;
        if (!known) {
            const n = switch (codes.dictionary.values) {
                inline else => |values| values.len,
            };
            // Without a name the codes are forgotten after this tile, which has to be worth it.
            if (n > @min(f.most, if (id == null) @max(len, rows.block) else f.most)) return;
            f.dictionary = null;
            if (n > f.room.len) {
                f.a.free(f.room);
                f.room = &.{};
                f.room = try f.a.alloc(u32, n);
            }
            f.by_code = f.room[0..n];
            @memset(f.by_code, unasked);
            if (id) |name| f.dictionary = .{ .segment = segment, .id = name };
        }
        f.codes = codes;
    }

    /// Which of these rows have a key that is there. They are at most a block.
    pub fn find(f: *Finder, wants: KeyIndex.Wants, lanes: rows.Lanes, hits: *Hits) void {
        switch (f.index.finder) {
            .nothing => hits.len = 0,
            .set => |*set| {
                std.debug.assert(wants == .keys);
                if (f.index.pack) |*pack|
                    f.byPackedBit(pack, set, null, lanes, hits)
                else
                    f.byBit(set, lanes, hits);
            },
            .bits => |*bits| {
                if (f.index.pack) |*pack| {
                    f.byPackedBit(pack, &bits.set, if (wants == .numbers) bits else null, lanes, hits);
                } else {
                    f.byBit(&bits.set, lanes, hits);
                    if (wants == .numbers and hits.len > 0) f.numbersOf(bits, hits);
                }
            },
            .table => |*table| {
                const numbers = hits.numbers[0..lanes.each.len];
                if (f.codes) |codes| switch (codes.block(lanes)) {
                    inline else => |some| f.byCode(table, some, numbers),
                } else {
                    mark(.join_by_hash, numbers.len);
                    table.find(f.index.of_number, f.keys, lanes, numbers);
                }
                hits.onlyFound(lanes.each);
            },
        }
    }

    /// Of the rows in `keep` only those stay whose key is there.
    pub fn keepThere(
        f: *Finder,
        keys: []const c.Column,
        len: usize,
        segment: u64,
        keep: []u64,
        room: *[rows.block]u32,
        hits: *Hits,
    ) !void {
        if (f.index.rows == 0) return @memset(keep, 0);
        try f.start(keys, len, segment);
        const asked: c.Tile = .{ .columns = keys, .len = len, .keep = keep };
        var from: usize = 0;
        while (rows.nextBlock(asked, &from, room)) |lanes| {
            mark(.join_passes_on, lanes.each.len);
            f.find(.keys, lanes, hits);
            // `nextBlock` leaves out none that is kept, and never comes back to one.
            clear(keep, lanes.each[0], lanes.each[lanes.each.len - 1]);
            for (hits.lanes[0..hits.len]) |lane| keep[lane >> 6] |= @as(u64, 1) << @truncate(lane);
        }
    }

    /// Take out everything from `first` to `last`.
    fn clear(keep: []u64, first: usize, last: usize) void {
        const before = ~(~@as(u64, 0) << @truncate(first));
        const after = ~(~@as(u64, 0) >> @truncate(63 - last % 64));
        const from, const to = .{ first / 64, last / 64 };
        if (from == to) {
            keep[from] &= before | after;
            return;
        }
        keep[from] &= before;
        @memset(keep[from + 1 .. to], 0);
        keep[to] &= after;
    }

    /// The same for rows of another column than this tile's key, which is in its place and has values.
    pub fn findValues(f: *Finder, keys: []const c.Column, lanes: rows.Lanes, hits: *Hits) void {
        const tile_keys, const codes = .{ f.keys, f.codes };
        defer f.keys, f.codes = .{ tile_keys, codes };
        f.keys, f.codes = .{ keys, null };
        f.find(.numbers, lanes, hits);
    }

    fn byPackedBit(
        f: *const Finder,
        pack: *const K.Pack,
        set: *const K.Set,
        bits: ?*const K.Bits,
        lanes: rows.Lanes,
        hits: *Hits,
    ) void {
        mark(.join_by_number, lanes.each.len);
        const n = lanes.each.len;
        var packed_keys: [rows.block]u64 = undefined;
        var ok: [rows.block]bool = undefined;
        pack.packBlock(f.keys, lanes, packed_keys[0..n], ok[0..n]);
        if (bits) |b| {
            var hit_keys: [rows.block]i64 = undefined;
            var hit: usize = 0;
            for (lanes.each, packed_keys[0..n], ok[0..n]) |lane, raw, good| {
                const key: i64 = if (good) @intCast(raw) else 0;
                hits.lanes[hit] = lane;
                hit_keys[hit] = key;
                hit += @intFromBool(good and set.has(key));
            }
            hits.len = hit;
            for (hits.numbers[0..hit], hit_keys[0..hit]) |*number, key| {
                number.* = b.numberOf(key);
            }
        } else {
            var hit: usize = 0;
            for (lanes.each, packed_keys[0..n], ok[0..n]) |lane, raw, good| {
                const key: i64 = if (good) @intCast(raw) else 0;
                hits.lanes[hit] = lane;
                hit += @intFromBool(good and set.has(key));
            }
            hits.len = hit;
        }
    }

    /// Without a branch on what is found, since nobody can foresee that. So the processor is far ahead of itself all the
    /// time, and memory needn't be asked for beforehand.
    fn byBit(f: *const Finder, set: *const K.Set, lanes: rows.Lanes, hits: *Hits) void {
        mark(.join_by_number, lanes.each.len);
        var n: usize = 0;
        switch (block.Block(i64).of(f.keys[0], lanes)) {
            inline else => |some| for (lanes.each, 0..) |lane, i| {
                hits.lanes[n] = lane;
                n += @intFromBool(if (some.at(i)) |key| set.has(key) else false);
            },
        }
        hits.len = n;
    }

    fn numbersOf(f: *const Finder, bits: *const K.Bits, hits: *Hits) void {
        const lanes: rows.Lanes = .of(hits.lanes[0..hits.len]);
        switch (block.Block(i64).of(f.keys[0], lanes)) {
            inline else => |some| for (hits.numbers[0..hits.len], 0..) |*number, i| {
                number.* = bits.numberOf(some.at(i).?);
            },
        }
    }

    fn byCode(f: *Finder, table: *const Table, codes: anytype, numbers: []u32) void {
        mark(.join_by_code, numbers.len);
        var asked = true;
        for (numbers, 0..) |*number, i| {
            number.* = if (codes.at(i)) |code| f.by_code[code] else K.none;
            asked = asked and number.* != unasked;
        }
        if (asked) return;

        var new: [rows.block]u32 = undefined;
        var n: usize = 0;
        for (numbers, 0..) |number, i| if (number == unasked) {
            const code = codes.at(i).?;
            if (f.by_code[code] != unasked) continue;
            f.by_code[code] = K.none; // so that a second row doesn't ask for it too
            new[n] = code;
            n += 1;
        };
        // The dictionary is a column too, and a code is a lane in it.
        const values: [1]c.Column = .{.{ .data = switch (f.codes.?.dictionary.values) {
            inline else => |of, lane| @unionInit(@FieldType(c.Column, "data"), @tagName(lane), of),
        } }};
        var its: [rows.block]u32 = undefined;
        table.find(f.index.of_number, &values, .{ .each = new[0..n], .run = false }, its[0..n]);
        for (new[0..n], its[0..n]) |code, number| f.by_code[code] = number;
        for (numbers, 0..) |*number, i| if (number.* == unasked) {
            number.* = f.by_code[codes.at(i).?];
        };
    }
};
