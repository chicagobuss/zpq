//! Which rows of a tile have a key that the other side has too, a block at a time, and what number that key has there.
//!
//! How a key is found depends on it and on the form it comes in:
//!
//!     by number   one whole number, and there is a bit for each: nothing has to be searched
//!     by code     one key in codes: each code is looked up when the first row asks for it, once for the dictionary
//!     by hash     all others. If the key is one whole number, a few bits say of most of those that aren't there that
//!                 they needn't be looked for.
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
    /// After a dense block, skip the outline for a growing pause (1, 2, 4, ... up to 63 blocks) and reset it on any
    /// block that isn't dense. A reader and the join after it can share a finder, and to the join comes only what the
    /// reader has found. The two want different things.
    unhelped: std.EnumArray(KeyIndex.Wants, Pause) = .initFill(.{}),

    const Pause = struct { wait: u8 = 0, next: u8 = 0 };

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
                if (f.codes) |codes| {
                    switch (codes.block(lanes)) {
                        inline else => |some| f.byCode(table, some, hits.numbers[0..lanes.each.len]),
                    }
                    return hits.onlyFound(lanes.each);
                }
                const left = f.leftByBits(wants, lanes, hits) orelse return;
                mark(.join_by_hash, left.each.len);
                table.find(f.index.of_number, f.keys, left, hits.numbers[0..left.each.len]);
                hits.onlyFound(left.each);
            },
        }
    }

    /// Which of these rows have to be looked for in the table. They may be in `hits`. Null if none has to be, and then
    /// none is there. The table is a cache miss for each key once it is large, and the bits are a few to a key, near each other
    /// for keys that are. Where most rows are there anyway it takes both, so the pause doubles after each dense block up
    /// to 63 and resets on any block that isn't dense.
    fn leftByBits(f: *Finder, wants: KeyIndex.Wants, lanes: rows.Lanes, hits: *Hits) ?rows.Lanes {
        const set = if (f.index.outline) |*outline| switch (outline.of) {
            .numbers => |*set| set,
            .texts => return lanes,
        } else return lanes;
        const pause = f.unhelped.getPtr(wants);
        if (pause.wait > 0) {
            pause.wait -= 1;
            return lanes;
        }
        f.keepByBit(set, lanes, hits);
        if (lanes.each.len >= rows.block / 8) {
            if (hits.len * 4 > lanes.each.len * 3) {
                pause.next = if (pause.next == 0) 1 else @min(63, pause.next * 2);
                pause.wait = pause.next;
            } else {
                pause.next = 0;
            }
        }
        return if (hits.len == 0) null else .of(hits.lanes[0..hits.len]);
    }

    /// Keep the hits, or take them out.
    pub fn filter(
        f: *Finder,
        comptime keep_hits: bool,
        keys: []const c.Column,
        len: usize,
        segment: u64,
        keep: []u64,
        room: *[rows.block]u32,
        hits: *Hits,
    ) !void {
        if (f.index.rows == 0) return if (keep_hits) @memset(keep, 0) else {};
        try f.start(keys, len, segment);
        const asked: c.Tile = .{ .columns = keys, .len = len, .keep = keep };
        var from: usize = 0;
        while (rows.nextBlock(asked, &from, room)) |lanes| {
            mark(.join_passes_on, lanes.each.len);
            f.find(.keys, lanes, hits);
            // Each hit comes once, and its bit is set unless we clear the block first.
            if (keep_hits) clear(keep, lanes.each[0], lanes.each[lanes.each.len - 1]);
            for (hits.lanes[0..hits.len]) |lane| keep[lane >> 6] ^= @as(u64, 1) << @truncate(lane);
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
        f.keepByBit(set, lanes, hits);
    }

    fn keepByBit(f: *const Finder, set: *const K.Set, lanes: rows.Lanes, hits: *Hits) void {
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

test "join find: the bits before a table leave out no key that is there, whether they help or not" {
    try checkBits(5000);
    try checkBits(20000);
}

fn checkBits(comptime held: usize) !void {
    const t = std.testing;
    const step = 1_000_003;
    var keys: [held]i64 = undefined;
    for (&keys, 0..) |*key, row| key.* = @as(i64, @intCast(row)) * step;
    const columns: [1]c.Column = .{.{ .data = .{ .int = &keys } }};
    var index: KeyIndex = try .init(t.allocator, &columns, held, .of(&keys, &.{}, 0, held), null, .numbers, 1);
    defer index.deinit();
    var round: usize = 0;
    while (index.fill(round, .{ .n = 0, .of = 1 })) round += 1;
    try index.finish(&.{});
    try t.expect(index.finder == .table and index.outline.?.of == .numbers);

    // Of every four blocks one has only keys that are there, one has some, and one has none. In the last one they are
    // next to those that are. A row in 50 has a NULL instead.
    const len = 200 * rows.block + 5;
    const asked = try t.allocator.alloc(i64, len);
    defer t.allocator.free(asked);
    const valid = try t.allocator.alloc(u64, len / 64 + 1);
    defer t.allocator.free(valid);
    @memset(valid, 0);
    for (asked, 0..) |*key, row| {
        const there = keys[row * 31 % held];
        key.* = switch (row / rows.block % 4) {
            0 => there,
            1 => if (row % 9 == 0) there else there + step / 2,
            2 => -1 - @as(i64, @intCast(row)) * step,
            else => there + 1,
        };
        if (row % 50 != 7) valid[row / 64] |= @as(u64, 1) << @truncate(row);
    }
    var finder: Finder = .init(t.allocator, &index, 1, 1 << 20);
    defer finder.deinit();
    const tile: c.Tile = .{ .columns = &.{.{ .valid = valid, .data = .{ .int = asked } }}, .len = len };
    try finder.start(tile.columns, len, 0);
    var from: usize = 0;
    var room: [rows.block]u32 = undefined;
    var hits: Hits = .{};
    while (rows.nextBlock(tile, &from, &room)) |lanes| for ([_]KeyIndex.Wants{ .numbers, .keys }) |wants| {
        finder.find(wants, lanes, &hits);
        if (lanes.each[0] == 0) try t.expectEqual(Finder.Pause{ .wait = 1, .next = 1 }, finder.unhelped.get(wants));
        var n: usize = 0;
        for (lanes.each) |lane| {
            const key = asked[lane];
            if (lane % 50 == 7 or key < 0 or @mod(key, step) != 0) continue;
            try t.expectEqual(lane, hits.lanes[n]);
            try t.expectEqual(@divExact(key, step), hits.numbers[n]);
            n += 1;
        }
        try t.expectEqual(n, hits.len);
    };
}

test "join find: outline pause doubles after dense blocks and resets on a sparse block" {
    inline for ([_]usize{ 5000, 20000 }) |held| {
        const t = std.testing;
        const step = 1_000_003;
        var keys: [held]i64 = undefined;
        for (&keys, 0..) |*key, row| key.* = @as(i64, @intCast(row)) * step;
        const columns: [1]c.Column = .{.{ .data = .{ .int = &keys } }};
        var index: KeyIndex = try .init(t.allocator, &columns, held, .of(&keys, &.{}, 0, held), null, .numbers, 1);
        defer index.deinit();
        var round: usize = 0;
        while (index.fill(round, .{ .n = 0, .of = 1 })) round += 1;
        try index.finish(&.{});

        var dense: [rows.block]i64 = undefined;
        var sparse: [rows.block]i64 = undefined;
        var lanes: [rows.block]u32 = undefined;
        for (0..rows.block) |i| {
            dense[i] = keys[i * 31 % held];
            sparse[i] = -1 - @as(i64, @intCast(i)) * step;
            lanes[i] = @intCast(i);
        }
        var finder: Finder = .init(t.allocator, &index, 1, 1 << 20);
        defer finder.deinit();
        var hits: Hits = .{};
        const dense_col: [1]c.Column = .{.{ .data = .{ .int = &dense } }};
        const sparse_col: [1]c.Column = .{.{ .data = .{ .int = &sparse } }};

        try finder.start(&dense_col, rows.block, 0);
        for ([_]u8{ 1, 2, 4, 8, 16, 32, 63, 63 }) |expected| {
            finder.find(.numbers, .of(&lanes), &hits);
            try t.expectEqual(rows.block, hits.len);
            try t.expectEqual(Finder.Pause{ .wait = expected, .next = expected }, finder.unhelped.get(.numbers));
            try t.expectEqual(Finder.Pause{}, finder.unhelped.get(.keys));
            for (0..expected) |_| {
                finder.find(.numbers, .of(&lanes), &hits);
                try t.expectEqual(rows.block, hits.len);
            }
            try t.expectEqual(Finder.Pause{ .wait = 0, .next = expected }, finder.unhelped.get(.numbers));
        }

        // A short non-dense tail leaves an active pause sequence intact.
        try finder.start(&sparse_col, rows.block, 0);
        finder.find(.numbers, .of(lanes[0 .. rows.block / 8 - 1]), &hits);
        try t.expectEqual(@as(usize, 0), hits.len);
        try t.expectEqual(Finder.Pause{ .wait = 0, .next = 63 }, finder.unhelped.get(.numbers));

        // A full non-dense block resets the pause so the next dense block starts at 1.
        finder.find(.numbers, .of(&lanes), &hits);
        try t.expectEqual(@as(usize, 0), hits.len);
        try t.expectEqual(Finder.Pause{ .wait = 0, .next = 0 }, finder.unhelped.get(.numbers));
        try finder.start(&dense_col, rows.block, 0);
        finder.find(.numbers, .of(&lanes), &hits);
        try t.expectEqual(Finder.Pause{ .wait = 1, .next = 1 }, finder.unhelped.get(.numbers));
    }
}
