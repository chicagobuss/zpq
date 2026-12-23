//! Which build rows each row of a probe tile has, a block at a time.
//!
//! How they are found depends on the key and on the form it comes in:
//!
//!     by number   one whole number, and the table has a bit for each: nothing has to be searched
//!     by code     one key in codes: each code is looked up when the first row asks for it, once for the dictionary
//!     by hash     all others
//!
//! So a join only has to go through the rows and what was found for them, whatever the tiles look like.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const K = @import("keys.zig");
const JoinIndex = @import("join_table.zig").JoinIndex;
const block = @import("block.zig");
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;
/// Of a row with a NULL in its key too, that there are none.
const Found = K.Rows.Found;

/// One worker's.
pub const Finder = struct {
    a: Allocator,
    index: *const JoinIndex,
    /// The most codes of a dictionary that are remembered.
    most: usize,
    /// The keys of this tile.
    keys: []const c.Column = &.{},
    match: rows.Source.Matcher = undefined,
    /// The key, if it is looked up by code.
    codes: ?block.Codes = null,
    by_code: []Found = &.{},
    room: []Found = &.{},
    /// Whose codes those are. A name holds only within a segment: the next arm of a UNION ALL can use it again.
    dictionary: ?struct { segment: u64, id: u64 } = null,

    /// How many rows ahead of the one that is looked up the memory for another is asked for.
    const ahead = 16;
    /// Stands for a code that no row has asked for.
    const unasked: Found = .{ .first = std.math.maxInt(usize) };

    /// What all workers remember takes no more than an eighth of the memory.
    pub fn init(a: Allocator, index: *const JoinIndex, workers: usize, memory: usize) Finder {
        return .{ .a = a, .index = index, .most = memory / 8 / workers / @sizeOf(Found) };
    }

    pub fn deinit(f: *Finder) void {
        f.a.free(f.room);
        f.* = undefined;
    }

    /// Get ready for a tile. `keys` have to stay until its last block is looked up.
    pub fn start(f: *Finder, keys: []const c.Column, input: c.Tile) !void {
        f.keys = keys;
        f.match = .init(.{ .columns = keys }, .{ .columns = f.index.key_tile.columns }, .distinct);
        f.codes = null;
        if (keys.len != 1 or f.index.bits != null) return;
        const codes = block.Codes.of(keys[0]) orelse return;
        const id = codes.dictionary.id;
        const known = if (f.dictionary) |last| last.segment == input.segment and last.id == id else false;
        if (!known) {
            const n = switch (codes.dictionary.values) {
                inline else => |values| values.len,
            };
            // Without a name the codes are forgotten after this tile, which has to be worth it.
            if (n > @min(f.most, if (id == null) @max(input.len, rows.block) else f.most)) return;
            f.dictionary = null;
            if (n > f.room.len) {
                f.a.free(f.room);
                f.room = &.{};
                f.room = try f.a.alloc(Found, n);
            }
            f.by_code = f.room[0..n];
            @memset(f.by_code, unasked);
            if (id) |name| f.dictionary = .{ .segment = input.segment, .id = name };
        }
        f.codes = codes;
    }

    /// What each of these rows has, in their order. They are at most a block.
    pub fn find(f: *Finder, lanes: rows.Lanes, out: []Found) void {
        if (f.index.bits) |*bits| return f.byNumber(bits, lanes, out);
        if (f.codes) |codes| return switch (codes.block(lanes)) {
            inline else => |some| f.byCode(some, out),
        };
        f.byHash(lanes, out);
    }

    fn byNumber(f: *const Finder, bits: *const K.Bits, lanes: rows.Lanes, out: []Found) void {
        mark(.join_by_number, out.len);
        var room: [rows.block]u32 = undefined;
        const numbers = room[0..out.len];
        switch (block.Block(i64).of(f.keys[0], lanes)) {
            inline else => |some| for (numbers, 0..) |*number, i| {
                if (i + ahead < out.len) if (some.at(i + ahead)) |key| bits.fetch(key);
                number.* = if (some.at(i)) |key| bits.find(key) else K.none;
            },
        }
        const held = &f.index.rows;
        for (out, numbers, 0..) |*found, number, i| {
            if (i + ahead < out.len) held.fetch(numbers[i + ahead]);
            found.* = held.of(number);
        }
    }

    fn byHash(f: *const Finder, lanes: rows.Lanes, out: []Found) void {
        mark(.join_by_hash, out.len);
        var hashes: [rows.block]u64 = undefined;
        var whole: [rows.block]bool = undefined;
        rows.hash(.{ .columns = f.keys }, lanes.indices(), .distinct, hashes[0..out.len], whole[0..out.len]);
        for (out, lanes.each, 0..) |*found, lane, i| {
            if (i + ahead < out.len) f.index.fetchHash(hashes[i + ahead]);
            found.* = if (whole[i]) f.index.findMatches(&f.match, hashes[i], lane) else .{};
        }
    }

    fn byCode(f: *Finder, codes: anytype, out: []Found) void {
        mark(.join_by_code, out.len);
        var asked = true;
        for (out, 0..) |*found, i| {
            found.* = if (codes.at(i)) |code| f.by_code[code] else .{};
            asked = asked and found.first != unasked.first;
        }
        if (asked) return;

        var new: [rows.block]u32 = undefined;
        var n: usize = 0;
        for (out, 0..) |found, i| if (found.first == unasked.first) {
            const code = codes.at(i).?;
            if (f.by_code[code].first != unasked.first) continue;
            f.by_code[code] = .{}; // so that a second row doesn't ask for it too
            new[n] = code;
            n += 1;
        };
        // The dictionary is a column too, and a code is a lane in it.
        const values: [1]c.Column = .{.{ .data = switch (f.codes.?.dictionary.values) {
            inline else => |of, lane| @unionInit(@FieldType(c.Column, "data"), @tagName(lane), of),
        } }};
        var hashes: [rows.block]u64 = undefined;
        rows.hash(.{ .columns = &values }, .{ .lanes = new[0..n] }, .distinct, hashes[0..n], null);
        const match: rows.Source.Matcher = .init(
            .{ .columns = &values },
            .{ .columns = f.index.key_tile.columns },
            .distinct,
        );
        for (new[0..n], hashes[0..n]) |code, hash| f.by_code[code] = f.index.findMatches(&match, hash, code);
        for (out, 0..) |*found, i| if (found.first == unasked.first) {
            found.* = f.by_code[codes.at(i).?];
        };
    }
};
