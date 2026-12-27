//! Which keys a join's held side has, and a number for each if somebody wants to know more of it than that.
//!
//! All workers fill it, in rounds. After that nothing changes it, so any number of joins may ask it at the same time.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const Outline = @import("key_outline.zig").Outline;
const Table = @import("key_table.zig").Table;
const Allocator = std.mem.Allocator;

pub const KeyIndex = struct {
    allocator: Allocator,
    /// Those of the held side, which stay the caller's. None if it has no rows or its keys aren't held.
    keys: []const C.Column = &.{},
    /// All rows, also those with a NULL in their key.
    rows: usize = 0,
    /// The rows of each number, for a table that compares with a held key. Empty if a key's number is its row.
    of_number: *const K.Rows = &.{},
    with_key: usize = 0,
    /// How many keys there are. Not known of a `set`.
    different: usize = 0,
    finder: union(enum) {
        nothing,
        /// Says only whether a key is there.
        set: K.Set,
        bits: K.Bits,
        table: Table,
    } = .nothing,
    bounds: K.Bounds = .{},
    pack: ?K.Pack = null,
    outline: ?Outline = null,
    key_set: C.KeySet = .all,
    wants: Wants,

    pub const Wants = enum { keys, numbers };

    /// `bounds` are those of the only key, if it is a plain column of whole numbers, or of `pack` if it fits signed.
    pub fn init(
        allocator: Allocator,
        keys: []const C.Column,
        rows: usize,
        bounds: ?K.Bounds,
        pack: ?K.Pack,
        wants: Wants,
        workers: usize,
    ) !KeyIndex {
        var k: KeyIndex = .{ .allocator = allocator, .keys = keys, .rows = rows, .wants = wants };
        if (rows == 0) return k;
        if (bounds) |all| {
            k.bounds = all;
            if (all.rows == 0) return k;
            if (K.Set.suits(all, wants, Table.bytesFor(rows))) {
                k.pack = pack;
                k.finder = switch (wants) {
                    .keys => .{
                        .set = set: {
                            var set: K.Set = try .init(allocator, all.lo, all.hi);
                            errdefer set.deinit(allocator);
                            // An eighth of what the held keys take.
                            if (!all.rising) try set.giveOwn(allocator, workers, all.rows);
                            break :set set;
                        },
                    },
                    .numbers => .{ .bits = try .init(allocator, all, workers) },
                };
                return k;
            }
        }
        k.pack = pack;
        k.outline = try .init(allocator, keys, if (pack == null) bounds else null, workers);
        errdefer if (k.outline) |*outline| outline.deinit(allocator);
        k.finder = .{ .table = try .init(allocator, keys, pack, rows, workers) };
        return k;
    }

    pub fn deinit(k: *KeyIndex) void {
        if (k.outline) |*outline| outline.deinit(k.allocator);
        switch (k.finder) {
            .nothing => {},
            inline else => |*finder| finder.deinit(k.allocator),
        }
        k.* = undefined;
    }

    /// Never more than so many. If all are needed, a key's rows aren't known yet.
    pub const rounds = 4;

    /// A worker's part of a round. True if there is another, which begins when all are through with this one.
    pub fn fill(k: *KeyIndex, round: usize, share: K.Share) bool {
        switch (k.finder) {
            .nothing => return false,
            .set => |*set| switch (round) {
                0 => set.clear(share),
                1 => {
                    if (k.pack) |*pack| set.addPackedShare(pack, k.keys, share) else set.addShare(k.keys[0], share);
                    return set.own.len > 0;
                },
                else => {
                    set.merge(share);
                    return false;
                },
            },
            .bits => |*bits| switch (round) {
                0 => bits.set.clear(share),
                1 => if (k.pack) |*pack|
                    bits.set.addPackedShare(pack, k.keys, share)
                else
                    bits.set.addShare(k.keys[0], share),
                2 => bits.count(share),
                else => {
                    bits.number(share);
                    if (share.n == 0) {
                        bits.len = bits.total();
                        bits.set.dropOwn(k.allocator);
                    }
                    return false;
                },
            },
            .table => |*table| switch (round) {
                0 => {
                    table.clear(share);
                    if (k.outline) |*outline| outline.clear(share);
                },
                1 => {
                    table.insert(share);
                    if (k.outline) |*outline| outline.add(share);
                },
                2 => {
                    // As long as no key has come twice, its number is its row.
                    if (!table.twice.load(.monotonic)) return false;
                    table.count(share);
                    return k.wants == .numbers;
                },
                else => {
                    table.number(share);
                    return false;
                },
            },
        }
        return true;
    }

    /// Once, after the last round. `rows` are those of each number, or empty if its number is its row. They stay where
    /// they are as long as somebody asks.
    pub fn finish(k: *KeyIndex, rows: *const K.Rows) !void {
        k.of_number = rows;
        k.with_key = k.bounds.rows;
        switch (k.finder) {
            .nothing => {},
            .set => |*set| {
                set.dropOwn(k.allocator);
                if (k.pack == null) {
                    std.debug.assert(k.keys.len <= 1);
                    k.key_set = .{ .membership = set.membership() };
                }
            },
            .bits => |*bits| {
                k.different = bits.len;
                if (k.pack == null) {
                    std.debug.assert(k.keys.len <= 1);
                    k.key_set = .{ .membership = bits.membership() };
                }
            },
            .table => |*table| {
                k.with_key = table.rowsWithKey();
                k.different = table.different();
                if (k.outline) |*outline| k.key_set = try outline.finish(k.allocator, table, rows);
                table.finish(k.allocator);
            },
        }
        if (k.with_key == 0) k.key_set = .none;
    }

    pub fn hasNull(k: *const KeyIndex) bool {
        return k.with_key < k.rows;
    }

    pub fn sealed(k: *const KeyIndex) C.Keys {
        return .{ .index = k, .rows = k.rows, .key_set = k.key_set };
    }

    pub fn of(keys: C.Keys) *const KeyIndex {
        return @ptrCast(@alignCast(keys.index));
    }
};

test "key index: only which keys there are, from workers with words of their own" {
    const t = std.testing;
    const n = 8192;
    var keys: [n]i64 = undefined;
    // In no order, each twice, and far apart from each other the second time.
    for (&keys, 0..) |*key, row| key.* = @as(i64, @intCast(row *% 2731 % (n / 2))) * 2 - n / 2;
    const columns: [1]C.Column = .{.{ .data = .{ .int = &keys } }};
    for ([_]usize{ 1, 3, 8 }) |workers| {
        var index: KeyIndex = try .init(t.allocator, &columns, n, .of(&keys, &.{}, 0, n), null, .keys, workers);
        defer index.deinit();
        try t.expectEqual(workers > 1, index.finder.set.own.len > 0);
        var again = true;
        var round: usize = 0;
        while (again) : (round += 1) {
            again = false;
            for (0..workers) |w| again = index.fill(round, .{ .n = w, .of = workers }) or again;
        }
        try index.finish(&.{});
        try t.expectEqual(0, index.finder.set.own.len);
        var key: i64 = -n / 2 - 3;
        while (key < n / 2 + 3) : (key += 1) {
            const there = key >= -n / 2 and key < n / 2 and @mod(key, 2) == 0;
            try t.expectEqual(there, index.finder.set.has(key));
        }
    }
}
