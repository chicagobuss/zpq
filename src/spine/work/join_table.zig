//! The index a join looks its keys up in, made once from every row of one side.
//!
//! After it is sealed nothing changes it, so any number of joins may read it at the same time. Which of its
//! rows found a partner is not kept here: that belongs to one join, and two joins may share this index.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const Outline = @import("key_outline.zig").Outline;
const Table = @import("key_table.zig").Table;
const Allocator = std.mem.Allocator;

/// Read-only index over build rows ordered by input `Position`.
/// Borrows `schema` from the plan and the tiles from whoever made them. Both outlive it.
pub const JoinIndex = struct {
    allocator: Allocator,
    schema: C.Schema,
    key_count: usize,
    row_count: usize,
    rows_with_key: usize = 0,
    distinct_keys: usize = 0,
    has_null_key: bool = false,
    /// Always carries `schema.len` typed columns (even at 0 rows) so LEFT JOIN
    /// can gather NULL-padded rows without a separate empty-build path.
    payload_tile: C.Tile,
    key_tile: C.Tile,
    tile_storage: [1]C.Tile,
    /// Gives a key its number.
    finder: union(enum) { nothing, bits: K.Bits, table: Table } = .nothing,
    /// Says which rows a number stands for.
    rows: K.Rows = .{},
    sorting: ?K.Sorting = null,
    bounds: K.Bounds = .{},
    outline: ?Outline = null,
    key_set: C.KeySet = .all,
    workers: usize,

    /// `bounds` are those of the only key, if it is a plain column of whole numbers.
    pub fn create(
        alloc: Allocator,
        schema: C.Schema,
        key_count: usize,
        payload_tile: C.Tile,
        key_tile: C.Tile,
        bounds: ?K.Bounds,
        workers: usize,
    ) !*JoinIndex {
        const row_count = payload_tile.len;
        if (row_count >= K.none) return error.TooManyBuildRows;
        if (row_count > 0 and key_tile.columns.len != key_count) return error.KeyCountMismatch;

        const idx = try alloc.create(JoinIndex);
        idx.* = .{
            .allocator = alloc,
            .schema = schema,
            .key_count = key_count,
            .row_count = row_count,
            .payload_tile = payload_tile,
            .key_tile = key_tile,
            .tile_storage = .{payload_tile},
            .workers = @max(workers, 1),
        };
        errdefer idx.deinit();
        if (row_count == 0) return idx;
        if (bounds) |all| {
            idx.bounds = all;
            idx.has_null_key = all.nulls;
            if (all.rows == 0) return idx;
            if (K.Bits.suit(all, Table.bytesFor(row_count))) {
                idx.finder = .{ .bits = try .init(alloc, all, idx.workers) };
                return idx;
            }
        }
        idx.outline = try .init(alloc, key_tile.columns, bounds, idx.workers);
        idx.finder = .{ .table = try .init(alloc, key_tile.columns, row_count, idx.workers) };
        return idx;
    }

    /// A worker's part of a round. True if there is another round, which begins when all are through with this one.
    pub fn fill(self: *JoinIndex, round: usize, share: K.Share) !bool {
        const last_before_sorting = 3;
        if (round > last_before_sorting) return self.sorting.?.round(round - last_before_sorting - 1, share, &self.rows);
        switch (self.finder) {
            .nothing => return false,
            .bits => |*bits| switch (round) {
                0 => bits.clear(share),
                1 => bits.set(self.key_tile.columns[0], share),
                2 => bits.count(share),
                else => {
                    bits.number(share);
                    if (share.n > 0) return true;
                    bits.len = bits.total();
                    self.sorting = try .byBits(self.allocator, bits, self.key_tile.columns[0], self.bounds, self.workers, &self.rows);
                },
            },
            .table => |*t| switch (round) {
                0 => {
                    t.clear(share);
                    if (self.outline) |*outline| outline.clear(share);
                },
                1 => {
                    t.insert(share);
                    if (self.outline) |*outline| outline.add(share);
                },
                // Where no key has come twice, its number is its row.
                2 => if (t.twice.load(.monotonic)) t.count(share) else return false,
                else => {
                    t.number(share);
                    if (share.n == 0) self.sorting = try .byTable(self.allocator, t, self.workers, &self.rows);
                },
            },
        }
        return true;
    }

    /// Once, after the last round.
    pub fn finish(self: *JoinIndex) !void {
        if (self.sorting) |*sorting| sorting.deinit(self.allocator);
        self.sorting = null;
        switch (self.finder) {
            .nothing => {},
            .bits => |*bits| {
                self.rows_with_key = self.bounds.rows;
                self.distinct_keys = bits.len;
                self.key_set = .{ .membership = bits.membership() };
            },
            .table => |*t| {
                self.rows_with_key = t.rowsWithKey();
                self.distinct_keys = t.different();
                self.has_null_key = self.rows_with_key < self.row_count;
                if (self.outline) |*outline| self.key_set = try outline.finish(self.allocator, t, &self.rows);
                t.finish(self.allocator);
            },
        }
        if (self.distinct_keys == 0) self.key_set = .none;
    }

    /// Whether no two rows have the same key, so that nobody finds more than one.
    pub fn alone(self: *const JoinIndex) bool {
        return self.distinct_keys == self.rows_with_key;
    }

    pub fn tupleMayEqual(self: *const JoinIndex, probe_key_cols: []const C.Column, probe_row: usize, b_row: usize) bool {
        for (probe_key_cols, self.key_tile.columns) |pc, bc| {
            const pv = R.value(pc, probe_row) orelse continue;
            const bv = R.value(bc, b_row) orelse continue;
            if (!pv.equal(bv)) return false;
        }
        return true;
    }

    pub fn table(self: *const JoinIndex) C.JoinTable {
        return .{
            .rows = .{ .tiles = if (self.row_count > 0) self.tile_storage[0..1] else &.{} },
            .index = self,
            .build_empty = self.row_count == 0,
            .build_has_null = self.has_null_key,
            .key_set = self.key_set,
        };
    }

    pub fn fromTable(t: C.JoinTable) *const JoinIndex {
        return @ptrCast(@alignCast(t.index));
    }

    pub fn deinit(self: *JoinIndex) void {
        const alloc = self.allocator;
        if (self.sorting) |*sorting| sorting.deinit(alloc);
        if (self.outline) |*outline| outline.deinit(alloc);
        switch (self.finder) {
            .nothing => {},
            inline else => |*finder| finder.deinit(alloc),
        }
        self.rows.deinit(alloc);
        alloc.destroy(self);
    }
};

/// Made and filled by workers that take turns. The index goes on reading `keys`.
fn madeForTest(schema: C.Schema, keys: *const [1]C.Column, rows: usize, workers: usize) !*JoinIndex {
    const tile: C.Tile = .{ .columns = keys, .len = rows };
    const key = keys[0];
    const bounds: ?K.Bounds = if (key.data == .int) .of(key.data.int, key.valid, 0, rows) else null;
    const index: *JoinIndex = try .create(std.testing.allocator, schema, 1, tile, tile, bounds, workers);
    errdefer index.deinit();
    var again = true;
    var round: usize = 0;
    while (again) : (round += 1) {
        again = false;
        for (0..workers) |n| again = try index.fill(round, .{ .n = n, .of = workers }) or again;
    }
    try index.finish();
    return index;
}

test "join index: few keys and many workers leave every search an end" {
    const t = std.testing;
    // A search ends at a free place, so one must be left, however the keys fall.
    const n = 100;
    var names: [2 * n][8]u8 = undefined;
    var texts: [2 * n]C.Text = undefined;
    const every: [2 * n]u32 = std.simd.iota(u32, 2 * n);
    const schema: C.Schema = &.{.{ .name = "k", .meaning = .text }};
    for (0..40) |set| {
        for (&names, &texts, 0..) |*name, *text, i| {
            std.mem.writeInt(u64, name, set * names.len + i, .little);
            text.* = name;
        }
        const held: [1]C.Column = .{.{ .data = .{ .bytes = texts[0..n] } }};
        const index = try madeForTest(schema, &held, n, 32);
        defer index.deinit();
        var numbers: [2 * n]u32 = undefined;
        index.finder.table.find(&index.rows, &.{.{ .data = .{ .bytes = &texts } }}, .of(&every), &numbers);
        for (numbers, 0..) |number, row| {
            const found = index.rows.of(number);
            try t.expectEqual(@intFromBool(row < n), found.len);
            if (row < n) try t.expectEqual(row, index.rows.at(found.first));
        }
    }
}

test "join index: a key's rows come in order, also when it has very many" {
    const t = std.testing;
    // A step for each earlier row of the key would be 20 billion of them.
    const n = 200_000;
    const texts = try t.allocator.alloc(C.Text, n);
    defer t.allocator.free(texts);
    for (texts, 0..) |*text, i| text.* = if (i % 1000 == 7) "rare" else "common";
    const key: [1]C.Column = .{.{ .data = .{ .bytes = texts } }};
    for ([_]usize{ 1, 3 }) |workers| {
        const index = try madeForTest(&.{.{ .name = "k", .meaning = .text }}, &key, n, workers);
        defer index.deinit();
        try t.expectEqual(2, index.distinct_keys);
        var numbers: [2]u32 = undefined;
        index.finder.table.find(&index.rows, &key, .of(&.{ 0, 7 }), &numbers);
        var seen: usize = 0;
        for ([_]usize{ 0, 7 }, numbers) |row, number| {
            const found = index.rows.of(number);
            const all = index.rows.list[found.first..][0..found.len];
            try t.expectEqual(row, all[0]);
            for (all[0 .. all.len - 1], all[1..]) |one, next| try t.expect(one < next);
            for (all) |one| try t.expectEqualStrings(texts[row], texts[one]);
            seen += all.len;
        }
        try t.expectEqual(n, seen);
    }
}

test "join index: bits if they are small or no larger than a table, by all rows and not by the workers" {
    const t = std.testing;
    // Three rows, where 1 MiB of bits decides, and 80,000, whose table has 2^18 slots of 8 bytes. 64 values take 12.
    for ([_][2]usize{ .{ 3, 1 << 20 }, .{ 80_000, 1 << 21 } }) |case| {
        const rows, const bytes = case;
        const most: i64 = @intCast(bytes / 12 * 64);
        const keys = try t.allocator.alloc(i64, rows);
        defer t.allocator.free(keys);
        for ([_]i64{ 0, std.math.minInt(i64), std.math.maxInt(i64) - most }) |lo| for ([_]i64{ most - 1, most }) |far| {
            for (keys, 0..) |*key, i| key.* = lo + @as(i64, @intCast(i));
            keys[1] = lo + far;
            for ([_]usize{ 1, 32 }) |workers| {
                const schema: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} } }};
                const column: [1]C.Column = .{.{ .data = .{ .int = keys } }};
                const index = try madeForTest(schema, &column, rows, workers);
                defer index.deinit();
                try t.expectEqual(far < most, index.finder == .bits);
                try t.expectEqual(rows, index.distinct_keys);
                for (keys) |key| try t.expect(index.key_set.membership.mayContain(key, key));
                try t.expect(!index.key_set.membership.mayContain(lo + most - 2, lo + most - 2));
            }
        };
    }
}
