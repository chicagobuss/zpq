//! The index a join looks its keys up in, made once from every row of one side.
//!
//! After it is sealed nothing changes it, so any number of joins may read it at the same time. Which of its
//! rows found a partner is not kept here: that belongs to one join, and two joins may share this index.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const KeyIndex = @import("key_index.zig").KeyIndex;
const Allocator = std.mem.Allocator;

/// Read-only index over build rows ordered by input `Position`.
/// Borrows `schema` from the plan and the tiles from whoever made them. Both outlive it.
pub const JoinIndex = struct {
    allocator: Allocator,
    schema: C.Schema,
    row_count: usize,
    /// Always carries `schema.len` typed columns (even at 0 rows) so LEFT JOIN
    /// can gather NULL-padded rows without a separate empty-build path.
    payload_tile: C.Tile,
    tile_storage: [1]C.Tile,
    /// Gives a key its number.
    keys: KeyIndex,
    /// Says which rows a number stands for.
    rows: K.Rows = .{},
    sorting: ?K.Sorting = null,
    workers: usize,

    /// `bounds` are those of the only key, if it is a plain column of whole numbers, or of `pack` if it fits signed.
    pub fn create(
        alloc: Allocator,
        schema: C.Schema,
        payload_tile: C.Tile,
        keys: []const C.Column,
        bounds: ?K.Bounds,
        pack: ?K.Pack,
        workers: usize,
    ) !*JoinIndex {
        const row_count = payload_tile.len;
        if (row_count >= K.none) return error.TooManyBuildRows;
        const idx = try alloc.create(JoinIndex);
        errdefer alloc.destroy(idx);
        idx.* = .{
            .allocator = alloc,
            .schema = schema,
            .row_count = row_count,
            .payload_tile = payload_tile,
            .tile_storage = .{payload_tile},
            .keys = try .init(alloc, keys, row_count, bounds, pack, .numbers, workers),
            .workers = workers,
        };
        return idx;
    }

    /// A worker's part of a round. True if there is another round, which begins when all are through with this one.
    pub fn fill(self: *JoinIndex, round: usize, share: K.Share) !bool {
        if (round >= KeyIndex.rounds) return self.sorting.?.round(round - KeyIndex.rounds, share, &self.rows);
        if (self.keys.fill(round, share)) return true;
        if (round + 1 < KeyIndex.rounds) return false; // a key's number is its row
        if (share.n == 0) {
            const sorting: K.Sorting = switch (self.keys.finder) {
                .nothing, .set => unreachable, // neither takes so many rounds
                .bits => |*bits| if (self.keys.pack) |pack|
                    try .byPackedBits(
                        self.allocator,
                        bits,
                        self.keys.keys,
                        pack,
                        self.keys.bounds,
                        self.workers,
                        &self.rows,
                    )
                else
                    try .byBits(self.allocator, bits, self.keys.keys[0], self.keys.bounds, self.workers, &self.rows),
                .table => |*found| try .byTable(self.allocator, found, self.workers, &self.rows),
            };
            self.sorting = sorting;
        }
        return true;
    }

    /// Once, after the last round.
    pub fn finish(self: *JoinIndex) !void {
        if (self.sorting) |*sorting| sorting.deinit(self.allocator);
        self.sorting = null;
        try self.keys.finish(&self.rows);
    }

    /// Whether no two rows have the same key, so that nobody finds more than one.
    pub fn alone(self: *const JoinIndex) bool {
        return self.keys.different == self.keys.with_key;
    }

    pub fn tupleMayEqual(self: *const JoinIndex, probe_key_cols: []const C.Column, probe_row: usize, b_row: usize) bool {
        for (probe_key_cols, self.keys.keys) |pc, bc| {
            const pv = R.value(pc, probe_row) orelse continue;
            const bv = R.value(bc, b_row) orelse continue;
            if (!pv.equal(bv)) return false;
        }
        return true;
    }

    pub fn sealed(self: *const JoinIndex) C.Matches {
        return .{
            .rows = .{ .tiles = if (self.row_count > 0) self.tile_storage[0..1] else &.{} },
            .index = self,
            .keys = self.keys.sealed(),
            .once = self.alone(),
            .with_key = self.keys.with_key,
            .different = self.keys.different,
        };
    }

    pub fn of(matches: C.Matches) *const JoinIndex {
        return @ptrCast(@alignCast(matches.index));
    }

    pub fn deinit(self: *JoinIndex) void {
        const alloc = self.allocator;
        if (self.sorting) |*sorting| sorting.deinit(alloc);
        self.keys.deinit();
        self.rows.deinit(alloc);
        alloc.destroy(self);
    }
};

/// Made and filled by workers that take turns. The index goes on reading `keys`.
fn madeForTest(schema: C.Schema, keys: *const [1]C.Column, rows: usize, workers: usize) !*JoinIndex {
    const tile: C.Tile = .{ .columns = keys, .len = rows };
    const key = keys[0];
    const bounds: ?K.Bounds = if (key.data == .int) .of(key.data.int, key.valid, 0, rows) else null;
    const index: *JoinIndex = try .create(std.testing.allocator, schema, tile, keys, bounds, null, workers);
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
        index.keys.finder.table.find(&index.rows, &.{.{ .data = .{ .bytes = &texts } }}, .of(&every), &numbers);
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
        try t.expectEqual(2, index.keys.different);
        var numbers: [2]u32 = undefined;
        index.keys.finder.table.find(&index.rows, &key, .of(&.{ 0, 7 }), &numbers);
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
                try t.expectEqual(far < most, index.keys.finder == .bits);
                try t.expectEqual(rows, index.keys.different);
                for (keys) |key| try t.expect(index.keys.key_set.membership.mayContain(key, key));
                try t.expect(!index.keys.key_set.membership.mayContain(lo + most - 2, lo + most - 2));
            }
        };
    }
}

test "join index: packed multi-key bits and all-NULL build keep key_set exact" {
    const t = std.testing;
    const schema: C.Schema = &.{
        .{ .name = "k0", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "k1", .meaning = .{ .int = .{} }, .nullable = true },
    };
    const k0 = [_]i64{ 0, 1, 2, 0 };
    const k1 = [_]i64{ 5, 6, 7, 8 };
    const cols = [_]C.Column{
        .{ .data = .{ .int = &k0 } },
        .{ .data = .{ .int = &k1 } },
    };
    const tb: K.TupleBounds = .of(&cols, 0, k0.len);
    const pack = K.Pack.init(tb.ranges[0..tb.len]).?;
    const bounds: K.Bounds = .{
        .lo = 0,
        .hi = @intCast(pack.last),
        .rows = tb.rows,
        .nulls = tb.nulls,
        .rising = tb.rising,
    };
    const tile: C.Tile = .{ .columns = &cols, .len = k0.len };
    const index: *JoinIndex = try .create(t.allocator, schema, tile, &cols, bounds, pack, 1);
    defer index.deinit();
    var round: usize = 0;
    while (try index.fill(round, .{ .n = 0, .of = 1 })) round += 1;
    try index.finish();
    try t.expect(index.keys.finder == .bits);
    try t.expect(index.keys.key_set == .all);

    const null_cols = [_]C.Column{
        .{ .valid = &.{0}, .data = .{ .int = &k0 } },
        .{ .data = .{ .int = &k1 } },
    };
    const ntb: K.TupleBounds = .of(&null_cols, 0, k0.len);
    const nbounds: K.Bounds = .{ .rows = 0, .nulls = ntb.nulls };
    const ntile: C.Tile = .{ .columns = &null_cols, .len = k0.len };
    const nindex: *JoinIndex = try .create(t.allocator, schema, ntile, &null_cols, nbounds, null, 1);
    defer nindex.deinit();
    var nround: usize = 0;
    while (try nindex.fill(nround, .{ .n = 0, .of = 1 })) nround += 1;
    try nindex.finish();
    try t.expect(nindex.keys.finder == .nothing);
    try t.expect(nindex.keys.key_set == .none);
    try t.expect(nindex.keys.hasNull());

    // Unheld single-key span index (`keys.len == 0`, `pack == null`, matching `join_span.zig`) publishes membership.
    var span_set: K.Set = try .init(t.allocator, 1, 5);
    span_set.clear(.{ .n = 0, .of = 1 });
    const odd_vals = [_]i64{ 1, 3, 5 };
    _ = span_set.add(struct {
        vals: []const i64,
        pub fn at(self: @This(), i: usize) ?i64 {
            return self.vals[i];
        }
    }{ .vals = &odd_vals }, odd_vals.len, true);
    var span_index: KeyIndex = .{
        .allocator = t.allocator,
        .wants = .keys,
        .rows = odd_vals.len,
        .bounds = .{ .rows = odd_vals.len },
        .finder = .{ .set = span_set },
    };
    defer span_index.deinit();
    try span_index.finish(&.{});
    try t.expect(span_index.key_set == .membership);
    try t.expect(span_index.key_set.membership.mayContain(3, 3));
    try t.expect(!span_index.key_set.membership.mayContain(2, 2));
}
