//! The index a join looks its keys up in, made once from every row of one side.
//!
//! After it is sealed nothing changes it, so any number of joins may read it at the same time. Which of its
//! rows found a partner is not kept here: that belongs to one join, and two joins may share this index.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Bucket = struct {
    hash: u64 = 0,
    first_pos: u32 = 0,
    count: u32 = 0,
};

const HashPart = struct {
    buckets: []Bucket,

    /// So many for `rows` rows that a search always ends at a free one.
    fn bucketsFor(rows: usize) !usize {
        return std.math.ceilPowerOfTwo(usize, @max(8, 2 * rows)) catch error.OutOfMemory;
    }
};

/// Read-only index over build rows ordered by input `Position`.
/// Borrows `schema` from the plan (which outlives every step) and owns all
/// materialized storage inside `arena`.
pub const JoinIndex = struct {
    allocator: Allocator,
    arena: std.heap.ArenaAllocator,
    schema: C.Schema,
    key_types: []C.Lane,
    key_count: usize,
    row_count: usize,
    non_null_key_rows: usize,
    distinct_keys: usize,
    has_null_key: bool,
    /// Always carries `schema.len` typed columns (even at 0 rows) so LEFT JOIN
    /// can gather NULL-padded rows without a separate empty-build path.
    payload_tile: C.Tile,
    key_tile: C.Tile,
    tile_storage: [1]C.Tile,
    /// The rows of a key, in a ring. While they are collected a key knows only its last row, and that one leads to the
    /// first: neither has to be searched for, however many rows a key has.
    next: []u32 = &.{},
    /// Finds the keys if there is one and it is a whole number, unless its values are too far apart. Else `parts` do.
    bits: ?K.Bits = null,
    sorting: ?K.Sorting = null,
    bounds: K.Bounds = .{},
    parts: []HashPart = &.{},
    rows: K.Rows = .{},
    key_set: C.KeySet = .all,
    workers: usize = 1,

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

        const idx = try alloc.create(JoinIndex);
        errdefer alloc.destroy(idx);
        idx.* = .{
            .allocator = alloc,
            .arena = .init(alloc),
            .schema = schema,
            .key_types = &.{},
            .key_count = key_count,
            .row_count = row_count,
            .non_null_key_rows = 0,
            .distinct_keys = 0,
            .has_null_key = false,
            .payload_tile = payload_tile,
            .key_tile = key_tile,
            .tile_storage = .{payload_tile},
            .workers = @max(workers, 1),
        };
        errdefer idx.arena.deinit();

        if (row_count == 0) {
            idx.key_set = .none;
            return idx;
        }
        if (key_tile.columns.len != key_count) return error.KeyCountMismatch;

        const a = idx.arena.allocator();
        idx.key_types = try a.alloc(C.Lane, key_tile.columns.len);
        for (key_tile.columns, idx.key_types) |kc, *dst| dst.* = R.columnType(kc);

        if (bounds) |all| {
            idx.bounds = all;
            idx.has_null_key = all.nulls;
            idx.non_null_key_rows = all.rows;
            if (all.rows == 0) return idx;
            if (K.Bits.suit(all, try HashPart.bucketsFor(all.rows) * @sizeOf(Bucket))) {
                idx.bits = try .init(alloc, all, idx.workers);
                return idx;
            }
        }
        idx.non_null_key_rows = 0;
        try idx.allocHash();
        return idx;
    }

    fn allocHash(self: *JoinIndex) !void {
        const a = self.arena.allocator();
        self.next = try a.alloc(u32, self.row_count);
        const p = std.math.ceilPowerOfTwo(usize, self.workers) catch return error.OutOfMemory;
        self.parts = try a.alloc(HashPart, p);
        const rows = try a.alloc(usize, p);
        @memset(rows, 0);
        const ksrc: R.Source = .{ .columns = self.key_tile.columns };
        var hashes: R.Hashes = .{ .source = ksrc, .len = self.row_count };
        for (0..self.row_count) |r| {
            if (hashes.at(r)) |h| rows[self.partOf(h)] += 1 else self.has_null_key = true;
        }
        // Each part by its own rows, never by an even share: a search ends at a free bucket, so every part needs one.
        for (self.parts, rows) |*part, n| {
            self.non_null_key_rows += n;
            part.buckets = try a.alloc(Bucket, try HashPart.bucketsFor(n));
            @memset(part.buckets, .{});
        }
    }

    /// Not from the bits that choose the bucket: a part's keys would all want the same few of its buckets.
    inline fn partOf(self: *const JoinIndex, h: u64) usize {
        return @intCast((h >> 32) & (self.parts.len - 1));
    }

    /// A worker's part of a round. True if there is another round, which begins when all are through with this one.
    pub fn fill(self: *JoinIndex, round: usize, share: K.Share) !bool {
        if (self.non_null_key_rows == 0) return false;
        const bits = if (self.bits) |*bits| bits else {
            self.fillHash(share.n, share.of);
            return false;
        };
        const keys = self.key_tile.columns[0];
        switch (round) {
            0 => bits.clear(share),
            1 => bits.set(keys.data.int, keys.valid, share),
            2 => bits.count(share),
            3 => {
                bits.number(share);
                if (share.n == 0) {
                    bits.len = bits.total();
                    self.distinct_keys = bits.len;
                    self.sorting = try .init(self.allocator, keys, bits, self.bounds, self.workers, &self.rows);
                }
            },
            else => return self.sorting.?.round(round - 4, share, &self.rows),
        }
        return true;
    }

    fn fillHash(self: *JoinIndex, worker: usize, workers: usize) void {
        const ksrc: R.Source = .{ .columns = self.key_tile.columns };
        const match = R.Source.Matcher.init(ksrc, ksrc, .distinct);
        var hashes: R.Hashes = .{ .source = ksrc, .len = self.row_count };
        const n = if (workers == 0) 1 else workers;
        for (0..self.row_count) |r| {
            const h = hashes.at(r) orelse continue;
            const pi = self.partOf(h);
            if (pi % n != worker) continue;
            const part = &self.parts[pi];
            const mask = part.buckets.len - 1;
            var slot: usize = @intCast(h & mask);
            while (true) {
                const b = &part.buckets[slot];
                if (b.count == 0 or b.hash == h and match.equal(r, b.first_pos)) {
                    b.hash = h;
                    self.follow(&b.first_pos, &b.count, @intCast(r));
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }
    }

    /// Row `r` comes after the other rows of its key, of which `last` was the last one.
    inline fn follow(self: *JoinIndex, last: *u32, count: *u32, r: u32) void {
        self.next[r] = if (count.* == 0) r else self.next[last.*];
        if (count.* > 0) self.next[last.*] = r;
        last.* = r;
        count.* += 1;
    }

    /// Write down a key's rows from `cursor` on, and say where they begin.
    fn inOrder(self: *JoinIndex, last: u32, count: u32, cursor: *u32) u32 {
        const first = cursor.*;
        var row = last;
        for (self.rows.list[first..][0..count]) |*to| {
            row = self.next[row];
            to.* = row;
        }
        cursor.* += count;
        return first;
    }

    /// Once, after the last round.
    pub fn finish(self: *JoinIndex) !void {
        if (self.sorting) |*sorting| sorting.deinit(self.allocator);
        self.sorting = null;
        if (self.non_null_key_rows > 0 and self.bits == null) {
            self.rows.list = try self.allocator.alloc(u32, self.non_null_key_rows);
            var cursor: u32 = 0;
            for (self.parts) |*part| {
                for (part.buckets) |*b| {
                    if (b.count == 0) continue;
                    self.distinct_keys += 1;
                    b.first_pos = self.inOrder(b.first_pos, b.count, &cursor);
                }
            }
        }
        try self.publishKeySet();
    }

    fn publishKeySet(self: *JoinIndex) !void {
        if (self.distinct_keys == 0) {
            self.key_set = .none;
            return;
        }
        if (self.bits) |*bits| {
            self.key_set = .{ .membership = bits.membership() };
            return;
        }
        if (self.isSingleIntKey()) {
            const sorted = try self.different(.int);
            std.mem.sortUnstable(i64, sorted, {}, std.sort.asc(i64));
            self.key_set = .{ .membership = .{ .sorted = sorted } };
        }
        if (self.isSingleTextKey()) {
            const sorted = try self.different(.bytes);
            std.mem.sortUnstable(C.Text, sorted, {}, C.textBefore);
            self.key_set = .{ .keys = .{ .bytes = sorted } };
        }
    }

    /// Whether no two rows have the same key, so that nobody finds more than one.
    pub fn alone(self: *const JoinIndex) bool {
        return self.distinct_keys == self.non_null_key_rows;
    }

    /// The only key's different values, in no order.
    fn different(self: *JoinIndex, comptime lane: C.Lane) ![]R.Of(lane) {
        const values = @field(self.key_tile.columns[0].data, @tagName(lane));
        const all = try self.arena.allocator().alloc(R.Of(lane), self.distinct_keys);
        var n: usize = 0;
        for (self.parts) |part| for (part.buckets) |b| if (b.count > 0) {
            all[n] = values[self.rows.list[b.first_pos]];
            n += 1;
        };
        return all;
    }

    pub fn isSingleIntKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .int;
    }

    pub fn isSingleTextKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .bytes;
    }

    /// Soon `findMatches` will be asked for a key with this hash.
    pub inline fn fetchHash(self: *const JoinIndex, h: u64) void {
        if (self.parts.len == 0) return;
        const buckets = self.parts[self.partOf(h)].buckets;
        @prefetch(&buckets[@intCast(h & (buckets.len - 1))], .{});
    }

    /// The rows with a probe row's key, if `bits` don't know the numbers.
    pub fn findMatches(
        self: *const JoinIndex,
        match: *const R.Source.Matcher,
        hash: ?u64,
        probe_row: usize,
    ) K.Rows.Found {
        const h = hash orelse return .{};
        if (self.parts.len == 0) return .{};
        const buckets = self.parts[self.partOf(h)].buckets;
        const mask = buckets.len - 1;
        var slot: usize = @intCast(h & mask);
        while (true) {
            const b = buckets[slot];
            if (b.count == 0) return .{};
            if (b.hash == h and match.equal(probe_row, self.rows.list[b.first_pos])) {
                return .{ .first = b.first_pos, .len = b.count };
            }
            slot = (slot + 1) & mask;
        }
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
        if (self.bits) |*bits| bits.deinit(alloc);
        self.rows.deinit(alloc);
        self.arena.deinit();
        alloc.destroy(self);
    }
};

/// Made and filled by workers that take turns.
fn madeForTest(schema: C.Schema, key: C.Column, rows: usize, workers: usize) !*JoinIndex {
    const tile: C.Tile = .{ .columns = &.{key}, .len = rows };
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
    // Some of 32 parts get far more than an even share of 100 keys. If one is full, a search in it never ends.
    const n = 100;
    var names: [2 * n][8]u8 = undefined;
    var texts: [2 * n]C.Text = undefined;
    const schema: C.Schema = &.{.{ .name = "k", .meaning = .text }};
    for (0..40) |set| {
        for (&names, &texts, 0..) |*name, *text, i| {
            std.mem.writeInt(u64, name, set * names.len + i, .little);
            text.* = name;
        }
        const held: C.Column = .{ .data = .{ .bytes = texts[0..n] } };
        const index = try madeForTest(schema, held, n, 32);
        defer index.deinit();
        const keys: R.Source = .{ .columns = &.{.{ .data = .{ .bytes = &texts } }} };
        const match = R.Source.Matcher.init(keys, .{ .columns = &.{held} }, .distinct);
        var hashes: R.Hashes = .{ .source = keys, .len = texts.len };
        for (0..texts.len) |row| {
            const found = index.findMatches(&match, hashes.at(row), row);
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
    const key: C.Column = .{ .data = .{ .bytes = texts } };
    const keys: R.Source = .{ .columns = &.{key} };
    const match = R.Source.Matcher.init(keys, keys, .distinct);
    for ([_]usize{ 1, 3 }) |workers| {
        const index = try madeForTest(&.{.{ .name = "k", .meaning = .text }}, key, n, workers);
        defer index.deinit();
        try t.expectEqual(2, index.distinct_keys);
        var hashes: R.Hashes = .{ .source = keys, .len = n };
        var seen: usize = 0;
        for ([_]usize{ 0, 7 }) |row| {
            const found = index.findMatches(&match, hashes.at(row), row);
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
    // Three rows, where 1 MiB of bits decides, and 40,000, whose table has 2^17 buckets of 16 bytes. 64 values take 12.
    for ([_][2]usize{ .{ 3, 1 << 20 }, .{ 40_000, 1 << 21 } }) |case| {
        const rows, const bytes = case;
        const most: i64 = @intCast(bytes / 12 * 64);
        const keys = try t.allocator.alloc(i64, rows);
        defer t.allocator.free(keys);
        for ([_]i64{ 0, std.math.minInt(i64), std.math.maxInt(i64) - most }) |lo| for ([_]i64{ most - 1, most }) |far| {
            for (keys, 0..) |*key, i| key.* = lo + @as(i64, @intCast(i));
            keys[1] = lo + far;
            for ([_]usize{ 1, 32 }) |workers| {
                const schema: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} } }};
                const index = try madeForTest(schema, .{ .data = .{ .int = keys } }, rows, workers);
                defer index.deinit();
                try t.expectEqual(far < most, index.bits != null);
                try t.expectEqual(rows, index.distinct_keys);
                for (keys) |key| try t.expect(index.key_set.membership.contains(key));
                try t.expect(!index.key_set.membership.contains(lo + 1));
            }
        };
    }
}
