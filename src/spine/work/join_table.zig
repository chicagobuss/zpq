//! The index a join looks its keys up in, made once from every row of one side.
//!
//! After it is sealed nothing changes it, so any number of joins may read it at the same time. Which of its
//! rows found a partner is not kept here: that belongs to one join, and two joins may share this index.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Allocator = std.mem.Allocator;

const dense_span_max: u64 = 1 << 24;
const bits_span_max: u64 = 1 << 24;

pub const Bucket = struct {
    hash: u64 = 0,
    first_pos: u32 = 0,
    count: u32 = 0,
};

const Slot = struct {
    head: u32 = 0,
    count: u32 = 0,
};

const Dense = struct {
    lo: i64,
    span: u64,
    slots: []Slot,
    bits: []u64,
};

const HashPart = struct {
    buckets: []Bucket,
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
    next: []u32,
    order: []u32,
    dense: ?Dense = null,
    parts: []HashPart = &.{},
    key_set: C.KeySet = .all,
    filled: std.atomic.Value(usize) = .init(0),
    workers: usize = 1,

    pub fn create(
        alloc: Allocator,
        schema: C.Schema,
        key_count: usize,
        payload_tile: C.Tile,
        key_tile: C.Tile,
        workers: usize,
    ) !*JoinIndex {
        const row_count = payload_tile.len;
        if (row_count > std.math.maxInt(u32)) return error.TooManyBuildRows;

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
            .next = &.{},
            .order = &.{},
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

        idx.next = try a.alloc(u32, row_count);

        if (idx.wantDense()) {
            try idx.allocDense();
        } else {
            try idx.allocHash();
        }
        return idx;
    }

    fn wantDense(self: *const JoinIndex) bool {
        if (!self.isSingleIntKey()) return false;
        const bounds = keyBounds(self.key_tile.columns[0], self.row_count) orelse return false;
        const span = bounds.span;
        if (span == 0 or span > dense_span_max) return false;
        return span <= @as(u64, self.row_count) * 4 or span <= 65536;
    }

    fn allocDense(self: *JoinIndex) !void {
        const a = self.arena.allocator();
        const bounds = keyBounds(self.key_tile.columns[0], self.row_count).?;
        const nslots: usize = @intCast(bounds.span);
        const slots = try a.alloc(Slot, nslots);
        @memset(slots, .{});
        const nwords = (nslots + 63) / 64;
        const bits = try a.alloc(u64, nwords);
        @memset(bits, 0);
        self.dense = .{ .lo = bounds.lo, .span = bounds.span, .slots = slots, .bits = bits };
        self.has_null_key = bounds.has_null;
        self.non_null_key_rows = bounds.non_null;
    }

    fn allocHash(self: *JoinIndex) !void {
        const a = self.arena.allocator();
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
            const buckets = std.math.ceilPowerOfTwo(usize, @max(8, 2 * n)) catch return error.OutOfMemory;
            part.buckets = try a.alloc(Bucket, buckets);
            @memset(part.buckets, .{});
        }
    }

    /// Not from the bits that choose the bucket: a part's keys would all want the same few of its buckets.
    inline fn partOf(self: *const JoinIndex, h: u64) usize {
        return @intCast((h >> 32) & (self.parts.len - 1));
    }

    /// Fill this worker's share. Dense slices are 64-key aligned; hash workers own `part % workers`.
    pub fn fill(self: *JoinIndex, worker: usize, workers: usize) void {
        if (self.row_count != 0) {
            if (self.dense) |*d| {
                self.fillDense(d, worker, workers);
            } else {
                self.fillHash(worker, workers);
            }
        }
        _ = self.filled.fetchAdd(1, .monotonic);
    }

    fn fillDense(self: *JoinIndex, d: *Dense, worker: usize, workers: usize) void {
        const keys = self.key_tile.columns[0];
        const n = if (workers == 0) 1 else workers;
        // Own whole 64-key words so two workers never share a slot cache line
        // or a `.dense` bit word.
        const nwords = (d.span + 63) / 64;
        const per = (nwords + n - 1) / n;
        const w0 = @as(u64, worker) * per;
        const w1 = @min(nwords, w0 + per);
        const begin: u64 = w0 * 64;
        const end: u64 = @min(d.span, w1 * 64);
        if (begin >= end) return;

        const plain: ?[]const i64 = switch (keys.data) {
            .int => |s| s,
            else => null,
        };
        for (0..self.row_count) |r| {
            const k = if (plain) |ids| blk: {
                if (!R.valid(keys.valid, r)) continue;
                break :blk ids[r];
            } else (R.value(keys, r) orelse continue).int;
            if (k < d.lo) continue;
            const off: u64 = @bitCast(k -% d.lo);
            if (off < begin or off >= end) continue;
            const slot = &d.slots[@intCast(off)];
            d.bits[@intCast(off >> 6)] |= @as(u64, 1) << @truncate(off);
            self.follow(&slot.head, &slot.count, @intCast(r));
        }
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
        for (self.order[first..][0..count]) |*to| {
            row = self.next[row];
            to.* = row;
        }
        cursor.* += count;
        return first;
    }

    pub fn finish(self: *JoinIndex) !void {
        if (self.row_count == 0) return;
        const a = self.arena.allocator();
        if (self.non_null_key_rows > 0) {
            if (self.dense) |*d| {
                var distinct: usize = 0;
                var dups = false;
                for (d.slots) |slot| {
                    if (slot.count == 0) continue;
                    distinct += 1;
                    if (slot.count > 1) dups = true;
                }
                self.distinct_keys = distinct;
                // Unique keys keep the build row in `head`. Duplicates still
                // pack into `order` so a probe can walk one slice.
                if (dups) {
                    self.order = try a.alloc(u32, self.non_null_key_rows);
                    var cursor: u32 = 0;
                    for (d.slots) |*slot| {
                        if (slot.count > 0) slot.head = self.inOrder(slot.head, slot.count, &cursor);
                    }
                }
            } else {
                self.order = try a.alloc(u32, self.non_null_key_rows);
                var cursor: u32 = 0;
                var distinct: usize = 0;
                for (self.parts) |*part| {
                    for (part.buckets) |*b| {
                        if (b.count == 0) continue;
                        distinct += 1;
                        b.first_pos = self.inOrder(b.first_pos, b.count, &cursor);
                    }
                }
                self.distinct_keys = distinct;
            }
        }
        try self.publishKeySet();
    }

    fn publishKeySet(self: *JoinIndex) !void {
        if (self.distinct_keys == 0) {
            self.key_set = .none;
            return;
        }
        if (self.dense) |d| {
            if (d.span == self.distinct_keys) {
                const hi: i64 = @intCast(@as(i128, d.lo) + @as(i128, d.span) - 1);
                self.key_set = .{ .membership = .{ .range = .{ .lo = d.lo, .hi = hi } } };
                return;
            }
            self.key_set = .{ .membership = .{ .dense = .{ .base = d.lo, .bits = d.bits } } };
            return;
        }
        if (self.isSingleIntKey()) {
            const bounds = keyBounds(self.key_tile.columns[0], self.row_count) orelse {
                self.key_set = .all;
                return;
            };
            if (bounds.span > 0 and bounds.span <= bits_span_max) {
                const a = self.arena.allocator();
                const nwords: usize = @intCast((bounds.span + 63) / 64);
                const bits = try a.alloc(u64, nwords);
                @memset(bits, 0);
                const keys = self.key_tile.columns[0];
                for (0..self.row_count) |r| {
                    const key = R.value(keys, r) orelse continue;
                    const off: u64 = @bitCast(key.int -% bounds.lo);
                    bits[@intCast(off >> 6)] |= @as(u64, 1) << @truncate(off);
                }
                if (bounds.span == self.distinct_keys) {
                    const hi: i64 = @intCast(@as(i128, bounds.lo) + @as(i128, bounds.span) - 1);
                    self.key_set = .{ .membership = .{ .range = .{ .lo = bounds.lo, .hi = hi } } };
                } else {
                    self.key_set = .{ .membership = .{ .dense = .{ .base = bounds.lo, .bits = bits } } };
                }
                return;
            }
            const a = self.arena.allocator();
            const sorted = try a.alloc(i64, self.distinct_keys);
            var n: usize = 0;
            const keys = self.key_tile.columns[0];
            // Distinct keys in first-seen order, then sort. Probe never reads this list.
            var seen = std.AutoHashMap(i64, void).init(self.allocator);
            defer seen.deinit();
            for (0..self.row_count) |r| {
                const key = R.value(keys, r) orelse continue;
                const gop = try seen.getOrPut(key.int);
                if (!gop.found_existing) {
                    sorted[n] = key.int;
                    n += 1;
                }
            }
            std.mem.sort(i64, sorted[0..n], {}, std.sort.asc(i64));
            self.key_set = .{ .membership = .{ .sorted = sorted[0..n] } };
            return;
        }
        if (self.isSingleTextKey()) {
            const a = self.arena.allocator();
            const sorted = try a.alloc(C.Text, self.distinct_keys);
            var n: usize = 0;
            for (self.parts) |part| {
                for (part.buckets) |b| {
                    if (b.count == 0) continue;
                    sorted[n] = self.key_tile.columns[0].data.bytes[self.order[b.first_pos]];
                    n += 1;
                }
            }
            std.mem.sortUnstable(C.Text, sorted[0..n], {}, C.textBefore);
            self.key_set = .{ .keys = .{ .bytes = sorted[0..n] } };
        }
    }

    /// Whether no two rows have the same key, so that nobody finds more than one.
    pub fn alone(self: *const JoinIndex) bool {
        return self.distinct_keys == self.non_null_key_rows;
    }

    pub fn isSingleIntKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .int;
    }

    pub fn isSingleTextKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .bytes;
    }

    pub inline fn findDenseKey(self: *const JoinIndex, k: i64) []const u32 {
        const d = self.dense orelse return &.{};
        if (k < d.lo) return &.{};
        const off: u64 = @bitCast(k -% d.lo);
        if (off >= d.span) return &.{};
        const slot = &d.slots[@intCast(off)];
        if (slot.count == 0) return &.{};
        if (self.order.len == 0) {
            const one: *const [1]u32 = @ptrCast(&slot.head);
            return one;
        }
        return self.order[slot.head..][0..slot.count];
    }

    /// Soon `findDenseKey` will be asked for this one.
    pub inline fn fetchNumber(self: *const JoinIndex, k: i64) void {
        const d = self.dense orelse return;
        const off = std.math.cast(usize, std.math.sub(i64, k, d.lo) catch return) orelse return;
        if (off < d.span) @prefetch(&d.slots[off], .{});
    }

    /// Soon `findMatches` will be asked for a key with this hash.
    pub inline fn fetchHash(self: *const JoinIndex, h: u64) void {
        if (self.parts.len == 0) return;
        const buckets = self.parts[self.partOf(h)].buckets;
        @prefetch(&buckets[@intCast(h & (buckets.len - 1))], .{});
    }

    pub fn findMatches(
        self: *const JoinIndex,
        match: *const R.Source.Matcher,
        hash: ?u64,
        probe_row: usize,
    ) []const u32 {
        const h = hash orelse return &.{};
        if (self.dense != null) {
            const pv = match.a.value(0, probe_row) orelse return &.{};
            return self.findDenseKey(pv.int);
        }
        if (self.parts.len == 0) return &.{};
        const buckets = self.parts[self.partOf(h)].buckets;
        const mask = buckets.len - 1;
        var slot: usize = @intCast(h & mask);
        while (true) {
            const b = buckets[slot];
            if (b.count == 0) return &.{};
            if (b.hash == h and match.equal(probe_row, self.order[b.first_pos])) {
                return self.order[b.first_pos..][0..b.count];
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
        self.arena.deinit();
        alloc.destroy(self);
    }
};

const Bounds = struct { lo: i64, span: u64, non_null: usize, has_null: bool };

fn keyBounds(col: C.Column, n: usize) ?Bounds {
    var lo: i64 = std.math.maxInt(i64);
    var hi: i64 = std.math.minInt(i64);
    var non_null: usize = 0;
    var has_null = false;
    for (0..n) |r| {
        const v = R.value(col, r) orelse {
            has_null = true;
            continue;
        };
        non_null += 1;
        lo = @min(lo, v.int);
        hi = @max(hi, v.int);
    }
    if (non_null == 0) return null;
    const span_i = @as(i128, hi) - @as(i128, lo) + 1;
    if (span_i <= 0 or span_i > std.math.maxInt(u64)) return null;
    return .{ .lo = lo, .span = @intCast(span_i), .non_null = non_null, .has_null = has_null };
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
        const tile: C.Tile = .{ .columns = &.{.{ .data = .{ .bytes = texts[0..n] } }}, .len = n };
        const index = try JoinIndex.create(t.allocator, schema, 1, tile, tile, 32);
        defer index.deinit();
        for (0..32) |w| index.fill(w, 32);
        try index.finish();
        const keys: R.Source = .{ .columns = &.{.{ .data = .{ .bytes = &texts } }} };
        const match = R.Source.Matcher.init(keys, .{ .columns = tile.columns }, .distinct);
        var hashes: R.Hashes = .{ .source = keys, .len = texts.len };
        for (0..texts.len) |row| {
            const found = index.findMatches(&match, hashes.at(row), row);
            try t.expectEqualSlices(u32, if (row < n) &.{@intCast(row)} else &.{}, found);
        }
    }
}

test "join index: a key's rows come in order, also when it has very many" {
    const t = std.testing;
    // A step for each earlier row of the key would be 20 billion of them.
    const n = 200_000;
    const ints = try t.allocator.alloc(i64, n);
    defer t.allocator.free(ints);
    const texts = try t.allocator.alloc(C.Text, n);
    defer t.allocator.free(texts);
    for (ints, texts, 0..) |*int, *text, i| {
        const rare = i % 1000 == 7;
        int.* = if (rare) 5 else 3;
        text.* = if (rare) "rare" else "common";
    }
    const schema: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} } }};
    for ([_]C.Column{ .{ .data = .{ .int = ints } }, .{ .data = .{ .bytes = texts } } }) |key| {
        for ([_]usize{ 1, 3 }) |workers| {
            const tile: C.Tile = .{ .columns = &.{key}, .len = n };
            const index = try JoinIndex.create(t.allocator, schema, 1, tile, tile, workers);
            defer index.deinit();
            try t.expectEqual(key.data == .int, index.dense != null);
            for (0..workers) |w| index.fill(w, workers);
            try index.finish();
            try t.expectEqual(2, index.distinct_keys);
            const keys: R.Source = .{ .columns = &.{key} };
            const match = R.Source.Matcher.init(keys, keys, .distinct);
            var hashes: R.Hashes = .{ .source = keys, .len = n };
            var seen: usize = 0;
            for ([_]usize{ 0, 7 }) |row| {
                const found = index.findMatches(&match, hashes.at(row), row);
                try t.expectEqual(row, found[0]);
                for (found[0 .. found.len - 1], found[1..]) |one, next| try t.expect(one < next);
                for (found) |one| try t.expectEqual(ints[row], ints[one]);
                seen += found.len;
            }
            try t.expectEqual(n, seen);
        }
    }
}
