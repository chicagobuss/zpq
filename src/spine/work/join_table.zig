//! The index a join looks its keys up in, made once from every row of one side.
//!
//! After it is sealed nothing changes it, so any number of joins may read it at the same time. Which of its
//! rows found a partner is not kept here: that belongs to one join, and two joins may share this index.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Bucket = struct {
    hash: u64 = 0,
    first_pos: u32 = 0,
    count: u32 = 0,
};

/// Read-only hash index over build rows ordered by input `Position`.
/// Borrows `schema` from the plan (which outlives every step) and owns all
/// materialized storage inside `arena`.
pub const JoinIndex = struct {
    allocator: Allocator,
    arena: std.heap.ArenaAllocator,
    schema: C.Schema,
    key_types: []C.Type,
    key_count: usize,
    row_count: usize,
    non_null_key_rows: usize,
    has_null_key: bool,
    /// Always carries `schema.len` typed columns (even at 0 rows) so LEFT JOIN
    /// can gather NULL-padded rows without a separate empty-build path.
    payload_tile: C.Tile,
    key_tile: C.Tile,
    tile_storage: [1]C.Tile,
    buckets: []Bucket,
    order: []u32,
    key_set: C.KeySet = .all,

    pub fn build(
        alloc: Allocator,
        schema: C.Schema,
        key_count: usize,
        payload: *const R.RowSet,
        keys: ?*const R.RowSet,
        perm: []const usize,
    ) !*JoinIndex {
        const row_count = perm.len;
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
            .has_null_key = false,
            .payload_tile = .{ .columns = &.{}, .len = 0 },
            .key_tile = .{ .columns = &.{}, .len = 0 },
            .tile_storage = .{.{ .columns = &.{}, .len = 0 }},
            .buckets = &.{},
            .order = &.{},
        };
        errdefer idx.arena.deinit();

        const a = idx.arena.allocator();
        idx.payload_tile = try R.gather(a, .{ .set = payload }, .{ .rows = perm }, .{});
        idx.tile_storage = .{idx.payload_tile};
        if (row_count == 0) {
            idx.key_set = .none;
            return idx;
        }

        const kset = keys orelse return error.KeyCountMismatch;
        idx.key_tile = try R.gather(a, .{ .set = kset }, .{ .rows = perm }, .{});
        idx.key_types = try a.alloc(C.Type, idx.key_tile.columns.len);
        for (idx.key_tile.columns, idx.key_types) |kc, *dst| dst.* = R.columnType(kc);

        // Group non-NULL keys preserving ascending build input order.
        const Group = struct {
            hash: u64 = 0,
            rep: u32 = 0,
            tail: u32 = 0,
            count: u32 = 0,
            used: bool = false,
        };
        const grp_cap = std.math.ceilPowerOfTwo(usize, @max(8, row_count * 2)) catch return error.OutOfMemory;
        const groups = try alloc.alloc(Group, grp_cap);
        defer alloc.free(groups);
        @memset(groups, .{});

        const next = try alloc.alloc(u32, row_count);
        defer alloc.free(next);
        const NONE: u32 = std.math.maxInt(u32);
        @memset(next, NONE);

        const ksrc: R.Source = .{ .columns = idx.key_tile.columns };
        const row_hashes = try alloc.alloc(u64, row_count);
        defer alloc.free(row_hashes);
        const row_valid = try alloc.alloc(bool, row_count);
        defer alloc.free(row_valid);
        R.hash(ksrc, .{ .range = .{ .start = 0, .len = row_count } }, .distinct, row_hashes, row_valid);
        const match = R.Source.Matcher.init(ksrc, ksrc, .distinct);

        var num_groups: usize = 0;
        const mask = grp_cap - 1;
        for (0..row_count) |r| {
            if (!row_valid[r]) {
                idx.has_null_key = true;
                continue;
            }
            const h = row_hashes[r];
            idx.non_null_key_rows += 1;
            var slot: usize = @intCast(h & mask);
            while (true) {
                const g = &groups[slot];
                if (!g.used) {
                    g.* = .{
                        .hash = h,
                        .rep = @intCast(r),
                        .tail = @intCast(r),
                        .count = 1,
                        .used = true,
                    };
                    num_groups += 1;
                    break;
                }
                if (g.hash == h and match.equal(r, g.rep)) {
                    next[g.tail] = @intCast(r);
                    g.tail = @intCast(r);
                    g.count += 1;
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }

        // Flatten CSR match lists and compact open-addressed buckets.
        if (idx.non_null_key_rows > 0) {
            idx.order = try a.alloc(u32, idx.non_null_key_rows);
            const bcap = std.math.ceilPowerOfTwo(usize, @max(8, num_groups * 2)) catch return error.OutOfMemory;
            idx.buckets = try a.alloc(Bucket, bcap);
            @memset(idx.buckets, .{});
            const bmask = bcap - 1;
            var cursor: u32 = 0;
            for (groups) |g| {
                if (!g.used) continue;
                const first_pos = cursor;
                var cur: u32 = g.rep;
                while (cur != NONE) : (cur = next[cur]) {
                    idx.order[cursor] = cur;
                    cursor += 1;
                }
                var slot: usize = @intCast(g.hash & bmask);
                while (idx.buckets[slot].count != 0) slot = (slot + 1) & bmask;
                idx.buckets[slot] = .{ .hash = g.hash, .first_pos = first_pos, .count = g.count };
            }
        }

        // What a reader of the other side can leave rows out by.
        if (num_groups == 0) {
            idx.key_set = .none;
        } else if (idx.isSingleIntKey()) {
            const sorted = try alloc.alloc(i64, num_groups);
            defer alloc.free(sorted);
            var si: usize = 0;
            for (groups) |g| {
                if (!g.used) continue;
                sorted[si] = idx.key_tile.columns[0].data.int[g.rep];
                si += 1;
            }
            std.mem.sort(i64, sorted, {}, std.sort.asc(i64));
            const lo = sorted[0];
            const hi = sorted[sorted.len - 1];
            const span: u64 = @bitCast(hi -% lo);
            if (span < std.math.maxInt(u64) and span + 1 == sorted.len) {
                idx.key_set = .{ .membership = .{ .range = .{ .lo = lo, .hi = hi } } };
            } else if (span < 65536 and (span / 64 + 1) <= sorted.len) {
                const n_words: usize = @intCast(span / 64 + 1);
                const bits = try a.alloc(u64, n_words);
                @memset(bits, 0);
                for (sorted) |k| {
                    const off: usize = @intCast(@as(u64, @bitCast(k -% lo)));
                    bits[off >> 6] |= @as(u64, 1) << @truncate(off);
                }
                idx.key_set = .{ .membership = .{ .dense = .{ .base = lo, .bits = bits } } };
            } else {
                idx.key_set = .{ .membership = .{ .sorted = try a.dupe(i64, sorted) } };
            }
        } else if (idx.isSingleTextKey()) {
            const sorted = try a.alloc(C.Text, num_groups);
            var ti: usize = 0;
            for (groups) |g| {
                if (!g.used) continue;
                sorted[ti] = idx.key_tile.columns[0].data.text[g.rep];
                ti += 1;
            }
            std.mem.sortUnstable(C.Text, sorted, {}, C.textBefore);
            idx.key_set = .{ .keys = .{ .text = sorted } };
        }

        return idx;
    }

    pub fn isSingleIntKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .int;
    }

    pub fn isSingleTextKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .text;
    }

    /// Lock-free lookup returning matching build row indices in build input order.
    /// Uses a precomputed probe hash/non-null flag and a `Matcher` resolved once per probe tile.
    pub fn findMatches(
        self: *const JoinIndex,
        match: *const R.Source.Matcher,
        hash_val: u64,
        is_non_null: bool,
        probe_row: usize,
    ) []const u32 {
        if (self.buckets.len == 0 or !is_non_null) return &.{};
        const mask = self.buckets.len - 1;
        var slot: usize = @intCast(hash_val & mask);
        while (true) {
            const b = self.buckets[slot];
            if (b.count == 0) return &.{};
            if (b.hash == hash_val and match.equal(probe_row, self.order[b.first_pos])) {
                return self.order[b.first_pos..][0..b.count];
            }
            slot = (slot + 1) & mask;
        }
    }

    /// True if build row `b_row` could equal `probe_row` under SQL tuple `NOT IN`
    /// (every key column is NULL on either side or compares equal).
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
