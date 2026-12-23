//! Immutable join build index for the execution spine.
//!
//! Imports only `std`, `../contract.zig`, and `rows.zig`. Once sealed, a
//! `JoinIndex` is strictly read-only across concurrent probes and retries.
//! Future RIGHT/FULL joins would track per-probe matched build rows on
//! `ProbeStore` rather than mutating this index.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Bucket = struct {
    hash: u64 = 0,
    first_pos: u32 = 0,
    count: u32 = 0,
};

pub const BuildOutcome = union(enum) {
    ok: *JoinIndex,
    duplicate_build_key,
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
    unique: bool,
    min_int: ?i64,
    max_int: ?i64,
    /// Always carries `schema.len` typed columns (even at 0 rows) so LEFT JOIN
    /// can gather NULL-padded rows without a separate empty-build path.
    payload_tile: C.Tile,
    key_tile: C.Tile,
    tile_storage: [1]C.Tile,
    buckets: []Bucket,
    order: []u32,
    membership: ?C.Membership,
    unique_text_keys: []C.Text,

    pub fn build(
        alloc: Allocator,
        schema: C.Schema,
        key_count: usize,
        require_unique: bool,
        payload: *const R.RowSet,
        keys: ?*const R.RowSet,
        perm: []const usize,
    ) !BuildOutcome {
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
            .unique = require_unique,
            .min_int = null,
            .max_int = null,
            .payload_tile = .{ .columns = &.{}, .len = 0 },
            .key_tile = .{ .columns = &.{}, .len = 0 },
            .tile_storage = .{.{ .columns = &.{}, .len = 0 }},
            .buckets = &.{},
            .order = &.{},
            .membership = null,
            .unique_text_keys = &.{},
        };
        errdefer idx.arena.deinit();

        const a = idx.arena.allocator();
        idx.payload_tile = try R.gather(a, .{ .set = payload }, .{ .rows = perm }, .{});
        idx.tile_storage = .{idx.payload_tile};
        if (row_count == 0) return .{ .ok = idx };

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
        var num_groups: usize = 0;
        const mask = grp_cap - 1;
        for (0..row_count) |r| {
            const h = R.hash(ksrc, r, .distinct) orelse {
                idx.has_null_key = true;
                continue;
            };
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
                if (g.hash == h and R.equal(ksrc, r, ksrc, g.rep, .distinct)) {
                    if (require_unique) {
                        idx.deinit();
                        return .duplicate_build_key;
                    }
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

        // Frozen membership summary for single-column int or text keys.
        if (idx.isSingleIntKey()) {
            if (num_groups == 0) {
                idx.membership = .{ .sorted = &.{} };
            } else {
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
                idx.min_int = lo;
                idx.max_int = hi;
                const span: u64 = @bitCast(hi -% lo);
                if (span < std.math.maxInt(u64) and span + 1 == sorted.len) {
                    idx.membership = .{ .range = .{ .lo = lo, .hi = hi } };
                } else if (span < 65536 and (span / 64 + 1) <= sorted.len) {
                    const n_words: usize = @intCast(span / 64 + 1);
                    const bits = try a.alloc(u64, n_words);
                    @memset(bits, 0);
                    for (sorted) |k| {
                        const off: usize = @intCast(@as(u64, @bitCast(k -% lo)));
                        bits[off >> 6] |= @as(u64, 1) << @truncate(off);
                    }
                    idx.membership = .{ .dense = .{ .base = lo, .bits = bits } };
                } else {
                    idx.membership = .{ .sorted = try a.dupe(i64, sorted) };
                }
            }
        } else if (idx.isSingleTextKey() and num_groups > 0) {
            idx.unique_text_keys = try a.alloc(C.Text, num_groups);
            var ti: usize = 0;
            for (groups) |g| {
                if (!g.used) continue;
                idx.unique_text_keys[ti] = idx.key_tile.columns[0].data.text[g.rep];
                ti += 1;
            }
        }

        return .{ .ok = idx };
    }

    pub fn isSingleIntKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .int;
    }

    pub fn isSingleTextKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .text;
    }

    /// Lock-free lookup returning matching build row indices in build input order.
    pub fn findMatches(self: *const JoinIndex, probe_key_cols: []const C.Column, probe_row: usize) []const u32 {
        if (self.buckets.len == 0) return &.{};
        const psrc: R.Source = .{ .columns = probe_key_cols };
        const ksrc: R.Source = .{ .columns = self.key_tile.columns };
        const h = R.hash(psrc, probe_row, .distinct) orelse return &.{};
        const mask = self.buckets.len - 1;
        var slot: usize = @intCast(h & mask);
        while (true) {
            const b = self.buckets[slot];
            if (b.count == 0) return &.{};
            if (b.hash == h and R.equal(psrc, probe_row, ksrc, self.order[b.first_pos], .distinct)) {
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
            .membership = self.membership,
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
