//! K2 typed partition fold over K1's framework-owned byte records (`owner_keyed.Cursor`). Each partition's fold runs
//! on one thread, storing compact inline keys (<= 16 bytes) in the entry table and longer keys in a per-partition
//! `KeyArena`. Ordered floating-point SUM/AVG lanes track per-block partials and flush strictly on block transitions
//! and at end-of-partition so every output bit matches the established block-merge order at any worker count.
const std = @import("std");
const builtin = @import("builtin");
const core_memory = @import("memory.zig");
const expr_agg = @import("expr/agg.zig");
const keyed = @import("owner_keyed.zig");
const Keyed = @import("owner_packed.zig").Keyed;
const spawn = @import("spawn.zig");
const keyEql = @import("bytes.zig").keyEql;
const KeyArena = expr_agg.KeyArena;
const testing = std.testing;

pub const batch_cap = 256;

/// Ordered DOUBLE sum state (`total`, `partial`, current `block`, presence bits) using Neumaier compensated
/// summation (`F64Sum`). Zero-initialized = all NULL. Every block accumulates into `partial` with Neumaier
/// compensation and flushes `partial` into `total` via `F64Sum.merge`, preserving the correction term across
/// block transitions and matching `grouped.zig` (`foldSumGroupedOne`) and `accumulator.zig` (`Accumulator.merge`).
pub const SumF = extern struct {
    total: expr_agg.F64Sum = .{},
    partial: expr_agg.F64Sum = .{},
    block: u32 = 0,
    flags: u32 = 0,

    pub const flag_total: u32 = 1;
    pub const flag_partial: u32 = 2;

    pub inline fn add(self: *SumF, blk: u32, v: f64) bool {
        var flushed = false;
        if (self.flags & flag_partial != 0) {
            if (self.block != blk) {
                if (self.flags & flag_total != 0) {
                    self.total.merge(self.partial);
                } else {
                    self.total = self.partial;
                }
                self.flags |= flag_total;
                self.partial = expr_agg.F64Sum.init(v);
                self.block = blk;
                flushed = true;
            } else {
                self.partial.add(v);
            }
        } else {
            self.partial = expr_agg.F64Sum.init(v);
            self.block = blk;
            self.flags |= flag_partial;
        }
        return flushed;
    }

    pub inline fn flush(self: *SumF) bool {
        if (self.flags & flag_partial == 0) return false;
        if (self.flags & flag_total != 0) {
            self.total.merge(self.partial);
        } else {
            self.total = self.partial;
        }
        self.flags = flag_total;
        return true;
    }

    pub inline fn sumState(self: SumF) ?expr_agg.F64Sum {
        std.debug.assert(self.flags & flag_partial == 0);
        return if (self.flags & flag_total != 0) self.total else null;
    }

    pub inline fn result(self: SumF) ?f64 {
        return if (self.sumState()) |s| s.result() else null;
    }
};

/// Ordered DOUBLE avg state: Neumaier-compensated block-ordered `SumF` plus exact count.
pub const AvgF = extern struct {
    sum: SumF = .{},
    count: u64 = 0,

    pub inline fn add(self: *AvgF, blk: u32, v: f64) bool {
        self.count += 1;
        return self.sum.add(blk, v);
    }

    pub inline fn flush(self: *AvgF) bool {
        return self.sum.flush();
    }

    pub fn accumulator(self: AvgF) error{RowCountTooLarge}!expr_agg.Accumulator {
        if (self.count > std.math.maxInt(i64)) return error.RowCountTooLarge;
        return .{ .avg = if (self.sum.sumState()) |s|
            expr_agg.AvgState.fromFloat(s, self.count)
        else
            .{} };
    }
};

comptime {
    std.debug.assert(@sizeOf(SumF) == 40 and @alignOf(SumF) == 8);
    std.debug.assert(@sizeOf(AvgF) == 48 and @alignOf(AvgF) == 8);
    std.debug.assert(@sizeOf(expr_agg.DecSum) == 32);
}

pub const LaneKind = enum {
    count_star,
    count_val,
    sum_i,
    min_i,
    max_i,
    avg_i,
    sum_f,
    avg_f,
    min_f,
    max_f,
    sum_d,
    avg_d,
    min_d,
    max_d,
};

pub const Lane = struct {
    kind: LaneKind,
    slot_shift: u5,
    slot_off: u16,
    word_off: u16,
    present_bit: u32,
    offset: i64,
    unsigned_64: bool,

    fn needsPresence(kind: LaneKind) bool {
        return switch (kind) {
            .sum_i, .min_i, .max_i, .min_f, .max_f, .min_d, .max_d => true,
            .count_star, .count_val, .avg_i, .sum_f, .avg_f, .sum_d, .avg_d => false,
        };
    }

    fn words(kind: LaneKind) u16 {
        return switch (kind) {
            .count_star, .count_val, .min_f, .max_f => 1,
            .sum_i, .min_i, .max_i, .min_d, .max_d => 2,
            .avg_i => 3,
            .sum_d, .avg_d => 4,
            .sum_f => 5,
            .avg_f => 6,
        };
    }
};

/// Per-query layout of the typed state row (`[]u64` of `stride` words per group).
pub const StateLayout = struct {
    lanes: []const Lane,
    stride: usize,
    has_float_partials: bool,

    pub fn init(
        arena: std.mem.Allocator,
        shape: keyed.Shape,
        calls: []const expr_agg.AggCall,
        slot_map: []const u8,
    ) !StateLayout {
        std.debug.assert(calls.len == slot_map.len);
        const lanes = try arena.alloc(Lane, calls.len);
        var present_bits: u32 = 0;
        var has_float_partials = false;
        for (calls, slot_map, lanes) |call, slot_idx, *lane| {
            const kind: LaneKind = switch (call.func) {
                .count => if (call.arg == null) .count_star else .count_val,
                .sum => switch (call.result) {
                    .i64 => .sum_i,
                    .f64 => .sum_f,
                    .dec => .sum_d,
                    else => return error.BadRecord,
                },
                .avg => switch (call.result) {
                    .avg_f64 => blk: {
                        const arg = call.arg orelse return error.BadRecord;
                        break :blk if (arg.typeOf() == .f64) .avg_f else .avg_i;
                    },
                    .avg_dec => .avg_d,
                    else => return error.BadRecord,
                },
                .min => switch (call.result) {
                    .i64 => .min_i,
                    .f64 => .min_f,
                    .dec => .min_d,
                    else => return error.BadRecord,
                },
                .max => switch (call.result) {
                    .i64 => .max_i,
                    .f64 => .max_f,
                    .dec => .max_d,
                    else => return error.BadRecord,
                },
                else => return error.BadRecord,
            };
            var slot_off: u16 = 0;
            var slot_shift: u5 = 0;
            if (kind != .count_star) {
                if (slot_idx >= shape.slots.len) return error.BadRecord;
                slot_shift = @intCast(slot_idx);
                var off: usize = 0;
                for (shape.slots[0..slot_idx]) |s| off += s.bytes();
                slot_off = @intCast(off);
            }
            const bit = if (Lane.needsPresence(kind)) blk: {
                const b = present_bits;
                present_bits += 1;
                break :blk b;
            } else 0;
            if (kind == .sum_f or kind == .avg_f) has_float_partials = true;
            const u64_arg = if (call.arg) |arg|
                arg == .col_ref and arg.col_ref.unsigned_64
            else
                false;
            lane.* = .{
                .kind = kind,
                .slot_shift = slot_shift,
                .slot_off = slot_off,
                .word_off = 0,
                .present_bit = bit,
                .offset = call.offset,
                .unsigned_64 = u64_arg,
            };
        }
        var word_off: usize = (present_bits + 63) / 64;
        for (lanes) |*lane| {
            lane.word_off = @intCast(word_off);
            word_off += Lane.words(lane.kind);
        }
        return .{ .lanes = lanes, .stride = word_off, .has_float_partials = has_float_partials };
    }

    pub fn toAccumulator(
        self: StateLayout,
        row: []const u64,
        call_idx: usize,
    ) error{RowCountTooLarge}!expr_agg.Accumulator {
        const lane = self.lanes[call_idx];
        const present = !Lane.needsPresence(lane.kind) or hasPresent(row, lane.present_bit);
        return switch (lane.kind) {
            .count_star, .count_val => blk: {
                const c = row[lane.word_off];
                if (c > std.math.maxInt(i64)) return error.RowCountTooLarge;
                break :blk .{ .count = c };
            },
            .sum_i => .{ .sum_i = if (present) readI128(row, lane.word_off) else null },
            .min_i => .{ .min_i = if (present) readI128(row, lane.word_off) else null },
            .max_i => .{ .max_i = if (present) readI128(row, lane.word_off) else null },
            .avg_i => blk: {
                const count = row[lane.word_off + 2];
                if (count > std.math.maxInt(i64)) return error.RowCountTooLarge;
                break :blk .{ .avg = expr_agg.AvgState.fromInt(readI128(row, lane.word_off), count) };
            },
            .sum_f => .{ .sum_f = sumFPtrConst(row, lane.word_off).sumState() },
            .avg_f => try avgFPtrConst(row, lane.word_off).accumulator(),
            .min_f => .{ .min_f = if (present) @as(f64, @bitCast(row[lane.word_off])) else null },
            .max_f => .{ .max_f = if (present) @as(f64, @bitCast(row[lane.word_off])) else null },
            .sum_d => .{ .sum_d = readDecSum(row, lane.word_off) },
            .avg_d => .{ .avg_d = readDecSum(row, lane.word_off) },
            .min_d => .{ .min_d = if (present) readI128(row, lane.word_off) else null },
            .max_d => .{ .max_d = if (present) readI128(row, lane.word_off) else null },
        };
    }
};

inline fn hasPresent(row: []const u64, bit: u32) bool {
    return (row[bit >> 6] >> @intCast(bit & 63)) & 1 != 0;
}

inline fn setPresent(row: []u64, bit: u32) void {
    row[bit >> 6] |= @as(u64, 1) << @intCast(bit & 63);
}

inline fn readI128(row: []const u64, off: u16) i128 {
    const lo: u128 = row[off];
    const hi: u128 = row[off + 1];
    return @bitCast(lo | (hi << 64));
}

inline fn writeI128(row: []u64, off: u16, v: i128) void {
    const bits: u128 = @bitCast(v);
    row[off] = @truncate(bits);
    row[off + 1] = @truncate(bits >> 64);
}

inline fn sumFPtr(row: []u64, off: u16) *SumF {
    return @ptrCast(@alignCast(&row[off]));
}

inline fn sumFPtrConst(row: []const u64, off: u16) *const SumF {
    return @ptrCast(@alignCast(&row[off]));
}

inline fn avgFPtr(row: []u64, off: u16) *AvgF {
    return @ptrCast(@alignCast(&row[off]));
}

inline fn avgFPtrConst(row: []const u64, off: u16) *const AvgF {
    return @ptrCast(@alignCast(&row[off]));
}

inline fn readDecSum(row: []const u64, off: u16) expr_agg.DecSum {
    const lo: u128 = @as(u128, row[off]) | (@as(u128, row[off + 1]) << 64);
    const hi: i64 = @bitCast(row[off + 2]);
    const n: u64 = row[off + 3];
    return .{ .lo = lo, .hi = hi, .n = n };
}

inline fn writeDecSum(row: []u64, off: u16, d: expr_agg.DecSum) void {
    row[off] = @truncate(d.lo);
    row[off + 1] = @truncate(d.lo >> 64);
    row[off + 2] = @bitCast(d.hi);
    row[off + 3] = d.n;
}

inline fn recordI128(values: []const u8, off: u16, unsigned_64: bool) i128 {
    const raw = std.mem.readInt(u64, values[off..][0..8], .little);
    return if (unsigned_64) @as(i128, raw) else @as(i128, @as(i64, @bitCast(raw)));
}

inline fn recordF64(values: []const u8, off: u16) f64 {
    return @bitCast(std.mem.readInt(u64, values[off..][0..8], .little));
}

inline fn recordDec(values: []const u8, off: u16) i128 {
    return std.mem.readInt(i128, values[off..][0..16], .little);
}

/// Apply one typed aggregate lane across a batch of `gids.len` records belonging to ordered block `blk`.
/// Kept outside the per-row loop so each lane runs one specialized pass over the contiguous state buffer.
pub fn applyLaneBatch(
    lane: Lane,
    states: []u64,
    stride: usize,
    gids: []const u32,
    nulls: []const u32,
    vals: []const []const u8,
    blk: u32,
) u64 {
    var flushes: u64 = 0;
    switch (lane.kind) {
        .count_star => for (gids) |gid| {
            const row = states[@as(usize, gid) * stride ..][0..stride];
            row[lane.word_off] += 1;
        },
        .count_val => for (gids, nulls) |gid, n| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            row[lane.word_off] += 1;
        },
        .sum_i => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordI128(v, lane.slot_off, lane.unsigned_64) + lane.offset;
            const cur: i128 = if (hasPresent(row, lane.present_bit)) readI128(row, lane.word_off) else 0;
            setPresent(row, lane.present_bit);
            writeI128(row, lane.word_off, cur + x);
        },
        .min_i => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordI128(v, lane.slot_off, lane.unsigned_64);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                writeI128(row, lane.word_off, x);
            } else if (x < readI128(row, lane.word_off)) {
                writeI128(row, lane.word_off, x);
            }
        },
        .max_i => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordI128(v, lane.slot_off, lane.unsigned_64);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                writeI128(row, lane.word_off, x);
            } else if (x > readI128(row, lane.word_off)) {
                writeI128(row, lane.word_off, x);
            }
        },
        .avg_i => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordI128(v, lane.slot_off, lane.unsigned_64);
            writeI128(row, lane.word_off, readI128(row, lane.word_off) + x);
            row[lane.word_off + 2] += 1;
        },
        .sum_f => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            if (sumFPtr(row, lane.word_off).add(blk, recordF64(v, lane.slot_off))) flushes += 1;
        },
        .avg_f => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            if (avgFPtr(row, lane.word_off).add(blk, recordF64(v, lane.slot_off))) flushes += 1;
        },
        .min_f => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordF64(v, lane.slot_off);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                row[lane.word_off] = @bitCast(x);
            } else {
                const cur: f64 = @bitCast(row[lane.word_off]);
                row[lane.word_off] = @bitCast(expr_agg.minTotal(cur, x));
            }
        },
        .max_f => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordF64(v, lane.slot_off);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                row[lane.word_off] = @bitCast(x);
            } else {
                const cur: f64 = @bitCast(row[lane.word_off]);
                row[lane.word_off] = @bitCast(expr_agg.maxTotal(cur, x));
            }
        },
        .sum_d, .avg_d => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            var d = readDecSum(row, lane.word_off);
            d.add(recordDec(v, lane.slot_off), 1);
            writeDecSum(row, lane.word_off, d);
        },
        .min_d => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordDec(v, lane.slot_off);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                writeI128(row, lane.word_off, x);
            } else if (x < readI128(row, lane.word_off)) {
                writeI128(row, lane.word_off, x);
            }
        },
        .max_d => for (gids, nulls, vals) |gid, n, v| {
            if ((n >> lane.slot_shift) & 1 != 0) continue;
            const row = states[@as(usize, gid) * stride ..][0..stride];
            const x = recordDec(v, lane.slot_off);
            if (!hasPresent(row, lane.present_bit)) {
                setPresent(row, lane.present_bit);
                writeI128(row, lane.word_off, x);
            } else if (x > readI128(row, lane.word_off)) {
                writeI128(row, lane.word_off, x);
            }
        },
    }
    return flushes;
}

/// Flush all remaining open block partials for ordered float lanes in `states`.
pub fn flushPartials(layout: StateLayout, states: []u64, groups: usize) u64 {
    if (!layout.has_float_partials or groups == 0) return 0;
    var flushes: u64 = 0;
    for (layout.lanes) |lane| switch (lane.kind) {
        .sum_f => for (0..groups) |g| {
            const row = states[g * layout.stride ..][0..layout.stride];
            if (sumFPtr(row, lane.word_off).flush()) flushes += 1;
        },
        .avg_f => for (0..groups) |g| {
            const row = states[g * layout.stride ..][0..layout.stride];
            if (avgFPtr(row, lane.word_off).flush()) flushes += 1;
        },
        else => {},
    };
    return flushes;
}

pub const Entry = struct {
    hash: u32,
    key_len: u32,
    first: u64,
    key_data: extern union {
        inline_bytes: [16]u8,
        arena_ref: u32,
    },

    pub inline fn key(e: *const Entry, arena: *const KeyArena) []const u8 {
        return if (e.key_len <= 16) e.key_data.inline_bytes[0..e.key_len] else arena.get(e.key_data.arena_ref);
    }
};

/// One partition's open-addressed group table, typed state buffer, and per-partition `KeyArena`.
pub const PartitionTable = struct {
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    states: std.ArrayListUnmanaged(u64) = .empty,
    slots: []u32 = &.{},
    /// Keys past 16 bytes draw geometrically from 4 KiB chunks so high partition counts do not over-reserve upfront.
    arena: KeyArena = .{ .bootstrap = 4096 },

    pub fn deinit(t: *PartitionTable, a: std.mem.Allocator) void {
        a.free(t.slots);
        t.entries.deinit(a);
        t.states.deinit(a);
        t.arena.deinit(a);
        t.* = .{};
    }

    pub fn dropSlots(t: *PartitionTable, a: std.mem.Allocator) void {
        if (t.slots.len != 0) {
            a.free(t.slots);
            t.slots = &.{};
        }
    }

    fn ensureSlots(t: *PartitionTable, a: std.mem.Allocator, cap: usize) !void {
        if (t.slots.len < cap) {
            const next = try a.alloc(u32, cap);
            a.free(t.slots);
            t.slots = next;
        }
        @memset(t.slots, 0);
        const mask = t.slots.len - 1;
        for (t.entries.items, 0..) |e, i| {
            var pos: usize = @as(usize, e.hash) & mask;
            while (t.slots[pos] != 0) pos = (pos + 1) & mask;
            t.slots[pos] = @intCast(i + 1);
        }
    }

    pub fn getOrInsert(
        t: *PartitionTable,
        a: std.mem.Allocator,
        charged: *core_memory.Charged,
        hash: u32,
        key_bytes: []const u8,
        position: u64,
        stride: usize,
    ) keyed.Error!u32 {
        if (t.entries.items.len >= t.slots.len / 2) {
            const cap = if (t.slots.len == 0) 64 else std.math.mul(usize, t.slots.len, 2) catch
                return error.ExceededMemoryBudget;
            t.ensureSlots(a, cap) catch |e| return charged.refusal(e);
        }
        const mask = t.slots.len - 1;
        var pos: usize = @as(usize, hash) & mask;
        while (t.slots[pos] != 0) : (pos = (pos + 1) & mask) {
            const gid = t.slots[pos] - 1;
            const e = &t.entries.items[gid];
            if (e.hash == hash and e.key_len == key_bytes.len and keyEql(e.key(&t.arena), key_bytes)) {
                if (position < e.first) e.first = position;
                return gid;
            }
        }
        if (t.entries.items.len >= std.math.maxInt(u32) - 1) return error.ExceededMemoryBudget;
        const key_len = std.math.cast(u32, key_bytes.len) orelse return error.ExceededMemoryBudget;
        // Reserve entry and state capacity before writing to KeyArena so a refusal mutates neither table nor slots.
        t.entries.ensureUnusedCapacity(a, 1) catch |e| return charged.refusal(e);
        t.states.ensureUnusedCapacity(a, stride) catch |e| return charged.refusal(e);
        var entry: Entry = .{
            .hash = hash,
            .key_len = key_len,
            .first = position,
            .key_data = .{ .inline_bytes = @splat(0) },
        };
        if (key_len <= 16) {
            @memcpy(entry.key_data.inline_bytes[0..key_len], key_bytes);
        } else {
            entry.key_data = .{ .arena_ref = t.arena.put(a, key_bytes) catch |e| return charged.refusal(e) };
        }
        const gid: u32 = @intCast(t.entries.items.len);
        t.entries.appendAssumeCapacity(entry);
        const row = t.states.addManyAsSliceAssumeCapacity(stride);
        @memset(row, 0);
        t.slots[pos] = gid + 1;
        return gid;
    }
};

pub const FoldStats = struct {
    records: u64 = 0,
    segments: u64 = 0,
    groups: u64 = 0,
    flushes: u64 = 0,
    arena_bytes: usize = 0,
    max_record_bytes: usize = 0,
};

pub const Folder = struct {
    charged: core_memory.Charged,
    shape: keyed.Shape,
    shift: u6,
    ordered: bool,
    layout: StateLayout,
    pieces: []PartitionTable,
    visit: if (builtin.is_test) ?keyed.Probe.Visit else void = if (builtin.is_test) null else {},
    gate: if (builtin.is_test) *std.atomic.Value(bool) else void = if (builtin.is_test) undefined else {},
    stats: FoldStats = .{},

    pub fn receive(f: *Folder, p: usize, cursor: *keyed.Cursor) !void {
        const a = f.charged.allocator();
        var table: PartitionTable = .{};
        errdefer table.deinit(a);
        var seen_pos = if (comptime builtin.is_test) std.StringHashMapUnmanaged(u64).empty else {};
        defer if (comptime builtin.is_test) seen_pos.deinit(a);

        var prev_block: ?u32 = null;
        var gids: [batch_cap]u32 = undefined;
        var nulls: [batch_cap]u32 = undefined;
        var vals: [batch_cap][]const u8 = undefined;

        var pending = try cursor.next();
        while (pending != null) {
            const blk = cursor.current().?.block;
            if (prev_block) |pb| if (blk < pb) return error.BadRecord;
            prev_block = blk;

            var n: usize = 0;
            while (pending) |r| {
                if (comptime builtin.is_test) {
                    const hash = std.hash.Wyhash.hash(0, r.key);
                    const part: usize = @intCast(hash >> f.shift);
                    if (r.hash != @as(u32, @truncate(hash)) or part != p) return error.BadRecord;
                    const slot = seen_pos.getOrPut(a, r.key) catch |e| return f.charged.refusal(e);
                    if (f.ordered and slot.found_existing and slot.value_ptr.* >= r.position) return error.BadRecord;
                    slot.value_ptr.* = r.position;
                    if (f.visit) |visit| {
                        while (f.gate.cmpxchgWeak(false, true, .acquire, .monotonic) != null)
                            std.atomic.spinLoopHint();
                        defer f.gate.store(false, .release);
                        try visit.call(visit.ctx, f.shape, r);
                    }
                }
                gids[n] = try table.getOrInsert(a, &f.charged, r.hash, r.key, r.position, f.layout.stride);
                nulls[n] = r.nulls;
                vals[n] = r.values;
                n += 1;
                f.stats.records += 1;
                f.stats.max_record_bytes = @max(f.stats.max_record_bytes, r.len);
                pending = try cursor.next();
                if (pending == null or cursor.current().?.block != blk or n == batch_cap) break;
            }
            for (f.layout.lanes) |lane| {
                f.stats.flushes += applyLaneBatch(
                    lane,
                    table.states.items,
                    f.layout.stride,
                    gids[0..n],
                    nulls[0..n],
                    vals[0..n],
                    blk,
                );
            }
        }
        const groups = table.entries.items.len;
        f.stats.flushes += flushPartials(f.layout, table.states.items, groups);
        f.stats.groups += groups;
        f.stats.segments += cursor.refs.len;
        f.stats.arena_bytes += table.arena.held();
        table.dropSlots(a);
        f.pieces[p] = table;
    }
};

/// Fold every partition in parallel via `Keyed.State.finish`. Every partition table and `KeyArena` draws from `ledger`;
/// on any error, every piece made so far is freed before returning.
pub fn foldPartitions(
    gpa: std.mem.Allocator,
    scratch: std.mem.Allocator,
    state: *Keyed.State,
    ledger: *core_memory.SharedBudget,
    layout: StateLayout,
    pieces: []PartitionTable,
    visit: if (builtin.is_test) ?keyed.Probe.Visit else void,
) !FoldStats {
    std.debug.assert(pieces.len == state.parts);
    var gate = if (comptime builtin.is_test) std.atomic.Value(bool).init(false) else {};
    const folders = try scratch.alloc(Folder, state.locals.len);
    defer scratch.free(folders);
    for (folders) |*f| f.* = .{
        .charged = .{ .child = gpa, .budget = ledger },
        .shape = state.shape,
        .shift = state.shift,
        .ordered = state.ordered,
        .layout = layout,
        .pieces = pieces,
        .visit = visit,
        .gate = if (comptime builtin.is_test) &gate else {},
    };
    try state.finish(folders, Folder.receive);
    var out: FoldStats = .{};
    for (folders) |f| {
        out.records += f.stats.records;
        out.segments += f.stats.segments;
        out.groups += f.stats.groups;
        out.flushes += f.stats.flushes;
        out.arena_bytes += f.stats.arena_bytes;
        out.max_record_bytes = @max(out.max_record_bytes, f.stats.max_record_bytes);
    }
    return out;
}

test "keyed fold: SumF and AvgF reproduce ordered block partials, cancellation, NULL blocks and non-finite bits" {
    // Cancellation triples: (1e16, -1e16, 1.0). Block 0 and block 1 cancel to 0 before block 2 adds 1.0 -> 1.0,
    // whereas folding in one sequential pass yields 0.0 when 1e16 absorbs 1.0 before -1e16 cancels.
    var sf: SumF = .{};
    try testing.expect(!sf.add(0, 1e16));
    try testing.expect(!sf.add(0, -1e16));
    // Block 1 holds no value (NULL-only block): skipped completely, no flush.
    try testing.expect(sf.add(2, 1.0));
    try testing.expect(sf.flush());
    try testing.expect(!sf.flush());
    try testing.expectEqual(@as(?f64, 1.0), sf.result());

    // Straddling block 0 -> block 1: Neumaier compensation preserves 1.0 across block flush -> 1.0.
    var s2: SumF = .{};
    try testing.expect(!s2.add(0, 1e16));
    try testing.expect(!s2.add(0, 1.0));
    try testing.expect(s2.add(1, -1e16));
    try testing.expect(s2.flush());
    try testing.expectEqual(@as(?f64, 1.0), s2.result());

    // All-NULL stays null; -0.0 preserves IEEE-754 negative zero; +0.0 + -0.0 == +0.0; quiet NaN survives.
    var empty: SumF = .{};
    try testing.expect(!empty.flush());
    try testing.expectEqual(@as(?f64, null), empty.result());

    var neg_zero: SumF = .{};
    try testing.expect(!neg_zero.add(0, -0.0));
    try testing.expect(neg_zero.flush());
    try testing.expectEqual(@as(u64, @bitCast(@as(f64, -0.0))), @as(u64, @bitCast(neg_zero.result().?)));

    var mixed_zero: SumF = .{};
    try testing.expect(!mixed_zero.add(0, -0.0));
    try testing.expect(mixed_zero.add(1, 0.0));
    try testing.expect(mixed_zero.flush());
    try testing.expectEqual(@as(u64, 0), @as(u64, @bitCast(mixed_zero.result().?)));

    var pos_inf: SumF = .{};
    const pinf_bits: u64 = @bitCast(std.math.inf(f64));
    const ninf_bits: u64 = @bitCast(-std.math.inf(f64));
    try testing.expect(!pos_inf.add(0, std.math.inf(f64)));
    try testing.expect(pos_inf.flush());
    try testing.expectEqual(pinf_bits, @as(u64, @bitCast(pos_inf.result().?)));

    var neg_inf: SumF = .{};
    try testing.expect(!neg_inf.add(0, -std.math.inf(f64)));
    try testing.expect(neg_inf.flush());
    try testing.expectEqual(ninf_bits, @as(u64, @bitCast(neg_inf.result().?)));

    var nan_sum: SumF = .{};
    const qnan_bits: u64 = 0x7ff8_0000_0000_0042;
    const qnan: f64 = @bitCast(qnan_bits);
    try testing.expect(!nan_sum.add(0, qnan));
    try testing.expect(nan_sum.add(1, 5.0));
    try testing.expect(nan_sum.flush());
    try testing.expectEqual(qnan_bits, @as(u64, @bitCast(nan_sum.result().?)));

    var avg_nan: AvgF = .{};
    try testing.expect(!avg_nan.add(0, 2.5));
    try testing.expect(avg_nan.add(1, qnan));
    try testing.expect(avg_nan.flush());
    const avg_nan_acc = try avg_nan.accumulator();
    try testing.expectEqual(qnan_bits, @as(u64, @bitCast(expr_agg.avgSum(avg_nan_acc.avg).?)));

    var inf_cancel: SumF = .{};
    try testing.expect(!inf_cancel.add(0, std.math.inf(f64)));
    try testing.expect(inf_cancel.add(1, -std.math.inf(f64)));
    try testing.expect(inf_cancel.flush());
    try testing.expect(std.math.isNan(inf_cancel.result().?));

    var af: AvgF = .{};
    try testing.expect(!af.add(0, 1e16));
    try testing.expect(!af.add(0, -1e16));
    try testing.expect(af.add(2, 3.0));
    try testing.expect(af.flush());
    const acc = try af.accumulator();
    try testing.expectEqual(@as(u64, 3), acc.avg.count);
    try testing.expectEqual(@as(?f64, 3.0), expr_agg.avgSum(acc.avg));
    try testing.expectEqual(@as(?f64, 1.0), expr_agg.avgMean(acc.avg));
}

test "keyed fold: all typed lanes match exact scalar/accumulator semantics including extremes" {
    const a = testing.allocator;
    const ast = @import("expr/ast.zig");
    const Call = expr_agg.AggCall;
    const col_i: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const col_u64: ast.Expr = .{ .col_ref = .{
        .col_idx = 1,
        .physical_type = .INT64,
        .expr_type = .i64,
        .unsigned_64 = true,
    } };
    const col_f: ast.Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const dec_spec: ast.Dec = .{ .precision = 18, .scale = 2 };
    const col_d: ast.Expr = .{ .col_ref = .{
        .col_idx = 3,
        .physical_type = .FIXED_LEN_BYTE_ARRAY,
        .expr_type = .dec,
        .dec = dec_spec,
    } };
    const calls = [_]Call{
        .{ .func = .count, .arg = null, .where = null, .alias = "c_star", .result = .i64 },
        .{ .func = .count, .arg = col_i, .where = null, .alias = "c_val", .result = .i64 },
        .{ .func = .sum, .arg = col_i, .where = null, .alias = "sum_i", .result = .i64, .offset = 5 },
        .{ .func = .min, .arg = col_i, .where = null, .alias = "min_i", .result = .i64 },
        .{ .func = .max, .arg = col_u64, .where = null, .alias = "max_u64", .result = .i64 },
        .{ .func = .avg, .arg = col_i, .where = null, .alias = "avg_i", .result = .avg_f64 },
        .{ .func = .sum, .arg = col_f, .where = null, .alias = "sum_f", .result = .f64 },
        .{ .func = .avg, .arg = col_f, .where = null, .alias = "avg_f", .result = .avg_f64 },
        .{ .func = .min, .arg = col_f, .where = null, .alias = "min_f", .result = .f64 },
        .{ .func = .max, .arg = col_f, .where = null, .alias = "max_f", .result = .f64 },
        .{ .func = .sum, .arg = col_d, .where = null, .alias = "sum_d", .result = .dec },
        .{ .func = .avg, .arg = col_d, .where = null, .alias = "avg_d", .result = .avg_dec },
        .{ .func = .min, .arg = col_d, .where = null, .alias = "min_d", .result = .dec },
        .{ .func = .max, .arg = col_d, .where = null, .alias = "max_d", .result = .dec },
    };
    const slot_map = [_]u8{ 0xff, 0, 0, 0, 1, 0, 2, 2, 2, 2, 3, 3, 3, 3 };
    const shape: keyed.Shape = .{ .key_stride = 9, .slots = &.{ .i64, .i64, .f64, .i128 } };
    const layout = try StateLayout.init(a, shape, &calls, &slot_map);
    defer a.free(layout.lanes);

    var ledger: core_memory.SharedBudget = .{ .limit = 16 << 20 };
    const state = (try Keyed.State.initBytes(a, &ledger, shape, 8, 1, 2, true)).?;
    defer state.deinit();

    // Group 0: present values across blocks 0 and 1, including -0.0, +0.0, NaN, u64 max, and large DECIMAL.
    const key0 = [_]u8{ 1, 1, 0, 0, 0, 0, 0, 0, 0 };
    const key1 = [_]u8{ 1, 2, 0, 0, 0, 0, 0, 0, 0 };
    const h0 = std.hash.Wyhash.hash(0, &key0);
    const h1 = std.hash.Wyhash.hash(0, &key1);
    const l = &state.locals[0];
    l.setBlock(0);
    const big_dec: i128 = 900_000_000_000_000_000;
    const neg_zero_bits: u64 = @bitCast(@as(f64, -0.0));
    const qnan_bits: u64 = 0x7ff8_0000_0000_0042;
    try l.appendRow(h0, (1 << 32) | 5, 0, &key0, &.{
        @as(u64, @bitCast(@as(i64, 10))),
        std.math.maxInt(u64),
        neg_zero_bits,
        @bitCast(big_dec),
    });
    l.setBlock(1);
    try l.appendRow(h0, (1 << 33) | 1, 0, &key0, &.{
        @as(u64, @bitCast(@as(i64, -3))),
        42,
        qnan_bits,
        @bitCast(-big_dec + 25),
    });
    // Group 1: all slots NULL.
    try l.appendRow(h1, 99, 0b1111, &key1, &.{ 0, 0, 0, 0 });

    var charged: core_memory.Charged = .{ .child = a, .budget = &ledger };
    const ca = charged.allocator();
    const pieces = try a.alloc(PartitionTable, 2);
    @memset(pieces, .{});
    defer {
        for (pieces) |*p| p.deinit(ca);
        a.free(pieces);
    }
    const stats = try foldPartitions(a, a, state, &ledger, layout, pieces, null);
    try testing.expectEqual(@as(u64, 3), stats.records);
    try testing.expectEqual(@as(u64, 2), stats.groups);
    try testing.expectEqual(@as(usize, 0), stats.arena_bytes);

    var found: [2]?PartitionTable = .{ null, null };
    for (pieces) |p| for (p.entries.items, 0..) |e, idx| {
        const gid: usize = if (e.key(&p.arena)[1] == 1) 0 else 1;
        found[gid] = p;
        const row = p.states.items[idx * layout.stride ..][0..layout.stride];
        if (gid == 0) {
            try testing.expectEqual(@as(u64, (1 << 32) | 5), e.first);
            try testing.expectEqual(@as(u64, 2), (try layout.toAccumulator(row, 0)).count);
            try testing.expectEqual(@as(u64, 2), (try layout.toAccumulator(row, 1)).count);
            try testing.expectEqual(@as(?i128, 17), (try layout.toAccumulator(row, 2)).sum_i);
            try testing.expectEqual(@as(?i128, -3), (try layout.toAccumulator(row, 3)).min_i);
            try testing.expectEqual(@as(?i128, std.math.maxInt(u64)), (try layout.toAccumulator(row, 4)).max_i);
            try testing.expectEqual(@as(?f64, 3.5), expr_agg.avgMean((try layout.toAccumulator(row, 5)).avg));
            const got_sum_f = (try layout.toAccumulator(row, 6)).sum_f.?.result();
            try testing.expectEqual(qnan_bits, @as(u64, @bitCast(got_sum_f)));
            const got_avg_f = expr_agg.avgMean((try layout.toAccumulator(row, 7)).avg).?;
            try testing.expectEqual(qnan_bits, @as(u64, @bitCast(got_avg_f)));
            // Total order: -0.0 sorts below NaN in min_f; NaN sorts above -0.0 in max_f.
            try testing.expectEqual(neg_zero_bits, @as(u64, @bitCast((try layout.toAccumulator(row, 8)).min_f.?)));
            try testing.expectEqual(qnan_bits, @as(u64, @bitCast((try layout.toAccumulator(row, 9)).max_f.?)));
            try testing.expectEqual(@as(?i128, 25), try (try layout.toAccumulator(row, 10)).sum_d.result());
            const avg_d = try expr_agg.avgDecMean(
                calls[11],
                (try layout.toAccumulator(row, 11)).avg_d,
            );
            try testing.expectEqual(@as(?i128, 125_000), avg_d);
            try testing.expectEqual(@as(?i128, -big_dec + 25), (try layout.toAccumulator(row, 12)).min_d);
            try testing.expectEqual(@as(?i128, big_dec), (try layout.toAccumulator(row, 13)).max_d);
        } else {
            try testing.expectEqual(@as(u64, 1), (try layout.toAccumulator(row, 0)).count);
            try testing.expectEqual(@as(u64, 0), (try layout.toAccumulator(row, 1)).count);
            try testing.expectEqual(@as(?i128, null), (try layout.toAccumulator(row, 2)).sum_i);
            try testing.expectEqual(@as(?i128, null), (try layout.toAccumulator(row, 3)).min_i);
            try testing.expectEqual(@as(?expr_agg.F64Sum, null), (try layout.toAccumulator(row, 6)).sum_f);
            try testing.expectEqual(@as(?f64, null), expr_agg.avgMean((try layout.toAccumulator(row, 7)).avg));
            try testing.expectEqual(@as(?f64, null), (try layout.toAccumulator(row, 8)).min_f);
            try testing.expectEqual(@as(?i128, null), try (try layout.toAccumulator(row, 10)).sum_d.result());
        }
    };
    try testing.expect(found[0] != null and found[1] != null);
}

fn multiWorkerFoldTrial(a: std.mem.Allocator, workers: usize, parts: usize) !void {
    const ast = @import("expr/ast.zig");
    const col_f: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .sum, .arg = col_f, .where = null, .alias = "s", .result = .f64 },
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 },
    };
    const shape: keyed.Shape = .{ .slots = &.{.f64} };
    const layout = try StateLayout.init(a, shape, &calls, &.{ 0, 0xff });
    defer a.free(layout.lanes);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const blocks = 64;
    const keys = 19;
    const state = (try Keyed.State.initBytes(a, &ledger, shape, blocks * keys, workers, parts, true)).?;
    {
        defer state.deinit();
        var threads: [16]std.Thread = undefined;
        for (0..workers) |w| threads[w] = try std.Thread.spawn(.{}, struct {
            fn run(s: *Keyed.State, wi: usize, nw: usize) void {
                var b = wi;
                while (b < blocks) : (b += nw) {
                    s.locals[wi].setBlock(@intCast(b));
                    for (0..keys) |k| {
                        var buf: [96]u8 = undefined;
                        // Mix inline (<= 16 bytes) and KeyArena (> 16 bytes) keys.
                        const len: usize = if (k % 2 == 0) 10 else 28 + k * 2;
                        @memset(buf[0..len], @as(u8, @truncate('A' + k)));
                        const key = buf[0..len];
                        const val: f64 = if (b == 0)
                            1e16
                        else if (b == 1 and k == 0)
                            1.0
                        else if (b == 1)
                            -1e16
                        else if (b == 2 and k == 0)
                            -1e16
                        else if (b == 2)
                            1.0
                        else
                            0.0;
                        const pos: u64 = (@as(u64, b) << 32) | k;
                        const hash = std.hash.Wyhash.hash(0, key);
                        s.locals[wi].appendRow(
                            hash,
                            pos,
                            0,
                            key,
                            &.{@as(u64, @bitCast(val))},
                        ) catch @panic("append");
                    }
                }
            }
        }.run, .{ state, w, workers });
        for (threads[0..workers]) |t| t.join();

        var charged: core_memory.Charged = .{ .child = a, .budget = &ledger };
        const ca = charged.allocator();
        const pieces = try a.alloc(PartitionTable, parts);
        @memset(pieces, .{});
        defer {
            for (pieces) |*p| p.deinit(ca);
            a.free(pieces);
        }
        const stats = try foldPartitions(a, a, state, &ledger, layout, pieces, null);
        try testing.expectEqual(@as(u64, blocks * keys), stats.records);
        try testing.expectEqual(@as(u64, keys), stats.groups);
        try testing.expect(stats.arena_bytes > 0);
        try testing.expect(stats.flushes > 0);

        var seen: [keys]bool = @splat(false);
        for (pieces) |p| for (p.entries.items, 0..) |e, idx| {
            const k_byte = e.key(&p.arena)[0];
            const k: usize = k_byte - 'A';
            try testing.expect(!seen[k]);
            seen[k] = true;
            try testing.expectEqual(@as(u64, k), e.first);
            const row = p.states.items[idx * layout.stride ..][0..layout.stride];
            const acc = try layout.toAccumulator(row, 0);
            // Neumaier compensation recovers 1.0 across block flushes for every key, including key 0 (1e16, 1.0, -1e16).
            const want: f64 = 1.0;
            try testing.expectEqual(@as(u64, @bitCast(want)), @as(u64, @bitCast(acc.sum_f.?.result())));
        };
        for (seen) |ok| try testing.expect(ok);
    }
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}

test "keyed fold: multi-worker ordered DOUBLE fold with per-partition KeyArena and failed thread spawn" {
    try multiWorkerFoldTrial(testing.allocator, 1, 8);
    try multiWorkerFoldTrial(testing.allocator, 4, 8);
    defer spawn.resetFailure();
    for (0..4) |n| {
        spawn.injectFailureAfter(n);
        try multiWorkerFoldTrial(testing.allocator, 4, 8);
    }
}

test "keyed fold: budget refusal returns every byte and allocation failures leak nothing" {
    const a = testing.allocator;
    const ast = @import("expr/ast.zig");
    const col_i: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .sum, .arg = col_i, .where = null, .alias = "s", .result = .i64 },
    };
    const shape: keyed.Shape = .{ .slots = &.{.i64} };
    const layout = try StateLayout.init(a, shape, &calls, &.{0});
    defer a.free(layout.lanes);

    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const state = (try Keyed.State.initBytes(a, &ledger, shape, 200, 1, 4, false)).?;
    defer state.deinit();
    for (0..200) |i| {
        var key_buf: [64]u8 = undefined;
        @memset(&key_buf, @as(u8, @truncate(i)));
        std.mem.writeInt(u64, key_buf[0..8], i, .little);
        try state.locals[0].appendRow(std.hash.Wyhash.hash(0, &key_buf), i, 0, &key_buf, &.{@as(u64, i)});
    }
    const base_used = ledger.used.load(.monotonic);
    var refused: usize = 0;
    var cap = base_used + 64;
    while (cap < base_used + (4 << 20)) : (cap += 512) {
        ledger.limit = cap;
        var charged: core_memory.Charged = .{ .child = a, .budget = &ledger };
        const ca = charged.allocator();
        const pieces = try a.alloc(PartitionTable, 4);
        @memset(pieces, .{});
        defer {
            for (pieces) |*p| p.deinit(ca);
            a.free(pieces);
        }
        if (foldPartitions(a, a, state, &ledger, layout, pieces, null)) |stats| {
            try testing.expectEqual(@as(u64, 200), stats.groups);
            break;
        } else |e| {
            try testing.expectEqual(error.ExceededMemoryBudget, e);
            refused += 1;
        }
    }
    try testing.expect(refused > 5);
    try testing.expectEqual(base_used, ledger.used.load(.monotonic));

    try testing.checkAllAllocationFailures(a, struct {
        fn run(alloc: std.mem.Allocator) !void {
            var b: core_memory.SharedBudget = .{ .limit = 64 << 20 };
            const agg_col: ast.Expr = .{
                .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 },
            };
            const l = try StateLayout.init(alloc, .{ .slots = &.{.i64} }, &.{
                .{ .func = .sum, .arg = agg_col, .where = null, .alias = "s", .result = .i64 },
            }, &.{0});
            defer alloc.free(l.lanes);
            const st = (try Keyed.State.initBytes(alloc, &b, .{ .slots = &.{.i64} }, 20, 1, 4, true)) orelse return;
            defer st.deinit();
            for (0..20) |i| {
                var kb: [32]u8 = @splat(@truncate(i));
                std.mem.writeInt(u64, kb[0..8], i, .little);
                const loc = &st.locals[0];
                loc.setBlock(@intCast(i / 10));
                try loc.appendRow(std.hash.Wyhash.hash(0, &kb), i, 0, &kb, &.{@as(u64, i)});
            }
            var ch: core_memory.Charged = .{ .child = alloc, .budget = &b };
            const ca = ch.allocator();
            const pcs = try alloc.alloc(PartitionTable, 4);
            @memset(pcs, .{});
            defer {
                for (pcs) |*p| p.deinit(ca);
                alloc.free(pcs);
            }
            _ = try foldPartitions(alloc, alloc, st, &b, l, pcs, null);
        }
    }.run, .{});
}
