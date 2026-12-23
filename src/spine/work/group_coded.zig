//! Dictionary-coded GROUP BY tile pass (`GroupPlan.Loop.coded`), called from `group.zig`.
//!
//! Counts rows by dictionary code in an L1 array per tile and resolves each used code to
//! its group key once per tile using the first kept row that hit that code (preserving exact
//! first-appearance `Position` and merging duplicate dictionary codes through `groups.Part`).
//! Accumulates `COUNT(*)`, `COUNT(col)`, and plain `SUM(int)` into tight plain arrays per code
//! slot and hands finished partials to `groups.Totals.mergePartial` so NULL, overflow, and
//! exact-double rules live once in `groups.zig`. Returns `false` when the tile's keys are not
//! dictionary-encoded or a 2-key dictionary product exceeds `max_pair_slots`, letting
//! `group.zig` fall through to its ordinary blocked loop.
//!
//! Contains zero exhaustive switches over `contract.Type` or `contract.Plain`: eligibility
//! is decided once in `choose.zig`.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const Part = @import("groups.zig").Part;

const max_pair_slots: usize = 16_384;

/// Try to fold `input` into `part` by dictionary code. Returns `true` if handled, `false` if
/// `group.zig` should fold `input` with its ordinary loop.
pub fn add(
    part: *Part,
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    plan: c.GroupPlan,
    input: c.Tile,
    keys: []const c.Column,
    args: []const ?c.Column,
) !bool {
    if (keys.len == 1 and keys[0].data == .dictionary) {
        try foldOne(part, alloc, scratch, plan, input, keys, args);
        return true;
    }
    if (keys.len == 2 and keys[0].data == .dictionary and keys[1].data == .dictionary) {
        const n0 = plainLen(keys[0].data.dictionary.values) + 1;
        const n1 = plainLen(keys[1].data.dictionary.values) + 1;
        const prod = std.math.mul(usize, n0, n1) catch max_pair_slots + 1;
        if (prod <= max_pair_slots) {
            try foldTwo(part, alloc, scratch, plan, input, keys, args, n0 - 1, n1 - 1);
            return true;
        }
    }
    return false;
}

fn foldOne(
    part: *Part,
    alloc: std.mem.Allocator,
    a: std.mem.Allocator,
    plan: c.GroupPlan,
    input: c.Tile,
    keys: []const c.Column,
    args: []const ?c.Column,
) !void {
    const key = keys[0];
    const d = key.data.dictionary;
    const dlen = plainLen(d.values);
    const n_slots = dlen + 1;

    const counts = try a.alloc(u64, n_slots);
    const first_row = try a.alloc(u32, n_slots);
    @memset(counts, 0);

    const dense = input.keep.len == 0 and key.valid.len == 0;
    var kept_lanes: []u32 = &.{};
    var kept_slots: []u32 = &.{};
    var kept_n: usize = 0;

    if (dense) {
        for (d.codes[0..input.len], 0..) |code, r| {
            if (counts[code] == 0) first_row[code] = @intCast(r);
            counts[code] += 1;
        }
    } else if (!hasArgCalls(plan.calls)) {
        for (0..input.len) |r| if (rows.valid(input.keep, r)) {
            const slot: usize = if (rows.valid(key.valid, r)) d.codes[r] else dlen;
            if (counts[slot] == 0) first_row[slot] = @intCast(r);
            counts[slot] += 1;
        };
    } else {
        kept_lanes = try a.alloc(u32, input.len);
        kept_slots = try a.alloc(u32, input.len);
        for (0..input.len) |r| if (rows.valid(input.keep, r)) {
            const slot: usize = if (rows.valid(key.valid, r)) d.codes[r] else dlen;
            if (counts[slot] == 0) first_row[slot] = @intCast(r);
            counts[slot] += 1;
            kept_lanes[kept_n] = @intCast(r);
            kept_slots[kept_n] = @intCast(slot);
            kept_n += 1;
        };
    }

    const slot_group = try resolveSlots(part, a, input, keys, counts, first_row) orelse return;
    const dense_codes: ?[]const u32 = if (dense) d.codes[0..input.len] else null;
    try applyCalls(part, alloc, a, plan, counts, slot_group, args, dense_codes, kept_lanes[0..kept_n], kept_slots[0..kept_n]);
}

fn foldTwo(
    part: *Part,
    alloc: std.mem.Allocator,
    a: std.mem.Allocator,
    plan: c.GroupPlan,
    input: c.Tile,
    keys: []const c.Column,
    args: []const ?c.Column,
    d0len: usize,
    d1len: usize,
) !void {
    const k0 = keys[0];
    const k1 = keys[1];
    const d0 = k0.data.dictionary;
    const d1 = k1.data.dictionary;
    const stride = d1len + 1;
    const n_slots = (d0len + 1) * stride;

    const counts = try a.alloc(u64, n_slots);
    const first_row = try a.alloc(u32, n_slots);
    @memset(counts, 0);

    const has_arg = hasArgCalls(plan.calls);
    const dense = input.keep.len == 0 and k0.valid.len == 0 and k1.valid.len == 0;
    var kept_lanes: []u32 = &.{};
    var kept_slots: []u32 = &.{};
    var kept_n: usize = 0;

    if (!has_arg) {
        if (dense) {
            for (d0.codes[0..input.len], d1.codes[0..input.len], 0..) |c0, c1, r| {
                const slot = @as(usize, c0) * stride + c1;
                if (counts[slot] == 0) first_row[slot] = @intCast(r);
                counts[slot] += 1;
            }
        } else {
            for (0..input.len) |r| if (rows.valid(input.keep, r)) {
                const s0: usize = if (rows.valid(k0.valid, r)) d0.codes[r] else d0len;
                const s1: usize = if (rows.valid(k1.valid, r)) d1.codes[r] else d1len;
                const slot = s0 * stride + s1;
                if (counts[slot] == 0) first_row[slot] = @intCast(r);
                counts[slot] += 1;
            };
        }
    } else {
        kept_slots = try a.alloc(u32, input.len);
        if (dense) {
            for (d0.codes[0..input.len], d1.codes[0..input.len], 0..) |c0, c1, r| {
                const slot = @as(usize, c0) * stride + c1;
                if (counts[slot] == 0) first_row[slot] = @intCast(r);
                counts[slot] += 1;
                kept_slots[r] = @intCast(slot);
            }
        } else {
            kept_lanes = try a.alloc(u32, input.len);
            for (0..input.len) |r| if (rows.valid(input.keep, r)) {
                const s0: usize = if (rows.valid(k0.valid, r)) d0.codes[r] else d0len;
                const s1: usize = if (rows.valid(k1.valid, r)) d1.codes[r] else d1len;
                const slot = s0 * stride + s1;
                if (counts[slot] == 0) first_row[slot] = @intCast(r);
                counts[slot] += 1;
                kept_lanes[kept_n] = @intCast(r);
                kept_slots[kept_n] = @intCast(slot);
                kept_n += 1;
            };
        }
    }

    const slot_group = try resolveSlots(part, a, input, keys, counts, first_row) orelse return;
    const dense_codes: ?[]const u32 = if (dense and has_arg) kept_slots[0..input.len] else null;
    try applyCalls(part, alloc, a, plan, counts, slot_group, args, dense_codes, kept_lanes[0..kept_n], kept_slots[0..kept_n]);
}

/// Resolve every used code slot to its group ID once per tile via `first_row`, which
/// supplies both the exact key tuple (type-agnostically) and its first-appearance Position.
fn resolveSlots(
    part: *Part,
    a: std.mem.Allocator,
    input: c.Tile,
    keys: []const c.Column,
    counts: []const u64,
    first_row: []const u32,
) !?[]u32 {
    const used_slots = try a.alloc(u32, counts.len);
    const used_rows = try a.alloc(u32, counts.len);
    var n_used: usize = 0;
    for (counts, first_row, 0..) |cnt, r, sl| {
        if (cnt == 0) continue;
        used_slots[n_used] = @intCast(sl);
        used_rows[n_used] = r;
        n_used += 1;
    }
    if (n_used == 0) return null;

    const slot_group = try a.alloc(u32, counts.len);

    const used_hashes = try a.alloc(u64, n_used);
    const src: rows.Source = .{ .columns = keys };
    rows.hash(src, .{ .lanes = used_rows[0..n_used] }, .equal, used_hashes, null);
    const match = rows.Source.Matcher.init(.{ .set = &part.keys }, src, .equal);

    for (used_slots[0..n_used], used_rows[0..n_used], used_hashes) |sl, row_u32, h| {
        const pos = try input.position(row_u32);
        const g = try part.findMatched(&match, row_u32, h, pos);
        // Because slots are visited in code order rather than row order, an earlier position
        // for the same key (e.g. duplicate dictionary entries) may arrive later.
        const first = &part.keys.positions.items[g];
        if (pos.before(first.*)) first.* = pos;
        slot_group[sl] = g;
    }
    return slot_group;
}

fn applyCalls(
    part: *Part,
    alloc: std.mem.Allocator,
    a: std.mem.Allocator,
    plan: c.GroupPlan,
    counts: []const u64,
    slot_group: []const u32,
    args: []const ?c.Column,
    dense_slots: ?[]const u32,
    kept_lanes: []const u32,
    kept_slots: []const u32,
) !void {
    const n_slots = counts.len;
    var row_groups: ?[]u32 = null;
    var dense_lanes: ?[]u32 = null;

    for (plan.calls, args, part.totals) |call, maybe_arg, *totals| {
        const arg = maybe_arg orelse {
            for (counts, slot_group) |cnt, g| if (cnt > 0) {
                try totals.mergePartial(alloc, g, .{ .count = cnt });
            };
            continue;
        };

        // COUNT(arg): accumulate per-slot non-null counts and merge partials once per slot.
        if (call.kind == .count) {
            if (arg.valid.len == 0) {
                for (counts, slot_group) |cnt, g| if (cnt > 0) {
                    try totals.mergePartial(alloc, g, .{ .count = cnt });
                };
            } else {
                const seen = try a.alloc(u64, n_slots);
                @memset(seen, 0);
                if (dense_slots) |slots| {
                    for (slots, 0..) |sl, r| if (rows.valid(arg.valid, r)) {
                        seen[sl] += 1;
                    };
                } else {
                    for (kept_slots, kept_lanes) |sl, r| if (rows.valid(arg.valid, r)) {
                        seen[sl] += 1;
                    };
                }
                for (seen, slot_group) |n, g| if (n > 0) {
                    try totals.mergePartial(alloc, g, .{ .count = n });
                };
            }
            continue;
        }

        // SUM(plain int): accumulate into plain per-slot i128 array and merge partials once per slot.
        if (call.kind == .sum and totals.is == .int and arg.data == .int) {
            const vals = arg.data.int;
            const sums = try a.alloc(i128, n_slots);
            @memset(sums, 0);
            if (arg.valid.len == 0) {
                if (dense_slots) |slots| {
                    for (slots, vals[0..slots.len]) |sl, v| sums[sl] += v;
                } else {
                    for (kept_slots, kept_lanes) |sl, r| sums[sl] += vals[r];
                }
                for (counts, sums, slot_group) |cnt, sum, g| if (cnt > 0) {
                    try totals.mergePartial(alloc, g, .{ .int = .{ .seen = cnt, .sum = sum } });
                };
            } else {
                const seen = try a.alloc(u64, n_slots);
                @memset(seen, 0);
                if (dense_slots) |slots| {
                    for (slots, vals[0..slots.len], 0..) |sl, v, r| if (rows.valid(arg.valid, r)) {
                        seen[sl] += 1;
                        sums[sl] += v;
                    };
                } else {
                    for (kept_slots, kept_lanes) |sl, r| if (rows.valid(arg.valid, r)) {
                        seen[sl] += 1;
                        sums[sl] += vals[r];
                    };
                }
                for (seen, sums, slot_group) |cnt, sum, g| if (cnt > 0) {
                    try totals.mergePartial(alloc, g, .{ .int = .{ .seen = cnt, .sum = sum } });
                };
            }
            continue;
        }

        // Other aggregate value encodings (e.g. exact double sums, dict-encoded args) go straight
        // through `Totals.add` so exact-sum and type rules stay in `groups.zig`.
        const slots = dense_slots orelse kept_slots;
        const gids = row_groups orelse blk: {
            const buf = try a.alloc(u32, slots.len);
            for (slots, buf) |sl, *dst| dst.* = slot_group[sl];
            row_groups = buf;
            break :blk buf;
        };
        const lanes: []const u32 = if (dense_slots != null)
            (dense_lanes orelse blk: {
                const buf = try a.alloc(u32, slots.len);
                for (buf, 0..) |*dst, r| dst.* = @intCast(r);
                dense_lanes = buf;
                break :blk buf;
            })
        else
            kept_lanes;
        try totals.add(alloc, gids, lanes, arg);
    }
}

fn hasArgCalls(calls: []const c.Call) bool {
    for (calls) |call| if (call.arg != null) return true;
    return false;
}

fn plainLen(p: c.Plain) usize {
    return switch (p) {
        inline else => |s| s.len,
    };
}
