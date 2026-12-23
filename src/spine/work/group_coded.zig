//! GROUP BY over keys that come as codes. The ordinary loop looks up the key of every row. This one looks up a key once
//! in a tile, at the first row that has it, and from then on goes by its code.
//!
//! Each combination of the keys' codes is a slot, and NULL is one more code of a key. What can be kept in plain numbers
//! is counted and added up by slot, and handed over at the end of the tile. The rest goes straight to the groups.

const std = @import("std");
const c = @import("../contract.zig");
const Part = @import("groups.zig").Part;
const Totals = @import("groups.zig").Totals;
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

/// How many slots a worker may have, so that all workers' slots take no more than an eighth of the memory. A
/// dictionary can be far larger than what a query keeps of it, and the ordinary loop does with less.
pub fn mostSlots(calls: usize, workers: usize, memory: usize) usize {
    const each = @sizeOf(u64) + @sizeOf(u32) + calls * (@sizeOf(u64) + @sizeOf(i128));
    return memory / 8 / workers / each;
}

/// One tile's slots.
pub const Slots = struct {
    keys: []const c.Column,
    /// By slot: how many rows, and if there are any, their group.
    counts: []u64,
    groups: []u32,
    /// By call.
    totals: []Total,

    const Total = union(enum) {
        /// Every row of the slot counts.
        rows,
        /// How many rows have a value.
        seen: []u64,
        sum: struct { of: []const i64, sums: []i128, seen: ?[]u64 },
        /// `Totals` adds it up by group.
        by_group,
    };

    /// Null if a key doesn't come as codes or if there would be too many slots: more than `most`, or so many that
    /// clearing them is more work than the tile.
    pub fn init(
        a: Allocator,
        keys: []const c.Column,
        args: []const ?c.Column,
        into: []const Totals,
        len: usize,
        most: usize,
    ) !?Slots {
        var n: usize = 1;
        for (keys) |key| switch (key.data) {
            .dictionary => |d| n = std.math.mul(usize, n, codesOf(d)) catch return null,
            else => return null,
        };
        if (n > most or n > @max(len, 1024)) return null;

        const slots: Slots = .{
            .keys = keys,
            .counts = try a.alloc(u64, n),
            .groups = try a.alloc(u32, n),
            .totals = try a.alloc(Total, args.len),
        };
        @memset(slots.counts, 0);
        for (slots.totals, args, into) |*total, maybe, totals| total.* = of: {
            const arg = maybe orelse break :of .rows;
            if (totals.is == .double or totals.is == .int and arg.data != .int) break :of .by_group;
            const seen = if (arg.valid.len == 0) null else try a.alloc(u64, n);
            if (seen) |list| @memset(list, 0);
            if (totals.is == .count) break :of if (seen) |list| .{ .seen = list } else .rows;
            const sums = try a.alloc(i128, n);
            @memset(sums, 0);
            break :of .{ .sum = .{ .of = arg.data.int, .sums = sums, .seen = seen } };
        };
        return slots;
    }

    /// Add one block's rows. They are looked up in their order, so a group's first row is found first.
    pub fn add(
        s: *Slots,
        part: *Part,
        a: Allocator,
        input: c.Tile,
        args: []const ?c.Column,
        lanes: []const u32,
    ) !void {
        var buffer: [rows.block]u32 = undefined;
        const slots = s.slotsOf(input, lanes, &buffer);
        var new_slots: [rows.block]u32 = undefined;
        var new_lanes: [rows.block]u32 = undefined;
        var n: usize = 0;
        for (slots, 0..) |slot, i| {
            if (s.counts[slot] == 0) {
                new_slots[n] = slot;
                new_lanes[n] = lanes[i];
                n += 1;
            }
            s.counts[slot] += 1;
        }
        if (n > 0) try s.lookUp(part, input, new_slots[0..n], new_lanes[0..n]);

        for (s.totals, part.totals, args) |total, *totals, arg| switch (total) {
            .rows => {},
            .seen => |seen| for (slots, lanes) |slot, lane| {
                seen[slot] += @intFromBool(rows.valid(arg.?.valid, lane));
            },
            .sum => |sum| if (sum.seen) |seen| {
                for (slots, lanes) |slot, lane| if (rows.valid(arg.?.valid, lane)) {
                    seen[slot] += 1;
                    sum.sums[slot] += sum.of[lane];
                };
            } else if (input.keep.len == 0) {
                for (slots, sum.of[lanes[0]..][0..lanes.len]) |slot, value| sum.sums[slot] += value;
            } else for (slots, lanes) |slot, lane| {
                sum.sums[slot] += sum.of[lane];
            },
            .by_group => {
                var groups: [rows.block]u32 = undefined;
                for (slots, groups[0..slots.len]) |slot, *group| group.* = s.groups[slot];
                try totals.add(a, groups[0..slots.len], lanes, arg);
            },
        };
    }

    /// Hand over what was kept by slot.
    pub fn finish(s: *const Slots, part: *Part, a: Allocator) !void {
        for (s.totals, part.totals) |total, *totals| {
            const seen = switch (total) {
                .rows => s.counts,
                .seen => |seen| seen,
                .sum => |sum| sum.seen orelse s.counts,
                .by_group => continue,
            };
            for (seen, 0..) |n, slot| if (n > 0) try totals.mergePartial(a, s.groups[slot], if (total == .sum)
                .{ .int = .{ .seen = n, .sum = total.sum.sums[slot] } }
            else
                .{ .count = n });
        }
    }

    /// The slot of each lane. A single key without NULLs in a tile that is kept whole has them already: its codes.
    fn slotsOf(s: *const Slots, input: c.Tile, lanes: []const u32, buffer: *[rows.block]u32) []const u32 {
        if (s.keys.len == 1 and s.keys[0].valid.len == 0 and input.keep.len == 0)
            return s.keys[0].data.dictionary.codes[lanes[0]..][0..lanes.len];
        const slots = buffer[0..lanes.len];
        @memset(slots, 0);
        for (s.keys) |key| {
            const d = key.data.dictionary;
            const codes: u32 = @intCast(codesOf(d));
            if (key.valid.len == 0) {
                for (slots, lanes) |*slot, lane| slot.* = slot.* * codes + d.codes[lane];
            } else for (slots, lanes) |*slot, lane| {
                slot.* = slot.* * codes + if (rows.valid(key.valid, lane)) d.codes[lane] else codes - 1;
            }
        }
        return slots;
    }

    /// Find the groups of slots by the first row that each has.
    fn lookUp(s: *Slots, part: *Part, input: c.Tile, slots: []const u32, lanes: []const u32) !void {
        const source: rows.Source = .{ .columns = s.keys };
        const match = rows.Source.Matcher.init(.{ .set = &part.keys }, source, .equal);
        var hashes: [rows.block]u64 = undefined;
        rows.hash(source, .{ .lanes = lanes }, .equal, hashes[0..lanes.len], null);
        for (slots, lanes, hashes[0..lanes.len]) |slot, lane, hash| {
            s.groups[slot] = try part.findMatched(&match, lane, hash, try input.position(lane));
        }
    }
};

/// How many codes a key can have, with the one for NULL.
fn codesOf(d: c.Dictionary) usize {
    return 1 + switch (d.values) {
        inline else => |values| values.len,
    };
}
