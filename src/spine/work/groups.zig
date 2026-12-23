//! Groups in memory: a hash table from key to number, and by that number the keys and what the calls have come to.
//! Every loop of GROUP BY fills these.
//!
//! A result can be in several parts, but it is numbered as a whole: the group whose first row comes first is number 0.
//! So neither the answer's order nor what an ORDER BY does with ties depends on how many workers there were.

const std = @import("std");
const c = @import("../contract.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const exact = @import("exact.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Parts = struct {
    /// No two of them have a key in common.
    list: []Part = &.{},
    /// The keys, then the calls.
    schema: c.Schema,
    /// By number in the result.
    order: []Place = &.{},

    /// Number the groups and lend them, once every part has sorted its own. The parts must stay where they are.
    pub fn table(parts: *Parts, a: Allocator) !c.GroupTable {
        var len: usize = 0;
        for (parts.list) |part| len += part.sorted.len;
        parts.order = try a.alloc(Place, len);
        const taken = try a.alloc(usize, parts.list.len);
        defer a.free(taken);
        @memset(taken, 0);
        for (parts.order) |*place| {
            var next: ?usize = null;
            for (parts.list, taken, 0..) |part, n, i| {
                if (n == part.sorted.len) continue;
                if (next) |other| if (!part.start(n).before(parts.list[other].start(taken[other]))) continue;
                next = i;
            }
            place.* = .{ .part = @intCast(next.?), .group = parts.list[next.?].sorted[taken[next.?]] };
            taken[next.?] += 1;
        }
        return .{ .ctx = parts, .len = len, .gather = gather };
    }

    pub fn deinit(parts: *Parts, a: Allocator) void {
        for (parts.list) |*part| part.deinit();
        a.free(parts.list);
        a.free(parts.order);
    }
};

const Place = struct { part: u32, group: u32 };

/// Some of the groups, as rows: the keys, then the calls.
fn gather(ctx: *const anyopaque, indices: []const usize, lease: c.Lease) anyerror!c.Tile {
    const parts: *const Parts = @ptrCast(@alignCast(ctx));
    const a = lease.allocator;
    const columns = try a.alloc(c.Column, parts.schema.len);
    for (columns, parts.schema, 0..) |*column, field, i| {
        const cells: Cells = .{ .parts = parts, .indices = indices, .column = i };
        column.* = try rows.columnFrom(a, field.lane(), indices.len, cells, false);
    }
    return .{ .columns = columns, .len = indices.len };
}

const Cells = struct {
    parts: *const Parts,
    indices: []const usize,
    column: usize,

    pub fn at(cells: Cells, i: usize) ?rows.Value {
        const place = cells.parts.order[cells.indices[i]];
        const part = &cells.parts.list[place.part];
        const keys = part.keys.cols.len;
        return if (cells.column < keys)
            part.keys.value(cells.column, place.group)
        else
            part.totals[cells.column - keys].at(place.group);
    }
};

/// A hash table of groups. `slots` holds group numbers plus one; everything else goes by group number.
pub const Part = struct {
    slots: []u32 = &.{},
    hashes: std.ArrayList(u64) = .empty,
    /// With the position of each group's first row.
    keys: rows.RowSet = undefined,
    totals: []Totals = &.{},
    /// The groups in order of first appearance, after `sort`.
    sorted: []u32 = &.{},
    a: ?Allocator = null,

    pub fn init(a: Allocator, plan: c.GroupPlan, schema: c.Schema) !Part {
        var part: Part = .{ .keys = try .initSchema(a, schema[0..plan.keys.len]), .a = a };
        errdefer part.keys.deinit();
        part.totals = try a.alloc(Totals, plan.calls.len);
        for (part.totals, plan.calls, schema[plan.keys.len..]) |*totals, call, field| {
            totals.* = .{ .is = switch (call.kind) {
                .count => .count,
                .sum => switch (field.lane()) {
                    .int => .int,
                    .wide => .wide,
                    .double => .double,
                    else => return error.UnsupportedAggregate,
                },
            } };
        }
        return part;
    }

    pub fn deinit(part: *Part) void {
        const a = part.a orelse return;
        a.free(part.slots);
        part.hashes.deinit(a);
        part.keys.deinit();
        for (part.totals) |*totals| totals.deinit(a);
        a.free(part.totals);
        a.free(part.sorted);
        part.* = .{};
    }

    /// The number of the group with the key in `row` of `source`. A key not seen before gets the next number, and
    /// `at` as its first position.
    pub fn find(part: *Part, source: rows.Source, row: usize, hash: u64, at: c.Position) !u32 {
        const match = rows.Source.Matcher.init(.{ .set = &part.keys }, source, .equal);
        return part.findMatched(&match, row, hash, at);
    }

    /// Same as `find`, using a `Matcher` pre-resolved once for the whole tile or part.
    pub fn findMatched(part: *Part, match: *const rows.Source.Matcher, row: usize, hash: u64, at: c.Position) !u32 {
        if (part.hashes.items.len * 2 >= part.slots.len) try part.grow();
        const mask = part.slots.len - 1;
        var slot: usize = @truncate(hash);
        while (true) : (slot +%= 1) {
            const group = part.slots[slot & mask];
            if (group == 0) break;
            if (part.hashes.items[group - 1] == hash and match.equal(group - 1, row)) return group - 1;
        }
        const a = part.a.?;
        const group: u32 = @intCast(part.hashes.items.len);
        try part.hashes.ensureUnusedCapacity(a, 1);
        try part.keys.positions.ensureUnusedCapacity(a, 1);
        for (part.totals) |*totals| try totals.addGroup(a);
        try part.keys.appendFrom(match.b, row);
        part.keys.positions.appendAssumeCapacity(at);
        // Zeros of both signs are one key, and so are all NaNs. Which one came first is not worth remembering.
        for (part.keys.cols) |*column| if (column.data == .double) {
            const key = &column.data.double.items[group];
            if (key.* == 0) key.* = 0 else if (std.math.isNan(key.*)) key.* = std.math.nan(f64);
        };
        part.hashes.appendAssumeCapacity(hash);
        part.slots[slot & mask] = group + 1;
        return group;
    }

    /// Add the groups of `other` whose hash falls to share `n` of `of`.
    pub fn take(part: *Part, other: *const Part, n: usize, of: usize) !void {
        const match = rows.Source.Matcher.init(.{ .set = &part.keys }, .{ .set = &other.keys }, .equal);
        for (other.hashes.items, other.keys.positions.items, 0..) |hash, at, group| {
            if (@as(u128, hash) * of >> 64 != n) continue;
            const to = try part.findMatched(&match, group, hash, at);
            const first = &part.keys.positions.items[to];
            if (at.before(first.*)) first.* = at;
            for (part.totals, other.totals) |*totals, more| try totals.merge(part.a.?, to, more, group);
        }
    }

    pub fn sort(part: *Part) !void {
        part.sorted = try part.a.?.alloc(u32, part.hashes.items.len);
        for (part.sorted, 0..) |*group, i| group.* = @intCast(i);
        std.mem.sortUnstable(u32, part.sorted, part.keys.positions.items, earlier);
    }

    fn earlier(positions: []const c.Position, x: u32, y: u32) bool {
        return positions[x].before(positions[y]);
    }

    /// Where the group that is number `n` after sorting began.
    fn start(part: Part, n: usize) c.Position {
        return part.keys.positions.items[part.sorted[n]];
    }

    fn grow(part: *Part) !void {
        const a = part.a.?;
        const slots = try a.alloc(u32, @max(64, part.slots.len * 2));
        @memset(slots, 0);
        for (part.hashes.items, 1..) |hash, group| {
            var slot: usize = @truncate(hash);
            while (slots[slot & (slots.len - 1)] != 0) slot +%= 1;
            slots[slot & (slots.len - 1)] = @intCast(group);
        }
        a.free(part.slots);
        part.slots = slots;
    }
};

/// What one call has come to over some rows. What a sum of NULLs is, when an integer sum is too large and how doubles are
/// added up is decided here alone: `Totals` keeps the same by group, and a loop with totals of its own hands them over in
/// this form (`Totals.mergePartial`).
pub const Accum = union(enum) {
    count: u64,
    int: Int,
    wide: dec_sum.DecSum,
    double: Double,

    pub const Int = struct { seen: u64 = 0, sum: i128 = 0 };
    pub const Double = struct { seen: u64 = 0, sum: exact.Sum = .{} };

    pub fn init(kind: @FieldType(c.Call, "kind"), lane: c.Lane) error{UnsupportedAggregate}!Accum {
        return switch (kind) {
            .count => .{ .count = 0 },
            .sum => switch (lane) {
                .int => .{ .int = .{} },
                .wide => .{ .wide = .{} },
                .double => .{ .double = .{} },
                else => return error.UnsupportedAggregate,
            },
        };
    }

    pub fn deinit(acc: *Accum, a: Allocator) void {
        if (acc.* == .double) acc.double.sum.deinit(a);
        acc.* = .{ .count = 0 };
    }

    pub fn add(acc: *Accum, a: Allocator, val: ?rows.Value) !void {
        const v = val orelse return;
        switch (acc.*) {
            .count => |*n| n.* += 1,
            .int => |*s| {
                s.seen += 1;
                s.sum += v.int;
            },
            .wide => |*s| {
                const x: i192 = switch (v) {
                    .int => |i| i,
                    .wide => |w| w,
                    else => return error.UnsupportedAggregate,
                };
                s.add(x, 1);
            },
            .double => |*s| {
                s.seen += 1;
                const x: f64 = switch (v) {
                    .double => |d| d,
                    .int => |i| @floatFromInt(i),
                    else => return error.UnsupportedAggregate,
                };
                try s.sum.add(a, x);
            },
        }
    }

    pub fn merge(acc: *Accum, a: Allocator, more: Accum) !void {
        switch (acc.*) {
            .count => |*n| n.* += more.count,
            .int => |*s| {
                s.seen += more.int.seen;
                s.sum += more.int.sum;
            },
            .wide => |*s| {
                if (more.wide.n > 0) s.add(more.wide.get(), more.wide.n);
            },
            .double => |*s| {
                s.seen += more.double.seen;
                if (more.double.seen > 0) try s.sum.merge(a, more.double.sum);
            },
        }
    }

    pub fn finish(acc: Accum) error{ SumOverflow, DecimalOverflow }!?rows.Value {
        return switch (acc) {
            .count => |n| .{ .int = @intCast(n) },
            .int => |s| if (s.seen == 0) null else .{
                .int = std.math.cast(i64, s.sum) orelse return error.SumOverflow,
            },
            .wide => |s| if (try s.result()) |v| .{ .wide = v } else null,
            .double => |s| if (s.seen == 0) null else .{ .double = s.sum.value() },
        };
    }
};

/// What one call has come to, for every group.
pub const Totals = struct {
    is: enum { count, int, wide, double },
    /// How many rows counted: all of them for COUNT(*), else those with a value.
    seen: std.ArrayList(u64) = .empty,
    /// Wide enough that no order of adding overflows on the way to a total that fits.
    int: std.ArrayList(i128) = .empty,
    wide: std.ArrayList(dec_sum.DecSum) = .empty,
    double: std.ArrayList(exact.Sum) = .empty,

    fn deinit(t: *Totals, a: Allocator) void {
        t.seen.deinit(a);
        t.int.deinit(a);
        t.wide.deinit(a);
        for (t.double.items) |*sum| sum.deinit(a);
        t.double.deinit(a);
    }

    fn addGroup(t: *Totals, a: Allocator) !void {
        try t.seen.ensureUnusedCapacity(a, 1);
        switch (t.is) {
            .count => {},
            .int => try t.int.append(a, 0),
            .wide => try t.wide.append(a, .{}),
            .double => try t.double.append(a, .{}),
        }
        t.seen.appendAssumeCapacity(0);
    }

    /// Lane `lanes[i]` of `arg` goes to group `groups[i]`.
    pub fn add(t: *Totals, a: Allocator, groups: []const u32, lanes: []const u32, arg: ?c.Column) !void {
        const column = arg orelse {
            for (groups) |group| t.seen.items[group] += 1;
            return;
        };
        const seen = t.seen.items;
        switch (t.is) {
            .count => {
                if (column.valid.len == 0) {
                    for (groups) |group| seen[group] += 1;
                } else {
                    for (groups, lanes) |group, lane| if (rows.valid(column.valid, lane)) {
                        seen[group] += 1;
                    };
                }
            },
            .int => {
                const sums = t.int.items;
                if (column.data == .int) {
                    const vals = column.data.int;
                    if (column.valid.len == 0) {
                        for (groups, lanes) |group, lane| {
                            seen[group] += 1;
                            sums[group] += vals[lane];
                        }
                    } else {
                        for (groups, lanes) |group, lane| if (rows.valid(column.valid, lane)) {
                            seen[group] += 1;
                            sums[group] += vals[lane];
                        };
                    }
                    return;
                }
                for (groups, lanes) |group, lane| {
                    const value = rows.value(column, lane) orelse continue;
                    seen[group] += 1;
                    sums[group] += value.int;
                }
            },
            .wide => {
                const sums = t.wide.items;
                switch (column.data) {
                    .int => |vals| {
                        if (column.valid.len == 0) {
                            for (groups, lanes) |group, lane| {
                                seen[group] += 1;
                                sums[group].add(vals[lane], 1);
                            }
                        } else {
                            for (groups, lanes) |group, lane| if (rows.valid(column.valid, lane)) {
                                seen[group] += 1;
                                sums[group].add(vals[lane], 1);
                            };
                        }
                        return;
                    },
                    .wide => |vals| {
                        if (column.valid.len == 0) {
                            for (groups, lanes) |group, lane| {
                                seen[group] += 1;
                                sums[group].add(vals[lane], 1);
                            }
                        } else {
                            for (groups, lanes) |group, lane| if (rows.valid(column.valid, lane)) {
                                seen[group] += 1;
                                sums[group].add(vals[lane], 1);
                            };
                        }
                        return;
                    },
                    else => {},
                }
                for (groups, lanes) |group, lane| {
                    const value = rows.value(column, lane) orelse continue;
                    const x: i192 = switch (value) {
                        .int => |i| i,
                        .wide => |w| w,
                        else => return error.UnsupportedAggregate,
                    };
                    seen[group] += 1;
                    sums[group].add(x, 1);
                }
            },
            .double => {
                const sums = t.double.items;
                if (column.data == .double) {
                    const vals = column.data.double;
                    if (column.valid.len == 0) {
                        for (groups, lanes) |group, lane| {
                            seen[group] += 1;
                            try sums[group].add(a, vals[lane]);
                        }
                    } else {
                        for (groups, lanes) |group, lane| if (rows.valid(column.valid, lane)) {
                            seen[group] += 1;
                            try sums[group].add(a, vals[lane]);
                        };
                    }
                    return;
                }
                for (groups, lanes) |group, lane| {
                    const value = rows.value(column, lane) orelse continue;
                    seen[group] += 1;
                    try sums[group].add(a, value.double);
                }
            },
        }
    }

    /// Merge a finished partial aggregate (for many rows at once) into `group`.
    pub fn mergePartial(t: *Totals, a: Allocator, group: usize, partial: Accum) !void {
        switch (t.is) {
            .count => t.seen.items[group] += partial.count,
            .int => {
                t.seen.items[group] += partial.int.seen;
                t.int.items[group] += partial.int.sum;
            },
            .wide => {
                t.seen.items[group] += partial.wide.n;
                if (partial.wide.n > 0) t.wide.items[group].add(partial.wide.get(), partial.wide.n);
            },
            .double => {
                t.seen.items[group] += partial.double.seen;
                if (partial.double.seen > 0) try t.double.items[group].merge(a, partial.double.sum);
            },
        }
    }

    pub fn merge(t: *Totals, a: Allocator, to: usize, more: Totals, from: usize) !void {
        return t.mergePartial(a, to, more.slot(from));
    }

    fn slot(t: Totals, group: usize) Accum {
        return switch (t.is) {
            .count => .{ .count = t.seen.items[group] },
            .int => .{ .int = .{ .seen = t.seen.items[group], .sum = t.int.items[group] } },
            .wide => .{ .wide = t.wide.items[group] },
            .double => .{ .double = .{ .seen = t.seen.items[group], .sum = t.double.items[group] } },
        };
    }

    /// Whether every total can be handed out. Only integer or decimal sums may not fit.
    pub fn check(t: Totals) !void {
        if (t.is == .int or t.is == .wide) for (0..t.seen.items.len) |group| {
            _ = try t.slot(group).finish();
        };
    }

    fn at(t: Totals, group: usize) ?rows.Value {
        return t.slot(group).finish() catch unreachable;
    }
};
