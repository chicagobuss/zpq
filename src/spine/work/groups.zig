//! Groups in memory: a hash table from key to number, and by that number the keys and what the calls have come to.
//! Every loop of GROUP BY fills these. A result can be in several parts, whose groups are numbered one after another.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

/// Number the groups of all `parts` and lend them. `parts` must stay where they are.
pub fn table(parts: *const Parts) c.GroupTable {
    var len: usize = 0;
    for (parts.list) |*part| {
        part.first = len;
        len += part.hashes.items.len;
    }
    return .{ .ctx = parts, .len = len, .gather = gather };
}

pub const Parts = struct {
    list: []Part = &.{},
    /// The keys, then the calls.
    schema: c.Schema,
};

/// Some of the groups, as rows: the keys, then the calls.
fn gather(ctx: *const anyopaque, indices: []const usize, lease: c.Lease) anyerror!c.Tile {
    const parts: *const Parts = @ptrCast(@alignCast(ctx));
    const a = lease.allocator;
    const places = try a.alloc(Place, indices.len);
    for (places, indices) |*place, index| {
        var n = parts.list.len - 1;
        while (parts.list[n].first > index) n -= 1;
        place.* = .{ .part = &parts.list[n], .group = index - parts.list[n].first };
    }
    const columns = try a.alloc(c.Column, parts.schema.len);
    for (columns, parts.schema, 0..) |*column, field, i|
        column.* = try rows.columnFrom(a, field.ty, places.len, Cells{ .places = places, .column = i }, false);
    return .{ .columns = columns, .len = indices.len };
}

const Place = struct { part: *const Part, group: usize };

const Cells = struct {
    places: []const Place,
    column: usize,

    pub fn at(cells: Cells, i: usize) ?rows.Value {
        const place = cells.places[i];
        const keys = place.part.keys.cols.len;
        return if (cells.column < keys)
            place.part.keys.valueAt(cells.column, place.group)
        else
            place.part.totals[cells.column - keys].at(place.group);
    }
};

/// A hash table of groups. `slots` holds group numbers plus one; everything else goes by group number.
pub const Part = struct {
    first: usize = 0,
    slots: []u32 = &.{},
    hashes: std.ArrayList(u64) = .empty,
    keys: rows.RowSet = undefined,
    totals: []Totals = &.{},
    a: ?Allocator = null,

    pub fn init(a: Allocator, plan: c.GroupPlan, schema: c.Schema) !Part {
        var part: Part = .{ .keys = try .initSchema(a, schema[0..plan.keys.len]), .a = a };
        errdefer part.keys.deinit();
        part.totals = try a.alloc(Totals, plan.calls.len);
        for (part.totals, plan.calls, schema[plan.keys.len..]) |*totals, call, field| totals.* = .{ .is = switch (call.kind) {
            .count => .count,
            .sum => if (field.ty == .int) .int else .double,
        } };
        return part;
    }

    pub fn deinit(part: *Part) void {
        const a = part.a orelse return;
        a.free(part.slots);
        part.hashes.deinit(a);
        part.keys.deinit();
        for (part.totals) |*totals| totals.deinit(a);
        a.free(part.totals);
        part.* = .{};
    }

    /// The number of the group with the key in `row` of `source`. A key not seen before gets the next number.
    pub fn find(part: *Part, source: rows.Source, row: usize, hash: u64) !u32 {
        if (part.hashes.items.len * 2 >= part.slots.len) try part.grow();
        const mask = part.slots.len - 1;
        var slot: usize = @truncate(hash);
        while (true) : (slot +%= 1) {
            const group = part.slots[slot & mask];
            if (group == 0) break;
            if (part.hashes.items[group - 1] == hash and part.has(group - 1, source, row)) return group - 1;
        }
        const a = part.a.?;
        const group: u32 = @intCast(part.hashes.items.len);
        try part.hashes.ensureUnusedCapacity(a, 1);
        for (part.totals) |*totals| try totals.addGroup(a);
        try part.keys.appendFrom(source, row);
        part.hashes.appendAssumeCapacity(hash);
        part.slots[slot & mask] = group + 1;
        return group;
    }

    fn has(part: *const Part, group: usize, source: rows.Source, row: usize) bool {
        for (0..part.keys.cols.len) |i| if (!rows.equalOpt(part.keys.valueAt(i, group), source.valueAt(i, row))) return false;
        return true;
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

/// What one call has come to, for every group.
pub const Totals = struct {
    is: enum { count, int, double },
    /// How many rows counted: all of them for COUNT(*), else those with a value.
    seen: std.ArrayList(u64) = .empty,
    /// Wide enough that no order of adding overflows on the way to a total that fits.
    int: std.ArrayList(i128) = .empty,
    double: std.ArrayList(f64) = .empty,

    fn deinit(t: *Totals, a: Allocator) void {
        t.seen.deinit(a);
        t.int.deinit(a);
        t.double.deinit(a);
    }

    fn addGroup(t: *Totals, a: Allocator) !void {
        try t.seen.ensureUnusedCapacity(a, 1);
        switch (t.is) {
            .count => {},
            .int => try t.int.append(a, 0),
            .double => try t.double.append(a, 0),
        }
        t.seen.appendAssumeCapacity(0);
    }

    /// Lane `lanes[i]` of `arg` goes to group `groups[i]`.
    pub fn add(t: *Totals, groups: []const u32, lanes: []const u32, arg: ?c.Column) void {
        const column = arg orelse {
            for (groups) |group| t.seen.items[group] += 1;
            return;
        };
        for (groups, lanes) |group, lane| {
            const value = rows.valueAt(column, lane) orelse continue;
            t.seen.items[group] += 1;
            switch (t.is) {
                .count => {},
                .int => t.int.items[group] += value.int,
                .double => t.double.items[group] += value.double,
            }
        }
    }

    pub fn merge(t: *Totals, to: usize, more: Totals, from: usize) void {
        t.seen.items[to] += more.seen.items[from];
        switch (t.is) {
            .count => {},
            .int => t.int.items[to] += more.int.items[from],
            .double => t.double.items[to] += more.double.items[from],
        }
    }

    pub fn check(t: Totals) !void {
        for (t.int.items) |total| if (std.math.cast(i64, total) == null) return error.SumOverflow;
    }

    fn at(t: Totals, group: usize) ?rows.Value {
        if (t.is != .count and t.seen.items[group] == 0) return null; // the sum of no values
        return switch (t.is) {
            .count => .{ .int = @intCast(t.seen.items[group]) },
            .int => .{ .int = @intCast(t.int.items[group]) },
            .double => .{ .double = t.double.items[group] },
        };
    }
};
