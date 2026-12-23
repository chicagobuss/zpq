//! GROUP BY with any keys and any number of groups: the general loop.
//!
//! Every worker keeps groups of its own while the input comes in. In the drain, worker n puts together the groups
//! whose hash falls to it, from all workers, so no two threads touch the same group. The parts, one after another,
//! are the result.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const stage = @import("../stage.zig");
const Allocator = std.mem.Allocator;

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.Store {
    const a = lease.allocator;
    const plan = step.op.group;
    const s = try a.create(Group);
    errdefer a.destroy(s);
    s.* = .{ .plan = plan, .schema = step.schema, .evaluator = evaluator, .lease = lease, .workers = &.{}, .parts = &.{} };
    errdefer s.free();
    s.workers = try a.alloc(Group.Worker, workers);
    for (s.workers, 0..) |*w, n| w.* = .{ .shared = s, .n = n, .scratch = .init(a), .own = .{} };
    for (s.workers) |*w| w.own = try .init(a, plan, step.schema);
    return stage.store(Group, s);
}

const Group = struct {
    plan: c.GroupPlan,
    /// The keys, then the calls.
    schema: c.Schema,
    evaluator: c.Evaluator,
    lease: c.Lease,
    workers: []Worker,
    /// The finished groups. Part n was put together by worker n.
    parts: []Part,

    pub const Worker = struct {
        shared: *Group,
        n: usize,
        scratch: std.heap.ArenaAllocator,
        own: Part,
        done: Part = .{},

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            const s = w.shared;
            _ = w.scratch.reset(.retain_capacity);
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);

            const lanes = try a.alloc(u32, input.len);
            const groups = try a.alloc(u32, input.len);
            var n: usize = 0;
            for (0..input.len) |row| if (rows.isKept(input.keep, row)) {
                lanes[n] = @intCast(row);
                groups[n] = try w.own.find(.{ .columns = keys }, row, rows.hashKey(keys, row));
                n += 1;
            };
            for (s.plan.calls, w.own.totals) |call, *totals| {
                const arg: ?c.Column = if (call.arg) |program| try s.evaluator.eval(program, input, lease) else null;
                totals.add(groups[0..n], lanes[0..n], arg);
            }
            return .{};
        }

        /// Called once every worker has seen its last tile.
        pub fn drain(w: *Worker) !c.Reply {
            const s = w.shared;
            if (s.workers.len == 1) {
                w.done = w.own;
                w.own = .{};
            } else {
                w.done = try .init(s.lease.allocator, s.plan, s.schema);
                for (s.workers) |*from| for (from.own.hashes.items, 0..) |hash, group| {
                    if (@as(u128, hash) * s.workers.len >> 64 != w.n) continue;
                    const to = try w.done.find(.{ .set = &from.own.keys }, group, hash);
                    for (w.done.totals, from.own.totals) |*totals, more| totals.merge(to, more, group);
                };
            }
            for (w.done.totals) |totals| try totals.check();
            return .{};
        }
    };

    pub fn seal(s: *Group) !c.Outcome {
        const a = s.lease.allocator;
        s.parts = try a.alloc(Part, s.workers.len);
        var len: usize = 0;
        for (s.parts, s.workers) |*part, *w| {
            w.own.deinit();
            part.* = w.done;
            part.first = len;
            len += part.hashes.items.len;
            w.done = .{};
        }
        // Without keys there is one group, even over no rows at all.
        if (s.plan.keys.len == 0 and len == 0) {
            _ = try s.parts[s.parts.len - 1].find(.{ .columns = &.{} }, 0, 0);
            len = 1;
        }
        return .{ .sealed = .{ .groups = .{ .ctx = s, .len = len, .gather = gather } } };
    }

    pub fn deinit(s: *Group) void {
        s.free();
        s.lease.allocator.destroy(s);
    }

    fn free(s: *Group) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| {
            w.scratch.deinit();
            w.own.deinit();
            w.done.deinit();
        }
        a.free(s.workers);
        for (s.parts) |*part| part.deinit();
        a.free(s.parts);
    }
};

/// Some of the groups, as rows: the keys, then the calls.
fn gather(ctx: *const anyopaque, indices: []const usize, lease: c.Lease) anyerror!c.Tile {
    const s: *const Group = @ptrCast(@alignCast(ctx));
    const a = lease.allocator;
    const places = try a.alloc(Place, indices.len);
    for (places, indices) |*place, index| {
        var n = s.parts.len - 1;
        while (s.parts[n].first > index) n -= 1;
        place.* = .{ .part = &s.parts[n], .group = index - s.parts[n].first };
    }
    const columns = try a.alloc(c.Column, s.schema.len);
    for (columns, s.schema, 0..) |*column, field, i|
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
const Part = struct {
    first: usize = 0,
    slots: []u32 = &.{},
    hashes: std.ArrayList(u64) = .empty,
    keys: rows.RowSet = undefined,
    totals: []Totals = &.{},
    a: ?Allocator = null,

    fn init(a: Allocator, plan: c.GroupPlan, schema: c.Schema) !Part {
        var part: Part = .{ .keys = try .initSchema(a, schema[0..plan.keys.len]), .a = a };
        errdefer part.keys.deinit();
        part.totals = try a.alloc(Totals, plan.calls.len);
        for (part.totals, plan.calls, schema[plan.keys.len..]) |*totals, call, field| totals.* = .{ .is = switch (call.kind) {
            .count => .count,
            .sum => if (field.ty == .int) .int else .double,
        } };
        return part;
    }

    fn deinit(part: *Part) void {
        const a = part.a orelse return;
        a.free(part.slots);
        part.hashes.deinit(a);
        part.keys.deinit();
        for (part.totals) |*totals| totals.deinit(a);
        a.free(part.totals);
        part.* = .{};
    }

    /// The number of the group with the key in `row` of `source`. A key not seen before gets the next number.
    fn find(part: *Part, source: rows.Source, row: usize, hash: u64) !u32 {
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
const Totals = struct {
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
    fn add(t: *Totals, groups: []const u32, lanes: []const u32, arg: ?c.Column) void {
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

    fn merge(t: *Totals, to: usize, more: Totals, from: usize) void {
        t.seen.items[to] += more.seen.items[from];
        switch (t.is) {
            .count => {},
            .int => t.int.items[to] += more.int.items[from],
            .double => t.double.items[to] += more.double.items[from],
        }
    }

    fn check(t: Totals) !void {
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
