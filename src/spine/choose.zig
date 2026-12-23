//! From what a query means to how it runs: `Bound` in, `Plan` out. Nothing after this file decides anything.
//!
//! Every relation is a list of arms: reads whose rows, one arm after another, are the relation's rows. A step that
//! passes rows on goes to the end of each arm. A step that must see all rows first takes the arms into a phase of
//! their own, and its result is one new arm that reads what the phase sealed.

const std = @import("std");
const c = @import("contract.zig");

pub const Settings = struct {
    workers: usize = 1,
    /// Bytes for the whole query, or null for no limit.
    memory: ?usize = null,
};

pub fn choose(arena: std.mem.Allocator, bound: *const c.Bound, settings: Settings) !c.Plan {
    const peak = settings.memory orelse std.math.maxInt(usize);
    var attempts: std.ArrayList(c.Attempt) = .empty;
    try attempts.append(arena, try attempt(arena, bound, @max(1, settings.workers), peak));
    // One worker holds one worker's share of everything, so it can still succeed where many ran out of memory.
    if (settings.workers > 1) {
        try attempts.append(arena, try attempt(arena, bound, 1, peak));
        attempts.items[0].edges = &.{.{ .reason = .capacity, .target = 1 }};
    }
    return .{ .bound = bound, .attempts = attempts.items };
}

fn attempt(arena: std.mem.Allocator, bound: *const c.Bound, workers: usize, peak: usize) !c.Attempt {
    var p: Planner = .{
        .arena = arena,
        .bound = bound,
        .workers = workers,
        .readers = try arena.alloc(usize, bound.relations.len),
        .sealed = try arena.alloc(?c.Id, bound.relations.len),
    };
    @memset(p.readers, 0);
    @memset(p.sealed, null);
    for (bound.relations) |relation| for (relation.inputs) |input| {
        p.readers[input] += 1;
    };

    // The last phase hands rows out in order, up to a LIMIT if the query has one without ORDER BY.
    const root = bound.relations[bound.root];
    const cut: ?c.SortPlan = if (root.does == .sort and root.does.sort.keys.len == 0) root.does.sort else null;
    const last = cut orelse c.SortPlan{};
    const arms: []const Draft = if (last.limit == 0) &.{} else try p.arms(if (cut != null) root.inputs[0] else bound.root);
    const answer = try p.phase(arms, bound.root, &.{}, .{ .sort = last });
    return .{
        .steps = p.steps.items,
        .phases = p.phases.items,
        .root = answer,
        .workers = workers,
        .budget = .{ .peak = peak },
    };
}

const Draft = struct { read: c.Id, steps: std.ArrayList(c.Id) = .empty };

const Planner = struct {
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    workers: usize,
    /// By relation: how many others read it, and the step that holds it in full, once there is one.
    readers: []usize,
    sealed: []?c.Id,
    steps: std.ArrayList(c.Step) = .empty,
    phases: std.ArrayList(c.Phase) = .empty,

    fn arms(p: *Planner, id: c.Id) anyerror![]Draft {
        const relation = p.bound.relations[id];
        if (p.sealed[id] == null) switch (relation.does) {
            // What several others read is worked out once. A source is cheaper to read again than to keep.
            .source => return p.arm(try p.read(id)),
            .rows, .join, .union_all => {
                const from = try p.passing(id);
                if (p.readers[id] < 2) return from;
                p.sealed[id] = try p.phase(from, id, &.{}, .store_rows);
            },
            .group => |grouping| p.sealed[id] = try p.phase(try p.arms(relation.inputs[0]), id, &.{}, .{ .group = grouping.plan(.general) }),
            .window => |window| p.sealed[id] = try p.phase(try p.arms(relation.inputs[0]), id, &.{}, .{ .window = window }),
            .sort => |sort| {
                if (sort.limit == 0) return &.{};
                if (sort.keys.len == 0) return error.UnsupportedQuery; // a LIMIT without ORDER BY inside a query
                p.sealed[id] = try p.phase(try p.arms(relation.inputs[0]), id, &.{}, .{ .sort = sort });
            },
        };
        return p.arm(p.sealed[id].?);
    }

    /// The arms of a relation that needs no more than one row, or one row and a join's table, at a time.
    fn passing(p: *Planner, id: c.Id) ![]Draft {
        const relation = p.bound.relations[id];
        switch (relation.does) {
            .rows => |rows| {
                const from = try p.arms(relation.inputs[0]);
                for (from) |*one| try one.steps.append(p.arena, try p.step(id, &.{}, .{ .rows = rows }));
                return from;
            },
            .join => |join| {
                const right = relation.inputs[1];
                const table = try p.phase(try p.arms(right), right, &.{}, .{ .build = join.build(false) });
                const from = try p.arms(relation.inputs[0]);
                for (from) |*one| try one.steps.append(p.arena, try p.step(id, &.{table}, .{ .probe = join.probe(table) }));
                return from;
            },
            .union_all => return std.mem.concat(p.arena, Draft, &.{ try p.arms(relation.inputs[0]), try p.arms(relation.inputs[1]) }),
            else => unreachable,
        }
    }

    fn arm(p: *Planner, from: c.Id) ![]Draft {
        const one = try p.arena.alloc(Draft, 1);
        one[0] = .{ .read = from };
        return one;
    }

    fn read(p: *Planner, id: c.Id) !c.Id {
        const source = p.bound.relations[id].does.source;
        return p.step(id, &.{}, .{ .read = .{ .source = source.id, .columns = source.columns } });
    }

    /// Run `from` into the step `op`, which holds all it is given.
    fn phase(p: *Planner, from: []const Draft, id: c.Id, inputs: []const c.Id, op: c.Step.Op) !c.Id {
        const keeper = try p.step(id, inputs, op);
        const list = try p.arena.alloc(c.Arm, from.len);
        for (list, from) |*one, draft| one.* = .{ .read = draft.read, .steps = draft.steps.items };
        try p.phases.append(p.arena, .{ .arms = list, .into = keeper });
        return keeper;
    }

    fn step(p: *Planner, id: c.Id, inputs: []const c.Id, op: c.Step.Op) !c.Id {
        try p.steps.append(p.arena, .{
            .relation = id,
            .inputs = try p.arena.dupe(c.Id, inputs),
            .schema = p.bound.relations[id].schema,
            .op = op,
        });
        return @intCast(p.steps.items.len - 1);
    }
};
