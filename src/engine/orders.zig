//! Other orders for the joins of an arm.
//!
//! How many partners a row finds in a table is a guess while a query is planned. Something is known once all right sides
//! are held, and the rest as rows go through. So an arm has some other orders with it, and the driver takes the cheapest
//! and may change to another between two tiles.
//!
//! The rows come in the same order whichever it takes. In a table that has each key once a row finds one partner or
//! none, so that join can stand anywhere. Two that may find several never change places. It is the driver that sees to
//! this, since nobody knows by now which ones those are.
const std = @import("std");
const c = @import("contract.zig");
const meaning = @import("meaning/programs.zig");
const Programs = meaning.Programs;
const Place = meaning.Place;
const From = c.ProbePlan.From;

/// An arm with more joins keeps its order. It has up to two others for each of them.
const most_joins = 8;

pub const Orders = struct {
    arena: std.mem.Allocator,
    programs: *Programs,
    cache: *Programs.RemapCache,
    steps: *std.ArrayList(c.Step),

    /// A step of an order, and the one of the arm that it stands for.
    const One = struct { step: c.Step, was: c.StepId, same: bool = true };

    /// Give each arm of `attempt` its other orders.
    pub fn add(arena: std.mem.Allocator, programs: *Programs, attempt: *c.Attempt) !void {
        var cache: Programs.RemapCache = .{};
        var steps: std.ArrayList(c.Step) = .empty;
        const o: Orders = .{ .arena = arena, .programs = programs, .cache = &cache, .steps = &steps };
        const phases = try arena.dupe(c.Phase, attempt.phases);
        for (phases) |*phase| {
            const arms = try arena.dupe(c.Arm, phase.arms);
            for (arms) |*arm| {
                const joins = for (arm.steps) |id| {
                    if (attempt.steps[id.index()].op == .probe) break true;
                } else false;
                if (!joins) continue;
                if (steps.items.len == 0) try steps.appendSlice(arena, attempt.steps);
                arm.instead = try o.of(arm.*);
            }
            phase.arms = arms;
        }
        if (steps.items.len == attempt.steps.len or steps.items.len == 0) return;
        attempt.phases = phases;
        attempt.steps = steps.items;
    }

    /// Each join as far ahead as it can stand, and from each on all of them.
    fn of(o: Orders, arm: c.Arm) ![]const c.Arm {
        const first = o.steps.items[arm.read.index()].schema;
        const written = try o.arena.alloc(One, arm.steps.len);
        var joins: usize = 0;
        for (written, arm.steps) |*one, id| {
            one.* = .{ .step = o.steps.items[id.index()], .was = id };
            joins += @intFromBool(one.step.op == .probe);
        }
        if (joins < 2 or joins > most_joins) return &.{};
        var out: std.ArrayList(c.Arm) = .empty;
        for (1..written.len) |from| {
            var now = try o.ahead(first, written, from) orelse continue;
            try out.append(o.arena, try o.armOf(arm, now));
            var more = false;
            for (from + 1..written.len) |at| {
                now = try o.ahead(first, now, at) orelse continue;
                more = true;
            }
            if (more) try out.append(o.arena, try o.armOf(arm, now));
        }
        return out.items;
    }

    /// The steps of `now` with the join at `at` as far ahead as it can stand. Null if it can't pass any that may find
    /// several partners.
    fn ahead(o: Orders, first: c.Schema, now: []const One, at: usize) !?[]const One {
        const last = now[at].step;
        if (last.op != .probe or o.canFail(last.op)) return null;
        const probe = last.op.probe;
        // Where the columns of the left row stand that it reads.
        const width = inputOf(first, now, at).len;
        const map = try o.arena.alloc(?Place, width);
        @memset(map, null);
        for (probe.keys) |key| for (o.programs.of(key).reads) |slot| {
            map[slot] = .{ .slot = slot };
        };
        for (probe.reads) |from| if (from == .this) {
            map[from.this] = .{ .slot = from.this };
        };
        var to = at;
        var there: []const ?Place = &.{};
        var n = at;
        while (n > 0 and !o.canFail(now[n - 1].step.op) and o.comesFrom(now[n - 1].step.op, map)) {
            n -= 1;
            const op = now[n].step.op;
            if (op != .probe or op.probe.does != .pair) continue;
            to = n;
            there = try o.arena.dupe(?Place, map);
        }
        return if (to < at) try o.moved(first, now, at, to, there) else null;
    }

    /// Let `map` say where its columns stand before this step. False if one isn't there yet.
    fn comesFrom(o: Orders, op: c.Step.Op, map: []?Place) bool {
        for (map) |*place| if (place.*) |its| {
            place.* = .{ .slot = switch (op) {
                .probe => |probe| switch (probe.out[its.slot]) {
                    .this => |slot| slot,
                    .held => return false,
                },
                .rows => |rows| if (rows.project) |project| switch (o.programs.of(project[its.slot]).does) {
                    .column => |slot| slot,
                    else => return false,
                } else its.slot,
                else => return false,
            } };
        };
        return true;
    }

    /// The join at `at` goes before the step at `to`, where `there` says how the columns stand that it reads. All that
    /// it passes leave their columns where they are, and have the ones that it adds behind them.
    fn moved(o: Orders, first: c.Schema, now: []const One, at: usize, to: usize, there: []const ?Place) ![]const One {
        const last = now[at].step;
        const probe = last.op.probe;
        const left = inputOf(first, now, to);
        var adds: std.ArrayList(usize) = .empty;
        var fields: std.ArrayList(c.Field) = .empty;
        for (probe.out, last.schema) |from, field| if (from == .held) {
            if (std.mem.indexOfScalar(usize, adds.items, from.held) != null) continue;
            try adds.append(o.arena, from.held);
            try fields.append(o.arena, field);
        };

        const out = try o.arena.dupe(One, now);
        var its = probe;
        const keys = try o.arena.dupe(c.ProgramId, probe.keys);
        for (keys) |*key| key.* = try o.programs.remap(o.cache, key.*, there);
        its.keys = keys;
        const reads = try o.arena.dupe(From, probe.reads);
        for (reads) |*from| if (from.* == .this) {
            from.this = there[from.this].?.slot;
        };
        its.reads = reads;
        try o.setAlso(&its, there, left.len);
        const all = try o.arena.alloc(From, left.len + adds.items.len);
        for (all[0..left.len], 0..) |*from, slot| from.* = .{ .this = slot };
        for (all[left.len..], adds.items) |*from, slot| from.* = .{ .held = slot };
        its.out = all;
        out[to] = .{ .was = now[at].was, .same = false, .step = .{
            .relation = last.relation,
            .inputs = last.inputs,
            .schema = try std.mem.concat(o.arena, c.Field, &.{ left, fields.items }),
            .op = .{ .probe = its },
        } };

        for (to..at) |n| {
            var step = now[n].step;
            const own = inputOf(first, now, n);
            const input = try std.mem.concat(o.arena, c.Field, &.{ own, fields.items });
            // Those of the last one stand as they did behind the join that has moved.
            const goes: ?[]const usize = if (n + 1 < at) null else some: {
                const slots = try o.arena.alloc(usize, probe.out.len);
                for (slots, probe.out) |*slot, from| slot.* = switch (from) {
                    .this => |column| column,
                    .held => |column| step.schema.len + std.mem.indexOfScalar(usize, adds.items, column).?,
                };
                break :some slots;
            };
            switch (step.op) {
                .probe => |*passed| {
                    const same = try o.arena.alloc(?Place, own.len);
                    for (same, 0..) |*place, slot| place.* = .{ .slot = slot };
                    try o.setAlso(passed, same, input.len);
                    const more = try o.arena.alloc(From, fields.items.len);
                    for (more, own.len..) |*from, slot| from.* = .{ .this = slot };
                    passed.out = try o.picked(From, &.{ passed.out, more }, goes);
                },
                .rows => |*passed| if (passed.project != null or goes != null) {
                    const wide = try o.arena.alloc(c.ProgramId, input.len);
                    for (wide, 0..) |*column, slot| column.* = try o.programs.column(input, slot);
                    passed.project = try o.picked(c.ProgramId, &.{ passed.project orelse wide[0..own.len], wide[own.len..] }, goes);
                },
                else => unreachable,
            }
            step.schema = if (goes != null) last.schema else try std.mem.concat(o.arena, c.Field, &.{ step.schema, fields.items });
            out[n + 1] = .{ .step = step, .was = now[n].was, .same = false };
        }
        return out;
    }

    /// The rest of a join's condition reads the left row, by `there`, and after its `width` columns the held one.
    fn setAlso(o: Orders, probe: *c.ProbePlan, there: []const ?Place, width: usize) !void {
        const also = switch (probe.does) {
            .keep => return,
            inline .keep_if, .pair => |*does| &does.also,
        };
        const held = o.steps.items[probe.held().index()].schema.len;
        const map = try o.arena.alloc(?Place, there.len + held);
        @memcpy(map[0..there.len], there);
        for (map[there.len..], width..) |*place, slot| place.* = .{ .slot = slot };
        if (also.*) |id| also.* = try o.programs.remap(o.cache, id, map);
    }

    /// Those of both lists, or only the ones at `goes`.
    fn picked(o: Orders, comptime T: type, lists: []const []const T, goes: ?[]const usize) ![]const T {
        const all = try std.mem.concat(o.arena, T, lists);
        const slots = goes orelse return all;
        const out = try o.arena.alloc(T, slots.len);
        for (out, slots) |*one, slot| one.* = all[slot];
        return out;
    }

    /// The columns that the step at `n` is given.
    fn inputOf(first: c.Schema, now: []const One, n: usize) c.Schema {
        return if (n == 0) first else now[n - 1].step.schema;
    }

    /// Whether a row can fail in this step, or one of the table that it looks in has.
    fn canFail(o: Orders, op: c.Step.Op) bool {
        if (o.programs.stepCanFail(op)) return true;
        return op == .probe and switch (o.steps.items[op.probe.held().index()].op) {
            inline .build, .keys => |table| for (table.keys) |key| {
                if (o.programs.canFail(key)) break true;
            } else false,
            else => false,
        };
    }

    /// An arm of these steps. Its read is another one too, since the tests of a read say which join they stand for.
    fn armOf(o: Orders, arm: c.Arm, now: []const One) !c.Arm {
        const ids = try o.arena.alloc(c.StepId, now.len);
        const was = try o.arena.alloc(usize, now.len);
        for (was, now) |*at, one| at.* = std.mem.indexOfScalar(c.StepId, arm.steps, one.was).?;
        for (ids, now) |*id, one| {
            if (one.same) {
                id.* = one.was;
                continue;
            }
            id.* = .of(o.steps.items.len);
            var step = one.step;
            if (step.op == .probe and step.op.probe.does == .keep) if (step.op.probe.does.keep.step) |*own| {
                own.* = id.*;
            };
            try o.steps.append(o.arena, step);
        }
        var read = o.steps.items[arm.read.index()];
        if (read.op != .read) return .{ .read = arm.read, .steps = ids, .was = was };
        const tests = try o.arena.dupe(c.KeyTest, read.op.read.tests);
        for (tests) |*ask| for (ids, now) |id, one| if (one.was == ask.step) {
            ask.step = id;
            break;
        };
        read.op.read.tests = tests;
        try o.steps.append(o.arena, read);
        return .{ .read = .of(o.steps.items.len - 1), .steps = ids, .was = was };
    }
};
