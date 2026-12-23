//! GROUP BY with any keys and any number of groups: the general loop.
//!
//! Every worker keeps groups of its own while the input comes in. In the drain, worker n puts together the groups
//! whose hash falls to it, from all workers, so no two threads touch the same group. The parts, one after another,
//! are the result.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups_of = @import("groups.zig");
const Part = groups_of.Part;
const stage = @import("../stage.zig");

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.Store {
    const a = lease.allocator;
    const plan = step.op.group;
    const s = try a.create(Group);
    errdefer a.destroy(s);
    s.* = .{ .plan = plan, .schema = step.schema, .evaluator = evaluator, .lease = lease, .workers = &.{}, .parts = .{ .schema = step.schema } };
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
    parts: groups_of.Parts,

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
        s.parts.list = try a.alloc(Part, s.workers.len);
        for (s.parts.list, s.workers) |*part, *w| {
            w.own.deinit();
            part.* = w.done;
            w.done = .{};
        }
        const table = groups_of.table(&s.parts);
        if (s.plan.keys.len > 0 or table.len > 0) return .{ .sealed = .{ .groups = table } };
        // Without keys there is one group, even over no rows at all.
        _ = try s.parts.list[0].find(.{ .columns = &.{} }, 0, 0);
        return .{ .sealed = .{ .groups = groups_of.table(&s.parts) } };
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
        for (s.parts.list) |*part| part.deinit();
        a.free(s.parts.list);
    }
};
