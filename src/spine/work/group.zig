//! GROUP BY with any keys and any number of groups: the general loop.
//!
//! Every worker keeps groups of its own while the input comes in. In the drain, worker n puts together the groups
//! whose hash falls to it, from all workers, so no two threads touch the same group. The parts together are the
//! result, in order of first appearance.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups_of = @import("groups.zig");
const Part = groups_of.Part;
const stage = @import("../stage.zig");

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const plan = step.op.group;
    const s = try a.create(Group);
    errdefer a.destroy(s);
    s.* = .{
        .plan = plan,
        .schema = step.schema,
        .evaluator = evaluator,
        .lease = lease,
        .workers = &.{},
        .parts = .{ .schema = step.schema },
    };
    errdefer s.free();
    s.workers = try a.alloc(Group.Worker, workers);
    for (s.workers, 0..) |*w, n| w.* = .{ .shared = s, .n = n, .scratch = .init(a), .own = .{} };
    for (s.workers) |*w| w.own = try .init(a, plan, step.schema);
    // Without keys there is one group, even over no rows at all.
    if (plan.keys.len == 0) {
        const nothing: rows.Source = .{ .columns = &.{} };
        var h: [1]u64 = undefined;
        rows.hash(nothing, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &h, null);
        _ = try s.workers[0].own.find(nothing, 0, h[0], .{ .segment = 0, .row = 0 });
    }
    return stage.running(Group, s);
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
            if (input.len == 0) return .{};
            const s = w.shared;
            _ = w.scratch.reset(.retain_capacity);
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);

            const lanes = try a.alloc(u32, input.len);
            const groups = try a.alloc(u32, input.len);
            const hashes = try a.alloc(u64, input.len);
            var n: usize = 0;
            if (input.keep.len == 0) {
                n = input.len;
                for (lanes, 0..) |*l, row| l.* = @intCast(row);
            } else {
                for (0..input.len) |row| if (rows.valid(input.keep, row)) {
                    lanes[n] = @intCast(row);
                    n += 1;
                };
            }
            if (n == 0) return .{};

            const source: rows.Source = .{ .columns = keys };
            const indices: rows.Indices = if (input.keep.len == 0)
                .{ .range = .{ .start = 0, .len = n } }
            else
                .{ .lanes = lanes[0..n] };
            rows.hash(source, indices, .equal, hashes[0..n], null);
            const match = rows.Source.Matcher.init(.{ .set = &w.own.keys }, source, .equal);

            // No other row's position is larger, so none of them overflows either.
            _ = try input.position(lanes[n - 1]);
            for (lanes[0..n], hashes[0..n], groups[0..n]) |row, hash, *g| {
                g.* = try w.own.findMatched(&match, row, hash, .{ .segment = input.segment, .row = input.first + row });
            }
            for (s.plan.calls, w.own.totals) |call, *totals| {
                const arg: ?c.Column = if (call.arg) |program| try s.evaluator.eval(program, input, lease) else null;
                try totals.add(s.lease.allocator, groups[0..n], lanes[0..n], arg);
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
                for (s.workers) |*from| try w.done.take(&from.own, w.n, s.workers.len);
            }
            try w.done.sort();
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
        return .{ .sealed = .{ .groups = try s.parts.table(a) } };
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
        s.parts.deinit(a);
    }
};
