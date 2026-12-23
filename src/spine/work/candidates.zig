//! Which keys can be among the largest counts? Answered without looking at most of them.
//!
//! In every tile the rows are counted by dictionary code, and only the texts of the largest counts are kept. What is
//! left out had at most `missed` rows there. So a key that was never kept has at most the sum of all `missed`, and if
//! enough kept keys are sure of more than that, none of those left out can take their place. Which of the kept ones
//! win is for a second, exact count. If they are not sure of more, that is no proof, and another plan takes over.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups = @import("groups.zig");
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Candidates);
    errdefer a.destroy(s);
    s.* = .{
        .plan = step.op.group,
        .evaluator = evaluator,
        .lease = lease,
        .layout = try .init(a, step.schema[0..1], step.op.group.totals, step.op.group.answers, false),
        .workers = &.{},
        .kept = .{ .schema = step.schema },
    };
    errdefer s.free();
    s.workers = try a.alloc(Candidates.Worker, workers);
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers), .kept = .init(a, &s.layout) };
    s.kept.list = try a.alloc(groups.Part, 1);
    s.kept.list[0] = .init(a, &s.layout);
    return stage.running(Candidates, s);
}

const Candidates = struct {
    const Reply = stage.Reply(@This());
    plan: c.GroupPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    /// The text, then its count.
    layout: groups.Layout,
    workers: []Worker,
    /// The kept keys of all workers, with the rows that are sure to be theirs.
    kept: groups.Parts,

    pub const Worker = struct {
        shared: *Candidates,
        scratch: Scratch,
        kept: groups.Part,
        /// At most this many rows of any one key were left out.
        missed: u64 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const key = try s.evaluator.eval(s.plan.keys[0], input, .{ .allocator = a, .bytes = s.lease.bytes });
            if (key.data != .dictionary) return no_proof;
            const texts: [1]c.Column = .{.{ .data = .{ .bytes = key.data.dictionary.values.bytes } }};

            // A text with two codes would have its rows split between them. Two texts with one hash look the same
            // here, which costs a proof but never makes one.
            const hashes = try a.alloc(u64, texts[0].data.bytes.len);
            rows.hash(.{ .columns = &texts }, .{ .range = .{ .start = 0, .len = hashes.len } }, .equal, hashes, null);
            var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
            try seen.ensureTotalCapacity(a, @intCast(hashes.len));
            for (hashes) |hash| {
                if (seen.getOrPutAssumeCapacity(hash).found_existing) return no_proof;
            }

            const counts = try a.alloc(u64, hashes.len);
            @memset(counts, 0);
            var nulls: u64 = 0;
            for (0..input.len) |row| if (rows.valid(input.keep, row)) {
                if (rows.valid(key.valid, row)) counts[key.data.dictionary.codes[row]] += 1 else nulls += 1;
            };

            const order = try a.alloc(u32, counts.len);
            for (order, 0..) |*code, i| code.* = @intCast(i);
            std.mem.sortUnstable(u32, order, counts, more);
            // The order of candidates is of no use to anyone, so all that a tile keeps begin where it does.
            const at: c.Position = .{ .segment = input.segment, .row = input.first };
            // Some more than are wanted: a key can be large in all without being among the largest everywhere.
            const room = @min(order.len, s.plan.loop.candidates *| 4 +| 64);
            for (order[0..room]) |code|
                if (counts[code] > 0) try w.keep(&texts, code, hashes[code], counts[code], at);
            if (room < order.len) w.missed += counts[order[room]];
            if (nulls > 0) {
                const absent: [1]c.Column = .{.{ .valid = &.{0}, .data = .{ .bytes = &.{""} } }};
                var h: [1]u64 = undefined;
                rows.hash(.{ .columns = &absent }, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &h, null);
                try w.keep(&absent, 0, h[0], nulls, at);
            }
            return .{};
        }

        fn keep(w: *Worker, key: []const c.Column, lane: usize, hash: u64, count: u64, at: c.Position) !void {
            const group = try w.kept.find(.{ .row = .{ .columns = key, .lane = lane } }, hash, at);
            w.kept.total(.count, 0, group).n += count;
        }
    };

    pub fn seal(s: *Candidates) !c.Outcome {
        const all = &s.kept.list[0];
        var missed: u64 = 0;
        for (s.workers) |*w| {
            missed += w.missed;
            for (0..w.kept.len()) |group| try all.take(&w.kept, group);
        }
        if (missed > 0) {
            const wanted = s.plan.loop.candidates;
            const sure = try s.lease.allocator.alloc(u64, all.len());
            defer s.lease.allocator.free(sure);
            for (sure, 0..) |*n, group| n.* = all.total(.count, 0, group).n;
            std.mem.sortUnstable(u64, sure, {}, std.sort.desc(u64));
            if (sure.len < wanted or sure[wanted - 1] <= missed) return .{ .not_proven = .proof };
        }
        try all.finish();
        try s.kept.count(s.lease.allocator);
        try s.kept.number(s.lease.allocator, 0, 1);
        return .{ .sealed = .{ .groups = s.kept.table() } };
    }

    pub fn deinit(s: *Candidates) void {
        s.free();
        s.lease.allocator.destroy(s);
    }

    fn free(s: *Candidates) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| {
            w.scratch.deinit();
            w.kept.deinit();
        }
        a.free(s.workers);
        s.kept.deinit(a);
        s.layout.deinit(a);
    }
};

const no_proof: Candidates.Reply = .{ .flow = .{ .not_proven = .proof } };

fn more(counts: []const u64, a: u32, b: u32) bool {
    return counts[a] > counts[b];
}
