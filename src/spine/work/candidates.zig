//! Which keys can be among the largest counts? Answered without looking at most of them.
//!
//! For every dictionary the rows are counted by code, and only the texts of the largest counts are kept. What is left
//! out had at most `missed` rows there. So a key that was never kept has at most the sum of all `missed`, and if
//! enough kept keys are sure of more than that, none of those left out can take their place. Which of the kept ones
//! win is for a second, exact count. If they are not sure of more, that is no proof, and another plan takes over.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups = @import("groups.zig");
const Codes = @import("block.zig").Codes;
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
    for (s.workers) |*w| w.* = .{
        .shared = s,
        .scratch = .of(a, lease.bytes, workers),
        .kept = .init(a, &s.layout),
        .of_dictionary = .of(a, lease.bytes, workers),
    };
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
        /// The rows by code, until the last tile with that dictionary is through.
        counted: ?Counted = null,
        /// What `counted` is made of.
        of_dictionary: Scratch,

        const Counted = struct {
            at: c.Position,
            /// Names the dictionary within the segment. Without a name it ends with its tile.
            id: ?u64,
            texts: []const c.Text,
            hashes: []const u64,
            counts: []u64,
            nulls: u64 = 0,
        };

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const lease: c.Lease = .{ .allocator = w.scratch.allocator(), .bytes = s.lease.bytes };
            const key = Codes.of(try s.evaluator.eval(s.plan.keys[0], input, lease)) orelse return no_proof;
            const dictionary = key.dictionary;
            const at: c.Position = .{ .segment = input.segment, .row = input.first };
            if (w.counted) |last| if (last.at.segment != at.segment or last.id != dictionary.id) try w.settle();
            if (w.counted == null and !try w.begin(dictionary, at)) return no_proof;
            const counted = &w.counted.?;
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &buffer)) |lanes| switch (key.block(lanes)) {
                .all => |all| for (all.each) |code| {
                    counted.counts[code] += 1;
                },
                .some => |some| for (0..lanes.each.len) |i| {
                    if (some.at(i)) |code| counted.counts[code] += 1 else counted.nulls += 1;
                },
            };
            if (dictionary.id == null) try w.settle();
            return .{};
        }

        pub fn endSegment(w: *Worker, _: u64, _: ?c.Rest) !Reply {
            try w.settle();
            return .{};
        }

        /// False if a text has two codes, which would have its rows split between them. Two texts with one hash look
        /// the same here, which costs a proof but never makes one.
        fn begin(w: *Worker, dictionary: c.Dictionary, at: c.Position) !bool {
            w.of_dictionary.clear();
            const a = w.of_dictionary.allocator();
            const values = dictionary.values.bytes;
            // The winners' texts are read after the last tile, when the reader may have let go of them.
            const texts = if (dictionary.id == null) values else try owned(a, values);
            const hashes = try a.alloc(u64, values.len);
            rows.hashValues(.{ .bytes = texts }, hashes);
            var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
            try seen.ensureTotalCapacity(w.scratch.allocator(), @intCast(hashes.len));
            for (hashes) |hash| {
                if (seen.getOrPutAssumeCapacity(hash).found_existing) return false;
            }
            const counts = try a.alloc(u64, hashes.len);
            @memset(counts, 0);
            w.counted = .{ .at = at, .id = dictionary.id, .texts = texts, .hashes = hashes, .counts = counts };
            return true;
        }

        /// Keep the texts of the largest counts, now that no more rows come with these codes.
        fn settle(w: *Worker) !void {
            const counted = w.counted orelse return;
            w.counted = null;
            const counts = counted.counts;
            const order = try w.scratch.allocator().alloc(u32, counts.len);
            for (order, 0..) |*code, i| code.* = @intCast(i);
            std.mem.sortUnstable(u32, order, counts, more);
            // The order of candidates is of no use to anyone, so all that are kept here begin at the same place.
            const at = counted.at;
            const texts: [1]c.Column = .{.{ .data = .{ .bytes = counted.texts } }};
            // Some more than are wanted: a key can be large in all without being among the largest everywhere.
            const room = @min(order.len, w.shared.plan.loop.candidates *| 4 +| 64);
            for (order[0..room]) |code|
                if (counts[code] > 0) try w.keep(&texts, code, counted.hashes[code], counts[code], at);
            if (room < order.len) w.missed += counts[order[room]];
            if (counted.nulls > 0) {
                const absent: [1]c.Column = .{.{ .valid = &.{0}, .data = .{ .bytes = &.{""} } }};
                try w.keep(&absent, 0, rows.hashOfNull(), counted.nulls, at);
            }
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
            std.debug.assert(w.counted == null); // every segment has ended
            missed += w.missed;
            for (0..w.kept.len()) |group| _ = try all.take(&w.kept, group);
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
            w.of_dictionary.deinit();
            w.kept.deinit();
        }
        a.free(s.workers);
        s.kept.deinit(a);
        s.layout.deinit(a);
    }
};

const no_proof: Candidates.Reply = .{ .flow = .{ .not_proven = .proof } };

fn owned(a: std.mem.Allocator, values: []const c.Text) ![]const c.Text {
    var len: usize = 0;
    for (values) |value| len += value.len;
    const bytes = try a.alloc(u8, len);
    const texts = try a.alloc(c.Text, values.len);
    var at: usize = 0;
    for (texts, values) |*text, value| {
        text.* = bytes[at..][0..value.len];
        @memcpy(bytes[at..][0..value.len], value);
        at += value.len;
    }
    return texts;
}

fn more(counts: []const u64, a: u32, b: u32) bool {
    return counts[a] > counts[b];
}
