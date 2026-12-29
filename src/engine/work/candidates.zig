//! Which keys can be among the largest counts? Answered without looking at most of them.
//!
//! For every dictionary the rows are counted by code, and only the values of the largest counts are kept. What is left
//! out had at most `missed` rows there. So a key that was never kept has at most the sum of all `missed`, and if
//! enough kept keys are sure of more than that, none of those left out can take their place. Which of the kept ones
//! win is for a second, exact count. If they are not sure of more, that is no proof, and another plan takes over.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups = @import("group_table.zig");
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
    pub const can_run_ahead = true;
    plan: c.GroupPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    /// The value, then its count.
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
            values: c.Plain,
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

        /// False if a value has two codes, which would have its rows split between them. Two values with one hash look
        /// the same here, which costs a proof but never makes one.
        fn begin(w: *Worker, dictionary: c.Dictionary, at: c.Position) !bool {
            w.of_dictionary.clear();
            const a = w.of_dictionary.allocator();
            // The winners' values are read after the last tile, when the reader may have let go of them.
            const values = if (dictionary.id == null) dictionary.values else try owned(a, dictionary.values);
            const hashes = try a.alloc(u64, switch (values) {
                inline else => |all| all.len,
            });
            rows.hashValues(values, hashes);
            var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
            try seen.ensureTotalCapacity(w.scratch.allocator(), @intCast(hashes.len));
            for (hashes) |hash| {
                if (seen.getOrPutAssumeCapacity(hash).found_existing) return false;
            }
            const counts = try a.alloc(u64, hashes.len);
            @memset(counts, 0);
            w.counted = .{ .at = at, .id = dictionary.id, .values = values, .hashes = hashes, .counts = counts };
            return true;
        }

        /// Keep the values of the largest counts, now that no more rows come with these codes.
        fn settle(w: *Worker) !void {
            const counted = w.counted orelse return;
            w.counted = null;
            const counts = counted.counts;
            const order = try w.scratch.allocator().alloc(u32, counts.len);
            for (order, 0..) |*code, i| code.* = @intCast(i);
            std.mem.sortUnstable(u32, order, counts, more);
            // The order of candidates is of no use to anyone, so all that are kept here begin at the same place.
            const at = counted.at;
            const values: [1]c.Column, const absent: [1]c.Column = switch (counted.values) {
                inline else => |all, lane| .{
                    .{.{ .data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), all) }},
                    .{.{ .valid = &.{0}, .data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), &.{std.mem.zeroes(@TypeOf(all[0]))}) }},
                },
            };
            // Some more than are wanted: a key can be large in all without being among the largest everywhere. Numbers
            // take so little room that all of them are kept, and then there is always a proof.
            const room = if (counted.values == .bytes) @min(order.len, w.shared.plan.loop.candidates *| 4 +| 64) else order.len;
            for (order[0..room]) |code|
                if (counts[code] > 0) try w.keep(&values, code, counted.hashes[code], counts[code], at);
            if (room < order.len) w.missed += counts[order[room]];
            if (counted.nulls > 0) try w.keep(&absent, 0, rows.hashOfNull(), counted.nulls, at);
        }

        fn keep(w: *Worker, key: []const c.Column, lane: u32, hash: u64, count: u64, at: c.Position) !void {
            const group = try w.kept.findOne(key, lane, hash, at);
            w.kept.total(.count, 0, group).n += count;
        }
    };

    pub fn seal(s: *Candidates) !c.Outcome {
        const a = s.lease.allocator;
        var all: groups.Part = .init(a, &s.layout);
        defer all.deinit();
        var missed: u64 = 0;
        for (s.workers) |*w| {
            std.debug.assert(w.counted == null); // every segment has ended
            missed += w.missed;
            try all.takeRange(&w.kept, 0, w.kept.len());
        }
        const wanted = s.plan.loop.candidates;
        const sure = try a.alloc(u64, all.len());
        defer a.free(sure);
        for (sure, 0..) |*n, group| n.* = all.total(.count, 0, group).n;
        std.mem.sortUnstable(u64, sure, {}, std.sort.desc(u64));
        const least = if (wanted == 0 or sure.len < wanted) 0 else sure[wanted - 1];
        if (missed > 0 and least <= missed) return .{ .not_proven = .proof };
        // Whoever has fewer rows than that, with all that were missed, isn't among them either.
        const kept = &s.kept.list[0];
        for (0..all.len()) |group| if (all.total(.count, 0, group).n +| missed >= least) try kept.takeRange(&all, group, group + 1);
        try kept.finish();
        try s.kept.numberAll(s.lease.allocator);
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

fn owned(a: std.mem.Allocator, all: c.Plain) !c.Plain {
    const values = switch (all) {
        .bytes => |texts| texts,
        inline else => |numbers, lane| return @unionInit(c.Plain, @tagName(lane), try a.dupe(@TypeOf(numbers[0]), numbers)),
    };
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
    return .{ .bytes = texts };
}

fn more(counts: []const u64, a: u32, b: u32) bool {
    return counts[a] > counts[b];
}
