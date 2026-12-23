//! GROUP BY with any keys and any number of groups.
//!
//! A tile goes through in blocks of rows: first the group of each row, then one aggregate after the other. How the
//! groups are found is all that differs between the loops: by the keys, or by their codes (`group_coded.zig`).
//!
//! Every worker keeps groups of its own while the input comes in. In the drain they are put together share by share, a
//! share being the groups whose hash begins with the same bits: first each worker sorts its groups by share, then each
//! takes one share after the other, from all workers. So no two threads touch the same group. The shares together are
//! the result, in order of first appearance.
//!
//! With many groups that would be as many copies of each as there are workers, and none of them in a cache. Then the
//! workers have the shares in common from the start: each sorts its rows by share and adds them where nobody else is.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups_of = @import("groups.zig");
const Codes = @import("group_coded.zig").Codes;
const Part = groups_of.Part;
const mark = @import("../shapes.zig").mark;
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const io = std.Io.Threaded.global_single_threaded.io();

/// How much memory all workers' own groups may take. More than that doesn't stay in a cache that they have in common.
/// It is also no more than an eighth of the memory, since each group is in it up to once for every worker.
const most_apart = 32 << 20;
/// How many rows are sorted by share at once.
const at_once = 64 << 10;

pub fn start(
    step: c.Step,
    _: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    const a = lease.allocator;
    const plan = step.op.group;
    const s = try a.create(Group);
    errdefer a.destroy(s);
    s.* = .{
        .plan = plan,
        .evaluator = evaluator,
        .lease = lease,
        .layout = try .init(a, step.schema[0..plan.keys.len], plan.totals, plan.answers, plan.loop == .coded),
        .workers = &.{},
        .parts = .{ .schema = step.schema },
    };
    errdefer s.free();
    s.workers = try a.alloc(Group.Worker, workers);
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers), .own = .init(a, &s.layout) };
    // Some more than workers, so that nobody waits long for the last one.
    s.parts.list = try a.alloc(Part, if (workers == 1) 1 else try std.math.ceilPowerOfTwo(usize, 4 * workers));
    for (s.parts.list) |*part| part.* = .init(a, &s.layout);
    if (workers > 1) {
        s.locks = try a.alloc(Group.Lock, s.parts.list.len);
        @memset(s.locks, .{});
    }
    if (plan.loop == .coded) for (s.workers) |*w| {
        w.codes = try .init(a, step.schema[0..plan.keys.len], workers, lease.bytes);
        w.codes.?.only_counts = plan.keys.len == 1 and for (plan.totals) |total| {
            if (total.keep != .count or total.arg != null or total.filter != null) break false;
        } else true;
    };
    // Without keys there is one group, even over no rows at all.
    if (plan.keys.len == 0) {
        const nothing: Part.Lent = .{ .row = .{ .columns = &.{}, .lane = 0 } };
        for (s.workers) |*w| _ = try w.own.find(nothing, 0, .{ .segment = 0, .row = 0 });
    }
    return stage.running(Group, s);
}

const Group = struct {
    const Reply = stage.Reply(@This());
    plan: c.GroupPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    layout: groups_of.Layout,
    workers: []Worker,
    /// The finished groups, a part for each share.
    parts: groups_of.Parts,
    /// By share, for as long as the input comes in. None with one worker.
    locks: []Lock = &.{},
    /// Of the drain: how many shares, and then how many pieces of the result, some worker has begun with.
    taken: std.atomic.Value(usize) = .init(0),
    finished: std.atomic.Value(usize) = .init(0),
    numbered: std.atomic.Value(usize) = .init(0),

    /// Apart, so that a worker who takes one doesn't slow down who holds another.
    const Lock = struct { mutex: std.Io.Mutex align(std.atomic.cache_line) = .init };

    pub const Worker = struct {
        shared: *Group,
        scratch: Scratch,
        own: Part,
        /// Whether its rows go straight to the shares, because there are too many groups to have them more than once.
        lends: bool = false,
        /// Of its own groups, from the first round of the drain on.
        shares: ?groups_of.Shares = null,
        rounds: usize = 0,
        /// Of the coded loop, until there are too many of them.
        codes: ?Codes = null,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            if (input.len == 0) return .{};
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);

            // Evaluate per-total FILTER masks (deduplicated by ProgramId) and mask `arg` evaluation so filtered-out
            // rows never trigger expression errors (e.g. `SUM(1 / x) FILTER (WHERE x != 0)`).
            const has_filters = for (s.plan.totals) |total| {
                if (total.filter != null) break true;
            } else false;
            const filter_keeps: [][]const u64 = if (has_filters) try a.alloc([]const u64, s.plan.totals.len) else &.{};
            const filter_any: []bool = if (has_filters) try a.alloc(bool, s.plan.totals.len) else &.{};
            if (has_filters) {
                for (s.plan.totals, 0..) |total, i| {
                    const fprog = total.filter orelse {
                        filter_keeps[i] = &.{};
                        filter_any[i] = true;
                        continue;
                    };
                    if (findEarlierFilter(s.plan.totals[0..i], fprog)) |prev| {
                        filter_keeps[i] = filter_keeps[prev];
                        filter_any[i] = filter_any[prev];
                        continue;
                    }
                    const fcol = try s.evaluator.eval(fprog, input, lease);
                    const words = try a.alloc(u64, (input.len + 63) / 64);
                    @memset(words, 0);
                    var any = false;
                    const vals: rows.Values(bool) = .of(fcol);
                    switch (vals) {
                        inline else => |from| for (0..input.len) |row| {
                            if (rows.valid(input.keep, row) and rows.valid(from.valid, row) and from.at(row)) {
                                words[row >> 6] |= @as(u64, 1) << @truncate(row);
                                any = true;
                            }
                        },
                    }
                    filter_keeps[i] = words;
                    filter_any[i] = any;
                }
            }

            const args = try a.alloc(?c.Column, s.plan.totals.len);
            for (args, s.plan.totals, 0..) |*arg, total, i| {
                const program = total.arg orelse {
                    arg.* = null;
                    continue;
                };
                if (has_filters and !filter_any[i]) {
                    arg.* = null;
                    continue;
                }
                if (findEarlierArg(s.plan.totals[0..i], program, total.filter)) |prev| {
                    arg.* = args[prev];
                    continue;
                }
                var eval_tile = input;
                if (has_filters and filter_keeps[i].len > 0) eval_tile.keep = filter_keeps[i];
                arg.* = try s.evaluator.eval(program, eval_tile, lease);
            }

            const by_code = if (w.codes) |*codes| try codes.start(&w.own, keys, input) else false;
            if (w.lends) return w.lend(by_code, keys, args, filter_keeps, input, 0);
            const counted = by_code and w.codes.?.only_counts;
            if (counted) mark(.group_counted);
            const left = if (counted)
                try w.codes.?.countKnown(a, keys[0], input) orelse return .{}
            else
                input;

            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(left, &from, &buffer)) |lanes| {
                _ = try left.position(lanes.each[lanes.each.len - 1]); // the largest, so none of the others overflows either
                if (keys.len == 0) {
                    try s.foldBlock(&w.own, null, lanes, args, filter_keeps);
                    const most = @min(most_apart, s.lease.bytes / 8) / s.workers.len;
                    if (s.locks.len > 0 and w.own.size() > most) {
                        try w.handOver();
                        return w.lend(false, keys, args, filter_keeps, left, from);
                    }
                    continue;
                }
                var room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.each.len];
                try w.find(by_code, keys, left, lanes, groups);
                try s.foldBlock(&w.own, groups, lanes, args, filter_keeps);
                const most = @min(most_apart, s.lease.bytes / 8) / s.workers.len;
                if ((!by_code or keys.len == 1) and s.locks.len > 0 and w.own.size() > most) {
                    try w.handOver();
                    const still = if (w.codes) |*codes| try codes.start(&w.own, keys, left) else false;
                    return w.lend(still, keys, args, filter_keeps, left, from);
                }
            }
            return .{};
        }

        /// From here on this worker's rows go to the shares.
        fn handOver(w: *Worker) !void {
            const s = w.shared;
            mark(.group_hands_over);
            if (w.codes) |*codes| codes.settle(&w.own);
            var shares = try w.own.share(s.lease.allocator, s.locks.len);
            defer shares.deinit(s.lease.allocator);
            for (s.locks, s.parts.list, 0..) |*lock, *part, n| {
                lock.mutex.lockUncancelable(io);
                defer lock.mutex.unlock(io);
                try part.takeAll(&w.own, shares.of(n));
            }
            w.own.deinit();
            if (w.codes) |*codes| if (!codes.share()) {
                codes.deinit();
                w.codes = null;
            };
            w.lends = true;
        }

        /// Sort the rows from `first` on by share, and add each share's to its groups while no other worker does.
        fn lend(
            w: *Worker,
            by_code: bool,
            keys: []const c.Column,
            args: []const ?c.Column,
            filter_keeps: []const []const u64,
            input: c.Tile,
            first: usize,
        ) !Reply {
            const s = w.shared;
            if (keys.len == 0) {
                var from = first;
                var buffer: [rows.block]u32 = undefined;
                while (rows.nextBlock(input, &from, &buffer)) |some| {
                    const lock = &s.locks[0].mutex;
                    lock.lockUncancelable(io);
                    defer lock.unlock(io);
                    try s.foldBlock(&s.parts.list[0], null, some, args, filter_keeps);
                }
                return .{};
            }
            const codes = if (by_code) &w.codes.? else null;
            const a = w.scratch.allocator();
            const lanes = try a.alloc(u32, @min(input.len, at_once));
            const hashes = try a.alloc(u64, lanes.len);
            const sorted_lanes = try a.alloc(u32, lanes.len);
            const sorted_hashes = try a.alloc(u64, lanes.len);
            const ends = try a.alloc(u32, s.locks.len);
            const waiting = try a.alloc(u32, s.locks.len);
            var from = first;
            while (rows.nextBlock(input, &from, lanes)) |some| {
                _ = try input.position(some.each[some.each.len - 1]);
                const theirs = hashes[0..some.each.len];
                if (codes) |known|
                    known.hashAll(keys[0], some, theirs)
                else
                    rows.hash(.{ .columns = keys }, some.indices(), .equal, theirs, null);
                @memset(ends, 0);
                for (theirs) |hash| ends[Part.shareOf(hash, ends.len)] += 1;
                var begin: u32 = 0;
                for (ends) |*end| {
                    const n = end.*;
                    end.* = begin; // which moves to the end while the share fills
                    begin += n;
                }
                for (some.each, theirs) |lane, hash| {
                    const end = &ends[Part.shareOf(hash, ends.len)];
                    sorted_lanes[end.*] = lane;
                    sorted_hashes[end.*] = hash;
                    end.* += 1;
                }
                for (waiting, 0..) |*share, n| share.* = @intCast(n);
                var left = waiting;
                while (left.len > 0) {
                    // First those that are free. If none is, wait for one.
                    var n: usize = 0;
                    for (left) |share| {
                        const lock = &s.locks[share].mutex;
                        if (!lock.tryLock()) {
                            left[n] = share;
                            n += 1;
                            continue;
                        }
                        defer lock.unlock(io);
                        const its_first = if (share == 0) 0 else ends[share - 1];
                        const its_lanes = sorted_lanes[its_first..ends[share]];
                        const its_hashes = sorted_hashes[its_first..ends[share]];
                        try s.addTo(share, codes, keys, args, filter_keeps, input, its_lanes, its_hashes);
                    }
                    if (n == left.len) {
                        const lock = &s.locks[left[0]].mutex;
                        lock.lockUncancelable(io);
                        lock.unlock(io);
                    }
                    left = left[0..n];
                }
            }
            return .{};
        }

        fn find(
            w: *Worker,
            by_code: bool,
            keys: []const c.Column,
            input: c.Tile,
            lanes: rows.Lanes,
            groups: []u32,
        ) !void {
            if (by_code) if (w.codes) |*codes| {
                if (try codes.findAll(&w.own, keys, input, lanes, groups))
                    return mark(if (keys.len == 1) .group_by_code else .group_by_grid);
                codes.deinit();
                w.codes = null;
            };
            mark(.group_by_key);
            var room: [rows.block]u64 = undefined;
            const hashes = room[0..lanes.each.len];
            rows.hash(.{ .columns = keys }, lanes.indices(), .equal, hashes, null);
            try w.own.findAll(keys, input, lanes, hashes, groups);
        }

        fn free(w: *Worker) void {
            w.scratch.release();
            if (w.codes) |*codes| codes.deinit();
            w.codes = null;
            if (w.shares) |*shares| shares.deinit(w.shared.lease.allocator);
            w.shares = null;
            w.own.deinit();
        }

        /// Called once every worker has seen its last tile. Each round needs all of the one before it.
        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            const a = s.lease.allocator;
            const shares = s.parts.list;
            defer w.rounds += 1;
            switch (w.rounds) {
                0 => {
                    w.scratch.release();
                    if (w.codes) |*codes| {
                        codes.settle(&w.own);
                        codes.deinit();
                    }
                    w.codes = null;
                    if (shares.len == 1)
                        std.mem.swap(Part, &w.own, &shares[0])
                    else
                        w.shares = try w.own.share(a, shares.len);
                    return .again;
                },
                1 => {
                    while (Group.next(&s.taken, shares.len)) |n| {
                        const part = &shares[n];
                        for (s.workers) |*from| if (from.shares) |own| try part.takeAll(&from.own, own.of(n));
                        try part.finish();
                        if (s.finished.fetchAdd(1, .acq_rel) + 1 == shares.len) try s.parts.count(a);
                    }
                    return .again;
                },
                else => {
                    while (Group.next(&s.numbered, shares.len)) |n| try s.parts.number(a, n, shares.len);
                    return .done;
                },
            }
        }
    };

    fn next(of: *std.atomic.Value(usize), end: usize) ?usize {
        const n = of.fetchAdd(1, .monotonic);
        return if (n < end) n else null;
    }

    /// Add rows whose keys all belong to one share. Only for who has its lock.
    fn addTo(
        s: *Group,
        share: usize,
        codes: ?*Codes,
        keys: []const c.Column,
        args: []const ?c.Column,
        filter_keeps: []const []const u64,
        input: c.Tile,
        lanes: []const u32,
        hashes: []const u64,
    ) !void {
        const part = &s.parts.list[share];
        var from: usize = 0;
        while (from < lanes.len) : (from += rows.block) {
            const to = @min(lanes.len, from + rows.block);
            var room: [rows.block]u32 = undefined;
            const groups = room[0 .. to - from];
            const some: rows.Lanes = .of(lanes[from..to]);
            mark(if (codes == null)
                .group_shared_by_key
            else if (some.run) .group_shared_by_code else .group_shared_by_code_apart);
            // With one key there is no grid that could become too large.
            if (codes) |known|
                std.debug.assert(try known.findAll(part, keys, input, some, groups))
            else
                try part.findAll(keys, input, some, hashes[from..to], groups);
            try s.foldBlock(part, groups, some, args, filter_keeps);
        }
    }

    fn foldBlock(
        s: *const Group,
        part: *Part,
        groups: ?[]const u32,
        lanes: rows.Lanes,
        args: []const ?c.Column,
        filter_keeps: []const []const u64,
    ) !void {
        var f_lanes: [rows.block]u32 = undefined;
        var f_groups: [rows.block]u32 = undefined;
        for (args, 0..) |arg, which| {
            if (s.layout.isDistinct(which)) continue;
            const mask = if (filter_keeps.len > 0) filter_keeps[which] else &.{};
            const eff = applyMask(mask, groups, lanes, &f_groups, &f_lanes) orelse continue;
            if (eff.groups) |gs|
                try part.fold(which, gs, eff.lanes, arg)
            else
                try part.foldInto(which, 0, eff.lanes, arg);
        }
        for (s.layout.distinct, 0..) |spec, ds_idx| {
            const rep = spec.first_total;
            const mask = if (filter_keeps.len > 0) filter_keeps[rep] else &.{};
            const eff = applyMask(mask, groups, lanes, &f_groups, &f_lanes) orelse continue;
            try part.foldDistinct(ds_idx, eff.groups, eff.lanes, args[rep].?);
        }
    }

    fn applyMask(
        mask: []const u64,
        groups: ?[]const u32,
        lanes: rows.Lanes,
        group_buf: *[rows.block]u32,
        lane_buf: *[rows.block]u32,
    ) ?struct { groups: ?[]const u32, lanes: rows.Lanes } {
        if (mask.len == 0) return .{ .groups = groups, .lanes = lanes };
        var n: usize = 0;
        for (lanes.each, 0..) |lane, i| if (c.isSet(mask, lane)) {
            lane_buf[n] = lane;
            if (groups) |gs| group_buf[n] = gs[i];
            n += 1;
        };
        if (n == 0) return null;
        return .{
            .groups = if (groups != null) group_buf[0..n] else null,
            .lanes = .of(lane_buf[0..n]),
        };
    }

    fn findEarlierFilter(totals: []const c.Total, fprog: c.ProgramId) ?usize {
        for (totals, 0..) |t, i| if (t.filter == fprog) return i;
        return null;
    }

    fn findEarlierArg(totals: []const c.Total, arg: c.ProgramId, filter: ?c.ProgramId) ?usize {
        for (totals, 0..) |t, i| if (t.arg == arg and t.filter == filter) return i;
        return null;
    }

    pub fn seal(s: *Group) !c.Outcome {
        for (s.workers) |*w| w.free();
        return .{ .sealed = .{ .groups = s.parts.table() } };
    }

    pub fn deinit(s: *Group) void {
        s.free();
        s.lease.allocator.destroy(s);
    }

    fn free(s: *Group) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| w.free();
        a.free(s.workers);
        a.free(s.locks);
        s.parts.deinit(a);
        s.layout.deinit(a);
    }
};
