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
const stage = @import("../stage.zig");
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
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .init(a), .own = .init(a, &s.layout) };
    // Some more than workers, so that nobody waits long for the last one.
    s.parts.list = try a.alloc(Part, if (workers == 1) 1 else try std.math.ceilPowerOfTwo(usize, 4 * workers));
    for (s.parts.list) |*part| part.* = .init(a, &s.layout);
    if (workers > 1) {
        s.locks = try a.alloc(Group.Lock, s.parts.list.len);
        @memset(s.locks, .{});
    }
    if (plan.loop == .coded) for (s.workers) |*w| {
        w.codes = try .init(a, step.schema[0..plan.keys.len], workers, lease.bytes);
    };
    // Without keys there is one group, even over no rows at all.
    if (plan.keys.len == 0) {
        const nothing: Part.Lent = .{ .row = .{ .columns = &.{}, .lane = 0 } };
        for (s.workers) |*w| _ = try w.own.find(nothing, 0, .{ .segment = 0, .row = 0 });
    }
    return stage.running(Group, s);
}

/// The next kept rows of a tile from `from` on, at most a block of them.
fn nextBlock(input: c.Tile, from: *usize, buffer: []u32) ?[]const u32 {
    var n: usize = 0;
    if (input.keep.len == 0) {
        n = @min(buffer.len, input.len - from.*);
        for (buffer[0..n], from.*..) |*lane, row| lane.* = @intCast(row);
        from.* += n;
    } else while (from.* < input.len and n < buffer.len) : (from.* += 1) {
        buffer[n] = @intCast(from.*);
        n += @intFromBool(rows.valid(input.keep, from.*));
    }
    return if (n > 0) buffer[0..n] else null;
}

/// The same lanes for whoever is faster with a range.
fn lanesOf(input: c.Tile, lanes: []const u32) rows.Indices {
    return if (input.keep.len == 0) .{ .range = .{ .start = lanes[0], .len = lanes.len } } else .{ .lanes = lanes };
}

const Group = struct {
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
        scratch: std.heap.ArenaAllocator,
        own: Part,
        /// Whether its rows go straight to the shares, because there are too many groups to have them more than once.
        lends: bool = false,
        /// Of its own groups, from the first round of the drain on.
        shares: ?groups_of.Shares = null,
        rounds: usize = 0,
        /// Of the coded loop, until there are too many of them.
        codes: ?Codes = null,

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            if (input.len == 0) return .{};
            const s = w.shared;
            _ = w.scratch.reset(.retain_capacity);
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);
            const args = try a.alloc(?c.Column, s.plan.totals.len);
            for (args, s.plan.totals) |*arg, total| {
                arg.* = if (total.arg) |program| try s.evaluator.eval(program, input, lease) else null;
            }

            if (w.lends) return w.lend(keys, args, input, 0);

            const known = if (w.codes) |*codes| try codes.start(a, keys, input.len) else null;
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (nextBlock(input, &from, &buffer)) |lanes| {
                _ = try input.position(lanes[lanes.len - 1]); // the largest, so none of the others overflows either
                if (keys.len == 0) {
                    for (args, 0..) |arg, which| try w.own.foldInto(which, 0, lanes, arg);
                    continue;
                }
                var room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.len];
                try w.find(if (known) |*by_code| by_code else null, keys, input, lanes, groups);
                for (args, 0..) |arg, which| try w.own.fold(which, groups, lanes, arg);
                const most = @min(most_apart, s.lease.bytes / 8) / s.workers.len;
                if (known == null and s.locks.len > 0 and w.own.size() > most) {
                    try w.handOver();
                    return w.lend(keys, args, input, from);
                }
            }
            return .{};
        }

        /// From here on this worker's rows go to the shares.
        fn handOver(w: *Worker) !void {
            const s = w.shared;
            var shares = try w.own.share(s.lease.allocator, s.locks.len);
            defer shares.deinit(s.lease.allocator);
            for (s.locks, s.parts.list, 0..) |*lock, *part, n| {
                lock.mutex.lockUncancelable(io);
                defer lock.mutex.unlock(io);
                try part.takeAll(&w.own, shares.of(n));
            }
            w.own.deinit();
            if (w.codes) |*codes| codes.deinit();
            w.codes = null;
            w.lends = true;
        }

        /// Sort the rows from `first` on by share, and add each share's to its groups while no other worker does.
        fn lend(w: *Worker, keys: []const c.Column, args: []const ?c.Column, input: c.Tile, first: usize) !c.Reply {
            const s = w.shared;
            const a = w.scratch.allocator();
            const lanes = try a.alloc(u32, @min(input.len, at_once));
            const hashes = try a.alloc(u64, lanes.len);
            const sorted_lanes = try a.alloc(u32, lanes.len);
            const sorted_hashes = try a.alloc(u64, lanes.len);
            const ends = try a.alloc(u32, s.locks.len);
            const waiting = try a.alloc(u32, s.locks.len);
            var from = first;
            while (nextBlock(input, &from, lanes)) |some| {
                _ = try input.position(some[some.len - 1]);
                rows.hash(.{ .columns = keys }, lanesOf(input, some), .equal, hashes[0..some.len], null);
                @memset(ends, 0);
                for (hashes[0..some.len]) |hash| ends[Part.shareOf(hash, ends.len)] += 1;
                var begin: u32 = 0;
                for (ends) |*end| {
                    const n = end.*;
                    end.* = begin; // which moves to the end while the share fills
                    begin += n;
                }
                for (some, hashes[0..some.len]) |lane, hash| {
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
                        try s.addTo(share, keys, args, input, its_lanes, sorted_hashes[its_first..ends[share]]);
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
            known: ?*const Codes.Known,
            keys: []const c.Column,
            input: c.Tile,
            lanes: []const u32,
            groups: []u32,
        ) !void {
            if (w.codes) |*codes| if (known) |by_code| {
                if (try codes.findAll(by_code, &w.own, keys, input, lanes, groups)) return;
                codes.deinit();
                w.codes = null;
            };
            var room: [rows.block]u64 = undefined;
            const hashes = room[0..lanes.len];
            rows.hash(.{ .columns = keys }, lanesOf(input, lanes), .equal, hashes, null);
            try w.own.findAll(keys, input, lanes, hashes, groups);
        }

        fn free(w: *Worker) void {
            _ = w.scratch.reset(.free_all);
            if (w.codes) |*codes| codes.deinit();
            w.codes = null;
            if (w.shares) |*shares| shares.deinit(w.shared.lease.allocator);
            w.shares = null;
            w.own.deinit();
        }

        /// Called once every worker has seen its last tile. Each round needs all of the one before it.
        pub fn drain(w: *Worker) !c.Reply {
            const s = w.shared;
            const a = s.lease.allocator;
            const shares = s.parts.list;
            defer w.rounds += 1;
            switch (w.rounds) {
                0 => {
                    w.scratch.deinit();
                    w.scratch = .init(a);
                    if (w.codes) |*codes| codes.deinit();
                    w.codes = null;
                    if (shares.len == 1)
                        std.mem.swap(Part, &w.own, &shares[0])
                    else
                        w.shares = try w.own.share(a, shares.len);
                    return .{ .flow = .more };
                },
                1 => {
                    while (Group.next(&s.taken, shares.len)) |n| {
                        const part = &shares[n];
                        for (s.workers) |*from| if (from.shares) |own| try part.takeAll(&from.own, own.of(n));
                        try part.finish();
                        if (s.finished.fetchAdd(1, .acq_rel) + 1 == shares.len) try s.parts.count(a);
                    }
                    return .{ .flow = .more };
                },
                else => {
                    while (Group.next(&s.numbered, shares.len)) |n| try s.parts.number(a, n, shares.len);
                    return .{};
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
        keys: []const c.Column,
        args: []const ?c.Column,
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
            try part.findAll(keys, input, lanes[from..to], hashes[from..to], groups);
            for (args, 0..) |arg, which| try part.fold(which, groups, lanes[from..to], arg);
        }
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
