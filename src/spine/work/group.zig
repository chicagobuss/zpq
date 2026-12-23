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
//!
//! Groups by fewer keys can be made of groups that are there: each of those goes the way of a row, but what it brings to
//! its group are totals and not values.

const std = @import("std");
const c = @import("../contract.zig");
const distinct = @import("distinct.zig");
const hll = @import("hll.zig");
const rows = @import("rows.zig");
const groups_of = @import("groups.zig");
const Codes = @import("group_coded.zig").Codes;
const Part = groups_of.Part;
const mark = @import("../shapes.zig").mark;
const passing = @import("../passing.zig").passing;
const stage = @import("../stage.zig");
const turns_of = @import("turns.zig");
const block = @import("block.zig");
const Block = block.Block;
const Scratch = @import("../../core/scratch.zig").Scratch;
const hw = @import("../../core/hw.zig");

/// How much memory all workers' own groups may take. More than that doesn't stay in a cache that they have in common.
/// It is also no more than an eighth of the memory, since each group is in it up to once for every worker.
const most_apart = 32 << 20;
/// A worker's own cache counts as at least so large. Then all that is sized by it is limited by the memory instead in an
/// attempt with fixed sizes, and no machine refuses a query that another answers.
const least_cache = 32 << 10;
comptime {
    std.debug.assert(least_cache / 2 >= c.Lease.least_bytes / 8);
}
/// How many rows are sorted by share at once.
const at_once = 64 << 10;
/// How many groups of an earlier step a worker takes at once.
const groups_at_once = 16 << 10;
/// Where no row stands, and none comes later.
const after_all = std.math.maxInt(u64);

pub fn start(
    step: c.Step,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    return startWith(step, step.op.group, null, products, lease, workers, evaluator);
}

/// The rows of this one are the groups that an earlier step has made.
pub fn startAgain(
    step: c.Step,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    const plan = step.op.regroup;
    const groups: *const groups_of.Parts = .of(try plan.groups.from(step, products));
    const layout = groups.list[0].layout;
    const width = plan.keys.len;
    if (step.schema.len != width + plan.calls.len) return error.UnexpectedProduct;
    for (step.schema[0..width], plan.keys) |field, slot| {
        if (slot >= layout.keys.len or layout.keys[slot].lane != field.lane()) return error.UnexpectedProduct;
    }
    const answers = try lease.allocator.alloc(c.Answer, plan.calls.len);
    defer lease.allocator.free(answers); // the layout has its own
    for (answers, step.schema[width..], plan.calls) |*answer, field, slot| {
        if (slot < layout.keys.len or slot >= groups.schema.len) return error.UnexpectedProduct;
        if (groups.schema[slot].lane() != field.lane()) return error.UnexpectedProduct;
        answer.* = layout.answers[slot - layout.keys.len];
    }
    const like: c.GroupPlan = .{
        .keys = &.{}, // there is nothing to work out
        .totals = groups.totals,
        .answers = answers,
        .for_regroup = plan.for_regroup,
    };
    return startWith(step, like, .{ .groups = groups, .keys = plan.keys }, products, lease, workers, evaluator);
}

fn startWith(
    step: c.Step,
    plan: c.GroupPlan,
    finer: ?Finer,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Group);
    errdefer a.destroy(s);
    const width = if (finer) |of| of.keys.len else plan.keys.len;
    s.* = .{
        .plan = plan,
        .finer = finer,
        .evaluator = evaluator,
        .lease = lease,
        .layout = try .init(a, step.schema[0..width], plan.totals, plan.answers, plan.loop == .coded),
        .workers = &.{},
        .parts = .{ .schema = step.schema, .totals = plan.totals },
    };
    s.layout.for_regroup = plan.for_regroup;
    errdefer s.free();
    if (plan.enough) |enough| {
        // The loop for codes finds its groups by all of them.
        std.debug.assert(plan.loop != .coded);
        for (enough.once) |table| {
            if (!(try table.from(step, products)).once) break;
        } else {
            s.by = enough.keys;
            s.layout.onlyBy(enough.keys);
        }
    }
    s.workers = try a.alloc(Group.Worker, workers);
    for (s.workers, 0..) |*w, n| w.* = .{
        .shared = s,
        .n = n,
        .scratch = .of(a, lease.bytes, workers),
        .own = .init(a, &s.layout),
        .stage = if (finer == null) .sort else .regroup,
    };
    // Some more than workers, so that nobody waits long for the last one.
    s.parts.list = try a.alloc(Part, if (workers == 1) 1 else try std.math.ceilPowerOfTwo(usize, 4 * workers));
    for (s.parts.list) |*part| part.* = .init(a, &s.layout);
    if (workers > 1) {
        s.locks = try a.alloc(turns_of.Lock, s.parts.list.len);
        @memset(s.locks, .{});
    }
    if (s.layout.distinct.len > 0) {
        for (s.workers) |*w| {
            w.pairs = try a.alloc(distinct.Set, s.layout.distinct.len);
            @memset(w.pairs, .{ .own = true });
            // Values that finer groups have had come without codes.
            if (finer != null) continue;
            w.marks = try a.alloc(distinct.Marks, w.pairs.len);
            // With an eighth of the memory at most for those of all workers.
            const cache = @max(least_cache, hw.l2BytesPerWorkerOrDefault());
            const room = @min(cache / 2, lease.bytes / 8 / workers) / w.marks.len;
            @memset(w.marks, .{ .most = room });
        }
        s.pairs = try a.alloc(distinct.Shared, s.layout.distinct.len);
        @memset(s.pairs, .{});
        if (workers > 1) for (s.pairs) |*shared| try shared.init(a);
    }
    if (plan.loop == .coded) for (s.workers) |*w| {
        w.codes = try .init(a, step.schema[0..plan.keys.len], workers, lease.bytes);
        w.codes.?.only_counts = for (plan.totals) |total| {
            if (total.keep != .count or total.arg != null or total.filter != null) break false;
        } else true;
    };
    // Without keys there is one group, even over no rows at all.
    if (width == 0) {
        const nothing: Part.Lent = .{ .row = .{ .columns = &.{}, .lane = 0 } };
        for (s.workers) |*w| _ = try w.own.find(nothing, 0, .{ .segment = 0, .row = 0 });
    }
    return stage.running(Group, s);
}

/// A key of some groups that stand side by side.
const GroupCells = struct {
    of: *const Part,
    first: usize,
    column: usize,

    pub fn at(cells: GroupCells, i: usize) ?rows.Value {
        return cells.of.value(cells.column, cells.first + i);
    }
};

/// The same of groups by their names.
const NamedCells = struct {
    parts: []const Part,
    names: []const u32,
    column: usize,

    pub fn at(cells: NamedCells, i: usize) ?rows.Value {
        const name = cells.names[i];
        const n = cells.parts.len;
        return cells.parts[Part.shareIn(name, n)].value(cells.column, Part.groupIn(name, n));
    }
};

/// Groups of an earlier step, and which of their keys count here.
const Finer = struct { groups: *const groups_of.Parts, keys: []const usize };

/// What rows bring to their groups.
const Brought = union(enum) {
    values: struct {
        /// By total, as is what the values of `arg_min` and `arg_max` are chosen by. That is empty without such a total.
        args: []const ?c.Column,
        args2: []const ?c.Column,
        /// By total, the rows that its filter leaves. Empty without filters.
        keeps: []const []const u64,
        /// Where lane 0 stands.
        base: c.Position,
    },
    /// They are finer groups themselves, those from `first` on, and bring what they have come to.
    totals: struct { of: *const Part, first: usize },
    /// They are values that finer groups have had, for one DISTINCT argument.
    had: struct { which: usize, values: c.Column },
};

const Group = struct {
    const Reply = stage.Reply(@This());
    plan: c.GroupPlan,
    /// Where the groups come from if no rows do.
    finer: ?Finer,
    evaluator: c.Evaluator,
    lease: c.Lease,
    layout: groups_of.Layout,
    /// The keys that tell the groups apart, if not all are needed for that.
    by: ?[]const u32 = null,
    workers: []Worker,
    /// The finished groups, a part for each share.
    parts: groups_of.Parts,
    /// By share. None with one worker.
    locks: []turns_of.Lock = &.{},
    /// By `Layout.distinct`: the values that DISTINCT calls have got from more than one worker, or too many for one.
    pairs: []distinct.Shared = &.{},
    /// Of each stage of the drain: how many of its pieces some worker has begun with.
    begun: std.EnumArray(Stage, std.atomic.Value(usize)) = .initFill(.init(0)),
    finished: std.atomic.Value(usize) = .init(0),

    /// What the drain does, one after the other. The three in the middle are only for DISTINCT calls.
    const Stage = enum {
        /// The groups of an earlier step come in.
        regroup,
        /// And then the values that its DISTINCT calls have had.
        regroup_values,
        /// Each worker sorts its own groups by share.
        sort,
        /// Each share takes its groups from all workers.
        take,
        /// Each worker's own values go to those that all have in common.
        share,
        /// Now that each value of a group is there once, it goes to the group's totals.
        add,
        finish,
        number,
    };

    pub const Worker = struct {
        shared: *Group,
        n: usize,
        scratch: Scratch,
        own: Part,
        /// By `Layout.distinct`: the values it has seen since it last gave them to all.
        pairs: []distinct.Set = &.{},
        /// By the same, what makes most rows with few values short work. None once the groups aren't its own.
        marks: []distinct.Marks = &.{},
        /// What its own groups are called in the shares, as far as anybody had to know yet.
        names: std.ArrayList(u32) = .empty,
        /// Whether its rows go straight to the shares, because there are too many groups to have them more than once.
        lends: bool = false,
        /// Of its own groups, from the first round of the drain on.
        shares: ?groups_of.Shares = null,
        stage: Stage = .sort,
        /// Of the coded loop, until there are too many of them.
        codes: ?Codes = null,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            if (input.len == 0) return .{};
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| {
                key.* = s.evaluator.eval(program, input, lease) catch |err| {
                    return resolveTileError(s, input, lease, err);
                };
            }

            const by = if (s.by) |enough| blk: {
                const some = try a.alloc(c.Column, enough.len);
                for (some, enough) |*column, key| column.* = keys[key];
                break :blk some;
            } else keys;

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
                    const fcol = s.evaluator.eval(fprog, input, lease) catch |err| {
                        return resolveTileError(s, input, lease, err);
                    };
                    const words = try a.alloc(u64, (input.len + 63) / 64);
                    filter_any[i] = try passing(words, fcol, input);
                    filter_keeps[i] = words;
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
                arg.* = s.evaluator.eval(program, eval_tile, lease) catch |err| {
                    return resolveTileError(s, input, lease, err);
                };
            }

            const has_arg2 = for (s.plan.totals) |total| {
                if (total.arg2 != null) break true;
            } else false;
            const args2: []?c.Column = if (has_arg2) try a.alloc(?c.Column, s.plan.totals.len) else &.{};
            if (has_arg2) {
                // Promise matching today's engine (not merely an optimization): arg2 is evaluated only where FILTER holds and arg is non-NULL, so a faulting ordering expression never fires on a NULL-arg row.
                for (args2, s.plan.totals, 0..) |*arg2, total, i| {
                    const program = total.arg2 orelse {
                        arg2.* = null;
                        continue;
                    };
                    if (has_filters and !filter_any[i]) {
                        arg2.* = null;
                        continue;
                    }
                    const arg_col = args[i] orelse {
                        arg2.* = null;
                        continue;
                    };
                    if (findEarlierArg2(s.plan.totals[0..i], total.arg, program, total.filter)) |prev| {
                        arg2.* = args2[prev];
                        continue;
                    }
                    const base_keep = if (has_filters and filter_keeps[i].len > 0) filter_keeps[i] else input.keep;
                    var eval_tile = input;
                    if (arg_col.valid.len > 0) {
                        const words = try a.alloc(u64, (input.len + 63) / 64);
                        if (!intersectKeepValid(words, base_keep, arg_col.valid, input.len)) {
                            arg2.* = null;
                            continue;
                        }
                        eval_tile.keep = words;
                    } else {
                        eval_tile.keep = base_keep;
                    }
                    arg2.* = s.evaluator.eval(program, eval_tile, lease) catch |err| {
                        return resolveTileError(s, input, lease, err);
                    };
                }
            }

            for (w.marks, s.layout.distinct[0..w.marks.len]) |*marks, spec| marks.start(args[spec.first_total], input);
            if (keys.len == 0) return w.tileUngrouped(input, args, args2, filter_keeps, filter_any);
            return w.take(keys, by, .{ .values = .{
                .args = args,
                .args2 = args2,
                .keeps = filter_keeps,
                .base = .{ .segment = input.segment, .row = input.first },
            } }, input);
        }

        /// `by`: the columns that tell the groups apart, as in `Group.by`.
        fn take(w: *Worker, keys: []const c.Column, by: []const c.Column, brought: Brought, input: c.Tile) !Reply {
            const s = w.shared;
            if (w.codes) |*codes| codes.seen +|= @intCast(countBits(input.keep, &.{}, input.len));
            const by_code = if (w.codes) |*codes| try codes.start(&w.own, keys, input) else false;
            if (w.lends) return w.lend(by_code, keys, by, brought, input, 0);
            const counted = by_code and w.codes.?.only_counts;
            const left = if (counted)
                try w.codes.?.countKnown(w.scratch.allocator(), &w.own, keys, input) orelse return .{}
            else
                input;

            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(left, &from, &buffer)) |lanes| {
                _ = try left.position(lanes.each[lanes.each.len - 1]); // the largest, so none of the others overflows either
                if (keys.len == 0) {
                    try s.foldBlock(&w.own, null, lanes, brought);
                    try w.note(null, null, lanes, brought);
                    continue;
                }
                var room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.each.len];
                try w.find(by_code, keys, by, left, lanes, groups);
                try s.foldBlock(&w.own, groups, lanes, brought);
                try w.note(groups, null, lanes, brought);
                // Pairs that a grid knows cost little here, and by their shares they would have to be looked up. But in
                // the end each has to be found in its share for every worker, so not if nearly every row makes one.
                const by_grid = if (w.codes) |*codes| codes.grid.len > 0 and w.own.len() / 3 < codes.seen / 4 else false;
                const most = @min(if (by_grid) s.lease.bytes else most_apart, s.lease.bytes / 8) / s.workers.len;
                if (s.locks.len > 0 and w.own.size() > most) {
                    try w.handOver();
                    const still = if (w.codes) |*codes| try codes.start(&w.own, keys, left) else false;
                    return w.lend(still, keys, by, brought, left, from);
                }
            }
            return .{};
        }

        fn tileUngrouped(
            w: *Worker,
            input: c.Tile,
            args: []const ?c.Column,
            args2: []const ?c.Column,
            filter_keeps: []const []const u64,
            filter_any: []const bool,
        ) !Reply {
            const s = w.shared;
            var needs_lanes = w.pairs.len > 0;
            var any_fast_count = false;
            for (s.plan.totals, args, 0..) |total, arg, which| {
                if (s.layout.isDistinct(which)) continue;
                if (total.keep != .count) {
                    needs_lanes = true;
                    continue;
                }
                any_fast_count = true;
                if (filter_any.len > 0 and !filter_any[which]) continue;
                const keep = if (filter_keeps.len > 0 and filter_keeps[which].len > 0) filter_keeps[which] else input.keep;
                const valid: []const u64 = if (arg) |col| col.valid else &.{};
                w.own.total(.count, which, 0).n += countBits(keep, valid, input.len);
            }
            if (any_fast_count) mark(.group_count_bits, input.len);
            if (!needs_lanes) {
                if (lastKeptLane(input)) |last| _ = try input.position(last);
                return .{};
            }
            const brought: Brought = .{ .values = .{
                .args = args,
                .args2 = args2,
                .keeps = filter_keeps,
                .base = .{ .segment = input.segment, .row = input.first },
            } };
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &buffer)) |lanes| {
                _ = try input.position(lanes.each[lanes.each.len - 1]);
                try s.foldBlock(&w.own, null, lanes, brought);
                try w.note(null, null, lanes, brought);
            }
            return .{};
        }

        /// Take some groups of an earlier step. Where one began is said later: as a row it would come after all there are.
        fn takeGroups(w: *Worker, of: *const Part, first: usize, len: usize) !void {
            w.scratch.clear();
            const a = w.scratch.allocator();
            const slots = w.shared.finer.?.keys;
            const keys = try a.alloc(c.Column, slots.len);
            for (keys, slots) |*key, slot| {
                const cells: GroupCells = .{ .of = of, .first = first, .column = slot };
                key.* = try rows.columnFrom(a, of.layout.keys[slot].lane, len, cells, false);
            }
            mark(.group_of_groups, len);
            _ = try w.take(keys, keys, .{ .totals = .{ .of = of, .first = first } }, .{ .columns = &.{}, .len = len, .segment = after_all });
        }

        /// Take what is in one set of the values that an earlier step's DISTINCT calls have had.
        fn takeValues(w: *Worker, which: usize, set: *const distinct.Set) !void {
            const finer = w.shared.finer.?;
            const parts = finer.groups.list;
            switch (w.shared.layout.distinct[which].lane) {
                inline else => |lane| {
                    var some: distinct.Set.Some(lane) = undefined;
                    var from: usize = 0;
                    while (true) {
                        const n = set.next(lane, &from, set.places, &some);
                        if (n == 0) return;
                        w.scratch.clear();
                        const a = w.scratch.allocator();
                        const keys = try a.alloc(c.Column, finer.keys.len);
                        for (keys, finer.keys) |*key, slot| {
                            const cells: NamedCells = .{ .parts = parts, .names = some.groups[0..n], .column = slot };
                            key.* = try rows.columnFrom(a, parts[0].layout.keys[slot].lane, n, cells, false);
                        }
                        const values = try a.alloc(rows.Of(lane), n);
                        for (values, some.groups[0..n], some.hashes[0..n], some.rests[0..n]) |*value, name, hash, rest| {
                            const of = &parts[Part.shareIn(name, parts.len)];
                            const key = of.hashes.items[Part.groupIn(name, parts.len)];
                            value.* = distinct.valueOf(lane, .{ .hash = hash, .rest = rest }, key);
                        }
                        const column: c.Column = .{ .data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), values) };
                        mark(.group_of_values, n);
                        const input: c.Tile = .{ .columns = &.{}, .len = n, .segment = after_all };
                        _ = try w.take(keys, keys, .{ .had = .{ .which = which, .values = column } }, input);
                    }
                },
            }
        }

        /// From here on this worker's rows go to the shares.
        fn handOver(w: *Worker) !void {
            const s = w.shared;
            mark(.group_hands_over, w.own.len());
            if (w.codes) |*codes| codes.settle(&w.own);
            const a = s.lease.allocator;
            var shares = try w.own.share(a, s.locks.len);
            defer shares.deinit(a);
            if (w.pairs.len > 0) try w.names.resize(a, w.own.len());
            for (s.locks, 0..) |*lock, n| {
                lock.take();
                defer lock.give();
                try w.takeTo(n, w, shares.of(n));
            }
            for (w.pairs, 0..) |_, which| try w.give(which);
            w.freeMarks();
            w.own.deinit();
            w.names.clearAndFree(a);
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
            by: []const c.Column,
            brought: Brought,
            input: c.Tile,
            first: usize,
        ) !Reply {
            const s = w.shared;
            const codes = if (by_code) &w.codes.? else null;
            const a = w.scratch.allocator();
            const lanes = try a.alloc(u32, @min(input.len, at_once));
            const hashes = try a.alloc(u64, lanes.len);
            const sorted_lanes = try a.alloc(u32, lanes.len);
            const sorted_hashes = try a.alloc(u64, lanes.len);
            const groups = try a.alloc(u32, if (w.pairs.len > 0) lanes.len else 0);
            const ends = try a.alloc(u32, s.locks.len);
            const left = try a.alloc(u32, s.locks.len);
            var from = first;
            while (rows.nextBlock(input, &from, lanes)) |some| {
                _ = try input.position(some.each[some.each.len - 1]);
                const theirs = hashes[0..some.each.len];
                if (codes) |known|
                    known.hashAll(some, theirs)
                else
                    s.hashBy(by, some, theirs);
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
                for (left, w.n..) |*share, n| share.* = @intCast(n % left.len);
                var turns: turns_of.Turns = .{ .locks = s.locks, .left = left };
                while (turns.next()) |share| {
                    defer s.locks[share].give();
                    const its_first = if (share == 0) 0 else ends[share - 1];
                    const its_end = ends[share];
                    const its_groups = if (groups.len > 0) groups[its_first..its_end] else groups;
                    const its_lanes = sorted_lanes[its_first..its_end];
                    const its_hashes = sorted_hashes[its_first..its_end];
                    try s.addTo(share, codes, keys, brought, input, its_lanes, its_hashes, its_groups);
                }
                if (groups.len == 0) continue;
                for (0..left.len) |share| {
                    var at = if (share == 0) 0 else ends[share - 1];
                    while (at < ends[share]) {
                        const n = @min(rows.block, ends[share] - at);
                        defer at += n;
                        const its_hashes = sorted_hashes[at..][0..n];
                        try w.note(groups[at..][0..n], its_hashes, .of(sorted_lanes[at..][0..n]), brought);
                    }
                }
            }
            return .{};
        }

        fn find(
            w: *Worker,
            by_code: bool,
            keys: []const c.Column,
            by: []const c.Column,
            input: c.Tile,
            lanes: rows.Lanes,
            groups: []u32,
        ) !void {
            if (by_code) if (w.codes) |*codes| {
                if (try codes.findAll(&w.own, keys, input, lanes, groups))
                    return mark(if (keys.len == 1) .group_by_code else .group_by_grid, lanes.each.len);
                if (codes.no_grid) {
                    codes.deinit();
                    w.codes = null;
                }
            };
            mark(.group_by_key, lanes.each.len);
            var room: [rows.block]u64 = undefined;
            const hashes = room[0..lanes.each.len];
            w.shared.hashBy(by, lanes, hashes);
            try w.own.findAll(keys, input, lanes, hashes, groups);
        }

        /// Keep the values that DISTINCT calls get from a block of rows, each once for its group. `hashes` are those of the
        /// rows' keys, for groups that aren't this worker's own.
        fn note(
            w: *Worker,
            groups: ?[]const u32,
            hashes: ?[]const u64,
            lanes: rows.Lanes,
            brought: Brought,
        ) !void {
            for (w.shared.layout.distinct, 0..) |spec, which| {
                const arg: c.Column, const keep: []const u64 = switch (brought) {
                    .values => |of| .{
                        of.args[spec.first_total] orelse continue,
                        if (of.keeps.len > 0) of.keeps[spec.first_total] else &.{},
                    },
                    .totals => return,
                    .had => |of| if (of.which == which) .{ of.values, &.{} } else continue,
                };
                const a = w.shared.lease.allocator;
                const own_groups = which < w.marks.len and try w.marks[which].have(a, w.own.len());
                const marks = if (own_groups) &w.marks[which] else null;
                if (marks) |own| if (groups == null and keep.len == 0) switch (block.Codes.of(arg).?.block(lanes)) {
                    .all => |all| if (own.known(all.each)) {
                        mark(.distinct_marked, lanes.each.len);
                        continue;
                    },
                    .some => {},
                };
                // The lanes with a value, and for each its group and the hash of the group's key.
                var lane_room: [rows.block]u32 = undefined;
                var group_room: [rows.block]u32 = undefined;
                var key_room: [rows.block]u64 = undefined;
                var n: usize = 0;
                for (lanes.each, 0..) |lane, i| {
                    lane_room[n] = lane;
                    group_room[n] = if (groups) |of| of[i] else 0;
                    if (hashes) |of| key_room[n] = of[i];
                    n += @intFromBool(c.isSet(keep, lane) and c.isSet(arg.valid, lane));
                }
                // Those that are marked come only from the worker's own groups.
                if (marks) |own| {
                    const all = n;
                    n = own.fresh(arg.data.dictionary.codes, lane_room[0..n], group_room[0..n]);
                    mark(.distinct_marked, all - n);
                }
                if (hashes == null) for (group_room[0..n], key_room[0..n]) |group, *key| {
                    key.* = w.own.hashes.items[group];
                };
                if (n == 0) continue;
                switch (spec.lane) {
                    inline else => |lane| try w.noteAll(lane, which, arg, .of(lane_room[0..n]), group_room[0..n], key_room[0..n]),
                }
            }
        }

        fn noteAll(
            w: *Worker,
            comptime lane: c.Lane,
            which: usize,
            arg: c.Column,
            lanes: rows.Lanes,
            groups: []const u32,
            keys: []const u64,
        ) !void {
            const n = groups.len;
            var hash_room: [rows.block]u64 = undefined;
            var rest_room: [rows.block]distinct.Rest(lane) = undefined;
            const hashes = hash_room[0..n];
            const rests = rest_room[0..n];
            if (lane == .bytes) rows.hash(.{ .columns = &.{arg} }, lanes.indices(), .equal, hashes, null);
            switch (Block(rows.Of(lane)).of(arg, lanes)) {
                inline else => |from| for (hashes, rests, keys, 0..) |*hash, *rest, key, i| {
                    const to = distinct.hashed(lane, from.at(i).?, key, if (lane == .bytes) hash.* else 0);
                    hash.* = to.hash;
                    rest.* = to.rest;
                },
            }
            var at: usize = 0;
            while (true) {
                at += try w.pairs[which].add(lane, w.shared.lease.allocator, hashes[at..], groups[at..], rests[at..]);
                if (at == n) return;
                try w.give(which);
            }
        }

        /// Its own values of one DISTINCT argument go to those that all workers have in common.
        fn give(w: *Worker, which: usize) !void {
            const s = w.shared;
            const own = &w.pairs[which];
            mark(.distinct_shared, own.len);
            const a = s.lease.allocator;
            // With one worker its groups are the only share, and called there as they are here. Once it `lends`, the groups
            // of its rows are the shares'.
            const known = s.parts.list.len == 1 or w.lends;
            if (!known) try w.nameGroups();
            const names = if (known) null else w.names.items;
            switch (s.layout.distinct[which].lane) {
                inline else => |lane| try s.pairs[which].take(lane, a, own, names, w.n * distinct.Shared.count / s.workers.len),
            }
        }

        /// See to it that the shares have all of its own groups, though not yet what is in them.
        fn nameGroups(w: *Worker) !void {
            const shares = w.shared.parts.list;
            try w.names.ensureTotalCapacity(w.shared.lease.allocator, w.own.len());
            for (w.names.items.len..w.own.len()) |group| {
                const hash = w.own.hashes.items[group];
                const share = Part.shareOf(hash, shares.len);
                w.shared.locks[share].take();
                defer w.shared.locks[share].give();
                const key: Part.Lent = .{ .group = .{ .of = &w.own, .n = group } };
                const number = try shares[share].find(key, hash, w.own.positions.items[group]);
                w.names.appendAssumeCapacity(try Part.nameOf(share, shares.len, number));
            }
        }

        /// Add some groups of a worker to a share. Only for who has its lock, or in the drain has taken it.
        fn takeTo(w: *Worker, share: usize, from: *Worker, groups: []const u32) !void {
            const shares = w.shared.parts.list;
            const names: ?Part.Names = if (from.names.items.len == 0) null else //
                .{ .by_group = from.names.items, .share = share, .shares = shares.len };
            try shares[share].takeAll(&from.own, groups, names);
        }

        fn free(w: *Worker) void {
            w.freePairs();
            w.names.clearAndFree(w.shared.lease.allocator);
            w.scratch.release();
            if (w.codes) |*codes| codes.deinit();
            w.codes = null;
            if (w.shares) |*shares| shares.deinit(w.shared.lease.allocator);
            w.shares = null;
            w.own.deinit();
        }

        fn freePairs(w: *Worker) void {
            const a = w.shared.lease.allocator;
            for (w.pairs) |*set| set.deinit(a);
            a.free(w.pairs);
            w.pairs = &.{};
            w.freeMarks();
        }

        fn freeMarks(w: *Worker) void {
            const a = w.shared.lease.allocator;
            for (w.marks) |*marks| marks.deinit(a);
            a.free(w.marks);
            w.marks = &.{};
        }

        /// Called once every worker has seen its last tile. Each stage needs all of the one before it.
        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            const a = s.lease.allocator;
            const shares = s.parts.list;
            const no_values = s.pairs.len == 0;
            switch (w.stage) {
                .regroup => {
                    const parts = s.finer.?.groups.list;
                    // By a number of its own for each piece, over all parts.
                    var before: usize = 0;
                    var of: usize = 0;
                    while (s.next(.regroup, std.math.maxInt(usize))) |n| {
                        while (of < parts.len and n - before >= piecesOf(&parts[of])) : (of += 1) before += piecesOf(&parts[of]);
                        if (of == parts.len) break;
                        const first = (n - before) * groups_at_once;
                        try w.takeGroups(&parts[of], first, @min(groups_at_once, parts[of].len() - first));
                    }
                    w.stage = if (no_values) .sort else .regroup_values;
                },
                .regroup_values => {
                    const each = distinct.Shared.count;
                    const all = s.finer.?.groups.values;
                    while (s.next(.regroup_values, all.len * each)) |n| {
                        const sets = all[n / each].sets;
                        if (sets.len > 0) try w.takeValues(n / each, &sets[n % each]);
                    }
                    w.stage = .sort;
                },
                .sort => {
                    w.scratch.release();
                    w.freeMarks();
                    if (w.codes) |*codes| {
                        codes.settle(&w.own);
                        codes.deinit();
                    }
                    w.codes = null;
                    if (shares.len == 1) {
                        std.mem.swap(Part, &w.own, &shares[0]);
                        w.stage = if (no_values) .finish else .share;
                        return .again;
                    }
                    w.shares = try w.own.share(a, shares.len);
                    if (!no_values) try w.names.resize(a, w.own.len());
                    w.stage = .take;
                },
                .take => {
                    while (s.next(.take, shares.len)) |n| {
                        for (s.workers) |*from| if (from.shares) |own| try w.takeTo(n, from, own.of(n));
                        if (no_values) try s.finish(n);
                    }
                    w.stage = if (no_values) .number else .share;
                },
                .share => {
                    for (w.pairs, s.pairs, 0..) |*own, *shared, which| {
                        // One worker that never had to give any has them all.
                        if (own.len == 0 or (shares.len == 1 and shared.sets.len == 0 and !s.plan.for_regroup)) continue;
                        try w.give(which);
                        own.deinit(a);
                    }
                    w.stage = .add;
                },
                .add => {
                    for (w.pairs, 0..) |*own, which| if (own.len > 0) try s.addUp(which, own);
                    const each = distinct.Shared.count;
                    while (s.next(.add, s.pairs.len * each)) |n| {
                        const sets = s.pairs[n / each].sets;
                        if (sets.len == 0) continue;
                        try s.addUp(n / each, &sets[n % each]);
                        if (!s.plan.for_regroup) sets[n % each].deinit(a);
                    }
                    w.stage = .finish;
                },
                .finish => {
                    while (s.next(.finish, shares.len)) |n| try s.finish(n);
                    w.stage = .number;
                },
                .number => {
                    while (s.next(.number, shares.len)) |n| try s.parts.number(a, n, shares.len);
                    return .done;
                },
            }
            return .again;
        }
    };

    fn piecesOf(part: *const Part) usize {
        return std.math.divCeil(usize, part.len(), groups_at_once) catch unreachable;
    }

    /// A piece of a stage that no worker has begun with.
    fn next(s: *Group, of: Stage, end: usize) ?usize {
        const n = s.begun.getPtr(of).fetchAdd(1, .monotonic);
        return if (n < end) n else null;
    }

    fn finish(s: *Group, share: usize) !void {
        const shares = s.parts.list;
        try shares[share].finish();
        if (s.finished.fetchAdd(1, .acq_rel) + 1 == shares.len) try s.parts.count(s.lease.allocator);
    }

    /// Add the values in a set to the totals of their groups. No other set has any of them.
    fn addUp(s: *Group, which: usize, set: *const distinct.Set) !void {
        const spec = s.layout.distinct[which];
        const shares = s.parts.list;
        const a = s.lease.allocator;
        const ends = try a.alloc(u32, shares.len);
        defer a.free(ends);
        const left = try a.alloc(u32, shares.len);
        defer a.free(left);
        switch (spec.lane) {
            inline else => |lane| {
                var some: distinct.Set.Some(lane) = undefined;
                var sorted: distinct.Set.Some(lane) = undefined;
                var from: usize = 0;
                while (true) {
                    const n = set.next(lane, &from, set.places, &some);
                    if (n == 0) return;
                    if (shares.len == 1) {
                        try shares[0].foldDistinct(lane, spec, some.groups[0..n], some.hashes[0..n], some.rests[0..n]);
                        continue;
                    }
                    @memset(ends, 0);
                    for (some.groups[0..n]) |name| ends[Part.shareIn(name, shares.len)] += 1;
                    var begin: u32 = 0;
                    var theirs: usize = 0;
                    for (ends, 0..) |*end, share| {
                        left[theirs] = @intCast(share);
                        theirs += @intFromBool(end.* > 0);
                        begin += end.*;
                        end.* = begin - end.*;
                    }
                    for (some.groups[0..n], some.hashes[0..n], some.rests[0..n]) |name, hash, rest| {
                        const end = &ends[Part.shareIn(name, shares.len)];
                        sorted.groups[end.*] = Part.groupIn(name, shares.len);
                        sorted.hashes[end.*] = hash;
                        sorted.rests[end.*] = rest;
                        end.* += 1;
                    }
                    var turns: turns_of.Turns = .{ .locks = s.locks, .left = left[0..theirs] };
                    while (turns.next()) |share| {
                        defer s.locks[share].give();
                        const first = if (share == 0) 0 else ends[share - 1];
                        const groups = sorted.groups[first..ends[share]];
                        const hashes = sorted.hashes[first..ends[share]];
                        try shares[share].foldDistinct(lane, spec, groups, hashes, sorted.rests[first..ends[share]]);
                    }
                }
            },
        }
    }

    /// The hashes of some rows' keys.
    fn hashBy(s: *const Group, by: []const c.Column, lanes: rows.Lanes, out: []u64) void {
        if (s.by != null) mark(.group_by_enough, lanes.each.len);
        rows.hash(.{ .columns = by }, lanes.indices(), .equal, out, null);
    }

    /// Add rows whose keys all belong to one share. Only for who has its lock. `names`: where to say what their groups
    /// are called, if anybody asks.
    fn addTo(
        s: *Group,
        share: usize,
        codes: ?*Codes,
        keys: []const c.Column,
        brought: Brought,
        input: c.Tile,
        lanes: []const u32,
        hashes: []const u64,
        names: []u32,
    ) !void {
        const part = &s.parts.list[share];
        var from: usize = 0;
        while (from < lanes.len) : (from += rows.block) {
            const to = @min(lanes.len, from + rows.block);
            var room: [rows.block]u32 = undefined;
            const groups = room[0 .. to - from];
            const some: rows.Lanes = .of(lanes[from..to]);
            mark(if (codes == null) .group_shared_by_key else .group_shared_by_code, groups.len);
            // With one key there is no grid that could become too large.
            if (codes) |known|
                std.debug.assert(try known.findAll(part, keys, input, some, groups))
            else
                try part.findAll(keys, input, some, hashes[from..to], groups);
            try s.foldBlock(part, groups, some, brought);
            if (names.len > 0) for (names[from..to], groups) |*name, group| {
                name.* = try Part.nameOf(share, s.parts.list.len, group);
            };
        }
    }

    fn foldBlock(
        s: *const Group,
        part: *Part,
        groups: ?[]const u32,
        lanes: rows.Lanes,
        brought: Brought,
    ) !void {
        const values = switch (brought) {
            .values => |of| of,
            .totals => |from| {
                if (groups) |of| for (of, lanes.each) |group, lane| {
                    part.beginsBy(group, from.of.positions.items[from.first + lane]);
                };
                // Those of DISTINCT calls come from the values, once each of them is there only once.
                for (s.layout.totals, 0..) |_, which| if (!s.layout.isDistinct(which)) {
                    try part.merge(which, groups, lanes, from.of, from.first);
                };
                return;
            },
            .had => return,
        };
        var f_lanes: [rows.block]u32 = undefined;
        var f_groups: [rows.block]u32 = undefined;
        for (values.args, 0..) |arg, which| {
            if (s.layout.isDistinct(which)) continue;
            if (groups == null and s.plan.totals[which].keep == .count) continue; // `tileUngrouped` has counted them
            const mask = if (values.keeps.len > 0) values.keeps[which] else &.{};
            const eff = applyMask(mask, groups, lanes, &f_groups, &f_lanes) orelse continue;
            const arg2 = if (values.args2.len > 0) values.args2[which] else null;
            if (eff.groups) |gs|
                try part.fold(which, gs, eff.lanes, arg, arg2, values.base)
            else
                try part.foldInto(which, 0, eff.lanes, arg, arg2, values.base);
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

    fn findEarlierArg2(totals: []const c.Total, arg: ?c.ProgramId, arg2: c.ProgramId, filter: ?c.ProgramId) ?usize {
        for (totals, 0..) |t, i| if (t.arg == arg and t.arg2 == arg2 and t.filter == filter) return i;
        return null;
    }

    fn intersectKeepValid(out: []u64, keep: []const u64, valid: []const u64, len: usize) bool {
        if (len == 0) return false;
        var any = false;
        for (out, 0..) |*word, wi| {
            var w = if (keep.len > 0) keep[wi] else ~@as(u64, 0);
            if (valid.len > 0) w &= valid[wi];
            if (wi + 1 == out.len) {
                const rem = len % 64;
                if (rem != 0) w &= (@as(u64, 1) << @intCast(rem)) - 1;
            }
            word.* = w;
            if (w != 0) any = true;
        }
        return any;
    }

    fn clipTile(tile: c.Tile, limit_row: usize, lease: c.Lease) !c.Tile {
        var out = tile;
        if (limit_row < tile.len) {
            const pwords = try lease.allocator.alloc(u64, (tile.len + 63) / 64);
            @memset(pwords, 0);
            for (0..limit_row) |r| if (c.isSet(tile.keep, r)) {
                pwords[r / 64] |= @as(u64, 1) << @intCast(r % 64);
            };
            out.keep = pwords;
        }
        return out;
    }

    /// Cold error path: resolve the earliest failing `(row, program_order)` across keys, FILTERs, and totals
    /// so tile size never changes which error wins when multiple expressions fault in the same tile.
    noinline fn resolveTileError(s: *const Group, input: c.Tile, lease: c.Lease, initial_err: anyerror) anyerror {
        if (initial_err == error.OutOfMemory or initial_err == error.Canceled or initial_err == error.ColumnNotRead) {
            return initial_err;
        }
        if (s.evaluator.first_failure == null) return initial_err;
        var best: ?c.Failure = null;
        for (s.plan.keys) |prog| {
            if (try s.evaluator.firstFailure(prog, input, lease)) |f| {
                if (best == null or f.row < best.?.row) best = f;
                if (best.?.row == 0) return best.?.err;
            }
        }
        for (s.plan.totals) |total| {
            var eval_tile = input;
            var have_eval_tile = true;
            if (total.filter) |fprog| {
                const ffail = try s.evaluator.firstFailure(fprog, input, lease);
                if (ffail) |f| {
                    if (best == null or f.row < best.?.row) best = f;
                    if (best.?.row == 0) return best.?.err;
                }
                if (total.arg != null) {
                    const limit_row = if (ffail) |f|
                        (if (best) |b| @min(f.row, b.row) else f.row)
                    else
                        (if (best) |b| b.row else input.len);
                    if (limit_row == 0) continue;
                    const prefix = try clipTile(input, limit_row, lease);
                    const fcol = try s.evaluator.eval(fprog, prefix, lease);
                    const words = try lease.allocator.alloc(u64, (input.len + 63) / 64);
                    if (try passing(words, fcol, prefix)) {
                        eval_tile.keep = words;
                    } else {
                        have_eval_tile = false;
                    }
                }
            }
            if (!have_eval_tile) continue;
            if (total.arg) |aprog| {
                const afail = try s.evaluator.firstFailure(aprog, eval_tile, lease);
                if (afail) |f| {
                    if (best == null or f.row < best.?.row) best = f;
                    if (best.?.row == 0) return best.?.err;
                }
                if (total.keep == .hll_ts_ms) {
                    const limit_row = if (afail) |f|
                        (if (best) |b| @min(f.row, b.row) else f.row)
                    else
                        (if (best) |b| b.row else input.len);
                    if (limit_row != 0) {
                        const arg_prefix = try clipTile(eval_tile, limit_row, lease);
                        const acol = try s.evaluator.eval(aprog, arg_prefix, lease);
                        for (0..limit_row) |r| {
                            if (!c.isSet(arg_prefix.keep, r) or !c.isSet(acol.valid, r)) continue;
                            _ = hll.hashTsMs(acol.data.int[r]) catch |err| {
                                if (best == null or r < best.?.row) best = .{ .row = r, .err = err };
                                if (best.?.row == 0) return best.?.err;
                                break;
                            };
                        }
                    }
                }
                if (total.arg2) |a2prog| {
                    const a2_limit = if (afail) |f|
                        (if (best) |b| @min(f.row, b.row) else f.row)
                    else
                        (if (best) |b| b.row else input.len);
                    if (a2_limit == 0) continue;
                    const arg_prefix = try clipTile(eval_tile, a2_limit, lease);
                    const acol = try s.evaluator.eval(aprog, arg_prefix, lease);
                    var a2_tile = input;
                    if (acol.valid.len > 0) {
                        const a2_words = try lease.allocator.alloc(u64, (input.len + 63) / 64);
                        if (!intersectKeepValid(a2_words, arg_prefix.keep, acol.valid, input.len)) continue;
                        a2_tile.keep = a2_words;
                    } else {
                        a2_tile.keep = arg_prefix.keep;
                    }
                    if (try s.evaluator.firstFailure(a2prog, a2_tile, lease)) |f| {
                        if (best == null or f.row < best.?.row) best = f;
                        if (best.?.row == 0) return best.?.err;
                    }
                }
            }
        }
        return if (best) |b| b.err else initial_err;
    }

    pub fn seal(s: *Group) !c.Outcome {
        for (s.workers) |*w| w.free();
        if (!s.plan.for_regroup) return .{ .sealed = .{ .groups = s.parts.table() } };
        s.parts.values = s.pairs;
        return .{ .sealed = .{ .mergeable = s.parts.mergeable() } };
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
        for (s.pairs) |*shared| shared.deinit(a);
        a.free(s.pairs);
        s.parts.deinit(a);
        s.layout.deinit(a);
    }
};

/// Count rows active in both `keep` and `valid` within `0..len`. `valid` may be longer than `(len + 63) / 64`
/// with arbitrary trailing bits beyond `len`.
fn countBits(keep: []const u64, valid: []const u64, len: usize) u64 {
    if (len == 0) return 0;
    if (keep.len == 0 and valid.len == 0) return len;
    const full = len / 64;
    const rem: u6 = @intCast(len % 64);
    const tail_mask: u64 = if (rem == 0) 0 else (@as(u64, 1) << rem) - 1;
    var n: u64 = 0;
    if (valid.len == 0) {
        for (keep[0..full]) |w| n += @popCount(w);
        if (rem != 0) n += @popCount(keep[full] & tail_mask);
    } else if (keep.len == 0) {
        for (valid[0..full]) |w| n += @popCount(w);
        if (rem != 0) n += @popCount(valid[full] & tail_mask);
    } else {
        for (keep[0..full], valid[0..full]) |k, v| n += @popCount(k & v);
        if (rem != 0) n += @popCount(keep[full] & valid[full] & tail_mask);
    }
    return n;
}

fn lastKeptLane(input: c.Tile) ?usize {
    if (input.len == 0) return null;
    if (input.keep.len == 0) return input.len - 1;
    const full = input.len / 64;
    const rem: u6 = @intCast(input.len % 64);
    if (rem != 0) {
        const tail_mask = (@as(u64, 1) << rem) - 1;
        const w = input.keep[full] & tail_mask;
        if (w != 0) return full * 64 + (63 - @clz(w));
    }
    var i = full;
    while (i > 0) {
        i -= 1;
        const w = input.keep[i];
        if (w != 0) return i * 64 + (63 - @clz(w));
    }
    return null;
}

test "spine group: countBits and lastKeptLane handle boundaries, dirty trailing valid bits, and empty masks" {
    const t = std.testing;
    const a = t.allocator;
    var prng = std.Random.DefaultPrng.init(0xC097);
    const rng = prng.random();
    const lens = [_]usize{ 0, 1, 63, 64, 65, 127, 128, 129 };
    for (lens) |len| {
        const words = (len + 63) / 64;
        const keep_buf = try a.alloc(u64, words);
        defer a.free(keep_buf);
        const valid_buf = try a.alloc(u64, words + 2);
        defer a.free(valid_buf);
        for (keep_buf, 0..) |*w, wi| {
            var val = rng.int(u64);
            if (wi + 1 == words and len % 64 != 0) val &= (@as(u64, 1) << @intCast(len % 64)) - 1;
            w.* = val;
        }
        // Fill valid_buf including dirty 1 bits beyond `len` and extra trailing words.
        for (valid_buf) |*w| w.* = rng.int(u64);
        if (len % 64 != 0) valid_buf[words - 1] |= ~((@as(u64, 1) << @intCast(len % 64)) - 1);
        valid_buf[words] = ~@as(u64, 0);
        valid_buf[words + 1] = ~@as(u64, 0);

        for ([_][]const u64{ &.{}, keep_buf }) |keep| {
            for ([_][]const u64{ &.{}, valid_buf }) |valid| {
                var want: u64 = 0;
                var want_last: ?usize = null;
                for (0..len) |i| {
                    if (c.isSet(keep, i) and c.isSet(valid, i)) want += 1;
                    if (c.isSet(keep, i)) want_last = i;
                }
                try t.expectEqual(want, countBits(keep, valid, len));
                try t.expectEqual(want_last, lastKeptLane(.{ .columns = &.{}, .len = len, .keep = keep }));
            }
        }

        if (words > 0) {
            @memset(keep_buf, 0);
            try t.expectEqual(@as(u64, 0), countBits(keep_buf, &.{}, len));
            try t.expectEqual(@as(u64, 0), countBits(keep_buf, valid_buf, len));
            try t.expectEqual(@as(?usize, null), lastKeptLane(.{ .columns = &.{}, .len = len, .keep = keep_buf }));
        }
    }
}
