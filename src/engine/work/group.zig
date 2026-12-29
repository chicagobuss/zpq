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
//! With many groups that would be as many copies of each as there are workers, and none of them in a cache. So once a
//! worker has too many, its other rows wait in lists by share (`lists.zig`) until all of a share are there. If the
//! groups are read by somebody who doesn't mind their order, not even the drain puts them together: whoever reads a
//! share does. Rows can't wait for ever, though. When they take too much memory they go to the shares while the input
//! comes in, each worker adding its own to one where nobody else is. The value of a DISTINCT call waits too, if there is
//! room and there may be many groups, and then all rows do from the first one on. So all of a group's values come at once,
//! and which of them are new takes one small table (`distinct.Seen`). A row whose value its group has had shortly before
//! needn't wait (`repeats.zig`). A group with so many rows that one worker would be alone with them for long is shared out
//! by its values, so that each worker counts others. Otherwise they go to sets, and rows never wait.
//!
//! Groups by fewer keys can be made of groups that are there: each of those goes the way of a row, but what it brings to
//! its group are totals and not values.

const std = @import("std");
const c = @import("../contract.zig");
const distinct = @import("distinct.zig");
const totals_of = @import("totals.zig");
const hll = @import("hll.zig");
const rows = @import("rows.zig");
const groups_of = @import("group_table.zig");
const group_coded = @import("group_coded.zig");
const Codes = group_coded.Codes;
const cells_of = @import("cells.zig");
const Part = groups_of.Part;
const shapes = @import("../shapes.zig");
const mark = shapes.mark;
const Settled = @import("settled.zig").Settled;
const passing = @import("../passing.zig").passing;
const stage = @import("../stage.zig");
const Remembering = @import("results_by_entry.zig").Remembering;
const turns_of = @import("turns.zig");
const Repeats = @import("repeats.zig").Repeats;
const Form = @import("lists.zig").Form;
const Lists = @import("lists.zig").Lists;
const shares_of = @import("shares.zig");
const block = @import("block.zig");
const Split = @import("split.zig").Split;
const per_entry = @import("../per_entry.zig");
const Block = block.Block;
const runs_of = @import("runs.zig");
const Runs = runs_of.Runs;
const Numbers = @import("numbers.zig").Numbers;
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
/// After so many rows it is known whether the next ones have groups that are there.
const enough_rows = 16 << 10;
/// How many rows a worker should have for each key to keep the groups of all keys to itself, rather than send its rows to
/// their shares. A group of its own has to be made, and brought together with those of the others. With 19 rows for each
/// key that takes half as long, and with 4 twice as long.
const worth_its_own = 10;
/// How many groups of an earlier step a worker takes at once.
const groups_at_once = 16 << 10;
/// Where no row stands, and none comes later.
const after_all = std.math.maxInt(u64);
/// How much memory all workers' rows may take while they wait: with eight workers, a few full chunks in each of their
/// lists. With more, a share gets more rows at once, but all that memory has to come from the system first, and a worker
/// that has so many to hand over keeps the others from the shares for longer. It is also no more than a small part of
/// the memory, so that there is room for the groups.
const most_waiting = 128 << 20;

/// How many groups `all` rows are likely to make, if the first `read` made `groups`, and the first `before` of those rows
/// made `by_then`, no more than half as many. If the keys come at random, the later rows find more groups that are there already, and by how many
/// more they do, it shows how many keys there are. If rows with the same key stand together, that is no more often later
/// than before, and then each part of the rows makes as many.
fn groupsIn(all: u64, read: u64, groups: u64, before: u64, by_then: u64) u64 {
    const as_before: u64 = @intCast(@min(std.math.maxInt(u64), @as(u128, groups) * all / @max(1, read)));
    if (before == 0 or by_then == 0) return as_before;
    const n: f64 = @floatFromInt(groups);
    const n_then: f64 = @floatFromInt(by_then);
    // Of d keys, n are there after about n / (1 - n / 2d) rows, if d is much more than n.
    const slower = n_then / @as(f64, @floatFromInt(before)) * @as(f64, @floatFromInt(read)) / n;
    if (slower <= 1) return as_before;
    const keys = (slower * n - n_then) / (2 * (slower - 1));
    return if (keys < @as(f64, @floatFromInt(as_before))) @max(groups, @as(u64, @intFromFloat(keys))) else as_before;
}

test "groups: how many there will be is seen from how fast they become more" {
    const t = std.testing;
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    const all = 1 << 20;
    for ([_]usize{ 20_000, 60_000, 200_000 }) |keys| for ([_]usize{ 1, 10 }) |together| {
        // Each key comes `together` times in a row, and at random after that, or not again.
        for ([_]bool{ true, false }) |again| for ([_]u64{ 3000, 6000 }) |then| {
            errdefer std.debug.print("{d} keys, {d} together, again: {}, {d} then\n", .{ keys, together, again, then });
            var seen: std.DynamicBitSetUnmanaged = try .initEmpty(t.allocator, all);
            defer seen.deinit(t.allocator);
            var groups: u64 = 0;
            var half: [2]u64 = .{ 0, 0 };
            var read: u64 = 0;
            while (groups < 12_000) : (read += together) {
                const key = if (again) random.uintLessThan(usize, keys) else read / together;
                groups += @intFromBool(!seen.isSet(key));
                seen.set(key);
                if (half[1] == 0 and groups >= then) half = .{ read + together, groups };
            }
            const got = groupsIn(all, read, groups, half[0], half[1]);
            if (again) {
                const want = @min(keys, groups * all / read);
                try t.expect(got > want / 2 and got <= want * 3 / 2);
            } else try t.expect(got > all / together / 10 * 9);
        };
    };
    try t.expectEqual(1000, groupsIn(10_000, 100, 10, 0, 0));
}

/// To read a row for the second time takes about as long as to make so many bytes of groups.
const read_again = 12;

/// Which groups say whether to read twice: as many for each row as the first ones have made, or all that a worker will
/// have, as far as these tell. Rows that find their groups by codes are quick once the groups are there, so the first ones
/// say too little.
const Judged = enum { first, all };

/// When a worker first counts its waiting rows: that takes no time compared with what they were read in, and if all do it,
/// they are enough to say how the others will be.
const least_weighed = 4 << 10;

/// How much one worker keeps to itself.
pub const Sizes = struct {
    /// The most bytes that its own groups take.
    own: usize,
    /// How its other rows wait, and the most bytes that they take. No lists if there is too little room for some.
    lists: ?Width,
    narrow: ?Width = null,
    /// And how many they would take if each were a group. The attempt that everything else falls back on has no lists,
    /// but all groups at once. It must have room for as many as this one, or it would be chance what gets an answer.
    as_groups: usize = std.math.maxInt(usize),
    /// The same two if every row there is can wait until all are there. A share is then grouped once and in a cache.
    /// With less, its groups are looked for again and again, each time after those of all other shares, so nothing is
    /// won by a little more room.
    all: Most = .{ .waiting = 0, .as_groups = 0 },
    /// What a worker's own cache holds, asked for once: a test that has another size can only say so to this thread.
    cache: usize,
    look: usize = enough_rows,
    /// Whether a worker has one growing block for all groups that it sets aside. There can be hundreds of batches, and
    /// while one gets its memory by itself, no other worker gets any. But a block takes half as much again as it needs,
    /// which isn't there if memory is short.
    asides_together: bool = false,

    pub const Width = struct { plan: Lists.Plan, waiting: usize };
    const Most = struct { waiting: usize, as_groups: usize };

    /// The most that its own groups take while the rows that have the same key are close to each other.
    fn closeBy(sizes: Sizes) usize {
        return @min(sizes.own, sizes.cache);
    }

    fn of(form: ?Form, values: bool, memory: usize, workers: usize, shares: usize, cache: usize) Sizes {
        const waiting = @min(most_waiting, memory / 16) / workers;
        // The end of each list had better be in the worker's own cache, and what belongs to it.
        const most = Lists.maxShares(cache, memory, workers, false);
        const least = @max(64, shares);
        const lists = if (form) |*one| Lists.planned(one, waiting, least, @max(most, shares)) else null;
        const finer = Lists.maxShares(cache, memory, workers, true);
        const room = @max(waiting, @min(finer *| (4 * Lists.largest), memory / 16 / workers));
        return .{
            .own = @min(most_apart, memory / 8) / workers,
            .lists = if (lists) |plan| .{ .plan = plan, .waiting = waiting } else null,
            .narrow = if (lists != null and finer > most) narrow: {
                const plan = Lists.planned(&form.?, room, least, @max(finer, shares)) orelse break :narrow null;
                break :narrow if (plan.shares > lists.?.shares) .{ .plan = plan, .waiting = room } else null;
            } else null,
            .cache = cache,
            .asides_together = waiting >= 1 << 20,
            .as_groups = memory / 4 / workers,
            // The values of a DISTINCT need room in either case: in a set each takes nearly as much as the row does. The
            // rows and what groups they come to are still no more than all there is.
            .all = .{ .waiting = memory / @as(usize, if (values) 2 else 4) / workers, .as_groups = memory / 2 / workers },
        };
    }
};

pub fn start(
    step: c.Step,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    return startWith(step, products, lease, workers, evaluator, null);
}

/// `sizes`: instead of those that go by the memory, so that a test comes everywhere with few rows.
pub fn startWith(
    step: c.Step,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
    sizes: ?Sizes,
) !c.RunningStep {
    return startFrom(step, step.op.group, null, products, lease, workers, evaluator, sizes);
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
        .purpose = if (plan.for_regroup) .regroup else .answers,
    };
    return startFrom(step, like, .{ .groups = groups, .keys = plan.keys }, products, lease, workers, evaluator, null);
}

fn startFrom(
    step: c.Step,
    plan: c.GroupPlan,
    finer: ?Finer,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
    sizes: ?Sizes,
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
    s.layout.purpose = plan.purpose;
    errdefer s.free();
    if (plan.enough) |enough| {
        for (enough.once) |table| {
            if (!(try table.from(step, products)).once) break;
        } else {
            s.by = enough.keys;
            s.layout.onlyBy(enough.keys);
        }
    }
    if (plan.only) |only| {
        // Another loop would look up a key's group before it asks for its cell.
        std.debug.assert(plan.loop == .general);
        std.debug.assert((plan.enough == null) == (s.by == null)); // the look before went by these keys too
        const total = plan.totals[only.total];
        std.debug.assert(total.keep == .count);
        // All rows, each once. Or some values, and then a group with two rows may have only one of them.
        std.debug.assert(if (total.distinct == null) total.arg == null and total.filter == null else only.ties == .open);
        std.debug.assert(only.ties == .open or plan.order != .any);
        s.cells = try only.cells.from(step, products);
        s.singles = only.ties == .by_position and s.cells.?.least == 2;
        s.in_order = only.ties == .by_position;
    }
    s.in_order = s.in_order or plan.order == .kept;
    s.workers = try a.alloc(Group.Worker, workers);
    for (s.workers, 0..) |*w, n| w.* = .{
        .shared = s,
        .n = n,
        .scratch = .of(a, lease.bytes, workers),
        .own = .init(a, &s.layout),
        .asides_room = .init(a),
        .programs = .{ .evaluator = evaluator },
        .stage = if (finer == null) .sort else .regroup,
    };
    if (s.cells) |cells| for (s.workers) |*w| {
        w.sieve = try .init(a, cells, if (s.by) |by| by.len else plan.keys.len, if (s.singles) plan.only.?.wanted else 0);
    };
    // Groups that others are made of say to those where they begin.
    std.debug.assert(plan.purpose == .answers or plan.order == .appearance);
    s.layout.positions = plan.order == .appearance or plan.order == .told;
    s.layout.least = lease.least;
    if (lease.least and std.posix.MREMAP == void) s.layout.balance();
    if (finer == null) {
        var programs: std.ArrayList(c.ProgramId) = .empty;
        defer programs.deinit(a);
        try programs.appendSlice(a, plan.keys);
        for (plan.totals) |total| for ([_]?c.ProgramId{ total.filter, total.arg, total.arg2 }) |program| {
            if (program) |one| try programs.append(a, one);
        };
        for (s.workers) |*w| w.programs = try .init(a, evaluator, programs.items, lease.bytes, workers);
    }
    // Some more than workers, so that nobody waits long for the last one.
    s.parts.list = try a.alloc(Part, if (workers == 1) 1 else try std.math.ceilPowerOfTwo(usize, 4 * workers));
    for (s.parts.list) |*part| {
        part.* = .init(a, &s.layout);
        part.skip = @intCast(std.math.log2_int(usize, s.parts.list.len));
    }
    s.shares = s.parts.list;
    // In a list there is room for a call's one argument, but not for totals or values that groups have already had.
    const any_distinct = s.layout.distinct.len > 0;
    const values_may = plan.values_wait != .no and plan.purpose == .answers and plan.order != .kept;
    const waits = finer == null and plan.keys.len > 0 and (!any_distinct or values_may) and for (plan.totals) |total| {
        if (!totals_of.isPlain(total.keep)) break false;
    } else true;
    if (waits) s.form = try .init(a, &s.layout, plan.totals);
    s.values_wait = waits and any_distinct;
    const cache = @max(least_cache, hw.l2BytesPerWorkerOrDefault());
    s.sizes = sizes orelse .of(s.form, s.values_wait, lease.bytes, workers, s.parts.list.len, cache);
    if (s.form == null) s.sizes.lists = null;
    // If nobody ever has all groups, rows can wait that have no room for as many. Without texts all rows are as long as the
    // first ones, so these say how much room they need.
    s.passes = sizes == null and plan.passes and s.mayLeaveShares() and !any_distinct and plan.apart == null and !s.hasListText();
    if (s.passes) s.sizes.all = .{ .waiting = lease.bytes / 2 / workers, .as_groups = std.math.maxInt(usize) };
    s.values_wait = s.values_wait and s.sizes.lists != null;
    if (s.sizes.lists) |*lists| {
        const row = s.form.?.words.get(.nothing) * @sizeOf(u64);
        const bytes = if (plan.size) |size| size.rows *| row else std.math.maxInt(u64);
        lists.plan.coming = @min(bytes, @max(lists.waiting, s.sizes.all.waiting) * workers);
        // A share that already fits half the cache gains nothing from more lists (see sharesLeft).
        if (bytes <= lists.plan.shares *| (s.sizes.cache / 2) or row > Group.narrow_row_bytes) s.sizes.narrow = null;
        if (s.sizes.narrow) |*narrow| {
            narrow.plan.coming = @min(bytes, @max(narrow.waiting, s.sizes.all.waiting) * workers);
            if (!s.hasListText()) s.chosen.store(narrow, .monotonic);
        } else s.chosen.store(lists, .monotonic);
    }
    for (plan.totals, 0..) |_, which| s.has_others = s.has_others or !s.layout.isDistinct(which);
    // Of several DISTINCT calls each would need the rows shared out by its own values. Bits are few enough for one worker.
    if (s.values_wait and workers > 1 and s.layout.distinct.len == 1)
        s.spreads = plan.values_within.len == 0 or plan.values_within[s.layout.distinct[0].first_total] == null;
    if (s.values_wait and workers > 1 and (plan.values_wait == .unless_uneven or s.spreads)) {
        const max_shares = (s.sizes.narrow orelse s.sizes.lists.?).plan.shares;
        for (s.workers) |*w| {
            w.weights = try a.alloc(std.atomic.Value(usize), max_shares);
            @memset(w.weights, .init(0));
            w.given = try a.alloc(usize, w.weights.len);
            @memset(w.given, 0);
        }
    }
    // The groups of several workers, or those of lists, are made in another order than their first rows came.
    std.debug.assert(plan.order != .kept or workers == 1 and s.sizes.lists == null);
    if (workers > 1) {
        s.locks = try a.alloc(turns_of.Lock, s.parts.list.len);
        @memset(s.locks, .{});
    }
    if (width == 0 and finer == null) for (plan.totals) |total| if (Settled.takes(total.keep)) {
        for (s.workers) |*w| {
            w.settled = try a.alloc(Settled, plan.totals.len);
            @memset(w.settled, .{});
        }
        break;
    };
    if (s.layout.distinct.len > 0) {
        const near_room = try s.nearValues(lease.bytes, workers);
        for (s.workers) |*w| {
            w.pairs = try a.alloc(distinct.Set, s.layout.distinct.len);
            @memset(w.pairs, .{ .own = true, .least = lease.least });
            if (near_room) |room| {
                w.bits = try a.alloc(?distinct.Bits, w.pairs.len);
                for (w.bits, s.layout.distinct) |*bits, spec|
                    bits.* = if (spec.near) |near| .{ .near = near, .left = room } else null;
            }
            // Values that finer groups have had come without codes, and those that wait are looked at only once.
            if (finer != null or s.values_wait) continue;
            w.marks = try a.alloc(distinct.Marks, w.pairs.len);
            // With an eighth of the memory at most for those of all workers.
            const room = @min(s.sizes.cache / 2, lease.bytes / 8 / workers) / w.marks.len;
            // Where a value has a bit, it is no more work to set that.
            for (w.marks, s.layout.distinct) |*marks, spec| marks.* = .{ .most = if (spec.near == null) room else 0 };
        }
        s.pairs = try a.alloc(distinct.Shared, s.layout.distinct.len);
        @memset(s.pairs, .{ .least = lease.least });
        if (workers > 1) for (s.pairs) |*shared| try shared.init(a);
    }
    if (plan.numbers == null) try s.goByRunsOrCodes();
    // Without keys there is one group, even over no rows at all.
    if (width == 0) {
        for (s.workers) |*w| _ = try w.own.findOne(&.{}, 0, 0, .{ .segment = 0, .row = 0 });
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
        /// By total, whether these rows leave it as it is. Empty if none is known to stay.
        settled: []const bool = &.{},
    },
    /// They are finer groups themselves, those from `first` on, and bring what they have come to.
    totals: struct { of: *const Part, first: usize },
    /// They are values of the only key, by lane so many rows have each, and all that is asked is how many there are.
    times: []const u64,
    /// They are values that finer groups have had, for one DISTINCT argument.
    had: struct { which: usize, values: c.Column },
};

const Group = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    plan: c.GroupPlan,
    /// `GroupPlan.passes`, and nothing here speaks against leaving all shares to that reader.
    passes: bool = false,
    /// Where the groups come from if no rows do.
    finer: ?Finer,
    evaluator: c.Evaluator,
    lease: c.Lease,
    layout: groups_of.Layout,
    /// The keys that tell the groups apart, if not all are needed for that.
    by: ?[]const u32 = null,
    /// Which rows can be of a group that is wanted, if not all are.
    cells: ?c.Cells = null,
    /// Whether the first rows that are the only ones of their keys settle what is missing.
    singles: bool = false,
    /// Whether it matters that each worker gets its rows in the order of their positions.
    in_order: bool = false,
    workers: []Worker,
    /// The finished groups, a part for each share.
    parts: groups_of.Parts,
    /// By share. None with one worker.
    locks: []turns_of.Lock = &.{},
    /// By `Layout.distinct`: the values that DISTINCT calls have got from more than one worker, or too many for one.
    pairs: []distinct.Shared = &.{},
    /// What a row has while it waits for its share. Null if none ever does.
    form: ?Form = null,
    /// Whether every row waits, so that the values of its DISTINCT calls do: `GroupPlan.values_wait`, if there is room.
    values_wait: bool = false,
    sizes: Sizes = undefined,
    /// The parts that the drain puts together. In the end there may be others among `parts` too, but only once every
    /// worker is through with these.
    shares: []Part = &.{},
    /// Where rows find their groups by the row before them, if they may: see `runs.zig`.
    stretches: ?runs_of.Stretches = null,
    /// With `GroupPlan.numbers`, if enough rows are to come and there is room: those that have come. No group in any
    /// worker's table is one of them.
    numbers: ?Numbers = null,
    /// What `expects` was told, which can be far fewer than the plan's `size` says. Behind a join they are those of its left
    /// table, which can be fewer than come out of it.
    coming: u64 = std.math.maxInt(u64),
    /// What the bits of the shares' groups may still take.
    bits_room: distinct.Room = .{},
    /// Whether any worker has added to the shares before the drain.
    begun_shares: std.atomic.Value(bool) = .init(false),
    /// Both widths live in sizes. The first worker to sample texts chooses for all of them.
    chosen: std.atomic.Value(?*const Sizes.Width) = .init(null),
    /// With `shapes.givesUpAfter`: how many blocks of rows have waited.
    blocks_waited: std.atomic.Value(usize) = .init(0),
    /// Whether there are calls without DISTINCT too.
    has_others: bool = false,
    /// Whether long lists can be shared out by the values of their rows.
    spreads: bool = false,
    /// What a reader takes that doesn't mind the order.
    pieces: []shares_of.Source.Piece = &.{},
    /// Of each stage of the drain: how many of its pieces some worker has begun with.
    begun: std.EnumArray(Stage, std.atomic.Value(usize)) = .initFill(.init(0)),
    finished: std.atomic.Value(usize) = .init(0),

    /// What the drain does, one after the other. `share` and `add` are only for DISTINCT calls.
    const Stage = enum {
        /// The groups of an earlier step come in.
        regroup,
        /// And then the values that its DISTINCT calls have had.
        regroup_values,
        /// Each worker sorts its rows of long lists by their values.
        spread,
        /// Then each makes groups of its own of all workers' rows with some of these values. No other has the same value of
        /// a group, so the shares only have to add up how many there are.
        gather,
        /// The last rows that found their groups by the row before have come.
        end_runs,
        /// If their groups aren't whole, they go where the others are.
        quit_runs,
        /// Each worker sorts its own groups by share.
        sort,
        /// Each share takes its groups from all workers.
        take,
        /// Each worker's own values go to those that all have in common.
        share,
        /// Now that each value of a group is there once, it goes to the group's totals.
        add,
        finish,
        /// Each share sorts its groups by where in the input they begin, roughly.
        deal,
        /// And then they are numbered, all that begin in one piece of it at once.
        number,
    };

    pub const Worker = struct {
        shared: *Group,
        n: usize,
        scratch: Scratch,
        programs: Remembering,
        own: Part,
        /// Groups found by the row before. Null as long as there are none.
        runs: ?Runs = null,
        /// By `Layout.distinct`: the values it has seen since it last gave them to all.
        pairs: []distinct.Set = &.{},
        /// By the same, what makes most rows with few values short work. None once the groups aren't its own.
        marks: []distinct.Marks = &.{},
        /// And a bit for each of them, where that is better. Empty if it isn't for any.
        bits: []?distinct.Bits = &.{},
        /// By total, without groups: which rows can't change it. Empty if there is none to know that of.
        settled: []Settled = &.{},
        /// What its own groups are called in the shares, as far as anybody had to know yet.
        names: std.ArrayList(u32) = .empty,
        /// Whether its rows go straight to the shares, because there are too many groups to have them more than once.
        lends: bool = false,
        /// Rows of groups that aren't its own, if there are too many of those for one table.
        waiting: ?Lists = null,
        /// What says which rows bring no DISTINCT call anything new.
        repeats_seen: Repeats = .{},
        /// So many of its own groups, the first ones, are of frequent keys, and those have bits. The others are of rows whose
        /// values wait with another row.
        frequent: usize = 0,
        /// Its rows of long lists, by their values.
        spread: ?Lists = null,
        /// Whether all these have been counted.
        gathered: bool = false,
        /// Whether that is where they go now.
        waits: bool = false,
        /// How many rows it has had, and whether all there are can wait. Null as long as nobody had to know.
        had: u64 = 0,
        /// The same with those that a filter left out.
        read: u64 = 0,
        /// If `GroupPlan.few`: how it was judged the last time it was decided to go on. When `.all`, a later PLAIN tile or
        /// a coded tile for which `pays` turns false asks once more by `.first`.
        judged: ?Judged = null,
        /// How many rows it had read when it had so many groups, each time these were twice as many as the last time. The
        /// last two of those.
        doubled: [2]struct { read: u64 = 0, made: u64 = 0 } = @splat(.{}),
        all_wait: ?bool = null,
        /// For all to see: how many rows it has had, and how many bytes those take that wait for their share. Not what
        /// their chunks take: a worker that is behind has few rows, but as many lists as the others.
        so_far: struct { had: std.atomic.Value(usize) = .init(0), waiting: std.atomic.Value(usize) = .init(0) } = .{},
        /// With `GroupPlan.Wait.unless_uneven` or if the group `spreads`, by list: how many rows have come to it, as of when it last counted them for
        /// all to see. It does that once it has had `weighs_at` of them, and before it gives any away. Otherwise empty.
        weights: []std.atomic.Value(usize) = &.{},
        weighs_at: u64 = least_weighed,
        /// How many of them it has given away.
        given: []usize = &.{},
        /// How many it had read by then.
        weighed: std.atomic.Value(usize) = .init(0),
        weighed_all: bool = false,
        /// How many of its waiting rows have another key, as of when there were `sampled` of them.
        sample: Lists.Sample = .{},
        sampled: usize = 0,
        /// Its earlier groups, if rows with the same keys stand close together: then these got no more, and the next
        /// ones have the cache to themselves.
        asides: std.ArrayList(groups_of.Aside) = .empty,
        /// Where they are, if `Sizes.asides_together`.
        asides_room: std.heap.ArenaAllocator,
        /// What those take, and would take as groups that rows look for.
        aside: struct { bytes: usize = 0, as_groups: usize = 0 } = .{},
        /// Whether that is so in the last rows, and how many the groups that are its own have got.
        close: bool = false,
        folded: usize = 0,
        /// Of the rows that have come as counts, how many entries of dictionaries they had.
        entries: struct { rows: usize = 0, of: usize = 0 } = .{},
        /// The last segment that any of its rows is in. All of its groups begin there or before.
        latest: u64 = 0,
        /// Of the rows since it has those, how many have come and how many had a group of its own. Null once it is no
        /// use to look there first.
        looked: ?struct { rows: usize = 0, found: usize = 0 } = .{},
        /// Of its own groups, from the first round of the drain on.
        shares: ?groups_of.Shares = null,
        stage: Stage = .sort,
        /// Of the coded loop, until there are too many of them.
        codes: ?Codes = null,
        /// With `Group.numbers`: which entries of the dictionary at hand have come.
        taken: Numbers.Taken = .{},
        /// The last row that has come, if their order matters.
        last: ?c.Position = null,
        /// With `GroupPlan.only`: which rows it is about.
        sieve: ?cells_of.Sieve = null,

        pub fn tile(w: *Worker, whole: c.Tile) !Reply {
            if (whole.len == 0) return .{};
            const s = w.shared;
            w.latest = @max(w.latest, whole.segment);
            // A step before may hand on a tile in several pieces, each with the rows of the others left out.
            if (s.in_order) if (firstKeptLane(whole)) |first| {
                std.debug.assert(whole.positions.len == 0);
                if (w.last) |last| std.debug.assert(last.before(try whole.position(first)));
                w.last = try whole.position(lastKeptLane(whole).?);
            };
            w.scratch.clear();
            const a = w.scratch.allocator();
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            // Nothing else is worked out for rows that are left out, and nothing in them can fail.
            var input = whole;
            if (w.sieve) |*sieve| {
                const its = keys[0..sieve.hasher.seen.len];
                for (its, 0..) |*key, i| {
                    const program = s.plan.keys[if (s.by) |by| by[i] else i];
                    key.* = w.programs.eval(program, whole, lease) catch |err| return resolveTileError(s, whole, lease, err);
                }
                input.keep = try sieve.keep(a, its, whole) orelse return .{};
            }
            for (keys, s.plan.keys) |*key, program| {
                key.* = w.programs.eval(program, input, lease) catch |err| return resolveTileError(s, input, lease, err);
            }

            const by = if (s.by) |enough| blk: {
                mark(.group_by_enough, input.len);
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
                    const fcol = w.programs.eval(fprog, input, lease) catch |err| {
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
                arg.* = w.programs.eval(program, eval_tile, lease) catch |err| {
                    return resolveTileError(s, input, lease, err);
                };
            }

            const has_arg2 = for (s.plan.totals) |total| {
                if (total.arg2 != null) break true;
            } else false;
            const args2: []?c.Column = if (has_arg2) try a.alloc(?c.Column, s.plan.totals.len) else &.{};
            if (has_arg2) {
                // A promise, not only an optimization: arg2 is evaluated only where FILTER holds and arg isn't NULL, so an
                // ordering expression that fails never does so on a row whose arg is NULL.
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
                    arg2.* = w.programs.eval(program, eval_tile, lease) catch |err| {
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

        /// All rows of a row group at once, by how often each value of a column comes. The plan has seen to it that
        /// every total is of a column as it is, and with a key that there is only that column, and rows to count.
        pub fn counted(w: *Worker, input: c.Counted) !Reply {
            const s = w.shared;
            if (s.plan.counts.len != s.plan.totals.len) return error.UnexpectedCounts;
            w.latest = @max(w.latest, input.segment);
            w.had +|= input.rows;
            // Nobody says between which keys they are.
            if (w.shared.stretches) |*stretches| stretches.over.store(true, .monotonic);
            if (s.plan.keys.len > 0) {
                w.read +|= input.rows;
                const goes_on = try w.countedByKey(input);
                mark(.group_by_times, std.math.lossyCast(usize, input.rows));
                return if (goes_on) .{} else .{ .flow = .{ .not_proven = .proof } };
            }
            for (s.plan.counts, 0..) |slot, which|
                try w.own.addCounted(which, 0, input.rows, if (slot) |i| input.columns[i] else null);
            mark(.group_by_times, std.math.lossyCast(usize, input.rows));
            return .{};
        }

        /// Each value is a row that stands for all that have it, and it stands where the first of them does. False if the
        /// groups turn out to be too many for `GroupPlan.few`.
        fn countedByKey(w: *Worker, input: c.Counted) !bool {
            const s = w.shared;
            if (s.plan.keys.len != 1 or input.columns.len != 1 or s.values_wait) return error.UnexpectedCounts;
            const from = input.columns[0];
            const places = from.first.len > 0 or from.absent_first != null;
            // Without places nobody asks where a group begins, and NULL is a value like others.
            if (!places and s.layout.positions) return error.UnexpectedCounts;
            if (places and (from.first.len != from.times.len or (from.absent > 0) != (from.absent_first != null))) return error.UnexpectedCounts;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const listed = try a.alloc(u32, from.times.len);
            var n: usize = 0;
            // Of values that are one key, such as 0 and -0, the group has the one that came first.
            if (places and from.values == .double) {
                for (from.in_order) |code| {
                    listed[n] = code;
                    n += @intFromBool(from.times[code] > 0);
                }
            } else for (from.times, 0..) |times, code| {
                listed[n] = @intCast(code);
                n += @intFromBool(times > 0);
            }
            if (s.numbers) |*numbers| {
                var others: usize = 0;
                for (listed[0..n]) |code| {
                    listed[others] = code;
                    others += @intFromBool(!numbers.set(from.values.int[code]));
                }
                n = others;
                mark(.group_by_number, std.math.lossyCast(usize, input.rows));
            }
            w.entries.of += n;
            w.entries.rows +|= std.math.lossyCast(usize, input.rows);
            const for_all = w.bringsAll(n);
            // Each is a group of its own, so there will be no fewer of them.
            if (!for_all and !w.lends and n > w.own.len() and n *| s.layout.mostBytes() <= w.mostByEntry()) {
                try w.own.expect(n - w.own.len());
                try w.own.expectRecords(n, s.workers.len, s.lease.bytes);
            }
            var left: []const u32 = listed[0..n];
            // The same memory for each block of them: there can be as many as a row group has rows.
            const all_times = try a.alloc(u64, @min(n, c.Lease.most_rows));
            const all_positions = try a.alloc(c.Position, all_times.len);
            while (left.len > 0) {
                const codes = left[0..@min(left.len, c.Lease.most_rows)];
                left = left[codes.len..];
                const times = all_times[0..codes.len];
                const positions = all_positions[0..codes.len];
                for (times, positions, codes) |*count, *at, code| {
                    count.* = from.times[code];
                    at.* = .{ .segment = input.segment, .row = if (places) from.first[code] else 0 };
                }
                const key: c.Column = .{
                    .data = per_entry.valuesAt(from.values, codes) orelse try per_entry.valuesOf(a, from.values, codes, &.{}),
                };
                const some: c.Tile = .{ .columns = &.{}, .len = codes.len, .segment = input.segment, .positions = positions };
                if (for_all) {
                    s.begun_shares.store(true, .monotonic);
                    _ = try w.lend(false, &.{key}, &.{key}, .{ .times = times }, some, 0);
                } else if (!try w.takeTimes(&.{key}, times, some)) return false;
            }
            if (from.absent > 0) {
                const key: c.Column = .{ .valid = &.{0}, .data = switch (from.values) {
                    inline else => |values, lane| @unionInit(@FieldType(c.Column, "data"), @tagName(lane), try a.dupe(
                        std.meta.Elem(@TypeOf(values)),
                        &.{if (lane == .bytes) "" else std.mem.zeroes(std.meta.Elem(@TypeOf(values)))},
                    )),
                } };
                const pos = [_]c.Position{.{ .segment = input.segment, .row = from.absent_first orelse 0 }};
                return w.takeTimes(&.{key}, &.{from.absent}, .{ .columns = &.{}, .len = 1, .segment = input.segment, .positions = if (places) &pos else &.{} });
            }
            return true;
        }

        /// Whether the `n` groups that a dictionary brings go to the shares at once, and not to its own first. If its cache
        /// has no room for them, the dictionaries of the others mostly bring the same ones. Then every worker would make
        /// each group, only to look for it once more in its share. What all dictionaries can bring has to be little beside
        /// the memory, since nobody asks here whether it is too much.
        fn bringsAll(w: *const Worker, n: usize) bool {
            const s = w.shared;
            const size = s.plan.size orelse return false;
            if (s.locks.len == 0 or s.plan.totals.len == 0) return false;
            const bytes = n *| s.layout.mostBytes();
            return bytes > s.sizes.cache and bytes *| size.segments <= s.lease.bytes / 8;
        }

        /// How much its own groups may take if a dictionary's entries have brought them. If those stand for many rows
        /// each, they are cheap even where no cache has room for the groups. See `Codes.pays`.
        fn mostByEntry(w: *const Worker) usize {
            const s = w.shared;
            return if (w.entries.of < w.entries.rows / 4) s.lease.bytes / 8 / s.workers.len else s.sizes.own;
        }

        /// Whether its own groups have all of these, and began before them if anybody asks where they begin.
        pub fn knows(w: *Worker, values: c.Values) !bool {
            const s = w.shared;
            if (s.plan.keys.len == 0 or s.plan.totals.len > 0 or s.by != null) return error.UnexpectedCounts;
            if (s.numbers == null and w.own.len() == 0 or w.lends) return false;
            if (s.plan.order != .any and values.segment <= w.latest) return false;
            w.scratch.clear();
            const a = w.scratch.allocator();
            var input: c.Tile = .{ .columns = values.columns, .len = values.len, .segment = values.segment };
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try w.programs.eval(program, input, .{ .allocator = a, .bytes = s.lease.bytes });
            if (s.numbers) |*numbers| {
                const left = try a.alloc(u64, (input.len + 63) / 64);
                @memset(left, 0);
                if (!(numbers.ask(keys[0], input, left) orelse return false)) return true;
                if (w.own.len() == 0) return false;
                input.keep = left;
            }
            // Groups that were found by their codes have none yet.
            try w.own.needSlots();
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            var room: [rows.block]u64 = undefined;
            while (rows.nextBlock(input, &from, &buffer)) |lanes| {
                const hashes = room[0..lanes.each.len];
                rows.hash(.{ .columns = keys }, lanes.indices(), .equal, hashes, null);
                if (!try w.own.hasAll(keys, lanes, hashes)) return false;
            }
            return true;
        }

        /// They never wait for their share, since what waits is one row each. So there is always a group of its own for
        /// them, unless it `lends`, and what may be too much of that goes on only after it.
        fn takeTimes(w: *Worker, keys: []const c.Column, times: []const u64, input: c.Tile) !bool {
            const s = w.shared;
            const brought: Brought = .{ .times = times };
            if (w.lends) {
                _ = try w.lend(false, keys, keys, brought, input, 0);
                return true;
            }
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &buffer)) |lanes| {
                var room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.each.len];
                try w.find(false, keys, keys, input, lanes, groups);
                try s.foldBlock(&w.own, groups, lanes, brought);
                w.folded +|= groups.len;
            }
            const most = w.mostByEntry();
            if (w.shouldReadTwice(most, w.read, .first)) return false;
            if (w.own.size() <= most) return true;
            if (s.sizes.lists != null) {
                w.freeCodes();
                if (w.waiting == null) w.waiting = try s.openLists(keys, brought, input);
                w.close = true;
                w.waits = false;
                try w.setAside();
            } else if (s.locks.len > 0) try w.handOver();
            return true;
        }

        /// The rows that still need a group once the numbers among them have their bits. Null if there are none.
        fn withoutNumbers(w: *Worker, keys: []const c.Column, input: c.Tile) !?c.Tile {
            const numbers = if (w.shared.numbers) |*some| some else return input;
            const left = try w.scratch.allocator().alloc(u64, (input.len + 63) / 64);
            @memset(left, 0);
            mark(.group_by_number, input.len);
            var others = input;
            others.keep = left;
            if (block.Codes.of(keys[0])) |codes| if (codes.dictionary.id != null) {
                const most = w.shared.sizes.cache / 2;
                if (try w.taken.start(w.shared.lease.allocator, input.segment, codes.dictionary, most, false) != .too_many)
                    return if (numbers.takeCodes(&w.taken, codes, input, left)) others else null;
            };
            return if (numbers.take(keys[0], input, left)) others else null;
        }

        /// `by`: the columns that tell the groups apart, as in `Group.by`.
        fn take(w: *Worker, keys: []const c.Column, by: []const c.Column, brought: Brought, whole: c.Tile) !Reply {
            const all = countBits(whole.keep, &.{}, whole.len);
            w.had +|= all;
            w.read +|= whole.len;
            const others = try w.withoutNumbers(keys, whole) orelse return .{};
            const input = if (w.shared.plan.totals.len > 0 or w.shared.stretches != null or whole.positions.len > 0)
                others
            else
                try Repeats.withoutNext(w.scratch.allocator(), by, others);
            const first = if (w.shared.stretches == null) 0 else try w.takeRuns(keys, brought, input);
            if (first == input.len) return .{};
            if (w.waits) return w.wait(keys, by, brought, input, first);
            if (first > 0) return if (w.lends)
                w.lend(false, keys, by, brought, input, first)
            else
                w.addOwn(false, keys, by, brought, input, first);
            if (w.shared.values_wait) {
                if (all == 0) return .{};
                const s = w.shared;
                w.waiting = try s.openLists(keys, brought, input);
                w.waits = true;
                w.looked = if (try w.keepsFrequent(keys, by, input)) .{} else null;
                return w.wait(keys, by, brought, input, 0);
            }
            if (w.codes) |*codes| codes.seen +|= @intCast(all);
            const by_code = if (w.codes) |*codes| try codes.start(&w.own, by, input) else false;
            if (w.lends) return w.lend(by_code, keys, by, brought, input, 0);
            if (!by_code or !w.codes.?.only_counts) return w.addOwn(by_code, keys, by, brought, input, 0);
            const left = try w.codes.?.countKnown(w.scratch.allocator(), &w.own, by, input) orelse {
                w.folded +|= @intCast(all);
                return .{};
            };
            w.folded +|= @intCast(all - countBits(left.keep, &.{}, left.len));
            return w.addOwn(by_code, keys, by, brought, left, 0);
        }

        /// Rows find their groups by the row before them, up to the first that can't. Returns where that is.
        fn takeRuns(w: *Worker, keys: []const c.Column, brought: Brought, input: c.Tile) !usize {
            const s = w.shared;
            const stretches = &s.stretches.?;
            if (stretches.over.load(.monotonic)) return 0;
            if (w.runs == null) w.runs = .{ .part = .init(s.lease.allocator, &s.layout) };
            const runs = &w.runs.?;
            if (runs.segment != input.segment) {
                try w.endRun(runs);
                runs.segment = input.segment;
                runs.way = if (runs.failed) .note else .find;
            }
            if (runs.way == .note) {
                runs.note(keys[0], input, 0);
                return 0;
            }
            // No row that comes this way has NULL, so the groups needn't say it either.
            var key = keys[0];
            key.valid = &.{};
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (true) {
                const first = from;
                const lanes = rows.nextBlock(input, &from, &buffer) orelse {
                    runs.read += input.len;
                    runs.rg_read += input.len;
                    return input.len;
                };
                var room: [rows.block]u32 = undefined;
                var new_room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.each.len];
                const new = runs.find(keys[0], lanes, groups, &new_room) orelse {
                    try runs.fail(&w.own);
                    runs.note(keys[0], input, first);
                    return first;
                };
                if (new.len > 0) {
                    var hashes: [rows.block]u64 = undefined;
                    rows.hash(.{ .columns = &.{key} }, .{ .lanes = new }, .equal, hashes[0..new.len], null);
                    try runs.part.addNew(&.{key}, input, new, hashes[0..new.len]);
                }
                try s.foldBlock(&runs.part, groups, lanes, brought);
                mark(.group_by_run, lanes.each.len);
            }
        }

        /// No more rows come of the row group at hand. So all of its groups but the first and the last are complete, and
        /// those that nobody wants go at once.
        fn endRun(w: *Worker, runs: *Runs) !void {
            const s = w.shared;
            const stretches = &s.stretches.?;
            const found = runs.way == .find and runs.now != null;
            try runs.end(stretches, &w.own);
            const having = s.plan.having orelse return;
            const part = &runs.part;
            if (!found or part.len() <= runs.first or stretches.over.load(.monotonic)) return;
            var arena: std.heap.ArenaAllocator = .init(s.lease.allocator);
            defer arena.deinit();
            const before = part.len();
            var left = before;
            // From the end, as the last group takes the place of one that goes. If there is no room to ask, they stay.
            while (left > runs.first) {
                _ = arena.reset(.retain_capacity);
                const a = arena.allocator();
                const n = @min(left - runs.first, c.Lease.least_rows);
                left -= n;
                const input = part.tile(a, s.parts.schema, left, n) catch |err|
                    if (err == error.OutOfMemory) break else return err;
                const wanted = s.evaluator.eval(having, input, .{ .allocator = a, .bytes = s.lease.bytes }) catch |err|
                    if (err == error.OutOfMemory) break else return err;
                var keep: [(c.Lease.least_rows + 63) / 64]u64 = undefined;
                const any = try passing(keep[0 .. (n + 63) / 64], wanted, input);
                const there = part.len();
                var i = n;
                while (i > 0) {
                    i -= 1;
                    if (!any or !c.isSet(&keep, i)) part.drop(left + i);
                }
                // The reader asks once more about all that stay. Measured, that is only worth it if three quarters go.
                if (there - part.len() < n - n / 4) break;
            }
            if (part.len() == before) return;
            stretches.left_out.store(true, .monotonic);
            mark(.group_left_out, before - part.len());
        }

        /// The rows from `first` on find their groups among this worker's own, as long as there is room for those.
        fn addOwn(
            w: *Worker,
            by_code: bool,
            keys: []const c.Column,
            by: []const c.Column,
            brought: Brought,
            input: c.Tile,
            first: usize,
        ) !Reply {
            const s = w.shared;
            var from = first;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &buffer)) |lanes| {
                _ = try input.position(lanes.each[lanes.each.len - 1]); // the largest, so none of the others overflows either
                if (keys.len == 0) {
                    try s.foldBlock(&w.own, null, lanes, brought);
                    try w.note(null, null, lanes, brought);
                    continue;
                }
                var room: [rows.block]u32 = undefined;
                const groups = room[0..lanes.each.len];
                try w.find(by_code, keys, by, input, lanes, groups);
                try s.foldBlock(&w.own, groups, lanes, brought);
                try w.note(groups, null, lanes, brought);
                w.folded +|= lanes.each.len;
                const by_codes = if (w.codes) |*codes| codes.pays(by_code, w.own.len()) else false;
                const most = if (by_codes)
                    s.lease.bytes / 8 / s.workers.len
                else if (w.close or s.sizes.lists != null and w.fills())
                    s.sizes.closeBy()
                else
                    s.sizes.own;
                // What a row brings goes to groups all over the memory, codes or not, and to read one key again takes less
                // than that. Several keys take more, and rows that are only counted go to the place of their code.
                const judged: Judged = if (by_code and by_codes and (by.len > 1 or w.codes.?.only_counts)) .all else .first;
                if (w.shouldReadTwice(@min(most, s.sizes.own), w.read -| (input.len - from), judged))
                    return .{ .flow = .{ .not_proven = .proof } };
                if (w.own.size() <= most) continue;
                if (s.sizes.lists != null) {
                    if (w.close and w.repeats()) {
                        try w.setAside();
                        continue;
                    }
                    mark(.group_begins_lists, w.own.len());
                    w.freeCodes();
                    try w.own.needSlots();
                    if (w.waiting == null) w.waiting = try s.openLists(keys, brought, input);
                    w.waits = true;
                    w.looked = .{};
                    return w.wait(keys, by, brought, input, from);
                }
                if (s.locks.len > 0) {
                    try w.handOver();
                    const still = if (w.codes) |*codes| try codes.start(&w.own, by, input) else false;
                    return w.lend(still, keys, by, brought, input, from);
                }
            }
            return .{};
        }

        /// Whether to read all rows twice, and make only the groups that are wanted, takes less than to go on. The more
        /// groups the rows make, the sooner it does, and they have to fit into the memory. This is asked at most twice,
        /// when there are more than `most`, as many as the worker keeps to itself: once if judged by `.all` while tiles
        /// come by codes that pay, and once more by `.first` if a chunk falls back to PLAIN or `pays` turns false. Once
        /// judged by `.first`, it is not asked again, since what has been done is worth too much. Their texts count too,
        /// since they are made for nothing if it begins again. `read`: how many rows made these.
        fn shouldReadTwice(w: *Worker, most: usize, read: u64, judged: Judged) bool {
            const s = w.shared;
            const few = s.plan.few orelse return false;
            if (w.judged) |last| if (last == .first or judged == .all) return false;
            const by_runs = if (w.runs) |*r| r.read else 0;
            const groups: u64 = w.own.len();
            const own_read = if (by_runs == 0) read else @max(groups, read -| by_runs);
            if (groups >= 2 * w.doubled[1].made) w.doubled = .{ w.doubled[1], .{ .read = own_read, .made = groups } };
            if (w.own.size() + w.own.texts.bytes <= most) return false;
            w.judged = judged;
            const all = if (s.plan.size) |size| size.rows else std.math.maxInt(u64);
            if (all <= few.rows) return false;
            const made = groups *| s.layout.mostBytes() +| w.own.texts.bytes;
            const before = w.doubled[0];
            const own = all / s.workers.len;
            const left = own -| read;
            // Those that it has made already have cost what they did.
            const coming: u64 = switch (judged) {
                .first => std.math.lossyCast(u64, @as(u128, groups) * left / @max(1, own_read)),
                .all => groupsIn(own_read +| left, own_read, groups, before.read, before.made) -| groups,
            };
            if (w.codes) |*codes| codes.settle(&w.own); // rows that are only counted
            const saved = @as(u128, made) * (groups - w.stay(few, own_read, all)) / @max(1, groups);
            if (saved *| coming / @max(1, groups) > @as(u128, own) * read_again) return true;
            const held_runs: u64 = if (w.runs) |*r| r.part.len() *| s.workers.len else 0;
            const by_all_runs = by_runs *| s.workers.len;
            const in_all = held_runs +| groupsIn(all -| by_all_runs, own_read, groups, before.read, before.made);
            if (@as(u128, made) * in_all / @max(1, groups) <= s.lease.bytes / 2) return false;
            // If footers leave far fewer rows, all their groups may take next to nothing. An eighth isn't worth another
            // read, and with more than that it can still turn out that few of them were needed.
            const to_come = held_runs +| groupsIn(@min(all, s.coming) -| by_all_runs, own_read, groups, before.read, before.made);
            return @as(u128, made) * to_come / @max(1, groups) > s.lease.bytes / 8;
        }

        /// How many of its own groups would be made again if the rows are read twice, as far as `read` of `all` rows can
        /// say. Those are all that have as many rows as the last one wanted, so if most have the same number, reading twice
        /// leaves out next to nothing.
        fn stay(w: *const Worker, few: c.GroupPlan.Few, read: u64, all: u64) usize {
            const groups = w.own.len();
            var have: [256]usize = @splat(0); // how many of them have so many rows, and at the end so many or more
            for (0..groups) |group| have[@min(w.own.total(.count, few.total, group).n, have.len - 1)] += 1;
            var n: usize = 0;
            var rows_each = have.len;
            while (rows_each > 2) {
                rows_each -= 1;
                n += have[rows_each];
                if (n >= few.wanted) return n;
            }
            // Fewer than are wanted have a second row. At this rate there may be enough in the end, and if not, every group
            // with a single row is one of the largest.
            return if (few.alone or @as(u128, n) * all / @max(1, read) >= few.wanted) n else groups;
        }

        /// Whether its own groups will become more than it may have, if the keys keep coming at random. Of n rows with
        /// one of d keys each, about n * n / 2d find a group that is there. Then to go on until it has that many would
        /// be more work: they don't fit into its cache, and in the end each goes to its share all the same.
        fn fills(w: *const Worker) bool {
            const s = w.shared;
            const groups = w.own.len();
            const found = w.folded -| groups;
            if (w.own.size() *| w.folded / 2 <= s.sizes.own *| found) return false;
            // Right after the slots have grown, groups take more than in the end. So they may fit all the same: about
            // groups * (rows / 2found + 1/5) keys come at random. To have them all here is worth it if they come often.
            const keys = @max(groups, w.folded *| groups / 2 / @max(1, found) +| groups / 5);
            return w.own.sizeWith(keys) > s.sizes.own or w.willFold() < worth_its_own *| keys;
        }

        /// About how many rows it will have folded in the end, if all workers get as many and as many of these are left out
        /// as so far. None if nobody knows.
        fn willFold(w: *const Worker) usize {
            const size = w.shared.plan.size orelse return 0;
            const all = @as(u128, size.rows) * w.folded / @max(1, w.read) / w.shared.workers.len;
            return std.math.lossyCast(usize, all);
        }

        /// Whether two rows or more have made one of its own groups, on average.
        fn repeats(w: *const Worker) bool {
            return w.folded / 2 >= w.own.len();
        }

        /// None of the next rows is likely to look for the groups that this worker has.
        fn setAside(w: *Worker) !void {
            const s = w.shared;
            mark(.group_sets_aside, w.own.len());
            try w.asides.ensureUnusedCapacity(s.lease.allocator, 1);
            const room = if (s.sizes.asides_together) w.asides_room.allocator() else s.lease.allocator;
            const aside = try w.own.setAside(room, w.waiting.?.ends.len, s.sizes.closeBy());
            w.asides.appendAssumeCapacity(aside);
            w.aside.bytes += aside.size();
            w.aside.as_groups +|= aside.asGroups();
            w.folded = 0;
            if (w.tooMany()) try w.giveRows();
        }

        /// Whether what waits for its share, be it rows or groups, takes more than it may.
        fn tooMany(w: *Worker) bool {
            const s = w.shared;
            const own = &w.waiting.?;
            const bytes = w.aside.bytes + own.size();
            w.so_far.had.store(std.math.lossyCast(usize, if (s.passes) w.read else w.had), .monotonic);
            w.so_far.waiting.store(w.aside.bytes +| own.filled(), .monotonic);
            var as_groups = w.aside.as_groups +| own.asGroups(&s.layout);
            // Unless all rows wait, the values of a DISTINCT go to its sets.
            const in_sets = own.valuesInSets(&s.layout);
            if (bytes <= own.waiting and as_groups +| in_sets <= s.sizes.as_groups) return false;
            // Once a share has groups, the rows that come to it later look for them all over the memory again.
            if (s.begun_shares.load(.monotonic)) return true;
            if (s.values_wait) {
                // To give rows away costs far more here than elsewhere. So it isn't enough that each could have a group of
                // its own. What the first rows say need not be so for the next ones.
                if (own.rows >= 2 * w.sampled) {
                    w.sampled = own.rows;
                    w.sample = own.sample();
                }
                as_groups = w.sample.of(as_groups);
            }
            // More of the later rows can pass a filter or find a partner. That shows long before the room is full.
            const all = if (s.passes and w.all_wait == true) w.allFit(bytes, s.sizes.all.waiting) else w.all_wait orelse known: {
                const fits = w.allFit(bytes, s.sizes.all.waiting) and w.allFit(as_groups, s.sizes.all.as_groups);
                // The first rows of a file can be unlike the others. So a no isn't final before there are twice as many.
                const early = s.plan.size != null and bytes <= 2 * own.waiting and as_groups <= 2 *| s.sizes.as_groups;
                if (!fits and s.values_wait and early) return false;
                w.all_wait = fits;
                if (fits) {
                    mark(.group_all_wait, own.rows);
                    own.mayTake(s.sizes.all.waiting);
                }
                break :known fits;
            };
            return !all or bytes > s.sizes.all.waiting or as_groups > s.sizes.all.as_groups;
        }

        /// Whether all rows there are will take no more than `most` for each worker, if what waits here takes `now` and the
        /// others are like those that all workers have had. The first one to ask has more waiting than most, so its own rows
        /// don't tell. Some workers get more than others, so there has to be room to spare.
        fn allFit(w: *const Worker, now: usize, most: usize) bool {
            const s = w.shared;
            const size = s.plan.size orelse return false;
            var had: u64 = 0;
            var waiting: u64 = 0;
            for (s.workers) |*one| {
                had +|= one.so_far.had.load(.monotonic);
                waiting +|= one.so_far.waiting.load(.monotonic);
            }
            // A join can make more rows than there were to read.
            const rows_in_all = if (s.passes) @max(size.rows, had) else size.rows;
            const all = @as(u128, waiting) * rows_in_all / @max(1, had);
            const own = w.aside.bytes +| w.waiting.?.filled();
            return all *| now / @max(1, own) / s.workers.len <= most / 3 * 2;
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
            const settled = try w.scratch.allocator().alloc(bool, w.settled.len);
            @memset(settled, false);
            const kept: usize = if (settled.len > 0) @intCast(countBits(input.keep, &.{}, input.len)) else 0;
            for (s.plan.totals, args, 0..) |total, arg, which| {
                if (s.layout.isDistinct(which)) continue;
                if (total.keep != .count) {
                    if (settled.len > 0) {
                        settled[which] = if (arg) |column| switch (total.keep) {
                            inline else => |keep| if (comptime Settled.takes(keep))
                                w.settled[which].is(w.own.total(keep, which, 0).*, column, input.segment, kept)
                            else
                                false,
                        } else false;
                        if (settled[which]) {
                            mark(.group_settled, input.len);
                            continue;
                        }
                    }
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
                .settled = settled,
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
                            const key = of.hashOf(Part.groupIn(name, parts.len));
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

        /// The rows from `first` on wait for their share, but for those whose group is this worker's own.
        fn wait(
            w: *Worker,
            keys: []const c.Column,
            by: []const c.Column,
            brought: Brought,
            whole: c.Tile,
            first: usize,
        ) anyerror!Reply { // since `addOwn` calls it too
            const s = w.shared;
            const values = brought.values; // finer groups never wait
            const lists = &w.waiting.?;
            var from = first;
            var lane_room: [rows.block]u32 = undefined;
            // With a filter of its own a call may want the later row and not the earlier one. And of rows that say themselves
            // where they stand, the later one may be the first of its group.
            const drops = s.values_wait and values.keeps.len == 0 and s.layout.distinct.len <= Repeats.most_values and
                !(s.layout.positions and whole.positions.len > 0);
            const input = if (drops) try w.withoutNulls(keys, by, brought, whole, first) else whole;
            if (drops) w.repeats_seen.next(input.len);
            while (rows.nextBlock(input, &from, &lane_room)) |all| {
                var hash_room: [rows.block]u64 = undefined;
                rows.hash(.{ .columns = by }, all.indices(), .equal, hash_room[0..all.each.len], null);
                var n = try w.addKnown(keys, brought, input, all, &lane_room, &hash_room);
                if (drops) n = try w.dropRepeats(keys, brought, input, n, &lane_room, &hash_room);
                if (n > 0) {
                    mark(.group_waits, n);
                    const texts = lists.waiting / 8;
                    var done: usize = 0;
                    while (done < n) {
                        const lanes: rows.Lanes = .of(lane_room[done..n]);
                        const hashes = hash_room[done..n];
                        done += try lists.add(texts, input, lanes, hashes, &s.layout, keys, values.args, values.keeps);
                        if (w.tooMany()) {
                            if (w.weights.len > 0 and w.isUneven()) return unproven;
                            try w.giveRows();
                        }
                    }
                    if (w.had >= w.weighs_at or shapes.givesUpAfter() != null) if (w.weights.len > 0) {
                        w.weighs_at = 2 * w.had;
                        if (w.isUneven()) return unproven;
                    };
                }
                if (w.looked != null or s.values_wait or !w.repeats()) continue;
                // Its groups had rows enough as long as they were new, and now hardly get any. So it is the rows close
                // to each other that have the same keys, and it's the same with the next ones.
                w.close = true;
                w.waits = false;
                try w.setAside();
                return w.addOwn(false, keys, by, brought, input, from);
            }
            return .{};
        }

        const unproven: Reply = .{ .flow = .{ .not_proven = .proof } };

        /// Whether the values had better not wait, by the rows so far.
        fn isUneven(w: *Worker) bool {
            const s = w.shared;
            if (s.plan.values_wait != .unless_uneven) return false;
            w.weigh();
            if (shapes.givesUpAfter()) |after| return s.blocks_waited.fetchAdd(1, .monotonic) >= after;
            if (w.canSpread()) return false;
            const size = s.plan.size orelse return false;
            // Once some have been given away, much of the work is done, and to begin again only pays early.
            if (s.begun_shares.load(.monotonic) and w.read *| s.workers.len > size.rows / 2) return false;
            return s.isUneven(.in_common);
        }

        /// Whether long lists can still be shared out in the drain: if all rows wait until then. The chunks of a few
        /// rows are nearly empty and don't say how much room all of them need. So it's a yes until `tooMany` asks.
        fn canSpread(w: *const Worker) bool {
            const s = w.shared;
            return s.spreads and !s.begun_shares.load(.monotonic) and (w.all_wait orelse true);
        }

        fn weigh(w: *Worker) void {
            if (w.waiting) |*lists| lists.countInto(w.given[0..lists.ends.len], w.weights[0..lists.ends.len]);
            w.weighed.store(std.math.lossyCast(usize, w.read), .monotonic);
        }

        /// One in so many rows: keys at or above this share keep their own group and bitmap while values wait.
        const frequent_share = 64;

        /// Values wait for all others of their group, and one with very many rows would be work for one worker alone. So
        /// keys that many of the first rows have get a group of this worker's own, and their values a bit each. Whether
        /// there are any. A row whose values don't all have one waits like any other.
        fn keepsFrequent(w: *Worker, keys: []const c.Column, by: []const c.Column, input: c.Tile) !bool {
            for (w.shared.layout.distinct) |spec| if (spec.near == null) return false;
            var room: [4 * rows.block]struct { hash: u64, lane: u32 } = undefined;
            var n: usize = 0;
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (n + rows.block <= room.len) {
                const some = rows.nextBlock(input, &from, &lane_room) orelse break;
                var hashes: [rows.block]u64 = undefined;
                rows.hash(.{ .columns = by }, some.indices(), .equal, hashes[0..some.each.len], null);
                for (some.each, hashes[0..some.each.len]) |lane, hash| {
                    room[n] = .{ .hash = hash, .lane = lane };
                    n += 1;
                }
            }
            const all = room[0..n];
            std.mem.sortUnstable(@TypeOf(room[0]), all, {}, struct {
                fn before(_: void, x: @TypeOf(room[0]), y: @TypeOf(room[0])) bool {
                    return if (x.hash == y.hash) x.lane < y.lane else x.hash < y.hash;
                }
            }.before);
            var first: usize = 0;
            while (first < n) {
                var end = first + 1;
                while (end < n and all[end].hash == all[first].hash) end += 1;
                if (end - first >= @max(frequent_share / 8, n / frequent_share))
                    _ = try w.own.findOne(keys, all[first].lane, all[first].hash, try input.position(all[first].lane));
                first = end;
            }
            w.frequent = w.own.len();
            for (0..w.bits.len) |which| try w.haveBits(which);
            return w.frequent > 0;
        }

        /// Of rows that have `found` a group here, only those stay whose DISTINCT values all have a bit there.
        fn keepFitting(w: *const Worker, brought: Brought, all: rows.Lanes, groups: []const u32, found: []bool) void {
            const of = brought.values;
            for (groups, found) |group, *is| is.* = is.* and group < w.frequent;
            for (w.shared.layout.distinct, w.bits) |spec, *bits| {
                const arg = of.args[spec.first_total] orelse continue;
                const keep: []const u64 = if (of.keeps.len > 0) of.keeps[spec.first_total] else &.{};
                switch (Block(i64).of(arg, all)) {
                    inline else => |from| for (all.each, groups, found, 0..) |lane, group, *is, i| {
                        if (!is.* or !c.isSet(keep, lane) or !c.isSet(arg.valid, lane)) continue;
                        is.* = bits.*.?.fits(group, from.at(i).?);
                    },
                }
            }
        }

        /// Add those of `all` whose group is this worker's own. With keys of which some are in most rows, these are
        /// never in a list, where they would all be one share's. Returns how many are left, and moves these to the
        /// front.
        fn addKnown(
            w: *Worker,
            keys: []const c.Column,
            brought: Brought,
            input: c.Tile,
            all: rows.Lanes,
            lanes: *[rows.block]u32,
            hashes: *[rows.block]u64,
        ) !usize {
            const s = w.shared;
            const len = all.each.len;
            const looked = if (w.looked) |*looked| looked else return len;
            var group_room: [rows.block]u32 = undefined;
            var found_room: [rows.block]bool = undefined;
            w.own.lookUp(keys, all, hashes[0..len], group_room[0..len], found_room[0..len]);
            if (s.values_wait) w.keepFitting(brought, all, group_room[0..len], found_room[0..len]);
            var known_room: [rows.block]u32 = undefined;
            var known: usize = 0;
            var left: usize = 0;
            for (0..len) |i| {
                const lane = lanes[i];
                known_room[known] = lane;
                group_room[known] = group_room[i];
                lanes[left] = lane;
                hashes[left] = hashes[i];
                known += @intFromBool(found_room[i]);
                left += @intFromBool(!found_room[i]);
            }
            looked.rows += len;
            looked.found += known;
            if (looked.rows >= s.sizes.look) {
                const every: usize = if (s.values_wait) frequent_share else 4;
                w.looked = if (looked.found *| every < looked.rows) null else .{};
            }
            if (known == 0) return left;
            mark(.group_found_own, known);
            try w.own.beginBy(input, known_room[0..known], group_room[0..known], w.own.latest);
            try s.foldBlock(&w.own, group_room[0..known], .of(known_room[0..known]), brought);
            if (s.values_wait) try w.note(group_room[0..known], null, .of(known_room[0..known]), brought);
            return left;
        }

        /// No more rows find their groups by codes. Those that were only counted go to their groups.
        fn freeCodes(w: *Worker) void {
            if (w.codes) |*codes| {
                codes.settle(&w.own);
                codes.deinit();
            }
            w.codes = null;
        }

        /// Whether there may be more groups of this worker's own while values wait. The rows that do need most of the memory.
        fn hasRoom(w: *const Worker) bool {
            const s = w.shared;
            return w.own.size() + w.own.texts.bytes < @min(s.sizes.closeBy(), s.lease.bytes / 32 / s.workers.len);
        }

        /// The rows from `first` on that bring a DISTINCT call a value. The others need not wait: they go to groups of this
        /// worker's own, as long as there is room.
        fn withoutNulls(
            w: *Worker,
            keys: []const c.Column,
            by: []const c.Column,
            brought: Brought,
            input: c.Tile,
            first: usize,
        ) !c.Tile {
            const s = w.shared;
            if (!w.hasRoom()) {
                w.freeCodes();
                return input;
            }
            for (s.layout.distinct) |spec| {
                const arg = brought.values.args[spec.first_total] orelse return input;
                if (arg.valid.len == 0) return input;
            }
            const words = try w.scratch.allocator().alloc(u64, 2 * ((input.len + 63) / 64));
            const with = words[0 .. words.len / 2];
            const without = words[with.len..];
            var nulls: usize = 0;
            for (with, without, 0..) |*some, *none, i| {
                some.* = 0;
                for (s.layout.distinct) |spec| some.* |= brought.values.args[spec.first_total].?.valid[i];
                const last = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - @min(64, input.len - 64 * i));
                const kept = if (input.keep.len > 0) input.keep[i] else last;
                none.* = kept & ~some.*;
                some.* &= kept;
                nulls += @popCount(none.*);
            }
            if (nulls == 0) return input;
            var others = input;
            others.keep = without;
            if (w.codes) |*codes| codes.seen +|= nulls;
            const by_code = if (w.codes) |*codes| try codes.start(&w.own, by, input) else false;
            var from = first;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(others, &from, &lane_room)) |lanes| {
                var group_room: [rows.block]u32 = undefined;
                const groups = group_room[0..lanes.each.len];
                try w.find(by_code, keys, by, input, lanes, groups);
                try s.foldBlock(&w.own, groups, lanes, brought);
                if (w.hasRoom()) continue;
                // The rest wait after all.
                for (with[from / 64 ..], without[from / 64 ..], 0..) |*some, none, i|
                    some.* |= if (i == 0) none >> @intCast(from % 64) << @intCast(from % 64) else none;
                break;
            }
            // The other rows look for their groups by the keys, and a new grid takes away what that needs.
            try w.own.needSlots();
            others.keep = with;
            return others;
        }

        /// Of the first `n` lanes those stay in front that bring a DISTINCT call something new, as far as this tile tells.
        /// Whatever else the others bring goes to groups of this worker's own. Once these have all their room there are no
        /// more, and a row without one stays too. Returns how many stay.
        fn dropRepeats(
            w: *Worker,
            keys: []const c.Column,
            brought: Brought,
            input: c.Tile,
            n: usize,
            lanes: *[rows.block]u32,
            hashes: *[rows.block]u64,
        ) !usize {
            const s = w.shared;
            const seen = &w.repeats_seen;
            const values = brought.values;
            if (n == 0) return n;
            var room: [Repeats.most_values]?c.Column = undefined;
            const args = room[0..s.layout.distinct.len];
            for (args, s.layout.distinct) |*arg, spec| arg.* = values.args[spec.first_total];
            var left = try seen.sort(s.lease.allocator, keys, args, lanes[0..n], hashes[0..n]);
            if (left < n and s.has_others) {
                var group_room: [rows.block]u32 = undefined;
                const groups = group_room[0 .. n - left];
                if (w.hasRoom()) {
                    try w.own.findAll(keys, input, .of(lanes[left..n]), hashes[left..n], groups);
                } else {
                    var found: [rows.block]bool = undefined;
                    w.own.lookUp(keys, .of(lanes[left..n]), hashes[left..n], groups, found[0..groups.len]);
                    left = Repeats.keep(lanes[0..n], hashes[0..n], left, groups, found[0..groups.len]);
                }
                // An earlier row of its group stays, or is there already. So none of these is the first one.
                if (left < n) try s.foldBlock(&w.own, groups[0 .. n - left], .of(lanes[left..n]), brought);
            }
            seen.learn(n - left);
            mark(.group_drops_repeats, n - left);
            return left;
        }

        /// There is no more room for its rows to wait, so they go to the shares.
        fn giveRows(w: *Worker) !void {
            const s = w.shared;
            mark(.group_gives_rows, w.waiting.?.rows);
            s.begun_shares.store(true, .monotonic);
            if (s.locks.len == 0) {
                try w.giveTo(&s.parts.list[0], 0, 1, ToSets{ .worker = w, .share = 0 });
            } else {
                const left = try w.scratch.allocator().alloc(u32, s.locks.len);
                for (left, w.n * 4..) |*share, n| share.* = @intCast(n % left.len);
                var turns: turns_of.Turns = .{ .locks = s.locks, .left = left };
                while (turns.next()) |share| {
                    defer s.locks[share].give();
                    try w.giveTo(&s.parts.list[share], share, s.locks.len, ToSets{ .worker = w, .share = share });
                }
            }
            const m = @min(w.given.len, w.waiting.?.ends.len);
            for (w.given[0..m], w.weights[0..m]) |*given, *all| given.* = all.load(.monotonic); // see `wait`
            w.waiting.?.clear();
            w.freeAsides();
            w.aside = .{};
        }

        /// The groups of runs aren't whole, so they go where the others are: some at a time, and then the room for these
        /// is free.
        fn quitRuns(w: *Worker) !void {
            const part = if (w.runs) |*runs| &runs.part else return;
            const some = @max(part.len() / 8, rows.block);
            if (part.len() > 0) try w.own.needSlots();
            while (part.len() > 0) {
                const left = part.len() -| some;
                try w.own.takeRange(part, left, part.len());
                part.dropFrom(left);
            }
        }

        /// How many groups what waits for share `n` of `shares` here can make: those it set aside are known, and of its
        /// rows each share has about as many.
        fn mostFor(w: *const Worker, n: usize, shares: usize) usize {
            const lists = if (w.waiting) |*some| some else return 0;
            const each = lists.ends.len / shares;
            var most = lists.rows / shares;
            for (w.asides.items) |*aside| most += aside.first[(n + 1) * each] - aside.first[n * each];
            return most;
        }

        /// Where the values of waiting rows go whose groups may get more later on. `worker` is who adds them.
        const ToSets = struct {
            worker: *Worker,
            share: usize,

            pub fn add(
                to: ToSets,
                comptime lane: c.Lane,
                spec: groups_of.Layout.Distinct,
                hashes: []const u64,
                groups: []u32,
                rests: []const distinct.Rest(lane),
            ) !void {
                const w = to.worker;
                const s = w.shared;
                for (groups) |*group| group.* = try Part.nameOf(to.share, s.parts.list.len, group.*);
                try w.addPairs(lane, s.layout.total_distinct[spec.first_total].?, hashes, groups, rests);
            }
        };

        /// How many rows wait in one list.
        fn rowsFor(w: *Worker, list: usize) usize {
            return rowsIn(&w.waiting, list);
        }

        fn rowsIn(its: *?Lists, list: usize) usize {
            var n: usize = 0;
            var walk = if (its.*) |*lists| lists.of(list) else return 0;
            while (walk.next()) |some| n += some.len;
            return n;
        }

        /// Add what waits for share `n` of `shares` here. There are as many lists, or more. `sets`: as for
        /// `Part.takeRows`.
        fn giveTo(w: *Worker, part: *Part, n: usize, shares: usize, sets: anytype) !void {
            const lists = if (w.waiting) |*some| some else return;
            const form = &w.shared.form.?;
            const each = lists.ends.len / shares;
            if (each > 1) try part.expect(w.mostFor(n, shares));
            for (w.asides.items) |*aside|
                try part.takeRange(&aside.part, aside.first[n * each], aside.first[(n + 1) * each]);
            for (n * each..(n + 1) * each) |list| {
                var walk = lists.of(list);
                while (walk.next()) |some| try part.takeRows(form, some, sets);
            }
        }

        /// From here on this worker's rows go to the shares.
        fn handOver(w: *Worker) !void {
            const s = w.shared;
            s.begun_shares.store(true, .monotonic);
            mark(.group_hands_over, w.own.len());
            if (w.codes) |*codes| codes.settle(&w.own);
            const a = s.lease.allocator;
            var shares = try w.own.share(a, s.locks.len);
            defer shares.deinit(a);
            if (w.pairs.len > 0) try w.names.resize(a, w.own.len());
            for (s.locks, 0..) |*lock, n| {
                lock.take();
                defer lock.give();
                try w.takeTo(&s.parts.list[n], n, shares.of(n));
            }
            for (w.pairs, 0..) |_, which| try w.give(which);
            w.freeMarks();
            w.freeBits();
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
                    rows.hash(.{ .columns = by }, some.indices(), .equal, theirs, null);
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
                    try s.addTo(share, codes, keys, by, brought, input, its_lanes, its_hashes, its_groups);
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
                if (try codes.findAll(&w.own, keys, by, input, lanes, groups))
                    return mark(if (by.len == 1) .group_by_code else .group_by_grid, lanes.each.len);
                if (codes.no_grid) {
                    codes.deinit();
                    w.codes = null;
                }
            };
            mark(.group_by_key, lanes.each.len);
            if (w.codes) |*codes| codes.asked +|= lanes.each.len;
            var room: [rows.block]u64 = undefined;
            const hashes = room[0..lanes.each.len];
            rows.hash(.{ .columns = by }, lanes.indices(), .equal, hashes, null);
            try w.own.findAll(keys, input, lanes, hashes, groups);
        }

        /// Keep the values that DISTINCT calls get from a block of rows, each once for its group. `hashes` are those of
        /// the rows' keys, for groups that aren't this worker's own.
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
                    .totals, .times => return,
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
                if (n == 0) continue;
                if (hashes == null and which < w.bits.len) if (w.bits[which]) |*bits| {
                    const all = n;
                    try w.haveBits(which);
                    n = switch (Block(i64).of(arg, .of(lane_room[0..n]))) {
                        inline else => |from| bits.take(from, lane_room[0..n], group_room[0..n]),
                    };
                    mark(if (bits.shared) .distinct_bits_shared else .distinct_bits, all - n);
                };
                // Those that are marked come only from the worker's own groups.
                if (marks) |own| {
                    const all = n;
                    n = own.fresh(arg.data.dictionary.codes, lane_room[0..n], group_room[0..n]);
                    mark(.distinct_marked, all - n);
                }
                if (hashes == null) for (group_room[0..n], key_room[0..n]) |group, *key| {
                    key.* = w.own.hashOf(group);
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
            try w.addPairs(lane, which, hashes, groups, rests);
        }

        fn addPairs(
            w: *Worker,
            comptime lane: c.Lane,
            which: usize,
            hashes: []const u64,
            groups: []const u32,
            rests: []const distinct.Rest(lane),
        ) !void {
            var at: usize = 0;
            while (true) {
                at += try w.pairs[which].add(lane, w.shared.lease.allocator, hashes[at..], groups[at..], rests[at..]);
                if (at == hashes.len) return;
                try w.give(which);
            }
        }

        /// Its own values of one DISTINCT argument go to those that all workers have in common.
        fn give(w: *Worker, which: usize) !void {
            const s = w.shared;
            const own = &w.pairs[which];
            mark(.distinct_shared, own.len);
            const a = s.lease.allocator;
            // With one worker its groups are the only share, and called there as they are here. Once it `lends`, the
            // groups of its rows are the shares', and those of rows that have waited always are.
            const known = s.parts.list.len == 1 or w.lends or s.values_wait;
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
                const share = Part.shareOf(w.own.hashOf(group), shares.len);
                w.shared.locks[share].take();
                defer w.shared.locks[share].give();
                const number = try shares[share].findThat(&w.own, @intCast(group));
                w.names.appendAssumeCapacity(try Part.nameOf(share, shares.len, number));
            }
        }

        /// See to it that each of its groups has words for the values of a DISTINCT argument, if there is room.
        fn haveBits(w: *Worker, which: usize) !void {
            const s = w.shared;
            const a = s.lease.allocator;
            const bits = &w.bits[which].?;
            const n = if (s.values_wait) w.frequent else w.own.len();
            // Groups whose rows wait can still be left in other shares than these.
            const may_share = s.locks.len > 0 and !s.values_wait;
            if (!bits.shared and try bits.have(a, n, may_share)) return;
            const list = &bits.by_group.list;
            if (bits.shared and list.items.len == n) return;
            try w.nameGroups();
            if (bits.shared) {
                try list.ensureTotalCapacity(a, n);
                for (list.items.len..n) |group| list.appendAssumeCapacity(try w.sharedBits(which, group, false));
                return;
            }
            var all: distinct.ByGroup = .{};
            errdefer all.list.deinit(a);
            try all.list.ensureTotalCapacity(a, n);
            for (0..n) |group| all.list.appendAssumeCapacity(try w.sharedBits(which, group, bits.by_group.of(group) != null));
            for (list.items, all.list.items[0..list.items.len]) |own, to| if (own) |words|
                distinct.unite(to.?, words[0..bits.near.words()]);
            bits.share(a, all);
        }

        fn sharedBits(w: *Worker, which: usize, group: usize, must: bool) !?[*]u64 {
            const s = w.shared;
            const shares = s.parts.list;
            const share = Part.shareIn(w.names.items[group], shares.len);
            s.locks[share].take();
            defer s.locks[share].give();
            return shares[share].bitsOf(which, Part.groupIn(w.names.items[group], shares.len), &s.bits_room, must);
        }

        /// Add some of its own groups to a share. Only for who has its lock, or in the drain has taken it.
        fn takeTo(w: *Worker, part: *Part, share: usize, groups: []const u32) !void {
            const names: ?Part.Names = if (w.names.items.len == 0) null else //
                .{ .by_group = w.names.items, .share = share, .shares = w.shared.parts.list.len };
            try part.takeAll(&w.own, groups, names);
            for (w.bits, 0..) |*some, which| if (some.*) |*bits| if (!bits.shared) for (groups) |group| {
                const words = bits.by_group.of(group) orelse continue;
                try part.takeBits(which, try part.findThat(&w.own, group), words[0..bits.near.words()], &w.shared.bits_room);
            };
        }

        /// Rows with the same value of a group come to the same piece, whoever has them.
        fn spreadRows(w: *Worker, long: Long) !void {
            const s = w.shared;
            const lists = if (w.waiting) |*some| some else return;
            const spec = s.layout.distinct[0];
            const form = &s.form.?;
            w.spread = try .init(s.lease.allocator, form, long.plan, 0);
            for (0..lists.ends.len) |list| {
                if (!s.isLong(list, long.all)) continue;
                var walk = lists.of(list);
                while (walk.next()) |its| {
                    var from: usize = 0;
                    while (from < its.len) : (from += rows.block) {
                        const some = its.part(from, @min(rows.block, its.len - from));
                        var room: [rows.block]u64 = undefined;
                        const by = room[0..some.len];
                        switch (spec.lane) {
                            inline else => |lane| switch (some.values(rows.Of(lane), form, form.of_total[spec.first_total].?)) {
                                inline else => |values| for (by, 0..) |*to, i| {
                                    // A row without a value can go to any piece, so these take turns.
                                    to.* = if (values.at(i)) |x| distinct.pieceOf(lane, x, some.row(i)[0]) else @as(u64, i) << 58;
                                },
                            },
                        }
                        try w.spread.?.copy(some, by);
                        mark(.group_spread, some.len);
                    }
                }
                lists.forget(list);
            }
        }

        fn gatherRows(w: *Worker, piece: usize) !void {
            const s = w.shared;
            var coming: usize = 0;
            for (s.workers) |*from| coming += rowsIn(&from.spread, piece);
            if (coming == 0) return;
            try w.own.expectValues(coming, s.mostSeen());
            for (s.workers) |*from| if (from.spread) |*lists| {
                var walk = lists.of(piece);
                while (walk.next()) |some| try w.own.takeRows(&s.form.?, some, {});
            };
        }

        fn freeAsides(w: *Worker) void {
            for (w.asides.items) |*aside| aside.deinit();
            w.asides.clearRetainingCapacity();
            _ = w.asides_room.reset(.free_all);
        }

        /// It has nothing any more that a share could need.
        fn freeOwn(w: *Worker) void {
            w.freeAsides();
            w.asides.clearAndFree(w.shared.lease.allocator);
            if (w.waiting) |*lists| lists.deinit();
            w.waiting = null;
            w.repeats_seen.deinit(w.shared.lease.allocator);
            if (w.spread) |*lists| lists.deinit();
            w.spread = null;
            if (w.shares) |*shares| shares.deinit(w.shared.lease.allocator);
            w.shares = null;
            w.own.deinit();
            if (w.runs) |*runs| runs.deinit();
            w.runs = null;
        }

        fn free(w: *Worker) void {
            w.freePairs();
            w.shared.lease.allocator.free(w.weights);
            w.weights = &.{};
            w.shared.lease.allocator.free(w.given);
            w.given = &.{};
            w.names.clearAndFree(w.shared.lease.allocator);
            w.scratch.release();
            w.programs.deinit(w.shared.lease.allocator);
            if (w.sieve) |*sieve| sieve.deinit();
            w.sieve = null;
            if (w.codes) |*codes| codes.deinit();
            w.codes = null;
            w.taken.deinit(w.shared.lease.allocator);
            w.shared.lease.allocator.free(w.settled);
            w.settled = &.{};
            w.freeOwn();
        }

        fn freePairs(w: *Worker) void {
            const a = w.shared.lease.allocator;
            for (w.pairs) |*set| set.deinit(a);
            a.free(w.pairs);
            w.pairs = &.{};
            w.freeBits();
            w.freeMarks();
        }

        fn freeBits(w: *Worker) void {
            const a = w.shared.lease.allocator;
            for (w.bits) |*some| if (some.*) |*bits| bits.deinit(a);
            a.free(w.bits);
            w.bits = &.{};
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
            const shares = s.shares;
            // The same for all workers: none has more to come, so none gives any rows away from here on.
            const all_come = s.countsAtOnce();
            const no_values = s.pairs.len == 0 or all_come;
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
                .spread => {
                    try w.spreadRows(s.longLists().?);
                    w.stage = .gather;
                },
                .gather => {
                    const pieces = s.longLists().?.plan.shares;
                    while (s.next(.gather, pieces)) |n| try w.gatherRows(n);
                    w.own.dropSeen();
                    w.gathered = true;
                    w.stage = .sort;
                },
                .end_runs => {
                    if (w.runs) |*runs| try w.endRun(runs);
                    w.stage = .quit_runs;
                },
                .quit_runs => {
                    const stretches = &s.stretches.?;
                    if (stretches.over.load(.monotonic) and stretches.left_out.load(.monotonic))
                        return .{ .not_proven = .proof };
                    if (!s.runsAreWhole()) try w.quitRuns();
                    w.stage = .sort;
                },
                .sort => {
                    w.freeCodes();
                    // If there were pieces, all of them have been counted.
                    if (w.spread) |*lists| lists.deinit();
                    w.spread = null;
                    // Once some have been given away, no worker is left alone with the values of the others.
                    if (w.weights.len > 0 and !w.gathered and !s.begun_shares.load(.monotonic)) {
                        if (!w.weighed_all) {
                            w.weigh();
                            w.weighed_all = true;
                            return .again;
                        }
                        const may_give_up = s.plan.values_wait == .unless_uneven;
                        if (may_give_up and shapes.givesUpAfter() != null) return .{ .not_proven = .proof };
                        if (s.longLists() != null) {
                            w.stage = .spread;
                            return .again;
                        }
                        if (may_give_up and s.isUneven(.all)) return .{ .not_proven = .proof };
                    }
                    w.scratch.release();
                    w.programs.deinit(a);
                    w.freeMarks();
                    if (w.runs) |*runs| if (s.runsAreWhole()) try runs.part.finish();
                    if (shares.len == 1 and w.waiting == null) {
                        std.mem.swap(Part, &w.own, &shares[0]);
                        // The groups are called what they were, so their bits can go along.
                        for (w.bits, 0..) |*some, which| if (some.*) |*bits| try shares[0].giveBits(which, &bits.by_group);
                        w.freeBits();
                        try shares[0].addBits();
                        w.stage = if (no_values) .finish else .share;
                        return .again;
                    }
                    w.own.dropSlots();
                    w.shares = try w.own.share(a, s.ranges());
                    if (s.leavesShares()) return .done;
                    if (!no_values) try w.names.resize(a, w.own.len());
                    w.stage = .take;
                },
                .take => {
                    while (s.next(.take, shares.len)) |n| {
                        if (no_values)
                            try s.takeShare(&shares[n], n, shares.len, {})
                        else
                            try s.takeShare(&shares[n], n, shares.len, Worker.ToSets{ .worker = w, .share = n });
                        if (no_values) try s.finish(n);
                    }
                    w.stage = if (no_values) .deal else .share;
                },
                .share => {
                    for (w.pairs, s.pairs, 0..) |*own, *shared, which| {
                        // One worker that never had to give any has them all.
                        if (own.len == 0 or (shares.len == 1 and shared.sets.len == 0 and s.plan.purpose == .answers)) continue;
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
                        if (s.plan.purpose == .answers) sets[n % each].deinit(a);
                    }
                    w.stage = .finish;
                },
                .finish => {
                    while (s.next(.finish, shares.len)) |n| try s.finish(n);
                    w.stage = .deal;
                },
                .deal => {
                    w.freeOwn();
                    if (s.plan.order != .appearance) return .done;
                    while (s.next(.deal, s.parts.list.len)) |n| try s.parts.deal(a, n);
                    w.stage = .number;
                },
                .number => {
                    var sorting: groups_of.Parts.Sorting = .empty;
                    defer sorting.deinit(a);
                    while (s.next(.number, s.parts.pieces)) |n| try s.parts.number(a, &sorting, n);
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
        const shares = s.shares;
        try shares[share].finish();
        if (s.finished.fetchAdd(1, .acq_rel) + 1 < shares.len) return;
        if (s.runsAreWhole()) try s.addRuns();
        if (s.plan.order == .appearance) try s.parts.cut(s.lease.allocator);
    }

    pub fn expects(s: *Group, most: u64) !void {
        s.coming = most;
        const its = s.plan.numbers orelse return;
        // They can take no more than they do now, whatever comes. The attempt with fixed sizes takes no part of the
        // memory.
        if (!s.lease.least and most >= its.rows) {
            std.debug.assert(s.finer == null and s.by == null and s.cells == null and s.plan.keys.len == 1);
            s.numbers = try .init(s.lease.allocator, its.span, s.lease.bytes / 8);
        }
        if (s.numbers == null) try s.goByRunsOrCodes();
    }

    /// What else can spare the workers' tables something, where no key has a bit.
    fn goByRunsOrCodes(s: *Group) !void {
        const plan, const lease, const workers = .{ s.plan, s.lease, s.workers.len };
        const only_counts = for (plan.totals) |total| {
            if (total.keep != .count or total.arg != null or total.filter != null) break false;
        } else true;
        // With fixed sizes a query needs the same at every limit, so nothing goes by how the rows lie. Beside
        // `GroupPlan.few`, only pure row counts go by runs: payload totals are cheaper to skip in a two-pass read than
        // to materialize for every group.
        if (plan.apart) |most| if (s.sizes.lists != null and s.layout.distinct.len == 0 and s.layout.hashed and
            s.layout.keys[0].lane == .int and s.cells == null and (plan.few == null or only_counts) and
            plan.purpose == .answers and plan.order != .kept and !lease.least and s.runsFit(most))
        {
            s.stretches = .{};
            for (s.workers) |*w| w.stage = .end_runs;
        };
        // Some of the keys can be enough for codes, and all of them, which count if a table has a row twice, too many.
        const by_codes = plan.loop == .coded and
            (if (s.by) |some| some.len else plan.keys.len) <= group_coded.most_keys;
        if (by_codes) for (s.workers) |*w| {
            // They take up to an eighth of this, see `hasRoom`.
            const memory = if (s.values_wait) lease.bytes / 4 else lease.bytes;
            w.codes = try .init(lease.allocator, s.parts.schema[0..plan.keys.len], s.by, workers, memory);
            if (plan.size) |size| w.codes.?.coming = .{
                .rows = std.math.lossyCast(usize, size.rows / workers),
                .alike = std.math.lossyCast(usize, size.rows / @max(1, size.segments)),
            };
            w.codes.?.only_counts = only_counts;
        };
    }

    /// Whether there is room for the groups of runs, if there are so many. Nobody asks again once rows have come: to give
    /// up on the way takes longer than not to begin. How long texts are nobody knows.
    fn runsFit(s: *const Group, groups: u64) bool {
        for (s.plan.totals) |total| if (total.keep == .min_bytes or total.keep == .max_bytes) return false;
        const each = s.layout.nothing.len * @sizeOf(u64) + if (s.layout.positions) @as(usize, @sizeOf(c.Position)) else 0;
        return groups *| each / s.workers.len <= s.sizes.all.as_groups;
    }

    /// Whether nobody else has a row of the groups that were found by the row before. Once no more rows come, this is
    /// the same for all workers.
    fn runsAreWhole(s: *const Group) bool {
        const stretches = if (s.stretches) |*some| some else return false;
        if (stretches.over.load(.monotonic)) return false;
        var found: u64 = 0;
        var all: u64 = 0;
        for (s.workers) |*w| {
            if (w.runs) |*runs| found +|= runs.found;
            all +|= w.had;
        }
        // For a few it isn't worth it to finish the shares of all others at once: see `leavesShares`.
        return found > 0 and found >= all / 2;
    }

    /// They need no share, so each worker's are a part by themselves. Another worker may only now look for a share, so
    /// `shares` stays as it is.
    fn addRuns(s: *Group) !void {
        var n: usize = 0;
        for (s.workers) |*w| n += @intFromBool(w.runs != null and w.runs.?.part.len() > 0);
        const all = try s.lease.allocator.alloc(Part, s.shares.len + n);
        @memcpy(all[0..s.shares.len], s.shares);
        n = s.shares.len;
        for (s.workers) |*w| if (w.runs) |runs| if (runs.part.len() > 0) {
            all[n] = runs.part;
            w.runs = null;
            n += 1;
        };
        s.parts.list = all;
    }

    /// Whether the drain leaves the shares to who reads them: only if the reader takes them in any order, and if
    /// nothing can fail in one that would be read after others are through. The same for all workers, since none has
    /// more to come.
    fn leavesShares(s: *const Group) bool {
        // Those of runs are finished as they are.
        return !s.begun_shares.load(.monotonic) and s.mayLeaveShares() and !s.runsAreWhole();
    }

    /// What the plan has to say about that.
    fn mayLeaveShares(s: *const Group) bool {
        if (s.plan.order == .appearance or s.plan.order == .kept) return false;
        // Nor may a reader have any before it's sure that these are the ones.
        if (s.layout.distinct.len > 0 and !s.values_wait or s.layout.hasLast() or s.cells != null) return false;
        return for (s.layout.answers) |answer| {
            if (s.layout.canFail(answer)) break false;
        } else true;
    }

    /// Rows up to this average byte width (fixed words plus copied texts) use the finer phase 0 share count.
    const narrow_row_bytes = 64;

    fn hasListText(s: *const Group) bool {
        if (!s.layout.hashed) for (s.layout.keys) |key| if (key.lane == .bytes) return true;
        if (s.form) |form| for (form.values) |val| if (val.lane == .bytes) return true;
        return false;
    }

    fn openLists(s: *Group, keys: []const c.Column, brought: Brought, input: c.Tile) !Lists {
        const width = s.chosen.load(.acquire) orelse pick: {
            const plan = if (s.narrowRows(keys, brought, input)) &s.sizes.narrow.? else &s.sizes.lists.?;
            if (s.chosen.cmpxchgStrong(null, plan, .acq_rel, .acquire)) |other| break :pick other.?;
            break :pick plan;
        };
        var lists: Lists = try .init(s.lease.allocator, &s.form.?, width.plan, keys.len + s.form.?.values.len);
        lists.waiting = width.waiting;
        return lists;
    }

    fn narrowRows(s: *const Group, keys: []const c.Column, brought: Brought, input: c.Tile) bool {
        var from: usize = 0;
        var room: [rows.block]u32 = undefined;
        const lanes = rows.nextBlock(input, &from, &room) orelse return false;
        var texts: usize = 0;
        if (!s.layout.hashed) for (keys, s.layout.keys) |key, own| {
            if (own.lane == .bytes) texts +|= sampleTextBytes(key, lanes, &.{});
        };
        if (brought == .values) for (s.form.?.values) |val| {
            if (val.lane != .bytes) continue;
            const arg = brought.values.args[val.total] orelse continue;
            const keeps = brought.values.keeps;
            texts +|= sampleTextBytes(arg, lanes, if (keeps.len == 0) &.{} else keeps[val.total]);
        };
        return s.form.?.words.get(.nothing) * @sizeOf(u64) +| texts / lanes.each.len <= narrow_row_bytes;
    }

    fn sampleTextBytes(col: c.Column, lanes: rows.Lanes, mask: []const u64) usize {
        var total: usize = 0;
        switch (Block(c.Text).of(col, lanes)) {
            inline else => |blk| for (lanes.each, 0..) |lane, i| if (c.isSet(mask, lane)) {
                if (blk.at(i)) |text| total +|= text.len;
            },
        }
        return total;
    }

    /// Whether one share has much more of the waiting rows than each worker would get. `.all` of them, or those so far that
    /// workers have `.in_common`.
    fn isUneven(s: *const Group, which: enum { all, in_common }) bool {
        const lists = (s.chosen.load(.acquire) orelse return false).plan.shares;
        const each = lists / s.parts.list.len;
        var weighed: u64 = 0;
        var read: u64 = 0;
        var counted: u64 = 0;
        for (s.workers) |*w| {
            const n = w.weighed.load(.monotonic);
            read += n;
            counted += @intFromBool(n > 0);
            for (w.weights[0..lists]) |*waiting| weighed += waiting.load(.monotonic);
        }
        if (which == .in_common and (counted < 2 or weighed < 4 * least_weighed)) return false;
        // After a filter there can be so few that one worker is through with them before all have read the file again. If
        // the groups to make are known, the other way would even make all of them.
        const all = @max(weighed, if (s.cells != null) read else read / 3);
        for (0..s.parts.list.len) |share| {
            var own: u64 = 0;
            for (share * each..(share + 1) * each) |list|
                own += if (which == .all) s.weightOf(list).all else s.weightOf(list).inCommon(counted);
            if (own *| s.workers.len / 3 > all / 2) return true;
        }
        return false;
    }

    /// Whether a list has more than half of what each worker would get of `all` rows, and more values than its cache holds.
    fn isLong(s: *const Group, list: usize, all: u64) bool {
        const n = s.weightOf(list).all;
        return n > s.valuesInCache() and n *| s.workers.len * 2 > all;
    }

    /// About how many values `Seen` has room for in a worker's own cache.
    fn valuesInCache(s: *const Group) usize {
        return s.sizes.cache / 32;
    }

    /// So that all workers have some to do until the end. `spreadRows` counts on as many.
    const least_pieces = 64;

    /// How the rows of long lists are shared out, if there are such lists. It says the same to all workers.
    const Long = struct { plan: Lists.Plan, all: u64 };

    /// Null if no list is long, or if there is too little room to have those rows twice.
    fn longLists(s: *const Group) ?Long {
        if (!s.spreads) return null;
        const lists = (s.chosen.load(.acquire) orelse return null).plan.shares;
        var all: u64 = 0;
        for (0..lists) |list| all += s.weightOf(list).all;
        var long: u64 = 0;
        for (0..lists) |list| {
            if (s.isLong(list, all)) long += s.weightOf(list).all;
        }
        if (long == 0) return null;
        const form = &s.form.?;
        var more: Form.More = .nothing;
        for (s.workers) |*w| if (w.waiting) |*its| {
            if (@backingInt(its.more) > @backingInt(more)) more = its.more;
        };
        const bytes = long *| (form.words.get(more) * @sizeOf(u64));
        // Few rows get as many pieces as more would, though these are hardly filled then.
        const each = @max(bytes / s.workers.len, Lists.leastFor(form, least_pieces) orelse return null);
        if (each *| s.workers.len > s.lease.bytes / 3) return null;
        const pieces = std.math.ceilPowerOfTwo(u64, long / s.valuesInCache() + 1) catch return null;
        const most: usize = @intCast(std.math.clamp(pieces, least_pieces, 1024));
        var plan = Lists.planned(form, @intCast(each), least_pieces, most) orelse return null;
        // All workers get memory for these at the same time. Large pages only help if there are enough free ones.
        plan.coming = bytes;
        return .{ .plan = plan, .all = all };
    }

    /// The rows that the workers have counted in one list.
    const Weight = struct {
        all: u64 = 0,
        most: u64 = 0,

        /// Without what only one of the `workers` has: in a sorted file each has rows of other groups for a while, and that
        /// says nothing about the rows to come.
        fn inCommon(n: Weight, workers: u64) u64 {
            return (n.all - n.most) *| workers / (workers - 1);
        }
    };

    fn weightOf(s: *const Group, list: usize) Weight {
        var n: Weight = .{};
        for (s.workers) |*w| {
            const own = w.weights[list].load(.monotonic);
            n = .{ .all = n.all + own, .most = @max(n.most, own) };
        }
        return n;
    }

    /// Whether every value of the DISTINCT calls still waits with its row when the drain begins.
    fn countsAtOnce(s: *const Group) bool {
        return s.values_wait and !s.begun_shares.load(.monotonic);
    }

    /// By how many ranges of their hashes the workers sort their own groups for the drain: as many as there are lists,
    /// but only as many as shares if these have groups. The same for all workers, as above.
    fn ranges(s: *const Group) usize {
        if (!s.begun_shares.load(.monotonic)) for (s.workers) |*w| if (w.waiting) |*lists| return lists.ends.len;
        return s.parts.list.len;
    }

    /// Add what the workers have for share `n` of `shares`, one range after the other if there are several in a share.
    /// `sets`: as for `Part.takeRows`.
    fn takeShare(s: *Group, part: *Part, n: usize, shares: usize, sets: anytype) !void {
        const all = s.workers[0].shares.?.first.len - 1;
        const each = all / shares;
        part.skip = @intCast(std.math.log2_int(usize, all));
        for (n * each..(n + 1) * each) |range| {
            if (each > 1) part.beginRange();
            // Room for the first range at once. While memory grows step by step, no other worker gets any.
            if (range == n * each and each > 1) {
                const most = s.mostFor(range, all);
                try part.expect(most);
                try part.expectRecords(most, shares, s.lease.bytes);
            }
            for (s.workers) |*from| try from.takeTo(part, n, from.shares.?.of(range));
            if (s.values_wait and @TypeOf(sets) == void) {
                var coming: usize = 0;
                for (s.workers) |*from| coming += from.rowsFor(range);
                try part.expectValues(coming, s.mostSeen());
                mark(.distinct_waited, coming);
            }
            for (s.workers) |*from| try from.giveTo(part, range, all, sets);
            // Which groups are in which range is chance, so one says how many there are in all if it has some.
            if (range == n * each and each > 1 and part.len() >= enough_groups) {
                // If it was not chance, then there are no more than what waits can make.
                const groups = part.len() *| each;
                try part.expectRecords(@min(groups +| groups / 16, s.mostFor(n, shares)), shares, s.lease.bytes);
            }
        }
        try part.addBits();
    }

    /// How much `Seen` may take at once. A bit beyond the cache is still better than to begin small, and all workers' take a
    /// small part of the memory.
    fn mostSeen(s: *const Group) usize {
        return @min(2 * s.sizes.cache, s.lease.bytes / 32 / s.workers.len);
    }

    /// How many groups all that the workers have for share `n` of `shares` can make.
    fn mostFor(s: *const Group, n: usize, shares: usize) usize {
        var most: usize = 0;
        for (s.workers) |*from| {
            const own = from.shares.?.first;
            const each = (own.len - 1) / shares;
            most += own[(n + 1) * each] - own[n * each] + from.mostFor(n, shares);
        }
        return most;
    }

    /// With so many, another range has hardly ever a tenth more.
    const enough_groups = 512;

    /// Into how many shares it leaves the groups: so many that the rows of one fit into a worker's own cache, and room
    /// for its groups with them.
    fn sharesLeft(s: *const Group) usize {
        var waiting: usize = 0;
        for (s.workers) |*w| if (w.waiting) |*lists| {
            waiting += lists.size() + w.aside.bytes;
        };
        const least = s.parts.list.len;
        const each = s.sizes.cache / 2;
        const wanted = std.math.ceilPowerOfTwo(usize, waiting / each + 1) catch unreachable;
        return if (waiting == 0) least else std.math.clamp(wanted, least, s.chosen.load(.acquire).?.plan.shares);
    }

    fn fill(ctx: *anyopaque, part: *Part, share: usize) anyerror!void {
        const s: *Group = @ptrCast(@alignCast(ctx));
        try s.takeShare(part, share, s.sharesLeft(), {});
        mark(.group_share_read, part.len());
    }

    /// Which values have bits, and how many words of its own a worker may have for each argument. Null if there are none.
    fn nearValues(s: *Group, memory: usize, workers: usize) !?usize {
        const plan = s.plan;
        if (plan.values_within.len == 0 or plan.keys.len == 0 or plan.purpose != .answers) return null;
        const size = plan.size orelse return null;
        // No more than a set would take if every row had another value, nor than a part of the memory. With fixed sizes
        // nothing goes by that, and there is an attempt without bits.
        const room = if (s.lease.least) std.math.maxInt(usize) else memory / c.GroupPlan.bits_part;
        const all = @min(room, std.math.lossyCast(usize, size.rows) *| 16) / s.layout.distinct.len;
        const alone = workers == 1 or s.values_wait;
        // Those of a worker's own are for what its caches still hold, if there is a choice.
        const own = if (workers == 1) all else if (alone) all / 2 / workers else @min(2 * s.sizes.cache / s.layout.distinct.len, all / 4 / workers);
        var any = false;
        for (s.layout.distinct) |*spec| if (spec.lane == .int) if (plan.values_within[spec.first_total]) |within| {
            spec.near = .of(within, if (alone) own else all);
            any = any or spec.near != null;
        };
        if (!any) return null;
        s.bits_room = .{ .left = .init(all * s.layout.distinct.len / @sizeOf(u64)) };
        return own / @sizeOf(u64);
    }

    /// Of some values that were in a set, those whose group has no bit for them move to the front. Returns how many.
    fn withoutBits(s: *const Group, which: usize, some: *distinct.Set.Some(.int), all: usize) usize {
        if (s.layout.distinct[which].near == null) return all;
        const shares = s.parts.list;
        var n: usize = 0;
        for (some.groups[0..all], some.hashes[0..all]) |name, hash| {
            const part = &shares[Part.shareIn(name, shares.len)];
            const group = Part.groupIn(name, shares.len);
            const x = distinct.valueOf(.int, .{ .hash = hash, .rest = {} }, part.hashOf(group));
            some.groups[n] = name;
            some.hashes[n] = hash;
            n += @intFromBool(!part.hasBit(which, group, x));
        }
        return n;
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
                    const all = set.next(lane, &from, set.places, &some);
                    if (all == 0) return;
                    const n = if (lane == .int) s.withoutBits(which, &some, all) else all;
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

    /// Add rows whose keys all belong to one share. Only for who has its lock. `names`: where to say what their groups
    /// are called, if anybody asks.
    fn addTo(
        s: *Group,
        share: usize,
        codes: ?*Codes,
        keys: []const c.Column,
        by: []const c.Column,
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
                std.debug.assert(try known.findAll(part, keys, by, input, some, groups))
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
            .times => |times| {
                for (s.layout.totals, 0..) |_, which| for (groups.?, lanes.each) |group, lane| {
                    part.total(.count, which, group).n += times[lane];
                };
                return;
            },
            .had => return,
        };
        // Several calls often have the same filter, and then they have its bits in common. Its rows are taken first, while
        // all of them still stand side by side, and only those that it leaves are split.
        var f_lanes: [rows.block]u32 = undefined;
        var f_groups: [rows.block]u32 = undefined;
        var room: Split = undefined;
        const count = values.args.len;
        var from: usize = 0;
        var end: usize = 0;
        while (from < count) : (from = end) {
            end = from + 1;
            if (!s.folds(values, groups != null, from)) continue;
            const mask = maskOf(values, from);
            while (end < count and isSame(mask, maskOf(values, end))) end += 1;
            const left: Left = if (mask.len == 0)
                .{ .groups = groups, .lanes = lanes }
            else
                applyMask(mask, groups, lanes, &f_groups, &f_lanes) orelse continue;
            const each = left.groups orelse {
                try s.foldValues(part, .only, left.lanes, values, from, end);
                continue;
            };
            const few = room.of(each, left.lanes) orelse {
                try s.foldValues(part, .{ .each = each }, left.lanes, values, from, end);
                continue;
            };
            mark(.group_split, each.len);
            for (0..few.len) |i| if (few.lanes(i)) |theirs|
                try s.foldValues(part, .{ .one = few.first + i }, theirs, values, from, end);
        }
    }

    const Values = @FieldType(Brought, "values");

    fn maskOf(values: Values, which: usize) []const u64 {
        return if (values.keeps.len > 0) values.keeps[which] else &.{};
    }

    fn isSame(a: []const u64, b: []const u64) bool {
        return a.len == b.len and (a.len == 0 or a.ptr == b.ptr);
    }

    /// Whether these rows still have to be added to this total.
    fn folds(s: *const Group, values: Values, grouped: bool, which: usize) bool {
        if (s.layout.isDistinct(which)) return false;
        if (!grouped and s.plan.totals[which].keep == .count) return false; // `tileUngrouped` has counted them
        return values.settled.len == 0 or !values.settled[which];
    }

    /// Where rows go.
    const To = union(enum) {
        /// To the group that there is without keys. `tileUngrouped` has counted them.
        only,
        one: usize,
        each: []const u32,
    };

    fn foldValues(
        s: *const Group,
        part: *Part,
        to: To,
        lanes: rows.Lanes,
        values: Values,
        from: usize,
        end: usize,
    ) !void {
        for (from..end) |which| {
            if (!s.folds(values, to != .only, which)) continue;
            const arg = values.args[which];
            const arg2 = if (values.args2.len > 0) values.args2[which] else null;
            switch (to) {
                .each => |groups| try part.fold(which, groups, lanes, arg, arg2, values.base),
                .only => try part.foldInto(which, 0, lanes, arg, arg2, values.base),
                .one => |group| try part.foldInto(which, group, lanes, arg, arg2, values.base),
            }
        }
    }

    /// Rows that a call takes, and the group of each if there are several.
    const Left = struct { groups: ?[]const u32, lanes: rows.Lanes };

    /// Null if the filter leaves none.
    fn applyMask(
        mask: []const u64,
        groups: ?[]const u32,
        lanes: rows.Lanes,
        group_buf: *[rows.block]u32,
        lane_buf: *[rows.block]u32,
    ) ?Left {
        var n: usize = 0;
        if (lanes.run) {
            // Then the bits stand side by side too, and those that aren't set take no time.
            var from: usize = lanes.each[0];
            const all: c.Tile = .{ .columns = &.{}, .len = from + lanes.each.len, .keep = mask };
            const some = rows.nextBlock(all, &from, lane_buf) orelse return null;
            n = some.each.len;
            // It takes whole words of bits, and these rows may end within one.
            while (n > 0 and lane_buf[n - 1] >= all.len) n -= 1;
            if (n == 0) return null;
            if (groups) |gs| for (group_buf[0..n], lane_buf[0..n]) |*group, lane| {
                group.* = gs[lane - lanes.each[0]];
            };
            return .{ .groups = if (groups != null) group_buf[0..n] else null, .lanes = .of(lane_buf[0..n]) };
        }
        // Which rows a filter leaves is hard to foresee, so each is written, and the next one goes over it if it was none.
        if (groups) |gs| {
            for (lanes.each, gs) |lane, group| {
                lane_buf[n] = lane;
                group_buf[n] = group;
                n += @intFromBool(c.isSet(mask, lane));
            }
        } else for (lanes.each) |lane| {
            lane_buf[n] = lane;
            n += @intFromBool(c.isSet(mask, lane));
        }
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
        var best = try s.evaluator.earliest(s.plan.keys, input, lease);
        if (best) |first| if (first.row == 0) return first.err;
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
                            const ms = switch (acol.data) {
                                .dictionary => |d| d.values.int[d.codes[r]],
                                else => acol.data.int[r],
                            };
                            _ = hll.hashTsMs(ms) catch |err| {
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
        const left = s.leavesShares() and s.workers[0].shares != null;
        if (!left) for (s.workers) |*w| w.free();
        if (s.cells) |cells| if (!s.singles and !s.enoughHave(cells.least)) return .{ .not_proven = .proof };
        if (s.plan.purpose != .answers) {
            s.parts.values = s.pairs;
            return .{ .sealed = .{ .mergeable = s.parts.mergeable() } };
        }
        if (s.plan.order == .appearance) return .{ .sealed = .{ .groups = s.parts.table() } };
        var len: usize = 0;
        if (left) {
            // At most so many: groups of several workers, and rows with the same key, are still to come together.
            for (s.workers) |*w| {
                len += w.own.len() + if (w.waiting) |lists| lists.rows else 0;
                for (w.asides.items) |*aside| len += aside.part.len();
            }
        } else {
            var n: usize = 0;
            const each = c.Lease.most_rows;
            for (s.parts.list) |*part| {
                n += std.math.divCeil(usize, part.len(), each) catch unreachable;
                len += part.len();
            }
            s.pieces = try s.lease.allocator.alloc(shares_of.Source.Piece, n);
            n = 0;
            for (s.parts.list) |*part| {
                var from: usize = 0;
                while (from < part.len()) : (from += each) {
                    s.pieces[n] = .{ .part = part, .from = @intCast(from), .len = @intCast(@min(each, part.len() - from)) };
                    n += 1;
                }
            }
        }
        var segments = s.source().segments();
        if (s.numbers) |*numbers| {
            len += numbers.count();
            segments += numbers.pieces();
        }
        return .{ .sealed = .{ .shares = .{ .ctx = s, .len = len, .segments = segments, .open = open } } };
    }

    /// Whether as many groups as are wanted have so many rows, or different values. A key that was left out has fewer
    /// rows than that, and so fewer than any of these of either.
    fn enoughHave(s: *const Group, least: u64) bool {
        const only = s.plan.only.?;
        var n: usize = 0;
        for (s.parts.list) |*part| for (0..part.len()) |group| {
            n += @intFromBool(part.total(.count, only.total, group).n >= least);
        };
        return n >= only.wanted;
    }

    /// What a reader takes that doesn't mind the order.
    fn source(s: *Group) shares_of.Source {
        if (s.workers[0].shares == null) return .{ .finished = s.pieces };
        return .{ .unmade = .{ .ctx = s, .shares = s.sharesLeft(), .layout = &s.layout, .fill = fill } };
    }

    fn open(ctx: *anyopaque, workers: usize) anyerror!c.Reader {
        const s: *Group = @ptrCast(@alignCast(ctx));
        return shares_of.open(s.source(), if (s.numbers) |*numbers| numbers else null, s.parts.schema, s.lease, workers);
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
        a.free(s.pieces);
        if (s.stretches) |*stretches| stretches.deinit(a);
        if (s.numbers) |*numbers| numbers.deinit(a);
        if (s.form) |form| form.deinit(a);
        if (s.shares.ptr != s.parts.list.ptr) a.free(s.shares);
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

fn firstKeptLane(input: c.Tile) ?usize {
    if (input.keep.len == 0) return if (input.len > 0) 0 else null;
    for (input.keep[0 .. (input.len + 63) / 64], 0..) |word, n| if (word != 0) {
        const lane = n * 64 + @ctz(word);
        return if (lane < input.len) lane else null;
    };
    return null;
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

test "list width skips dictionary codes outside the aggregate filter" {
    const col: c.Column = .{ .data = .{ .dictionary = .{
        .values = .{ .bytes = &.{"yes"} },
        .codes = &.{ 9, 9, 0 },
    } } };
    try std.testing.expectEqual(3, Group.sampleTextBytes(col, .of(&.{ 1, 2 }), &.{0b100}));
}

test "engine group: countBits and lastKeptLane handle boundaries, dirty trailing valid bits, and empty masks" {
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
