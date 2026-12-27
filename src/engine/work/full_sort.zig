//! ORDER BY for all rows or a good many, and without keys the rows as they came, for those that are read more than once.
//! A small LIMIT is in `top_n.zig`.
//!
//! Rows are kept where they came in, and only their numbers are put in order. A set too large for one worker is cut
//! into pieces first, each with the rows from one cut to the next:
//!
//!     deal      say for each row which piece it belongs to, a stretch of the input at a time
//!     place     each stretch writes its rows' numbers to where their pieces lie. So a piece has them as they came
//!     arrange   put each piece in order
//!
//! What the step seals is a length and a way to gather rows, so whoever reads them copies each value once.
//!
//! With a LIMIT, rows that can't be among those that are wanted are dropped as they come, see `bar.zig`, and of the pieces
//! only those are put in order that have some of them.
//!
//! Rows that are equal in every key come out in the order of the input. Without a LIMIT, the cuts are the same for any
//! number of workers and any amount of memory.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const shapes = @import("../shapes.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const Bar = @import("bar.zig").Bar;
const Cuts = @import("cuts.zig").Cuts;
const Mark = @import("cuts.zig").Mark;
const Part = @import("bar.zig").Part;
const heads = @import("heads.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

comptime {
    _ = @as(C.Start, start);
}

/// What a test makes smaller, so that it needs fewer rows.
pub const Sizes = struct {
    /// So many rows are put in order by one worker.
    most_rows: usize = 64 << 10,
    /// About how many rows a piece should have.
    piece_rows: usize = 32 << 10,
    most_pieces: usize = 1024,
    /// A stretch of the input has at least as many, but for the last one.
    stretch_rows: usize = 16 << 10,
    /// The largest chunk has two to the power of this many rows.
    shift: u5 = 14,
    /// With a LIMIT, a worker looks at no fewer rows at once to see which are wanted.
    least_shown: usize = 1024,
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    _: C.Evaluator,
) anyerror!C.RunningStep {
    return startWith(.{}, step, lease, workers);
}

pub fn startWith(sizes: Sizes, step: C.Step, lease: C.Lease, workers: usize) !C.RunningStep {
    const plan = switch (step.op) {
        .sort => |sort| sort,
        else => return error.InvalidStepOp,
    };
    if (plan.columns.len != plan.keys.len or (plan.limit != null and plan.keys.len == 0)) return error.InvalidStepOp;
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;
    const s = try a.create(OrderStore);
    s.* = .{ .a = a, .sizes = sizes, .offset = plan.offset, .limit = plan.limit orelse std.math.maxInt(usize), .busy = .init(workers) };
    errdefer s.deinit();
    const lanes = try a.alloc(C.Lane, step.schema.len);
    defer a.free(lanes);
    for (lanes, step.schema) |*lane, field| lane.* = field.lane();
    s.keys = try a.alloc(heads.Key, plan.keys.len);
    for (s.keys, plan.keys, plan.columns) |*key, asked, column| key.* = .{
        .column = column,
        .lane = lanes[column],
        .desc = asked.direction == .desc,
        .nulls_first = asked.nulls == .first,
    };
    const wanted = s.offset +| s.limit;
    if (plan.limit != null and wanted > 0) s.bar = try .init(a, lanes, s.keys, plan.keys, wanted, workers, sizes.least_shown);
    s.workers = try a.alloc(OrderStore.Worker, workers);
    var made: usize = 0;
    errdefer {
        for (s.workers[0..made]) |*w| w.kept.deinit();
        a.free(s.workers);
        s.workers = &.{};
    }
    for (s.workers) |*w| {
        w.* = .{ .step = s, .kept = try .init(a, lanes, sizes.shift), .scratch = .of(a, lease.bytes, workers) };
        if (s.bar) |*bar| w.part = .init(bar);
        made += 1;
    }
    return stage.running(OrderStore, s);
}

/// Runs that follow each other in the input.
const Stretch = struct {
    run: usize,
    runs: usize,
    /// How many rows come before it, and how many it has.
    before: usize,
    len: usize,
};

pub const OrderStore = struct {
    const Reply = stage.Reply(@This());

    a: Allocator,
    sizes: Sizes,
    offset: usize,
    limit: usize,
    /// Only with a LIMIT.
    bar: ?Bar = null,
    keys: []heads.Key = &.{},
    workers: []Worker = &.{},

    /// The workers go through one list at a time. Whoever is through last says what comes next.
    round: enum { keep, deal, place, arrange } = .keep,
    next: std.atomic.Value(usize) = .init(0),
    busy: std.atomic.Value(usize),

    /// All of them, once no more come.
    rows: ?kept.Rows = null,
    /// Only without keys.
    places: ?kept.Places = null,
    cuts: ?Cuts = null,
    stretches: []Stretch = &.{},
    /// By row, as they stand in the input: its piece.
    pieces: []u16 = &.{},
    /// By stretch and then by piece: how many rows of that it has. Later where the next of them goes.
    counts: []u32 = &.{},
    /// By piece: where its rows begin in `order`. One more says where the last one ends.
    first: []u32 = &.{},
    /// Rows by their numbers.
    order: []u32 = &.{},

    pub fn deinit(s: *OrderStore) void {
        const a = s.a;
        for (s.workers) |*w| {
            w.kept.deinit();
            w.scratch.deinit();
            if (w.part) |*part| part.deinit();
        }
        if (s.bar) |*bar| bar.deinit();
        a.free(s.workers);
        a.free(s.keys);
        s.dropDealing();
        a.free(s.first);
        a.free(s.order);
        if (s.places) |places| places.deinit(a);
        if (s.rows) |*all| all.deinit();
        a.destroy(s);
    }

    /// What only the way to the pieces needs.
    fn dropDealing(s: *OrderStore) void {
        s.a.free(s.stretches);
        s.stretches = &.{};
        s.a.free(s.pieces);
        s.pieces = &.{};
        s.a.free(s.counts);
        s.counts = &.{};
        if (s.cuts) |*cuts| cuts.deinit();
        s.cuts = null;
    }

    fn toDo(s: *const OrderStore) usize {
        return switch (s.round) {
            .keep => 0,
            .deal, .place => s.stretches.len,
            .arrange => s.first.len - 1,
        };
    }

    /// Nobody is at work any more. Is there another round?
    fn advance(s: *OrderStore, scratch: *Scratch) !bool {
        switch (s.round) {
            .keep => {
                const all = try s.together();
                if (s.keys.len == 0) {
                    s.places = try .init(s.a, all);
                    return false;
                }
                if (all.len > s.sizes.most_rows) {
                    try s.cut(scratch.allocator());
                    s.round = .deal;
                } else {
                    s.first = try s.a.dupe(u32, &.{ 0, @intCast(all.len) });
                    s.order = try s.a.alloc(u32, all.len);
                    s.writeNumbers(.{ .run = 0, .runs = all.runs.items.len, .before = 0, .len = all.len }, s.order);
                    s.round = .arrange;
                }
            },
            .deal => {
                const pieces = s.first.len - 1;
                @memset(s.first, 0);
                for (s.stretches, 0..) |_, i| {
                    for (s.first[1..], s.counts[i * pieces ..][0..pieces]) |*sum, count| sum.* += count;
                }
                for (s.first[0..pieces], s.first[1..]) |before, *end| end.* += before;
                const at = try scratch.allocator().dupe(u32, s.first[0..pieces]);
                for (s.stretches, 0..) |_, i| for (at, s.counts[i * pieces ..][0..pieces]) |*to, *count| {
                    const n = count.*;
                    count.* = to.*;
                    to.* += n;
                };
                s.order = try s.a.alloc(u32, s.rows.?.len);
                s.round = .place;
            },
            .place => {
                s.dropDealing();
                s.round = .arrange;
            },
            .arrange => return false,
        }
        s.next.store(0, .monotonic);
        s.busy.store(s.workers.len, .monotonic);
        return true;
    }

    fn together(s: *OrderStore) !*const kept.Rows {
        const parts = try s.a.alloc(kept.Rows, s.workers.len);
        defer s.a.free(parts);
        for (parts, s.workers) |*part, *w| part.* = w.kept;
        s.rows = try .together(parts);
        for (parts, s.workers) |part, *w| w.kept = part;
        for (s.workers) |*w| if (w.part) |*part| part.deinit();
        if (s.bar) |*bar| bar.deinit();
        s.bar = null;
        const all = &s.rows.?;
        return if (all.len > std.math.maxInt(u32)) error.TooManyRows else all;
    }

    fn cut(s: *OrderStore, scratch: Allocator) !void {
        const a = s.a;
        const all = &s.rows.?;
        const pieces = std.math.clamp(all.len / s.sizes.piece_rows + 1, 2, s.sizes.most_pieces);
        s.cuts = try .init(a, all, .{ .keys = s.keys });
        try s.cuts.?.find(scratch, all, pieces);
        var found: std.ArrayList(Stretch) = .empty;
        defer found.deinit(a);
        var one: Stretch = .{ .run = 0, .runs = 0, .before = 0, .len = 0 };
        for (all.runs.items) |run| {
            one.runs += 1;
            one.len += run.len;
            if (one.len < s.sizes.stretch_rows and one.run + one.runs < all.runs.items.len) continue;
            try found.append(a, one);
            one = .{ .run = one.run + one.runs, .runs = 0, .before = one.before + one.len, .len = 0 };
        }
        s.stretches = try found.toOwnedSlice(a);
        s.pieces = try a.alloc(u16, all.len);
        const count = s.cuts.?.marks.len + 1;
        s.counts = try a.alloc(u32, s.stretches.len * count);
        @memset(s.counts, 0);
        s.first = try a.alloc(u32, count + 1);
    }

    /// The numbers of a stretch's rows, as they stand in the input.
    fn writeNumbers(s: *const OrderStore, of: Stretch, to: []u32) void {
        const all = &s.rows.?;
        var n: usize = 0;
        for (all.runs.items[of.run..][0..of.runs]) |run| {
            const from = all.number(run.chunk, run.place);
            for (to[n..][0..run.len], from..) |*number, row| number.* = @intCast(row);
            n += run.len;
        }
    }

    pub fn seal(s: *OrderStore) !C.Outcome {
        for (s.workers) |*w| w.scratch.release();
        const len = s.rows.?.len;
        return .{ .sealed = .{ .groups = .{ .ctx = s, .len = @min(s.limit, len -| s.offset), .gather = gather } } };
    }

    fn gather(ctx: *const anyopaque, indices: []const usize, lease: C.Lease) anyerror!C.Tile {
        const s: *const OrderStore = @ptrCast(@alignCast(ctx));
        const all = &s.rows.?;
        const numbers = try lease.allocator.alloc(u32, indices.len);
        if (s.places) |places| {
            const past = try lease.allocator.alloc(usize, indices.len);
            for (past, indices) |*to, index| to.* = s.offset + index;
            places.find(all, past, numbers);
        } else for (numbers, indices) |*number, index| number.* = s.order[s.offset + index];
        return all.gather(lease.allocator, numbers);
    }

    pub const Worker = struct {
        step: *OrderStore,
        kept: kept.Rows,
        scratch: Scratch,
        /// Only with a LIMIT.
        part: ?Part = null,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            w.scratch.clear();
            if (w.part) |*part| {
                try part.take(&w.step.bar.?, &w.scratch, &w.kept, input);
                return .{};
            }
            const lanes = try w.scratch.allocator().alloc(u32, input.len);
            var from: usize = 0;
            const some = rows.nextBlock(input, &from, lanes) orelse return .{};
            try w.kept.append(input, input.columns, some, null);
            return .{};
        }

        pub fn drain(w: *Worker) !C.Drained {
            const s = w.step;
            if (s.round == .keep) {
                w.scratch.clear();
                try w.kept.close();
            }
            while (true) {
                const n = s.next.fetchAdd(1, .monotonic);
                if (n >= s.toDo()) break;
                w.scratch.clear();
                switch (s.round) {
                    .keep => unreachable,
                    .deal => try w.deal(n),
                    .place => try w.place(n),
                    // Nobody asks for the rows that OFFSET skips, or for those after the last one that is wanted.
                    .arrange => if (s.first[n + 1] > s.offset and s.first[n] < s.offset +| s.limit)
                        try w.arrange(s.order[s.first[n]..s.first[n + 1]]),
                }
            }
            if (s.busy.fetchSub(1, .acq_rel) > 1) return .done;
            w.scratch.clear();
            return if (try s.advance(&w.scratch)) .again else .done;
        }

        fn deal(w: *Worker, n: usize) !void {
            const s = w.step;
            const a = w.scratch.allocator();
            const all = &s.rows.?;
            const cuts = &s.cuts.?;
            const stretch = s.stretches[n];
            shapes.mark(.order_dealt, stretch.len);
            const numbers = try a.alloc(u32, stretch.len);
            s.writeNumbers(stretch, numbers);
            const items = try a.alloc(heads.Item, stretch.len);
            for (items, numbers) |*item, number| item.* = .{ .head = 0, .row = number };
            heads.fill(all, s.keys[0], items);
            const less = try a.alloc(u32, stretch.len);
            cuts.countLess(null, items, less);
            const count = cuts.marks.len + 1;
            const counts = s.counts[n * count ..][0..count];
            const pieces = s.pieces[stretch.before..][0..stretch.len];
            var i: usize = 0;
            for (all.runs.items[stretch.run..][0..stretch.runs], stretch.run..) |run, rank| {
                const end = i + run.len;
                for (items[i..end], less[i..end], pieces[i..end], run.place..) |item, before, *to, at| {
                    const row: Mark = .{ .head = item.head, .at = Mark.placeOf(rank, at), .of = all, .row = item.row };
                    const piece = cuts.pieceOf(row, before);
                    to.* = @intCast(piece);
                    counts[piece] += 1;
                }
                i = end;
            }
        }

        fn place(w: *Worker, n: usize) !void {
            const s = w.step;
            const stretch = s.stretches[n];
            const numbers = try w.scratch.allocator().alloc(u32, stretch.len);
            s.writeNumbers(stretch, numbers);
            const count = s.first.len - 1;
            const next = s.counts[n * count ..][0..count];
            for (numbers, s.pieces[stretch.before..][0..stretch.len]) |number, piece| {
                s.order[next[piece]] = number;
                next[piece] += 1;
            }
        }

        fn arrange(w: *Worker, numbers: []u32) !void {
            const s = w.step;
            const a = w.scratch.allocator();
            const all = &s.rows.?;
            shapes.mark(.order_arranged, numbers.len);
            const items = try a.alloc(heads.Item, numbers.len);
            for (items, numbers) |*item, number| item.* = .{ .head = 0, .row = number };
            heads.fill(all, s.keys[0], items);
            heads.sort(all, s.keys, items, try a.alloc(heads.Item, numbers.len));
            for (numbers, items) |*number, item| number.* = item.row;
        }
    };
};
