//! A join turned round. The rows of its left side are held, and those of the right one come by. Each held row has a bit
//! that says whether one belongs to it, or counts those that do. So of the right side nothing is held, and the held
//! rows go on in their order whoever has met them.
//!
//! All workers write to the same bits and numbers. Nobody reads them for an answer before the last row has come by.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const stage = @import("../stage.zig");
const Finder = @import("join_find.zig").Finder;
const Hits = @import("join_find.zig").Hits;
const JoinIndex = @import("join_table.zig").JoinIndex;
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;

pub fn start(step: C.Step, products: []const C.Product, lease: C.Lease, workers: usize, evaluator: C.Evaluator) !C.RunningStep {
    // It takes atomic words of 64 bits. Without them the planner turns no join round.
    if (@sizeOf(usize) < 8) return error.UnsupportedPlan;
    const plan = step.op.marks;
    const index: *const JoinIndex = .of(try plan.held.from(step, products));
    const s = try lease.allocator.create(Marks);
    s.* = .{ .arena = .init(lease.allocator), .plan = plan, .index = index, .evaluator = evaluator, .bytes = lease.bytes };
    errdefer s.deinit();
    const a = s.arena.allocator();
    switch (plan.does) {
        .keep => |keep| {
            s.found = try a.alloc(u64, (index.row_count + 63) / 64);
            @memset(s.found, 0);
            if (keep.after) |after| s.after = (try after.from(step, products)).tiles;
        },
        .count => |count| {
            s.counts = try a.alloc([]i64, count.of.len);
            for (s.counts) |*counts| {
                counts.* = try a.alloc(i64, index.row_count);
                @memset(counts.*, 0);
            }
            // NULLs are one group too.
            s.proven = index.alone() and index.keys.rows - index.keys.with_key <= 1;
        },
    }
    const own = try a.alloc(Marks.Worker, workers);
    for (own) |*w| w.* = .{
        .shared = s,
        .finder = .init(lease.allocator, &index.keys, workers, lease.bytes),
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .pairs_memory = .of(lease.allocator, lease.bytes, workers),
    };
    s.workers = own;
    return stage.running(Marks, s);
}

const Marks = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    arena: std.heap.ArenaAllocator,
    plan: C.MarksPlan,
    index: *const JoinIndex,
    evaluator: C.Evaluator,
    bytes: usize,
    workers: []Worker = &.{},
    /// Whether each held row is a group of its own, if they are counted for.
    proven: bool = true,
    /// By held row: whether one belongs to it, or for each call how many do.
    found: []u64 = &.{},
    counts: [][]i64 = &.{},
    after: []const C.Tile = &.{},

    pub const Worker = struct {
        shared: *Marks,
        finder: Finder,
        /// The keys of the tile at hand, and the pairs that are asked about.
        scratch: Scratch,
        pairs_memory: Scratch,
        room: [R.block]u32 = undefined,
        hits: Hits = .{},
        /// Pairs of a held row and a lane.
        held: [R.block]u32 = undefined,
        lanes: [R.block]u32 = undefined,
        len: usize = 0,

        pub fn tile(w: *Worker, t: C.Tile) !Reply {
            const s = w.shared;
            if (!s.proven) return .{ .flow = .{ .not_proven = .proof } };
            if (s.index.row_count == 0) return .{};
            w.scratch.clear();
            const a = w.scratch.allocator();
            const keys = try a.alloc(C.Column, s.plan.keys.len);
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, t, .{ .allocator = a, .bytes = s.bytes });
            try w.finder.start(keys, t.len, t.segment);
            const rows = &s.index.rows;
            var from: usize = 0;
            while (R.nextBlock(t, &from, &w.room)) |some| {
                mark(.join_marks, some.each.len);
                w.finder.find(.numbers, some, &w.hits);
                for (w.hits.lanes[0..w.hits.len], w.hits.numbers[0..w.hits.len]) |lane, number| {
                    const its = rows.of(number);
                    for (its.first..its.first + its.len) |place| {
                        const row = rows.at(place);
                        // Another one changes nothing.
                        if (s.found.len > 0 and @atomicLoad(u64, &s.found[row >> 6], .monotonic) >> @truncate(row) & 1 != 0) continue;
                        if (s.plan.also == null) {
                            s.meet(t, row, lane);
                            continue;
                        }
                        w.held[w.len] = row;
                        w.lanes[w.len] = lane;
                        w.len += 1;
                        if (w.len == w.held.len) try w.ask(t);
                    }
                }
            }
            try w.ask(t);
            return .{};
        }

        /// The rest of the condition for the pairs at hand.
        fn ask(w: *Worker, t: C.Tile) !void {
            const n = w.len;
            if (n == 0) return;
            w.len = 0;
            const s = w.shared;
            const plan = s.plan;
            w.pairs_memory.clear();
            const a = w.pairs_memory.allocator();
            const columns = try a.alloc(C.Column, plan.left.len + t.columns.len);
            @memset(columns, .{ .data = .omitted });
            const held = s.index.payload_tile.columns;
            for (plan.reads) |slot| columns[slot] = if (slot < plan.left.len)
                try R.pick(a, held[plan.left[slot]], w.held[0..n])
            else
                try R.pick(a, t.columns[slot - plan.left.len], w.lanes[0..n]);
            const pairs: C.Tile = .{ .columns = columns, .len = n, .segment = t.segment };
            const passes = try s.evaluator.eval(plan.also.?, pairs, .{ .allocator = a, .bytes = s.bytes });
            for (w.held[0..n], w.lanes[0..n], 0..) |row, lane, i| {
                const yes = R.value(passes, i) orelse continue;
                if (yes != .boolean) return error.ExpectedBooleanColumn;
                if (yes.boolean) s.meet(t, row, lane);
            }
        }
    };

    /// The row in this lane belongs to a held one.
    inline fn meet(s: *Marks, t: C.Tile, row: u32, lane: u32) void {
        switch (s.plan.does) {
            .keep => _ = @atomicRmw(u64, &s.found[row >> 6], .Or, @as(u64, 1) << @truncate(row), .monotonic),
            .count => |count| for (count.of, s.counts) |of, counts| {
                if (of) |slot| if (!R.valid(t.columns[slot].valid, lane)) continue;
                _ = @atomicRmw(i64, &counts[row], .Add, 1, .monotonic);
            },
        }
    }

    pub fn seal(s: *Marks) !C.Outcome {
        if (!s.proven) return .{ .not_proven = .proof };
        const a = s.arena.allocator();
        const held = s.index.payload_tile;
        const most = C.Lease.least_rows;
        comptime std.debug.assert(most % 64 == 0);
        const tiles = try a.alloc(C.Tile, (s.index.row_count + most - 1) / most);
        for (tiles, 0..) |*tile, n| {
            const from = n * most;
            const to = @min(from + most, held.len);
            const slots, const more = switch (s.plan.does) {
                .keep => |keep| .{ keep.out, 0 },
                .count => |count| .{ count.keys, count.of.len },
            };
            const columns = try a.alloc(C.Column, slots.len + more);
            for (slots, columns[0..slots.len]) |slot, *column| column.* = part(held.columns[slot], from, to);
            tile.* = .{ .columns = columns, .len = to - from };
            switch (s.plan.does) {
                .keep => |keep| {
                    const stay = s.found[from / 64 .. (to + 63) / 64];
                    if (!keep.there) for (stay) |*word| {
                        word.* = ~word.*;
                    };
                    if (tile.len % 64 > 0) stay[stay.len - 1] &= (@as(u64, 1) << @intCast(tile.len % 64)) - 1;
                    if (keep.after != null) for (stay, s.after[n].keep) |*word, before| {
                        word.* &= before;
                    };
                    tile.keep = stay;
                },
                .count => |count| for (count.of, s.counts, columns[slots.len..]) |of, counts, *column| {
                    // A row without a partner is one row of the join.
                    if (of == null) for (counts[from..to]) |*rows| {
                        rows.* = @max(rows.*, 1);
                    };
                    column.* = .{ .data = .{ .int = counts[from..to] } };
                },
            }
        }
        return .{ .sealed = .{ .rows = .{ .tiles = tiles } } };
    }

    pub fn deinit(s: *Marks) void {
        for (s.workers) |*w| {
            w.finder.deinit();
            w.scratch.deinit();
            w.pairs_memory.deinit();
        }
        const a = s.arena.child_allocator;
        s.arena.deinit();
        a.destroy(s);
    }
};

/// Rows `from` to `to` of a column, where `from` begins a word.
fn part(column: C.Column, from: usize, to: usize) C.Column {
    var some = column;
    if (column.valid.len > 0) some.valid = column.valid[from / 64 .. (to + 63) / 64];
    switch (some.data) {
        .omitted => {},
        .dictionary => |*its| its.codes = its.codes[from..to],
        inline else => |*values| values.* = values.*[from..to],
    }
    return some;
}
