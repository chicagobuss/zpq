//! The last step of a query that needs no order of its own: it hands the rows out in the order of the input, and
//! OFFSET and LIMIT count in that order across all arms.
//!
//! Workers read segments ahead of each other, so rows wait here until every segment before theirs has ended. One worker
//! at a time hands out. Once the last row is out, `Reply.enough` says how many segments were needed.
//!
//! A tile of the first open segment goes straight out as it came, unless others are waiting or going out. If OFFSET or
//! LIMIT cuts it, it keeps fewer rows. The rows of any other tile are copied, outside the lock, and wait for their turn.
//! A frame goes the same way, but nothing can be cut from it, so none may come where there is an OFFSET or a LIMIT.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const rows = @import("rows.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

const futex_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

/// An offer that waits, in memory of its own.
const Waiting = struct {
    memory: Scratch,
    offer: C.Offer,
    kept: usize,

    fn deinit(self: *Waiting) void {
        self.memory.deinit();
    }

    fn init(a: Allocator, input: C.Offer, kept: usize) !Waiting {
        var memory: Scratch = .init(a, 0);
        errdefer memory.deinit();
        const own: C.Offer = switch (input) {
            .tile => |tile| .{ .tile = try keptRows(memory.allocator(), tile, kept) },
            .frame => |frame| .{ .frame = try frame.retain(frame, memory.allocator()) },
        };
        return .{ .memory = memory, .offer = own, .kept = kept };
    }

    fn keptRows(aa: Allocator, input: C.Tile, kept: usize) !C.Tile {
        mark(if (kept == input.len) .limit_waits_whole else .limit_waits_kept, kept);
        const which: rows.Indices = if (kept == input.len) .{ .range = .{ .start = 0, .len = kept } } else lanes: {
            const lanes = try aa.alloc(u32, kept);
            var n: usize = 0;
            for (0..input.len) |lane| if (C.isSet(input.keep, lane)) {
                lanes[n] = @intCast(lane);
                n += 1;
            };
            break :lanes .{ .lanes = lanes };
        };
        return rows.gather(aa, .{ .columns = input.columns }, which, .{
            .segment = input.segment,
            .first = input.first,
        });
    }
};

fn countKept(keep: []const u64, len: usize) usize {
    if (len == 0) return 0;
    if (keep.len == 0) return len;
    const full = len / 64;
    var n: usize = 0;
    for (keep[0..full]) |word| n += @popCount(word);
    const rem = len % 64;
    if (rem > 0) n += @popCount(keep[full] & ((@as(u64, 1) << @intCast(rem)) - 1));
    return n;
}

pub const LimitStore = struct {
    const Reply = stage.Reply(@This());
    allocator: Allocator,
    schema: C.Schema,
    plan: C.LimitPlan,
    workers: []Worker,

    lock: std.Io.Mutex = .init,
    segments: std.ArrayList(Segment) = .empty,
    head: usize = 0,
    skip: usize = 0,
    left: usize = std.math.maxInt(usize),
    emitting: bool = false,

    const Segment = struct {
        queue: std.ArrayList(Waiting) = .empty,
        front: usize = 0,
        ended: bool = false,

        fn hasQueued(self: *const Segment) bool {
            return self.front < self.queue.items.len;
        }

        fn deinit(self: *Segment, a: Allocator) void {
            for (self.queue.items[self.front..]) |*t| t.deinit();
            self.queue.deinit(a);
            self.queue = .empty;
            self.front = 0;
        }
    };

    pub const Worker = struct {
        parent: *LimitStore,
        mask: Scratch,
        held: ?Waiting = null,
        emitting: bool = false,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            return w.take(.{ .tile = input }, input.segment, countKept(input.keep, input.len));
        }

        pub fn frame(w: *Worker, input: C.Frame) !Reply {
            const plan = w.parent.plan;
            if (plan.limit != null or plan.offset > 0) return error.UnexpectedFrame;
            return w.take(.{ .frame = input }, input.segment, std.math.cast(usize, input.rows) orelse return error.Overflow);
        }

        fn take(w: *Worker, input: C.Offer, segment: u64, kept: usize) !Reply {
            const s = w.parent;
            // Plan represents LIMIT 0 as a 0-arm phase so streaming limit never sees input with limit == 0.
            std.debug.assert(s.plan.limit != 0);

            if (kept == 0) {
                s.lock.lockUncancelable(futex_io);
                defer s.lock.unlock(futex_io);
                return s.handOut(w);
            }

            {
                s.lock.lockUncancelable(futex_io);
                errdefer s.lock.unlock(futex_io);
                if (s.left == 0) {
                    const rep: Reply = if (!s.emitting) .{ .enough = s.head } else .{};
                    s.lock.unlock(futex_io);
                    return rep;
                }
                // Zero-copy fast path: this segment is at the head, nothing is waiting ahead of it,
                // and no other worker is emitting. Hand out `input` (or a keep-masked slice) directly.
                if (!s.emitting and segment == s.head and s.headQueueEmpty()) {
                    if (try s.cut(w, input, kept)) |wanted| {
                        w.emitting = true;
                        s.emitting = true;
                        s.lock.unlock(futex_io);
                        return .{ .output = wanted, .flow = .more };
                    }
                    s.lock.unlock(futex_io);
                    return .{};
                }
                s.lock.unlock(futex_io);
            }

            // Copy column-by-column outside the lock so other workers are not blocked.
            var owned = try Waiting.init(s.allocator, input, kept);
            var owned_moved = false;
            errdefer if (!owned_moved) owned.deinit();

            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);
            if (s.left == 0) {
                owned.deinit();
                owned_moved = true;
                return if (!s.emitting) .{ .enough = s.head } else .{};
            }
            const seg = try s.segmentAt(segment);
            try seg.queue.append(s.allocator, owned);
            owned_moved = true;
            return s.handOut(w);
        }

        pub fn endSegment(w: *Worker, segment: u64, _: ?C.Rest) !Reply {
            const s = w.parent;
            std.debug.assert(s.plan.limit != 0);
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);

            if (s.left > 0) {
                if (segment == s.head and !s.emitting and s.headQueueEmpty()) {
                    if (s.head < s.segments.items.len) s.segments.items[s.head].deinit(s.allocator);
                    s.head += 1;
                } else {
                    (try s.segmentAt(segment)).ended = true;
                }
            }
            return s.handOut(w);
        }

        pub fn more(w: *Worker) !Reply {
            // Free the just-emitted buffered tile outside the lock; only this worker owns it.
            if (w.held) |*h| {
                h.deinit();
                w.held = null;
            }
            const s = w.parent;
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);
            return s.handOut(w);
        }
    };

    fn headQueueEmpty(s: *const LimitStore) bool {
        return s.head >= s.segments.items.len or !s.segments.items[s.head].hasQueued();
    }

    fn segmentAt(s: *LimitStore, seg_id: u64) !*Segment {
        const idx = std.math.cast(usize, seg_id) orelse return error.Overflow;
        while (s.segments.items.len <= idx) {
            try s.segments.append(s.allocator, .{});
        }
        return &s.segments.items[idx];
    }

    /// What OFFSET and LIMIT leave of an offer, or null if that is nothing.
    fn cut(s: *LimitStore, w: *Worker, input: C.Offer, kept: usize) !?C.Offer {
        const tile = switch (input) {
            .tile => |tile| tile,
            .frame => return input,
        };
        return .{ .tile = try applyOffsetLimit(w, tile, kept, &s.skip, &s.left) orelse return null };
    }

    fn applyOffsetLimit(w: *Worker, input: C.Tile, kept: usize, skip: *usize, left: *usize) !?C.Tile {
        if (kept == 0 or left.* == 0) return null;
        if (skip.* >= kept) {
            skip.* -= kept;
            return null;
        }
        if (skip.* == 0 and kept <= left.*) {
            left.* -= kept;
            mark(.limit_passes_on, kept);
            return input;
        }

        const drop = skip.*;
        const take = @min(kept - drop, left.*);
        w.mask.clear();
        const aa = w.mask.allocator();
        mark(if (input.keep.len == 0) .limit_cuts_lanes else .limit_cuts_kept, take);

        if (input.keep.len == 0) {
            const end_lane = drop + take;
            const out_words = (end_lane + 63) / 64;
            const mask = try aa.alloc(u64, out_words);
            @memset(mask, 0);
            var pos = drop;
            while (pos < end_lane) {
                const wi = pos / 64;
                const bit: u6 = @intCast(pos % 64);
                const avail_in_word = 64 - @as(usize, bit);
                const run = @min(end_lane - pos, avail_in_word);
                const bits: u64 = if (run == 64) std.math.maxInt(u64) else ((@as(u64, 1) << @intCast(run)) - 1) << bit;
                mask[wi] |= bits;
                pos += run;
            }
            skip.* = 0;
            left.* -= take;
            var out = input;
            out.len = end_lane;
            out.keep = mask;
            return out;
        }

        const in_words = (input.len + 63) / 64;
        const mask = try aa.alloc(u64, in_words);
        @memset(mask, 0);
        var rem_skip = drop;
        var rem_take = take;
        var last_lane: usize = 0;
        for (0..in_words) |wi| {
            var word = input.keep[wi];
            const base = wi * 64;
            if (base + 64 > input.len) word &= (@as(u64, 1) << @intCast(input.len - base)) - 1;
            if (word == 0) continue;
            const pop = @popCount(word);
            if (rem_skip >= pop) {
                rem_skip -= pop;
                continue;
            }
            while (word != 0 and rem_take > 0) : (word &= word - 1) {
                if (rem_skip > 0) {
                    rem_skip -= 1;
                    continue;
                }
                const bit: u6 = @intCast(@ctz(word));
                mask[wi] |= @as(u64, 1) << bit;
                last_lane = base + bit;
                rem_take -= 1;
            }
            if (rem_take == 0) break;
        }
        skip.* = 0;
        left.* -= take;
        var out = input;
        out.len = last_lane + 1;
        out.keep = mask[0 .. (out.len + 63) / 64];
        return out;
    }

    fn releaseRemaining(s: *LimitStore) void {
        // Where nothing had to wait, the list is shorter than the segments that are through.
        for (s.segments.items[@min(s.head, s.segments.items.len)..]) |*seg| seg.deinit(s.allocator);
    }

    /// One worker at a time hands out ready tiles in exact segment order, applying `offset`
    /// and `limit` once across all segments. Reports `Reply.enough = s.head` only AFTER the
    /// last row has been handed out (`flow == .next`).
    fn handOut(s: *LimitStore, w: *Worker) !Reply {
        if (w.emitting) {
            w.emitting = false;
            s.emitting = false;
        }
        if (s.emitting) return .{};

        while (s.left > 0 and s.head < s.segments.items.len) {
            const seg = &s.segments.items[s.head];
            if (seg.hasQueued()) {
                const item = &seg.queue.items[seg.front];
                if (s.skip >= item.kept) {
                    s.skip -= item.kept;
                    item.deinit();
                    seg.front += 1;
                    if (seg.front == seg.queue.items.len) {
                        seg.front = 0;
                        seg.queue.clearRetainingCapacity();
                    }
                    continue;
                }
                const wanted = (try s.cut(w, item.offer, item.kept)).?;
                w.held = item.*;
                seg.front += 1;
                if (seg.front == seg.queue.items.len) {
                    seg.front = 0;
                    seg.queue.clearRetainingCapacity();
                }
                w.emitting = true;
                s.emitting = true;
                return .{ .output = wanted, .flow = .more };
            }
            if (!seg.ended) break;
            seg.deinit(s.allocator);
            s.head += 1;
        }
        if (s.left == 0) {
            s.releaseRemaining();
            return .{ .enough = s.head };
        }
        return .{};
    }

    pub fn seal(_: *LimitStore) !C.Outcome {
        return .streamed;
    }

    pub fn deinit(self: *LimitStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            if (w.held) |*h| h.deinit();
            w.mask.deinit();
        }
        a.free(self.workers);
        for (self.segments.items) |*seg| seg.deinit(a);
        self.segments.deinit(a);
        a.destroy(self);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    _: C.Evaluator,
) anyerror!C.RunningStep {
    const plan = switch (step.op) {
        .limit => |l| l,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;

    const self = try a.create(LimitStore);
    errdefer a.destroy(self);

    const ws = try a.alloc(LimitStore.Worker, workers);
    for (ws) |*w| {
        w.* = .{
            .parent = self,
            .mask = .of(a, lease.bytes, workers),
        };
    }

    self.* = .{
        .allocator = a,
        .schema = step.schema,
        .plan = plan,
        .workers = ws,
        .skip = plan.offset,
        .left = plan.limit orelse std.math.maxInt(usize),
    };
    return stage.running(LimitStore, self);
}

// ---------------------------------------------------------------------------
// Tests: zero-copy fast path, out-of-order segments with dictionary/text/keep
// compaction, offset/limit, Reply.enough after last row, unbounded passthrough,
// zero-arm LIMIT 0, empty input, and OOM at every allocation.
// ---------------------------------------------------------------------------

const DummyEval = struct {
    fn eval(_: *const anyopaque, _: C.ProgramId, _: C.Tile, _: C.Lease) anyerror!C.Column {
        return error.Unused;
    }
};
const dummy_eval: C.Evaluator = .{ .ctx = &dummy_eval, .evaluate = DummyEval.eval };

fn drainReplies(alloc: Allocator, w: C.StepWorker, first: C.Reply, out_ids: *std.ArrayList(i64), out_enough: *?u64) !void {
    var rep = first;
    while (true) {
        if (rep.output) |off| {
            const ids = off.tile.columns[0].data.int;
            for (0..off.tile.len) |r| {
                if (C.isSet(off.tile.keep, r)) try out_ids.append(alloc, ids[r]);
            }
        }
        if (rep.enough) |e| {
            try std.testing.expect(rep.flow == .next);
            try std.testing.expect(rep.output == null);
            out_enough.* = e;
        }
        if (rep.flow != .more) break;
        rep = try w.more(w.ctx);
    }
}

fn runStreamingLimitScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .limit = .{ .limit = 3, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, dummy_eval);
    defer st.deinit(st.ctx);
    const w0 = st.worker(st.ctx, 0);
    const w1 = st.worker(st.ctx, 1);
    const w2 = st.worker(st.ctx, 2);

    var got_ids: std.ArrayList(i64) = .empty;
    defer got_ids.deinit(a);
    var enough: ?u64 = null;

    const s2_id = [_]i64{ 50, 60, 70 };
    const s2_tag = [_]C.Text{ "e", "f", "g" };
    try drainReplies(a, w2, try w2.tile(w2.ctx, .{
        .columns = &.{ .{ .data = .{ .int = &s2_id } }, .{ .data = .{ .bytes = &s2_tag } } },
        .len = 3,
        .segment = 2,
    }), &got_ids, &enough);
    try drainReplies(a, w2, try w2.endSegment(w2.ctx, 2, null), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    const s1_id = [_]i64{ 30, 40 };
    const s1_tag = [_]C.Text{ "c", "" };
    const s1_v = [_]u64{0b01};
    try drainReplies(a, w1, try w1.tile(w1.ctx, .{
        .columns = &.{ .{ .data = .{ .int = &s1_id } }, .{ .valid = &s1_v, .data = .{ .bytes = &s1_tag } } },
        .len = 2,
        .segment = 1,
    }), &got_ids, &enough);
    try drainReplies(a, w1, try w1.endSegment(w1.ctx, 1, null), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    const s0_id = [_]i64{ 10, 20 };
    const s0_tag = [_]C.Text{ "a", "b" };
    try drainReplies(a, w0, try w0.tile(w0.ctx, .{
        .columns = &.{ .{ .data = .{ .int = &s0_id } }, .{ .data = .{ .bytes = &s0_tag } } },
        .len = 2,
        .segment = 0,
    }), &got_ids, &enough);
    try drainReplies(a, w0, try w0.endSegment(w0.ctx, 0, null), &got_ids, &enough);

    try std.testing.expectEqualSlices(i64, &.{ 20, 30, 40 }, got_ids.items);
    try std.testing.expectEqual(@as(?u64, 1), enough);
    try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
}

test "limit: out-of-order segments, offset, Reply.enough after last row, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runStreamingLimitScenario, .{});
}

test "limit: zero-copy head fast path hands out the input tile without copying" {
    const a = std.testing.allocator;
    const schema = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "tag", .meaning = .text },
    };
    const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{} } };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
    defer st.deinit(st.ctx);

    const w0 = st.worker(st.ctx, 0);
    const ids = [_]i64{ 7, 8, 9 };
    const tags = [_]C.Text{ "x", "y", "z" };
    const rep = try w0.tile(w0.ctx, .{
        .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &tags } } },
        .len = 3,
        .segment = 0,
    });
    try std.testing.expect(rep.flow == .more);
    // Exact same slice pointers: zero copy!
    try std.testing.expectEqual(&ids[0], &rep.output.?.tile.columns[0].data.int[0]);
    try std.testing.expectEqual(&tags[0], &rep.output.?.tile.columns[1].data.bytes[0]);
    const done = try w0.more(w0.ctx);
    try std.testing.expect(done.flow == .next);
    try std.testing.expect(done.output == null);
    try std.testing.expect(done.enough == null);
}

test "limit: of a tile that waits, the kept rows go out with their texts and NULLs" {
    const a = std.testing.allocator;
    const schema = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "d", .meaning = .text, .nullable = true },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .limit = .{ .limit = 4, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, dummy_eval);
    defer st.deinit(st.ctx);
    const w0 = st.worker(st.ctx, 0);
    const w1 = st.worker(st.ctx, 1);

    // Segment 1 arrives first with 2/10 rows kept -> only those are copied.
    const dict_vals = [_]C.Text{ "alpha", "beta", "gamma", "delta" };
    const s1_ids = [_]i64{ 100, 101, 102, 103, 104, 105, 106, 107, 108, 109 };
    const s1_codes = [_]u32{ 0, 1, 2, 3, 0, 1, 2, 3, 0, 1 };
    const s1_valid = [_]u64{0b1111101111}; // lane 4 is NULL
    const s1_keep = [_]u64{0b0010010000}; // lanes 4 (NULL, id 104) and 7 ("delta", id 107) kept!
    var got_ids: std.ArrayList(i64) = .empty;
    defer got_ids.deinit(a);
    var enough: ?u64 = null;

    try drainReplies(a, w1, try w1.tile(w1.ctx, .{
        .columns = &.{
            .{ .data = .{ .int = &s1_ids } },
            .{ .valid = &s1_valid, .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_vals }, .codes = &s1_codes } } },
        },
        .len = 10,
        .keep = &s1_keep,
        .segment = 1,
    }), &got_ids, &enough);
    try drainReplies(a, w1, try w1.endSegment(w1.ctx, 1, null), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);

    // Segment 0 arrives with 3/5 rows kept (lanes 0, 2, 4 -> ids 10, 12, 14).
    const s0_ids = [_]i64{ 10, 11, 12, 13, 14 };
    const s0_codes = [_]u32{ 0, 1, 2, 3, 1 };
    const s0_keep = [_]u64{0b10101};
    try drainReplies(a, w0, try w0.tile(w0.ctx, .{
        .columns = &.{
            .{ .data = .{ .int = &s0_ids } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_vals }, .codes = &s0_codes } } },
        },
        .len = 5,
        .keep = &s0_keep,
        .segment = 0,
    }), &got_ids, &enough);
    const waited = try w0.endSegment(w0.ctx, 0, null);
    const tags = waited.output.?.tile.columns[1];
    try std.testing.expect(!C.isSet(tags.valid, 0));
    try std.testing.expectEqualStrings("delta", tags.data.bytes[1]);
    try drainReplies(a, w0, waited, &got_ids, &enough);

    // OFFSET 1, LIMIT 4 over [10, 12, 14 | 104, 107] -> [12, 14, 104, 107], enough = 1.
    try std.testing.expectEqualSlices(i64, &.{ 12, 14, 104, 107 }, got_ids.items);
    try std.testing.expectEqual(@as(?u64, 1), enough);
}

test "limit: unbounded ordered passthrough, zero-arm limit 0, and empty input" {
    const a = std.testing.allocator;
    const schema = [_]C.Field{.{ .name = "id", .meaning = .{ .int = .{} } }};

    // Unbounded ordered passthrough (limit = null, offset = 0)
    {
        const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{} } };
        const st = try start(step, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
        defer st.deinit(st.ctx);
        var got: std.ArrayList(i64) = .empty;
        defer got.deinit(a);
        var enough: ?u64 = null;

        const w0 = st.worker(st.ctx, 0);
        const w1 = st.worker(st.ctx, 1);
        const s1 = [_]i64{ 3, 4 };
        const s0 = [_]i64{ 1, 2 };
        try drainReplies(a, w1, try w1.tile(w1.ctx, .{
            .columns = &.{.{ .data = .{ .int = &s1 } }},
            .len = 2,
            .segment = 1,
        }), &got, &enough);
        try drainReplies(a, w1, try w1.endSegment(w1.ctx, 1, null), &got, &enough);
        try drainReplies(a, w0, try w0.tile(w0.ctx, .{
            .columns = &.{.{ .data = .{ .int = &s0 } }},
            .len = 2,
            .segment = 0,
        }), &got, &enough);
        try drainReplies(a, w0, try w0.endSegment(w0.ctx, 0, null), &got, &enough);
        try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, got.items);
        try std.testing.expectEqual(@as(?u64, null), enough);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }

    // Zero-arm LIMIT 0 seals cleanly as .streamed
    {
        const s0: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{ .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }
}

test "limit: the last row can be in a later segment although no row ever had to wait" {
    const a = std.testing.allocator;
    const schema = [_]C.Field{.{ .name = "id", .meaning = .{ .int = .{} } }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .limit = .{ .limit = 5, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 4096 }, 1, dummy_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);
    var got: std.ArrayList(i64) = .empty;
    defer got.deinit(a);
    var enough: ?u64 = null;
    for ([_][2]i64{ .{ 1, 2 }, .{ 3, 4 }, .{ 5, 6 } }, 0..) |ids, segment| {
        const columns = [_]C.Column{.{ .data = .{ .int = &ids } }};
        try drainReplies(a, w, try w.tile(w.ctx, .{
            .columns = &columns,
            .len = 2,
            .segment = segment,
        }), &got, &enough);
        if (segment < 2) try drainReplies(a, w, try w.endSegment(w.ctx, segment, null), &got, &enough);
    }
    try std.testing.expectEqualSlices(i64, &.{ 2, 3, 4, 5, 6 }, got.items);
    try std.testing.expectEqual(@as(?u64, 2), enough);
}

test "limit: one worker retains nothing over a long segment under a tight budget" {
    const BudgetAlloc = struct {
        backing: Allocator,
        used: usize = 0,
        peak: usize = 0,
        limit: usize,

        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{
                .alloc = allocFn,
                .resize = resizeFn,
                .remap = remapFn,
                .free = freeFn,
            } };
        }
        fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.used + len > self.limit) return null;
            const p = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
            self.used += len;
            self.peak = @max(self.peak, self.used);
            return p;
        }
        fn resizeFn(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (new_len > memory.len and self.used + (new_len - memory.len) > self.limit) return false;
            if (!self.backing.rawResize(memory, alignment, new_len, ret_addr)) return false;
            self.used = self.used - memory.len + new_len;
            self.peak = @max(self.peak, self.used);
            return true;
        }
        fn remapFn(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (new_len > memory.len and self.used + (new_len - memory.len) > self.limit) return null;
            const p = self.backing.rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
            self.used = self.used - memory.len + new_len;
            self.peak = @max(self.peak, self.used);
            return p;
        }
        fn freeFn(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.backing.rawFree(memory, alignment, ret_addr);
            self.used -= memory.len;
        }
    };

    const schema = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "s", .meaning = .text },
    };
    // 20 tiles of 512 rows each (~8 KiB per tile in ids + text = ~160 KiB total segment);
    // budget is 20 KiB (enough for ~2 tiles, far below the whole segment).
    const tile_len: usize = 512;
    const num_tiles: usize = 20;
    var ids: [tile_len]i64 = undefined;
    var tags: [tile_len]C.Text = undefined;
    for (&tags) |*t| t.* = "payload_";

    // Both unbounded streaming and OFFSET+LIMIT must stream all 20 tiles without growing memory.
    for ([_]C.LimitPlan{ .{}, .{ .offset = 700, .limit = 8000 } }) |plan| {
        var bud: BudgetAlloc = .{ .backing = std.testing.allocator, .limit = 20 * 1024 };
        const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .limit = plan } };
        const st = try start(step, &.{}, .{ .allocator = bud.allocator(), .bytes = bud.limit }, 1, dummy_eval);
        defer {
            st.deinit(st.ctx);
            std.testing.expectEqual(@as(usize, 0), bud.used) catch unreachable;
        }
        const w0 = st.worker(st.ctx, 0);
        const baseline = bud.used;

        var emitted: usize = 0;
        var expected_next: i64 = @intCast(plan.offset);
        var enough: ?u64 = null;
        for (0..num_tiles) |ti| {
            for (&ids, 0..) |*v, r| v.* = @intCast(ti * tile_len + r);
            var rep = try w0.tile(w0.ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &tags } } },
                .len = tile_len,
                .segment = 0,
                .first = ti * tile_len,
            });
            while (true) {
                if (rep.output) |off| {
                    const out_ids = off.tile.columns[0].data.int;
                    for (0..off.tile.len) |r| {
                        if (!C.isSet(off.tile.keep, r)) continue;
                        try std.testing.expectEqual(expected_next, out_ids[r]);
                        expected_next += 1;
                        emitted += 1;
                    }
                }
                if (rep.enough) |e| enough = e;
                if (rep.flow != .more) break;
                rep = try w0.more(w0.ctx);
            }
            if (enough != null) break;
        }
        if (enough == null) {
            const end_rep = try w0.endSegment(w0.ctx, 0, null);
            try std.testing.expect(end_rep.flow == .next and end_rep.output == null);
        }
        if (plan.limit) |lim| {
            try std.testing.expectEqual(lim, emitted);
            try std.testing.expectEqual(@as(?u64, 0), enough);
        } else {
            try std.testing.expectEqual(num_tiles * tile_len, emitted);
            try std.testing.expectEqual(@as(?u64, null), enough);
            // Zero bytes allocated during unbounded streaming!
            try std.testing.expectEqual(baseline, bud.peak);
        }
        try std.testing.expect(bud.peak <= bud.limit);
    }
}

const Lines = struct {
    /// A frame here is text, which its writer would copy as it is.
    fn frame(text: []const u8, segment: u64, count: u64) C.Frame {
        return .{ .segment = segment, .rows = count, .format = "lines", .bytes = text, .retain = retain };
    }
    fn retain(f: C.Frame, a: Allocator) !C.Frame {
        var own = f;
        own.bytes = try a.dupe(u8, f.bytes);
        return own;
    }

    fn follow(a: Allocator, out: *std.ArrayList(u8), w: C.StepWorker, first: C.Reply) !void {
        var reply = first;
        while (true) : (reply = try w.more(w.ctx)) {
            if (reply.output) |offer| switch (offer) {
                .frame => |f| try out.appendSlice(a, f.bytes),
                .tile => |tile| for (tile.columns[0].data.bytes) |text| try out.appendSlice(a, text),
            };
            if (reply.flow == .next) return;
        }
    }
};

fn framesBetweenTiles(a: Allocator) !void {
    const schema = [_]C.Field{.{ .name = "line", .meaning = .text }};
    const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{} } };
    const running = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, dummy_eval);
    defer running.deinit(running.ctx);
    const slow = running.worker(running.ctx, 0);
    const quick = running.worker(running.ctx, 1);
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);

    // Segments 1 to 4 are through before the first gives a row: a frame, nothing at all, a tile, a frame.
    var lent: [2]u8 = "b\n".*;
    try Lines.follow(a, &out, quick, try quick.frame(quick.ctx, Lines.frame(&lent, 1, 1)));
    lent = "?\n".*; // the reader has moved on
    try Lines.follow(a, &out, quick, try quick.endSegment(quick.ctx, 1, null));
    try Lines.follow(a, &out, quick, try quick.endSegment(quick.ctx, 2, null));
    const texts = [_]C.Text{ "c\n", "d\n" };
    try Lines.follow(a, &out, quick, try quick.tile(quick.ctx, .{
        .columns = &.{.{ .data = .{ .bytes = &texts } }},
        .len = 2,
        .segment = 3,
    }));
    try Lines.follow(a, &out, quick, try quick.endSegment(quick.ctx, 3, null));
    lent = "e\n".*;
    try Lines.follow(a, &out, quick, try quick.frame(quick.ctx, Lines.frame(&lent, 4, 1)));
    lent = "?\n".*;
    try std.testing.expectEqualStrings("", out.items);

    // A frame without rows is nothing, and one of the first open segment goes out as it came.
    try Lines.follow(a, &out, slow, try slow.frame(slow.ctx, Lines.frame("", 0, 0)));
    const head = Lines.frame("a\n", 0, 1);
    const reply = try slow.frame(slow.ctx, head);
    try std.testing.expectEqual(head.bytes.ptr, reply.output.?.frame.bytes.ptr);
    try Lines.follow(a, &out, slow, reply);
    try Lines.follow(a, &out, slow, try slow.endSegment(slow.ctx, 0, null));
    try std.testing.expectEqualStrings("a\nb\nc\nd\ne\n", out.items);
    try std.testing.expectEqual(C.Outcome.streamed, try running.seal(running.ctx));
}

test "limit: frames keep their place among tiles, and one that waits is a copy" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, framesBetweenTiles, .{});
}

test "limit: no frame where rows have to be cut, and one that still waits is freed" {
    const a = std.testing.allocator;
    for ([_]C.LimitPlan{ .{ .limit = 5 }, .{ .offset = 1 }, .{} }) |plan| {
        const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &.{}, .op = .{ .limit = plan } };
        const running = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, dummy_eval);
        defer running.deinit(running.ctx);
        const w = running.worker(running.ctx, 0);
        const reply = w.frame(w.ctx, Lines.frame("b\n", 1, 1));
        if (plan.limit != null or plan.offset > 0) {
            try std.testing.expectError(error.UnexpectedFrame, reply);
        } else {
            try std.testing.expectEqual(null, (try reply).output);
        }
    }
}
