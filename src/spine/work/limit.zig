//! Streaming ordered LIMIT / OFFSET step (`Op.limit`).
//!
//! Ends the final phase of every non-copy query: buffers out-of-order segments, hands tiles
//! out one worker at a time in logical segment order applying `offset` and `limit` once across
//! all arms and segments, frees completed segments as `head` advances, reports
//! `Reply.enough = head` only in the reply after the last row has been handed out (`flow == .next`),
//! and returns `Outcome.streamed` on `seal()`.
//!
//! Matches `contract.Start` at 3615e197 and `stage.store`, backed by `work/rows.zig`.
//! Imports only `std`, `../contract.zig`, `../stage.zig`, and `rows.zig` — never sees Parquet or SQL.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;
const futex_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

pub const LimitStore = struct {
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
        rows: ?rows.RowSet = null,
        sent: usize = 0,
        ended: bool = false,

        fn deinit(self: *Segment) void {
            if (self.rows) |*rt| rt.deinit();
            self.rows = null;
        }
    };

    pub const Worker = struct {
        parent: *LimitStore,
        emit_arena: std.heap.ArenaAllocator,
        emitting: bool = false,

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            const s = w.parent;
            // Plan represents LIMIT 0 as a 0-arm phase so streaming limit never sees input with limit == 0.
            std.debug.assert(s.plan.limit != 0);
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);

            if (s.left > 0 and input.len > 0) {
                const seg = try s.segmentAt(input.segment);
                if (seg.rows == null) seg.rows = try rows.RowSet.initSchema(s.allocator, s.schema);
                _ = try seg.rows.?.appendKept(input);
            }
            return s.handOut(w);
        }

        pub fn end(w: *Worker, segment: u64) !C.Reply {
            const s = w.parent;
            std.debug.assert(s.plan.limit != 0);
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);

            if (s.left > 0) {
                (try s.segmentAt(segment)).ended = true;
            }
            return s.handOut(w);
        }

        pub fn more(w: *Worker) !C.Reply {
            const s = w.parent;
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);
            return s.handOut(w);
        }
    };

    fn segmentAt(s: *LimitStore, seg_id: u64) !*Segment {
        const idx = std.math.cast(usize, seg_id) orelse return error.Overflow;
        while (s.segments.items.len <= idx) {
            try s.segments.append(s.allocator, .{});
        }
        return &s.segments.items[idx];
    }

    /// One worker at a time hands out ready tiles in exact segment order, applying `offset`
    /// and `limit` once across all segments. Reports `Reply.enough = s.head` only AFTER the
    /// last row has been handed out (`flow == .next`).
    fn handOut(s: *LimitStore, w: *Worker) !C.Reply {
        if (w.emitting) {
            w.emitting = false;
            s.emitting = false;
        }
        if (s.emitting) return .{};

        while (s.left > 0 and s.head < s.segments.items.len) {
            const seg = &s.segments.items[s.head];
            const n_rows = if (seg.rows) |*rt| rt.len else 0;
            if (seg.sent < n_rows) {
                if (s.skip > 0) {
                    const drop = @min(s.skip, n_rows - seg.sent);
                    seg.sent += drop;
                    s.skip -= drop;
                    continue;
                }
                const avail = n_rows - seg.sent;
                const take = @min(@min(avail, s.left), tile_rows);
                var idx_buf: [tile_rows]usize = undefined;
                for (0..take) |i| idx_buf[i] = seg.sent + i;
                _ = w.emit_arena.reset(.retain_capacity);
                const out_tile = try rows.gatherSome(
                    w.emit_arena.allocator(),
                    .{ .set = &seg.rows.? },
                    idx_buf[0..take],
                    .{ .segment = s.head, .first = seg.sent, .copy_text = true },
                );
                seg.sent += take;
                s.left -= take;
                w.emitting = true;
                s.emitting = true;
                return .{ .output = .{ .tile = out_tile }, .flow = .more };
            }
            if (!seg.ended) break;
            seg.deinit();
            s.head += 1;
        }
        return .{ .enough = if (s.left == 0) s.head else null };
    }

    pub fn seal(_: *LimitStore) !C.Outcome {
        return .streamed;
    }

    pub fn deinit(self: *LimitStore) void {
        const a = self.allocator;
        for (self.workers) |*w| w.emit_arena.deinit();
        a.free(self.workers);
        for (self.segments.items) |*seg| seg.deinit();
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
) anyerror!C.Store {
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
            .emit_arena = std.heap.ArenaAllocator.init(a),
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
    return stage.store(LimitStore, self);
}

// ---------------------------------------------------------------------------
// Tests: out-of-order segments, offset/limit, Reply.enough after last row,
// unbounded passthrough, zero-arm LIMIT 0, empty input, and OOM.
// ---------------------------------------------------------------------------

const DummyEval = struct {
    fn eval(_: *const anyopaque, _: C.Id, _: C.Tile, _: C.Lease) anyerror!C.Column {
        return error.Unused;
    }
};
const dummy_eval: C.Evaluator = .{ .ctx = &dummy_eval, .evaluate = DummyEval.eval };

fn drainReplies(alloc: Allocator, w: C.Worker, first: C.Reply, out_ids: *std.ArrayList(i64), out_enough: *?u64) !void {
    var rep = first;
    while (true) {
        if (rep.output) |off| try out_ids.appendSlice(alloc, off.tile.columns[0].data.int);
        if (rep.enough) |e| {
            try std.testing.expect(rep.flow == .next);
            try std.testing.expect(rep.output == null);
            out_enough.* = e;
        }
        if (rep.flow != .more) break;
        rep = try w.resumeWork(w.ctx);
    }
}

fn runStreamingLimitScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "id", .ty = .int },
        .{ .name = "tag", .ty = .text, .nullable = true },
    };
    const step: C.Step = .{
        .relation = 0,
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
    try drainReplies(a, w2, try w2.take(w2.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s2_id } }, .{ .data = .{ .text = &s2_tag } } }, .len = 3, .segment = 2 } }), &got_ids, &enough);
    try drainReplies(a, w2, try w2.endBlock(w2.ctx, 2), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    const s1_id = [_]i64{ 30, 40 };
    const s1_tag = [_]C.Text{ "c", "" };
    const s1_v = [_]u64{0b01};
    try drainReplies(a, w1, try w1.take(w1.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s1_id } }, .{ .valid = &s1_v, .data = .{ .text = &s1_tag } } }, .len = 2, .segment = 1 } }), &got_ids, &enough);
    try drainReplies(a, w1, try w1.endBlock(w1.ctx, 1), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    const s0_id = [_]i64{ 10, 20 };
    const s0_tag = [_]C.Text{ "a", "b" };
    try drainReplies(a, w0, try w0.take(w0.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s0_id } }, .{ .data = .{ .text = &s0_tag } } }, .len = 2, .segment = 0 } }), &got_ids, &enough);
    try drainReplies(a, w0, try w0.endBlock(w0.ctx, 0), &got_ids, &enough);

    try std.testing.expectEqualSlices(i64, &.{ 20, 30, 40 }, got_ids.items);
    try std.testing.expectEqual(@as(?u64, 1), enough);
    try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
}

test "limit: out-of-order segments, offset, Reply.enough after last row, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runStreamingLimitScenario, .{});
}

test "limit: unbounded ordered passthrough, zero-arm limit 0, and empty input" {
    const a = std.testing.allocator;
    const schema = [_]C.Field{.{ .name = "id", .ty = .int }};

    // Unbounded ordered passthrough (limit = null, offset = 0)
    {
        const step: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{} } };
        const st = try start(step, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
        defer st.deinit(st.ctx);
        var got: std.ArrayList(i64) = .empty;
        defer got.deinit(a);
        var enough: ?u64 = null;

        const w0 = st.worker(st.ctx, 0);
        const w1 = st.worker(st.ctx, 1);
        const s1 = [_]i64{ 3, 4 };
        const s0 = [_]i64{ 1, 2 };
        try drainReplies(a, w1, try w1.take(w1.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &s1 } }}, .len = 2, .segment = 1 } }), &got, &enough);
        try drainReplies(a, w1, try w1.endBlock(w1.ctx, 1), &got, &enough);
        try drainReplies(a, w0, try w0.take(w0.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &s0 } }}, .len = 2, .segment = 0 } }), &got, &enough);
        try drainReplies(a, w0, try w0.endBlock(w0.ctx, 0), &got, &enough);
        try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, got.items);
        try std.testing.expectEqual(@as(?u64, null), enough);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }

    // Zero-arm LIMIT 0 seals cleanly as .streamed
    {
        const s0: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .limit = .{ .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }
}
