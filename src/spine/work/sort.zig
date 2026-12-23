//! Sort step (`SortPlan`: ORDER BY direction/nulls, LIMIT, OFFSET; empty keys = streaming LIMIT).
//!
//! Matches `contract.Start` at 63ac7236 and `stage.store` at 11d49a2c, backed by `work/rows.zig`.
//! - With `plan.keys.len > 0`: collects kept rows and evaluated sort keys per worker, sorts
//!   once in `seal()` by `(keys, Position.before)`, slices `[offset .. offset + limit]`, and
//!   returns `.{ .sealed = .{ .rows = .{ .tiles = ... } } }`.
//! - With `plan.keys.len == 0` (streaming LIMIT / ordered passthrough): buffers segments out
//!   of order, hands tiles out one worker at a time in logical segment order applying `offset`
//!   and `limit` once across all segments, reports `Reply.enough = head` only in the reply
//!   after the last row is handed out, frees completed segments as `head` advances, and
//!   returns `.streamed` on `seal()`.
//!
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

pub const SortStore = struct {
    allocator: Allocator,
    schema: C.Schema,
    plan: C.SortPlan,
    evaluator: C.Evaluator,
    workers: []Worker,
    out_arena: std.heap.ArenaAllocator,
    sealed_tiles: []C.Tile = &.{},

    // Streaming LIMIT / ordered passthrough state (`plan.keys.len == 0`).
    // Guarded by `stream_lock`; one worker emits at a time (`emitting`), while others deposit
    // their segment's tiles and return immediately.
    stream_lock: std.Io.Mutex = .init,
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
        parent: *SortStore,
        rows: rows.RowSet,
        /// Evaluated `plan.keys` values, lazily initialized on the first non-empty tile.
        keys: ?rows.RowSet = null,
        eval_arena: std.heap.ArenaAllocator,
        emit_arena: std.heap.ArenaAllocator,
        emitting: bool = false,

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len == 0) return s.streamTile(w, input);
            if (input.len == 0) return .{};

            _ = w.eval_arena.reset(.retain_capacity);
            const scratch: C.Lease = .{ .allocator = w.eval_arena.allocator(), .bytes = 0 };
            const eval_cols = try scratch.allocator.alloc(C.Column, s.plan.keys.len);
            for (s.plan.keys, eval_cols) |k, *dst| {
                dst.* = try s.evaluator.eval(k.expr, input, scratch);
            }
            if (w.keys == null) {
                w.keys = try rows.RowSet.initColumns(s.allocator, eval_cols);
            }

            const prev_len = w.rows.len;
            const prev_bytes = w.rows.text_bytes.items.len;
            _ = try w.rows.appendKept(input);
            errdefer w.rows.rollback(prev_len, prev_bytes);
            _ = try w.keys.?.appendKeptCols(eval_cols, input.keep, input.len, input.segment, input.first);
            return .{};
        }

        pub fn end(w: *Worker, segment: u64) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len != 0) return .{};
            return s.streamEnd(w, segment);
        }

        pub fn more(w: *Worker) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len != 0) return .{};
            s.stream_lock.lockUncancelable(futex_io);
            defer s.stream_lock.unlock(futex_io);
            return s.handOut(w);
        }
    };

    fn segmentAt(s: *SortStore, seg_id: u64) !*Segment {
        const idx = std.math.cast(usize, seg_id) orelse return error.Overflow;
        while (s.segments.items.len <= idx) {
            try s.segments.append(s.allocator, .{});
        }
        return &s.segments.items[idx];
    }

    fn streamTile(s: *SortStore, w: *Worker, input: C.Tile) !C.Reply {
        // Plan represents LIMIT 0 as a 0-arm phase so streaming sort never sees input with limit == 0.
        std.debug.assert(s.plan.limit != 0);
        s.stream_lock.lockUncancelable(futex_io);
        defer s.stream_lock.unlock(futex_io);

        if (s.left > 0 and input.len > 0) {
            const seg = try s.segmentAt(input.segment);
            if (seg.rows == null) seg.rows = try rows.RowSet.initSchema(s.allocator, s.schema);
            _ = try seg.rows.?.appendKept(input);
        }
        return s.handOut(w);
    }

    fn streamEnd(s: *SortStore, w: *Worker, segment: u64) !C.Reply {
        std.debug.assert(s.plan.limit != 0);
        s.stream_lock.lockUncancelable(futex_io);
        defer s.stream_lock.unlock(futex_io);

        if (s.left > 0) {
            (try s.segmentAt(segment)).ended = true;
        }
        return s.handOut(w);
    }

    /// One worker at a time hands out ready tiles in exact segment order, applying `offset`
    /// and `limit` once across all segments. Reports `Reply.enough = s.head` only AFTER the
    /// last row has been handed out (`flow == .next`).
    fn handOut(s: *SortStore, w: *Worker) !C.Reply {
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

    pub fn seal(self: *SortStore) !C.Outcome {
        if (self.plan.keys.len == 0) return .streamed;
        const a = self.allocator;

        var combined_rows = try rows.RowSet.initSchema(a, self.schema);
        defer combined_rows.deinit();

        var key_types_opt: ?[]C.Type = null;
        defer if (key_types_opt) |kt| a.free(kt);
        for (self.workers) |*w| {
            if (w.keys) |*kt| {
                const ts = try a.alloc(C.Type, kt.cols.len);
                for (kt.cols, ts) |c, *t| t.* = c.ty;
                key_types_opt = ts;
                break;
            }
        }
        var combined_keys: ?rows.RowSet = if (key_types_opt) |ts| try rows.RowSet.initTypes(a, ts) else null;
        defer if (combined_keys) |*ck| ck.deinit();

        for (self.workers) |*w| {
            if (w.rows.len == 0) continue;
            try combined_rows.appendSet(&w.rows);
            if (combined_keys) |*ck| try ck.appendSet(&w.keys.?);
        }

        if (combined_rows.len == 0 or self.plan.limit == 0) {
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        const idx = try a.alloc(usize, combined_rows.len);
        defer a.free(idx);
        for (idx, 0..) |*slot, i| slot.* = i;

        const Ctx = struct {
            rows: *const rows.RowSet,
            keys: ?*const rows.RowSet,
            spec: []const C.SortKey,
            idx: []usize,

            pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                const ra = c.idx[i];
                const rb = c.idx[j];
                if (c.keys) |kt| {
                    for (c.spec, 0..) |sk, ki| {
                        const o = kt.compareCol(ki, ra, rb, sk.direction == .desc, sk.nulls == .first);
                        if (o != .eq) return o == .lt;
                    }
                }
                return c.rows.positions.items[ra].before(c.rows.positions.items[rb]);
            }
            pub fn swap(c: @This(), i: usize, j: usize) void {
                std.mem.swap(usize, &c.idx[i], &c.idx[j]);
            }
        };
        std.sort.pdqContext(0, idx.len, Ctx{
            .rows = &combined_rows,
            .keys = if (combined_keys) |*ck| ck else null,
            .spec = self.plan.keys,
            .idx = idx,
        });

        const start_i = @min(self.plan.offset, idx.len);
        const end_i = if (self.plan.limit) |lim| @min(idx.len, start_i +| lim) else idx.len;
        self.sealed_tiles = try rows.gatherTiles(
            self.out_arena.allocator(),
            .{ .set = &combined_rows },
            idx[start_i..end_i],
            tile_rows,
            true,
        );
        return .{ .sealed = .{ .rows = .{ .tiles = self.sealed_tiles } } };
    }

    pub fn deinit(self: *SortStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            w.rows.deinit();
            if (w.keys) |*kt| kt.deinit();
            w.eval_arena.deinit();
            w.emit_arena.deinit();
        }
        a.free(self.workers);
        for (self.segments.items) |*seg| seg.deinit();
        self.segments.deinit(a);
        self.out_arena.deinit();
        a.destroy(self);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.Store {
    const plan = switch (step.op) {
        .sort => |s| s,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;

    const self = try a.create(SortStore);
    errdefer a.destroy(self);

    const ws = try a.alloc(SortStore.Worker, workers);
    var inited: usize = 0;
    errdefer {
        for (ws[0..inited]) |*w| {
            w.rows.deinit();
            w.eval_arena.deinit();
            w.emit_arena.deinit();
        }
        a.free(ws);
    }
    for (ws) |*w| {
        w.* = .{
            .parent = self,
            .rows = try rows.RowSet.initSchema(a, step.schema),
            .eval_arena = std.heap.ArenaAllocator.init(a),
            .emit_arena = std.heap.ArenaAllocator.init(a),
        };
        inited += 1;
    }

    self.* = .{
        .allocator = a,
        .schema = step.schema,
        .plan = plan,
        .evaluator = evaluator,
        .workers = ws,
        .out_arena = std.heap.ArenaAllocator.init(a),
        .skip = plan.offset,
        .left = plan.limit orelse std.math.maxInt(usize),
    };
    return stage.store(SortStore, self);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort, streaming LIMIT + Reply.enough, computed keys, empty
// input, zero-arm LIMIT 0, and OOM at every allocation.
// ---------------------------------------------------------------------------

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.Id, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id == 99) {
            const src = tile.columns[0];
            const out = try scratch.allocator.alloc(i64, tile.len);
            for (src.data.int, out) |v, *o| o.* = -v;
            return .{ .valid = src.valid, .data = .{ .int = out } };
        }
        return tile.columns[id];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

fn runSortScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .ty = .int, .nullable = true },
        .{ .name = "tag", .ty = .text, .nullable = true },
        .{ .name = "v", .ty = .double, .nullable = true },
    };
    const keys = [_]C.SortKey{
        .{ .expr = 0, .direction = .desc, .nulls = .last },
        .{ .expr = 1, .direction = .asc, .nulls = .first },
    };
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, col_eval);
    defer st.deinit(st.ctx);

    // Feed segment 2 BEFORE segment 0 to prove tie-breaking uses tile.segment, not arrival order.
    const t2_k = [_]i64{ 10, 5 };
    const t2_tag = [_]C.Text{ "beta", "delta" };
    const t2_v = [_]f64{ 5.0, 6.0 };
    const t2_cols = [_]C.Column{
        .{ .data = .{ .int = &t2_k } },
        .{ .data = .{ .text = &t2_tag } },
        .{ .data = .{ .double = &t2_v } },
    };
    const w2 = st.worker(st.ctx, 2);
    _ = try w2.take(w2.ctx, .{ .tile = .{ .columns = &t2_cols, .len = 2, .segment = 2, .first = 0 } });

    const dict1 = [_]C.Text{ "alpha", "gamma" };
    const t1_k = [_]i64{ 20, 10, 20 };
    const t1_tag_codes = [_]u32{ 1, 0, 0 };
    const t1_v = [_]f64{ 2.0, 3.0, 4.0 };
    const t1_cols = [_]C.Column{
        .{ .data = .{ .int = &t1_k } },
        .{ .data = .{ .dictionary = .{ .values = .{ .text = &dict1 }, .codes = &t1_tag_codes } } },
        .{ .data = .{ .double = &t1_v } },
    };
    const w1 = st.worker(st.ctx, 1);
    _ = try w1.take(w1.ctx, .{ .tile = .{ .columns = &t1_cols, .len = 3, .segment = 1, .first = 0 } });

    const dict0 = [_]C.Text{ "beta", "alpha" };
    const t0_k = [_]i64{ 10, 999, 10, 0 };
    const t0_k_valid = [_]u64{0b0111};
    const t0_tag_codes = [_]u32{ 0, 1, 1, 0 };
    const t0_tag_valid = [_]u64{0b1011};
    const t0_v = [_]f64{ 1.5, 9.9, -0.0, std.math.nan(f64) };
    const t0_keep = [_]u64{0b1101};
    const t0_cols = [_]C.Column{
        .{ .valid = &t0_k_valid, .data = .{ .int = &t0_k } },
        .{ .valid = &t0_tag_valid, .data = .{ .dictionary = .{ .values = .{ .text = &dict0 }, .codes = &t0_tag_codes } } },
        .{ .data = .{ .double = &t0_v } },
    };
    const w0 = st.worker(st.ctx, 0);
    _ = try w0.take(w0.ctx, .{ .tile = .{ .columns = &t0_cols, .len = 4, .segment = 0, .first = 0, .keep = &t0_keep } });

    const out = try st.seal(st.ctx);
    const tiles = out.sealed.rows.tiles;
    try std.testing.expectEqual(@as(usize, 1), tiles.len);
    const t = tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 20, 10, 10, 10, 10 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("gamma", t.columns[1].data.text[0]);
    try std.testing.expect(!rows.isValid(t.columns[1].valid, 1));
    try std.testing.expectEqualStrings("alpha", t.columns[1].data.text[2]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[3]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[4]);
    try std.testing.expectEqual(@as(f64, 1.5), t.columns[2].data.double[3]);
    try std.testing.expectEqual(@as(f64, 5.0), t.columns[2].data.double[4]);
}

test "sort: ordered multi-tile, out-of-order segments, NULLs, ties, dicts, limit/offset, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runSortScenario, .{});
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
        .op = .{ .sort = .{ .keys = &.{}, .limit = 3, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, col_eval);
    defer st.deinit(st.ctx);
    const w0 = st.worker(st.ctx, 0);
    const w1 = st.worker(st.ctx, 1);
    const w2 = st.worker(st.ctx, 2);

    var got_ids: std.ArrayList(i64) = .empty;
    defer got_ids.deinit(a);
    var enough: ?u64 = null;

    const drainReplies = struct {
        fn run(alloc: Allocator, w: C.Worker, first: C.Reply, out_ids: *std.ArrayList(i64), out_enough: *?u64) !void {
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
    }.run;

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

test "sort: streaming LIMIT with out-of-order segments, offset, Reply.enough after last row, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runStreamingLimitScenario, .{});
}

test "sort: computed key via Evaluator, zero-arm limit 0, and empty input" {
    const schema = [_]C.Field{.{ .name = "k", .ty = .int }};
    const keys = [_]C.SortKey{.{ .expr = 99, .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 10 } },
    };

    // Empty input
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Computed key (-k ASC == k DESC)
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const ks = [_]i64{ 3, 1, 9, 2 };
        _ = try w.take(w.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 4 } });
        const out = try st.seal(st.ctx);
        try std.testing.expectEqualSlices(i64, &.{ 9, 3, 2, 1 }, out.sealed.rows.tiles[0].columns[0].data.int);
    }

    // Streaming limit = 0 (zero-arm phase: no input tiles, seals cleanly as .streamed)
    {
        const s0: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &.{}, .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }
}
