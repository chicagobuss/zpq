//! Sort step (`Op.sort`: ORDER BY direction/nulls, LIMIT, OFFSET; empty keys = hold in input order).
//!
//! Always holds and seals its rows (`Outcome.sealed` `.rows` tiles, `<= 256` rows each).
//! When `plan.keys.len == 0`, preserves logical input order via `Position.before` (used to
//! materialize reusable inputs such as a CTE read multiple times).
//!
//! Matches `contract.Start` at 3615e197 and `stage.store`, backed by `work/rows.zig`.
//! Imports only `std`, `../contract.zig`, `../stage.zig`, and `rows.zig` — never sees Parquet or SQL.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;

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

    pub const Worker = struct {
        parent: *SortStore,
        rows: rows.RowSet,
        /// Evaluated `plan.keys` values, lazily initialized when `plan.keys.len > 0`.
        keys: ?rows.RowSet = null,
        eval_arena: std.heap.ArenaAllocator,

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            if (input.len == 0) return .{};
            const s = w.parent;

            if (s.plan.keys.len == 0) {
                _ = try w.rows.append(input);
                return .{};
            }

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
            _ = try w.rows.append(input);
            errdefer w.rows.rollback(prev_len, prev_bytes);
            _ = try w.keys.?.appendCols(eval_cols, input);
            return .{};
        }
    };

    pub fn seal(self: *SortStore) !C.Outcome {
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
                        const o = rows.order(kt.value(ki, ra), kt.value(ki, rb), sk.direction == .desc, sk.nulls == .first);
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
        const selected = idx[start_i..end_i];
        const n_tiles = (selected.len + tile_rows - 1) / tile_rows;
        const tiles = try self.out_arena.allocator().alloc(C.Tile, n_tiles);
        var off: usize = 0;
        for (tiles) |*tile| {
            const take = @min(tile_rows, selected.len - off);
            tile.* = try rows.gather(
                self.out_arena.allocator(),
                .{ .set = &combined_rows },
                .{ .rows = selected[off..][0..take] },
                .{ .segment = 0, .first = off, .copy_text = true },
            );
            off += take;
        }
        self.sealed_tiles = tiles;
        return .{ .sealed = .{ .rows = .{ .tiles = self.sealed_tiles } } };
    }

    pub fn deinit(self: *SortStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            w.rows.deinit();
            if (w.keys) |*kt| kt.deinit();
            w.eval_arena.deinit();
        }
        a.free(self.workers);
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
        }
        a.free(ws);
    }
    for (ws) |*w| {
        w.* = .{
            .parent = self,
            .rows = try rows.RowSet.initSchema(a, step.schema),
            .eval_arena = std.heap.ArenaAllocator.init(a),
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
    };
    return stage.store(SortStore, self);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort (multi-tile, out-of-order segments, NULLs, ties, dicts,
// computed key, limit/offset), key-less CTE materialization in Position order,
// empty input, and OOM at every allocation.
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
    try std.testing.expect(!rows.valid(t.columns[1].valid, 1));
    try std.testing.expectEqualStrings("alpha", t.columns[1].data.text[2]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[3]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[4]);
    try std.testing.expectEqual(@as(f64, 1.5), t.columns[2].data.double[3]);
    try std.testing.expectEqual(@as(f64, 5.0), t.columns[2].data.double[4]);
}

test "sort: ordered multi-tile, out-of-order segments, NULLs, ties, dicts, limit/offset, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runSortScenario, .{});
}

test "sort: empty keys seals rows in logical Position order (reusable CTE materialization)" {
    const schema = [_]C.Field{.{ .name = "id", .ty = .int }};
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{} },
    };
    const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 3, col_eval);
    defer st.deinit(st.ctx);

    const s2 = [_]i64{ 50, 60 };
    const s0 = [_]i64{ 10, 20 };
    const s1 = [_]i64{ 30, 40 };
    _ = try st.worker(st.ctx, 2).take(st.worker(st.ctx, 2).ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &s2 } }}, .len = 2, .segment = 2 } });
    _ = try st.worker(st.ctx, 0).take(st.worker(st.ctx, 0).ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &s0 } }}, .len = 2, .segment = 0 } });
    _ = try st.worker(st.ctx, 1).take(st.worker(st.ctx, 1).ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &s1 } }}, .len = 2, .segment = 1 } });

    const out = try st.seal(st.ctx);
    try std.testing.expectEqualSlices(i64, &.{ 10, 20, 30, 40, 50, 60 }, out.sealed.rows.tiles[0].columns[0].data.int);
}

test "sort: computed key via Evaluator, limit 0, and empty input" {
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

    // Ordered sort with limit = 0 seals empty rows
    {
        const s0: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2 };
        _ = try st.worker(st.ctx, 0).take(st.worker(st.ctx, 0).ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 2 } });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }
}
