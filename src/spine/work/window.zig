//! Window step (`WindowPlan`: `partition`, `order`, `calls: rank | partition_sum`).
//!
//! Matches `contract.Start` at 63ac7236 and `stage.store` at 11d49a2c. Evaluates partition,
//! order, and `partition_sum` expressions via `contract.Evaluator`, collects kept rows per
//! worker (including from sealed `GroupTable` inputs fed as segments by `stored.open`), sorts
//! once in `seal()` by `(partition, order, Position.before)`, computes every `.rank` (comparing
//! only `order` expressions, excluding `Position`) and whole-partition `.partition_sum`
//! (including NULL partitions, ties, and all-NULL sums), and emits owned `<= 256`-row
//! `Product.rows` tiles in deterministic order.
//!
//! Imports only `std`, `../contract.zig`, `../stage.zig`, and `sort.zig` — never sees Parquet or SQL.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const sort = @import("sort.zig");
const Allocator = std.mem.Allocator;

comptime {
    _ = @as(C.Start, start);
}

const ComputedCol = struct {
    ty: C.Type,
    valid: []bool,
    ints: []i64 = &.{},
    doubles: []f64 = &.{},

    fn alloc(a: Allocator, ty: C.Type, n: usize) !ComputedCol {
        const valid = try a.alloc(bool, n);
        errdefer a.free(valid);
        @memset(valid, true);
        return switch (ty) {
            .int => .{ .ty = ty, .valid = valid, .ints = try a.alloc(i64, n) },
            .double => .{ .ty = ty, .valid = valid, .doubles = try a.alloc(f64, n) },
            else => error.UnsupportedWindowType,
        };
    }

    fn deinit(self: ComputedCol, a: Allocator) void {
        a.free(self.valid);
        if (self.ints.len != 0) a.free(self.ints);
        if (self.doubles.len != 0) a.free(self.doubles);
    }
};

fn samePart(kt: *const sort.RowTable, a: usize, b: usize, n_part: usize) bool {
    for (0..n_part) |ci| {
        if (sort.compareCol(kt, ci, a, b, false, true) != .eq) return false;
    }
    return true;
}

fn sameOrder(kt: *const sort.RowTable, a: usize, b: usize, n_part: usize, order: []const C.SortKey) bool {
    for (order, 0..) |sk, oi| {
        if (sort.compareCol(kt, n_part + oi, a, b, sk.direction == .desc, sk.nulls == .first) != .eq) {
            return false;
        }
    }
    return true;
}

fn materializeWithWindows(
    arena: Allocator,
    tbl: *const sort.RowTable,
    order: []const usize,
    computed: []const ComputedCol,
) ![]C.Tile {
    if (order.len == 0) return &.{};
    const n_tiles = (order.len + sort.tile_rows - 1) / sort.tile_rows;
    const tiles = try arena.alloc(C.Tile, n_tiles);
    const total_cols = tbl.cols.len + computed.len;
    var off: usize = 0;
    for (tiles, 0..) |*t, ti| {
        const take = @min(sort.tile_rows, order.len - off);
        const slice = order[off .. off + take];
        const cols = try arena.alloc(C.Column, total_cols);
        const n_words = (take + 63) / 64;

        for (tbl.cols, 0..) |src, ci| {
            var any_null = false;
            for (slice) |r| if (!src.valid.items[r]) {
                any_null = true;
                break;
            };
            var valid_bits: []u64 = &.{};
            if (any_null) {
                valid_bits = try arena.alloc(u64, n_words);
                @memset(valid_bits, 0);
                for (slice, 0..) |r, i| if (src.valid.items[r]) {
                    valid_bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
            }
            cols[ci] = .{
                .valid = valid_bits,
                .data = switch (src.data) {
                    .boolean => |s| blk: {
                        const o = try arena.alloc(bool, take);
                        for (slice, o) |r, *d| d.* = s.items[r];
                        break :blk .{ .boolean = o };
                    },
                    .int => |s| blk: {
                        const o = try arena.alloc(i64, take);
                        for (slice, o) |r, *d| d.* = s.items[r];
                        break :blk .{ .int = o };
                    },
                    .double => |s| blk: {
                        const o = try arena.alloc(f64, take);
                        for (slice, o) |r, *d| d.* = s.items[r];
                        break :blk .{ .double = o };
                    },
                    .text => blk: {
                        const o = try arena.alloc(C.Text, take);
                        for (slice, o) |r, *d| {
                            d.* = if (!src.valid.items[r]) "" else try arena.dupe(u8, tbl.textAt(ci, r));
                        }
                        break :blk .{ .text = o };
                    },
                },
            };
        }

        for (computed, 0..) |wc, wi| {
            var any_null = false;
            for (slice) |r| if (!wc.valid[r]) {
                any_null = true;
                break;
            };
            var valid_bits: []u64 = &.{};
            if (any_null) {
                valid_bits = try arena.alloc(u64, n_words);
                @memset(valid_bits, 0);
                for (slice, 0..) |r, i| if (wc.valid[r]) {
                    valid_bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
            }
            cols[tbl.cols.len + wi] = .{
                .valid = valid_bits,
                .data = switch (wc.ty) {
                    .int => blk: {
                        const o = try arena.alloc(i64, take);
                        for (slice, o) |r, *d| d.* = wc.ints[r];
                        break :blk .{ .int = o };
                    },
                    .double => blk: {
                        const o = try arena.alloc(f64, take);
                        for (slice, o) |r, *d| d.* = wc.doubles[r];
                        break :blk .{ .double = o };
                    },
                    else => unreachable,
                },
            };
        }

        t.* = .{ .columns = cols, .len = take, .segment = 0, .first = ti * sort.tile_rows };
        off += take;
    }
    return tiles;
}

pub const WindowStore = struct {
    allocator: Allocator,
    input_schema: C.Schema,
    output_schema: C.Schema,
    plan: C.WindowPlan,
    evaluator: C.Evaluator,
    n_sum_args: usize,
    workers: []Worker,
    out_arena: std.heap.ArenaAllocator,
    sealed_tiles: []C.Tile = &.{},

    pub const Worker = struct {
        parent: *WindowStore,
        rows: sort.RowTable,
        /// Evaluated helper columns in order: [partition..., order..., sum_args...].
        evals: ?sort.RowTable = null,
        eval_arena: std.heap.ArenaAllocator,

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            if (input.len == 0) return .{};
            const p = w.parent;
            _ = w.eval_arena.reset(.retain_capacity);
            const scratch: C.Lease = .{ .allocator = w.eval_arena.allocator(), .bytes = 0 };

            const n_eval = p.plan.partition.len + p.plan.order.len + p.n_sum_args;
            const eval_cols = try scratch.allocator.alloc(C.Column, n_eval);
            var ei: usize = 0;
            for (p.plan.partition) |expr_id| {
                eval_cols[ei] = try p.evaluator.eval(expr_id, input, scratch);
                ei += 1;
            }
            for (p.plan.order) |sk| {
                eval_cols[ei] = try p.evaluator.eval(sk.expr, input, scratch);
                ei += 1;
            }
            for (p.plan.calls) |call| {
                switch (call) {
                    .rank => {},
                    .partition_sum => |expr_id| {
                        eval_cols[ei] = try p.evaluator.eval(expr_id, input, scratch);
                        ei += 1;
                    },
                }
            }
            if (n_eval != 0 and w.evals == null) {
                const types = try scratch.allocator.alloc(C.Type, n_eval);
                for (eval_cols, types) |c, *ty| ty.* = sort.columnType(c);
                w.evals = try sort.RowTable.initTypes(p.allocator, types);
            }

            for (0..input.len) |r| {
                if (!sort.isKept(input.keep, r)) continue;
                const pos = try input.position(r);
                const prev_len = w.rows.len;
                const prev_bytes = w.rows.text_bytes.items.len;
                try w.rows.appendRow(input.columns, r, pos);
                if (w.evals) |*et| {
                    errdefer w.rows.rollback(prev_len, prev_bytes);
                    try et.appendRow(eval_cols, r, pos);
                }
            }
            return .{};
        }
    };

    pub fn seal(self: *WindowStore) !C.Outcome {
        const a = self.allocator;

        var combined = try sort.RowTable.initSchema(a, self.input_schema);
        defer combined.deinit();

        var eval_types: ?[]C.Type = null;
        defer if (eval_types) |et| a.free(et);
        for (self.workers) |*w| {
            if (w.evals) |*et| {
                const ts = try a.alloc(C.Type, et.cols.len);
                for (et.cols, ts) |c, *t| t.* = c.ty;
                eval_types = ts;
                break;
            }
        }
        var combined_evals: ?sort.RowTable = if (eval_types) |ts| try sort.RowTable.initTypes(a, ts) else null;
        defer if (combined_evals) |*ce| ce.deinit();

        for (self.workers) |*w| {
            if (w.rows.len == 0) continue;
            try combined.appendTable(&w.rows);
            if (combined_evals) |*ce| try ce.appendTable(&w.evals.?);
        }

        if (combined.len == 0) {
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        const n = combined.len;
        const perm = try a.alloc(usize, n);
        defer a.free(perm);
        for (perm, 0..) |*slot, i| slot.* = i;

        const n_part = self.plan.partition.len;
        const n_ord = self.plan.order.len;

        const Ctx = struct {
            rows: *const sort.RowTable,
            evals: ?*const sort.RowTable,
            n_part: usize,
            order: []const C.SortKey,
            perm: []usize,

            pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                const ra = c.perm[i];
                const rb = c.perm[j];
                if (c.evals) |et| {
                    for (0..c.n_part) |pi| {
                        const o = sort.compareCol(et, pi, ra, rb, false, true);
                        if (o != .eq) return o == .lt;
                    }
                    for (c.order, 0..) |sk, oi| {
                        const o = sort.compareCol(et, c.n_part + oi, ra, rb, sk.direction == .desc, sk.nulls == .first);
                        if (o != .eq) return o == .lt;
                    }
                }
                return c.rows.positions.items[ra].before(c.rows.positions.items[rb]);
            }
            pub fn swap(c: @This(), i: usize, j: usize) void {
                std.mem.swap(usize, &c.perm[i], &c.perm[j]);
            }
        };
        std.sort.pdqContext(0, n, Ctx{
            .rows = &combined,
            .evals = if (combined_evals) |*ce| ce else null,
            .n_part = n_part,
            .order = self.plan.order,
            .perm = perm,
        });

        const computed = try a.alloc(ComputedCol, self.plan.calls.len);
        var built: usize = 0;
        defer {
            for (computed[0..built]) |wc| wc.deinit(a);
            a.free(computed);
        }
        for (self.plan.calls, computed, 0..) |call, *dst, ci| {
            const out_ty = self.output_schema[self.input_schema.len + ci].ty;
            dst.* = try ComputedCol.alloc(a, if (call == .rank) .int else out_ty, n);
            built += 1;
        }

        var p_start: usize = 0;
        while (p_start < n) {
            var p_end = p_start + 1;
            if (combined_evals) |*ce| {
                while (p_end < n and samePart(ce, perm[p_start], perm[p_end], n_part)) : (p_end += 1) {}
            } else {
                p_end = n;
            }
            const part = perm[p_start..p_end];

            var sum_arg_idx: usize = 0;
            for (self.plan.calls, computed) |call, *dst| {
                switch (call) {
                    .rank => {
                        var cur_rank: i64 = 1;
                        for (part, 0..) |r, k| {
                            if (k > 0 and n_ord > 0) {
                                if (!sameOrder(&combined_evals.?, part[k - 1], r, n_part, self.plan.order)) {
                                    cur_rank = @intCast(k + 1);
                                }
                            }
                            dst.ints[r] = cur_rank;
                        }
                    },
                    .partition_sum => {
                        const col_idx = n_part + n_ord + sum_arg_idx;
                        sum_arg_idx += 1;
                        const col = &combined_evals.?.cols[col_idx];
                        switch (dst.ty) {
                            .int => {
                                var total: i128 = 0;
                                var present: usize = 0;
                                for (part) |r| if (col.valid.items[r]) {
                                    total += col.data.int.items[r];
                                    present += 1;
                                };
                                const fits = std.math.cast(i64, total);
                                if (present > 0 and fits == null) return error.IntegerOverflow;
                                for (part) |r| {
                                    dst.valid[r] = present > 0;
                                    dst.ints[r] = if (present > 0) fits.? else 0;
                                }
                            },
                            .double => {
                                var total: f64 = 0;
                                var present: usize = 0;
                                for (part) |r| if (col.valid.items[r]) {
                                    total += switch (col.data) {
                                        .double => |l| l.items[r],
                                        .int => |l| @floatFromInt(l.items[r]),
                                        else => return error.UnsupportedWindowType,
                                    };
                                    present += 1;
                                };
                                for (part) |r| {
                                    dst.valid[r] = present > 0;
                                    dst.doubles[r] = if (present > 0) total else 0;
                                }
                            },
                            else => return error.UnsupportedWindowType,
                        }
                    },
                }
            }
            p_start = p_end;
        }

        self.sealed_tiles = try materializeWithWindows(self.out_arena.allocator(), &combined, perm, computed);
        return .{ .sealed = .{ .rows = .{ .tiles = self.sealed_tiles } } };
    }

    pub fn deinit(self: *WindowStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            w.rows.deinit();
            if (w.evals) |*et| et.deinit();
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
        .window => |w| w,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    if (step.schema.len < plan.calls.len) return error.SchemaMismatch;
    const input_schema = step.schema[0 .. step.schema.len - plan.calls.len];

    var n_sum_args: usize = 0;
    for (plan.calls) |call| if (call == .partition_sum) {
        n_sum_args += 1;
    };

    const a = lease.allocator;
    const self = try a.create(WindowStore);
    errdefer a.destroy(self);

    const ws = try a.alloc(WindowStore.Worker, workers);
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
            .rows = try sort.RowTable.initSchema(a, input_schema),
            .eval_arena = std.heap.ArenaAllocator.init(a),
        };
        inited += 1;
    }

    self.* = .{
        .allocator = a,
        .input_schema = input_schema,
        .output_schema = step.schema,
        .plan = plan,
        .evaluator = evaluator,
        .n_sum_args = n_sum_args,
        .workers = ws,
        .out_arena = std.heap.ArenaAllocator.init(a),
    };
    return stage.store(WindowStore, self);
}

// ---------------------------------------------------------------------------
// Tests: Q7 shape (partition_sum + rank, NULL partition, cross-segment ties,
// all-NULL sum, empty input, rank without ORDER BY, double sum, and OOM).
// ---------------------------------------------------------------------------

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.Id, tile: C.Tile, _: C.Lease) anyerror!C.Column {
        return tile.columns[id];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

fn runWindowQ7Scenario(a: Allocator) !void {
    const out_schema = [_]C.Field{
        .{ .name = "dept", .ty = .text, .nullable = true },
        .{ .name = "item", .ty = .text },
        .{ .name = "rev", .ty = .int, .nullable = true },
        .{ .name = "dept_rev", .ty = .int, .nullable = true },
        .{ .name = "rk", .ty = .int },
    };
    const part = [_]C.Id{0};
    const order = [_]C.SortKey{
        .{ .expr = 2, .direction = .desc, .nulls = .last },
    };
    const calls = [_]C.WindowCall{
        .{ .partition_sum = 2 },
        .rank,
    };
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &out_schema,
        .op = .{ .window = .{ .partition = &part, .order = &order, .calls = &calls } },
    };

    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, col_eval);
    defer st.deinit(st.ctx);

    // Feed segment 1 BEFORE segment 0: NULL partition has a tie (100, 100) across segments 0 and 1.
    const t1_dept = [_]C.Text{ "", "eng", "eng", "eng" };
    const t1_dept_valid = [_]u64{0b1110};
    const t1_item = [_]C.Text{ "c", "e1", "e2", "e3" };
    const t1_rev = [_]i64{ 100, 200, 200, 0 };
    const t1_rev_valid = [_]u64{0b0111};
    const t1_cols = [_]C.Column{
        .{ .valid = &t1_dept_valid, .data = .{ .text = &t1_dept } },
        .{ .data = .{ .text = &t1_item } },
        .{ .valid = &t1_rev_valid, .data = .{ .int = &t1_rev } },
    };
    const w1 = st.worker(st.ctx, 1);
    _ = try w1.take(w1.ctx, .{ .tile = .{ .columns = &t1_cols, .len = 4, .segment = 1, .first = 0 } });

    const t0_dept = [_]C.Text{ "", "", "empty_sum" };
    const t0_dept_valid = [_]u64{0b100};
    const t0_item = [_]C.Text{ "a", "b", "z" };
    const t0_rev = [_]i64{ 100, 50, 0 };
    const t0_rev_valid = [_]u64{0b011};
    const t0_cols = [_]C.Column{
        .{ .valid = &t0_dept_valid, .data = .{ .text = &t0_dept } },
        .{ .data = .{ .text = &t0_item } },
        .{ .valid = &t0_rev_valid, .data = .{ .int = &t0_rev } },
    };
    const w0 = st.worker(st.ctx, 0);
    _ = try w0.take(w0.ctx, .{ .tile = .{ .columns = &t0_cols, .len = 3, .segment = 0, .first = 0 } });

    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 7), t.len);
    try std.testing.expectEqualStrings("a", t.columns[1].data.text[0]);
    try std.testing.expectEqualStrings("c", t.columns[1].data.text[1]);
    try std.testing.expectEqualStrings("b", t.columns[1].data.text[2]);
    try std.testing.expectEqual(@as(i64, 250), t.columns[3].data.int[0]);
    try std.testing.expectEqual(@as(i64, 250), t.columns[3].data.int[1]);
    try std.testing.expectEqual(@as(i64, 250), t.columns[3].data.int[2]);
    try std.testing.expect(!sort.isValid(t.columns[3].valid, 3));
    try std.testing.expectEqual(@as(i64, 400), t.columns[3].data.int[4]);
    try std.testing.expectEqual(@as(i64, 400), t.columns[3].data.int[6]);
    try std.testing.expectEqualSlices(i64, &.{ 1, 1, 3, 1, 1, 1, 3 }, t.columns[4].data.int);
}

test "window: Q7 partition_sum + rank with NULL partitions, cross-segment ties, all-NULL sum, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runWindowQ7Scenario, .{});
}

test "window: empty input, rank without ORDER BY, and double partition_sum with NULLs" {
    const out_schema = [_]C.Field{
        .{ .name = "x", .ty = .double, .nullable = true },
        .{ .name = "sx", .ty = .double, .nullable = true },
        .{ .name = "rk", .ty = .int },
    };
    const calls = [_]C.WindowCall{ .{ .partition_sum = 0 }, .rank };
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &out_schema,
        .op = .{ .window = .{ .partition = &.{}, .order = &.{}, .calls = &calls } },
    };

    // Empty input
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Double sum + rank without ORDER BY
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const xs = [_]f64{ 1.5, 0.0, 2.5 };
        const xv = [_]u64{0b101};
        _ = try w.take(w.ctx, .{ .tile = .{ .columns = &.{.{ .valid = &xv, .data = .{ .double = &xs } }}, .len = 3 } });
        const t = (try st.seal(st.ctx)).sealed.rows.tiles[0];
        try std.testing.expectEqualSlices(f64, &.{ 4.0, 4.0, 4.0 }, t.columns[1].data.double);
        try std.testing.expectEqualSlices(i64, &.{ 1, 1, 1 }, t.columns[2].data.int);
    }
}
