//! Sort step (`Op.sort`: ORDER BY direction/nulls, LIMIT, OFFSET; empty keys = hold in input order).
//!
//! Always holds and seals its rows (`Outcome.sealed` `.rows` tiles, `<= 256` rows each).
//! When `plan.limit != null`, each worker keeps a bounded top-(`offset +| limit`) buffer with an
//! O(1) cutoff check and periodic compaction so high-cardinality ORDER BY ... LIMIT queries never
//! materialize all input rows. `seal` sorts `(worker, row)` references directly across workers
//! without duplicating worker buffers, and releases key and row buffers as soon as tiles are built.
//! When `plan.keys.len == 0`, preserves logical input order via `Position.before` (used to
//! materialize reusable inputs such as a CTE read multiple times).
//!
//! Matches `contract.Start` and `stage.store`, backed by `work/rows.zig`.
//! Imports only `std`, `../contract.zig`, `../stage.zig`, and `rows.zig` — never sees Parquet or SQL.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;
const min_compact_slack: usize = 64;

comptime {
    _ = @as(C.Start, start);
}

fn comparePos(a: C.Position, b: C.Position) std.math.Order {
    if (a.segment != b.segment) return std.math.order(a.segment, b.segment);
    return std.math.order(a.row, b.row);
}

fn checkSchema(schema: C.Schema, cols: []const C.Column) error{SchemaMismatch}!void {
    if (cols.len != schema.len) return error.SchemaMismatch;
    for (schema, cols) |f, col| {
        if (f.ty != rows.columnType(col)) return error.SchemaMismatch;
    }
}

fn checkRowSetCols(rs: *const rows.RowSet, cols: []const C.Column) error{SchemaMismatch}!void {
    if (cols.len != rs.cols.len) return error.SchemaMismatch;
    for (rs.cols, cols) |dst, src| {
        if (dst.ty != rows.columnType(src)) return error.SchemaMismatch;
    }
}

pub const SortStore = struct {
    allocator: Allocator,
    schema: C.Schema,
    plan: C.SortPlan,
    /// `offset +| limit` when `plan.limit != null`, else `null` (unbounded).
    cap: ?usize,
    evaluator: C.Evaluator,
    workers: []Worker,
    out_arena: std.heap.ArenaAllocator,
    sealed_tiles: []C.Tile = &.{},

    pub const Worker = struct {
        parent: *SortStore,
        rows: ?rows.RowSet,
        /// Evaluated `plan.keys` values, lazily initialized when `plan.keys.len > 0`.
        keys: ?rows.RowSet = null,
        /// When true, `cap.?` is non-zero and index `cap.? - 1` holds an upper bound on the
        /// `cap`-th best row seen by this worker so far.
        has_cutoff: bool = false,
        eval_arena: std.heap.ArenaAllocator,

        fn compareIncomingToCutoff(
            w: *const Worker,
            eval_cols: []const C.Column,
            row_idx: usize,
            pos: C.Position,
            cutoff: usize,
        ) std.math.Order {
            const s = w.parent;
            if (w.keys) |*kt| {
                for (s.plan.keys, 0..) |sk, ki| {
                    const o = rows.order(
                        rows.value(eval_cols[ki], row_idx),
                        kt.value(ki, cutoff),
                        sk.direction == .desc,
                        sk.nulls == .first,
                    );
                    if (o != .eq) return o;
                }
            }
            return comparePos(pos, w.rows.?.positions.items[cutoff]);
        }

        fn compact(w: *Worker, cap: usize) !void {
            const s = w.parent;
            const a = s.allocator;
            const rs = &(w.rows.?);
            const n = rs.len;
            if (n == 0) return;

            const idx = try a.alloc(usize, n);
            defer a.free(idx);
            for (idx, 0..) |*slot, i| slot.* = i;

            const Ctx = struct {
                rs: *const rows.RowSet,
                kt: ?*const rows.RowSet,
                spec: []const C.SortKey,
                idx: []usize,

                pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                    const ra = c.idx[i];
                    const rb = c.idx[j];
                    if (c.kt) |kt| {
                        for (c.spec, 0..) |sk, ki| {
                            const o = rows.order(kt.value(ki, ra), kt.value(ki, rb), sk.direction == .desc, sk.nulls == .first);
                            if (o != .eq) return o == .lt;
                        }
                    }
                    return c.rs.positions.items[ra].before(c.rs.positions.items[rb]);
                }
                pub fn swap(c: @This(), i: usize, j: usize) void {
                    std.mem.swap(usize, &c.idx[i], &c.idx[j]);
                }
            };
            std.sort.pdqContext(0, n, Ctx{
                .rs = rs,
                .kt = if (w.keys) |*kt| kt else null,
                .spec = s.plan.keys,
                .idx = idx,
            });

            const keep = @min(cap, n);
            var new_rows = try rows.RowSet.initSchema(a, s.schema);
            errdefer new_rows.deinit();

            var new_keys: ?rows.RowSet = if (w.keys) |*kt| blk: {
                const ts = try a.alloc(C.Type, kt.cols.len);
                defer a.free(ts);
                for (kt.cols, ts) |col, *t| t.* = col.ty;
                break :blk try rows.RowSet.initTypes(a, ts);
            } else null;
            errdefer if (new_keys) |*nk| nk.deinit();

            for (idx[0..keep]) |r| {
                try new_rows.appendFrom(.{ .set = rs }, r);
                try new_rows.positions.append(a, rs.positions.items[r]);
                if (new_keys) |*nk| {
                    try nk.appendFrom(.{ .set = &w.keys.? }, r);
                }
            }

            rs.deinit();
            w.rows = new_rows;
            if (w.keys) |*kt| {
                kt.deinit();
                kt.* = new_keys.?;
            }
            w.has_cutoff = keep == cap;
        }

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            const s = w.parent;
            if (input.len == 0 or s.cap == 0) return .{};
            try checkSchema(s.schema, input.columns);

            const rs = &(w.rows.?);

            var eval_cols: []C.Column = &.{};
            if (s.plan.keys.len > 0) {
                _ = w.eval_arena.reset(.retain_capacity);
                const scratch: C.Lease = .{ .allocator = w.eval_arena.allocator(), .bytes = 0 };
                eval_cols = try scratch.allocator.alloc(C.Column, s.plan.keys.len);
                for (s.plan.keys, eval_cols) |k, *dst| {
                    dst.* = try s.evaluator.eval(k.expr, input, scratch);
                }
                if (w.keys == null) {
                    w.keys = try rows.RowSet.initColumns(s.allocator, eval_cols);
                } else {
                    try checkRowSetCols(&w.keys.?, eval_cols);
                }
            }

            // Unbounded sort (no LIMIT): append all kept rows directly.
            const cap = s.cap orelse {
                const prev_len = rs.len;
                const prev_bytes = rs.text_bytes.items.len;
                _ = try rs.append(input);
                if (w.keys) |*kt| {
                    errdefer rs.rollback(prev_len, prev_bytes);
                    _ = try kt.appendCols(eval_cols, input);
                }
                return .{};
            };

            // Bounded top-N: reject rows worse than our cap-th best row and compact periodically.
            const compact_at = cap +| @max(cap, min_compact_slack);
            for (0..input.len) |r| {
                if (!rows.valid(input.keep, r)) continue;
                const pos: C.Position = .{
                    .segment = input.segment,
                    .row = try std.math.add(u64, input.first, r),
                };
                if (w.has_cutoff) {
                    if (w.compareIncomingToCutoff(eval_cols, r, pos, cap - 1) != .lt) continue;
                }

                const cur_rs = &(w.rows.?);
                const prev_len = cur_rs.len;
                const prev_bytes = cur_rs.text_bytes.items.len;
                {
                    errdefer cur_rs.rollback(prev_len, prev_bytes);
                    try cur_rs.appendFrom(.{ .columns = input.columns }, r);
                    try cur_rs.positions.append(s.allocator, pos);
                }
                if (w.keys) |*kt| {
                    errdefer cur_rs.rollback(prev_len, prev_bytes);
                    const prev_k_len = kt.len;
                    const prev_k_bytes = kt.text_bytes.items.len;
                    errdefer kt.rollback(prev_k_len, prev_k_bytes);
                    try kt.appendFrom(.{ .columns = eval_cols }, r);
                }

                if (cur_rs.len >= compact_at) {
                    try w.compact(cap);
                }
            }

            if (!w.has_cutoff and w.rows.?.len >= cap) {
                try w.compact(cap);
            }
            return .{};
        }
    };

    fn releaseWorkers(self: *SortStore) void {
        for (self.workers) |*w| {
            if (w.rows) |*r| {
                r.deinit();
                w.rows = null;
            }
            if (w.keys) |*kt| {
                kt.deinit();
                w.keys = null;
            }
            _ = w.eval_arena.reset(.free_all);
        }
    }

    pub fn seal(self: *SortStore) !C.Outcome {
        const a = self.allocator;
        if (self.plan.limit == 0) {
            self.releaseWorkers();
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        var total: usize = 0;
        for (self.workers) |*w| {
            if (w.rows) |*r| total += r.len;
        }
        if (total == 0) {
            self.releaseWorkers();
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        const Entry = struct { worker: usize, row: usize };
        const entries = try a.alloc(Entry, total);
        defer a.free(entries);
        var off: usize = 0;
        for (self.workers, 0..) |*w, wi| {
            const n = if (w.rows) |*r| r.len else 0;
            for (0..n) |r| {
                entries[off] = .{ .worker = wi, .row = r };
                off += 1;
            }
        }

        const Ctx = struct {
            workers: []const Worker,
            spec: []const C.SortKey,
            entries: []Entry,

            pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                const ea = c.entries[i];
                const eb = c.entries[j];
                const wa = &c.workers[ea.worker];
                const wb = &c.workers[eb.worker];
                if (c.spec.len > 0) {
                    const ka = &wa.keys.?;
                    const kb = &wb.keys.?;
                    for (c.spec, 0..) |sk, ki| {
                        const o = rows.order(
                            ka.value(ki, ea.row),
                            kb.value(ki, eb.row),
                            sk.direction == .desc,
                            sk.nulls == .first,
                        );
                        if (o != .eq) return o == .lt;
                    }
                }
                return wa.rows.?.positions.items[ea.row].before(wb.rows.?.positions.items[eb.row]);
            }
            pub fn swap(c: @This(), i: usize, j: usize) void {
                std.mem.swap(Entry, &c.entries[i], &c.entries[j]);
            }
        };
        std.sort.pdqContext(0, entries.len, Ctx{
            .workers = self.workers,
            .spec = self.plan.keys,
            .entries = entries,
        });

        // Keys are no longer needed once entries are ordered; release them before allocating output tiles.
        for (self.workers) |*w| {
            if (w.keys) |*kt| {
                kt.deinit();
                w.keys = null;
            }
            _ = w.eval_arena.reset(.free_all);
        }

        const start_i = @min(self.plan.offset, entries.len);
        const end_i = if (self.plan.limit) |lim| @min(entries.len, start_i +| lim) else entries.len;
        const kept = entries[start_i..end_i];
        if (kept.len == 0) {
            self.releaseWorkers();
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        const arena = self.out_arena.allocator();
        const n_tiles = (kept.len + tile_rows - 1) / tile_rows;
        const tiles = try arena.alloc(C.Tile, n_tiles);
        var pos: usize = 0;
        for (tiles, 0..) |*t, ti| {
            const take = @min(tile_rows, kept.len - pos);
            const slice = kept[pos .. pos + take];
            const cols = try arena.alloc(C.Column, self.schema.len);
            for (self.schema, cols, 0..) |f, *dst, ci| {
                const Picker = struct {
                    workers: []const Worker,
                    col_idx: usize,
                    slice: []const Entry,

                    pub fn at(p: @This(), i: usize) ?rows.Value {
                        const e = p.slice[i];
                        return p.workers[e.worker].rows.?.value(p.col_idx, e.row);
                    }
                };
                dst.* = try rows.columnFrom(arena, f.ty, take, Picker{
                    .workers = self.workers,
                    .col_idx = ci,
                    .slice = slice,
                }, true);
            }
            t.* = .{ .columns = cols, .len = take, .segment = 0, .first = ti * tile_rows };
            pos += take;
        }

        self.sealed_tiles = tiles;
        self.releaseWorkers();
        return .{ .sealed = .{ .rows = .{ .tiles = self.sealed_tiles } } };
    }

    pub fn deinit(self: *SortStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            if (w.rows) |*r| r.deinit();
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
            if (w.rows) |*r| r.deinit();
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
        .cap = if (plan.limit) |lim| plan.offset +| lim else null,
        .evaluator = evaluator,
        .workers = ws,
        .out_arena = std.heap.ArenaAllocator.init(a),
    };
    return stage.store(SortStore, self);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort (multi-tile, out-of-order segments, NULLs, ties, dicts,
// computed key, limit/offset), bounded top-N memory & compaction under tight
// budget, key-less CTE materialization in Position order, empty input, and OOM.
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

fn runBoundedCompactionScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .ty = .int },
        .{ .name = "s", .ty = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = 0, .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 2 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);

    // Feed 200 ascending rows (adversarial for DESC) across 4 tiles so compaction runs multiple times.
    var ks: [50]i64 = undefined;
    var ss: [50]C.Text = undefined;
    var bufs: [50][16]u8 = undefined;
    for (0..4) |ti| {
        for (0..50) |j| {
            const u: usize = ti * 50 + j;
            const v: i64 = @intCast(u);
            ks[j] = v;
            ss[j] = std.fmt.bufPrint(&bufs[j], "row_{d:0>4}", .{u}) catch unreachable;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .text = &ss } },
        };
        _ = try w.take(w.ctx, .{ .tile = .{ .columns = &cols, .len = 50, .segment = @intCast(ti), .first = 0 } });
    }
    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 197, 196, 195, 194, 193 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("row_0197", t.columns[1].data.text[0]);
    try std.testing.expectEqualStrings("row_0193", t.columns[1].data.text[4]);
}

test "sort: bounded top-N compaction OOM safety" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runBoundedCompactionScenario, .{});
}

test "sort: bounded top-N keeps memory tiny over 100k rows with ties across segments" {
    const Tracked = struct {
        inner: Allocator,
        live: usize = 0,
        peak: usize = 0,

        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{
                .alloc = allocFn,
                .resize = resizeFn,
                .remap = remapFn,
                .free = freeFn,
            } };
        }
        fn allocFn(ctx: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const p = self.inner.rawAlloc(n, alignment, ra) orelse return null;
            self.live += n;
            if (self.live > self.peak) self.peak = self.live;
            return p;
        }
        fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!self.inner.rawResize(buf, alignment, new_len, ra)) return false;
            self.live = self.live - buf.len + new_len;
            if (self.live > self.peak) self.peak = self.live;
            return true;
        }
        fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const p = self.inner.rawRemap(buf, alignment, new_len, ra) orelse return null;
            self.live = self.live - buf.len + new_len;
            if (self.live > self.peak) self.peak = self.live;
            return p;
        }
        fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.live -= buf.len;
            self.inner.rawFree(buf, alignment, ra);
        }
    };

    var tracked: Tracked = .{ .inner = std.testing.allocator };
    const schema = [_]C.Field{
        .{ .name = "k", .ty = .int },
        .{ .name = "id", .ty = .int },
        .{ .name = "payload", .ty = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = 0, .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 0 } },
    };
    const st = try start(step, &.{}, .{ .allocator = tracked.allocator(), .bytes = 1 << 20 }, 2, col_eval);
    defer st.deinit(st.ctx);

    // 100,000 rows (400 tiles x 250) with 64-byte text payloads (~8 MB raw if kept whole).
    // Equal top keys (k = 99999) appear in segments 10, 50, 200 (fed out of order).
    var ks: [250]i64 = undefined;
    var ids: [250]i64 = undefined;
    var ps: [250]C.Text = undefined;
    const blob: [64]u8 = @splat('x');
    for (0..400) |ti| {
        const seg = 399 - ti; // reverse segment arrival order
        for (0..250) |j| {
            const id: i64 = @intCast(seg * 250 + j);
            ks[j] = if ((seg == 10 and j == 3) or (seg == 50 and j == 7) or (seg == 200 and j == 1))
                99999
            else
                @mod(id * 2654435761, 90000);
            ids[j] = id;
            ps[j] = &blob;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .text = &ps } },
        };
        const w = st.worker(st.ctx, ti % 2);
        _ = try w.take(w.ctx, .{ .tile = .{ .columns = &cols, .len = 250, .segment = @intCast(seg), .first = 0 } });
    }

    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    // Top 3 must be the 3 tied k=99999 rows in ascending Position order (seg 10, 50, 200).
    try std.testing.expectEqualSlices(i64, &.{ 99999, 99999, 99999 }, t.columns[0].data.int[0..3]);
    try std.testing.expectEqualSlices(i64, &.{ 10 * 250 + 3, 50 * 250 + 7, 200 * 250 + 1 }, t.columns[1].data.int[0..3]);
    // Peak memory across 100k rows (~8 MB raw) must stay well under 256 KB.
    try std.testing.expect(tracked.peak < 256 * 1024);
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

test "sort: computed key via Evaluator, limit 0, offset past end, and empty input" {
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

    // Offset past end seals empty rows
    {
        const s_off: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 10 } } };
        const st = try start(s_off, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2, 3 };
        _ = try st.worker(st.ctx, 0).take(st.worker(st.ctx, 0).ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 3 } });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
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
