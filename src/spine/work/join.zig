//! Skeleton join `Build` and `Probe` steps built on `rows.zig` and `stage.zig`.
//!
//! Covers INNER, LEFT, SEMI, ANTI, and SQL NOT IN (with optional residual ON
//! evaluated on candidate pairs before LEFT padding), strict build-input match
//! ordering, bounded output tiles with `.more` resume, and consecutive
//! segment-local output ordinals.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const R = @import("rows.zig");
const JT = @import("join_table.zig");
const Allocator = std.mem.Allocator;

const default_out_cap: usize = 256;

comptime {
    _ = @as(C.Start, startBuild);
    _ = @as(C.Start, startProbe);
}

fn hasKept(t: C.Tile) bool {
    if (t.keep.len == 0) return t.len > 0;
    for (0..t.len) |r| if (R.valid(t.keep, r)) return true;
    return false;
}

fn residualTrue(col: C.Column, row: usize) error{ExpectedBooleanColumn}!bool {
    if (R.columnType(col) != .boolean) return error.ExpectedBooleanColumn;
    const v = R.value(col, row) orelse return false;
    return v.boolean;
}

// ---------------------------------------------------------------------------
// Build step
// ---------------------------------------------------------------------------

const BuildStore = struct {
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    schema: C.Schema,
    key_ids: []const C.Id,
    require_unique: bool,
    workers: []Worker,
    sealed_index: ?*JT.JoinIndex = null,

    pub const Worker = struct {
        store: *BuildStore,
        payload: R.RowSet,
        keys: ?R.RowSet = null,
        eval_arena: std.heap.ArenaAllocator,

        fn init(store: *BuildStore) !Worker {
            return .{
                .store = store,
                .payload = try R.RowSet.initSchema(store.alloc, store.schema),
                .eval_arena = .init(store.alloc),
            };
        }

        fn deinit(w: *Worker) void {
            w.payload.deinit();
            if (w.keys) |*k| k.deinit();
            w.eval_arena.deinit();
        }

        pub fn tile(w: *Worker, t: C.Tile) !C.Reply {
            const store = w.store;
            if (t.columns.len != store.schema.len) return error.SchemaMismatch;
            for (t.columns, store.schema) |col, field| {
                if (R.columnType(col) != field.ty) return error.SchemaMismatch;
            }
            if (!hasKept(t)) return .{};

            _ = w.eval_arena.reset(.retain_capacity);
            const scratch: C.Lease = .{
                .allocator = w.eval_arena.allocator(),
                .bytes = store.lease_bytes,
            };
            const key_cols = try scratch.allocator.alloc(C.Column, store.key_ids.len);
            for (store.key_ids, key_cols) |kid, *dst| {
                dst.* = try store.evaluator.eval(kid, t, scratch);
            }
            if (w.keys == null) {
                w.keys = try R.RowSet.initColumns(store.alloc, key_cols);
            }

            const prev_len = w.payload.len;
            const prev_bytes = w.payload.text_bytes.items.len;
            _ = try w.payload.append(t);
            errdefer w.payload.rollback(prev_len, prev_bytes);
            _ = w.keys.?.appendCols(key_cols, t) catch |err| {
                return if (err == error.SchemaMismatch) error.KeyTypeMismatch else err;
            };
            return .{};
        }
    };

    pub fn seal(s: *BuildStore) !C.Outcome {
        if (s.sealed_index) |existing| return .{ .sealed = .{ .lookup = existing.table() } };

        const alloc = s.alloc;
        var merged_payload: R.RowSet = .{ .allocator = alloc, .cols = &.{} };
        defer merged_payload.deinit();
        var merged_keys: ?R.RowSet = null;
        defer if (merged_keys) |*k| k.deinit();

        var have_merged = false;
        for (s.workers) |*w| {
            if (w.payload.len == 0) continue;
            if (!have_merged) {
                merged_payload = w.payload;
                w.payload = .{ .allocator = alloc, .cols = &.{} };
                merged_keys = w.keys;
                w.keys = null;
                have_merged = true;
                continue;
            }
            merged_keys.?.appendSet(&w.keys.?) catch |err| {
                return if (err == error.SchemaMismatch) error.KeyTypeMismatch else err;
            };
            try merged_payload.appendSet(&w.payload);
            w.payload.deinit();
            w.payload = .{ .allocator = alloc, .cols = &.{} };
            w.keys.?.deinit();
            w.keys = null;
        }
        if (!have_merged) {
            merged_payload = try R.RowSet.initSchema(alloc, s.schema);
        }
        for (s.workers) |*w| _ = w.eval_arena.reset(.free_all);

        const perm = try alloc.alloc(usize, merged_payload.len);
        defer alloc.free(perm);
        for (perm, 0..) |*slot, i| slot.* = i;
        if (perm.len > 1) {
            const Ctx = struct {
                positions: []const C.Position,
                fn lessThan(ctx: @This(), a: usize, b: usize) bool {
                    const pa = ctx.positions[a];
                    const pb = ctx.positions[b];
                    if (pa.segment != pb.segment) return pa.segment < pb.segment;
                    if (pa.row != pb.row) return pa.row < pb.row;
                    return a < b;
                }
            };
            std.mem.sort(usize, perm, Ctx{ .positions = merged_payload.positions.items }, Ctx.lessThan);
        }

        const built = try JT.JoinIndex.build(
            alloc,
            s.schema,
            s.key_ids.len,
            s.require_unique,
            &merged_payload,
            if (merged_keys) |*k| k else null,
            perm,
        );
        return switch (built) {
            .ok => |index| blk: {
                s.sealed_index = index;
                break :blk .{ .sealed = .{ .lookup = index.table() } };
            },
            .duplicate_build_key => .{ .not_proven = .duplicate_build_key },
        };
    }

    pub fn deinit(s: *BuildStore) void {
        if (s.sealed_index) |idx| idx.deinit();
        for (s.workers) |*w| w.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.alloc.destroy(s);
    }
};

pub fn startBuild(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.Store {
    const plan = switch (step.op) {
        .build => |b| b,
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (plan.keys.len == 0) return error.EmptyJoinKeys;

    const alloc = lease.allocator;
    const store = try alloc.create(BuildStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .schema = step.schema,
        .key_ids = plan.keys,
        .require_unique = plan.unique,
        .workers = &.{},
    };
    store.workers = try alloc.alloc(BuildStore.Worker, workers);
    var built: usize = 0;
    errdefer {
        for (store.workers[0..built]) |*w| w.deinit();
        alloc.free(store.workers);
    }
    for (store.workers) |*w| {
        w.* = try BuildStore.Worker.init(store);
        built += 1;
    }
    return stage.store(BuildStore, store);
}

// ---------------------------------------------------------------------------
// Probe step
// ---------------------------------------------------------------------------

/// Drop-safe reader feedback from a sealed `JoinTable`. Never sets `stop`,
/// which is reserved for the driver (`contract.zig`). LEFT and ANTI never drop
/// probe rows.
pub fn feedbackFor(plan: C.ProbePlan, table: C.JoinTable) C.Feedback {
    const index = JT.JoinIndex.fromTable(table);
    return switch (plan.kind) {
        .inner, .semi => blk: {
            if (index.non_null_key_rows == 0) {
                if (index.isSingleIntKey()) break :blk .{ .membership = .{ .sorted = &.{} }, .keep_null = false };
                if (index.isSingleTextKey()) break :blk .{ .text_keys = &.{}, .keep_null = false };
                break :blk .{ .keep_null = false };
            }
            if (index.isSingleIntKey()) break :blk .{
                .lower = index.min_int,
                .upper = index.max_int,
                .membership = table.membership,
                .keep_null = false,
            };
            if (index.isSingleTextKey()) break :blk .{
                .text_keys = index.unique_text_keys,
                .keep_null = false,
            };
            break :blk .{ .keep_null = false };
        },
        .not_in => blk: {
            if (plan.residual == null and plan.keys.len == 1 and table.build_has_null) {
                if (index.isSingleIntKey()) break :blk .{ .membership = .{ .sorted = &.{} }, .keep_null = false };
                if (index.isSingleTextKey()) break :blk .{ .text_keys = &.{}, .keep_null = false };
                break :blk .{ .keep_null = false };
            }
            if (plan.residual == null and plan.keys.len == 1 and !table.build_empty) {
                break :blk .{ .keep_null = false };
            }
            break :blk .{};
        },
        .left, .anti => .{},
    };
}

/// Read-only probe store. Future RIGHT/FULL joins would track per-probe matched
/// build rows here rather than mutating the sealed `JoinIndex`.
const ProbeStore = struct {
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    plan: C.ProbePlan,
    table: C.JoinTable,
    index: *const JT.JoinIndex,
    out_schema: C.Schema,
    probe_col_count: usize,
    out_cap: usize,
    workers: []Worker,

    pub const Worker = struct {
        store: *ProbeStore,
        out_probe: []?usize,
        out_build: []?usize,
        out_cols: []C.Column,
        cand_probe: []usize,
        cand_build: []usize,
        cand_cols: []C.Column,
        cand_b_rows: []u32,
        key_arena: std.heap.ArenaAllocator,
        eval_arena: std.heap.ArenaAllocator,
        /// Owns the most recently emitted tile buffers; reset at the start of
        /// `emit()`, never in `finishTile()`, so the reply stays valid downstream.
        out_arena: std.heap.ArenaAllocator,
        probe_key_cols: []C.Column = &.{},
        borrowed: ?C.Tile = null,
        current_segment: ?u64 = null,
        out_ordinal: u64 = 0,
        probe_row: usize = 0,
        match_idx: usize = 0,
        matched_any: bool = false,

        fn init(store: *ProbeStore) !Worker {
            const alloc = store.alloc;
            const cap = store.out_cap;
            const needs_build_cols = store.out_schema.len > store.probe_col_count;
            const has_res = store.plan.residual != null;
            const cand_len = store.probe_col_count + store.index.schema.len;

            const out_probe = try alloc.alloc(?usize, cap);
            errdefer alloc.free(out_probe);
            const out_build: []?usize = if (needs_build_cols) try alloc.alloc(?usize, cap) else &.{};
            errdefer if (out_build.len > 0) alloc.free(out_build);
            const out_cols = try alloc.alloc(C.Column, store.out_schema.len);
            errdefer alloc.free(out_cols);
            const cand_probe: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_probe.len > 0) alloc.free(cand_probe);
            const cand_build: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_build.len > 0) alloc.free(cand_build);
            const cand_cols: []C.Column = if (has_res) try alloc.alloc(C.Column, cand_len) else &.{};
            errdefer if (cand_cols.len > 0) alloc.free(cand_cols);
            const cand_b_rows: []u32 = if (store.plan.kind == .not_in and has_res) try alloc.alloc(u32, cap) else &.{};
            errdefer if (cand_b_rows.len > 0) alloc.free(cand_b_rows);

            return .{
                .store = store,
                .out_probe = out_probe,
                .out_build = out_build,
                .out_cols = out_cols,
                .cand_probe = cand_probe,
                .cand_build = cand_build,
                .cand_cols = cand_cols,
                .cand_b_rows = cand_b_rows,
                .key_arena = .init(alloc),
                .eval_arena = .init(alloc),
                .out_arena = .init(alloc),
            };
        }

        fn deinit(w: *Worker) void {
            const alloc = w.store.alloc;
            if (w.out_probe.len > 0) alloc.free(w.out_probe);
            if (w.out_build.len > 0) alloc.free(w.out_build);
            if (w.out_cols.len > 0) alloc.free(w.out_cols);
            if (w.cand_probe.len > 0) alloc.free(w.cand_probe);
            if (w.cand_build.len > 0) alloc.free(w.cand_build);
            if (w.cand_cols.len > 0) alloc.free(w.cand_cols);
            if (w.cand_b_rows.len > 0) alloc.free(w.cand_b_rows);
            w.key_arena.deinit();
            w.eval_arena.deinit();
            w.out_arena.deinit();
        }

        pub fn tile(w: *Worker, t: C.Tile) !C.Reply {
            if (w.borrowed != null) return error.TileStillInProgress;
            const store = w.store;
            if (t.columns.len != store.probe_col_count) return error.SchemaMismatch;
            for (t.columns, store.out_schema[0..store.probe_col_count]) |col, field| {
                if (R.columnType(col) != field.ty) return error.SchemaMismatch;
            }
            if (w.current_segment == null or w.current_segment.? != t.segment) {
                w.current_segment = t.segment;
                w.out_ordinal = 0;
            }

            _ = w.key_arena.reset(.retain_capacity);
            const key_scratch: C.Lease = .{
                .allocator = w.key_arena.allocator(),
                .bytes = store.lease_bytes,
            };
            const pkeys = try key_scratch.allocator.alloc(C.Column, store.plan.keys.len);
            for (store.plan.keys, pkeys) |kid, *dst| {
                dst.* = try store.evaluator.eval(kid, t, key_scratch);
            }
            if (store.index.key_tile.columns.len > 0) {
                for (pkeys, store.index.key_types) |pk, want| {
                    if (R.columnType(pk) != want) return error.KeyTypeMismatch;
                }
            }

            w.probe_key_cols = pkeys;
            w.borrowed = t;
            w.probe_row = 0;
            w.match_idx = 0;
            w.matched_any = false;
            return w.step();
        }

        pub fn more(w: *Worker) !C.Reply {
            if (w.borrowed == null) return .{};
            return w.step();
        }

        pub fn end(w: *Worker, _: u64) !C.Reply {
            w.current_segment = null;
            w.out_ordinal = 0;
            return .{};
        }

        fn evalResidualBatch(w: *Worker, t: C.Tile, p_row: usize, b_rows: []const u32) !C.Column {
            const store = w.store;
            const n = b_rows.len;
            const p_len = store.probe_col_count;
            for (b_rows, 0..) |br, i| {
                w.cand_probe[i] = p_row;
                w.cand_build[i] = br;
            }
            _ = w.eval_arena.reset(.retain_capacity);
            const a = w.eval_arena.allocator();
            const pt = try R.gather(a, .{ .columns = t.columns }, .{ .rows = w.cand_probe[0..n] }, .{ .copy_text = false });
            const bt = try R.gather(a, .{ .columns = store.index.payload_tile.columns }, .{ .rows = w.cand_build[0..n] }, .{ .copy_text = false });
            @memcpy(w.cand_cols[0..p_len], pt.columns);
            @memcpy(w.cand_cols[p_len..], bt.columns);
            const cand_tile: C.Tile = .{ .columns = w.cand_cols, .len = n, .segment = t.segment };
            return store.evaluator.eval(store.plan.residual.?, cand_tile, .{
                .allocator = a,
                .bytes = store.lease_bytes,
            });
        }

        /// True if any candidate build row passes the optional residual predicate.
        fn hasPassingMatch(w: *Worker, t: C.Tile, p_row: usize, candidates: []const u32) !bool {
            if (candidates.len == 0) return false;
            if (w.store.plan.residual == null) return true;
            var m: usize = 0;
            while (m < candidates.len) {
                const take_n = @min(w.store.out_cap, candidates.len - m);
                const mask = try w.evalResidualBatch(t, p_row, candidates[m..][0..take_n]);
                for (0..take_n) |bi| {
                    if (try residualTrue(mask, bi)) return true;
                }
                m += take_n;
            }
            return false;
        }

        /// SQL NOT IN semantics: empty build keeps all rows; non-NULL build and
        /// probe use hash lookup; otherwise any row matching non-NULL columns
        /// (with NULL treated as wildcard) and passing the residual eliminates it.
        fn notInEliminated(w: *Worker, t: C.Tile, p_row: usize) !bool {
            const store = w.store;
            const index = store.index;
            if (store.table.build_empty) return false;
            if (!store.table.build_has_null and R.hash(.{ .columns = w.probe_key_cols }, p_row, .distinct) != null) {
                return w.hasPassingMatch(t, p_row, index.findMatches(w.probe_key_cols, p_row));
            }
            if (store.plan.residual == null and store.plan.keys.len == 1 and store.table.build_has_null) {
                return true;
            }
            if (store.plan.residual == null) {
                for (0..index.row_count) |br| {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, br)) return true;
                }
                return false;
            }
            var b_idx: usize = 0;
            while (b_idx < index.row_count) {
                var bn: usize = 0;
                while (b_idx < index.row_count and bn < store.out_cap) : (b_idx += 1) {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, b_idx)) {
                        w.cand_b_rows[bn] = @intCast(b_idx);
                        bn += 1;
                    }
                }
                if (try w.hasPassingMatch(t, p_row, w.cand_b_rows[0..bn])) return true;
            }
            return false;
        }

        fn emit(w: *Worker, t: C.Tile, out_len: usize, has_more: bool) !C.Reply {
            const store = w.store;
            if (out_len == 0) {
                std.debug.assert(!has_more);
                return .{ .flow = .{ .next = feedbackFor(store.plan, store.table) } };
            }
            _ = w.out_arena.reset(.retain_capacity);
            const a = w.out_arena.allocator();
            const p_len = store.probe_col_count;
            const pt = try R.gather(a, .{ .columns = t.columns }, .{ .opt = w.out_probe[0..out_len] }, .{ .copy_text = false });
            @memcpy(w.out_cols[0..p_len], pt.columns);
            if (store.out_schema.len > p_len) {
                const bt = try R.gather(a, .{ .columns = store.index.payload_tile.columns }, .{ .opt = w.out_build[0..out_len] }, .{ .copy_text = false });
                @memcpy(w.out_cols[p_len..], bt.columns);
            }
            const first = w.out_ordinal;
            w.out_ordinal = try std.math.add(u64, w.out_ordinal, out_len);
            return .{
                .output = .{ .tile = .{
                    .columns = w.out_cols,
                    .len = out_len,
                    .segment = t.segment,
                    .first = first,
                } },
                .flow = if (has_more) .more else .{ .next = feedbackFor(store.plan, store.table) },
            };
        }

        fn finishTile(w: *Worker, t: C.Tile, out_len: usize) !C.Reply {
            w.borrowed = null;
            w.probe_key_cols = &.{};
            _ = w.key_arena.reset(.retain_capacity);
            _ = w.eval_arena.reset(.retain_capacity);
            return w.emit(t, out_len, false);
        }

        fn advanceRow(w: *Worker) void {
            w.probe_row += 1;
            w.match_idx = 0;
            w.matched_any = false;
        }

        fn step(w: *Worker) !C.Reply {
            const store = w.store;
            const t = w.borrowed.?;
            const index = store.index;
            const cap = store.out_cap;
            var out_len: usize = 0;

            while (w.probe_row < t.len) {
                if (!R.valid(t.keep, w.probe_row)) {
                    w.advanceRow();
                    continue;
                }
                if (out_len == cap) return w.emit(t, out_len, true);

                const p_row = w.probe_row;
                switch (store.plan.kind) {
                    .inner, .left => {
                        const matches = index.findMatches(w.probe_key_cols, p_row);
                        while (w.match_idx < matches.len) {
                            const room = cap - out_len;
                            if (room == 0) return w.emit(t, out_len, true);
                            const take_n = @min(room, matches.len - w.match_idx);
                            const batch = matches[w.match_idx..][0..take_n];
                            if (store.plan.residual == null) {
                                for (batch) |br| {
                                    w.matched_any = true;
                                    w.out_probe[out_len] = p_row;
                                    w.out_build[out_len] = br;
                                    out_len += 1;
                                }
                            } else {
                                const mask = try w.evalResidualBatch(t, p_row, batch);
                                for (batch, 0..) |br, bi| {
                                    if (try residualTrue(mask, bi)) {
                                        w.matched_any = true;
                                        w.out_probe[out_len] = p_row;
                                        w.out_build[out_len] = br;
                                        out_len += 1;
                                    }
                                }
                            }
                            w.match_idx += take_n;
                        }
                        if (store.plan.kind == .left and !w.matched_any) {
                            if (out_len == cap) return w.emit(t, out_len, true);
                            w.out_probe[out_len] = p_row;
                            w.out_build[out_len] = null;
                            out_len += 1;
                        }
                        w.advanceRow();
                    },
                    .semi, .anti, .not_in => {
                        const emit_probe = switch (store.plan.kind) {
                            .semi => try w.hasPassingMatch(t, p_row, index.findMatches(w.probe_key_cols, p_row)),
                            .anti => !try w.hasPassingMatch(t, p_row, index.findMatches(w.probe_key_cols, p_row)),
                            .not_in => !try w.notInEliminated(t, p_row),
                            else => unreachable,
                        };
                        if (emit_probe) {
                            w.out_probe[out_len] = p_row;
                            out_len += 1;
                        }
                        w.advanceRow();
                    },
                }
            }
            return w.finishTile(t, out_len);
        }
    };

    pub fn seal(_: *ProbeStore) !C.Outcome {
        return .streamed;
    }

    pub fn deinit(s: *ProbeStore) void {
        for (s.workers) |*w| w.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.alloc.destroy(s);
    }
};

fn findBuildProduct(step: C.Step, products: []const C.Product, build_id: C.Id) error{ BuildProductMissing, ExpectedLookupProduct }!C.JoinTable {
    for (step.inputs, 0..) |producer, i| {
        if (producer != build_id) continue;
        if (i >= products.len) return error.BuildProductMissing;
        return switch (products[i]) {
            .lookup => |jt| jt,
            else => error.ExpectedLookupProduct,
        };
    }
    return error.BuildProductMissing;
}

pub fn startProbe(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.Store {
    return startProbeWith(step, products, lease, workers, evaluator, default_out_cap);
}

pub fn startProbeWith(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
    out_cap: usize,
) anyerror!C.Store {
    const plan = switch (step.op) {
        .probe => |p| p,
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (out_cap == 0) return error.ZeroOutputCap;

    const table = try findBuildProduct(step, products, plan.build);
    const index = JT.JoinIndex.fromTable(table);
    if (plan.keys.len != index.key_count) return error.KeyCountMismatch;

    const probe_col_count = switch (plan.kind) {
        .inner, .left => blk: {
            if (step.schema.len < index.schema.len) return error.SchemaMismatch;
            const p_len = step.schema.len - index.schema.len;
            for (step.schema[p_len..], index.schema) |got, want| {
                if (got.ty != want.ty) return error.SchemaMismatch;
            }
            break :blk p_len;
        },
        .semi, .anti, .not_in => step.schema.len,
    };

    const alloc = lease.allocator;
    const store = try alloc.create(ProbeStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .plan = plan,
        .table = table,
        .index = index,
        .out_schema = step.schema,
        .probe_col_count = probe_col_count,
        .out_cap = out_cap,
        .workers = &.{},
    };
    store.workers = try alloc.alloc(ProbeStore.Worker, workers);
    var built: usize = 0;
    errdefer {
        for (store.workers[0..built]) |*w| w.deinit();
        alloc.free(store.workers);
    }
    for (store.workers) |*w| {
        w.* = try ProbeStore.Worker.init(store);
        built += 1;
    }
    return stage.store(ProbeStore, store);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const test_io = std.Io.Threaded.global_single_threaded.io();

/// Thread-safe bounded allocator used only by multi-threaded tests here.
/// Real steps receive an already thread-safe lease allocator from the driver.
const BudgetLease = struct {
    backing: Allocator,
    mutex: std.Io.Mutex = .init,
    limit: usize,
    used: usize = 0,
    peak: usize = 0,

    fn lease(self: *BudgetLease) C.Lease {
        return .{ .allocator = .{ .ptr = self, .vtable = &vtable }, .bytes = self.limit };
    }

    const vtable: Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (self.used > self.limit or len > self.limit - self.used) return null;
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        self.used += len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return false;
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return null;
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        self.backing.rawFree(buf, alignment, ret);
        self.used -= buf.len;
    }
};

const TestEval = struct {
    /// Program ids:
    /// 0..99   -> direct column passthrough (`tile.columns[id]`)
    /// 100+c   -> `int(tile.columns[c]) + 1` (computed join key)
    /// 200     -> residual: `col[1] < col[3]`
    /// 201     -> residual: `col[1] == col[3]`
    /// 202     -> residual: `col[1] > 1000`
    /// 203     -> residual: `col[1] >= col[3]`
    fn evalFn(_: *const anyopaque, id: C.Id, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id < 100) return tile.columns[id];
        if (id < 200) {
            const ci = id - 100;
            const src = tile.columns[ci];
            const out = try scratch.allocator.alloc(i64, tile.len);
            const valid_bits = try scratch.allocator.alloc(u64, (tile.len + 63) / 64);
            @memset(valid_bits, 0);
            var has_null = false;
            for (0..tile.len) |r| {
                if (!R.valid(tile.keep, r)) continue;
                if (R.value(src, r)) |v| {
                    valid_bits[r >> 6] |= @as(u64, 1) << @truncate(r);
                    out[r] = v.int + 1;
                } else {
                    has_null = true;
                    out[r] = 0;
                }
            }
            return .{ .valid = if (has_null) valid_bits else &.{}, .data = .{ .int = out } };
        }
        const out = try scratch.allocator.alloc(bool, tile.len);
        for (0..tile.len) |r| {
            const a = R.value(tile.columns[1], r);
            const b = R.value(tile.columns[3], r);
            out[r] = switch (id) {
                200 => if (a != null and b != null) a.?.int < b.?.int else false,
                201 => if (a != null and b != null) a.?.int == b.?.int else false,
                202 => if (a != null) a.?.int > 1000 else false,
                203 => if (a != null and b != null) a.?.int >= b.?.int else false,
                else => return error.UnknownProgram,
            };
        }
        return .{ .data = .{ .boolean = out } };
    }

    fn evaluator() C.Evaluator {
        const S = struct {
            var tag: u8 = 0;
        };
        return .{ .ctx = &S.tag, .evaluate = evalFn };
    }
};

fn driveWorkerTile(w: C.Worker, tile: C.Tile, out: *R.RowSet) !C.Feedback {
    var reply = try w.take(w.ctx, .{ .tile = tile });
    if (reply.output) |o| _ = try out.append(o.tile);
    while (reply.flow == .more) {
        reply = try w.resumeWork(w.ctx);
        if (reply.output) |o| _ = try out.append(o.tile);
    }
    return switch (reply.flow) {
        .next => |fb| fb,
        .more => unreachable,
        .not_proven => error.UnexpectedNotProven,
    };
}

fn sortedPerm(alloc: Allocator, set: *const R.RowSet) ![]usize {
    const perm = try alloc.alloc(usize, set.len);
    for (perm, 0..) |*slot, i| slot.* = i;
    const Ctx = struct {
        positions: []const C.Position,
        fn lt(ctx: @This(), a: usize, b: usize) bool {
            return ctx.positions[a].before(ctx.positions[b]);
        }
    };
    std.mem.sort(usize, perm, Ctx{ .positions = set.positions.items }, Ctx.lt);
    return perm;
}

fn expectRowSetsEqual(alloc: Allocator, a: *const R.RowSet, b: *const R.RowSet) !void {
    try std.testing.expectEqual(a.len, b.len);
    try std.testing.expectEqual(a.cols.len, b.cols.len);
    const pa = try sortedPerm(alloc, a);
    defer alloc.free(pa);
    const pb = try sortedPerm(alloc, b);
    defer alloc.free(pb);
    const sa: R.Source = .{ .set = a };
    const sb: R.Source = .{ .set = b };
    for (pa, pb) |ia, ib| {
        try std.testing.expectEqual(a.positions.items[ia].segment, b.positions.items[ib].segment);
        try std.testing.expectEqual(a.positions.items[ia].row, b.positions.items[ib].row);
        try std.testing.expect(R.equal(sa, ia, sb, ib, .equal));
    }
}

test "query 4: membership variants, initial feedback, 1/3/8-thread out-of-order parity, and tight budget rollback" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const dim_schema: C.Schema = &.{
        .{ .name = "dk", .ty = .int, .nullable = true },
        .{ .name = "dv", .ty = .int, .nullable = false },
    };
    const build_step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = dim_schema,
        .op = .{ .build = .{ .keys = &.{0}, .unique = true } },
    };

    const MemCase = struct { keys: []const i64, valid: []const u64, tag: std.meta.Tag(C.Membership) };
    const cases = [_]MemCase{
        .{ .keys = &.{ 10, 12, 11 }, .valid = &.{}, .tag = .range },
        .{ .keys = &.{ 100, 102, 105, 110 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ -1_000_000, 0, 1_000_000 }, .valid = &.{}, .tag = .sorted },
        .{ .keys = &.{ 99, 100 }, .valid = &.{0}, .tag = .sorted },
    };
    for (cases, 0..) |mc, ci| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const vals = [_]i64{ 1, 2, 3, 4 };
        const store = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            store.deinit(store.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const w = store.worker(store.ctx, 0);
        _ = try w.take(w.ctx, .{ .tile = .{
            .len = mc.keys.len,
            .columns = &.{
                .{ .valid = mc.valid, .data = .{ .int = mc.keys } },
                .{ .data = .{ .int = vals[0..mc.keys.len] } },
            },
        } });
        const jt = (try store.seal(store.ctx)).sealed.lookup;
        try t.expect(jt.membership != null);
        try t.expectEqual(mc.tag, std.meta.activeTag(jt.membership.?));

        const fb_inner = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .inner }, jt);
        const fb_left = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .left }, jt);
        const fb_anti = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .anti }, jt);
        try t.expect(!fb_inner.stop);
        try t.expect(!fb_inner.keep_null);
        if (ci == 3) {
            try t.expect(jt.build_has_null);
            try t.expect(!jt.build_empty);
            try t.expect(!fb_inner.membership.?.mayContain(std.math.minInt(i64), std.math.maxInt(i64)));
        } else {
            try t.expect(fb_inner.membership.?.contains(mc.keys[0]));
            try t.expect(!fb_inner.membership.?.contains(999999));
        }
        try t.expectEqual(@as(?i64, null), fb_left.lower);
        try t.expect(!fb_left.stop and fb_left.keep_null);
        try t.expect(!fb_anti.stop and fb_anti.keep_null);
    }

    {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        try t.expect(jt.build_empty);
        try t.expect(!jt.build_has_null);
        const fb_in = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .inner }, jt);
        const fb_semi = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .semi }, jt);
        try t.expect(!fb_in.stop and !fb_in.keep_null);
        try t.expect(!fb_semi.stop and !fb_semi.keep_null);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .left }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .anti }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in }, jt).stop);
    }

    const out_schema: C.Schema = &.{
        .{ .name = "pk", .ty = .int, .nullable = true },
        .{ .name = "pv", .ty = .int, .nullable = false },
        .{ .name = "dk", .ty = .int, .nullable = true },
        .{ .name = "dv", .ty = .int, .nullable = false },
    };
    const probe_step: C.Step = .{
        .relation = 1,
        .inputs = &.{0},
        .schema = out_schema,
        .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .inner } },
    };
    const dim_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 1, 2, 3 } } }, .{ .data = .{ .int = &.{ 10, 20, 30 } } } } },
        .{ .segment = 1, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 4, 5, 6 } } }, .{ .data = .{ .int = &.{ 40, 50, 60 } } } } },
        .{ .segment = 2, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 7, 8 } } }, .{ .data = .{ .int = &.{ 70, 80 } } } } },
    };
    const probe_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 2, 99, 5, 1 } } }, .{ .data = .{ .int = &.{ 100, 101, 102, 103 } } } } },
        .{ .segment = 1, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 8, 3, 4, 100 } } }, .{ .data = .{ .int = &.{ 200, 201, 202, 203 } } } } },
        .{ .segment = 2, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 6, 7, 0 } } }, .{ .data = .{ .int = &.{ 300, 301, 302 } } } } },
        .{ .segment = 3, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 2, 4 } } }, .{ .data = .{ .int = &.{ 400, 401 } } } } },
    };

    var ref: ?R.RowSet = null;
    defer if (ref) |*r| r.deinit();

    for ([_]usize{ 1, 3, 8 }) |nw| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 4 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), nw, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.Store, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = w.take(w.ctx, .{ .tile = tiles[tiles.len - 1 - i] }) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ bs, wi, &dim_tiles, &next_idx, &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        const ps = try startProbeWith(probe_step, &.{.{ .lookup = jt }}, bl.lease(), nw, eval, 2);
        defer ps.deinit(ps.ctx);

        var cols: [8]R.RowSet = undefined;
        for (0..nw) |wi| cols[wi] = try R.RowSet.initSchema(t.allocator, out_schema);
        defer for (0..nw) |wi| cols[wi].deinit();
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.Store, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), out: *R.RowSet, bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = driveWorkerTile(w, tiles[tiles.len - 1 - i], out) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ ps, wi, &probe_tiles, &next_idx, &cols[wi], &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }

        var merged = try R.RowSet.initSchema(t.allocator, out_schema);
        errdefer merged.deinit();
        for (0..nw) |wi| try merged.appendSet(&cols[wi]);
        if (ref) |*want| {
            defer merged.deinit();
            try expectRowSetsEqual(t.allocator, want, &merged);
        } else {
            try t.expectEqual(@as(usize, 10), merged.len);
            ref = merged;
        }
    }

    for ([_]usize{ 0, 64, 256, 512 }) |lim| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = lim };
        if (startBuild(build_step, &.{}, bl.lease(), 1, eval)) |bs| {
            const w = bs.worker(bs.ctx, 0);
            _ = w.take(w.ctx, .{ .tile = dim_tiles[0] }) catch {};
            bs.deinit(bs.ctx);
        } else |_| {}
        try t.expectEqual(@as(usize, 0), bl.used);
    }
}

test "query 5: LEFT JOIN multi-match, NULLs, .more resume, consecutive ordinals, residual ON, and empty build" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const b_schema: C.Schema = &.{
        .{ .name = "bk", .ty = .int, .nullable = true },
        .{ .name = "bv", .ty = .int, .nullable = false },
    };
    const out_schema: C.Schema = &.{
        .{ .name = "pk", .ty = .int, .nullable = true },
        .{ .name = "pv", .ty = .int, .nullable = false },
        .{ .name = "bk", .ty = .int, .nullable = true },
        .{ .name = "bv", .ty = .int, .nullable = true },
    };
    const build_step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = b_schema,
        .op = .{ .build = .{ .keys = &.{0}, .unique = false } },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(build_step, &.{}, bl.lease(), 2, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    _ = try bs.worker(bs.ctx, 1).take(bs.worker(bs.ctx, 1).ctx, .{ .tile = .{
        .segment = 1,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 2, 3, 999 } } },
            .{ .data = .{ .int = &.{ 40, 50, 300, 999 } } },
        },
    } });
    _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .tile = .{
        .segment = 0,
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &.{ 2, 2, 2, 9 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 900 } } },
        },
    } });
    const jt = (try bs.seal(bs.ctx)).sealed.lookup;

    const probe_tile: C.Tile = .{
        .segment = 7,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 1, 3, 999 } } },
            .{ .data = .{ .int = &.{ 25, 5, 500, 0 } } },
        },
    };

    {
        const ps = try startProbeWith(.{
            .relation = 1,
            .inputs = &.{0},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        const fb = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expect(!fb.stop and fb.keep_null);

        const want_bv = [_]?i64{ 10, 20, 30, 40, 50, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| {
                try t.expectEqual(v, out.value(3, i).?.int);
            } else {
                try t.expect(out.value(2, i) == null and out.value(3, i) == null);
            }
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = 2,
            .inputs = &.{0},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left, .residual = 200 } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 30, 40, 50, null, null, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = 3,
            .inputs = &.{0},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left, .residual = 203 } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 10, 20, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const eb = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer eb.deinit(eb.ctx);
        const ejt = (try eb.seal(eb.ctx)).sealed.lookup;
        const ps = try startProbe(.{
            .relation = 4,
            .inputs = &.{0},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left } },
        }, &.{.{ .lookup = ejt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expectEqual(@as(usize, 4), out.len);
        for (0..4) |i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            try t.expect(out.value(2, i) == null and out.value(3, i) == null);
        }
    }
}

test "query 6: shared UNION ALL build probed concurrently by two independent probes and self-join" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const s: C.Schema = &.{
        .{ .name = "k", .ty = .text, .nullable = false },
        .{ .name = "v", .ty = .int, .nullable = false },
    };
    const out_s: C.Schema = &.{
        .{ .name = "lk", .ty = .text, .nullable = false },
        .{ .name = "lv", .ty = .int, .nullable = false },
        .{ .name = "rk", .ty = .text, .nullable = false },
        .{ .name = "rv", .ty = .int, .nullable = false },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = 0,
        .inputs = &.{},
        .schema = s,
        .op = .{ .build = .{ .keys = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    const w = bs.worker(bs.ctx, 0);
    _ = try w.take(w.ctx, .{ .tile = .{
        .segment = 0,
        .len = 2,
        .columns = &.{ .{ .data = .{ .text = &.{ "alpha", "beta" } } }, .{ .data = .{ .int = &.{ 1, 2 } } } },
    } });
    _ = try w.take(w.ctx, .{ .tile = .{
        .segment = 1,
        .len = 2,
        .columns = &.{ .{ .data = .{ .text = &.{ "alpha", "gamma" } } }, .{ .data = .{ .int = &.{ 3, 4 } } } },
    } });
    const jt = (try bs.seal(bs.ctx)).sealed.lookup;
    try t.expectEqual(@as(usize, 1), jt.rows.tiles.len);

    const p1 = try startProbe(.{
        .relation = 1,
        .inputs = &.{0},
        .schema = out_s,
        .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .inner } },
    }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
    defer p1.deinit(p1.ctx);
    const p2 = try startProbe(.{
        .relation = 2,
        .inputs = &.{0},
        .schema = out_s,
        .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .inner } },
    }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
    defer p2.deinit(p2.ctx);

    var out1 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out1.deinit();
    var out2 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out2.deinit();

    const ProbeCtx = struct {
        store: C.Store,
        tile: C.Tile,
        out: *R.RowSet,
        fb: C.Feedback = .{},
        ok: bool = false,
        fn run(ctx: *@This()) void {
            ctx.fb = driveWorkerTile(ctx.store.worker(ctx.store.ctx, 0), ctx.tile, ctx.out) catch return;
            ctx.ok = true;
        }
    };
    var c1: ProbeCtx = .{ .store = p1, .tile = jt.rows.tiles[0], .out = &out1 };
    var c2: ProbeCtx = .{
        .store = p2,
        .tile = .{
            .segment = 0,
            .len = 1,
            .columns = &.{ .{ .data = .{ .text = &.{"beta"} } }, .{ .data = .{ .int = &.{99} } } },
        },
        .out = &out2,
    };
    const t1 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c1});
    const t2 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c2});
    t1.join();
    t2.join();

    try t.expect(c1.ok and c2.ok);
    try t.expect(!c1.fb.stop);
    try t.expectEqual(@as(usize, 3), c1.fb.text_keys.?.len);
    try t.expectEqual(@as(usize, 6), out1.len);
    try t.expectEqual(@as(usize, 1), out2.len);
}

test "join edge cases: SEMI, ANTI, NOT IN, computed keys, dict/double/bool, keep/poison, unique, frame" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };

    {
        const s: C.Schema = &.{
            .{ .name = "k", .ty = .int, .nullable = true },
            .{ .name = "v", .ty = .int, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .tile = .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 2, 777 } } },
                .{ .data = .{ .int = &.{ 10, 20, 30 } } },
            },
        } });
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        try t.expect(jt.build_has_null and !jt.build_empty);
        const probe_tile: C.Tile = .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 3, 888 } } },
                .{ .data = .{ .int = &.{ 100, 200, 300 } } },
            },
        };
        for ([_]struct { kind: C.Join.Kind, want: []const i64 }{
            .{ .kind = .semi, .want = &.{100} },
            .{ .kind = .anti, .want = &.{ 200, 300 } },
            .{ .kind = .not_in, .want = &.{} },
        }) |tc| {
            const ps = try startProbe(.{
                .relation = 1,
                .inputs = &.{0},
                .schema = s,
                .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = tc.kind } },
            }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
            defer ps.deinit(ps.ctx);
            var out = try R.RowSet.initSchema(t.allocator, s);
            defer out.deinit();
            _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
            try t.expectEqual(tc.want.len, out.len);
            for (tc.want, 0..) |wv, i| try t.expectEqual(wv, out.value(1, i).?.int);
        }
        const fb_ni = feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in }, jt);
        try t.expect(!fb_ni.stop and !fb_ni.keep_null);
        try t.expect(!fb_ni.membership.?.mayContain(std.math.minInt(i64), std.math.maxInt(i64)));
        try t.expect(feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in, .residual = 202 }, jt).keep_null);

        const ps_res = try startProbe(.{
            .relation = 2,
            .inputs = &.{0},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .not_in, .residual = 202 } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps_res.deinit(ps_res.ctx);
        var out_res = try R.RowSet.initSchema(t.allocator, s);
        defer out_res.deinit();
        _ = try driveWorkerTile(ps_res.worker(ps_res.ctx, 0), probe_tile, &out_res);
        try t.expectEqual(@as(usize, 3), out_res.len);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "a", .ty = .int, .nullable = true },
            .{ .name = "b", .ty = .text, .nullable = true },
        };
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ 0, 1 } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .tile = .{
            .len = 2,
            .columns = &.{
                .{ .valid = &.{0b01}, .data = .{ .int = &.{ 1, 999 } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .text = &.{ "x", "y" } }, .codes = &.{ 0, 1 } } } },
            },
        } });
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        const ps = try startProbe(.{
            .relation = 1,
            .inputs = &.{0},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{ 0, 1 }, .kind = .not_in } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &.{ 1, 1, 1 } } },
                .{ .data = .{ .text = &.{ "x", "z", "y" } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("z", out.value(1, 0).?.text);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "d", .ty = .double, .nullable = false },
            .{ .name = "b", .ty = .boolean, .nullable = false },
            .{ .name = "k", .ty = .int, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ 0, 1, 102 } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        const nan = std.math.nan(f64);
        _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .tile = .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .dictionary = .{ .values = .{ .double = &.{ -0.0, nan } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .boolean = &.{ true, false } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{ 10, 20 } }, .codes = &.{ 0, 1 } } } },
            },
        } });
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        const out_s: C.Schema = &.{ s[0], s[1], s[2], s[0], s[1], s[2] };
        const ps = try startProbe(.{
            .relation = 1,
            .inputs = &.{0},
            .schema = out_s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{ 0, 1, 2 }, .kind = .inner } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_s);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .double = &.{ 0.0, nan } } },
                .{ .data = .{ .boolean = &.{ true, false } } },
                .{ .data = .{ .int = &.{ 11, 21 } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 2), out.len);
    }

    {
        const s: C.Schema = &.{.{ .name = "s", .ty = .text, .nullable = true }};
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .tile = .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .text = &.{"ok"} }, .codes = &.{ 0, 9999, 9999 } } },
            }},
        } });
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        try t.expectEqual(@as(usize, 2), jt.rows.tiles[0].len);
        const ps = try startProbe(.{
            .relation = 1,
            .inputs = &.{0},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .semi } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .text = &.{"ok"} }, .codes = &.{ 0, 8888, 8888 } } },
            }},
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("ok", out.value(0, 0).?.text);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .ty = .int, .nullable = true }};
        const step: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0}, .unique = true } } };
        const bs1 = try startBuild(step, &.{}, bl.lease(), 1, eval);
        defer bs1.deinit(bs1.ctx);
        _ = try bs1.worker(bs1.ctx, 0).take(bs1.worker(bs1.ctx, 0).ctx, .{ .tile = .{
            .len = 3,
            .columns = &.{.{ .valid = &.{0b001}, .data = .{ .int = &.{ 7, 1, 1 } } }},
        } });
        try t.expect((try bs1.seal(bs1.ctx)) == .sealed);

        const bs2 = try startBuild(step, &.{}, bl.lease(), 1, eval);
        defer bs2.deinit(bs2.ctx);
        _ = try bs2.worker(bs2.ctx, 0).take(bs2.worker(bs2.ctx, 0).ctx, .{ .tile = .{
            .len = 2,
            .columns = &.{.{ .data = .{ .int = &.{ 7, 7 } } }},
        } });
        try t.expectEqual(C.Reason.duplicate_build_key, (try bs2.seal(bs2.ctx)).not_proven);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .ty = .int }};
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        try t.expectError(error.UnexpectedOffer, bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .frame = .{ .ordinal = 0, .rows = 0 } }));
    }
}
