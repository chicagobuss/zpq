//! Skeleton join `Build` and `Probe` steps implementing `spine/contract.zig`.
//!
//! Imports only `std`, `../contract.zig`, `../../core/wire.zig`, and
//! `join_table.zig`. Covers INNER, LEFT, SEMI, ANTI, and SQL NOT IN (with
//! optional residual ON evaluated on candidate pairs before LEFT padding),
//! strict build-input match ordering, bounded output tiles with `.more`
//! resume, and consecutive segment-local output ordinals.
const std = @import("std");
const C = @import("../contract.zig");
const Wire = @import("../../core/wire.zig").Wire;
const JT = @import("join_table.zig");

const sync_io = std.Io.Threaded.global_single_threaded.io();
const default_out_cap: usize = 256;

/// Thread-safe wrapper around `Lease.allocator` so concurrent workers share
/// one query budget without requiring callers to lock the backing allocator.
const LockedAllocator = struct {
    mutex: std.Io.Mutex = .init,
    inner: std.mem.Allocator,

    fn allocator(self: *LockedAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: std.mem.Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *LockedAllocator = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        return self.inner.rawAlloc(len, alignment, ret);
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *LockedAllocator = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        return self.inner.rawResize(buf, alignment, new_len, ret);
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *LockedAllocator = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        return self.inner.rawRemap(buf, alignment, new_len, ret);
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *LockedAllocator = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        self.inner.rawFree(buf, alignment, ret);
    }
};

fn cloneSchema(alloc: std.mem.Allocator, schema: C.Schema) ![]C.Field {
    if (schema.len == 0) return &.{};
    const out = try alloc.alloc(C.Field, schema.len);
    var n: usize = 0;
    errdefer for (out[0..n]) |f| alloc.free(f.name);
    for (schema, out) |src, *dst| {
        dst.* = .{
            .name = try alloc.dupe(u8, src.name),
            .ty = src.ty,
            .nullable = src.nullable,
        };
        n += 1;
    }
    return out;
}

fn freeSchema(alloc: std.mem.Allocator, schema: []C.Field) void {
    for (schema) |f| alloc.free(f.name);
    if (schema.len > 0) alloc.free(schema);
}

fn copyKeyIds(alloc: std.mem.Allocator, keys: []const C.Id) ![]C.Id {
    if (keys.len == 0) return &.{};
    return try alloc.dupe(C.Id, keys);
}

// ---------------------------------------------------------------------------
// Build step
// ---------------------------------------------------------------------------

const BuildWorker = struct {
    pub const Reply = C.Reply;

    store: *BuildStore,
    chunks: std.ArrayList(*JT.RowChunk) = .empty,
    eval_arena: std.heap.ArenaAllocator,
    key_types: ?[]C.Type = null,

    fn init(store: *BuildStore) BuildWorker {
        return .{
            .store = store,
            .eval_arena = .init(store.alloc),
        };
    }

    fn deinit(self: *BuildWorker) void {
        const alloc = self.store.alloc;
        for (self.chunks.items) |ch| {
            ch.deinit(alloc);
            alloc.destroy(ch);
        }
        self.chunks.deinit(alloc);
        if (self.key_types) |kt| alloc.free(kt);
        self.eval_arena.deinit();
    }

    fn takeFrame(_: *BuildWorker, _: C.Frame) anyerror!C.Reply {
        return error.ExpectedTileOffer;
    }

    fn takeTile(self: *BuildWorker, tile: C.Tile) anyerror!C.Reply {
        const store = self.store;
        if (tile.columns.len != store.schema.len) return error.SchemaMismatch;
        for (tile.columns, store.schema) |col, field| {
            if (JT.columnType(col) != field.ty) return error.SchemaMismatch;
        }
        var kept: usize = 0;
        for (0..tile.len) |r| {
            if (JT.isValid(tile.keep, r)) kept += 1;
        }
        if (kept == 0) return .{};

        const alloc = store.alloc;
        defer _ = self.eval_arena.reset(.retain_capacity);
        const eval_scratch: C.Lease = .{
            .allocator = self.eval_arena.allocator(),
            .bytes = store.lease_bytes,
        };

        const key_cols = try self.eval_arena.allocator().alloc(C.Column, store.key_ids.len);
        for (store.key_ids, key_cols) |kid, *dst| {
            dst.* = try store.evaluator.eval(kid, tile, eval_scratch);
        }
        if (self.key_types) |kt| {
            for (key_cols, kt) |kc, want| {
                if (JT.columnType(kc) != want) return error.KeyTypeMismatch;
            }
        } else {
            const kt = try alloc.alloc(C.Type, key_cols.len);
            for (key_cols, kt) |kc, *dst| dst.* = JT.columnType(kc);
            self.key_types = kt;
        }

        // Measure total text bytes across kept payload and key lanes.
        var total_text: usize = 0;
        for (0..tile.len) |r| {
            if (!JT.isValid(tile.keep, r)) continue;
            for (tile.columns) |col| {
                if (JT.readColumn(col, r)) |v| {
                    if (v == .text) total_text += v.text.len;
                }
            }
            for (key_cols) |kc| {
                if (JT.readColumn(kc, r)) |v| {
                    if (v == .text) total_text += v.text.len;
                }
            }
        }

        const chunk = try alloc.create(JT.RowChunk);
        errdefer alloc.destroy(chunk);
        chunk.* = .{
            .segment = tile.segment,
            .row_offsets = &.{},
            .payload_cols = &.{},
            .key_cols = &.{},
            .text_blob = &.{},
            .row_count = kept,
        };
        errdefer chunk.deinit(alloc);

        chunk.row_offsets = try alloc.alloc(u64, kept);
        if (total_text > 0) chunk.text_blob = try alloc.alloc(u8, total_text);
        if (store.schema.len > 0) {
            chunk.payload_cols = try alloc.alloc(JT.OwnedColumn, store.schema.len);
            var n: usize = 0;
            errdefer for (chunk.payload_cols[0..n]) |*c| c.deinit(alloc);
            for (store.schema, chunk.payload_cols) |f, *dst| {
                dst.* = try JT.OwnedColumn.init(alloc, f.ty, kept);
                n += 1;
            }
        }
        if (key_cols.len > 0) {
            chunk.key_cols = try alloc.alloc(JT.OwnedColumn, key_cols.len);
            var n: usize = 0;
            errdefer for (chunk.key_cols[0..n]) |*c| c.deinit(alloc);
            for (key_cols, chunk.key_cols) |kc, *dst| {
                dst.* = try JT.OwnedColumn.init(alloc, JT.columnType(kc), kept);
                n += 1;
            }
        }

        var blob_pos: usize = 0;
        var out_r: usize = 0;
        for (0..tile.len) |r| {
            if (!JT.isValid(tile.keep, r)) continue;
            const pos = try tile.position(r);
            chunk.row_offsets[out_r] = pos.row;
            for (tile.columns, chunk.payload_cols) |src, *dst| {
                try dst.setRow(alloc, kept, out_r, JT.readColumn(src, r), chunk.text_blob, &blob_pos);
            }
            for (key_cols, chunk.key_cols) |src, *dst| {
                try dst.setRow(alloc, kept, out_r, JT.readColumn(src, r), chunk.text_blob, &blob_pos);
            }
            out_r += 1;
        }
        try self.chunks.append(alloc, chunk);
        return .{};
    }
};

const BuildStore = struct {
    raw_alloc: std.mem.Allocator,
    locked: LockedAllocator,
    alloc: std.mem.Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    schema: []C.Field,
    key_ids: []C.Id,
    require_unique: bool,
    workers: []BuildWorker,
    sealed_index: ?*JT.JoinIndex = null,

    fn workerFn(ctx: *anyopaque, idx: usize) C.Worker {
        const self: *BuildStore = @ptrCast(@alignCast(ctx));
        return .{
            .ctx = &self.workers[idx],
            .take = buildTake,
            .resumeWork = buildNoop,
            .endBlock = buildEndBlock,
            .drain = buildNoop,
        };
    }

    fn buildTake(ctx: *anyopaque, offer: C.Offer) anyerror!C.Reply {
        const w: *BuildWorker = @ptrCast(@alignCast(ctx));
        return Wire(C.Offer, BuildWorker, .{ BuildWorker.takeTile, BuildWorker.takeFrame }).send(w, offer);
    }

    fn buildNoop(_: *anyopaque) anyerror!C.Reply {
        return .{};
    }

    fn buildEndBlock(_: *anyopaque, _: u64) anyerror!C.Reply {
        return .{};
    }

    fn sealFn(ctx: *anyopaque) anyerror!C.Outcome {
        const self: *BuildStore = @ptrCast(@alignCast(ctx));
        if (self.sealed_index) |existing| return .{ .sealed = .{ .lookup = existing.table() } };

        const alloc = self.alloc;
        var total_chunks: usize = 0;
        var total_rows: usize = 0;
        var key_types: ?[]const C.Type = null;
        for (self.workers) |*w| {
            total_chunks += w.chunks.items.len;
            for (w.chunks.items) |ch| total_rows += ch.row_count;
            if (w.key_types) |kt| {
                if (key_types) |want| {
                    if (!std.mem.eql(C.Type, kt, want)) return error.KeyTypeMismatch;
                } else {
                    key_types = kt;
                }
            }
        }

        const all_chunks: []*JT.RowChunk = if (total_chunks > 0) try alloc.alloc(*JT.RowChunk, total_chunks) else &.{};
        defer if (all_chunks.len > 0) alloc.free(all_chunks);
        const ordered: []JT.OrderedRow = if (total_rows > 0) try alloc.alloc(JT.OrderedRow, total_rows) else &.{};
        defer if (ordered.len > 0) alloc.free(ordered);

        var c_idx: usize = 0;
        var r_idx: usize = 0;
        for (self.workers, 0..) |*w, wi| {
            for (w.chunks.items, 0..) |ch, seq| {
                all_chunks[c_idx] = ch;
                for (0..ch.row_count) |lr| {
                    ordered[r_idx] = .{
                        .pos = .{ .segment = ch.segment, .row = ch.row_offsets[lr] },
                        .worker_idx = wi,
                        .chunk_seq = seq,
                        .chunk_idx = c_idx,
                        .local_row = lr,
                    };
                    r_idx += 1;
                }
                c_idx += 1;
            }
        }
        if (ordered.len > 1) std.mem.sort(JT.OrderedRow, ordered, {}, JT.OrderedRow.before);

        const kt_slice = key_types orelse &.{};
        const built = try JT.JoinIndex.buildFromChunks(
            alloc,
            self.schema,
            kt_slice,
            self.key_ids.len,
            self.require_unique,
            all_chunks,
            ordered,
        );

        // Free worker chunks and scratch immediately once sealed (or on duplicate).
        for (self.workers) |*w| {
            for (w.chunks.items) |ch| {
                ch.deinit(alloc);
                alloc.destroy(ch);
            }
            w.chunks.clearAndFree(alloc);
            _ = w.eval_arena.reset(.free_all);
        }

        return switch (built) {
            .ok => |index| blk: {
                self.sealed_index = index;
                break :blk .{ .sealed = .{ .lookup = index.table() } };
            },
            .duplicate_build_key => .{ .not_proven = .duplicate_build_key },
        };
    }

    fn deinitFn(ctx: *anyopaque) void {
        const self: *BuildStore = @ptrCast(@alignCast(ctx));
        const raw = self.raw_alloc;
        const alloc = self.alloc;
        if (self.sealed_index) |idx| idx.deinit();
        for (self.workers) |*w| w.deinit();
        if (self.workers.len > 0) alloc.free(self.workers);
        freeSchema(alloc, self.schema);
        if (self.key_ids.len > 0) alloc.free(self.key_ids);
        raw.destroy(self);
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

    const raw = lease.allocator;
    const store = try raw.create(BuildStore);
    errdefer raw.destroy(store);
    store.* = .{
        .raw_alloc = raw,
        .locked = .{ .inner = raw },
        .alloc = undefined,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .schema = &.{},
        .key_ids = &.{},
        .require_unique = plan.unique,
        .workers = &.{},
    };
    store.alloc = store.locked.allocator();
    errdefer {
        for (store.workers) |*w| w.deinit();
        if (store.workers.len > 0) store.alloc.free(store.workers);
        freeSchema(store.alloc, store.schema);
        if (store.key_ids.len > 0) store.alloc.free(store.key_ids);
    }

    store.schema = try cloneSchema(store.alloc, step.schema);
    store.key_ids = try copyKeyIds(store.alloc, plan.keys);
    store.workers = try store.alloc.alloc(BuildWorker, workers);
    for (store.workers) |*w| w.* = BuildWorker.init(store);

    return .{
        .ctx = store,
        .worker = BuildStore.workerFn,
        .seal = BuildStore.sealFn,
        .deinit = BuildStore.deinitFn,
    };
}

// ---------------------------------------------------------------------------
// Probe step
// ---------------------------------------------------------------------------

/// Compute drop-safe reader feedback from a sealed `JoinTable`.
/// LEFT and ANTI never drop probe rows.
pub fn feedbackFor(plan: C.ProbePlan, table: C.JoinTable) C.Feedback {
    const index = JT.JoinIndex.fromTable(table);
    return switch (plan.kind) {
        .inner, .semi => blk: {
            if (index.non_null_key_rows == 0) break :blk .{ .stop = true };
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
                break :blk .{ .stop = true };
            }
            if (plan.residual == null and plan.keys.len == 1 and !table.build_empty) {
                break :blk .{ .keep_null = false };
            }
            break :blk .{};
        },
        .left, .anti => .{},
    };
}

/// Expose the probe step's read-only match marks (for verification or future
/// RIGHT/FULL unmatched-build emission without mutating `JoinTable`).
pub fn matchMarks(store: C.Store) *const JT.MatchMarks {
    const self: *const ProbeStore = @ptrCast(@alignCast(store.ctx));
    return &self.marks;
}

const ColBuf = struct {
    ty: C.Type,
    valid: []u64,
    has_null: bool = false,
    bool_data: []bool = &.{},
    int_data: []i64 = &.{},
    double_data: []f64 = &.{},
    text_data: []C.Text = &.{},

    fn init(alloc: std.mem.Allocator, ty: C.Type, cap: usize) !ColBuf {
        var b: ColBuf = .{
            .ty = ty,
            .valid = try alloc.alloc(u64, JT.wordCount(cap)),
        };
        errdefer alloc.free(b.valid);
        @memset(b.valid, 0);
        switch (ty) {
            .boolean => b.bool_data = try alloc.alloc(bool, cap),
            .int => b.int_data = try alloc.alloc(i64, cap),
            .double => b.double_data = try alloc.alloc(f64, cap),
            .text => b.text_data = try alloc.alloc(C.Text, cap),
        }
        return b;
    }

    fn reset(self: *ColBuf) void {
        self.has_null = false;
        @memset(self.valid, 0);
    }

    fn write(self: *ColBuf, row: usize, val: ?JT.Value) void {
        const v = val orelse {
            self.has_null = true;
            JT.clearBit(self.valid, row);
            switch (self.ty) {
                .boolean => self.bool_data[row] = false,
                .int => self.int_data[row] = 0,
                .double => self.double_data[row] = 0,
                .text => self.text_data[row] = "",
            }
            return;
        };
        JT.setBit(self.valid, row);
        switch (v) {
            .boolean => |x| self.bool_data[row] = x,
            .int => |x| self.int_data[row] = x,
            .double => |x| self.double_data[row] = x,
            .text => |x| self.text_data[row] = x,
        }
    }

    fn slice(self: *const ColBuf, len: usize) C.Column {
        const valid: []const u64 = if (self.has_null) self.valid[0..JT.wordCount(len)] else &.{};
        return switch (self.ty) {
            .boolean => .{ .valid = valid, .data = .{ .boolean = self.bool_data[0..len] } },
            .int => .{ .valid = valid, .data = .{ .int = self.int_data[0..len] } },
            .double => .{ .valid = valid, .data = .{ .double = self.double_data[0..len] } },
            .text => .{ .valid = valid, .data = .{ .text = self.text_data[0..len] } },
        };
    }

    fn deinit(self: *ColBuf, alloc: std.mem.Allocator) void {
        if (self.valid.len > 0) alloc.free(self.valid);
        switch (self.ty) {
            .boolean => if (self.bool_data.len > 0) alloc.free(self.bool_data),
            .int => if (self.int_data.len > 0) alloc.free(self.int_data),
            .double => if (self.double_data.len > 0) alloc.free(self.double_data),
            .text => if (self.text_data.len > 0) alloc.free(self.text_data),
        }
        self.* = undefined;
    }
};

const TileBuf = struct {
    cols: []ColBuf,
    view: []C.Column,
    cap: usize,

    fn init(alloc: std.mem.Allocator, schema: C.Schema, cap: usize) !TileBuf {
        const cols = try alloc.alloc(ColBuf, schema.len);
        var n: usize = 0;
        errdefer {
            for (cols[0..n]) |*c| c.deinit(alloc);
            alloc.free(cols);
        }
        for (schema, cols) |f, *dst| {
            dst.* = try ColBuf.init(alloc, f.ty, cap);
            n += 1;
        }
        const view = try alloc.alloc(C.Column, schema.len);
        return .{ .cols = cols, .view = view, .cap = cap };
    }

    fn reset(self: *TileBuf) void {
        for (self.cols) |*c| c.reset();
    }

    fn writePair(self: *TileBuf, dst_row: usize, probe_tile: C.Tile, p_row: usize, index: *const JT.JoinIndex, b_row: ?u32) void {
        const p_len = probe_tile.columns.len;
        for (probe_tile.columns, 0..) |pc, ci| {
            self.cols[ci].write(dst_row, JT.readColumn(pc, p_row));
        }
        if (self.cols.len == p_len) return;
        if (b_row) |br| {
            for (index.payload_tile_cols, 0..) |bc, ci| {
                self.cols[p_len + ci].write(dst_row, JT.readColumn(bc, br));
            }
        } else {
            for (0..index.payload_cols.len) |ci| {
                self.cols[p_len + ci].write(dst_row, null);
            }
            if (index.payload_cols.len == 0) {
                for (p_len..self.cols.len) |ci| self.cols[ci].write(dst_row, null);
            }
        }
    }

    fn asTile(self: *TileBuf, segment: u64, first: u64, len: usize) C.Tile {
        for (self.cols, self.view) |*c, *v| v.* = c.slice(len);
        return .{
            .columns = self.view,
            .len = len,
            .segment = segment,
            .first = first,
        };
    }

    fn deinit(self: *TileBuf, alloc: std.mem.Allocator) void {
        for (self.cols) |*c| c.deinit(alloc);
        if (self.cols.len > 0) alloc.free(self.cols);
        if (self.view.len > 0) alloc.free(self.view);
        self.* = undefined;
    }
};

const ProbeWorker = struct {
    pub const Reply = C.Reply;

    store: *ProbeStore,
    out_buf: TileBuf,
    cand_buf: ?TileBuf,
    cand_b_rows: []u32,
    key_arena: std.heap.ArenaAllocator,
    eval_arena: std.heap.ArenaAllocator,
    probe_key_cols: []C.Column = &.{},
    borrowed: ?C.Tile = null,
    current_segment: ?u64 = null,
    out_ordinal: u64 = 0,
    probe_row: usize = 0,
    match_idx: usize = 0,
    matched_any: bool = false,

    fn init(store: *ProbeStore) !ProbeWorker {
        const alloc = store.alloc;
        var out_buf = try TileBuf.init(alloc, store.out_schema, store.out_cap);
        errdefer out_buf.deinit(alloc);

        var cand_buf: ?TileBuf = null;
        errdefer if (cand_buf) |*cb| cb.deinit(alloc);
        var cand_b_rows: []u32 = &.{};
        errdefer if (cand_b_rows.len > 0) alloc.free(cand_b_rows);

        if (store.plan.residual != null) {
            cand_buf = try TileBuf.init(alloc, store.cand_schema, store.out_cap);
            cand_b_rows = try alloc.alloc(u32, store.out_cap);
        }
        return .{
            .store = store,
            .out_buf = out_buf,
            .cand_buf = cand_buf,
            .cand_b_rows = cand_b_rows,
            .key_arena = .init(alloc),
            .eval_arena = .init(alloc),
        };
    }

    fn deinit(self: *ProbeWorker) void {
        const alloc = self.store.alloc;
        self.out_buf.deinit(alloc);
        if (self.cand_buf) |*cb| cb.deinit(alloc);
        if (self.cand_b_rows.len > 0) alloc.free(self.cand_b_rows);
        self.key_arena.deinit();
        self.eval_arena.deinit();
    }

    fn takeFrame(_: *ProbeWorker, _: C.Frame) anyerror!C.Reply {
        return error.ExpectedTileOffer;
    }

    fn takeTile(self: *ProbeWorker, tile: C.Tile) anyerror!C.Reply {
        if (self.borrowed != null) return error.TileStillInProgress;
        const store = self.store;
        if (tile.columns.len != store.probe_col_count) return error.SchemaMismatch;
        for (tile.columns, store.out_schema[0..store.probe_col_count]) |col, field| {
            if (JT.columnType(col) != field.ty) return error.SchemaMismatch;
        }
        if (self.current_segment == null or self.current_segment.? != tile.segment) {
            self.current_segment = tile.segment;
            self.out_ordinal = 0;
        }

        _ = self.key_arena.reset(.retain_capacity);
        const key_scratch: C.Lease = .{
            .allocator = self.key_arena.allocator(),
            .bytes = store.lease_bytes,
        };
        const pkeys = try self.key_arena.allocator().alloc(C.Column, store.plan.keys.len);
        for (store.plan.keys, pkeys) |kid, *dst| {
            dst.* = try store.evaluator.eval(kid, tile, key_scratch);
        }
        if (store.index.key_tile_cols.len > 0) {
            for (pkeys, store.index.key_types) |pk, want| {
                if (JT.columnType(pk) != want) return error.KeyTypeMismatch;
            }
        }

        self.probe_key_cols = pkeys;
        self.borrowed = tile;
        self.probe_row = 0;
        self.match_idx = 0;
        self.matched_any = false;
        return self.step();
    }

    fn resumeWork(self: *ProbeWorker) anyerror!C.Reply {
        if (self.borrowed == null) return .{};
        return self.step();
    }

    fn evalResidualBatch(self: *ProbeWorker, tile: C.Tile, p_row: usize, b_rows: []const u32) !C.Column {
        const store = self.store;
        const cb = &self.cand_buf.?;
        cb.reset();
        for (b_rows, 0..) |br, i| {
            cb.writePair(i, tile, p_row, store.index, br);
        }
        const cand_tile = cb.asTile(tile.segment, 0, b_rows.len);
        _ = self.eval_arena.reset(.retain_capacity);
        const eval_scratch: C.Lease = .{
            .allocator = self.eval_arena.allocator(),
            .bytes = store.lease_bytes,
        };
        return try store.evaluator.eval(store.plan.residual.?, cand_tile, eval_scratch);
    }

    fn finishTile(self: *ProbeWorker, tile: C.Tile, out_len: usize) !C.Reply {
        const store = self.store;
        const fb = feedbackFor(store.plan, store.table);
        self.borrowed = null;
        self.probe_key_cols = &.{};
        _ = self.key_arena.reset(.retain_capacity);
        _ = self.eval_arena.reset(.retain_capacity);
        if (out_len == 0) return .{ .flow = .{ .next = fb } };
        const first = self.out_ordinal;
        self.out_ordinal = try std.math.add(u64, self.out_ordinal, out_len);
        return .{
            .output = .{ .tile = self.out_buf.asTile(tile.segment, first, out_len) },
            .flow = .{ .next = fb },
        };
    }

    fn pauseTile(self: *ProbeWorker, tile: C.Tile, out_len: usize) !C.Reply {
        const first = self.out_ordinal;
        self.out_ordinal = try std.math.add(u64, self.out_ordinal, out_len);
        return .{
            .output = .{ .tile = self.out_buf.asTile(tile.segment, first, out_len) },
            .flow = .more,
        };
    }

    fn advanceRow(self: *ProbeWorker) void {
        self.probe_row += 1;
        self.match_idx = 0;
        self.matched_any = false;
    }

    fn step(self: *ProbeWorker) anyerror!C.Reply {
        const store = self.store;
        const tile = self.borrowed.?;
        const index = store.index;
        const cap = store.out_cap;
        self.out_buf.reset();
        var out_len: usize = 0;

        while (self.probe_row < tile.len) {
            if (!JT.isValid(tile.keep, self.probe_row)) {
                self.advanceRow();
                continue;
            }
            if (out_len == cap) return self.pauseTile(tile, out_len);

            const p_row = self.probe_row;
            switch (store.plan.kind) {
                .inner, .left => {
                    const matches = index.findMatches(self.probe_key_cols, p_row);
                    if (store.plan.residual == null) {
                        while (self.match_idx < matches.len) {
                            if (out_len == cap) return self.pauseTile(tile, out_len);
                            const br = matches[self.match_idx];
                            self.match_idx += 1;
                            self.matched_any = true;
                            store.marks.mark(br);
                            self.out_buf.writePair(out_len, tile, p_row, index, br);
                            out_len += 1;
                        }
                        if (store.plan.kind == .left and !self.matched_any) {
                            if (out_len == cap) return self.pauseTile(tile, out_len);
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        }
                        self.advanceRow();
                    } else {
                        while (self.match_idx < matches.len) {
                            const room = cap - out_len;
                            if (room == 0) return self.pauseTile(tile, out_len);
                            const take_n = @min(room, matches.len - self.match_idx);
                            const batch = matches[self.match_idx..][0..take_n];
                            const mask = try self.evalResidualBatch(tile, p_row, batch);
                            for (batch, 0..) |br, bi| {
                                if (try JT.readBool(mask, bi)) {
                                    self.matched_any = true;
                                    store.marks.mark(br);
                                    self.out_buf.writePair(out_len, tile, p_row, index, br);
                                    out_len += 1;
                                }
                            }
                            self.match_idx += take_n;
                        }
                        if (store.plan.kind == .left and !self.matched_any) {
                            if (out_len == cap) return self.pauseTile(tile, out_len);
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        }
                        self.advanceRow();
                    }
                },
                .semi => {
                    const matches = index.findMatches(self.probe_key_cols, p_row);
                    if (store.plan.residual == null) {
                        if (matches.len > 0) {
                            store.marks.mark(matches[0]);
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        }
                    } else {
                        var hit = false;
                        var m: usize = 0;
                        while (m < matches.len and !hit) {
                            const take_n = @min(cap, matches.len - m);
                            const batch = matches[m..][0..take_n];
                            const mask = try self.evalResidualBatch(tile, p_row, batch);
                            for (batch, 0..) |br, bi| {
                                if (try JT.readBool(mask, bi)) {
                                    store.marks.mark(br);
                                    hit = true;
                                    break;
                                }
                            }
                            m += take_n;
                        }
                        if (hit) {
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        }
                    }
                    self.advanceRow();
                },
                .anti => {
                    const matches = index.findMatches(self.probe_key_cols, p_row);
                    if (store.plan.residual == null) {
                        if (matches.len == 0) {
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        } else {
                            store.marks.mark(matches[0]);
                        }
                    } else {
                        var hit = false;
                        var m: usize = 0;
                        while (m < matches.len and !hit) {
                            const take_n = @min(cap, matches.len - m);
                            const batch = matches[m..][0..take_n];
                            const mask = try self.evalResidualBatch(tile, p_row, batch);
                            for (batch, 0..) |br, bi| {
                                if (try JT.readBool(mask, bi)) {
                                    store.marks.mark(br);
                                    hit = true;
                                    break;
                                }
                            }
                            m += take_n;
                        }
                        if (!hit) {
                            self.out_buf.writePair(out_len, tile, p_row, index, null);
                            out_len += 1;
                        }
                    }
                    self.advanceRow();
                },
                .not_in => {
                    // Empty build: every probe row (including NULL) survives NOT IN.
                    if (store.table.build_empty) {
                        self.out_buf.writePair(out_len, tile, p_row, index, null);
                        out_len += 1;
                        self.advanceRow();
                        continue;
                    }
                    // Fast exact path when neither side has a NULL key.
                    const probe_has_null = JT.hashCols(self.probe_key_cols, p_row) == null;
                    if (!store.table.build_has_null and !probe_has_null) {
                        const matches = index.findMatches(self.probe_key_cols, p_row);
                        if (store.plan.residual == null) {
                            if (matches.len == 0) {
                                self.out_buf.writePair(out_len, tile, p_row, index, null);
                                out_len += 1;
                            } else {
                                store.marks.mark(matches[0]);
                            }
                        } else {
                            var eliminated = false;
                            var m: usize = 0;
                            while (m < matches.len and !eliminated) {
                                const take_n = @min(cap, matches.len - m);
                                const batch = matches[m..][0..take_n];
                                const mask = try self.evalResidualBatch(tile, p_row, batch);
                                for (batch, 0..) |br, bi| {
                                    if (try JT.readBool(mask, bi)) {
                                        store.marks.mark(br);
                                        eliminated = true;
                                        break;
                                    }
                                }
                                m += take_n;
                            }
                            if (!eliminated) {
                                self.out_buf.writePair(out_len, tile, p_row, index, null);
                                out_len += 1;
                            }
                        }
                        self.advanceRow();
                        continue;
                    }

                    // Scalar NOT IN with a build NULL and no residual eliminates every row.
                    if (store.plan.residual == null and store.plan.keys.len == 1 and store.table.build_has_null) {
                        self.advanceRow();
                        continue;
                    }

                    // General SQL tuple NOT IN: a build row eliminates probe_row if every
                    // key position matches or is NULL on either side (and residual passes).
                    var eliminated = false;
                    if (store.plan.residual == null) {
                        for (0..index.row_count) |br| {
                            if (index.tupleMayEqual(self.probe_key_cols, p_row, br)) {
                                store.marks.mark(br);
                                eliminated = true;
                                break;
                            }
                        }
                    } else {
                        var b_idx: usize = 0;
                        while (b_idx < index.row_count and !eliminated) {
                            var bn: usize = 0;
                            while (b_idx < index.row_count and bn < cap) : (b_idx += 1) {
                                if (index.tupleMayEqual(self.probe_key_cols, p_row, b_idx)) {
                                    self.cand_b_rows[bn] = @intCast(b_idx);
                                    bn += 1;
                                }
                            }
                            if (bn == 0) continue;
                            const batch = self.cand_b_rows[0..bn];
                            const mask = try self.evalResidualBatch(tile, p_row, batch);
                            for (batch, 0..) |br, bi| {
                                if (try JT.readBool(mask, bi)) {
                                    store.marks.mark(br);
                                    eliminated = true;
                                    break;
                                }
                            }
                        }
                    }
                    if (!eliminated) {
                        self.out_buf.writePair(out_len, tile, p_row, index, null);
                        out_len += 1;
                    }
                    self.advanceRow();
                },
            }
        }
        return self.finishTile(tile, out_len);
    }
};

const ProbeStore = struct {
    raw_alloc: std.mem.Allocator,
    locked: LockedAllocator,
    alloc: std.mem.Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    plan: C.ProbePlan,
    key_ids: []C.Id,
    table: C.JoinTable,
    index: *const JT.JoinIndex,
    out_schema: []C.Field,
    cand_schema: []C.Field,
    probe_col_count: usize,
    out_cap: usize,
    marks: JT.MatchMarks,
    workers: []ProbeWorker,

    fn workerFn(ctx: *anyopaque, idx: usize) C.Worker {
        const self: *ProbeStore = @ptrCast(@alignCast(ctx));
        return .{
            .ctx = &self.workers[idx],
            .take = probeTake,
            .resumeWork = probeResume,
            .endBlock = probeEndBlock,
            .drain = probeDrain,
        };
    }

    fn probeTake(ctx: *anyopaque, offer: C.Offer) anyerror!C.Reply {
        const w: *ProbeWorker = @ptrCast(@alignCast(ctx));
        return Wire(C.Offer, ProbeWorker, .{ ProbeWorker.takeTile, ProbeWorker.takeFrame }).send(w, offer);
    }

    fn probeResume(ctx: *anyopaque) anyerror!C.Reply {
        const w: *ProbeWorker = @ptrCast(@alignCast(ctx));
        return w.resumeWork();
    }

    fn probeEndBlock(ctx: *anyopaque, _: u64) anyerror!C.Reply {
        const w: *ProbeWorker = @ptrCast(@alignCast(ctx));
        w.current_segment = null;
        w.out_ordinal = 0;
        return .{};
    }

    fn probeDrain(_: *anyopaque) anyerror!C.Reply {
        return .{};
    }

    fn sealFn(_: *anyopaque) anyerror!C.Outcome {
        return .streamed;
    }

    fn deinitFn(ctx: *anyopaque) void {
        const self: *ProbeStore = @ptrCast(@alignCast(ctx));
        const raw = self.raw_alloc;
        const alloc = self.alloc;
        for (self.workers) |*w| w.deinit();
        if (self.workers.len > 0) alloc.free(self.workers);
        self.marks.deinit(alloc);
        freeSchema(alloc, self.cand_schema);
        freeSchema(alloc, self.out_schema);
        if (self.key_ids.len > 0) alloc.free(self.key_ids);
        raw.destroy(self);
    }
};

fn findBuildProduct(step: C.Step, products: []const C.Product, build_id: C.Id) error{ BuildProductMissing, ExpectedLookupProduct }!C.JoinTable {
    var sealed_idx: usize = 0;
    for (step.inputs) |inp| {
        if (inp.mode != .sealed) continue;
        if (inp.producer == build_id) {
            if (sealed_idx >= products.len) return error.BuildProductMissing;
            return switch (products[sealed_idx]) {
                .lookup => |jt| jt,
                else => error.ExpectedLookupProduct,
            };
        }
        sealed_idx += 1;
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

    const raw = lease.allocator;
    const store = try raw.create(ProbeStore);
    errdefer raw.destroy(store);
    store.* = .{
        .raw_alloc = raw,
        .locked = .{ .inner = raw },
        .alloc = undefined,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .plan = plan,
        .key_ids = &.{},
        .table = table,
        .index = index,
        .out_schema = &.{},
        .cand_schema = &.{},
        .probe_col_count = probe_col_count,
        .out_cap = out_cap,
        .marks = .{ .words = &.{}, .row_count = 0 },
        .workers = &.{},
    };
    store.alloc = store.locked.allocator();
    var init_workers: usize = 0;
    errdefer {
        for (store.workers[0..init_workers]) |*w| w.deinit();
        if (store.workers.len > 0) store.alloc.free(store.workers);
        store.marks.deinit(store.alloc);
        freeSchema(store.alloc, store.cand_schema);
        freeSchema(store.alloc, store.out_schema);
        if (store.key_ids.len > 0) store.alloc.free(store.key_ids);
    }

    store.key_ids = try copyKeyIds(store.alloc, plan.keys);
    store.plan.keys = store.key_ids;
    store.out_schema = try cloneSchema(store.alloc, step.schema);
    if (plan.residual != null) {
        const cand_len = probe_col_count + index.schema.len;
        store.cand_schema = try store.alloc.alloc(C.Field, cand_len);
        var n: usize = 0;
        errdefer for (store.cand_schema[0..n]) |f| store.alloc.free(f.name);
        for (step.schema[0..probe_col_count], 0..) |f, i| {
            store.cand_schema[i] = .{ .name = try store.alloc.dupe(u8, f.name), .ty = f.ty, .nullable = f.nullable };
            n += 1;
        }
        for (index.schema, 0..) |f, i| {
            store.cand_schema[probe_col_count + i] = .{ .name = try store.alloc.dupe(u8, f.name), .ty = f.ty, .nullable = f.nullable };
            n += 1;
        }
    }
    store.marks = try JT.MatchMarks.init(store.alloc, index.row_count);
    store.workers = try store.alloc.alloc(ProbeWorker, workers);
    for (store.workers) |*w| {
        w.* = try ProbeWorker.init(store);
        init_workers += 1;
    }

    return .{
        .ctx = store,
        .worker = ProbeStore.workerFn,
        .seal = ProbeStore.sealFn,
        .deinit = ProbeStore.deinitFn,
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const BudgetLease = struct {
    backing: std.mem.Allocator,
    mutex: std.Io.Mutex = .init,
    limit: usize,
    used: usize = 0,
    peak: usize = 0,

    fn lease(self: *BudgetLease) C.Lease {
        return .{ .allocator = .{ .ptr = self, .vtable = &vtable }, .bytes = self.limit };
    }

    const vtable: std.mem.Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        if (self.used > self.limit or len > self.limit - self.used) return null;
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        self.used += len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return false;
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return null;
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(sync_io);
        defer self.mutex.unlock(sync_io);
        self.backing.rawFree(buf, alignment, ret);
        self.used -= buf.len;
    }
};

const TestEval = struct {
    /// Program ids:
    /// 0..99   -> direct column passthrough (`tile.columns[id]`)
    /// 100+c   -> `int(tile.columns[c]) + 1` (computed join key)
    /// 200     -> residual: `col[1] (probe int) < col[3] (build int)` (non-null both)
    /// 201     -> residual: `col[1] == col[3]` (used for multi-match LEFT & NOT IN)
    /// 202     -> residual: `col[1] > 1000` (always false when <= 1000)
    /// 203     -> residual: `col[1] >= col[3]`
    fn evalFn(_: *const anyopaque, id: C.Id, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id < 100) return tile.columns[id];
        if (id < 200) {
            const ci = id - 100;
            const src = tile.columns[ci];
            const out = try scratch.allocator.alloc(i64, tile.len);
            const valid = try scratch.allocator.alloc(u64, JT.wordCount(tile.len));
            @memset(valid, 0);
            var has_null = false;
            for (0..tile.len) |r| {
                if (!JT.isValid(tile.keep, r)) continue;
                if (JT.readColumn(src, r)) |v| {
                    JT.setBit(valid, r);
                    out[r] = v.int + 1;
                } else {
                    has_null = true;
                    out[r] = 0;
                }
            }
            return .{ .valid = if (has_null) valid else &.{}, .data = .{ .int = out } };
        }
        const out = try scratch.allocator.alloc(bool, tile.len);
        for (0..tile.len) |r| {
            const a = JT.readColumn(tile.columns[1], r);
            const b = JT.readColumn(tile.columns[3], r);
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

const OwnedRow = struct {
    pos: C.Position,
    vals: []?JT.Value,
};

const Collected = struct {
    rows: std.ArrayList(OwnedRow) = .empty,
    blob: std.ArrayList(u8) = .empty,
    alloc: std.mem.Allocator,

    fn init(alloc: std.mem.Allocator) Collected {
        return .{ .alloc = alloc };
    }

    fn appendTile(self: *Collected, tile: C.Tile) !void {
        var extra_text: usize = 0;
        for (0..tile.len) |r| {
            for (tile.columns) |col| {
                if (JT.readColumn(col, r)) |v| if (v == .text) {
                    extra_text += v.text.len;
                };
            }
        }
        const base = self.blob.items.len;
        if (extra_text > 0) try self.blob.ensureTotalCapacity(self.alloc, base + extra_text);
        for (0..tile.len) |r| {
            const vals = try self.alloc.alloc(?JT.Value, tile.columns.len);
            for (tile.columns, vals) |col, *dst| {
                const v = JT.readColumn(col, r) orelse {
                    dst.* = null;
                    continue;
                };
                if (v == .text) {
                    const start = self.blob.items.len;
                    self.blob.appendSliceAssumeCapacity(v.text);
                    dst.* = .{ .text = self.blob.items[start..self.blob.items.len] };
                } else {
                    dst.* = v;
                }
            }
            try self.rows.append(self.alloc, .{ .pos = try tile.position(r), .vals = vals });
        }
    }

    fn sortByPos(self: *Collected) void {
        const Cmp = struct {
            fn lt(_: void, a: OwnedRow, b: OwnedRow) bool {
                return a.pos.before(b.pos);
            }
        };
        std.mem.sort(OwnedRow, self.rows.items, {}, Cmp.lt);
    }

    fn deinit(self: *Collected) void {
        for (self.rows.items) |r| self.alloc.free(r.vals);
        self.rows.deinit(self.alloc);
        self.blob.deinit(self.alloc);
    }
};

fn driveWorkerTile(w: C.Worker, tile: C.Tile, out: *Collected) !C.Feedback {
    var reply = try w.take(w.ctx, .{ .tile = tile });
    if (reply.output) |o| try out.appendTile(o.tile);
    while (reply.flow == .more) {
        reply = try w.resumeWork(w.ctx);
        if (reply.output) |o| try out.appendTile(o.tile);
    }
    return switch (reply.flow) {
        .next => |fb| fb,
        .more => unreachable,
        .not_proven => error.UnexpectedNotProven,
    };
}

fn expectRowsEqual(a: []const OwnedRow, b: []const OwnedRow) !void {
    try std.testing.expectEqual(a.len, b.len);
    for (a, b) |ra, rb| {
        try std.testing.expectEqual(ra.pos.segment, rb.pos.segment);
        try std.testing.expectEqual(ra.pos.row, rb.pos.row);
        try std.testing.expectEqual(ra.vals.len, rb.vals.len);
        for (ra.vals, rb.vals) |va, vb| {
            if (va == null or vb == null) {
                try std.testing.expect(va == null and vb == null);
            } else {
                try std.testing.expect(JT.valuesEqual(va.?, vb.?));
            }
        }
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

    // 1. All 3 Membership representations + all-NULL build.
    const CheckMem = struct {
        fn build(keys: []const i64, valid: []const u64) !struct { b: BudgetLease, store: C.Store, jt: C.JoinTable } {
            var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
            const vals = try t.allocator.alloc(i64, keys.len);
            defer t.allocator.free(vals);
            for (vals, 0..) |*v, i| v.* = @intCast(i);
            const store = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
            errdefer store.deinit(store.ctx);
            const w = store.worker(store.ctx, 0);
            _ = try w.take(w.ctx, .{ .tile = .{
                .len = keys.len,
                .segment = 0,
                .columns = &.{
                    .{ .valid = valid, .data = .{ .int = keys } },
                    .{ .data = .{ .int = vals } },
                },
            } });
            const outcome = try store.seal(store.ctx);
            return .{ .b = bl, .store = store, .jt = outcome.sealed.lookup };
        }
    };
    _ = CheckMem;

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

        const inner_plan: C.ProbePlan = .{ .build = 0, .keys = &.{0}, .kind = .inner };
        const left_plan: C.ProbePlan = .{ .build = 0, .keys = &.{0}, .kind = .left };
        const anti_plan: C.ProbePlan = .{ .build = 0, .keys = &.{0}, .kind = .anti };
        const fb_inner = feedbackFor(inner_plan, jt);
        if (ci == 3) {
            try t.expect(fb_inner.stop);
            try t.expect(jt.build_has_null);
            try t.expect(!jt.build_empty);
            try t.expect(!jt.membership.?.mayContain(std.math.minInt(i64), std.math.maxInt(i64)));
        } else {
            try t.expect(!fb_inner.stop);
            try t.expect(!fb_inner.keep_null);
            try t.expect(fb_inner.membership.?.contains(mc.keys[0]));
            try t.expect(!fb_inner.membership.?.contains(999999));
        }
        try t.expectEqual(@as(?i64, null), feedbackFor(left_plan, jt).lower);
        try t.expect(!feedbackFor(left_plan, jt).stop);
        try t.expect(feedbackFor(left_plan, jt).keep_null);
        try t.expect(!feedbackFor(anti_plan, jt).stop);
        try t.expect(feedbackFor(anti_plan, jt).keep_null);
    }

    // 2. Empty build stops INNER/SEMI, preserves LEFT/ANTI/NOT IN.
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
        try t.expect(feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .inner }, jt).stop);
        try t.expect(feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .semi }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .left }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .anti }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in }, jt).stop);
    }

    // 3. Multi-threaded (1, 3, 8 workers) build & probe with reversed segments.
    const probe_schema: C.Schema = &.{
        .{ .name = "pk", .ty = .int, .nullable = true },
        .{ .name = "pv", .ty = .int, .nullable = false },
    };
    const out_schema: C.Schema = &.{
        .{ .name = "pk", .ty = .int, .nullable = true },
        .{ .name = "pv", .ty = .int, .nullable = false },
        .{ .name = "dk", .ty = .int, .nullable = true },
        .{ .name = "dv", .ty = .int, .nullable = false },
    };
    const probe_step: C.Step = .{
        .relation = 1,
        .inputs = &.{ .{ .producer = 99, .mode = .pipe }, .{ .producer = 0, .mode = .sealed } },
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
    _ = probe_schema;

    var ref: ?Collected = null;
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
                        // Feed reversed segment order to stress logical ordering.
                        const ti = tiles.len - 1 - i;
                        _ = w.take(w.ctx, .{ .tile = tiles[ti] }) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| {
                threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ bs, wi, &dim_tiles, &next_idx, &err_slot });
            }
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        const ps = try startProbeWith(probe_step, &.{.{ .lookup = jt }}, bl.lease(), nw, eval, 2);
        defer ps.deinit(ps.ctx);

        var cols: [8]Collected = undefined;
        for (0..nw) |wi| cols[wi] = Collected.init(t.allocator);
        defer for (0..nw) |wi| cols[wi].deinit();
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.Store, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), out: *Collected, bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        const ti = tiles.len - 1 - i;
                        _ = driveWorkerTile(w, tiles[ti], out) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| {
                threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ ps, wi, &probe_tiles, &next_idx, &cols[wi], &err_slot });
            }
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }

        var merged = Collected.init(t.allocator);
        defer merged.deinit();
        for (0..nw) |wi| {
            for (cols[wi].rows.items) |r| {
                const dup = try t.allocator.dupe(?JT.Value, r.vals);
                try merged.rows.append(t.allocator, .{ .pos = r.pos, .vals = dup });
            }
        }
        merged.sortByPos();
        if (ref) |*want| {
            try expectRowsEqual(want.rows.items, merged.rows.items);
        } else {
            try t.expectEqual(@as(usize, 10), merged.rows.items.len);
            ref = merged;
            merged = Collected.init(t.allocator); // avoid double deinit
        }
    }

    // 4. Tight budget OOM returns OutOfMemory with exact 0-byte rollback.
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

test "query 5: LEFT JOIN multi-match, NULLs, .more resume, consecutive ordinals, residual ON, and MatchMarks" {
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
    // Deliver segment 1 before segment 0 across 2 workers; matches for key=2 must stay ordered [10,20,30,40,50].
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

    // A. LEFT JOIN without residual, out_cap = 2 forces multiple .more resumes.
    {
        const pstep: C.Step = .{
            .relation = 1,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left } },
        };
        const ps = try startProbeWith(pstep, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        const fb = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expect(!fb.stop and fb.keep_null);

        // Expect: 5 rows for pk=2 (bv=10,20,30,40,50), 1 pad for pk=1, 1 match for pk=3, 1 pad for pk=NULL -> 8 rows.
        try t.expectEqual(@as(usize, 8), out.rows.items.len);
        const want_bv = [_]?i64{ 10, 20, 30, 40, 50, null, 300, null };
        for (out.rows.items, want_bv, 0..) |r, wv, i| {
            try t.expectEqual(@as(u64, 7), r.pos.segment);
            try t.expectEqual(@as(u64, i), r.pos.row);
            if (wv) |v| {
                try t.expectEqual(v, r.vals[3].?.int);
            } else {
                try t.expect(r.vals[2] == null and r.vals[3] == null);
            }
        }
        // Build row 7 (key=NULL) and row 3 (key=9) stay unmatched.
        const marks = matchMarks(ps);
        try t.expectEqual(@as(usize, 2), marks.unmatchedCount());
        try t.expect(!marks.isMarked(3));
        try t.expect(!marks.isMarked(7));
        try t.expect(marks.isMarked(0) and marks.isMarked(4) and marks.isMarked(6));
    }

    // B. Residual ON (200: pv < bv) spanning .more boundary with out_cap = 2:
    // pk=2 (pv=25): matches bv=10(F), 20(F), 30(T), 40(T), 50(T) -> 3 rows, NO pad!
    // pk=1 (pv=5): no match -> 1 pad!
    // pk=3 (pv=500): match bv=300(F) -> all matches fail residual -> 1 pad!
    // pk=NULL: no match -> 1 pad!
    {
        const pstep: C.Step = .{
            .relation = 2,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left, .residual = 200 } },
        };
        const ps = try startProbeWith(pstep, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 30, 40, 50, null, null, null };
        try t.expectEqual(want_bv.len, out.rows.items.len);
        for (out.rows.items, want_bv, 0..) |r, wv, i| {
            try t.expectEqual(@as(u64, 7), r.pos.segment);
            try t.expectEqual(@as(u64, i), r.pos.row);
            if (wv) |v| try t.expectEqual(v, r.vals[3].?.int) else try t.expect(r.vals[3] == null);
        }
        // Only build rows with bv=30,40,50 passed residual.
        try t.expectEqual(@as(usize, 5), matchMarks(ps).unmatchedCount());
    }

    // C. Reverse residual (203: pv >= bv): early matches pass (10,20), late ones fail (30,40,50).
    // `matched_any` across .more boundary must prevent a spurious trailing LEFT pad!
    {
        const pstep: C.Step = .{
            .relation = 3,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left, .residual = 203 } },
        };
        const ps = try startProbeWith(pstep, &.{.{ .lookup = jt }}, bl.lease(), 1, eval, 2);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        const want_bv = [_]?i64{ 10, 20, null, 300, null };
        try t.expectEqual(want_bv.len, out.rows.items.len);
        for (out.rows.items, want_bv, 0..) |r, wv, i| {
            try t.expectEqual(@as(u64, i), r.pos.row);
            if (wv) |v| try t.expectEqual(v, r.vals[3].?.int) else try t.expect(r.vals[3] == null);
        }
    }

    // D. 0-row build LEFT JOIN types NULL build columns from schema.
    {
        const eb = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer eb.deinit(eb.ctx);
        const ejt = (try eb.seal(eb.ctx)).sealed.lookup;
        const pstep: C.Step = .{
            .relation = 4,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = out_schema,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .left } },
        };
        const ps = try startProbe(pstep, &.{.{ .lookup = ejt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expectEqual(@as(usize, 4), out.rows.items.len);
        for (out.rows.items, 0..) |r, i| {
            try t.expectEqual(@as(u64, i), r.pos.row);
            try t.expect(r.vals[2] == null and r.vals[3] == null);
        }
    }
}

test "query 6: shared UNION ALL build probed by two independent probes and self-join" {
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
    const bstep: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = s,
        .op = .{ .build = .{ .keys = &.{0} } },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(bstep, &.{}, bl.lease(), 1, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    const w = bs.worker(bs.ctx, 0);
    // Two concatenated CTE arms (segment 0 and segment 1).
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

    // Probe 1: self-join probing the sealed JoinTable's own rows.
    const p1_step: C.Step = .{
        .relation = 1,
        .inputs = &.{ .{ .producer = 0, .mode = .sealed }, .{ .producer = 10, .mode = .pipe } },
        .schema = out_s,
        .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .inner } },
    };
    const p1 = try startProbe(p1_step, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
    defer p1.deinit(p1.ctx);
    var out1 = Collected.init(t.allocator);
    defer out1.deinit();
    const fb1 = try driveWorkerTile(p1.worker(p1.ctx, 0), jt.rows.tiles[0], &out1);
    try t.expectEqual(@as(usize, 3), fb1.text_keys.?.len);
    // alpha×alpha(2×2=4) + beta×beta(1) + gamma×gamma(1) = 6 pairs.
    try t.expectEqual(@as(usize, 6), out1.rows.items.len);

    // Probe 2: independent probe touching only "beta" keeps independent MatchMarks.
    const p2_step: C.Step = .{
        .relation = 2,
        .inputs = &.{.{ .producer = 0, .mode = .sealed }},
        .schema = out_s,
        .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .inner } },
    };
    const p2 = try startProbe(p2_step, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
    defer p2.deinit(p2.ctx);
    var out2 = Collected.init(t.allocator);
    defer out2.deinit();
    _ = try driveWorkerTile(p2.worker(p2.ctx, 0), .{
        .segment = 0,
        .len = 1,
        .columns = &.{ .{ .data = .{ .text = &.{"beta"} } }, .{ .data = .{ .int = &.{99} } } },
    }, &out2);
    try t.expectEqual(@as(usize, 1), out2.rows.items.len);
    try t.expectEqual(@as(usize, 0), matchMarks(p1).unmatchedCount());
    try t.expectEqual(@as(usize, 3), matchMarks(p2).unmatchedCount());
}

test "join edge cases: SEMI, ANTI, NOT IN, computed keys, composite dict/double/bool, keep/poison, unique, frame" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };

    // 1. SEMI, ANTI, scalar NOT IN with build_has_null & probe NULL.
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
        for ([_]struct { kind: @FieldType(C.ProbePlan, "kind"), want: []const i64 }{
            .{ .kind = .semi, .want = &.{100} },
            .{ .kind = .anti, .want = &.{ 200, 300 } }, // NULL probe survives ANTI
            .{ .kind = .not_in, .want = &.{} }, // scalar NOT IN with NULL in build eliminates all
        }) |tc| {
            const ps = try startProbe(.{
                .relation = 1,
                .inputs = &.{.{ .producer = 0, .mode = .sealed }},
                .schema = s,
                .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = tc.kind } },
            }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
            defer ps.deinit(ps.ctx);
            var out = Collected.init(t.allocator);
            defer out.deinit();
            _ = try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
            try t.expectEqual(tc.want.len, out.rows.items.len);
            for (out.rows.items, tc.want) |r, wv| try t.expectEqual(wv, r.vals[1].?.int);
        }
        try t.expect(feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in }, jt).stop);
        try t.expect(!feedbackFor(.{ .build = 0, .keys = &.{0}, .kind = .not_in, .residual = 202 }, jt).stop);
        // Residual that always returns false leaves every probe row surviving NOT IN.
        const ps_res = try startProbe(.{
            .relation = 2,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .not_in, .residual = 202 } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps_res.deinit(ps_res.ctx);
        var out_res = Collected.init(t.allocator);
        defer out_res.deinit();
        _ = try driveWorkerTile(ps_res.worker(ps_res.ctx, 0), probe_tile, &out_res);
        try t.expectEqual(@as(usize, 3), out_res.rows.items.len);
    }

    // 2. Composite tuple NOT IN + dictionary/double/boolean keys (-0.0 == +0.0, NaN == NaN).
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
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{ 0, 1 }, .kind = .not_in } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        // (1,"x") matches row 0 -> out; (1,"z") differs from row 0 & row 1 -> IN; (1,"y") matches row 1 via NULL -> out.
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &.{ 1, 1, 1 } } },
                .{ .data = .{ .text = &.{ "x", "z", "y" } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 1), out.rows.items.len);
        try t.expectEqualStrings("z", out.rows.items[0].vals[1].?.text);
    }

    // 3. Double/bool composite keys (-0.0 == +0.0, NaN == NaN) + computed key (k + 1) + dict int/bool/double.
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
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = out_s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{ 0, 1, 2 }, .kind = .inner } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .double = &.{ 0.0, nan } } },
                .{ .data = .{ .boolean = &.{ true, false } } },
                .{ .data = .{ .int = &.{ 11, 21 } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 2), out.rows.items.len);
    }

    // 4. `tile.keep` and absent-lane poison (invalid lane with out-of-range dict code must never be read).
    {
        const s: C.Schema = &.{.{ .name = "s", .ty = .text, .nullable = true }};
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{
            .tile = .{
                .len = 3,
                .keep = &.{0b101}, // row 1 masked out
                .columns = &.{.{
                    .valid = &.{0b001}, // row 2 NULL with poisoned code
                    .data = .{ .dictionary = .{ .values = .{ .text = &.{"ok"} }, .codes = &.{ 0, 9999, 9999 } } },
                }},
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.lookup;
        try t.expectEqual(@as(usize, 2), jt.rows.tiles[0].len);
        const ps = try startProbe(.{
            .relation = 1,
            .inputs = &.{.{ .producer = 0, .mode = .sealed }},
            .schema = s,
            .op = .{ .probe = .{ .build = 0, .keys = &.{0}, .kind = .semi } },
        }, &.{.{ .lookup = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = Collected.init(t.allocator);
        defer out.deinit();
        _ = try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .text = &.{"ok"} }, .codes = &.{ 0, 8888, 8888 } } },
            }},
        }, &out);
        try t.expectEqual(@as(usize, 1), out.rows.items.len);
        try t.expectEqualStrings("ok", out.rows.items[0].vals[0].?.text);
    }

    // 5. unique = true: multiple NULLs allowed; duplicate non-NULL returns duplicate_build_key.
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

    // 6. Frame offer is refused cleanly.
    {
        const s: C.Schema = &.{.{ .name = "k", .ty = .int }};
        const bs = try startBuild(.{ .relation = 0, .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        try t.expectError(error.ExpectedTileOffer, bs.worker(bs.ctx, 0).take(bs.worker(bs.ctx, 0).ctx, .{ .frame = .{ .ordinal = 0, .rows = 0 } }));
    }

    try t.expectEqual(@as(usize, 0), bl.used);
}
