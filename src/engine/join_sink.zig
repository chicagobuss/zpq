//! Bounded-window output sink: the rows become a `MemTable`, or a Parquet file when the plan names one.

const std = @import("std");
const local_fs = @import("../local_fs.zig");
const schema = @import("../core/schema.zig");
const consumer = @import("../core/consumer.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_agg = @import("../core/expr/agg.zig");
const core_memory = @import("../core/memory.zig");
const engine_write = @import("write.zig");
const mem_stage = @import("mem_stage.zig");
const setops = @import("setops.zig");
const hash_join = @import("../core/join/hash_join.zig");
const join_input = @import("join_input.zig");

const Column = join_input.Column;
const LaneTag = join_input.LaneTag;
const OutCol = join_input.OutCol;
const MatchedBatch = join_input.MatchedBatch;
const Consumer = join_input.Consumer;
const laneFor = join_input.laneFor;

const FLUSH_ROWS: usize = 65_536;

pub const Result = union(enum) {
    mem: *mem_stage.MemTable,
    spilled: []u8,

    pub fn deinit(self: Result, gpa: std.mem.Allocator) void {
        switch (self) {
            .mem => |tbl| tbl.deinit(),
            .spilled => |p| {
                local_fs.removeFile(p);
                gpa.free(p);
            },
        }
    }
};

const TypedColStore = union(enum) {
    i32: std.ArrayList(i32),
    i64: std.ArrayList(i64),
    f32: std.ArrayList(f32),
    f64: std.ArrayList(f64),
    boolean: std.ArrayList(bool),
    i128: std.ArrayList(i128),
    string: std.ArrayList([]const u8),

    fn initTag(tag: LaneTag) TypedColStore {
        return switch (tag) {
            inline else => |t| @unionInit(TypedColStore, @tagName(t), .empty),
        };
    }

    fn deinit(self: *TypedColStore, a: std.mem.Allocator) void {
        switch (self.*) {
            inline else => |*list| {
                list.deinit(a);
                list.* = .empty;
            },
        }
    }

    fn clearRetaining(self: *TypedColStore) void {
        switch (self.*) {
            inline else => |*list| list.clearRetainingCapacity(),
        }
    }
};

const RowAccumulator = struct {
    gpa: std.mem.Allocator,
    charged: core_memory.Charged,
    cols: []TypedColStore,
    defs: []std.ArrayList(u32),
    has_nulls: []bool,
    str_arena: ?std.heap.ArenaAllocator = null,
    rows: usize = 0,
    bytes_est: usize = 0,

    fn init(gpa: std.mem.Allocator, budget: *core_memory.SharedBudget, lanes: []const LaneTag) !RowAccumulator {
        const ncols = lanes.len;
        const cols = try gpa.alloc(TypedColStore, ncols);
        errdefer gpa.free(cols);
        for (lanes, cols) |l, *dst| dst.* = TypedColStore.initTag(l);
        const defs = try gpa.alloc(std.ArrayList(u32), ncols);
        errdefer gpa.free(defs);
        @memset(defs, .empty);
        const has_nulls = try gpa.alloc(bool, ncols);
        @memset(has_nulls, false);
        return .{
            .gpa = gpa,
            .charged = .{ .child = gpa, .budget = budget },
            .cols = cols,
            .defs = defs,
            .has_nulls = has_nulls,
        };
    }

    fn alloc(self: *RowAccumulator) std.mem.Allocator {
        return self.charged.allocator();
    }

    fn stringAlloc(self: *RowAccumulator) std.mem.Allocator {
        if (self.str_arena == null) self.str_arena = std.heap.ArenaAllocator.init(self.charged.allocator());
        return self.str_arena.?.allocator();
    }

    fn releaseData(self: *RowAccumulator) void {
        const a = self.alloc();
        for (self.cols) |*c| c.deinit(a);
        for (self.defs) |*d| {
            d.deinit(a);
            d.* = .empty;
        }
        @memset(self.has_nulls, false);
        if (self.str_arena) |*sa| sa.deinit();
        self.str_arena = null;
        self.rows = 0;
        self.bytes_est = 0;
    }

    fn clearRetaining(self: *RowAccumulator) void {
        for (self.cols) |*c| c.clearRetaining();
        for (self.defs) |*d| d.clearRetainingCapacity();
        @memset(self.has_nulls, false);
        if (self.str_arena) |*sa| _ = sa.reset(.retain_capacity);
        self.rows = 0;
        self.bytes_est = 0;
    }

    fn deinit(self: *RowAccumulator) void {
        self.releaseData();
        self.gpa.free(self.cols);
        self.gpa.free(self.defs);
        self.gpa.free(self.has_nulls);
        self.* = undefined;
    }

    fn appendMatchedSlice(
        self: *RowAccumulator,
        outputs: []const OutCol,
        can_null: []const bool,
        batch: *const MatchedBatch,
        lo: usize,
        hi: usize,
    ) !void {
        if (hi <= lo) return;
        const a = self.alloc();
        const sa = self.stringAlloc();
        const prev = self.rows;
        const prev_bytes = self.bytes_est;
        var appended: usize = 0;
        errdefer {
            for (0..appended) |k| {
                switch (self.cols[k]) {
                    inline else => |*l| if (l.items.len > prev) l.shrinkRetainingCapacity(prev),
                }
                if (prev == 0) {
                    self.defs[k].clearRetainingCapacity();
                    self.has_nulls[k] = false;
                } else if (!self.has_nulls[k]) {
                    self.defs[k].clearRetainingCapacity();
                } else if (self.defs[k].items.len > prev) {
                    self.defs[k].shrinkRetainingCapacity(prev);
                }
            }
            self.bytes_est = prev_bytes;
        }
        for (outputs, can_null, 0..) |oc, may_empty, oi| {
            appended = oi + 1;
            const src = if (oc.side == 0) batch.probe_cols[oc.col] else batch.build_cols[oc.side - 1][oc.col];
            if (may_empty) {
                try appendColRows(true, a, sa, &self.cols[oi], &self.defs[oi], &self.has_nulls[oi], src, batch.side_rows[oc.side][lo..hi], prev, &self.bytes_est);
            } else {
                try appendColRows(false, a, sa, &self.cols[oi], &self.defs[oi], &self.has_nulls[oi], src, batch.side_rows[oc.side][lo..hi], prev, &self.bytes_est);
            }
        }
        self.rows = prev + (hi - lo);
    }

    fn appendStore(self: *RowAccumulator, src: *const RowAccumulator) !void {
        if (src.rows == 0) return;
        var tmp = std.heap.ArenaAllocator.init(self.gpa);
        defer tmp.deinit();
        const ta = tmp.allocator();
        const src_cols = try src.asBatchCols(ta, 0, src.rows);
        const seq = try ta.alloc(u32, src.rows);
        for (seq, 0..) |*s, i| s.* = @intCast(i);
        const a = self.alloc();
        const sa = self.stringAlloc();
        const prev = self.rows;
        for (src_cols, 0..) |sc, oi| {
            try appendColRows(
                false,
                a,
                sa,
                &self.cols[oi],
                &self.defs[oi],
                &self.has_nulls[oi],
                sc,
                seq,
                prev,
                &self.bytes_est,
            );
        }
        self.rows = prev + src.rows;
    }

    /// Borrows `lo..hi` as `Batch.Column` views directly over stored column slices.
    fn asBatchCols(self: *const RowAccumulator, a: std.mem.Allocator, lo: usize, hi: usize) ![]Column {
        const out = try a.alloc(Column, self.cols.len);
        for (self.cols, 0..) |col_store, oi| {
            const dl: ?[]const u32 = if (self.has_nulls[oi]) self.defs[oi].items[lo..hi] else null;
            const has_n = if (dl) |d| std.mem.indexOfScalar(u32, d, 0) != null else false;
            const md: u32 = @intFromBool(dl != null);
            out[oi] = switch (col_store) {
                inline else => |list, tag| @unionInit(Column, @tagName(tag), .{
                    .values = list.items[lo..hi],
                    .def_levels = dl,
                    .max_def = md,
                    .has_nulls = has_n,
                }),
            };
        }
        return out;
    }

    fn outputColsWindow(
        self: *const RowAccumulator,
        a: std.mem.Allocator,
        outputs: []const OutCol,
        elems: []const schema.SchemaElement,
        decs: []const ?expr_ast.Dec,
        lo: usize,
        hi: usize,
    ) ![]expr_agg.OutputCol {
        const cols = try self.asBatchCols(a, lo, hi);
        const out_cols = try a.alloc(expr_agg.OutputCol, outputs.len);
        for (outputs, elems, decs, cols, 0..) |oc, elem, dec, cval, oi| {
            out_cols[oi] = .{
                .name = oc.name,
                .col = cval,
                .parquet_type = if (dec) |d| d.physical() else elem.type.?,
                .type_length = if (dec != null) null else elem.type_length,
                .nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED,
                .logical_type = if (dec != null) null else elem.logical_type,
                .logical_type_raw = if (dec != null) &.{} else elem.logical_type_raw,
                .converted_type = if (dec != null) null else elem.converted_type,
                .dec = dec,
            };
        }
        return out_cols;
    }

    fn toMemTable(
        self: *RowAccumulator,
        gpa: std.mem.Allocator,
        budget: *core_memory.SharedBudget,
        outputs: []const OutCol,
        elems: []const schema.SchemaElement,
        decs: []const ?expr_ast.Dec,
    ) !*mem_stage.MemTable {
        const ncols = outputs.len;
        const n = self.rows;
        const tbl = try gpa.create(mem_stage.MemTable);
        var unpublished = true;
        var owned: usize = 0;
        tbl.* = .{
            .gpa = gpa,
            .rows = n,
            .cols = &.{},
            .elems = &.{},
            .decs = &.{},
            .names = &.{},
            .owners = &.{},
            .meta_arena = std.heap.ArenaAllocator.init(gpa),
        };
        defer if (unpublished) {
            for (tbl.owners[0..owned]) |o| o.release();
            if (tbl.cols.len > 0) gpa.free(tbl.cols);
            if (tbl.elems.len > 0) gpa.free(tbl.elems);
            if (tbl.decs.len > 0) gpa.free(tbl.decs);
            if (tbl.names.len > 0) gpa.free(tbl.names);
            if (tbl.owners.len > 0) gpa.free(tbl.owners);
            tbl.meta_arena.deinit();
            gpa.destroy(tbl);
        };

        tbl.cols = try gpa.alloc(Column, ncols);
        tbl.elems = try gpa.alloc(schema.SchemaElement, ncols);
        tbl.decs = try gpa.alloc(?expr_ast.Dec, ncols);
        tbl.names = try gpa.alloc([]const u8, ncols);
        tbl.owners = try gpa.alloc(*mem_stage.ColOwner, ncols);

        const ma = tbl.meta_arena.allocator();
        const src_alloc = self.alloc();
        for (0..ncols) |oi| {
            const owner = try mem_stage.ColOwner.create(gpa, budget);
            tbl.owners[oi] = owner;
            owned = oi + 1;
            const ca = owner.allocator();
            tbl.elems[oi] = try mem_stage.cloneSchemaElem(ma, elems[oi], outputs[oi].name);
            tbl.names[oi] = tbl.elems[oi].name;
            tbl.decs[oi] = decs[oi];

            const dl: ?[]u32 = if (self.has_nulls[oi] and n > 0) blk: {
                const d = ca.alloc(u32, n) catch |e| return mapOwnerErr(owner, e);
                @memcpy(d, self.defs[oi].items[0..n]);
                break :blk d;
            } else null;
            const md: u32 = @intFromBool(dl != null);
            const has_n = dl != null;

            tbl.cols[oi] = switch (self.cols[oi]) {
                .string => |list| blk: {
                    var tb: usize = 0;
                    for (list.items[0..n]) |s| tb += s.len;
                    const blob = if (tb > 0)
                        (ca.alloc(u8, tb) catch |e| return mapOwnerErr(owner, e))
                    else
                        @as([]u8, &.{});
                    const slices = ca.alloc([]const u8, n) catch |e| return mapOwnerErr(owner, e);
                    var at: usize = 0;
                    for (list.items[0..n], slices) |s, *dst| {
                        if (s.len > 0) {
                            @memcpy(blob[at..][0..s.len], s);
                            dst.* = blob[at..][0..s.len];
                            at += s.len;
                        } else {
                            dst.* = &.{};
                        }
                    }
                    break :blk .{ .string = .{
                        .values = slices,
                        .def_levels = dl,
                        .max_def = md,
                        .has_nulls = has_n,
                    } };
                },
                inline else => |list, tag| blk: {
                    const T = @typeInfo(@TypeOf(list.items)).pointer.child;
                    const vals = ca.alloc(T, n) catch |e| return mapOwnerErr(owner, e);
                    if (n > 0) @memcpy(vals, list.items[0..n]);
                    break :blk @unionInit(Column, @tagName(tag), .{
                        .values = vals,
                        .def_levels = dl,
                        .max_def = md,
                        .has_nulls = has_n,
                    });
                },
            };
            self.cols[oi].deinit(src_alloc);
            self.cols[oi] = TypedColStore.initTag(switch (self.cols[oi]) {
                inline else => |_, tag| @field(LaneTag, @tagName(tag)),
            });
            self.defs[oi].deinit(src_alloc);
            self.defs[oi] = .empty;
        }
        if (self.str_arena) |*sa| sa.deinit();
        self.str_arena = null;
        unpublished = false;
        return tbl;
    }
};

fn mapOwnerErr(owner: *const mem_stage.ColOwner, err: anyerror) anyerror {
    return if (err == error.OutOfMemory and owner.charged.refused.load(.monotonic))
        error.ExceededMemoryBudget
    else
        err;
}

const SpillFileState = struct {
    gpa: std.mem.Allocator,
    path: []u8,
    fd: local_fs.fd_t,
    fd_open: bool,
    sink: engine_write.FdSink,
    arena: std.heap.ArenaAllocator,
    pq: consumer.AggregateFile,

    fn open(gpa: std.mem.Allocator, io: std.Io, path: []const u8) !*SpillFileState {
        if (std.fs.path.dirname(path)) |dir| if (dir.len > 0) try setops.ensureScratchDir(io, dir);
        const owned_path = try gpa.dupe(u8, path);
        const fd = engine_write.createFile(owned_path) catch |err| {
            gpa.free(owned_path);
            return err;
        };
        return initFromFd(gpa, owned_path, fd);
    }

    /// Takes ownership of `owned_path` (allocated with `gpa`) and `fd`, cleaning both up on error.
    fn initFromFd(gpa: std.mem.Allocator, owned_path: []u8, fd: local_fs.fd_t) !*SpillFileState {
        errdefer gpa.free(owned_path);
        errdefer {
            local_fs.close(fd);
            local_fs.removeFile(owned_path);
        }
        const st = try gpa.create(SpillFileState);
        errdefer gpa.destroy(st);
        st.* = .{
            .gpa = gpa,
            .path = owned_path,
            .fd = fd,
            .fd_open = true,
            .sink = .{ .fd = fd },
            .arena = std.heap.ArenaAllocator.init(gpa),
            .pq = undefined,
        };
        errdefer st.arena.deinit();
        st.pq = try consumer.AggregateFile.init(st.arena.allocator(), st.sink.sink());
        return st;
    }

    fn deinitRemoving(self: *SpillFileState) void {
        self.pq.deinit();
        if (self.fd_open) local_fs.close(self.fd);
        local_fs.removeFile(self.path);
        self.arena.deinit();
        self.gpa.free(self.path);
        self.gpa.destroy(self);
    }

    fn finishAndTakePath(self: *SpillFileState, empty_cols: []const expr_agg.OutputCol) ![]u8 {
        _ = try self.pq.finish(empty_cols);
        self.pq.deinit();
        self.fd_open = false;
        try local_fs.closeChecked(self.fd);
        const out_path = self.path;
        self.arena.deinit();
        self.gpa.destroy(self);
        return out_path;
    }
};

const ChunkSlot = struct { buf: RowAccumulator, finished: bool = false };

pub const JoinSink = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    budget: *core_memory.SharedBudget,
    outputs: []const OutCol,
    elems: []const schema.SchemaElement,
    decs: []const ?expr_ast.Dec,
    can_null: []const bool,
    lanes: []const LaneTag,
    spill_path: ?[]const u8,
    workers: usize,
    window: usize,

    mutex: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    next_commit: usize = 0,
    committing: bool = false,
    aborted: bool = false,
    slots: []ChunkSlot,
    mem_acc: RowAccumulator,
    spill: ?*SpillFileState = null,

    pub fn init(
        gpa: std.mem.Allocator,
        io: std.Io,
        budget: *core_memory.SharedBudget,
        outputs: []const OutCol,
        elems: []const schema.SchemaElement,
        decs: []const ?expr_ast.Dec,
        can_null: []const bool,
        spill_path: ?[]const u8,
        threads: usize,
    ) !JoinSink {
        const w = @max(@as(usize, 1), threads);
        const window = w * 2;
        const lanes = try gpa.alloc(LaneTag, outputs.len);
        errdefer gpa.free(lanes);
        for (elems, decs, lanes) |e, d, *l| l.* = laneFor(e, d);

        const slots = try gpa.alloc(ChunkSlot, window);
        errdefer gpa.free(slots);
        var inited: usize = 0;
        errdefer for (slots[0..inited]) |*s| s.buf.deinit();
        for (slots) |*s| {
            s.* = .{ .buf = try RowAccumulator.init(gpa, budget, lanes) };
            inited += 1;
        }
        return .{
            .gpa = gpa,
            .io = io,
            .budget = budget,
            .outputs = outputs,
            .elems = elems,
            .decs = decs,
            .can_null = can_null,
            .lanes = lanes,
            .spill_path = spill_path,
            .workers = w,
            .window = window,
            .slots = slots,
            .mem_acc = try RowAccumulator.init(gpa, budget, lanes),
        };
    }

    pub fn deinit(self: *JoinSink) void {
        if (self.spill) |sp| sp.deinitRemoving();
        for (self.slots) |*s| s.buf.deinit();
        self.gpa.free(self.slots);
        self.mem_acc.deinit();
        self.gpa.free(self.lanes);
        self.* = undefined;
    }

    pub fn asConsumer(self: *JoinSink) Consumer {
        return .{
            .ptr = self,
            .wait_window = waitWindowErased,
            .consume = consumeErased,
            .finish_chunk = finishChunkErased,
            .on_abort = onAbortErased,
        };
    }

    fn onAbortErased(ptr: *anyopaque, _: usize) void {
        const self: *JoinSink = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        self.aborted = true;
        self.cond.broadcast(self.io);
        self.mutex.unlock(self.io);
    }

    fn waitWindowErased(ptr: *anyopaque, chunk_id: usize) anyerror!void {
        const self: *JoinSink = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (!self.aborted and chunk_id >= self.next_commit + self.window) {
            self.cond.waitUncancelable(self.io, &self.mutex);
        }
        if (self.aborted) return error.JoinAborted;
    }

    fn resetSlotAfterCommit(self: *JoinSink, slot: *ChunkSlot) void {
        if (self.spill != null or self.budget.used.load(.monotonic) >= self.budget.limit / 2) {
            slot.buf.releaseData();
        } else {
            slot.buf.clearRetaining();
        }
    }

    fn waitForTurn(self: *JoinSink, chunk_id: usize) !bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.aborted) return error.JoinAborted;
        if (chunk_id == self.next_commit) return false;
        while (!self.aborted and chunk_id != self.next_commit) {
            self.cond.waitUncancelable(self.io, &self.mutex);
        }
        if (self.aborted) return error.JoinAborted;
        return true;
    }

    fn consumeErased(ptr: *anyopaque, batch: *const MatchedBatch) anyerror!void {
        const self: *JoinSink = @ptrCast(@alignCast(ptr));
        if (batch.len == 0) return;
        const slot = &self.slots[batch.chunk_id % self.window];
        var off: usize = 0;
        var step: usize = if (self.spill_path != null and self.budget.limit <= (64 << 20))
            @as(usize, 4096)
        else
            batch.len;
        while (off < batch.len) {
            const n = @min(step, batch.len - off);
            if (slot.buf.rows > 0 and (slot.buf.rows + n > FLUSH_ROWS or
                (self.spill_path != null and self.budget.used.load(.monotonic) >= self.budget.limit / 2)))
            {
                try self.flushOrderedSlot(batch.chunk_id, slot);
            }
            slot.buf.appendMatchedSlice(self.outputs, self.can_null, batch, off, off + n) catch |err| {
                if (!(err == error.OutOfMemory and slot.buf.charged.refused.load(.monotonic))) return err;
                slot.buf.charged.refused.store(false, .monotonic);
                if (slot.buf.rows > 0) {
                    try self.flushOrderedSlot(batch.chunk_id, slot);
                    continue;
                }
                if (try self.waitForTurn(batch.chunk_id)) continue;
                if (step > 1) {
                    step = @max(@as(usize, 1), n / 2);
                    continue;
                }
                return error.ExceededMemoryBudget;
            };
            off += n;
            if (slot.buf.rows >= FLUSH_ROWS or
                (self.spill_path != null and self.budget.used.load(.monotonic) >= self.budget.limit / 2))
            {
                try self.flushOrderedSlot(batch.chunk_id, slot);
            }
        }
    }

    fn flushOrderedSlot(self: *JoinSink, chunk_id: usize, slot: *ChunkSlot) !void {
        self.mutex.lockUncancelable(self.io);
        while (!self.aborted and (self.committing or chunk_id != self.next_commit)) {
            self.cond.waitUncancelable(self.io, &self.mutex);
        }
        if (self.aborted) {
            self.mutex.unlock(self.io);
            return error.JoinAborted;
        }
        self.committing = true;
        self.mutex.unlock(self.io);

        errdefer {
            self.mutex.lockUncancelable(self.io);
            self.committing = false;
            self.aborted = true;
            self.cond.broadcast(self.io);
            self.mutex.unlock(self.io);
        }
        try self.commitBatch(&slot.buf);
        self.resetSlotAfterCommit(slot);

        self.mutex.lockUncancelable(self.io);
        self.committing = false;
        self.cond.broadcast(self.io);
        self.mutex.unlock(self.io);
    }

    fn finishChunkErased(ptr: *anyopaque, chunk_id: usize) anyerror!void {
        const self: *JoinSink = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        self.slots[chunk_id % self.window].finished = true;
        if (self.committing or chunk_id != self.next_commit) {
            self.mutex.unlock(self.io);
            return;
        }
        self.committing = true;
        self.mutex.unlock(self.io);

        while (true) {
            const slot = &self.slots[self.next_commit % self.window];
            self.commitBatch(&slot.buf) catch |err| {
                self.mutex.lockUncancelable(self.io);
                self.committing = false;
                self.aborted = true;
                self.cond.broadcast(self.io);
                self.mutex.unlock(self.io);
                return err;
            };
            self.resetSlotAfterCommit(slot);

            self.mutex.lockUncancelable(self.io);
            slot.finished = false;
            self.next_commit += 1;
            self.cond.broadcast(self.io);
            const more = !self.aborted and self.slots[self.next_commit % self.window].finished;
            if (!more) self.committing = false;
            self.mutex.unlock(self.io);
            if (!more) break;
        }
    }

    fn commitBatch(self: *JoinSink, src: *RowAccumulator) !void {
        if (src.rows == 0) return;
        if (self.spill) |sp| return self.appendToSpill(sp, src);

        const soft_cap = self.budget.limit / 2;
        if (self.spill_path != null and self.budget.used.load(.monotonic) +| src.bytes_est > soft_cap) {
            return self.startSpillAndFlush(src);
        }
        self.mem_acc.appendStore(src) catch |err| {
            if (!(err == error.OutOfMemory and self.mem_acc.charged.refused.load(.monotonic))) return err;
            self.mem_acc.charged.refused.store(false, .monotonic);
            if (self.spill_path == null) return error.ExceededMemoryBudget;
            return self.startSpillAndFlush(src);
        };
    }

    fn startSpillAndFlush(self: *JoinSink, incoming: ?*const RowAccumulator) !void {
        const sp = try SpillFileState.open(self.gpa, self.io, self.spill_path.?);
        self.spill = sp;
        if (self.mem_acc.rows > 0) try self.appendToSpill(sp, &self.mem_acc);
        self.mem_acc.releaseData();
        if (incoming) |inc| try self.appendToSpill(sp, inc);
    }

    fn appendToSpill(self: *JoinSink, sp: *SpillFileState, src: *const RowAccumulator) !void {
        if (src.rows == 0) return;
        var tmp = std.heap.ArenaAllocator.init(self.gpa);
        defer tmp.deinit();
        var lo: usize = 0;
        while (lo < src.rows) {
            _ = tmp.reset(.retain_capacity);
            const avail = self.budget.available();
            const avg_bpr = @max(@as(usize, 16), (src.bytes_est + src.rows - 1) / src.rows);
            const win = std.math.clamp((avail / 2) / (avg_bpr * 4), 1, 32_768);
            var hi = @min(src.rows, lo + win);
            while (hi > lo + 1) {
                const count = hi - lo;
                var max_col_bytes: usize = 0;
                for (src.cols, 0..) |col_store, ci| {
                    const val_bytes: usize = switch (col_store) {
                        .string => |list| blk: {
                            var tb: usize = count * @sizeOf([]const u8);
                            for (list.items[lo..hi]) |s| tb += s.len;
                            break :blk tb;
                        },
                        inline else => |list| count * @sizeOf(@TypeOf(list.items[0])),
                    };
                    const def_bytes: usize = if (src.has_nulls[ci]) count * @sizeOf(u32) else 0;
                    max_col_bytes = @max(max_col_bytes, val_bytes + def_bytes);
                }
                if ((max_col_bytes *| 4) +| 16_384 <= avail) break;
                hi = lo + @max(@as(usize, 1), count / 2);
            }
            const cols = try src.outputColsWindow(tmp.allocator(), self.outputs, self.elems, self.decs, lo, hi);
            try sp.pq.append(cols, hi - lo, .SNAPPY, .{}, .{
                .workers = if (avail < (8 << 20)) 1 else self.workers,
                .budget = avail,
                .ledger = self.budget,
            });
            lo = hi;
        }
    }

    pub fn finalize(self: *JoinSink) !Result {
        if (self.spill == null and self.spill_path != null) try self.startSpillAndFlush(null);
        if (self.spill) |sp| {
            self.spill = null;
            errdefer sp.deinitRemoving();
            var ta = std.heap.ArenaAllocator.init(self.gpa);
            defer ta.deinit();
            const cols = try self.mem_acc.outputColsWindow(ta.allocator(), self.outputs, self.elems, self.decs, 0, 0);
            return .{ .spilled = try sp.finishAndTakePath(cols) };
        }
        return .{ .mem = try self.mem_acc.toMemTable(self.gpa, self.budget, self.outputs, self.elems, self.decs) };
    }
};

fn ensureDefs(a: std.mem.Allocator, defs: *std.ArrayList(u32), target_len: usize, val: u32) !void {
    if (defs.items.len >= target_len) return;
    try defs.ensureTotalCapacity(a, target_len);
    defs.appendNTimesAssumeCapacity(val, target_len - defs.items.len);
}

fn appendColRows(
    comptime may_empty: bool,
    a: std.mem.Allocator,
    str_alloc: std.mem.Allocator,
    dst: *TypedColStore,
    defs: *std.ArrayList(u32),
    has_nulls: *bool,
    src: Column,
    row_idx: []const u32,
    prev_rows: usize,
    bytes_est: *usize,
) !void {
    const n = row_idx.len;
    const src_ni = src.nullInfo();
    if (src_ni.def_levels) |dl| {
        var any_null = false;
        if (!has_nulls.*) try ensureDefs(a, defs, prev_rows, 1);
        try defs.ensureUnusedCapacity(a, n);
        for (row_idx) |r| {
            const is_n = (may_empty and r == hash_join.EMPTY) or (!may_empty and dl[r] < src_ni.max_def) or (may_empty and r != hash_join.EMPTY and dl[r] < src_ni.max_def);
            if (is_n) any_null = true;
            defs.appendAssumeCapacity(if (is_n) 0 else 1);
        }
        if (any_null or has_nulls.*) {
            has_nulls.* = true;
            bytes_est.* += n * @sizeOf(u32);
        } else {
            defs.clearRetainingCapacity();
        }
    } else if (may_empty) {
        var any_null = false;
        if (!has_nulls.*) try ensureDefs(a, defs, prev_rows, 1);
        try defs.ensureUnusedCapacity(a, n);
        for (row_idx) |r| {
            const is_n = r == hash_join.EMPTY;
            if (is_n) any_null = true;
            defs.appendAssumeCapacity(if (is_n) 0 else 1);
        }
        if (any_null or has_nulls.*) {
            has_nulls.* = true;
            bytes_est.* += n * @sizeOf(u32);
        } else {
            defs.clearRetainingCapacity();
        }
    } else if (has_nulls.*) {
        try ensureDefs(a, defs, prev_rows + n, 1);
        bytes_est.* += n * @sizeOf(u32);
    }

    switch (dst.*) {
        .string => |*list| {
            try list.ensureUnusedCapacity(a, n);
            const sc = src.string;
            const coded = sc.codesOnly();
            for (row_idx) |r| {
                if (may_empty and r == hash_join.EMPTY) {
                    list.appendAssumeCapacity(&.{});
                    bytes_est.* += @sizeOf([]const u8);
                    continue;
                }
                const s = if (coded) sc.dict[sc.codes.?[r]] else sc.values[r];
                const duped = if (s.len > 0) try str_alloc.dupe(u8, s) else @as([]const u8, &.{});
                list.appendAssumeCapacity(duped);
                bytes_est.* += duped.len + @sizeOf([]const u8);
            }
        },
        inline else => |*list, tag| {
            try list.ensureUnusedCapacity(a, n);
            const sc = @field(src, @tagName(tag));
            const T = @TypeOf(sc.values[0]);
            const empty_val: T = if (T == bool) false else 0;
            if (may_empty) {
                if (sc.codesOnly()) {
                    for (row_idx) |r| list.appendAssumeCapacity(if (r == hash_join.EMPTY) empty_val else sc.dict[sc.codes.?[r]]);
                } else {
                    for (row_idx) |r| list.appendAssumeCapacity(if (r == hash_join.EMPTY) empty_val else sc.values[r]);
                }
            } else {
                if (sc.codesOnly()) {
                    for (row_idx) |r| list.appendAssumeCapacity(sc.dict[sc.codes.?[r]]);
                } else {
                    for (row_idx) |r| list.appendAssumeCapacity(sc.values[r]);
                }
            }
            bytes_est.* += n * @sizeOf(T);
        },
    }
}

test "SpillFileState cleans up without crashing when AggregateFile header write fails" {
    const t = std.testing;
    const gpa = t.allocator;
    const test_scratch = @import("../test_scratch.zig");
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(gpa, "{s}/spill_fail.parquet", .{tmp.path});
    const wfd = try engine_write.createFile(path);
    local_fs.close(wfd);
    const rdonly_fd = try local_fs.openRead(path);

    try t.expectError(error.WriteFailed, SpillFileState.initFromFd(gpa, path, rdonly_fd));
    const check = try std.fmt.allocPrint(gpa, "{s}/spill_fail.parquet", .{tmp.path});
    defer gpa.free(check);
    try t.expectError(error.FileNotFound, local_fs.openRead(check));
}
